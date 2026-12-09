//! Source changes as Snowflake reads them: tuple images over the stored
//! bytes upstream's pipeline carries, external values patched in.
//!
//! Upstream keeps WAL records and backfill tuples as PostgreSQL bytes until
//! the ClickHouse encoder reads them. Snowflake reads the same bytes here,
//! before any ClickHouse encoding, and [`crate::snowflake::types`] turns
//! them into warehouse values.

use crate::backfill::tuple::{BackfillTuple, TupleData, copy_slot};
use crate::decode::datum::{Datum, DatumRef};
use crate::decode::heap_decoder::{HeapImages, HeapOp, TupleView, view_heap_record};
use crate::schema::RelDescriptor;
use crate::snowflake::types::Change;
use crate::xact::spill::DescribedInput;

/// `image` with `patch` laid over it, attnum-1 indexed
fn patched<'a>(image: &TupleView<'a>, patch: &'a [(usize, Datum)]) -> Vec<DatumRef<'a>> {
    let mut datums = image.datums.clone();
    for (idx, value) in patch {
        if let Some(slot) = datums.get_mut(*idx) {
            *slot = value.view();
        }
    }
    datums
}

/// Tuple images of one WAL record
pub fn record_images<'a>(input: &'a DescribedInput) -> Result<Images<'a>, String> {
    let lsn = input.input.source_lsn;
    view_heap_record(input.input.record_bytes(), &input.descriptor)
        .map_err(|e| format!("Snowflake: decode record at {lsn:#X}: {e}"))
}

/// Tuple images of one WAL record, one per tuple it writes
pub type Images<'a> = smallvec::SmallVec<[HeapImages<TupleView<'a>>; 1]>;

/// Changes of one WAL record, `patches` holding each image's resolved
/// external values as `[new, old]`
pub fn record_changes<'a>(
    images: &'a [HeapImages<TupleView<'a>>],
    patches: &'a [[Vec<(usize, Datum)>; 2]],
    record_lsn: u64,
    commit_lsn: u64,
) -> Result<Vec<Change<'a>>, String> {
    images
        .iter()
        .enumerate()
        .map(|(i, h)| {
            if h.new.as_ref().is_some_and(|t| t.partial) {
                return Err(format!(
                    "Snowflake: partial update at {record_lsn:#X} lacks a predecessor image"
                ));
            }
            let (new_patch, old_patch) = patches
                .get(i)
                .map_or((&[][..], &[][..]), |[n, o]| (&n[..], &o[..]));
            Ok(Change {
                op: h.op,
                new: h.new.as_ref().map(|t| patched(t, new_patch)),
                old: h.old.as_ref().map(|t| patched(t, old_patch)),
                record_lsn,
                commit_lsn,
                ordinal: 0,
            })
        })
        .collect()
}

/// Image of a backfill tuple from a backup page or COPY, `patch` holding its
/// resolved external values
pub fn backfill_image<'a>(
    tuple: &'a BackfillTuple,
    patch: &'a [(usize, Datum)],
    rel: &RelDescriptor,
) -> Result<Vec<DatumRef<'a>>, String> {
    let mut datums = match &tuple.data {
        TupleData::Heap(_) => {
            let view = tuple
                .view(rel)
                .map_err(|e| format!("Snowflake: {} tuple decode: {e}", rel.rel_name))?
                .expect("heap tuple has a view");
            view.datums
        }
        TupleData::Copy(row) => (0..rel.attributes.len())
            .map(|i| copy_slot(row, rel, i))
            .collect(),
    };
    for (idx, value) in patch {
        if let Some(slot) = datums.get_mut(*idx) {
            *slot = value.view();
        }
    }
    Ok(datums)
}

/// A backfill tuple as the insert it stands for
pub fn backfill_change<'a>(
    tuple: &'a BackfillTuple,
    patch: &'a [(usize, Datum)],
    rel: &RelDescriptor,
    ordinal: u32,
) -> Result<Change<'a>, String> {
    Ok(Change {
        op: HeapOp::Insert,
        new: Some(backfill_image(tuple, patch, rel)?),
        old: None,
        record_lsn: tuple.source_lsn,
        // Backfill rows stand at their snapshot position
        commit_lsn: tuple.source_lsn,
        ordinal,
    })
}
