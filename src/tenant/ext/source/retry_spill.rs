use super::*;
use crate::record::{AffectedOid, BoundaryInfo, BoundaryKind, Route};
use crate::snowflake::config::AckAfter;
use crate::snowflake::retry::RetryStats;
use crate::xact::spill::{
    Cursor, RawRecord, decode_raw, encode_raw_into, push_u8, push_u16, push_u32, push_u64,
};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use tokio::sync::{Notify, watch};
use walrus::pg::walparser::RelFileNode;

#[derive(Clone, Default)]
pub(in crate::source::queueing_record_sink) struct Overflow(Arc<OnceLock<Arc<Spill>>>);

pub(in crate::source::queueing_record_sink) struct Spill {
    directory: PathBuf,
    ack_after: AckAfter,
    status: watch::Receiver<RetryStats>,
    prescan: Option<Prescan>,
    pending: AtomicU64,
    progress: Notify,
    available: Notify,
    files: StdMutex<Files>,
}

impl QueueingRecordSink {
    pub fn enable_retry_spill(
        &mut self,
        directory: PathBuf,
        status: watch::Receiver<RetryStats>,
        ack_after: AckAfter,
    ) {
        if let Some(registry) = self.span_registry.take() {
            let prescan = self.prescan.take();
            self.prescan = Some(Arc::new(move |record| {
                let xid = record.parsed.header.xact_id;
                registry.open(xid, record.source_lsn);
                registry.note_shipped(xid);
                if let Some(scan) = &prescan {
                    scan(record);
                }
            }));
        }
        self.overflow.0.get_or_init(|| {
            Arc::new(Spill {
                directory,
                ack_after,
                status,
                prescan: self.prescan.clone(),
                pending: AtomicU64::new(0),
                progress: Notify::new(),
                available: Notify::new(),
                files: StdMutex::default(),
            })
        });
    }
}

impl Overflow {
    pub(in crate::source::queueing_record_sink) async fn destination(
        &self,
        tx: &mpsc::Sender<Batch>,
        ready: Option<&AtomicBool>,
    ) -> Option<&Arc<Spill>> {
        let spill = self.0.get()?;
        let backlog = spill.pending.load(Ordering::Acquire) > 0;
        if !backlog && tx.capacity() > 0 {
            return None;
        }
        let mut status = spill.status.clone();
        tokio::select! {
            biased;
            () = tx.closed() => None,
            _ = tx.reserve(), if !backlog => None,
            Ok(_) = status.wait_for(|s| {
                let starting = ready.is_some_and(|flag| !flag.load(Ordering::Acquire));
                s.failed == 0 && (s.transient > 0 || starting)
            }) => Some(spill),
            () = spill.progress.notified(), if backlog => {
                (spill.pending.load(Ordering::Acquire) > 0).then_some(spill)
            }
        }
    }

    pub(in crate::source::queueing_record_sink) fn progress(&self) {
        if let Some(spill) = self.0.get()
            && spill.pending.load(Ordering::Acquire) > 0
        {
            spill.progress.notify_one();
        }
    }

    pub(in crate::source::queueing_record_sink) fn discard(&self, in_flight: &AtomicU64) {
        if let Some(spill) = self.0.get() {
            in_flight.fetch_sub(spill.pending.swap(0, Ordering::AcqRel), Ordering::Relaxed);
        }
    }

    pub(in crate::source::queueing_record_sink) async fn receive(
        &self,
        rx: &mut mpsc::Receiver<Batch>,
        idle: Duration,
    ) -> Result<Result<Option<Batch>, tokio::time::error::Elapsed>, SinkError> {
        let Some(spill) = self.0.get() else {
            return Ok(tokio::time::timeout(idle, rx.recv()).await);
        };
        loop {
            if spill.ack_after == AckAfter::Apply && spill.status.borrow().transient != 0 {
                let mut status = spill.status.clone();
                let _ = status.wait_for(|s| s.transient == 0 || s.failed != 0).await;
            }
            if spill.pending.load(Ordering::Acquire) > 0 && rx.is_empty() {
                return spill.read().await.map(|batch| Ok(Some(batch)));
            }
            tokio::select! {
                () = spill.available.notified() => {},
                received = tokio::time::timeout(idle, rx.recv()) => {
                    if !matches!(received, Ok(None)) || spill.pending.load(Ordering::Acquire) == 0 {
                        return Ok(received);
                    }
                }
            }
        }
    }
}

impl Spill {
    pub(in crate::source::queueing_record_sink) async fn write(
        self: &Arc<Self>,
        sink: &QueueingRecordSink,
        records: Vec<Record<'static>>,
        skipped: u64,
        skipped_lsn: u64,
    ) -> Result<(), SinkError> {
        let spill = self.clone();
        let count = records.len() as u64 + skipped;
        let result = tokio::task::spawn_blocking(move || {
            let bytes = encode(&records, skipped, skipped_lsn);
            let mut files = spill
                .files
                .lock()
                .map_err(SinkError::ctx("lock tenant retry spill"))?;
            files.append(&spill.directory, &bytes)?;
            spill.pending.fetch_add(count, Ordering::Release);
            spill.available.notify_one();
            Ok(())
        })
        .await
        .map_err(SinkError::ctx("write tenant retry spill"))
        .and_then(|result| result);
        if result.is_err() {
            sink.in_flight.fetch_sub(count, Ordering::Relaxed);
        }
        if !sink.worker_alive() {
            sink.overflow.discard(&sink.in_flight);
            return Err(sink.worker_stopped());
        }
        result
    }

    async fn read(self: &Arc<Self>) -> Result<Batch, SinkError> {
        let spill = self.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = spill
                .files
                .lock()
                .map_err(SinkError::ctx("lock tenant retry spill"))?
                .next()?;
            let batch = decode(&bytes, spill.prescan.as_ref())
                .map_err(SinkError::ctx("decode tenant retry spill"))?;
            let count = batch.len + batch.skipped;
            if spill.pending.fetch_sub(count, Ordering::AcqRel) == count {
                spill.progress.notify_one();
            }
            Ok(batch)
        })
        .await
        .map_err(SinkError::ctx("read tenant retry spill"))?
    }
}

#[derive(Default)]
struct Files {
    reader: Option<(File, u64)>,
    writer: Option<(File, u64)>,
}

impl Files {
    fn append(&mut self, directory: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let (file, count) = if let Some(ref mut writer) = self.writer {
            writer
        } else {
            let path = directory.join(format!("retry-{}", uuid::Uuid::new_v4()));
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)?;
            std::fs::remove_file(path)?;
            self.writer.insert((file, 0))
        };
        let len = (bytes.len() as u64).to_le_bytes();
        file.write_all(&len)?;
        file.write_all(&crc32c::crc32c(&len).to_le_bytes())?;
        file.write_all(&crc32c::crc32c(bytes).to_le_bytes())?;
        file.write_all(bytes)?;
        *count += 1;
        Ok(())
    }

    fn next(&mut self) -> std::io::Result<Vec<u8>> {
        let (file, left) = if let Some(ref mut reader) = self.reader {
            reader
        } else {
            let (mut file, count) = self
                .writer
                .take()
                .ok_or_else(|| std::io::Error::other("empty tenant retry spill"))?;
            file.rewind()?;
            self.reader.insert((file, count))
        };
        let mut header = [0; 16];
        file.read_exact(&mut header)?;
        let mut len = [0; 8];
        len.copy_from_slice(&header[..8]);
        if crc32c::crc32c(&len).to_le_bytes() != header[8..12] {
            return Err(std::io::Error::other(
                "tenant retry spill length checksum mismatch",
            ));
        }
        let len = usize::try_from(u64::from_le_bytes(len)).map_err(std::io::Error::other)?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)?;
        if crc32c::crc32c(&bytes).to_le_bytes() != header[12..] {
            return Err(std::io::Error::other(
                "tenant retry spill payload checksum mismatch",
            ));
        }
        *left -= 1;
        if *left == 0 {
            self.reader = None;
        }
        Ok(bytes)
    }
}

fn encode(records: &[Record<'_>], skipped: u64, skipped_lsn: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    let out = &mut bytes;
    push_u64(out, skipped);
    push_u64(out, skipped_lsn);
    push_u64(out, records.len() as u64);
    for r in records {
        let p = &r.parsed;
        encode_raw_into(out, &RawRecord::from_parsed(p, r.source_lsn, r.page_magic));
        push_u32(out, p.header.total_record_length);
        push_u64(out, p.header.prev_record_ptr);
        push_u32(out, p.header.crc32_hash);
        push_u32(out, p.main_data_len);
        push_u16(out, p.origin);
        push_u32(out, p.toplevel_xid);
        push_u64(out, r.next_lsn);
        push_u8(
            out,
            match r.route {
                Route::ToShadow => 0,
                Route::ToDecoder => 1,
                Route::ToBoth => 2,
            },
        );
        push_u8(out, r.defer_catalog_decode.into());
        push_u8(out, r.xact_db.is_some().into());
        if let Some(db) = r.xact_db {
            push_u32(out, db);
        }
        push_u8(out, r.aborted_tree.is_some().into());
        if let Some(tree) = &r.aborted_tree {
            encode_members(out, tree);
        }
        push_u8(out, r.boundary_info.is_some().into());
        if let Some(info) = &r.boundary_info {
            encode_boundary(out, info);
        }
    }
    bytes
}

fn decode(bytes: &[u8], prescan: Option<&Prescan>) -> anyhow::Result<Batch> {
    let mut c = Cursor::new(bytes);
    let skipped = c.u64()?;
    let skipped_lsn = c.u64()?;
    let len = c.u64()?;
    let mut records = Vec::with_capacity(usize::try_from(len)?);
    for _ in 0..len {
        let raw = decode_raw(&mut c)?;
        let mut parsed = raw.to_xlog_record().into_owned();
        parsed.header.total_record_length = c.u32()?;
        parsed.header.prev_record_ptr = c.u64()?;
        parsed.header.crc32_hash = c.u32()?;
        parsed.main_data_len = c.u32()?;
        parsed.origin = c.u16()?;
        parsed.toplevel_xid = c.u32()?;
        let record = Record {
            parsed,
            source_lsn: raw.source_lsn,
            page_magic: raw.page_magic,
            next_lsn: c.u64()?,
            route: match c.u8()? {
                0 => Route::ToShadow,
                1 => Route::ToDecoder,
                2 => Route::ToBoth,
                _ => anyhow::bail!("unknown route in tenant retry spill"),
            },
            defer_catalog_decode: c.u8()? != 0,
            xact_db: (c.u8()? != 0).then(|| c.u32()).transpose()?,
            aborted_tree: (c.u8()? != 0)
                .then(|| decode_members(&mut c))
                .transpose()?
                .map(Arc::new),
            boundary_info: (c.u8()? != 0)
                .then(|| decode_boundary(&mut c))
                .transpose()?
                .map(Arc::new),
        };
        if let Some(scan) = prescan {
            scan(&record);
        }
        records.push(record);
    }
    Ok(Batch {
        shipped: Instant::now(),
        records: Records::Ready(records),
        len,
        skipped,
        skipped_lsn,
    })
}

fn encode_members(out: &mut Vec<u8>, members: &[u32]) {
    push_u64(out, members.len() as u64);
    for &member in members {
        push_u32(out, member);
    }
}

fn decode_members(c: &mut Cursor<'_>) -> crate::xact::spill::Result<Vec<u32>> {
    (0..c.u64()?).map(|_| c.u32()).collect()
}

fn encode_boundary(out: &mut Vec<u8>, info: &BoundaryInfo) {
    push_u32(out, info.drain_xid);
    push_u64(out, info.tree_first_touch);
    push_u64(out, info.oids.len() as u64);
    for oid in &info.oids {
        push_u32(out, oid.oid);
        push_u8(out, oid.pg_class_touch.is_some().into());
        if let Some(lsn) = oid.pg_class_touch {
            push_u64(out, lsn);
        }
    }
    push_u8(out, info.capture_all.into());
    push_u32(out, info.db_oid);
    match info.kind {
        BoundaryKind::Commit => push_u8(out, 0),
        BoundaryKind::Command { writer_xid } => {
            push_u8(out, 1);
            push_u32(out, writer_xid);
        }
    }
    encode_members(out, &info.members);
    push_u8(out, info.stats_only.into());
    for rows in [&info.preceding_rows, &info.following_rows] {
        push_u8(out, rows.is_some().into());
        if let Some(rows) = rows {
            push_u64(out, rows.len() as u64);
            for row in rows {
                push_u32(out, row.spc_node);
                push_u32(out, row.db_node);
                push_u32(out, row.rel_node);
            }
        }
    }
}

fn decode_boundary(c: &mut Cursor<'_>) -> crate::xact::spill::Result<BoundaryInfo> {
    use crate::xact::spill::Result;
    let drain_xid = c.u32()?;
    let tree_first_touch = c.u64()?;
    let oids = (0..c.u64()?)
        .map(|_| {
            Ok(AffectedOid {
                oid: c.u32()?,
                pg_class_touch: (c.u8()? != 0).then(|| c.u64()).transpose()?,
            })
        })
        .collect::<Result<_>>()?;
    let capture_all = c.u8()? != 0;
    let db_oid = c.u32()?;
    let kind = if c.u8()? == 0 {
        BoundaryKind::Commit
    } else {
        BoundaryKind::Command {
            writer_xid: c.u32()?,
        }
    };
    let members = decode_members(c)?;
    let stats_only = c.u8()? != 0;
    let mut rows = || -> Result<Option<Vec<RelFileNode>>> {
        if c.u8()? == 0 {
            return Ok(None);
        }
        (0..c.u64()?)
            .map(|_| {
                Ok(RelFileNode {
                    spc_node: c.u32()?,
                    db_node: c.u32()?,
                    rel_node: c.u32()?,
                })
            })
            .collect::<Result<_>>()
            .map(Some)
    };
    Ok(BoundaryInfo {
        drain_xid,
        tree_first_touch,
        oids,
        capture_all,
        db_oid,
        kind,
        members,
        stats_only,
        preceding_rows: rows()?,
        following_rows: rows()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;
    use walrus::pg::walparser::XLogRecordBlock;

    #[tokio::test]
    async fn a_spill_finishing_after_the_channel_drains_wakes_the_idle_reader() {
        struct Idle;
        impl RecordSink for Idle {
            fn on_record<'a>(
                &'a mut self,
                _: &'a Record<'a>,
            ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
                Box::pin(Done)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let mut sink =
            QueueingRecordSink::spawn_with_idle(Idle, 1, 1, Duration::from_secs(60), None);
        let (_tx, status) = watch::channel(RetryStats::default());
        sink.enable_retry_spill(dir.path().to_owned(), status, AckAfter::Apply);
        tokio::task::yield_now().await;
        sink.in_flight.fetch_add(2, Ordering::Relaxed);
        sink.overflow
            .0
            .get()
            .unwrap()
            .write(&sink, vec![Record::default()], 1, 2)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while sink.processed() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(sink.in_flight(), 0);
        sink.close().await.unwrap();
    }

    #[test]
    fn spill_preserves_wal_headers_images_and_catalog_boundaries() {
        let node = RelFileNode {
            spc_node: 11,
            db_node: 9,
            rel_node: 101,
        };
        let mut record = Record {
            source_lsn: 100,
            next_lsn: 120,
            page_magic: 0xD119,
            route: Route::ToBoth,
            defer_catalog_decode: true,
            xact_db: Some(9),
            aborted_tree: Some(Arc::new(vec![12, 13])),
            ..Default::default()
        };
        let p = &mut record.parsed;
        p.header.xact_id = 13;
        p.header.total_record_length = 51;
        p.header.crc32_hash = 1024;
        p.header.prev_record_ptr = 80;
        p.toplevel_xid = 11;
        p.origin = 2;
        p.main_data = vec![1, 3, 5].into();
        p.main_data_len = 3;
        let mut block = XLogRecordBlock::default();
        block.header.location.rel = node;
        block.header.location.block_no = 3;
        block.image = vec![8; 8192].into();
        block.data = vec![7; 13].into();
        p.blocks.push(block);
        for kind in [
            BoundaryKind::Commit,
            BoundaryKind::Command { writer_xid: 13 },
        ] {
            record.boundary_info = Some(Arc::new(BoundaryInfo {
                oids: vec![
                    AffectedOid {
                        oid: 101,
                        pg_class_touch: Some(82),
                    },
                    AffectedOid {
                        oid: 102,
                        pg_class_touch: None,
                    },
                ],
                drain_xid: 11,
                tree_first_touch: 80,
                capture_all: false,
                db_oid: 9,
                kind,
                members: vec![11, 12, 13],
                stats_only: true,
                preceding_rows: Some(vec![node]),
                following_rows: None,
            }));
            let bytes = encode(std::slice::from_ref(&record), 2, 151);
            assert!(decode(&bytes[..bytes.len() - 1], None).is_err());
            let batch = decode(&bytes, None).unwrap();
            assert_eq!((batch.len, batch.skipped, batch.skipped_lsn), (1, 2, 151));
            let Records::Ready(records) = batch.records else {
                panic!()
            };
            let copy = &records[0];
            assert_eq!(copy.boundary_info, record.boundary_info);
            assert_eq!(copy.aborted_tree, record.aborted_tree);
            assert_eq!(copy.parsed.header, record.parsed.header);
            assert_eq!(copy.parsed.toplevel_xid, record.parsed.toplevel_xid);
            assert_eq!(copy.parsed.origin, record.parsed.origin);
            assert_eq!(copy.parsed.blocks[0].image, record.parsed.blocks[0].image);
            assert_eq!(copy.parsed.blocks[0].data, record.parsed.blocks[0].data);
            assert_eq!(copy.parsed.blocks[0].header.location.rel, node);
            assert_eq!(encode(&records, 2, 151), bytes);
        }
    }

    #[test]
    fn spill_rotates_without_leaving_files_and_refuses_corrupt_frames() {
        let dir = tempfile::tempdir().unwrap();
        let mut files = Files::default();
        assert!(files.append(&dir.path().join("missing"), &[99]).is_err());
        files.append(dir.path(), &[1]).unwrap();
        files.append(dir.path(), &[2]).unwrap();
        assert_eq!(files.next().unwrap(), [1]);
        files.append(dir.path(), &[3]).unwrap();
        assert_eq!(files.next().unwrap(), [2]);
        assert_eq!(files.next().unwrap(), [3]);
        assert!(files.reader.is_none() && files.writer.is_none());
        assert!(
            files
                .next()
                .unwrap_err()
                .to_string()
                .contains("empty tenant retry spill")
        );
        for offset in [0, 16] {
            let mut files = Files::default();
            files.append(dir.path(), &[4]).unwrap();
            files
                .writer
                .as_ref()
                .unwrap()
                .0
                .write_all_at(&[9], offset)
                .unwrap();
            assert!(files.next().unwrap_err().to_string().contains("checksum"));
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
