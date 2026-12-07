//! k16 fork: per-tuple TOAST resolution for Snowflake's pending-visibility
//! capture, attached to `emit::pipeline::bootstrap` as its `snowflake` child
//! module. Upstream resolves bootstrap TOAST in batches (`resolve_batch`); the
//! Snowflake capture resolves one tuple at a time. See FORK.md.

use super::*;

/// Values for `tuple`'s mapped external TOAST pointers, as a patch over its
/// image: fetched from the store, or NULL-filled past the value cap or
/// without a store. Empty when the image holds no mapped pointer
pub(crate) async fn resolve_or_fill_toast(
    tuple: &BackfillTuple,
    rel: &RelDescriptor,
    mapping: &TableMapping,
    resolver: &ToastResolver,
) -> Result<Vec<(usize, Datum)>, String> {
    let sites = match tuple.view(rel).map_err(|e| decode_err(rel, e))? {
        Some(view) => mapped_pointers(&view, mapping),
        None => Vec::new(),
    };
    if sites.is_empty() {
        return Ok(Vec::new());
    }
    if !resolver.stores_chunks() {
        return fill_toast(sites, resolver);
    }
    let mut sites = sites;
    check_value_caps(
        sites.iter().map(|site| site.p),
        resolver.inline_value_max(),
        resolver.overflow(),
    )
    .map_err(|e| format!("bootstrap: {e}"))?;
    let mut patch = Vec::with_capacity(sites.len());
    fill_oversize(&mut sites, &mut patch, resolver);
    for site in &sites {
        let fetched = resolver
            .fetch_value(
                tuple.rfn.db_node,
                site.p.va_toastrelid,
                site.p.va_valueid,
                tuple.source_lsn,
                pointer_extsize(&site.p),
            )
            .await
            .map_err(|e| format!("bootstrap: toast store fetch: {e}"))?;
        let target = &mapping.columns[site.col].target_name;
        let (column, _) = apply_fetched(fetched, &site.p, rel, target, resolver)?;
        patch.push((site.idx, column));
    }
    Ok(patch)
}
