// k16 fork: Snowflake planning tests, included into `plan_spool::tests` for
// its fixtures. See FORK.md.

/// A resident-only (Snowflake) plan keeps its records as pending segments,
/// each recounting to the rows planning placed, and fails rather than spill
/// past its limit
#[test]
fn snowflake_plan_stays_resident_or_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let d = descriptor(16500);
    let writer = |name: &str, limit: u64| {
        let mut w = PlanWriter::create(tmp.path().join(name), 1 << 20, DEFAULT_PLAN_MEM_MAX)
            .deferring()
            .with_segment_limits(2, usize::MAX)
            .for_commit(42);
        w.keep_resident(limit);
        w
    };
    let mut w = writer("resident.plan", u64::MAX);
    for v in 0..64 {
        push(&mut w, &d, heap(&d, 100 + v as u64, v), Some(route())).unwrap();
    }
    let plan = w.seal(0x2000, 42).unwrap();
    assert!(plan.path().is_none(), "resident plan never spills");
    let mut rd = plan.replay().unwrap();
    let mut seen = 0;
    while let Some(PlanItem::Segment(s)) = rd.next_item().unwrap() {
        let SegmentBody::Pending(records) = s.body else {
            panic!("resident plan holds records")
        };
        let counted: u64 = records
            .into_heaps()
            .iter()
            .map(|h| h.planned_rows().unwrap())
            .sum();
        assert_eq!(counted, s.rows);
        seen += counted;
    }
    assert_eq!(seen, 64);

    let mut w = writer("small.plan", 64);
    let mut failed = None;
    for v in 0..64 {
        if let Err(e) = push(&mut w, &d, heap(&d, 100 + v as u64, v), Some(route())) {
            failed = Some(e);
            break;
        }
    }
    let err = match failed {
        Some(e) => e,
        None => w.seal(0x2000, 42).err().expect("plan past its limit"),
    };
    assert!(
        matches!(err, PlanSpoolError::Resident { cap: 64, .. }),
        "{err}"
    );
    assert!(err.to_string().contains("resident_payload_max"), "{err}");
}

/// A Snowflake route keeps deletes even where no delete marker column lands
/// them, so planning counts and carries every DELETE
#[test]
fn snowflake_routes_keep_deletes_without_a_marker() {
    let freeze = |keeps_deletes| {
        RouteSnapshot::freeze(
            route().mapping.clone(),
            Arc::default(),
            crate::mapping::RowPolicy {
                system: Arc::new(crate::mapping::SystemColumns {
                    is_deleted: None,
                    ..Default::default()
                }),
                keeps_deletes,
                ..Default::default()
            },
        )
    };
    assert!(freeze(false).drops_deletes());
    assert!(!freeze(true).drops_deletes());
}
