use super::types::*;
use crate::decode::datum::{Datum, DatumRef, build};
use crate::decode::heap_decoder::HeapOp;
use crate::ops::oracle::OracleCell;
use crate::schema::*;

fn attr(n: i16, name: &str, oid: u32, not_null: bool) -> RelAttr {
    RelAttr {
        attnum: n,
        name: name.into(),
        type_oid: oid,
        typmod: -1,
        not_null,
        dropped: false,
        type_name: String::new(),
        type_byval: true,
        type_len: 4,
        type_align: b'i',
        type_storage: b'p',
        missing_default: None,
        domain_elem: None,
    }
}
fn desc() -> RelDescriptor {
    RelDescriptor {
        ancestors: Vec::new(),
        rfn: Default::default(),
        oid: 1,
        toast_oid: 0,
        namespace_oid: 1,
        rel_name: RelName::new("public", "t"),
        kind: b'r',
        persistence: b'p',
        replident: ReplIdent::Default {
            pk_attnums: Some(vec![1]),
        },
        attributes: vec![
            attr(1, "id", INT8OID, true),
            attr(2, "value", TEXTOID, false),
        ],
    }
}
fn lineage() -> Lineage<'static> {
    Lineage {
        source_identity: "source",
        relation_incarnation: 1,
        load_generation: 0,
    }
}
fn insert(new: Vec<DatumRef<'_>>) -> Change<'_> {
    Change {
        op: HeapOp::Insert,
        new: Some(new),
        old: None,
        record_lsn: 2,
        commit_lsn: 3,
        ordinal: 0,
    }
}
/// Rows of one change, rendering nothing
fn rows(schema: &TableSchema, d: &RelDescriptor, change: Change<'_>) -> Vec<SnowflakeRow> {
    futures::executor::block_on(change_rows(schema, d, &[change], lineage(), None)).unwrap()
}
fn column(oid: u32) -> SnowflakeColumn {
    SnowflakeColumn {
        attnum: 1,
        source_name: "c".into(),
        name: "C".into(),
        type_oid: oid,
        data_type: type_for(oid, -1),
        not_null: false,
    }
}
/// Value of one stored datum for a column typed `oid`
fn value(oid: u32, datum: &Datum) -> SnowflakeValue {
    let a = attr(1, "c", oid, false);
    match cell(datum.view(), &a, &column(oid)).unwrap() {
        Some(Cell::Value(v)) => v,
        other => panic!("oid {oid}: {other:?}"),
    }
}

#[test]
fn schema_rejects_missing_or_nullable_key() {
    let mut d = desc();
    d.replident = ReplIdent::Nothing;
    assert!(TableSchema::from_descriptor(&d, "DB", "T", &[]).is_err());
    d = desc();
    d.attributes[0].not_null = false;
    assert!(TableSchema::from_descriptor(&d, "DB", "T", &[]).is_err());
}

#[test]
fn absent_is_distinct_from_null() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let id = build::int8(7);
    assert!(image_cells(&s, &d, &[id.view(), DatumRef::Absent], false).is_err());
    let cells = image_cells(&s, &d, &[id.view(), DatumRef::Null], false).unwrap();
    assert_eq!(cells[1], Cell::Value(SnowflakeValue::Null));
    // A delete's image omits non-key columns
    let cells = image_cells(&s, &d, &[id.view(), DatumRef::Absent], true).unwrap();
    assert_eq!(cells[1], Cell::Value(SnowflakeValue::Null));
}

#[test]
fn event_id_changes_with_ordinal() {
    let s = TableSchema::from_descriptor(&desc(), "DB", "T", &[]).unwrap();
    let values = vec![SnowflakeValue::Number("7".into()), SnowflakeValue::Null];
    let at = |ordinal| RowAt {
        commit_lsn: 3,
        record_lsn: 2,
        ordinal,
    };
    let a = SnowflakeRow::from_values(&s, values.clone(), lineage(), at(0), false).unwrap();
    let b = SnowflakeRow::from_values(&s, values, lineage(), at(1), false).unwrap();
    assert_ne!(a.event_id, b.event_id);
    assert_eq!(a.values[1], SnowflakeValue::Null);
}

/// Pinned so a change to the value path can't silently re-key rows already
/// in the warehouse: redelivery must produce the same key and event id
#[test]
fn event_id_is_stable() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let (id, value) = (build::int8(7), build::text("x"));
    let row = rows(&s, &d, insert(vec![id.view(), value.view()])).remove(0);
    assert_eq!(row.key, r#"["1:d:7"]"#);
    assert_eq!((row.commit_lsn, row.record_lsn, row.row_ordinal), (3, 2, 0));
    assert_eq!(
        row.event_id,
        "34443e97f6611af68512ab150b97f16003bfa86d23ddd88a15a884864bb0be71"
    );
}

#[test]
fn changed_key_emits_tombstone_then_new_row() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let (old_id, new_id, value) = (build::int8(7), build::int8(8), build::text("new"));
    let change = Change {
        op: HeapOp::Update,
        new: Some(vec![new_id.view(), value.view()]),
        old: Some(vec![old_id.view(), DatumRef::Absent]),
        record_lsn: 2,
        commit_lsn: 3,
        ordinal: 0,
    };
    let rows = rows(&s, &d, change);
    assert_eq!(rows.len(), 2);
    assert!(rows[0].deleted);
    assert_eq!(rows[0].values[1], SnowflakeValue::Null);
    assert!(!rows[1].deleted);
    assert_ne!(rows[0].event_id, rows[1].event_id);
}

#[test]
fn update_keeping_its_key_writes_one_row() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let (id, value) = (build::int8(7), build::text("new"));
    // REPLICA IDENTITY FULL logs the old image even when the key holds
    let change = Change {
        op: HeapOp::Update,
        new: Some(vec![id.view(), value.view()]),
        old: Some(vec![id.view(), DatumRef::Null]),
        record_lsn: 2,
        commit_lsn: 3,
        ordinal: 0,
    };
    let rows = rows(&s, &d, change);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].deleted);
    assert_eq!(rows[0].values[1], SnowflakeValue::Text("new".into()));
}

#[test]
fn row_ends_follow_each_change() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let (a, b, c, value) = (
        build::int8(7),
        build::int8(8),
        build::int8(9),
        build::text("v"),
    );
    let update = |old, new| Change {
        op: HeapOp::Update,
        new: Some(vec![new, value.view()]),
        old: Some(vec![old, DatumRef::Null]),
        record_lsn: 2,
        commit_lsn: 3,
        ordinal: 0,
    };
    // A moved key writes two rows, a kept key one
    let changes = [
        insert(vec![a.view(), value.view()]),
        update(a.view(), b.view()),
        update(b.view(), b.view()),
        insert(vec![c.view(), value.view()]),
    ];
    let (rows, ends) =
        futures::executor::block_on(change_rows_ending(&s, &d, &changes, lineage(), None)).unwrap();
    assert_eq!(ends, [1, 3, 4, 5]);
    assert_eq!(rows.len(), 5);
    assert!(rows[1].deleted);
}

#[test]
fn staged_bytes_count_converted_values() {
    let row = |values| SnowflakeRow {
        values,
        key: "k".into(),
        source_identity: "s".into(),
        relation_incarnation: 1,
        load_generation: 0,
        commit_lsn: 3,
        record_lsn: 2,
        row_ordinal: 0,
        event_id: "e".into(),
        deleted: false,
    };
    let base = row(vec![]).staged_bytes();
    let values = vec![
        SnowflakeValue::Null,
        SnowflakeValue::Boolean(true),
        SnowflakeValue::Float(0.5),
        SnowflakeValue::Binary(vec![0; 10]),
        SnowflakeValue::Number("123".into()),
        SnowflakeValue::Text("four".into()),
        SnowflakeValue::Date("2026-12-01".into()),
        SnowflakeValue::Time("12:00:00".into()),
        SnowflakeValue::TimestampNtz("x".into()),
        SnowflakeValue::TimestampTz("yz".into()),
    ];
    // Binary stages as hex, at twice its bytes
    assert_eq!(
        row(values).staged_bytes() - base,
        1 + 24 + 20 + 3 + 4 + 10 + 8 + 1 + 2
    );
}

#[test]
fn delete_tombstones_its_old_image() {
    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let id = build::int8(7);
    let change = Change {
        op: HeapOp::Delete,
        new: None,
        old: Some(vec![id.view(), DatumRef::Absent]),
        record_lsn: 2,
        commit_lsn: 3,
        ordinal: 0,
    };
    let rows = rows(&s, &d, change);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].deleted);
    assert_eq!(rows[0].values[0], SnowflakeValue::Number("7".into()));
}

#[test]
fn timetz_text_preserves_second_offset() {
    assert_eq!(
        value(TIMETZOID, &build::timetz(3_600_000_000, -19_830)),
        SnowflakeValue::Text("01:00:00.000000+05:30:30".into())
    );
}

#[test]
fn temporal_values_keep_snowflake_text() {
    assert_eq!(
        value(DATEOID, &build::date(0)),
        SnowflakeValue::Date("2000-01-01".into())
    );
    assert_eq!(
        value(TIMEOID, &build::micros(3_723_000_001)),
        SnowflakeValue::Time("01:02:03.000001".into())
    );
    assert_eq!(
        value(TIMESTAMPOID, &build::micros(86_400_000_000)),
        SnowflakeValue::TimestampNtz("2000-01-02 00:00:00.000000".into())
    );
    assert_eq!(
        value(TIMESTAMPTZOID, &build::micros(86_400_000_000)),
        SnowflakeValue::TimestampTz("2000-01-02 00:00:00.000000 +00:00".into())
    );
    // Infinity is outside Snowflake's range
    let a = attr(1, "c", DATEOID, false);
    assert!(cell(build::date(i32::MAX).view(), &a, &column(DATEOID)).is_err());
}

#[test]
fn floating_signed_zero_has_one_replication_key() {
    let mut d = desc();
    d.attributes[0].type_oid = FLOAT8OID;
    let schema = TableSchema::from_descriptor(&d, "PUBLIC", "T", &[]).unwrap();
    let row = |zero: f64| {
        let id = Datum::fixed(&zero.to_le_bytes());
        rows(&schema, &d, insert(vec![id.view(), DatumRef::Null])).remove(0)
    };
    assert_eq!(row(0.0).key, row(-0.0).key);
    assert_eq!(row(0.0).event_id, row(-0.0).event_id);
    // NaN has no Snowflake FLOAT
    let a = attr(1, "c", FLOAT8OID, false);
    let nan = Datum::fixed(&f64::NAN.to_le_bytes());
    assert!(cell(nan.view(), &a, &column(FLOAT8OID)).is_err());
}

#[test]
fn key_encoding_obeys_numeric_and_blank_padded_equality() {
    for (oid, left, right) in [
        (NUMERICOID, build::numeric("1.00"), build::numeric("1.0")),
        (BPCHAROID, build::text("key "), build::text("key")),
    ] {
        let mut d = desc();
        d.attributes[0].type_oid = oid;
        let schema = TableSchema::from_descriptor(&d, "PUBLIC", "T", &[]).unwrap();
        let key = |id: &Datum| {
            rows(&schema, &d, insert(vec![id.view(), DatumRef::Null]))
                .remove(0)
                .key
        };
        assert_eq!(key(&left), key(&right));
    }
    let mut d = desc();
    d.attributes[0].type_oid = INTERVALOID;
    assert!(TableSchema::from_descriptor(&d, "PUBLIC", "T", &[]).is_err());
}

#[test]
fn numeric_respects_declared_precision() {
    let mut a = attr(1, "c", NUMERICOID, false);
    // numeric(5,2)
    a.typmod = ((5 << 16) | 2) + 4;
    let mut c = column(NUMERICOID);
    c.data_type = type_for(NUMERICOID, a.typmod);
    let read = |text: &str| cell(build::numeric(text).view(), &a, &c);
    assert_eq!(
        read("123.45").unwrap(),
        Some(Cell::Value(SnowflakeValue::Number("123.45".into())))
    );
    assert!(read("1234.5").is_err());
    assert!(read("NaN").is_err());
    // Unconstrained numeric keeps PostgreSQL's text, specials included
    assert_eq!(
        value(NUMERICOID, &build::numeric("NaN")),
        SnowflakeValue::Text("NaN".into())
    );
}

/// System types the heap decoder now reads natively still land as the
/// `VARCHAR` text PostgreSQL prints for them
#[test]
fn natively_decoded_system_types_render_typoutput_text() {
    let text = |oid, d: Datum| match value(oid, &d) {
        SnowflakeValue::Text(s) => s,
        other => panic!("oid {oid}: {other:?}"),
    };
    assert_eq!(text(XIDOID, build::oid(4_000_000_000)), "4000000000");
    assert_eq!(text(CIDOID, build::oid(7)), "7");
    assert_eq!(text(XID8OID, build::oid8(u64::MAX)), u64::MAX.to_string());
    assert_eq!(
        text(MACADDROID, Datum::fixed(&[0x08, 0, 0x2b, 1, 2, 0xab])),
        "08:00:2b:01:02:ab"
    );
    assert_eq!(
        text(
            MACADDR8OID,
            Datum::fixed(&[0x08, 0, 0x2b, 0xff, 0xfe, 1, 2, 3])
        ),
        "08:00:2b:ff:fe:01:02:03"
    );
    assert_eq!(
        text(
            UUIDOID,
            build::uuid([
                0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc,
                0xde, 0xf0
            ])
        ),
        "12345678-9abc-def0-1234-56789abcdef0"
    );
    assert_eq!(text(NAMEOID, build::name("pg")), "pg");
    assert_eq!(
        value(CHAROID, &Datum::fixed(b"a")),
        SnowflakeValue::Number("97".into())
    );
    assert_eq!(
        value(BOOLOID, &build::bool_(true)),
        SnowflakeValue::Boolean(true)
    );
    assert_eq!(
        value(BYTEAOID, &build::bytes([0u8, 1])),
        SnowflakeValue::Binary(vec![0, 1])
    );
}

/// `money` and `pg_lsn` go back to the oracle as the on-disk datum, so the
/// warehouse keeps the source's own typoutput rather than a local guess. So
/// do types without a local reader
#[test]
fn source_dependent_values_defer_to_the_oracle() {
    for (oid, d, raw) in [
        (
            MONEYOID,
            build::int8(-123_456),
            (-123_456i64).to_le_bytes().to_vec(),
        ),
        (
            PG_LSNOID,
            build::oid8(0x16_B374_D848),
            0x16_B374_D848u64.to_le_bytes().to_vec(),
        ),
        (99_999, build::bytes([1u8, 2, 3]), vec![1, 2, 3]),
    ] {
        let a = attr(1, "c", oid, false);
        assert_eq!(
            cell(d.view(), &a, &column(oid)).unwrap(),
            Some(Cell::Render(OracleCell::DiskRaw(raw))),
            "oid {oid}"
        );
        assert!(needs_oracle(&a), "oid {oid}");
    }
    assert!(!needs_oracle(&attr(1, "c", INT8OID, false)));
    // COPY keeps those types in `typsend` form
    let a = attr(1, "c", 99_999, false);
    assert_eq!(
        cell(DatumRef::Send(b"\x01"), &a, &column(99_999)).unwrap(),
        Some(Cell::Render(OracleCell::BinaryInput(vec![1])))
    );
    // Without a shadow the row can't render
    let mut d = desc();
    d.attributes[1].type_oid = MONEYOID;
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let (id, m) = (build::int8(1), build::int8(5));
    let err = futures::executor::block_on(change_rows(
        &s,
        &d,
        &[insert(vec![id.view(), m.view()])],
        lineage(),
        None,
    ))
    .unwrap_err();
    assert!(err.contains("no shadow oracle"), "{err}");
}

#[test]
fn fast_defaults_and_text_cells_read_locally() {
    let mut a = attr(1, "c", INT4OID, false);
    a.missing_default = Some(MissingDefault::Text("42".into()));
    assert_eq!(
        cell(DatumRef::Missing, &a, &column(INT4OID)).unwrap(),
        Some(Cell::Value(SnowflakeValue::Number("42".into())))
    );
    assert!(!needs_oracle(&a));
    // Text the type's parser rejects is an error, not a default
    assert!(cell(DatumRef::Text(b"x"), &a, &column(INT4OID)).is_err());
    let n = attr(1, "c", NUMERICOID, false);
    assert_eq!(
        cell(DatumRef::Text(b"1.50"), &n, &column(NUMERICOID)).unwrap(),
        Some(Cell::Value(SnowflakeValue::Text("1.50".into())))
    );
    let t = attr(1, "c", TEXTOID, false);
    assert_eq!(
        cell(DatumRef::Text(b"hi"), &t, &column(TEXTOID)).unwrap(),
        Some(Cell::Value(SnowflakeValue::Text("hi".into())))
    );
    // COPY's `::text` of an inet keeps a full-width mask; the stored-value
    // reader, like `inet_out`, drops it
    let inet = attr(1, "c", INETOID, false);
    for (copied, text) in [
        ("192.168.0.1/32", "192.168.0.1"),
        ("10.1.2.3/24", "10.1.2.3/24"),
        ("::1/128", "::1"),
        ("2001:db8::/32", "2001:db8::/32"),
    ] {
        assert_eq!(
            cell(DatumRef::Text(copied.as_bytes()), &inet, &column(INETOID)).unwrap(),
            Some(Cell::Value(SnowflakeValue::Text(text.into())))
        );
    }
    let stored = [crate::decode::codecs::PGSQL_AF_INET, 32, 192, 168, 0, 1];
    assert_eq!(
        cell(DatumRef::Varlena(&stored), &inet, &column(INETOID)).unwrap(),
        Some(Cell::Value(SnowflakeValue::Text("192.168.0.1".into())))
    );
    // cidr prints its mask either way
    let cidr = attr(1, "c", CIDROID, false);
    assert_eq!(
        cell(DatumRef::Text(b"10.0.0.1/32"), &cidr, &column(CIDROID)).unwrap(),
        Some(Cell::Value(SnowflakeValue::Text("10.0.0.1/32".into())))
    );
    // A timestamptz default spelled as text needs its typinput
    let mut ts = attr(1, "c", TIMESTAMPTZOID, false);
    ts.missing_default = Some(MissingDefault::Text("2026-09-22 00:00:00+00".into()));
    assert!(needs_oracle(&ts));
}

#[test]
fn conversion_errors_redact_row_values_and_keep_column_metadata() {
    let secret = "secret-ssn-123-45-6789";

    let a_int = attr(1, "ssn", INT4OID, false);
    let mut c_int = column(INT4OID);
    c_int.source_name = "ssn".into();
    let err = cell(DatumRef::Text(secret.as_bytes()), &a_int, &c_int).unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("ssn"), "{err}");
    assert!(err.contains(&INT4OID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("text", secret.as_bytes())),
        "{err}"
    );

    let a_ts = attr(1, "created_at", TIMESTAMPTZOID, false);
    let mut c_ts = column(TIMESTAMPTZOID);
    c_ts.source_name = "created_at".into();
    let err = cell(DatumRef::Text(secret.as_bytes()), &a_ts, &c_ts).unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("created_at"), "{err}");
    assert!(err.contains(&TIMESTAMPTZOID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("text", secret.as_bytes())),
        "{err}"
    );

    let mut a_num = attr(1, "account_balance", NUMERICOID, false);
    a_num.typmod = ((5 << 16) | 2) + 4;
    let mut c_num = column(NUMERICOID);
    c_num.source_name = "account_balance".into();
    c_num.data_type = type_for(NUMERICOID, a_num.typmod);
    let err = cell(DatumRef::Text(secret.as_bytes()), &a_num, &c_num).unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("account_balance"), "{err}");
    assert!(err.contains(&NUMERICOID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("text", secret.as_bytes())),
        "{err}"
    );

    let err = cell(build::numeric("987654321.12").view(), &a_num, &c_num).unwrap_err();
    assert!(!err.contains("987654321"), "{err}");
    assert!(err.contains("account_balance"), "{err}");
    assert!(err.contains(&NUMERICOID.to_string()), "{err}");
    assert!(err.contains("NUMBER(5,2)"), "{err}");
    assert!(
        err.contains(&redacted_value("numeric", b"987654321.12")),
        "{err}"
    );

    let a_text = attr(1, "ssn", TEXTOID, false);
    let mut c_mismatch = column(TEXTOID);
    c_mismatch.source_name = "ssn".into();
    c_mismatch.data_type = SnowflakeType::Boolean;
    let err = cell(DatumRef::Varlena(secret.as_bytes()), &a_text, &c_mismatch).unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("ssn"), "{err}");
    assert!(err.contains(&TEXTOID.to_string()), "{err}");
    assert!(err.contains("cannot be encoded losslessly"), "{err}");
    assert!(
        err.contains(&redacted_value("stored", secret.as_bytes())),
        "{err}"
    );

    let mut bad_utf8 = secret.as_bytes().to_vec();
    bad_utf8.push(0xff);
    let mut c_text = column(TEXTOID);
    c_text.source_name = "notes".into();
    let err = cell(DatumRef::Varlena(&bad_utf8), &a_text, &c_text).unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("notes"), "{err}");
    assert!(err.contains(&TEXTOID.to_string()), "{err}");
    assert!(err.contains(&redacted_value("bytes", &bad_utf8)), "{err}");

    let a_date = attr(1, "dob", DATEOID, false);
    let mut c_date = column(DATEOID);
    c_date.source_name = "dob".into();
    let days = 3_000_000i32;
    let err = cell(build::date(days).view(), &a_date, &c_date).unwrap_err();
    assert!(!err.contains("10213"), "{err}");
    assert!(err.contains("dob"), "{err}");
    assert!(err.contains(&DATEOID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("date", &days.to_le_bytes())),
        "{err}"
    );

    let a_time = attr(1, "at_time", TIMEOID, false);
    let mut c_time = column(TIMEOID);
    c_time.source_name = "at_time".into();
    let micros = 99_999_999_999i64;
    let err = cell(build::micros(micros).view(), &a_time, &c_time).unwrap_err();
    assert!(!err.contains("99999999999"), "{err}");
    assert!(err.contains("at_time"), "{err}");
    assert!(err.contains(&TIMEOID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("time", &micros.to_le_bytes())),
        "{err}"
    );

    let a_tz = attr(1, "at_timetz", TIMETZOID, false);
    let mut c_tz = column(TIMETZOID);
    c_tz.source_name = "at_timetz".into();
    let err = cell(build::timetz(0, 77_777).view(), &a_tz, &c_tz).unwrap_err();
    assert!(!err.contains("77777"), "{err}");
    assert!(err.contains("at_timetz"), "{err}");
    assert!(err.contains(&TIMETZOID.to_string()), "{err}");

    let a_f4 = attr(1, "ratio", FLOAT4OID, false);
    let mut c_f4 = column(FLOAT4OID);
    c_f4.source_name = "ratio".into();
    let err = cell(
        Datum::fixed(&f32::INFINITY.to_le_bytes()).view(),
        &a_f4,
        &c_f4,
    )
    .unwrap_err();
    assert!(err.contains("ratio"), "{err}");
    assert!(err.contains(&FLOAT4OID.to_string()), "{err}");
    assert!(
        err.contains(&redacted_value("float", &f32::INFINITY.to_le_bytes())),
        "{err}"
    );

    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let bad_change = Change {
        op: HeapOp::Insert,
        new: Some(vec![DatumRef::Text(secret.as_bytes()), DatumRef::Null]),
        old: None,
        record_lsn: 0xABCD,
        commit_lsn: 0xABCE,
        ordinal: 0,
    };
    let err = futures::executor::block_on(change_rows(&s, &d, &[bad_change], lineage(), None))
        .unwrap_err();
    assert!(!err.contains(secret), "{err}");
    assert!(err.contains("public.t"), "{err}");
    assert!(err.contains("0xABCD"), "{err}");
    assert!(err.contains("id"), "{err}");
    assert!(err.contains(&INT8OID.to_string()), "{err}");

    let null_key = Change {
        op: HeapOp::Insert,
        new: Some(vec![DatumRef::Null, DatumRef::Null]),
        old: None,
        record_lsn: 0xDEAD,
        commit_lsn: 0xDEAE,
        ordinal: 0,
    };
    let err =
        futures::executor::block_on(change_rows(&s, &d, &[null_key], lineage(), None)).unwrap_err();
    assert!(err.contains("public.t"), "{err}");
    assert!(err.contains("0xDEAD"), "{err}");
    assert!(err.contains("key column id is NULL"), "{err}");

    let missing_img = Change {
        op: HeapOp::Insert,
        new: None,
        old: None,
        record_lsn: 0xBEEF,
        commit_lsn: 0xBEF0,
        ordinal: 0,
    };
    let err = futures::executor::block_on(change_rows(&s, &d, &[missing_img], lineage(), None))
        .unwrap_err();
    assert!(err.contains("public.t"), "{err}");
    assert!(err.contains("0xBEEF"), "{err}");
    assert!(err.contains("WAL tuple image is missing"), "{err}");
}

#[test]
fn debug_formatting_redacts_row_values_and_keys() {
    let secret = "secret-ssn-123-45-6789";
    let values = [
        SnowflakeValue::Null,
        SnowflakeValue::Boolean(true),
        SnowflakeValue::Number("987654321".into()),
        SnowflakeValue::Float(12345.6789),
        SnowflakeValue::Binary(secret.as_bytes().to_vec()),
        SnowflakeValue::Text(secret.into()),
        SnowflakeValue::Date("2026-12-01".into()),
        SnowflakeValue::Time("12:34:56.789012".into()),
        SnowflakeValue::TimestampNtz("2026-12-01 12:34:56.000000".into()),
        SnowflakeValue::TimestampTz("2026-12-01 12:34:56.000000 +00:00".into()),
    ];
    for value in &values {
        let formatted = format!("{value:?}");
        for needle in [
            secret,
            "987654321",
            "12345.6789",
            "2026-12-01",
            "12:34:56",
            "115, 101, 99",
        ] {
            assert!(!formatted.contains(needle), "{formatted}");
        }
    }
    assert_eq!(format!("{:?}", SnowflakeValue::Null), "Null");
    assert_eq!(
        format!("{:?}", SnowflakeValue::Text(secret.into())),
        redacted_value("Text", secret.as_bytes())
    );

    let cells = [
        Cell::Value(SnowflakeValue::Text(secret.into())),
        Cell::Render(OracleCell::Default),
        Cell::Render(OracleCell::DiskRaw(secret.as_bytes().to_vec())),
        Cell::Render(OracleCell::TextInput(secret.as_bytes().to_vec())),
        Cell::Render(OracleCell::Literal(secret.as_bytes().to_vec())),
        Cell::Render(OracleCell::BinaryInput(secret.as_bytes().to_vec())),
    ];
    for c in &cells {
        let formatted = format!("{c:?}");
        assert!(!formatted.contains(secret), "{formatted}");
        assert!(!formatted.contains("115, 101, 99"), "{formatted}");
    }

    let row = SnowflakeRow {
        values: vec![SnowflakeValue::Text(secret.into())],
        key: format!(r#"["1:s:22:{secret}"]"#),
        source_identity: "source".into(),
        relation_incarnation: 1,
        load_generation: 0,
        commit_lsn: 3,
        record_lsn: 2,
        row_ordinal: 0,
        event_id: "evt".into(),
        deleted: false,
    };
    let formatted = format!("{row:?}");
    assert!(!formatted.contains(secret), "{formatted}");
    assert!(formatted.contains("key(len="), "{formatted}");
    assert!(formatted.contains("Text(len=22"), "{formatted}");
}
