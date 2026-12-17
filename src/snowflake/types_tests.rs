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
fn restored_schema_rejects_out_of_range_keys() {
    let mut schema = TableSchema::from_descriptor(&desc(), "DB", "T", &[]).unwrap();
    let bytes = serde_json::to_vec(&schema).unwrap();
    assert_eq!(
        serde_json::from_slice::<TableSchema>(&bytes).unwrap(),
        schema
    );
    schema.key_indexes.push(schema.columns.len());
    let bytes = serde_json::to_vec(&schema).unwrap();
    let error = serde_json::from_slice::<TableSchema>(&bytes).unwrap_err();
    assert!(error.to_string().contains("key index 2"), "{error}");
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
    assert_eq!(
        err,
        "public.t at 0x2: column value (OID 790) needs the shadow's typoutput, but no shadow oracle is wired"
    );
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
fn conversion_errors_redact_row_values() {
    struct Case<'a> {
        datum: DatumRef<'a>,
        name: &'static str,
        oid: u32,
        typmod: i32,
        override_type: Option<SnowflakeType>,
        forbidden: Option<&'static str>,
        expected: &'static str,
    }
    let secret = "secret-ssn-123-45-6789";
    let mut bad_utf8 = secret.as_bytes().to_vec();
    bad_utf8.push(0xff);
    let numeric_5_2 = ((5 << 16) | 2) + 4;
    let num_overflow = build::numeric("987654321.12");
    let bad_date = build::date(3_000_000);
    let bad_time = build::micros(99_999_999_999);
    let bad_ts = build::micros(i64::MAX);
    let bad_tstz = build::micros(i64::MIN);
    let bad_tz_offset = build::timetz(0, 77_777);
    let bad_tz_time = build::timetz(99_999_999_999, 0);
    let f4_inf = Datum::fixed(&f32::INFINITY.to_le_bytes());
    let f8_nan = Datum::fixed(&f64::NAN.to_le_bytes());
    let case = |datum, name, oid, forbidden, expected| Case {
        datum,
        name,
        oid,
        typmod: -1,
        override_type: None,
        forbidden,
        expected,
    };

    let cases = [
        case(
            DatumRef::Text(secret.as_bytes()),
            "ssn",
            INT4OID,
            Some(secret),
            "column ssn (OID 23) text(len=22): does not parse as its type",
        ),
        case(
            DatumRef::Text(secret.as_bytes()),
            "created_at",
            TIMESTAMPTZOID,
            Some(secret),
            "column created_at (OID 1184) text(len=22): cannot be encoded losslessly as TIMESTAMP_TZ(6)",
        ),
        Case {
            typmod: numeric_5_2,
            ..case(
                DatumRef::Text(secret.as_bytes()),
                "account_balance",
                NUMERICOID,
                Some(secret),
                "column account_balance (OID 1700) text(len=22): malformed numeric text",
            )
        },
        Case {
            typmod: numeric_5_2,
            ..case(
                num_overflow.view(),
                "account_balance",
                NUMERICOID,
                Some("987654321"),
                "column account_balance (OID 1700) numeric(len=12): exceeds NUMBER(5,2)",
            )
        },
        Case {
            override_type: Some(SnowflakeType::Boolean),
            ..case(
                DatumRef::Varlena(secret.as_bytes()),
                "ssn",
                TEXTOID,
                Some(secret),
                "column ssn (OID 25) stored(len=22): cannot be encoded losslessly as BOOLEAN; resolve with the shadow oracle",
            )
        },
        case(
            DatumRef::Varlena(&bad_utf8),
            "notes",
            TEXTOID,
            Some(secret),
            "column notes (OID 25) bytes(len=23): holds invalid UTF-8",
        ),
        case(
            bad_date.view(),
            "dob",
            DATEOID,
            Some("10213"),
            "column dob (OID 1082) date(len=4): date year outside Snowflake range",
        ),
        case(
            bad_time.view(),
            "at_time",
            TIMEOID,
            Some("99999999999"),
            "column at_time (OID 1083) time(len=8): time outside day",
        ),
        case(
            bad_ts.view(),
            "at_ts",
            TIMESTAMPOID,
            Some("9223372036854775807"),
            "column at_ts (OID 1114) timestamp(len=8): timestamp outside Snowflake range",
        ),
        case(
            bad_tstz.view(),
            "at_tstz",
            TIMESTAMPTZOID,
            Some("-9223372036854775808"),
            "column at_tstz (OID 1184) timestamptz(len=8): timestamp outside Snowflake range",
        ),
        case(
            bad_tz_offset.view(),
            "at_timetz",
            TIMETZOID,
            Some("77777"),
            "column at_timetz (OID 1266) timetz(len=12): timetz offset outside PostgreSQL range",
        ),
        case(
            bad_tz_time.view(),
            "at_timetz",
            TIMETZOID,
            Some("99999999999"),
            "column at_timetz (OID 1266) timetz(len=12): time outside day",
        ),
        case(
            f4_inf.view(),
            "ratio",
            FLOAT4OID,
            Some("inf"),
            "column ratio (OID 700) float(len=4): non-finite float (NaN or Infinity) cannot be preserved in Snowflake FLOAT",
        ),
        case(
            f8_nan.view(),
            "ratio",
            FLOAT8OID,
            None,
            "column ratio (OID 701) float(len=8): non-finite float (NaN or Infinity) cannot be preserved in Snowflake FLOAT",
        ),
    ];
    for tc in cases {
        let mut a = attr(1, tc.name, tc.oid, false);
        a.typmod = tc.typmod;
        let mut c = column(tc.oid);
        c.source_name = tc.name.into();
        c.data_type = tc
            .override_type
            .unwrap_or_else(|| type_for(tc.oid, tc.typmod));
        let err = cell(tc.datum, &a, &c).unwrap_err();
        if let Some(forbidden) = tc.forbidden {
            assert!(!err.contains(forbidden), "{err}");
        }
        assert_eq!(err, tc.expected);
    }

    let d = desc();
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    for (new, lsn, expected) in [
        (
            Some(vec![DatumRef::Text(secret.as_bytes()), DatumRef::Null]),
            0xABCD,
            "public.t at 0xABCD: column id (OID 20) text(len=22): does not parse as its type",
        ),
        (
            Some(vec![DatumRef::Null, DatumRef::Null]),
            0xDEAD,
            "public.t at 0xDEAD: key column id is NULL",
        ),
        (
            None,
            0xBEEF,
            "public.t at 0xBEEF: WAL tuple image is missing",
        ),
    ] {
        let change = Change {
            op: HeapOp::Insert,
            new,
            old: None,
            record_lsn: lsn,
            commit_lsn: lsn + 1,
            ordinal: 0,
        };
        let err = futures::executor::block_on(change_rows(&s, &d, &[change], lineage(), None))
            .unwrap_err();
        assert!(!err.contains(secret), "{err}");
        assert_eq!(err, expected);
    }
}

#[test]
fn value_redaction_labels() {
    for (v, expected) in [
        (SnowflakeValue::Null, "Null(len=0)"),
        (SnowflakeValue::Boolean(true), "Boolean(len=1)"),
        (SnowflakeValue::Number("1".into()), "Number(len=1)"),
        (SnowflakeValue::Float(1.0), "Float(len=8)"),
        (SnowflakeValue::Binary(vec![1, 2]), "Binary(len=2)"),
        (SnowflakeValue::Text("abc".into()), "Text(len=3)"),
        (SnowflakeValue::Date("2026-01-01".into()), "Date(len=10)"),
        (SnowflakeValue::Time("00:00:00".into()), "Time(len=8)"),
        (
            SnowflakeValue::TimestampNtz("2026-01-01 00:00:00".into()),
            "TimestampNtz(len=19)",
        ),
        (
            SnowflakeValue::TimestampTz("2026-01-01 00:00:00 +00:00".into()),
            "TimestampTz(len=26)",
        ),
    ] {
        assert_eq!(v.redacted(), expected);
    }
}

#[tokio::test]
async fn render_chunk_batches_oracle_cells_and_stops_after_numeric_expansion() {
    use crate::ops::bridge::{
        Bridge, PROJECTION_VERSION, PROTO_VERSION,
        tests::{hello_body, spawn_worker},
    };
    use crate::ops::oracle::Oracle;
    use std::sync::Arc;

    let (_tmp, path) = spawn_worker(vec![
        Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
        Some(b"\0\0\0\0\x02\0\0\0\x01a\0\0\0\x01b".to_vec()),
    ]);
    let oracle = Oracle::new(Arc::new(Bridge::connect(&path).await.unwrap()));
    let mut d = desc();
    d.attributes[1] = attr(2, "mood", 99_999, false);
    let schema = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let id = build::int8(1);
    let changes = [b"a", b"b", b"c"].map(|raw| insert(vec![id.view(), DatumRef::Send(raw)]));
    let mut pending = changes.iter();
    let (rows, ends) = render_chunk(
        &schema,
        &d,
        &mut pending,
        lineage(),
        Some(&oracle),
        Some((2, 4096)),
    )
    .await
    .unwrap();
    assert_eq!(ends, [1, 2]);
    assert_eq!(pending.len(), 1);
    assert_eq!(rows[1].values[1], SnowflakeValue::Text("b".into()));

    d.attributes[1] = attr(2, "amount", NUMERICOID, false);
    let schema = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let number = crate::decode::codecs::numeric_body(false, 25_000, 0, &[1]);
    let changes = [0, 1].map(|_| insert(vec![id.view(), DatumRef::Varlena(&number)]));
    let mut pending = changes.iter();
    let (rows, ends) = render_chunk(&schema, &d, &mut pending, lineage(), None, Some((2, 4096)))
        .await
        .unwrap();
    assert_eq!(ends, [1]);
    assert_eq!(pending.len(), 1);
    assert!(rows[0].staged_bytes() > 100_000);
}

#[tokio::test(flavor = "current_thread")]
async fn oracle_render_errors_redact_remote_message_and_keep_transport_errors() {
    use crate::ops::bridge::{
        Bridge, PROJECTION_VERSION, PROTO_VERSION,
        tests::{hello_body, remote_body, spawn_worker},
    };
    use crate::ops::oracle::Oracle;
    use std::sync::Arc;

    let sentinel = "secret-sentinel";
    let pg_err = format!(r#"invalid input value for enum mood: "{sentinel}""#);
    let (_tmp, path) = spawn_worker(vec![
        Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
        Some(remote_body(&pg_err)),
        Some(remote_body(&pg_err)),
        Some(remote_body(&pg_err)),
        Some(vec![7]),
        Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
        Some(vec![7]),
    ]);
    let oracle = Oracle::new(Arc::new(Bridge::connect(&path).await.unwrap()));

    let mut d = desc();
    d.attributes[1] = attr(2, "mood", 99_999, false);
    let s = TableSchema::from_descriptor(&d, "DB", "T", &[]).unwrap();
    let id = build::int8(1);

    let single = Change {
        op: HeapOp::Insert,
        new: Some(vec![id.view(), DatumRef::Varlena(b"raw1")]),
        old: None,
        record_lsn: 0xABCD,
        commit_lsn: 0xABCE,
        ordinal: 0,
    };
    let err = change_rows(&s, &d, &[single], lineage(), Some(&oracle))
        .await
        .unwrap_err();
    assert!(!err.contains(sentinel), "{err}");
    assert_eq!(
        err,
        "public.t at 0xABCD: shadow oracle rejected typoutput render for column mood (OID 99999) disk_raw x1 len=4"
    );

    let multi = [
        Change {
            op: HeapOp::Insert,
            new: Some(vec![id.view(), DatumRef::Varlena(b"raw1")]),
            old: None,
            record_lsn: 0x1000,
            commit_lsn: 0x1001,
            ordinal: 0,
        },
        Change {
            op: HeapOp::Insert,
            new: Some(vec![id.view(), DatumRef::Varlena(b"longerraw")]),
            old: None,
            record_lsn: 0x1500,
            commit_lsn: 0x1501,
            ordinal: 0,
        },
        Change {
            op: HeapOp::Insert,
            new: Some(vec![id.view(), DatumRef::Send(b"bin")]),
            old: None,
            record_lsn: 0x2000,
            commit_lsn: 0x2001,
            ordinal: 1,
        },
    ];
    let err = change_rows(&s, &d, &multi, lineage(), Some(&oracle))
        .await
        .unwrap_err();
    assert!(!err.contains(sentinel), "{err}");
    assert_eq!(
        err,
        "public.t at 0x1000..=0x2000: shadow oracle rejected typoutput render for column mood (OID 99999) binary_input x1 len=3, column mood (OID 99999) disk_raw x2 len=4..=9"
    );

    let mut text_rows = vec![(
        0x3000,
        vec![
            Cell::Value(SnowflakeValue::Number("1".into())),
            Cell::Render(OracleCell::TextInput(b"secret".to_vec())),
        ],
    )];
    let err = render_cells(Some(&oracle), &s, &d, &mut text_rows)
        .await
        .unwrap_err();
    assert!(!err.contains(sentinel), "{err}");
    assert_eq!(
        err,
        "public.t at 0x3000: shadow oracle rejected typoutput render for column mood (OID 99999) text_input x1 len=6"
    );

    let proto = Change {
        op: HeapOp::Insert,
        new: Some(vec![id.view(), DatumRef::Varlena(b"raw1")]),
        old: None,
        record_lsn: 0x4000,
        commit_lsn: 0x4001,
        ordinal: 0,
    };
    let err = change_rows(&s, &d, &[proto], lineage(), Some(&oracle))
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "public.t at 0x4000: render: oracle bridge: bridge protocol: response status 7"
    );
}
