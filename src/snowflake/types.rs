//! Neutral, lossless row vocabulary for Snowflake staging.
use crate::decode::codecs::{decode_tid, macaddr_to_text, macaddr8_to_text, tid_to_text};
use crate::decode::datum::DatumRef;
use crate::decode::heap_decoder::{HeapOp, TextDatum, inflate, resolve, text_datum};
use crate::ops::bridge::BridgeError;
use crate::ops::oracle::{OracleCell, OracleError};
use crate::schema::{
    self, BOOLOID, BPCHAROID, BYTEAOID, CHAROID, DATEOID, FLOAT4OID, FLOAT8OID, INETOID, INT2OID,
    INT4OID, INT8OID, MONEYOID, NAMEOID, NUMERICOID, OIDOID, PG_LSNOID, RelAttr, RelDescriptor,
    TEXTOID, TIMEOID, TIMESTAMPOID, TIMESTAMPTZOID, UUIDOID, VARCHAROID, replident_key_attnums,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnowflakeType {
    Boolean,
    Number { precision: u8, scale: u8 },
    Float,
    Binary,
    Text,
    Date,
    Time,
    TimestampNtz,
    TimestampTz,
}
impl SnowflakeType {
    pub fn sql(self) -> String {
        match self {
            Self::Boolean => "BOOLEAN".into(),
            Self::Number { precision, scale } => format!("NUMBER({precision},{scale})"),
            Self::Float => "FLOAT".into(),
            Self::Binary => "BINARY".into(),
            Self::Text => "VARCHAR".into(),
            Self::Date => "DATE".into(),
            Self::Time => "TIME(6)".into(),
            Self::TimestampNtz => "TIMESTAMP_NTZ(6)".into(),
            Self::TimestampTz => "TIMESTAMP_TZ(6)".into(),
        }
    }
}
pub fn redacted_value(kind: &str, len: usize) -> String {
    format!("{kind}(len={len})")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SnowflakeValue {
    Null,
    Boolean(bool),
    Number(String),
    Float(f64),
    Binary(Vec<u8>),
    Text(String),
    Date(String),
    Time(String),
    TimestampNtz(String),
    TimestampTz(String),
}
impl SnowflakeValue {
    pub(super) fn redacted(&self) -> String {
        let (kind, len) = match self {
            Self::Null => ("Null", 0),
            Self::Boolean(_) => ("Boolean", 1),
            Self::Number(s) => ("Number", s.len()),
            Self::Float(_) => ("Float", 8),
            Self::Binary(b) => ("Binary", b.len()),
            Self::Text(s) => ("Text", s.len()),
            Self::Date(s) => ("Date", s.len()),
            Self::Time(s) => ("Time", s.len()),
            Self::TimestampNtz(s) => ("TimestampNtz", s.len()),
            Self::TimestampTz(s) => ("TimestampTz", s.len()),
        };
        redacted_value(kind, len)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnowflakeColumn {
    pub attnum: i16,
    pub source_name: String,
    pub name: String,
    pub type_oid: u32,
    pub data_type: SnowflakeType,
    pub not_null: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableSchema {
    /// Snowflake schema in the session's configured database.
    pub database: String,
    pub table: String,
    pub columns: Vec<SnowflakeColumn>,
    pub key_indexes: Vec<usize>,
    pub relation_oid: u32,
}

impl<'de> Deserialize<'de> for TableSchema {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(remote = "TableSchema")]
        struct StoredSchema {
            database: String,
            table: String,
            columns: Vec<SnowflakeColumn>,
            key_indexes: Vec<usize>,
            relation_oid: u32,
        }

        let schema = StoredSchema::deserialize(d)?;
        let width = schema.columns.len();
        if let Some(index) = schema.key_indexes.iter().find(|&&i| i >= width) {
            return Err(serde::de::Error::custom(format!(
                "Snowflake key index {index} out of range for {width} columns"
            )));
        }
        Ok(schema)
    }
}

pub fn column_name_key(name: &str) -> Option<String> {
    let key = name.to_ascii_uppercase();
    (!key.is_empty() && !key.starts_with("_WS_")).then_some(key)
}

pub fn supported_key_type(oid: u32) -> bool {
    matches!(
        oid,
        BOOLOID
            | CHAROID
            | INT2OID
            | INT4OID
            | INT8OID
            | OIDOID
            | NUMERICOID
            | FLOAT4OID
            | FLOAT8OID
            | BYTEAOID
            | TEXTOID
            | VARCHAROID
            | BPCHAROID
            | NAMEOID
            | UUIDOID
            | DATEOID
            | TIMEOID
            | TIMESTAMPOID
            | TIMESTAMPTZOID
    )
}

impl TableSchema {
    pub fn from_descriptor(
        desc: &RelDescriptor,
        database: &str,
        table: &str,
        mapped_names: &[(i16, String)],
    ) -> Result<Self, String> {
        if database.is_empty() || table.is_empty() {
            return Err("Snowflake database/table name cannot be empty".into());
        }
        let mapped: HashMap<i16, &str> =
            mapped_names.iter().map(|(n, s)| (*n, s.as_str())).collect();
        if mapped.len() != mapped_names.len() {
            return Err("duplicate mapped source attnum".into());
        }
        let mut names = HashSet::new();
        let mut columns = Vec::new();
        for a in &desc.attributes {
            if a.dropped {
                continue;
            }
            let name = mapped.get(&a.attnum).copied().unwrap_or(&a.name);
            if !column_name_key(name).is_some_and(|key| names.insert(key)) {
                return Err(format!(
                    "invalid, duplicate, or reserved Snowflake column {name:?}"
                ));
            }
            columns.push(SnowflakeColumn {
                attnum: a.attnum,
                source_name: a.name.clone(),
                name: name.into(),
                type_oid: a.type_oid,
                data_type: type_for(a.type_oid, a.typmod),
                not_null: a.not_null,
            });
        }
        let key_attnums = replident_key_attnums(desc);
        if key_attnums.is_empty() {
            return Err(format!(
                "{}.{} requires a stable replica identity or primary key",
                desc.rel_name.namespace, desc.rel_name.name
            ));
        }
        let mut key_indexes = Vec::new();
        let mut key_seen = HashSet::new();
        for attnum in key_attnums {
            if !key_seen.insert(*attnum) {
                return Err("duplicate replica identity attribute".into());
            }
            let idx = columns
                .iter()
                .position(|c| c.attnum == *attnum)
                .ok_or_else(|| {
                    format!("replica identity attribute {attnum} is dropped or missing")
                })?;
            if !columns[idx].not_null {
                return Err(format!(
                    "replica identity column {} must be NOT NULL",
                    columns[idx].source_name
                ));
            }
            if !supported_key_type(columns[idx].type_oid) {
                return Err(format!(
                    "replica identity column {} has no supported canonical key encoding",
                    columns[idx].source_name
                ));
            }
            key_indexes.push(idx);
        }
        Ok(Self {
            database: database.into(),
            table: table.into(),
            columns,
            key_indexes,
            relation_oid: desc.oid,
        })
    }
}
/// Types the decoder reads natively whose Snowflake text only the source's
/// own typoutput can produce
pub fn renders_through_oracle(type_oid: u32) -> bool {
    matches!(type_oid, MONEYOID | PG_LSNOID)
}

/// Whether [`cell`] reads `attr`'s stored values without the shadow's
/// typoutput: the local type matrix, less the source-rendered types
pub fn reads_locally(attr: &RelAttr) -> bool {
    use schema::*;
    attr.type_len == -2
        || matches!(
            attr.type_oid,
            BOOLOID
                | CHAROID
                | INT2OID
                | INT4OID
                | INT8OID
                | OIDOID
                | XIDOID
                | CIDOID
                | OID8OID
                | XID8OID
                | FLOAT4OID
                | FLOAT8OID
                | BYTEAOID
                | TEXTOID
                | VARCHAROID
                | BPCHAROID
                | JSONOID
                | JSONBOID
                | NAMEOID
                | UUIDOID
                | MACADDROID
                | MACADDR8OID
                | TIDOID
                | NUMERICOID
                | INETOID
                | CIDROID
                | INTERVALOID
                | TIMETZOID
                | DATEOID
                | TIMEOID
                | TIMESTAMPOID
                | TIMESTAMPTZOID
        )
}

/// Whether Snowflake reads of `attr` need the shadow: types read through
/// its typoutput, and fast defaults whose text only the type's typinput
/// parses
pub fn needs_oracle(attr: &RelAttr) -> bool {
    if renders_through_oracle(attr.type_oid) || !reads_locally(attr) {
        return true;
    }
    matches!(
        crate::decode::heap_decoder::missing_datum(attr),
        DatumRef::Text(t) if matches!(text_datum(attr.type_oid, t), TextDatum::Opaque)
            && attr.type_oid != NUMERICOID
            && type_for(attr.type_oid, attr.typmod) != SnowflakeType::Text
    )
}

/// One source value for a Snowflake column: read locally, or a source datum
/// only the shadow's typoutput can render (it renders as `VARCHAR` text)
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Value(SnowflakeValue),
    Render(OracleCell),
}

/// Value of `datum`, a stored or COPY form of `attr`, for column `c`. `None`
/// when the image omits it: WAL prefix/suffix elision or a key-only delete
pub fn cell(
    datum: DatumRef<'_>,
    attr: &RelAttr,
    c: &SnowflakeColumn,
) -> Result<Option<Cell>, String> {
    let unresolved = |what: &str| format!("column {} holds {what}", c.source_name);
    let body = match datum {
        DatumRef::Absent => return Ok(None),
        DatumRef::Null | DatumRef::Dropped => return Ok(Some(Cell::Value(SnowflakeValue::Null))),
        DatumRef::Missing => {
            return match resolve(attr, datum) {
                Some(d) => cell(d.view(), attr, c),
                None => Ok(None),
            };
        }
        DatumRef::External(_) => return Err(unresolved("an unresolved TOAST pointer")),
        DatumRef::BadTag(_) => return Err(unresolved("a malformed varlena")),
        DatumRef::Compressed(d) => {
            let raw = inflate(d).ok_or_else(|| unresolved("a corrupt compressed value"))?;
            return cell(DatumRef::Varlena(&raw), attr, c);
        }
        // COPY keeps types outside the wire matrix in `typsend` form
        DatumRef::Send(b) => return rendered(Cell::Render(OracleCell::BinaryInput(b.to_vec())), c),
        DatumRef::Text(t) => return text_cell(t, attr, c).map(Some),
        DatumRef::Fixed(b) | DatumRef::Varlena(b) | DatumRef::Cstring(b) => b,
    };
    stored_cell(body, attr, c).map(Some)
}

/// Rendered text lands only in `VARCHAR` columns
fn rendered(cell: Cell, c: &SnowflakeColumn) -> Result<Option<Cell>, String> {
    if c.data_type == SnowflakeType::Text {
        Ok(Some(cell))
    } else {
        Err(format!(
            "column {} (OID {}) needs the shadow's typoutput but maps to {}",
            c.source_name,
            c.type_oid,
            c.data_type.sql()
        ))
    }
}

fn col_err(c: &SnowflakeColumn, kind: &str, len: usize, reason: &str) -> String {
    format!(
        "column {} (OID {}) {}: {reason}",
        c.source_name,
        c.type_oid,
        redacted_value(kind, len),
    )
}

/// `typoutput` text: fast defaults read over SQL, COPY fields cast to text
fn text_cell(t: &[u8], attr: &RelAttr, c: &SnowflakeColumn) -> Result<Cell, String> {
    match text_datum(attr.type_oid, t) {
        TextDatum::Datum(d) => match d.view() {
            DatumRef::Fixed(b) => stored_cell(b, attr, c),
            _ => Err(format!("column {}: unexpected text reading", c.source_name)),
        },
        TextDatum::Null => Err(col_err(c, "text", t.len(), "does not parse as its type")),
        TextDatum::Opaque => match c.data_type {
            SnowflakeType::Text if attr.type_oid == INETOID => {
                Ok(Cell::Value(SnowflakeValue::Text(inet_out(utf8(t, c)?))))
            }
            SnowflakeType::Text => Ok(Cell::Value(SnowflakeValue::Text(utf8(t, c)?))),
            SnowflakeType::Number { .. } if attr.type_oid == NUMERICOID => {
                let body = crate::decode::codecs::numeric_from_text(&utf8(t, c)?)
                    .ok_or_else(|| col_err(c, "text", t.len(), "malformed numeric text"))?;
                stored_cell(&body, attr, c)
            }
            _ => Err(col_err(
                c,
                "text",
                t.len(),
                &format!("cannot be encoded losslessly as {}", c.data_type.sql()),
            )),
        },
    }
}

/// `inet` text as `inet_out` writes it, and so as the stored-value reader
/// does. COPY's `::text` calls `text(inet)`, which always appends the mask
/// length; `inet_out` drops a full-width one (PG
/// `src/backend/utils/adt/network.c`)
fn inet_out(mut text: String) -> String {
    let full = if text.contains(':') { "/128" } else { "/32" };
    if text.ends_with(full) {
        text.truncate(text.len() - full.len());
    }
    text
}

fn utf8(b: &[u8], c: &SnowflakeColumn) -> Result<String, String> {
    simdutf8::basic::from_utf8(b)
        .map(str::to_owned)
        .map_err(|_| col_err(c, "bytes", b.len(), "holds invalid UTF-8"))
}

fn fixed<const N: usize>(b: &[u8], c: &SnowflakeColumn) -> Result<[u8; N], String> {
    b.try_into().map_err(|_| {
        format!(
            "column {} stored width {} differs from its type's {N}",
            c.source_name,
            b.len()
        )
    })
}

/// Stored body (varlena header stripped) of `attr` as `c`'s value
fn stored_cell(b: &[u8], attr: &RelAttr, c: &SnowflakeColumn) -> Result<Cell, String> {
    use SnowflakeType as T;
    use SnowflakeValue as V;
    use schema::*;
    let invalid = |kind: &str, len: usize, reason: &str| col_err(c, kind, len, reason);
    let float = |v: f64| {
        finite_float(v).ok_or_else(|| {
            invalid(
                "float",
                b.len(),
                "non-finite float (NaN or Infinity) cannot be preserved in Snowflake FLOAT",
            )
        })
    };
    if renders_through_oracle(attr.type_oid) || !reads_locally(attr) {
        return rendered(Cell::Render(OracleCell::DiskRaw(b.to_vec())), c)
            .map(|cell| cell.expect("rendered cell"));
    }
    let text = |s: String| Ok(Cell::Value(V::Text(s)));
    let value = match (attr.type_oid, c.data_type) {
        // `cstring` columns (typlen -2), whatever their OID
        (_, T::Text) if attr.type_len == -2 => V::Text(utf8(b, c)?),
        (BOOLOID, T::Boolean) => V::Boolean(fixed::<1>(b, c)?[0] != 0),
        (CHAROID, T::Number { .. }) => V::Number((fixed::<1>(b, c)?[0] as i8).to_string()),
        (INT2OID, T::Number { .. }) => V::Number(i16::from_le_bytes(fixed(b, c)?).to_string()),
        (INT4OID, T::Number { .. }) => V::Number(i32::from_le_bytes(fixed(b, c)?).to_string()),
        (INT8OID, T::Number { .. }) => V::Number(i64::from_le_bytes(fixed(b, c)?).to_string()),
        (OIDOID, T::Number { .. }) => V::Number(u32::from_le_bytes(fixed(b, c)?).to_string()),
        // `xid`, `cid` and `xid8`/`oid8` print as plain unsigned decimals
        (OIDOID | XIDOID | CIDOID, T::Text) => {
            return text(u32::from_le_bytes(fixed(b, c)?).to_string());
        }
        (OID8OID | XID8OID, T::Text) => return text(u64::from_le_bytes(fixed(b, c)?).to_string()),
        (FLOAT4OID, T::Float) => V::Float(float(f32::from_le_bytes(fixed(b, c)?) as f64)?),
        (FLOAT8OID, T::Float) => V::Float(float(f64::from_le_bytes(fixed(b, c)?))?),
        (BYTEAOID, T::Binary) => V::Binary(b.to_vec()),
        (TEXTOID | VARCHAROID | BPCHAROID | JSONOID, T::Text) => V::Text(utf8(b, c)?),
        // NUL-padded to NAMEDATALEN
        (NAMEOID, T::Text) => {
            let end = b.iter().position(|&x| x == 0).unwrap_or(b.len());
            V::Text(utf8(&b[..end], c)?)
        }
        (JSONBOID, T::Text) => {
            let mut out = String::new();
            crate::decode::codecs::render_jsonb_text(b, &mut out)
                .map_err(|e| format!("column {}: malformed jsonb: {e}", c.source_name))?;
            V::Text(out)
        }
        (UUIDOID, T::Text) => V::Text(format_uuid(&fixed(b, c)?)),
        (MACADDROID, T::Text) => V::Text(macaddr_to_text(&fixed(b, c)?).as_str().to_owned()),
        (MACADDR8OID, T::Text) => V::Text(macaddr8_to_text(&fixed(b, c)?).as_str().to_owned()),
        (TIDOID, T::Text) => {
            let (block, offset) = decode_tid(&fixed(b, c)?);
            V::Text(tid_to_text(block, offset).as_str().to_owned())
        }
        (NUMERICOID, T::Number { precision, scale }) => {
            let x = numeric_text(b, c)?;
            if !validate_decimal(&x, precision, scale) {
                return Err(invalid(
                    "numeric",
                    x.len(),
                    &format!("exceeds NUMBER({precision},{scale})"),
                ));
            }
            V::Number(x)
        }
        (NUMERICOID, T::Text) => V::Text(numeric_text(b, c)?),
        (INETOID | CIDROID, T::Text) => {
            let v = crate::decode::codecs::decode_inet(b, attr.type_oid == CIDROID)
                .map_err(|e| format!("column {}: malformed inet: {e}", c.source_name))?;
            V::Text(v.to_text().to_string())
        }
        (INTERVALOID, T::Text) => {
            let v = crate::decode::codecs::decode_interval(b)
                .map_err(|e| format!("column {}: malformed interval: {e}", c.source_name))?;
            V::Text(v.to_text().to_string())
        }
        (TIMETZOID, T::Text) => {
            let b: [u8; 12] = fixed(b, c)?;
            let micros = i64::from_le_bytes(b[..8].try_into().expect("8 bytes"));
            let tz_seconds = i32::from_le_bytes(b[8..].try_into().expect("4 bytes"));
            V::Text(
                format_timetz(micros, tz_seconds)
                    .map_err(|reason| invalid("timetz", b.len(), reason))?,
            )
        }
        (DATEOID, T::Date) => V::Date(
            format_date(i32::from_le_bytes(fixed(b, c)?))
                .ok_or_else(|| invalid("date", b.len(), "date year outside Snowflake range"))?,
        ),
        (TIMEOID, T::Time) => V::Time(
            format_time(i64::from_le_bytes(fixed(b, c)?))
                .ok_or_else(|| invalid("time", b.len(), "time outside day"))?,
        ),
        (TIMESTAMPOID, T::TimestampNtz) => V::TimestampNtz(
            format_timestamp(i64::from_le_bytes(fixed(b, c)?), false).ok_or_else(|| {
                invalid("timestamp", b.len(), "timestamp outside Snowflake range")
            })?,
        ),
        (TIMESTAMPTZOID, T::TimestampTz) => V::TimestampTz(
            format_timestamp(i64::from_le_bytes(fixed(b, c)?), true).ok_or_else(|| {
                invalid("timestamptz", b.len(), "timestamp outside Snowflake range")
            })?,
        ),
        _ => {
            return Err(invalid(
                "stored",
                b.len(),
                &format!(
                    "cannot be encoded losslessly as {}; resolve with the shadow oracle",
                    c.data_type.sql()
                ),
            ));
        }
    };
    Ok(Cell::Value(value))
}

/// `numeric_out` text; NaN and infinities print as PostgreSQL spells them
fn numeric_text(b: &[u8], c: &SnowflakeColumn) -> Result<String, String> {
    let mut out = String::new();
    crate::decode::codecs::render_numeric_text(b, &mut out)
        .map_err(|e| format!("column {}: malformed numeric: {e}", c.source_name))?;
    Ok(out)
}

/// `timetz` with its zone as a `±HH:MM[:SS]` offset east of UTC; PostgreSQL
/// stores seconds west
fn format_timetz(micros: i64, tz_seconds: i32) -> Result<String, &'static str> {
    let offset = -i64::from(tz_seconds);
    let sign = if offset < 0 { '-' } else { '+' };
    let abs = offset.abs();
    if abs > 15 * 3600 + 59 * 60 + 59 {
        return Err("timetz offset outside PostgreSQL range");
    }
    let zone = if abs % 60 == 0 {
        format!("{sign}{:02}:{:02}", abs / 3600, (abs / 60) % 60)
    } else {
        format!(
            "{sign}{:02}:{:02}:{:02}",
            abs / 3600,
            (abs / 60) % 60,
            abs % 60
        )
    };
    let time = format_time(micros).ok_or("time outside day")?;
    Ok(format!("{time}{zone}"))
}

/// Cells of one tuple image, one per schema column. Columns a delete's image
/// omits read NULL unless they belong to the key
pub fn image_cells(
    schema: &TableSchema,
    desc: &RelDescriptor,
    image: &[DatumRef<'_>],
    deleted: bool,
) -> Result<Vec<Cell>, String> {
    let mut cells = Vec::with_capacity(schema.columns.len());
    for (idx, c) in schema.columns.iter().enumerate() {
        let at = usize::try_from(c.attnum - 1).map_err(|_| format!("bad attnum {}", c.attnum))?;
        let attr = desc
            .attributes
            .get(at)
            .filter(|a| a.attnum == c.attnum)
            .or_else(|| desc.attributes.iter().find(|a| a.attnum == c.attnum))
            .ok_or_else(|| format!("column {} is not in the descriptor", c.source_name))?;
        let datum = image.get(at).copied().unwrap_or(DatumRef::Absent);
        match cell(datum, attr, c)? {
            Some(cell) => cells.push(cell),
            None if deleted && !schema.key_indexes.contains(&idx) => {
                cells.push(Cell::Value(SnowflakeValue::Null))
            }
            None => return Err(format!("WAL image omits required column {}", c.source_name)),
        }
    }
    Ok(cells)
}

/// Render every [`Cell::Render`] of `rows` through the shadow in one round
/// trip per request-size batch, leaving only values
pub(super) async fn render_cells(
    oracle: Option<&crate::ops::oracle::Oracle>,
    schema: &TableSchema,
    desc: &RelDescriptor,
    rows: &mut [(u64, Vec<Cell>)],
) -> Result<(), String> {
    let mut pending = Vec::new();
    for (r, (lsn, row)) in rows.iter().enumerate() {
        for (i, cell) in row.iter().enumerate() {
            if let Cell::Render(raw) = cell {
                let c = &schema.columns[i];
                let typmod = desc
                    .attributes
                    .iter()
                    .find(|a| a.attnum == c.attnum)
                    .map_or(-1, |a| a.typmod);
                pending.push((r, *lsn, i, c.type_oid, typmod, raw.clone()));
            }
        }
    }
    if pending.is_empty() {
        return Ok(());
    }
    let (min_lsn, max_lsn) = pending
        .iter()
        .map(|&(_, lsn, ..)| lsn)
        .fold((u64::MAX, 0u64), |(lo, hi), lsn| (lo.min(lsn), hi.max(lsn)));
    let at = if min_lsn == max_lsn {
        format!("{} at {min_lsn:#X}", desc.rel_name)
    } else {
        format!("{} at {min_lsn:#X}..={max_lsn:#X}", desc.rel_name)
    };
    let oracle = oracle.ok_or_else(|| {
        let c = &schema.columns[pending[0].2];
        format!(
            "{at}: column {} (OID {}) needs the shadow's typoutput, but no shadow oracle is wired",
            c.source_name, c.type_oid
        )
    })?;
    let cells: Vec<_> = pending
        .iter()
        .map(|(_, _, _, oid, typmod, cell)| (*oid, *typmod, cell))
        .collect();
    let texts = oracle
        .render_text_cells(desc.rfn.db_node, &cells)
        .await
        .map_err(|e| {
            if matches!(e, OracleError::Bridge(BridgeError::Remote(_))) {
                let mut groups: BTreeMap<(&str, u32, &str), (usize, usize, usize)> =
                    BTreeMap::new();
                for (_, _, i, oid, _, cell) in &pending {
                    let (kind, len) = match cell {
                        OracleCell::DiskRaw(b) => ("disk_raw", b.len()),
                        OracleCell::TextInput(b) => ("text_input", b.len()),
                        OracleCell::BinaryInput(b) => ("binary_input", b.len()),
                        OracleCell::Default | OracleCell::Literal(_) => ("other", 0),
                    };
                    groups
                        .entry((schema.columns[*i].source_name.as_str(), *oid, kind))
                        .and_modify(|(count, lo, hi)| {
                            *count += 1;
                            *lo = (*lo).min(len);
                            *hi = (*hi).max(len);
                        })
                        .or_insert((1, len, len));
                }
                let summary = groups
                    .into_iter()
                    .map(|((name, oid, kind), (count, lo, hi))| {
                        if lo == hi {
                            format!("column {name} (OID {oid}) {kind} x{count} len={lo}")
                        } else {
                            format!("column {name} (OID {oid}) {kind} x{count} len={lo}..={hi}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{at}: shadow oracle rejected typoutput render for {summary}")
            } else {
                format!("{at}: render: {e}")
            }
        })?;
    for ((r, _, i, ..), text) in pending.into_iter().zip(texts) {
        rows[r].1[i] = Cell::Value(SnowflakeValue::Text(text));
    }
    Ok(())
}

/// Values of rendered cells; a cell left unrendered is a bug upstream of here
pub fn cell_values(cells: Vec<Cell>) -> Result<Vec<SnowflakeValue>, String> {
    cells
        .into_iter()
        .map(|cell| match cell {
            Cell::Value(v) => Ok(v),
            Cell::Render(_) => Err("source value left unrendered".into()),
        })
        .collect()
}

/// One source change: its operation and tuple images, external values
/// already patched in
pub struct Change<'a> {
    pub op: HeapOp,
    pub new: Option<Vec<DatumRef<'a>>>,
    pub old: Option<Vec<DatumRef<'a>>>,
    /// WAL position of the change's record
    pub record_lsn: u64,
    pub commit_lsn: u64,
    /// Breaks ties between rows of one record; 0 for live and replayed WAL
    pub ordinal: u32,
}

/// Lineage every row of one relation's load or stream carries
#[derive(Clone, Copy, Debug)]
pub struct Lineage<'a> {
    pub source_identity: &'a str,
    pub relation_incarnation: u64,
    pub load_generation: u64,
}

/// Rows `changes` write, in order. An insert or update writes its new image,
/// a delete a tombstone of its old (or only) image, and an update that
/// changes replica identity an old-key tombstone ahead of the new row
pub async fn change_rows(
    schema: &TableSchema,
    desc: &RelDescriptor,
    changes: &[Change<'_>],
    lineage: Lineage<'_>,
    oracle: Option<&crate::ops::oracle::Oracle>,
) -> Result<Vec<SnowflakeRow>, String> {
    Ok(change_rows_ending(schema, desc, changes, lineage, oracle)
        .await?
        .0)
}

/// [`change_rows`], with the row count after each change: a change writes
/// one to two rows
pub async fn change_rows_ending(
    schema: &TableSchema,
    desc: &RelDescriptor,
    changes: &[Change<'_>],
    lineage: Lineage<'_>,
    oracle: Option<&crate::ops::oracle::Oracle>,
) -> Result<(Vec<SnowflakeRow>, Vec<usize>), String> {
    render_chunk(schema, desc, &mut changes.iter(), lineage, oracle, None).await
}

pub(crate) async fn render_chunk(
    schema: &TableSchema,
    desc: &RelDescriptor,
    pending: &mut std::slice::Iter<'_, Change<'_>>,
    lineage: Lineage<'_>,
    oracle: Option<&crate::ops::oracle::Oracle>,
    remaining: Option<(usize, usize)>,
) -> Result<(Vec<SnowflakeRow>, Vec<usize>), String> {
    let at = |change: &Change<'_>, e: String| {
        format!("{} at {:#X}: {e}", desc.rel_name, change.record_lsn)
    };
    let changes = pending.as_slice();
    let capacity = remaining.map_or(changes.len(), |(rows, bytes)| {
        changes.len().min(rows).min(bytes / STAGED_SYSTEM_BYTES)
    });
    let mut planned = Vec::with_capacity(capacity);
    let mut cells = Vec::with_capacity(capacity);
    let mut bytes = 0;
    let mut count = 0;
    for (n, change) in pending.by_ref().enumerate() {
        let mut push = |image: Option<&[DatumRef<'_>]>, deleted: bool| {
            let image = image.ok_or_else(|| at(change, "WAL tuple image is missing".into()))?;
            let row = image_cells(schema, desc, image, deleted).map_err(|e| at(change, e))?;
            if remaining.is_some() {
                bytes += STAGED_SYSTEM_BYTES + lineage.source_identity.len() + 64;
                for cell in &row {
                    bytes += match cell {
                        Cell::Render(input) => input.wire_bytes(),
                        Cell::Value(value) => value.staged_bytes(),
                    };
                }
            }
            cells.push((change.record_lsn, row));
            planned.push((n, deleted));
            Ok::<_, String>(())
        };
        match change.op {
            HeapOp::Insert => push(change.new.as_deref(), false)?,
            HeapOp::Update | HeapOp::HotUpdate => {
                if let Some(old) = change.old.as_deref() {
                    push(Some(old), true)?;
                }
                push(change.new.as_deref(), false)?;
            }
            HeapOp::Delete => push(change.old.as_deref().or(change.new.as_deref()), true)?,
            HeapOp::Truncate => return Err("TRUNCATE requires a table generation barrier".into()),
        }
        count += 1;
        if remaining.is_some_and(|(rows, limit)| cells.len() >= rows || bytes >= limit) {
            break;
        }
    }
    render_cells(oracle, schema, desc, &mut cells).await?;
    let mut rows: Vec<SnowflakeRow> = Vec::with_capacity(cells.len());
    let mut ends = vec![0; count];
    // Change and kind of `rows.last()`
    let mut last: Option<(usize, bool)> = None;
    for ((n, deleted), (_, cells)) in planned.into_iter().zip(cells) {
        let change = &changes[n];
        let row = SnowflakeRow::from_values(
            schema,
            cell_values(cells)?,
            lineage,
            RowAt {
                commit_lsn: change.commit_lsn,
                record_lsn: change.record_lsn,
                ordinal: change.ordinal,
            },
            deleted,
        )
        .map_err(|e| at(change, e))?;
        // An update keeping its key writes only the new row
        if !deleted
            && last == Some((n, true))
            && rows.last().is_some_and(|tomb| tomb.key == row.key)
        {
            rows.pop();
        }
        rows.push(row);
        ends[n] = rows.len();
        last = Some((n, deleted));
    }
    Ok((rows, ends))
}

pub fn type_for(oid: u32, typmod: i32) -> SnowflakeType {
    use schema::*;
    match oid {
        BOOLOID => SnowflakeType::Boolean,
        CHAROID | INT2OID | INT4OID | INT8OID | OIDOID => SnowflakeType::Number {
            precision: if oid == INT8OID { 19 } else { 10 },
            scale: 0,
        },
        FLOAT4OID | FLOAT8OID => SnowflakeType::Float,
        BYTEAOID => SnowflakeType::Binary,
        DATEOID => SnowflakeType::Date,
        TIMEOID => SnowflakeType::Time,
        TIMESTAMPOID => SnowflakeType::TimestampNtz,
        TIMESTAMPTZOID => SnowflakeType::TimestampTz,
        NUMERICOID
            if typmod >= 4
                && ((typmod - 4) >> 16) > 0
                && ((typmod - 4) >> 16) <= 38
                && ((typmod - 4) & 0xffff) <= ((typmod - 4) >> 16) =>
        {
            SnowflakeType::Number {
                precision: ((typmod - 4) >> 16) as u8,
                scale: ((typmod - 4) & 0xffff) as u8,
            }
        }
        _ => SnowflakeType::Text,
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnowflakeRow {
    pub values: Vec<SnowflakeValue>,
    pub key: String,
    pub source_identity: String,
    pub relation_incarnation: u64,
    pub load_generation: u64,
    pub commit_lsn: u64,
    pub record_lsn: u64,
    pub row_ordinal: u32,
    pub event_id: String,
    pub deleted: bool,
}
/// Where a row sits in the source stream
#[derive(Clone, Copy, Debug)]
pub struct RowAt {
    pub commit_lsn: u64,
    pub record_lsn: u64,
    pub ordinal: u32,
}

/// Staged bytes of a row's LSNs, lineage, ordinal, flags and batch id
const STAGED_SYSTEM_BYTES: usize = 128;

impl SnowflakeValue {
    fn staged_bytes(&self) -> usize {
        match self {
            SnowflakeValue::Null => 0,
            SnowflakeValue::Boolean(_) => 1,
            // Shortest round-trip text of a double
            SnowflakeValue::Float(_) => 24,
            SnowflakeValue::Binary(b) => 2 * b.len(),
            SnowflakeValue::Number(s)
            | SnowflakeValue::Text(s)
            | SnowflakeValue::Date(s)
            | SnowflakeValue::Time(s)
            | SnowflakeValue::TimestampNtz(s)
            | SnowflakeValue::TimestampTz(s) => s.len(),
        }
    }
}

impl SnowflakeRow {
    /// Uncompressed bytes the row stages as, the measure the stage caps a
    /// file at: text as is, binary as hex
    pub fn staged_bytes(&self) -> usize {
        let values: usize = self.values.iter().map(SnowflakeValue::staged_bytes).sum();
        values
            + self.key.len()
            + self.source_identity.len()
            + self.event_id.len()
            + STAGED_SYSTEM_BYTES
    }

    /// Row of `values` (one per schema column), with its key and an event id
    /// stable across redelivery of the same source change
    pub fn from_values(
        schema: &TableSchema,
        values: Vec<SnowflakeValue>,
        lineage: Lineage<'_>,
        at: RowAt,
        deleted: bool,
    ) -> Result<Self, String> {
        if values.len() != schema.columns.len() {
            return Err(format!(
                "row has {} values for {} columns",
                values.len(),
                schema.columns.len()
            ));
        }
        let mut key_parts = Vec::new();
        for &i in &schema.key_indexes {
            if values[i] == SnowflakeValue::Null {
                return Err(format!(
                    "key column {} is NULL",
                    schema.columns[i].source_name
                ));
            }
            key_parts.push(format!(
                "{}:{}",
                schema.columns[i].attnum,
                canonical_key(&values[i], schema.columns[i].type_oid)
            ));
        }
        let key = serde_json::to_string(&key_parts).map_err(|e| e.to_string())?;
        let mut digest = Sha256::new();
        for part in [
            lineage.source_identity.as_bytes(),
            schema.database.as_bytes(),
            schema.table.as_bytes(),
            &schema.relation_oid.to_be_bytes(),
            &lineage.relation_incarnation.to_be_bytes(),
            &lineage.load_generation.to_be_bytes(),
            &at.commit_lsn.to_be_bytes(),
            &at.record_lsn.to_be_bytes(),
            &at.ordinal.to_be_bytes(),
            &[u8::from(deleted)],
            key.as_bytes(),
        ] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        let event_id = hex::encode(digest.finalize());
        Ok(Self {
            values,
            key,
            source_identity: lineage.source_identity.into(),
            relation_incarnation: lineage.relation_incarnation,
            load_generation: lineage.load_generation,
            commit_lsn: at.commit_lsn,
            record_lsn: at.record_lsn,
            row_ordinal: at.ordinal,
            event_id,
            deleted,
        })
    }
}
fn canonical_key(v: &SnowflakeValue, type_oid: u32) -> String {
    if let SnowflakeValue::Text(value) = v {
        if type_oid == NUMERICOID {
            return format!("d:{}", normalize_decimal(value));
        }
        if type_oid == BPCHAROID {
            let value = value.trim_end_matches(' ');
            return format!("s:{}:{value}", value.len());
        }
    }
    match v {
        SnowflakeValue::Null => "n".into(),
        SnowflakeValue::Boolean(x) => format!("b:{x}"),
        SnowflakeValue::Number(x) => format!("d:{}", normalize_decimal(x)),
        SnowflakeValue::Float(x) => format!("f:{:016x}", if *x == 0.0 { 0 } else { x.to_bits() }),
        SnowflakeValue::Binary(x) => format!("x:{}", hex::encode(x)),
        SnowflakeValue::Text(x) => format!("s:{}:{x}", x.len()),
        SnowflakeValue::Date(x)
        | SnowflakeValue::Time(x)
        | SnowflakeValue::TimestampNtz(x)
        | SnowflakeValue::TimestampTz(x) => format!("t:{x}"),
    }
}
fn finite_float(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}
fn validate_decimal(x: &str, p: u8, s: u8) -> bool {
    let t = x.trim_start_matches('-');
    let mut parts = t.split('.');
    let whole = parts.next().unwrap_or("");
    let frac = parts.next().unwrap_or("");
    parts.next().is_none()
        && whole.bytes().all(|b| b.is_ascii_digit())
        && frac.bytes().all(|b| b.is_ascii_digit())
        && !(whole.is_empty() && frac.is_empty())
        && frac.len() <= s as usize
        && whole.trim_start_matches('0').len() <= (p - s) as usize
}
fn normalize_decimal(value: &str) -> String {
    let negative = value.starts_with('-');
    let unsigned = value.trim_start_matches('-');
    let (whole, fractional) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let fractional = fractional.trim_end_matches('0');
    let sign = if negative && !(whole == "0" && fractional.is_empty()) {
        "-"
    } else {
        ""
    };
    if fractional.is_empty() {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fractional}")
    }
}
fn format_uuid(x: &[u8; 16]) -> String {
    let h = hex::encode(x);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    if m <= 2 {
        y += 1;
    }
    (y, m as u32, d as u32)
}
fn format_date(days: i32) -> Option<String> {
    let (y, m, d) = civil_from_days(i64::from(days) + 10957);
    (1..=9999)
        .contains(&y)
        .then(|| format!("{y:04}-{m:02}-{d:02}"))
}
fn format_time(us: i64) -> Option<String> {
    if !(0..86_400_000_000).contains(&us) {
        return None;
    }
    let s = us / 1_000_000;
    Some(format!(
        "{:02}:{:02}:{:02}.{:06}",
        s / 3600,
        (s / 60) % 60,
        s % 60,
        us % 1_000_000
    ))
}
fn format_timestamp(us: i64, tz: bool) -> Option<String> {
    let day = i32::try_from(us.div_euclid(86_400_000_000)).ok()?;
    let rem = us.rem_euclid(86_400_000_000);
    Some(format!(
        "{} {}{}",
        format_date(day)?,
        format_time(rem)?,
        if tz { " +00:00" } else { "" }
    ))
}
