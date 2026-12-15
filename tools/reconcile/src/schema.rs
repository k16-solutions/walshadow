use crate::Result;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use tokio_postgres::types::Type;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Boolean,
    Number(i32, i32),
    Float,
    Binary,
    Text,
    Date,
    Time,
    TimestampNtz,
    TimestampTz,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Column {
    pub name: String,
    pg: Type,
    oid: u32,
    typmod: i32,
    kind: Kind,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Schema {
    pub columns: Vec<Column>,
    pub keys: Vec<usize>,
}

pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl Column {
    pub fn new(name: String, oid: u32, typmod: i32) -> Self {
        let pg = Type::from_oid(oid).unwrap_or(Type::UNKNOWN);
        let kind = match pg {
            Type::BOOL => Kind::Boolean,
            Type::CHAR | Type::INT2 | Type::INT4 | Type::OID => Kind::Number(10, 0),
            Type::INT8 => Kind::Number(19, 0),
            Type::FLOAT4 | Type::FLOAT8 => Kind::Float,
            Type::BYTEA => Kind::Binary,
            Type::DATE => Kind::Date,
            Type::TIME => Kind::Time,
            Type::TIMESTAMP => Kind::TimestampNtz,
            Type::TIMESTAMPTZ => Kind::TimestampTz,
            Type::NUMERIC if typmod >= 4 => {
                let precision = (typmod - 4) >> 16;
                let scale = (typmod - 4) & 0xffff;
                if (1..=38).contains(&precision) && scale <= precision {
                    Kind::Number(precision, scale)
                } else {
                    Kind::Text
                }
            }
            _ => Kind::Text,
        };
        Self {
            name,
            pg,
            oid,
            typmod,
            kind,
        }
    }

    pub fn valid_key(&self) -> bool {
        self.kind != Kind::Text
            || matches!(
                self.pg,
                Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UUID | Type::NUMERIC
            )
    }

    pub fn postgres_expression(&self) -> String {
        let name = quote(&self.name);
        match self.pg {
            Type::CHAR => format!("{name}::integer"),
            Type::FLOAT4 => format!("{name}::double precision"),
            Type::BYTEA => format!("encode({name}, 'hex')"),
            _ => name,
        }
    }

    pub fn snowflake_expression(&self) -> String {
        let name = quote(&self.name);
        match self.kind {
            Kind::Binary => format!("HEX_ENCODE({name})"),
            Kind::Float => {
                let text = format!("TO_CHAR({name}, 'FM0.0000000000000000EE')");
                format!("IFF({name} IS NULL OR TRY_TO_DOUBLE({text}) = {name}, {text}, 'invalid')")
            }
            Kind::Date => format!("TO_CHAR({name}, 'YYYY-MM-DD')"),
            Kind::Time => format!("TO_CHAR({name}, 'HH24:MI:SS.FF9')"),
            Kind::TimestampNtz => format!("TO_CHAR({name}, 'YYYY-MM-DD HH24:MI:SS.FF9')"),
            Kind::TimestampTz => {
                format!("TO_CHAR(CONVERT_TIMEZONE('UTC', {name}), 'YYYY-MM-DD HH24:MI:SS.FF9')")
            }
            _ => name,
        }
    }

    pub fn matches_view(
        &self,
        data_type: &str,
        precision: Option<&str>,
        scale: Option<&str>,
    ) -> bool {
        match self.kind {
            Kind::Number(p, s) => {
                data_type == "NUMBER"
                    && precision.and_then(|v| v.parse().ok()) == Some(p)
                    && scale.and_then(|v| v.parse().ok()) == Some(s)
            }
            Kind::Boolean => data_type == "BOOLEAN",
            Kind::Float => data_type == "FLOAT",
            Kind::Binary => data_type == "BINARY",
            Kind::Text => matches!(data_type, "TEXT" | "VARCHAR"),
            Kind::Date => data_type == "DATE",
            Kind::Time => data_type == "TIME",
            Kind::TimestampNtz => data_type == "TIMESTAMP_NTZ",
            Kind::TimestampTz => data_type == "TIMESTAMP_TZ",
        }
    }

    fn normalized(&self, text: &str, source: bool) -> Result<Vec<u8>> {
        let invalid = "value outside Walshadow type range";
        let bytes = match self.kind {
            Kind::Text if source && self.pg == Type::TIMETZ => {
                let zone = text.find(['+', '-']).ok_or(invalid)?;
                let (time, offset) = text.split_at(zone);
                let time = parse_time(time)?;
                let minutes = if offset.len() == 3 { ":00" } else { "" };
                format!("{}{offset}{minutes}", time.format("%H:%M:%S%.6f")).into_bytes()
            }
            Kind::Text => text.as_bytes().to_owned(),
            Kind::Number(p, s) => decimal(text, Some((p, s)))?.into_bytes(),
            Kind::Boolean => match text {
                "true" | "t" | "1" => vec![1],
                "false" | "f" | "0" => vec![0],
                _ => return Err(invalid),
            },
            Kind::Float => {
                let value = text.parse::<f64>().map_err(|_| invalid)?;
                if !value.is_finite() {
                    return Err(invalid);
                }
                let value = if value == 0.0 { 0.0 } else { value };
                value.to_be_bytes().to_vec()
            }
            Kind::Binary => hex::decode(text).map_err(|_| invalid)?,
            Kind::Date => {
                let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| invalid)?;
                if text.len() != 10 || text.starts_with("0000") {
                    return Err(invalid);
                }
                date.to_string().into_bytes()
            }
            Kind::Time => parse_time(text)?
                .format("%H:%M:%S%.6f")
                .to_string()
                .into_bytes(),
            Kind::TimestampTz | Kind::TimestampNtz => {
                let text = if source && self.kind == Kind::TimestampTz {
                    text.strip_suffix("+00").ok_or(invalid)?
                } else {
                    text
                };
                if text.as_bytes().get(4) != Some(&b'-') || text.starts_with("0000") {
                    return Err(invalid);
                }
                let dt = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                    .map_err(|_| invalid)?;
                if !dt.nanosecond().is_multiple_of(1000) {
                    return Err(invalid);
                }
                dt.and_utc().timestamp_micros().to_be_bytes().to_vec()
            }
        };
        Ok(bytes)
    }
}

fn parse_time(value: &str) -> Result<NaiveTime> {
    NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
        .ok()
        .filter(|t| t.nanosecond().is_multiple_of(1000))
        .ok_or("time outside Walshadow range")
}

fn decimal(value: &str, bounds: Option<(i32, i32)>) -> Result<String> {
    let magnitude = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = magnitude.split_once('.').unwrap_or((magnitude, ""));
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return Err("invalid number");
    }
    let whole = whole.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    if let Some((precision, scale)) = bounds
        && (whole.len() > (precision - scale) as usize || fraction.len() > scale as usize)
    {
        return Err("number outside declared precision");
    }
    let sign = if value.starts_with('-') && (!whole.is_empty() || !fraction.is_empty()) {
        "-"
    } else {
        ""
    };
    let whole = if whole.is_empty() { "0" } else { whole };
    let point = if fraction.is_empty() { "" } else { "." };
    Ok(format!("{sign}{whole}{point}{fraction}"))
}

fn frame(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&(value.len() as u64).to_be_bytes());
    out.extend_from_slice(value);
}

impl Schema {
    pub fn order(&self) -> String {
        self.keys
            .iter()
            .map(|&i| quote(&self.columns[i].name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn encode(&self, values: &[Option<&str>], source: bool) -> Result<(Vec<u8>, Vec<u8>)> {
        if values.len() != self.columns.len() {
            return Err("unexpected result width");
        }
        let mut key = Vec::new();
        let mut row = Vec::new();
        for (&value, column) in values.iter().zip(&self.columns) {
            if let Some(text) = value {
                frame(&mut row, &column.normalized(text, source)?);
            } else {
                row.extend_from_slice(&u64::MAX.to_be_bytes());
            }
        }
        for &index in &self.keys {
            let column = &self.columns[index];
            let text = values[index].ok_or("null primary key")?;
            if column.pg == Type::BPCHAR {
                frame(&mut key, text.trim_end_matches(' ').as_bytes());
            } else if column.pg == Type::NUMERIC
                && column.kind == Kind::Text
                && !matches!(text, "NaN" | "Infinity" | "-Infinity")
            {
                frame(&mut key, decimal(text, None)?.as_bytes());
            } else {
                frame(&mut key, &column.normalized(text, source)?);
            }
        }
        Ok((key, row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(pg: Type) -> Column {
        Column::new("a".to_owned(), pg.oid(), -1)
    }

    #[test]
    fn preserve_unbounded_text_and_type_modifiers() {
        for (precision, scale, expected) in [
            (38, 38, Kind::Number(38, 38)),
            (38, 0, Kind::Number(38, 0)),
            (39, 3, Kind::Text),
            (5, 6, Kind::Text),
            (3, 2047, Kind::Text),
        ] {
            let typmod = (precision << 16) + scale + 4;
            assert_eq!(
                Column::new("n".into(), Type::NUMERIC.oid(), typmod).kind,
                expected
            );
        }
        for (pg, expression) in [
            (Type::CHAR, "\"a\"::integer"),
            (Type::FLOAT4, "\"a\"::double precision"),
            (Type::BYTEA, "encode(\"a\", 'hex')"),
            (Type::INT8, "\"a\""),
        ] {
            assert_eq!(col(pg).postgres_expression(), expression);
        }
        for pg in [
            Type::NUMERIC,
            Type::JSON,
            Type::JSONB,
            Type::INET,
            Type::MONEY,
            Type::PG_LSN,
            Type::UUID,
            Type::INTERVAL,
            Type::INT4_ARRAY,
        ] {
            assert_eq!(col(pg).normalized(" 1.2300 ", true).unwrap(), b" 1.2300 ");
        }
        assert_eq!(decimal("-000.00", Some((2, 2))).unwrap(), "0");
        assert_eq!(decimal("-001.230", Some((3, 2))).unwrap(), "-1.23");
        assert!(decimal("100.50", Some((3, 2))).is_err());
        assert!(decimal("1.009", Some((3, 2))).is_err());
    }

    #[test]
    fn compare_the_exact_binary64_value_including_float_keys() {
        let column = col(Type::FLOAT8);
        assert_eq!(
            column.snowflake_expression(),
            r#"IFF("a" IS NULL OR TRY_TO_DOUBLE(TO_CHAR("a", 'FM0.0000000000000000EE')) = "a", TO_CHAR("a", 'FM0.0000000000000000EE'), 'invalid')"#
        );
        let schema = Schema {
            columns: vec![column],
            keys: vec![0],
        };
        for x in [
            f64::MIN,
            -f64::MIN_POSITIVE,
            -0.0,
            f64::from_bits(1),
            f64::from(0.1f32),
            1.0f64.next_up(),
            f64::MAX,
        ] {
            let row = schema.encode(&[Some(&x.to_string())], true).unwrap();
            let exact = schema.encode(&[Some(&format!("{x:.16E}"))], false).unwrap();
            assert_eq!(row, exact);
        }
        assert!(schema.encode(&[Some("invalid")], false).is_err());
    }

    #[test]
    fn normalize_at_microseconds_without_discarding_precision() {
        for (pg, source, view) in [
            (
                Type::TIMETZ,
                "01:23:45+03:14:15",
                "01:23:45.000000+03:14:15",
            ),
            (Type::TIMETZ, "01:23:45+00", "01:23:45.000000+00:00"),
            (
                Type::TIMESTAMPTZ,
                "1960-01-01 12:34:56+00",
                "1960-01-01 12:34:56.000000000",
            ),
            (
                Type::TIMESTAMP,
                "2000-03-01 00:00:00.1",
                "2000-03-01 00:00:00.100000000",
            ),
            (Type::TIME, "23:59:59.000001", "23:59:59.000001000"),
            (Type::BYTEA, "aaff", "AAFF"),
            (Type::DATE, "1992-02-29", "1992-02-29"),
            (Type::INT8, "-33", "-33.0"),
            (Type::BOOL, "t", "true"),
            (Type::BOOL, "f", "false"),
            (Type::FLOAT8, "-0.0", "0.0"),
        ] {
            let column = col(pg);
            assert_eq!(
                column.normalized(source, true).unwrap(),
                column.normalized(view, false).unwrap()
            );
        }
        for (pg, bad) in [
            (Type::BOOL, "yes"),
            (Type::DATE, "0000-01-01"),
            (Type::DATE, "infinity"),
            (Type::TIMESTAMP, "0000-01-01 01:23:45"),
            (Type::TIMESTAMP, "2020-05-01 12:13:00.000000001"),
            (Type::TIME, "24:00:00"),
            (Type::TIME, "12:00:00.000000001"),
            (Type::FLOAT4, "NaN"),
            (Type::FLOAT8, "Infinity"),
            (Type::NUMERIC, "not-a-number"),
        ] {
            let mut column = col(pg);
            if column.pg == Type::NUMERIC {
                column = Column::new("n".into(), Type::NUMERIC.oid(), (10 << 16) + 4);
            }
            assert!(column.normalized(bad, false).is_err());
        }
    }

    #[test]
    fn frame_nulls_and_composite_keys_unambiguously() {
        let s = Schema {
            columns: vec![col(Type::TEXT), col(Type::TEXT), col(Type::TEXT)],
            keys: vec![0, 1],
        };
        assert!(s.encode(&[None], true).is_err());
        let (a, null) = s.encode(&[Some("a|b"), Some("c"), None], true).unwrap();
        let (b, _) = s.encode(&[Some("a"), Some("b|c"), None], true).unwrap();
        let (_, empty) = s
            .encode(&[Some("a|b"), Some("c"), Some("")], false)
            .unwrap();
        assert_ne!(a, b);
        assert_ne!(null, empty);
        for (ty, left, right) in [(Type::NUMERIC, "1.00", "1"), (Type::BPCHAR, "a  ", "a")] {
            let s = Schema {
                columns: vec![col(ty)],
                keys: vec![0],
            };
            let (ka, ra) = s.encode(&[Some(left)], true).unwrap();
            let (kb, rb) = s.encode(&[Some(right)], false).unwrap();
            assert_eq!(ka, kb);
            assert_ne!(ra, rb);
        }
    }
}
