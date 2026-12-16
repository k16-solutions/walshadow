use percent_encoding::percent_decode_str;
use thiserror::Error;
use toml::Table;

#[path = "../dsn.rs"]
mod upstream;

#[derive(Debug, Error)]
pub enum DsnError {
    #[error("expected a {expected} URL")]
    Scheme { expected: &'static str },
    #[error("invalid {kind} URL: {reason}")]
    Invalid { kind: &'static str, reason: String },
    #[error("{0} URL: no host")]
    NoHost(&'static str),
    #[error("{0} URL: port must be a number in 1..=65535")]
    BadPort(&'static str),
    #[error("{kind} URL: unknown parameter #{position} (supported: {supported})")]
    UnknownParam {
        kind: &'static str,
        position: usize,
        supported: &'static str,
    },
    #[error("ClickHouse URL: parameter \"secure\" takes true or false")]
    NotBool,
    #[error("{0} URL component is not UTF-8")]
    BadEncoding(&'static str),
}

impl DsnError {
    fn sanitized(kind: &'static str, error: upstream::DsnError) -> Self {
        use upstream::DsnError as Raw;
        match error {
            Raw::Scheme { expected, .. } => Self::Scheme { expected },
            Raw::Invalid { reason, .. } => {
                let mentions = |option: &str| {
                    reason
                        .split(|c: char| !c.is_ascii_alphanumeric())
                        .any(|word| word.eq_ignore_ascii_case(option))
                };
                let reason = match reason.as_str() {
                    "multiple hosts are not supported" => "multiple hosts are not supported",
                    "host is not UTF-8" => "host is not UTF-8",
                    _ if mentions("sslmode") || mentions("PGSSLMODE") => "invalid sslmode",
                    _ if mentions("port") || mentions("PGPORT") => "invalid port",
                    _ => "invalid connection settings",
                };
                Self::Invalid {
                    kind,
                    reason: reason.into(),
                }
            }
            Raw::NoHost(_) => Self::NoHost(kind),
            Raw::BadPort(_) => Self::BadPort(kind),
            Raw::UnknownParam {
                url,
                key,
                supported,
            } => {
                let query = url.split_once('?').map_or("", |(_, query)| query);
                let position = query
                    .split('&')
                    .filter(|p| !p.is_empty())
                    .take_while(|p| {
                        let name = p.split('=').next().unwrap_or_default();
                        !percent_decode_str(name)
                            .decode_utf8_lossy()
                            .eq_ignore_ascii_case(&key)
                    })
                    .count()
                    + 1;
                Self::UnknownParam {
                    kind,
                    position,
                    supported,
                }
            }
            Raw::NotBool { .. } => Self::NotBool,
            Raw::BadEncoding(_) => Self::BadEncoding(kind),
        }
    }
}

pub fn source_table(url: &str) -> Result<Table, DsnError> {
    let Some((scheme @ ("postgres" | "postgresql"), rest)) = url.split_once("://") else {
        return Err(DsnError::Scheme {
            expected: "postgres://",
        });
    };
    let (authority, suffix) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
    let (path, query) = suffix.split_once('?').unwrap_or((suffix, ""));
    let mut dsn = format!("{scheme}://{authority}{}", path.replace('@', "%40"));
    if !query.is_empty() {
        dsn.push('?');
        dsn.push_str(&query.replace('@', "%40").replace('?', "%3F"));
    }
    upstream::source_table(&dsn).map_err(|e| DsnError::sanitized("PostgreSQL", e))
}

pub fn ch_table(url: &str) -> Result<Table, DsnError> {
    upstream::ch_table(url).map_err(|e| DsnError::sanitized("ClickHouse", e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_errors_omit_input_from_diagnostics() {
        for err in [
            source_table("mysql://u:canary@h/d"),
            source_table("host=db password=canary"),
            source_table("postgres://h/d?password=abc@canaryhost?canarykey=1&sslmode=invalid"),
            source_table("postgres://h/d?password=abc@canaryhost?canarykey=1&sslpassword=canary"),
            source_table("postgres://h/d?password=canary&port=bogus"),
            source_table("postgres://h1,h2/canary"),
            source_table("postgres:///canary?host=%2Ftmp%FF"),
            source_table("postgres://u:canary@h:0/d"),
            source_table("postgres:///canary"),
            source_table("postgres://h/d?canary=x"),
            source_table("postgres://h/d?password=canary&sslmode=bad"),
            source_table("POSTGRES://u:canary@h/d?user=x"),
            source_table("postgres://h/d?slot=canary%FF"),
            source_table("postgres://u:canary%FF@h/d"),
            ch_table("canary"),
            ch_table("clickhouse://u:canary@h:bad/d"),
            ch_table("clickhouse://h/canary?port=0"),
            ch_table("clickhouse://h/d?%63anary=x"),
            ch_table("clickhouse://h/d?secure=canary"),
            ch_table("clickhouse:/canary"),
            ch_table("clickhouse://h/d?password=canary%FF"),
        ]
        .map(Result::unwrap_err)
        {
            let error = anyhow::Error::new(err).context("decode connection");
            for cause in error.chain() {
                let rendered = format!("{cause} {cause:?} {cause:#?}");
                assert!(!rendered.contains("canary"), "connection input leaked");
            }
            let rendered = format!("{error:#} {error:?} {error:#?}");
            assert!(!rendered.contains("canary"), "connection input leaked");
        }
    }
    #[test]
    fn query_credentials_cannot_change_the_host_or_start_new_options() {
        for (url, password) in [
            (
                "postgres://h/d?password=abc@canaryhost?canarykey=1",
                "abc@canaryhost?canarykey=1",
            ),
            (
                "postgres://h:5432/d?password=pw@x?canary=1&sslmode=require",
                "pw@x?canary=1",
            ),
            ("postgresql://u@h/d?password=se@cr?x=1", "se@cr?x=1"),
            (
                "postgres://h/d?password=a%40b%3Fc%3D1%26d+%2540",
                "a@b?c=1&d+%40",
            ),
            ("postgres://h/d?password=a@b+c%26d", "a@b+c&d"),
        ] {
            let table = source_table(url).expect("valid query password");
            assert_eq!(table["host"].as_str(), Some("h"));
            assert_eq!(table["dbname"].as_str(), Some("d"));
            assert_eq!(table["password"].as_str(), Some(password));
            assert_eq!(
                table.contains_key("user"),
                url.starts_with("postgresql://u@")
            );
        }
    }

    #[test]
    fn options_are_located_by_position_without_including_untrusted_keys() {
        for (result, n) in [
            (source_table("postgres://h/d?slot=x&&%63anary=1"), 2),
            (ch_table("clickhouse://h/d?secure=1&user=x&CanaRy=1"), 3),
        ] {
            let error = result.unwrap_err();
            assert!(matches!(error, DsnError::UnknownParam { position, .. } if position == n));
            assert!(
                !format!("{error:?} {error}")
                    .to_ascii_lowercase()
                    .contains("canary")
            );
        }
    }

    #[test]
    fn invalid_sslmode_reports_the_option_without_its_value() {
        let url = "postgres://u:canary@db/app?sslmode=verify_full";
        let upstream_error = |reason: &str| {
            DsnError::sanitized(
                "PostgreSQL",
                upstream::DsnError::Invalid {
                    url: url.into(),
                    kind: "PostgreSQL",
                    reason: reason.into(),
                },
            )
        };
        for error in [
            source_table(url).unwrap_err(),
            upstream_error("unsupported PGSSLMODE=verify_full"),
        ] {
            assert_eq!(error.to_string(), "invalid PostgreSQL URL: invalid sslmode");
        }
        assert_eq!(
            upstream_error("invalid PGPORT=canary").to_string(),
            "invalid PostgreSQL URL: invalid port"
        );
        assert_eq!(
            upstream_error("unsupported setting").to_string(),
            "invalid PostgreSQL URL: invalid connection settings"
        );
    }

    #[test]
    fn postgres_database_path_cannot_replace_an_endpoint() {
        let table = source_table("postgres://h/app@other?sslmode=require").unwrap();
        assert_eq!(table["host"].as_str(), Some("h"));
        assert_eq!(table["dbname"].as_str(), Some("app@other"));
        assert_eq!(table["sslmode"].as_str(), Some("require"));
    }
}
