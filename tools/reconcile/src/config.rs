use crate::Result;
use clap::Parser;
use reqwest::Url;
use serde::Deserialize;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(
    version,
    about = "Compare a PostgreSQL standby with current-state Snowflake views.",
    after_help = "Use example.toml with dedicated SELECT-only roles and a small warehouse. \
    Name each table as namespace.name, e.g. --table public.airbyte_heartbeat. \
    Pass Snowflake identifiers with their exact case. Set tenant to a non-sensitive metrics alias. \
    For OAuth, replace [snowflake.auth] with method = \"oauth\" and token_file.\n\
    Exit 0 = equal, 1 = confirmed difference, 2 = incomplete/error, 3 = unsettled. \
    Each pass reads through the row cap plus one. No partial pass can succeed."
)]
pub struct Args {
    #[arg(long, help = "Reader settings and paths to credential files (TOML)")]
    pub config: PathBuf,
    #[arg(long, value_parser = label, help = "Non-sensitive tenant label used by Walshadow metrics")]
    pub tenant: String,
    #[arg(long, required = true, value_parser = table, help = "PostgreSQL namespace.name, repeat for tables from the same namespace")]
    pub table: Vec<Table>,
    #[arg(long, value_parser = identifier, help = "Exact test database for this run")]
    pub snowflake_database: String,
    #[arg(long, value_parser = identifier, help = "Exact public-view schema for this run")]
    pub snowflake_schema: String,
    #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u32).range(1..=1_000_000), help = "Rows per side per table")]
    pub max_rows: u32,
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(1..=256), help = "MiB per side per table")]
    pub max_mib: u32,
    #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u32).range(1..=50_000), help = "PostgreSQL rows per second")]
    pub rows_per_second: u32,
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=300), help = "Connection and statement timeout on each side")]
    pub read_timeout_secs: u64,
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=3600), help = "Wall time limit including acknowledgment, scans and settling")]
    pub timeout_secs: u64,
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=1800), conflicts_with = "oracle", help = "Delay before checking if the same differences persist")]
    pub settle_secs: u64,
    #[arg(
        long,
        requires_all = ["target_lsn", "metrics_url"],
        help = "After acknowledgment and standby replay, compare every row once"
    )]
    pub oracle: bool,
    #[arg(long, help = "Emit Prometheus text instead of a JSON report")]
    pub prometheus: bool,
    #[arg(long, requires = "oracle", value_parser = lsn, value_name = "HEX/HEX", help = "Wait until both tenant acknowledgment and standby replay cover this LSN")]
    pub target_lsn: Option<u64>,
    #[arg(long, requires = "oracle", value_parser = https, help = "HTTPS Walshadow metrics endpoint carrying walshadow_tenant_ack_lsn")]
    pub metrics_url: Option<Url>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Table {
    pub namespace: String,
    pub name: String,
}

fn label(value: &str) -> Result<String> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    {
        return Err("invalid label");
    }
    Ok(value.to_owned())
}

fn identifier(value: &str) -> Result<String> {
    if value.is_empty()
        || value.len() > 255
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err("expected a single identifier");
    }
    Ok(value.to_owned())
}

fn table(value: &str) -> Result<Table> {
    let (namespace, name) = value.split_once('.').ok_or("expected namespace.name")?;
    if name.to_ascii_uppercase().starts_with("_WS_") || name.len() > 63 || namespace.len() > 63 {
        return Err("invalid table name");
    }
    Ok(Table {
        namespace: identifier(namespace)?,
        name: identifier(name)?,
    })
}

fn lsn(value: &str) -> Result<u64> {
    let (hi, lo) = value.split_once('/').ok_or("expected HEX/HEX")?;
    let part = |s: &str| {
        if s.len() > 8 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid LSN");
        }
        u32::from_str_radix(s, 16)
            .map(u64::from)
            .map_err(|_| "invalid LSN")
    };
    let target = (part(hi)? << 32) | part(lo)?;
    (target > 0)
        .then_some(target)
        .ok_or("expected a nonzero LSN")
}

fn https(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| "invalid endpoint")?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("expected HTTPS endpoint without credentials, query or fragment");
    }
    Ok(url)
}

impl Args {
    pub fn max_bytes(&self) -> usize {
        self.max_mib as usize * 1024 * 1024
    }

    pub fn read_timeout(&self) -> Duration {
        Duration::from_secs(self.read_timeout_secs)
    }

    pub fn load(&self) -> Result<Config> {
        if self.table.len() > 64
            || self
                .table
                .iter()
                .enumerate()
                .any(|(i, t)| t.namespace != self.table[0].namespace || self.table[..i].contains(t))
        {
            return Err("use at most 64 distinct tables from one namespace per Snowflake schema");
        }
        let input = std::fs::read_to_string(&self.config).map_err(|_| "cannot read config")?;
        let cfg: Config = toml::from_str(&input).map_err(|_| "invalid config, see example.toml")?;
        let pg = &cfg.postgres;
        let sf = &cfg.snowflake;
        if pg.host.is_empty()
            || pg.host.starts_with('/')
            || pg.port == 0
            || pg.database.is_empty()
            || pg.role.is_empty()
        {
            return Err("invalid PostgreSQL connection settings");
        }
        identifier(&sf.role)?;
        identifier(&sf.warehouse)?;
        label(&sf.query_tag)?;
        if https(&sf.account_url)?.path() != "/" {
            return Err("use Snowflake account origin");
        }
        Ok(cfg)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub postgres: Postgres,
    pub snowflake: Snowflake,
    pub https_ca_file: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Postgres {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub role: String,
    pub password_file: PathBuf,
    pub sslrootcert: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snowflake {
    pub account_url: String,
    pub role: String,
    pub warehouse: String,
    pub query_tag: String,
    pub auth: Auth,
}

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "lowercase", deny_unknown_fields)]
pub enum Auth {
    Jwt {
        account: String,
        user: String,
        private_key_file: PathBuf,
    },
    Oauth {
        token_file: PathBuf,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(extra: &[&str]) -> std::result::Result<Args, clap::Error> {
        Args::try_parse_from(
            [
                "reconcile",
                "--config",
                "example.toml",
                "--tenant",
                "test",
                "--table",
                "public.t",
                "--snowflake-database",
                "TRIAL",
                "--snowflake-schema",
                "Public",
            ]
            .into_iter()
            .chain(extra.iter().copied()),
        )
    }

    #[test]
    fn require_named_tables_and_safe_labels() {
        assert!(label("test\n").is_err());
        assert!(label("test\"").is_err());
        assert!(label("").is_err());
        assert!(identifier("db.schema").is_err());
        for input in ["public", "x..y", ".t", "x._ws_1", "x.t' WHERE 1=1", "x.y;"] {
            assert!(table(input).is_err());
        }
        assert!(parse(&["--table", "a.t"]).unwrap().load().is_err());
        assert!(parse(&["--table", "public.t"]).unwrap().load().is_err());
        assert!(parse(&["--table", "public.t2"]).unwrap().load().is_ok());
    }

    #[test]
    fn require_bounded_scans_and_oracle_barriers() {
        for extra in [
            &["--max-rows", "0"][..],
            &["--max-mib", "257"],
            &["--timeout-secs", "0"],
            &["--rows-per-second", "0"],
            &["--settle-secs", "0"],
            &["--oracle"],
            &["--oracle", "--target-lsn", "0/1"],
            &["--target-lsn", "0/1"],
            &[
                "--oracle",
                "--target-lsn",
                "0/1",
                "--metrics-url",
                "http://example.invalid/metrics",
            ],
            &[
                "--oracle",
                "--target-lsn",
                "0/1",
                "--metrics-url",
                "https://example.invalid/metrics",
                "--settle-secs",
                "1",
            ],
        ] {
            assert!(parse(extra).is_err());
        }
        for bad in [
            "0/0",
            "0",
            "1/",
            "100000000/0",
            "0/100000000",
            "1/1/1",
            "0/+2",
            "z/1",
        ] {
            assert!(lsn(bad).is_err());
        }
        assert_eq!(lsn("Ab/FF"), Ok((0xab << 32) + 255));
    }

    #[test]
    fn reject_insecure_settings_and_unrecognized_fields() {
        for bad in [
            "http://host",
            "https://host/?a=b",
            "https://user@host",
            "https://host/#f",
        ] {
            assert!(https(bad).is_err());
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut args = parse(&[]).unwrap();
        args.config = file.path().to_owned();
        let sample = include_str!("../example.toml");
        for settings in [
            sample.replace("standby.example.invalid", "/tmp"),
            sample.replace("snowflakecomputing.com/", "snowflakecomputing.com/path"),
            sample.replace("role = \"RECONCILE_READER\"", "role = \"\""),
            sample.replace("RECONCILE_XS", ""),
            sample.replace("query_tag", "ignored_field"),
            sample.replace("query_tag = \"walshadow-reconcile\"", "query_tag = \"\""),
        ] {
            std::fs::write(&args.config, settings).unwrap();
            assert!(args.load().is_err());
        }
    }
}
