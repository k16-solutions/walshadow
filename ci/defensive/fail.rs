fn queries() {
    // ruleid: walshadow-sql-interpolation
    format!("SELECT {column} FROM users");
    // ruleid: walshadow-sql-interpolation
    format!("SELECT id, {column} FROM users");
    // ruleid: walshadow-sql-interpolation
    format!("INSERT INTO records VALUES ($1, {value})");
    format!(
        // ruleid: walshadow-sql-interpolation
        "INSERT INTO t VALUES ({safe}, {v}, now())",
        safe = quote_literal(x)
    );
    format!(
        // ruleid: walshadow-sql-interpolation
        "INSERT INTO t VALUES ({raw}, {safe})",
        safe = quote_literal(x)
    );
    format!(
        // ruleid: walshadow-sql-interpolation
        "INSERT INTO t VALUES ({a}, {b}, {c})",
        a = sql_str(x),
        c = sql_str(y)
    );
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {table}");
    // ruleid: walshadow-sql-interpolation
    format!("DROP TABLE IF EXISTS {}", config.table);
    // ruleid: walshadow-sql-interpolation
    format!("select * from users where name = '{user}'");
    // ruleid: walshadow-sql-interpolation
    format!("INSERT INTO {} VALUES ({})", quote_ident(table)?, value);
    // ruleid: walshadow-sql-interpolation
    format!("SELECT {} FROM {}", raw, quote_ident(table)?);
    // ruleid: walshadow-sql-interpolation
    format!(r#"ALTER TABLE "{table}" ADD COLUMN id INTEGER"#);
    // ruleid: walshadow-sql-interpolation
    write!(sql, "DELETE FROM {table} WHERE id = $1");
    let safe = quote_ident(table)?;
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {safe} JOIN {other} USING (id)");
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM t WHERE name = {}", value);
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM t WHERE name = {provided}");
    // ruleid: walshadow-sql-interpolation
    format!("INSERT INTO records (name) VALUES ({v})");
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {}", request.object.trim());
    // ruleid: walshadow-sql-interpolation
    format!("COPY INTO {table} FROM @{stage}", table = quote_ident(raw)?);
    let table = crate::pg::quote_ident(name);
    format!("SELECT * FROM {table}");
    let table = raw;
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {table}");
}

fn shadowed_names() {
    let table = target.sql();
    format!("SELECT * FROM {table}");
    let table = raw;
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {table}");
    let dest = ddl.target_sql();
    let dest = raw;
    // ruleid: walshadow-sql-interpolation
    format!("TRUNCATE TABLE {dest}");
    let source = crate::pg::qualified(name);
    let source = raw;
    // ruleid: walshadow-sql-interpolation
    format!("SELECT * FROM {source}");
}

fn logs() {
    // ruleid: walshadow-credential-log
    tracing::info!(target: "walshadow", password = %config.password, "opening");
    // ruleid: walshadow-credential-log
    debug!(?access_token, "refresh");
    // ruleid: walshadow-credential-log
    tracing::warn!("credentials: {secret_key:?}");
    // ruleid: walshadow-credential-log
    log::error!("auth: {}", auth.token.as_str());
    // ruleid: walshadow-credential-log
    tracing::error!("auth: {}", cfg.password.as_deref().unwrap_or("<unset>"));
    // ruleid: walshadow-credential-log
    eprintln!("url = {}", args.source_url);
    // ruleid: walshadow-credential-log
    dbg!(&config.private_key);
    // ruleid: walshadow-credential-log
    tracing::info!(token = %value, "refreshing");
    // ruleid: walshadow-credential-log
    tracing::info!("auth: {}", token.trim());
    // ruleid: walshadow-credential-log
    tracing::info!(token = %value.as_str(), "refresh");
}

#[derive(Debug, Clone)]
enum AuthConfig {
    // ruleid: walshadow-credential-debug
    Password(String),
    OAuth {
        // ruleid: walshadow-credential-debug
        access_token: String,
    },
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub user: String,
    // ruleid: walshadow-credential-debug
    pub(crate) password: Option<String>,
    // ruleid: walshadow-credential-debug
    secret_access_key: String,
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            // ruleid: walshadow-credential-debug-field
            .field("key", &self.api_key)
            // ruleid: walshadow-credential-debug-field
            .field("password", &self.password.clone())
            // ruleid: walshadow-credential-debug-field
            .field("password", &self.password.to_owned())
            // ruleid: walshadow-credential-debug-field
            .field("key", &self.api_key.as_str().to_string())
            .finish()
    }
}

impl std::fmt::Debug for BackupConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // ruleid: walshadow-credential-log
        write!(f, "{}", self.secret_key)
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Token")
            // ruleid: walshadow-credential-debug-field
            .field(&self.access_token)
            .finish()?;
        // ruleid: walshadow-credential-debug-field
        f.write_str(self.access_token.as_str())
    }
}
