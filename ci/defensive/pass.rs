#[derive(Debug, Clone)]
struct ClientConfig {
    host: String,
    token_file: String,
    private_key_path: String,
}

#[derive(Debug)]
enum Credentials {
    Key { private_key_file: String },
    OAuth { token_file: String },
}

struct SecretConfig {
    password: Option<String>,
}

impl std::fmt::Debug for SecretConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretConfig")
            .field("password", &self.password.as_ref().map(|_| "***"))
            .finish()
    }
}

fn queries() {
    format!("SELECT * FROM {}", crate::pg::quote_ident(table));
    format!("UPDATE {} SET name = $1", target.sql());
    format!("UPDATE {table} SET name = $1", table = target.sql());
    format!(
        "INSERT INTO records VALUES ({a}, {b})",
        a = quote_literal(x),
        b = quote_literal(y)
    );
    format!(
        "SHOW TABLES LIKE {} IN SCHEMA {}",
        quote_literal(name),
        quote_ident(db)?
    );
    format!(
        "COPY INTO {} FROM @{}",
        quote_ident(table)?,
        quote_qualified_ident(stage)?
    );
    let quoted = crate::pg::quote_ident(table);
    format!("DELETE FROM {quoted} WHERE name = $1");
    let stage = quote_qualified_ident(stage)?;
    format!("COPY INTO {} FROM @{stage}", quote_ident(table)?);
    let value = quote_literal(input);
    format!("SELECT * FROM t WHERE name = {value}");
    format!("SELECT * FROM {}", quoted);
    format!("SELECT * FROM {}", quoted.as_str());
    format!("SELECT * FROM {table}", table = quote_ident(name)?);
    format!(
        "SELECT * FROM {table} WHERE name = {value}",
        table = quote_ident(name)?,
        value = quote_literal(input)
    );
    format!("SELECT id, name, role FROM users WHERE id = $1");
    format!("SELECT * FROM users WHERE id >= {min_id}");
    format!("unable to select {name} from {table}");
}

fn shadowed_names() {
    let table = target.sql();
    format!("SELECT * FROM {table}");
    let table = raw;
    let table = quote_ident(table)?;
    format!("SELECT * FROM {table}");
}

fn logs() {
    tracing::info!(
        configured = config.password.is_some(),
        "password configured"
    );
    tracing::warn!(token = "[redacted]", "refresh failed");
    debug!(path = %config.token_file.display(), "loading token");
    log::info!("token file: {}", config.token_file);
    tracing::warn!(token = %redact(token), "request rejected");
    tracing::debug!(configured = cfg.password.as_deref().is_some());
    println!("password is required");
    eprintln!("invalid API key for {user}");
}
