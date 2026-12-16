//! k16 fork: the `ctl tenant` verbs, tenant-scoped reads and writes and the
//! tenant listing, attached to `ops::ctl` as its `tenant` child module. See
//! FORK.md.

use super::*;

/// Read verbs carry `tenant = "<id>"`; config writes nest under
/// `[tenant.<id>]` so they land in that tenant's view
pub(super) fn scope_to_tenant(mut command: Command, id: &str) -> Command {
    match command.verb.as_str() {
        "apply" | "unset" if !command.reads_stdin => {
            let mut tenant = Table::new();
            tenant.insert(id.into(), Value::Table(std::mem::take(&mut command.body)));
            command.body.insert("tenant".into(), Value::Table(tenant));
        }
        "tables" | "columns" | "schemas" => {
            command.body.insert("tenant".into(), id.into());
        }
        _ => {}
    }
    command
}

#[derive(Debug, Subcommand)]
pub(super) enum TenantCommand {
    /// Every tenant with its database, phase and lag
    List,
    /// One tenant's declaration, passwords masked
    Show { id: String },
    /// Declare a tenant; it attaches, loads its tables and then streams.
    /// The spec holds the tenant's sections (`[snowflake]`, `[stream]`,
    /// `[table.*]`, …) as in a single-database config
    Add {
        id: String,
        #[arg(long)]
        dbname: String,
        /// Spec file; `-` reads stdin
        #[arg(long)]
        spec: Option<PathBuf>,
        #[arg(long, value_enum)]
        initial_load: Option<InitialLoad>,
    },
    /// Replace a tenant's spec. Credentials, role, warehouse and table rules
    /// apply live; a new database or destination identity re-attaches it
    Update {
        id: String,
        #[arg(long)]
        dbname: Option<String>,
        #[arg(long)]
        spec: Option<PathBuf>,
    },
    /// Stop and forget a tenant; its destination data stays
    Remove { id: String },
    /// Stop a tenant without forgetting it; it holds no WAL while detached
    Detach { id: String },
    /// Re-attach a detached tenant, reloading every table
    Attach { id: String },
}

impl TenantCommand {
    pub(super) fn into_command(self) -> Result<Command> {
        let id_body = |id: String| pair("id", id.into());
        match self {
            Self::List => Ok(sugar("tenants", Table::new())),
            Self::Show { id } => Ok(sugar("tenant-show", id_body(id))),
            Self::Remove { id } => Ok(sugar("tenant-remove", id_body(id))),
            Self::Detach { id } => {
                let mut body = id_body(id);
                body.insert("state".into(), "detached".into());
                Ok(sugar("tenant-state", body))
            }
            Self::Attach { id } => {
                let mut body = id_body(id);
                body.insert("state".into(), "active".into());
                Ok(sugar("tenant-state", body))
            }
            Self::Add {
                id,
                dbname,
                spec,
                initial_load,
            } => {
                let mut body = read_spec(spec.as_deref())?;
                body.insert("dbname".into(), dbname.into());
                if let Some(mode) = initial_load {
                    body.insert("initial_load".into(), mode.as_str().into());
                }
                Ok(sugar("tenant-put", tenant_block(&id, body)))
            }
            Self::Update { id, dbname, spec } => {
                let mut body = read_spec(spec.as_deref())?;
                match dbname {
                    Some(db) => {
                        body.insert("dbname".into(), db.into());
                    }
                    None if !body.contains_key("dbname") => anyhow::bail!(
                        "update replaces the whole spec: pass --dbname or put dbname in the spec"
                    ),
                    None => {}
                }
                Ok(sugar("tenant-put", tenant_block(&id, body)))
            }
        }
    }
}

pub(super) fn render_tenants(root: &Table) -> Option<String> {
    let rows = root.get("tenants")?.as_array()?;
    let cells: Vec<[String; 9]> = rows
        .iter()
        .filter_map(Value::as_table)
        .map(|t| {
            let num = |k: &str| {
                t.get(k)
                    .and_then(Value::as_integer)
                    .map_or(String::new(), |n| n.to_string())
            };
            let reason = match (
                t.get("detach_reason").and_then(Value::as_str),
                t.get("detach_detail").and_then(Value::as_str),
            ) {
                (Some(class), Some(detail)) if !detail.is_empty() => {
                    format!("{class}: {}", detail.replace(['\r', '\n'], " "))
                }
                (Some(class), _) => class.to_string(),
                (None, Some(detail)) => detail.replace(['\r', '\n'], " "),
                (None, None) => String::new(),
            };
            [
                str_of(t, "id"),
                str_of(t, "dbname"),
                str_of(t, "desired"),
                str_of(t, "phase"),
                num("lag_bytes"),
                str_of(t, "ack_lsn"),
                str_of(t, "detached_at"),
                reason,
                str_of(t, "registry_error"),
            ]
        })
        .collect();
    let header = [
        "TENANT",
        "DATABASE",
        "DESIRED",
        "PHASE",
        "LAG_BYTES",
        "ACK_LSN",
        "DETACHED_AT",
        "REASON",
        if cells.iter().any(|row| !row[8].is_empty()) {
            "REGISTRY_ERROR"
        } else {
            ""
        },
    ];
    let mut widths = header.map(str::len);
    for row in &cells {
        for (w, c) in widths.iter_mut().zip(row) {
            *w = (*w).max(c.len());
        }
    }
    let line = |cols: [&str; 9]| {
        cols.iter()
            .zip(widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_string()
    };
    let mut out = vec![line(header)];
    for row in &cells {
        out.push(line(row.each_ref().map(String::as_str)));
    }
    Some(out.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_tenants_shows_detach_time_and_reason_variants() {
        let payload = "\
            [[tenants]]\n\
            id = 'a'\ndbname = 'a_db'\ndesired = 'active'\nphase = 'active'\nlag_bytes = 0\nack_lsn = '0/10'\n\
            [[tenants]]\n\
            id = 'b'\ndbname = 'b_db'\ndesired = 'active'\nphase = 'detached'\nlag_bytes = 0\nack_lsn = '0/0'\n\
            detach_reason = 'lag'\ndetach_detail = \"line1\\nline2\"\ndetached_at = '2023-11-14T22:13:20Z'\n\
            [[tenants]]\n\
            id = 'c'\ndbname = 'c_db'\ndesired = 'detached'\nphase = 'detached'\nlag_bytes = 0\nack_lsn = '0/0'\n\
            detach_reason = 'operator'\n\
            [[tenants]]\n\
            id = 'd'\ndbname = 'd_db'\ndesired = 'active'\nphase = 'detached'\nlag_bytes = 0\nack_lsn = '0/0'\n\
            detach_detail = 'legacy detail'\n";
        let out = render("tenants", payload);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 5, "{out}");
        assert!(!lines[0].contains("REGISTRY_ERROR"), "{out}");
        assert!(lines[0].contains("DETACHED_AT") && lines[0].contains("REASON"));
        assert!(lines[1].ends_with("0/10"), "{}", lines[1]);
        assert!(lines[2].contains("2023-11-14T22:13:20Z"), "{}", lines[2]);
        assert!(lines[2].ends_with("lag: line1 line2"), "{}", lines[2]);
        assert!(lines[3].ends_with("operator"), "{}", lines[3]);
        assert!(lines[4].ends_with("legacy detail"), "{}", lines[4]);
    }

    #[test]
    fn tenant_listing_shows_detach_and_registry_failure_together() {
        let out = render(
            "tenants",
            r#"
            [[tenants]]
            id = "a"
            phase = "detached"
            detach_reason = "lag"
            detached_at = "2023-11-14T22:13:20Z"
            registry_error = "invalid declaration"
            [[tenants]]
            id = "b"
            phase = "rejected"
            registry_error = "destination collision"
        "#,
        );
        let lines: Vec<_> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{out}");
        assert!(lines[0].ends_with("REGISTRY_ERROR"), "{out}");
        assert!(lines[1].contains("2023-11-14T22:13:20Z  lag"), "{out}");
        assert!(lines[1].ends_with("invalid declaration"), "{out}");
        assert!(lines[2].contains("rejected"), "{out}");
        assert!(lines[2].ends_with("destination collision"), "{out}");
    }
}
