use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::net::{UnixStream, unix::UCred};
use toml::{Table, Value};

use super::{RegistryRow, TENANT_SECTIONS, decl_from_row, validate_id};

#[derive(Default)]
struct Mutation {
    tenant: String,
    diff: String,
    saved: bool,
}

tokio::task_local! {
    static CONTROL: RefCell<Mutation>;
}

pub(crate) async fn control(
    stream: &UnixStream,
    buf: &[u8],
    dispatch: impl Future<Output = String>,
) -> String {
    let head = buf.split(|b| *b == b'\n').next().unwrap();
    let Some(
        command @ ("apply" | "unset" | "reload" | "tenant-put" | "tenant-remove" | "tenant-state"),
    ) = std::str::from_utf8(head)
        .ok()
        .and_then(|s| s.split_whitespace().next())
    else {
        return dispatch.await;
    };
    let peer = stream.peer_cred().ok();
    CONTROL
        .scope(RefCell::default(), async {
            let reply = dispatch.await;
            let change = CONTROL.with(RefCell::take);
            let outcome = match (reply.starts_with("OK"), change.saved) {
                (false, true) => "saved_error",
                (false, false) => "rejected",
                (true, _) => "ok",
            };
            let diff = if change.saved {
                change.diff.as_str()
            } else {
                ""
            };
            emit(command, &change.tenant, outcome, diff, peer);
            reply
        })
        .await
}

pub(crate) fn target(verb: &str, body: &Table) {
    let _ = CONTROL.try_with(|record| {
        record.borrow_mut().tenant = match verb {
            "tenant-remove" | "tenant-state" => body
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| validate_id(id).is_ok())
                .unwrap_or_default()
                .to_owned(),
            "apply" | "unset" | "tenant-put" => tenants(body)
                .into_iter()
                .flat_map(Table::keys)
                .filter(|id| validate_id(id).is_ok())
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(","),
            _ => String::new(),
        };
    });
}

pub(crate) fn edit(root: &mut Table, update: impl FnOnce(&mut Table)) {
    let before = root.clone();
    update(root);
    let _ = CONTROL.try_with(|record| record.borrow_mut().diff = diff(&before, root));
}

pub(crate) fn saved() {
    let _ = CONTROL.try_with(|record| record.borrow_mut().saved = true);
}

pub(super) fn tenant_saved(change_for: impl FnOnce(&str) -> String) {
    let _ = CONTROL.try_with(|record| {
        let mut change = record.borrow_mut();
        change.saved = true;
        change.diff = change_for(&change.tenant);
    });
}

fn tenants(root: &Table) -> Option<&Table> {
    root.get("tenant").and_then(Value::as_table)
}

fn diff(before: &Table, after: &Table) -> String {
    diff_where(before, after, |_| true)
}

fn keys<'a>(before: &'a Table, after: &'a Table) -> impl Iterator<Item = &'a String> {
    before
        .keys()
        .chain(after.keys().filter(|k| !before.contains_key(*k)))
}

fn diff_where(before: &Table, after: &Table, include: impl Fn(&str) -> bool) -> String {
    let mut fields = Vec::new();
    for key in keys(before, after).filter(|k| include(k)) {
        let op = match (before.get(key), after.get(key)) {
            (None, _) => '+',
            (_, None) => '-',
            (a, b) if a == b => continue,
            _ => '~',
        };
        let name = match key.as_str() {
            k if TENANT_SECTIONS.contains(&k) => k,
            k @ ("source" | "tenant" | "tenants" | "dbname" | "state" | "initial_load"
            | "max_lag_bytes") => k,
            _ => "other",
        };
        fields.push(format!("{op}{name}"));
    }
    fields.join(",")
}

pub(super) struct SqlEdit {
    pub id: String,
    pub before: Option<RegistryRow>,
}

pub(crate) struct Pending {
    tenants: Table,
    commands: BTreeMap<String, Table>,
}

impl Pending {
    pub(super) fn new(mut prior: Table) -> Self {
        let tenants = match prior.remove("tenant") {
            Some(Value::Table(rows)) => rows,
            _ => Table::new(),
        };
        Self {
            tenants,
            commands: BTreeMap::new(),
        }
    }

    pub(super) fn changes(&self, after: &Table) -> BTreeMap<String, String> {
        let empty = Table::new();
        let before = &self.tenants;
        let after = tenants(after).unwrap_or(&empty);
        let mut changes = BTreeMap::new();
        for (id, body) in after {
            let change = match before.get(id) {
                None => "create".into(),
                Some(old) if old == body => continue,
                Some(old) => {
                    let old = old.as_table().unwrap_or(&empty);
                    let new = body.as_table().unwrap();
                    let credited = self.commands.get(id).unwrap_or(old);
                    diff_where(old, new, |key| credited.get(key) != new.get(key))
                }
            };
            if !change.is_empty() {
                changes.insert(id.clone(), change);
            }
        }
        for id in before.keys() {
            if !after.contains_key(id) && validate_id(id).is_ok() {
                changes.insert(id.clone(), "remove".into());
            }
        }
        changes
    }

    pub(super) fn account(&mut self, edit: &SqlEdit, accepted: &Table) -> String {
        let id = edit.id.as_str();
        let Some(after) = tenants(accepted)
            .and_then(|t| t.get(id))
            .and_then(Value::as_table)
        else {
            self.commands.remove(id);
            self.tenants.remove(id);
            return "remove".into();
        };
        let Some(row) = &edit.before else {
            self.commands.remove(id);
            self.tenants
                .insert(edit.id.clone(), Value::Table(after.clone()));
            return "create".into();
        };
        let (before, repaired) = if let Ok(decl) = decl_from_row(row) {
            (decl.fragment_body(), false)
        } else {
            let (_, dbname, _, state) = row;
            let mut metadata = Table::new();
            metadata.insert("dbname".into(), dbname.clone().into());
            if state != "active" {
                metadata.insert("state".into(), state.clone().into());
            }
            (metadata, true)
        };
        let known = |k: &str| !repaired || matches!(k, "dbname" | "state");
        let mut caller = diff_where(&before, after, known);
        if repaired {
            if !caller.is_empty() {
                caller.push(',');
            }
            caller.push_str("~other");
        }
        if let Some(old) = self.tenants.get(id).and_then(Value::as_table) {
            let credited = self
                .commands
                .entry(edit.id.clone())
                .or_insert_with(|| old.clone());
            credited.retain(|key, _| known(key));
            apply_command(credited, &before, after);
        }
        caller
    }

    pub(super) fn published(&self, accepted: &Table) {
        for (id, diff) in self.changes(accepted) {
            emit("registry-sync", &id, "ok", &diff, None);
        }
    }
}

fn apply_command(prior: &mut Table, before: &Table, after: &Table) {
    for key in keys(before, after) {
        if before.get(key) == after.get(key) {
            continue;
        }
        let Some(value) = after.get(key) else {
            prior.remove(key);
            continue;
        };
        if let (Some(Value::Table(before)), Value::Table(after)) = (before.get(key), value)
            && let Some(section) = prior
                .entry(key.clone())
                .or_insert_with(|| Value::Table(Table::new()))
                .as_table_mut()
        {
            apply_command(section, before, after);
        } else {
            prior.insert(key.clone(), value.clone());
        }
    }
}

fn emit(command: &str, tenant: &str, outcome: &str, diff: &str, peer: Option<UCred>) {
    tracing::info!(
        target: "walshadow::audit",
        timestamp_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
        command,
        tenant = (!tenant.is_empty()).then_some(tenant),
        outcome,
        diff = if diff.is_empty() { "none" } else { diff },
        uid = peer.map(|p| p.uid()),
        gid = peer.map(|p| p.gid()),
        pid = peer.and_then(|p| p.pid()),
        "configuration audit"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_and_save_without_a_control_request() {
        let mut root = Table::new();
        edit(&mut root, |root| {
            root.insert("stream".into(), Value::Table(Table::new()));
        });
        saved();
        assert!(root["stream"].is_table());
    }

    fn row(spec: &str) -> RegistryRow {
        ("a".into(), "a_db".into(), spec.into(), "active".into())
    }

    #[tokio::test]
    async fn command_claims_only_its_own_change_in_a_mixed_publication() {
        let before: Table = r#"
            [tenant.a]
            dbname = "a_db"
            initial_load = "copy"
            [tenant.a.ch]
            password = "old"
            [tenant.b]
            dbname = "unchanged"
            [tenant.c]
            dbname = "removed"
        "#
        .parse()
        .unwrap();
        let after: Table = r#"
            [tenant.a]
            dbname = "a_db"
            initial_load = "copy"
            [tenant.a.ch]
            password = "postgresql://test:CANARY@invalid"
            [tenant.b]
            dbname = "unchanged"
            [tenant.d]
            dbname = "new"
        "#
        .parse()
        .unwrap();
        let edit = SqlEdit {
            id: "a".into(),
            before: Some(row("[ch]\npassword = 'old'")),
        };
        let mut pending = Pending::new(before);
        let diff = pending.account(&edit, &after);
        CONTROL
            .scope(RefCell::default(), async {
                target("tenant-put", &"[tenant.a]".parse().unwrap());
                tenant_saved(|_| diff);
                let change = CONTROL.with(RefCell::take);
                assert!(change.saved);
                assert_eq!(change.diff, "~ch");
            })
            .await;
        assert_eq!(
            pending.changes(&after),
            BTreeMap::from([("c".into(), "remove".into()), ("d".into(), "create".into()),])
        );
        assert!(Pending::new(after.clone()).changes(&after).is_empty());
    }

    impl SqlEdit {
        fn split(&self, prior: &Table, accepted: &Table) -> (String, String) {
            let mut pending = Pending::new(prior.clone());
            let caller = pending.account(self, accepted);
            let sync = pending
                .changes(accepted)
                .remove(&self.id)
                .unwrap_or_default();
            (caller, sync)
        }
    }

    #[test]
    fn sync_reports_only_sql_edits_that_survive_a_replacement() {
        let fragment = |spec| decl_from_row(&row(spec)).unwrap().to_fragment();
        let prior = fragment("[ch]\nhost='old'\npassword='original'");
        let edit = SqlEdit {
            id: "a".into(),
            before: Some(row("[ch]\nhost='old'\npassword='CANARY'")),
        };
        let both = fragment("[ch]\nhost='new'\npassword='CANARY'");
        assert_eq!(edit.split(&prior, &both), ("~ch".into(), "~ch".into()));
        let replaced = fragment("[ch]\nhost='new'\npassword='final'");
        assert_eq!(edit.split(&prior, &replaced), ("~ch".into(), String::new()));
        assert_eq!(edit.split(&prior, &prior), ("~ch".into(), String::new()));
        assert_eq!(
            edit.split(&prior, &Table::new()),
            ("remove".into(), String::new())
        );
        let bad = SqlEdit {
            id: "a".into(),
            before: Some(row("CANARY_KEY = [CANARY_VALUE")),
        };
        assert_eq!(bad.split(&prior, &prior), ("~other".into(), String::new()));
        let mut repaired = prior.clone();
        let body = repaired["tenant"]["a"].as_table_mut().unwrap();
        body.insert("dbname".into(), "moved".into());
        body.insert("state".into(), "detached".into());
        let malformed = SqlEdit {
            id: "a".into(),
            before: Some((
                "a".into(),
                "moved".into(),
                "bad = [".into(),
                "detached".into(),
            )),
        };
        assert_eq!(
            malformed.split(&prior, &repaired),
            ("~other".into(), "~dbname,+state".into())
        );
        assert_eq!(
            malformed.split(&prior, &prior),
            ("~dbname,-state,~other".into(), String::new())
        );
        assert_eq!(
            bad.split(&repaired, &prior),
            ("~other".into(), "~dbname,-state".into())
        );
    }

    #[test]
    fn pending_publication_coalesces_sql_edits_without_replaying_command_fields() {
        let fragment = |spec| decl_from_row(&row(spec)).unwrap().to_fragment();
        let prior = fragment("[ch]\nhost='old'\npassword='original'");
        let mut pending = Pending::new(prior);
        let edit = SqlEdit {
            id: "a".into(),
            before: Some(row("[ch]\nhost='old'\npassword='CANARY'")),
        };
        let visible = fragment("[ch]\nhost='new'\npassword='CANARY'");
        assert_eq!(pending.account(&edit, &visible), "~ch");
        assert_eq!(pending.changes(&visible)["a"], "~ch");
        let reverted = fragment("[ch]\nhost='new'\npassword='original'");
        assert!(pending.changes(&reverted).is_empty());
        let superseded = fragment("max_lag_bytes=42\n[ch]\nhost='new'\npassword='original'");
        assert_eq!(pending.changes(&superseded)["a"], "+max_lag_bytes");
        assert_eq!(pending.changes(&Table::new())["a"], "remove");

        let missing = fragment("");
        assert_eq!(edit.split(&missing, &visible), ("~ch".into(), "+ch".into()));
        let replaced = fragment("[ch]\nhost='new'");
        assert_eq!(
            edit.split(&missing, &replaced),
            ("~ch".into(), String::new())
        );
        let mut pending = Pending::new(missing);
        assert_eq!(pending.account(&edit, &visible), "~ch");
        assert_eq!(pending.changes(&visible)["a"], "+ch");
        assert!(pending.changes(&replaced).is_empty());
    }

    #[test]
    fn diff_never_copies_arbitrary_keys_or_values() {
        let body: Table = r#"
            CANARY_KEY = '{"secret":"CANARY_VALUE"}'
            [snowflake.auth]
            token_file = "/CANARY_PATH"
        "#
        .parse()
        .unwrap();
        assert_eq!(diff(&Table::new(), &body), "+other,+snowflake");
    }
}
