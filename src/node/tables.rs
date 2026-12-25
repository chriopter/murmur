//! What each table is on this node: as the config declares it (or its `[tables] default`), and where it lives.
//! Synced, stray and local are where the application writes a table (`app.db` through synced transactions, the stray
//! calls, `local.db`); the config names the stray tables and their parity. The report compares both, so that a table
//! the application keeps elsewhere than the config says is seen (in the log at start and in `murmur status`).
use super::*;
use crate::config::{SchemaSource, Table, TableDefault};

/// One table: what it is, why, where it lives, and what does not fit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableReport {
    pub name: String,
    /// "synced", "stray" or "local".
    pub kind: &'static str,
    /// Why it is that: "listed" (in the config), "default" (`[tables] default`) or "found" (not declared; what its
    /// database makes it).
    pub by: &'static str,
    /// Its database on this node, None while it does not exist yet.
    pub place: Option<&'static str>,
    /// A stray table's parity as this node keeps it: (nodes, zones), None for every node.
    pub parity: Option<(Option<usize>, Option<usize>)>,
    /// A stray table's schema: "application", "config (deprecated)" or "none (id, value)".
    pub schema: Option<&'static str>,
    /// What does not fit, with what to do.
    pub problem: Option<String>,
}
impl TableReport {
    /// One line: `message: stray (listed, stray.db), parity 2 nodes in 2 zones, schema application`.
    pub fn line(&self) -> String {
        let mut s = format!(
            "{}: {} ({}, {})",
            self.name,
            self.kind,
            self.by,
            self.place.unwrap_or("not created yet")
        );
        if self.kind == "stray" {
            match self.parity {
                None => s.push_str(", on every node"),
                Some((n, z)) => s.push_str(&format!(
                    ", parity {} nodes in {} zones",
                    n.map_or("-".into(), |n| n.to_string()),
                    z.map_or("-".into(), |z| z.to_string())
                )),
            }
        }
        if let Some(schema) = self.schema {
            s.push_str(&format!(", schema {schema}"));
        }
        if let Some(p) = &self.problem {
            s.push_str(&format!(" -- {p}"));
        }
        s
    }
}

fn kind_of(place: &str) -> &'static str {
    match place {
        "app.db" => "synced",
        "stray.db" => "stray",
        _ => "local",
    }
}

/// The report from the config and the tables found: (name, database), Murmur's own left out already. A stray
/// database holds more than its declared tables (what their schemas create beside them): only declared ones count.
pub(crate) fn report(cfg: &Config, found: &[(String, &'static str)]) -> Vec<TableReport> {
    let mut names: BTreeMap<&str, Vec<&'static str>> = BTreeMap::new();
    for name in cfg.tables.keys() {
        names.entry(name).or_default();
    }
    for (name, place) in found {
        let declared_stray = matches!(cfg.tables.get(name), Some(Table::Stray { .. }));
        if *place == "stray.db" && !declared_stray {
            continue;
        }
        names.entry(name).or_default().push(place);
    }
    let mut out: Vec<TableReport> = names
        .into_iter()
        .map(|(name, places)| {
            let declared = cfg.tables.get(name).map(|t| match t {
                Table::Synced {} => "synced",
                Table::Stray { .. } => "stray",
                Table::Local {} => "local",
            });
            let default = cfg.table_default.map(|d| match d {
                TableDefault::Synced => "synced",
                TableDefault::Local => "local",
            });
            let place = places.first().copied();
            let (kind, by) = match (declared, default, place) {
                (Some(k), ..) => (k, "listed"),
                (None, Some(k), _) => (k, "default"),
                (None, None, Some(p)) => (kind_of(p), "found"),
                (None, None, None) => unreachable!("every name is declared or found"),
            };
            let problem = if places.len() > 1 {
                Some(format!(
                    "in {} at once: keep it in one",
                    places.join(" and ")
                ))
            } else if let Some(p) = place
                && kind_of(p) != kind
            {
                Some(match (by, kind_of(p)) {
                    ("default", found) => format!(
                        "lives in {p} ({found}), not listed: list it in the config's [tables] as {found}"
                    ),
                    (_, found) => format!(
                        "listed as {kind}, lives in {p} ({found}): list it as {found}, or move it"
                    ),
                })
            } else {
                None
            };
            let (parity, schema) = match cfg.tables.get(name) {
                Some(Table::Stray { parity, .. }) => (
                    Some(parity.as_ref().map(|p| {
                        (p.nodes.map(|n| n.get()), p.zones.map(|z| z.get()))
                    })),
                    cfg.schema_source(name).map(|s| match s {
                        SchemaSource::Application => "application",
                        SchemaSource::Config => "config (deprecated)",
                        SchemaSource::None => "none (id, value)",
                    }),
                ),
                _ => (None, None),
            };
            TableReport {
                name: name.to_owned(),
                kind,
                by,
                place,
                parity: parity.flatten(),
                schema,
                problem,
            }
        })
        .collect();
    let rank = |k: &str| ["stray", "local", "synced"].iter().position(|x| *x == k);
    out.sort_by(|a, b| (rank(a.kind), &a.name).cmp(&(rank(b.kind), &b.name)));
    out
}

/// The tables in this node's databases, Murmur's own left out.
pub(crate) fn found(db: &Connection) -> Result<Vec<(String, &'static str)>> {
    let mut out = Vec::new();
    for (schema, place) in [
        ("synchronized", "app.db"),
        ("stray", "stray.db"),
        ("local", "local.db"),
    ] {
        let sql = format!(
            "SELECT name FROM {schema}.sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
             AND name NOT LIKE '\\_\\_murm\\_%' ESCAPE '\\' AND name NOT IN ('records','aliases','spread') ORDER BY name"
        );
        let mut stmt = db.prepare(&sql).map_err(err)?;
        let names = stmt.query_map([], |r| r.get::<_, String>(0)).map_err(err)?;
        for name in names {
            out.push((name.map_err(err)?, place));
        }
    }
    Ok(out)
}

impl Node {
    /// Every table on this node: what it is (as listed, by `[tables] default`, or as found), where it lives, a
    /// stray table's parity and schema, and what does not fit (a table kept elsewhere than the config says, or in
    /// two databases). Logged at start; `murmur status` prints it.
    pub fn tables(&self) -> Result<Vec<TableReport>> {
        let db = self.connection()?;
        Ok(report(&self.0.cfg, &found(&db)?))
    }
    pub(super) fn log_tables(&self) {
        match self.tables() {
            Ok(tables) => {
                for t in tables {
                    match &t.problem {
                        None => tracing::info!(table = %t.name, "{}", t.line()),
                        Some(_) => tracing::warn!(table = %t.name, "{}", t.line()),
                    }
                }
            }
            Err(e) => tracing::warn!(%e, "tables not listed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(tables: &str) -> Config {
        let example = include_str!("../../murmur.example.toml");
        Config::from_toml(&format!(
            "{}\n{tables}",
            &example[..example.find("[tables.").unwrap()]
        ))
        .unwrap()
    }
    fn found(list: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
        list.iter().map(|(n, p)| (n.to_string(), *p)).collect()
    }
    fn line(r: &[TableReport], name: &str) -> String {
        r.iter()
            .find(|t| t.name == name)
            .map(TableReport::line)
            .unwrap_or_default()
    }

    #[test]
    fn every_table_is_reported_with_what_it_is_and_what_does_not_fit() {
        let lean = cfg(
            "[tables]\ndefault = \"synced\"\nmail = { type = \"stray\", parity = { nodes = 2, zones = 2 } }\nclock = { type = \"local\" }\nold = { type = \"local\" }",
        );
        let r = report(
            &lean,
            &found(&[
                ("account", "app.db"),
                ("mail", "stray.db"),
                // Made by mail's schema beside it: not a table of its own.
                ("mail_quota", "stray.db"),
                ("clock", "local.db"),
                ("cache", "local.db"),
                ("old", "app.db"),
                ("twice", "app.db"),
                ("twice", "local.db"),
            ]),
        );
        assert_eq!(line(&r, "account"), "account: synced (default, app.db)");
        assert_eq!(
            line(&r, "mail"),
            "mail: stray (listed, stray.db), parity 2 nodes in 2 zones, schema none (id, value)"
        );
        assert_eq!(line(&r, "clock"), "clock: local (listed, local.db)");
        assert!(r.iter().all(|t| t.name != "mail_quota"));
        // A local table the config does not list, under default = synced: said, with what to do.
        assert_eq!(
            r.iter()
                .find(|t| t.name == "cache")
                .unwrap()
                .problem
                .as_deref(),
            Some(
                "lives in local.db (local), not listed: list it in the config's [tables] as local"
            )
        );
        assert!(line(&r, "old").contains("listed as local, lives in app.db (synced)"));
        assert!(line(&r, "twice").contains("in app.db and local.db at once"));
        let problems: Vec<_> = r
            .iter()
            .filter(|t| t.problem.is_some())
            .map(|t| t.name.as_str())
            .collect();
        assert_eq!(problems, ["old", "cache", "twice"]);
        // Stray first, then local, then synced.
        assert_eq!(r[0].name, "mail");
        // Without a default, tables not listed are what their database makes them, as before: nothing to say.
        let before = cfg("[tables.mail]\ntype = \"stray\"");
        let r = report(
            &before,
            &found(&[("account", "app.db"), ("cache", "local.db")]),
        );
        assert_eq!(line(&r, "account"), "account: synced (found, app.db)");
        assert_eq!(line(&r, "cache"), "cache: local (found, local.db)");
        assert_eq!(
            line(&r, "mail"),
            "mail: stray (listed, not created yet), on every node, schema none (id, value)"
        );
        assert!(r.iter().all(|t| t.problem.is_none()));
    }

    // Deletes collected on two of three nodes, each a node's own choice: gone for every read of every node at once,
    // out of the table after the wait, and after a stop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn collected_deletes_are_deletes_for_everyone_at_once() {
        let mut c = test_config(
            "[tables]\ndefault = \"synced\"\nmail = { type = \"stray\", parity = { nodes = 3 } }",
        );
        assert!(
            c.collect_deletes("nothing", Duration::from_secs(3))
                .is_err()
        );
        assert!(
            c.collect_deletes("mail", Duration::from_secs(61)).is_err(),
            "a matter of seconds"
        );
        c.collect_deletes("mail", Duration::from_secs(6)).unwrap();
        let (_dir, leader, followers) = wan_cluster_of(&["b", "c"], c).await;
        let nodes: Vec<&Node> = followers.iter().chain([&leader]).collect();
        let lying = |node: &Node| -> i64 {
            node.connection()
                .unwrap()
                .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
                .unwrap()
        };
        let until = async |what: &str, ok: &dyn Fn() -> bool| {
            timeout(Duration::from_secs(20), async {
                while !ok() {
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("never: {what}"));
        };
        // The first few go at once: after them the rest is collected.
        for id in ["w1", "w2", "w3", "w4"] {
            leader.put_stray("mail", test_row(id), &[]).await.unwrap();
        }
        until("every node holds them", &|| {
            nodes.iter().all(|n| lying(n) == 4)
        })
        .await;
        for id in ["w1", "w2", "w3", "w4"] {
            leader.delete_stray("mail", id).await.unwrap();
        }
        until("they are gone everywhere", &|| {
            nodes.iter().all(|n| lying(n) == 0)
        })
        .await;
        for id in ["m1", "m2"] {
            leader.put_stray("mail", test_row(id), &[]).await.unwrap();
        }
        until("every node holds both", &|| {
            nodes.iter().all(|n| lying(n) == 2)
        })
        .await;
        leader.delete_stray("mail", "m1").await.unwrap();
        // Confirmed by its first holder; the others have it a moment later.
        until("every node knows of the delete", &|| {
            nodes.iter().all(|n| {
                n.connection()
                    .unwrap()
                    .query_row(
                        "SELECT count(*)=5 FROM stray.records WHERE deleted IS NOT NULL",
                        [],
                        |r| r.get::<_, bool>(0),
                    )
                    .unwrap()
            })
        })
        .await;
        for node in &nodes {
            assert!(
                node.get_stray_from("mail", "m1", &[])
                    .await
                    .unwrap()
                    .is_none()
            );
            let all = node
                .query_stray("mail", "", &[], "", 10, &[])
                .await
                .unwrap();
            assert_eq!(all.rows.len(), 1);
            assert_eq!(all.rows[0].id, "m2");
            // A second look at the table inside the predicate says it itself, here and at another member.
            let oldest = "id=(SELECT min(m.id) FROM mail m WHERE NOT EXISTS(SELECT 1 FROM records r
                WHERE r.id='mail'||char(0)||m.id AND r.deleted IS NOT NULL))";
            for at in ["fra-1", "b", "c"] {
                // A member just started may not be reached yet: the page says so.
                let found = timeout(Duration::from_secs(5), async {
                    loop {
                        let found = node
                            .query_stray("mail", oldest, &[], "", 10, &[at])
                            .await
                            .unwrap();
                        if found.complete {
                            break found;
                        }
                        sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .unwrap();
                let ids: Vec<&str> = found.rows.iter().map(|r| r.id.as_str()).collect();
                assert_eq!(ids, ["m2"], "at {at}");
            }
            assert_eq!(lying(node), 2, "it still lies there");
        }
        until("the row is out everywhere", &|| {
            nodes.iter().all(|n| lying(n) == 1)
        })
        .await;
        leader.delete_stray("mail", "m2").await.unwrap();
        let gone = |node: &Node| node.connection().unwrap();
        let db = gone(&followers[0]);
        followers[0].stop().await.unwrap();
        let left: i64 = db
            .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0, "a stop takes out what it still has");
    }

    // A node that holds none of its own gives a tombstone away and gets a late copy of the row before it collected: the
    // holders know of the delete, so the copy leaves that node too, as it does where nothing is collected, and no read
    // of any node finds it any more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_late_copy_of_a_deleted_row_comes_back_for_nobody() {
        for wait in [0, 6] {
            let mut c = test_config(
                "[tables]\ndefault = \"synced\"\nmail = { type = \"stray\", parity = { nodes = 2 } }",
            );
            c.collect_deletes("mail", Duration::from_secs(wait))
                .unwrap();
            let (_dir, leader, followers) = wan_cluster_of(&["b", "c"], c).await;
            let nodes: Vec<&Node> = followers.iter().chain([&leader]).collect();
            let count = |node: &Node, sql: &str| -> i64 {
                node.connection()
                    .unwrap()
                    .query_row(sql, [], |r| r.get(0))
                    .unwrap()
            };
            const RECORDS: &str = "SELECT count(*) FROM stray.records";
            const ALL: &str =
                "SELECT (SELECT count(*) FROM stray.records) + (SELECT count(*) FROM stray.mail)
                + (SELECT count(*) FROM stray.spread)";
            let until = async |what: &str, ok: &dyn Fn() -> bool| {
                timeout(Duration::from_secs(20), async {
                    while !ok() {
                        sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("never: {what} ({wait} s)"));
            };
            let ids: Vec<String> = (0..24).map(|i| format!("m{i}")).collect();
            for id in &ids {
                leader
                    .put_stray("mail", test_row(id), &["b"])
                    .await
                    .unwrap();
            }
            until("two copies of each", &|| {
                nodes.iter().map(|n| count(n, RECORDS)).sum::<i64>() == 48
            })
            .await;
            for id in &ids {
                leader.delete_stray("mail", id).await.unwrap();
            }
            until("every holder knows", &|| {
                nodes
                    .iter()
                    .map(|n| {
                        count(
                            n,
                            "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
                        )
                    })
                    .sum::<i64>()
                    == 48
            })
            .await;
            let mut late = 0;
            for node in &nodes {
                for id in &ids {
                    let sql = format!(
                        "SELECT count(*) FROM stray.records WHERE id='mail'||char(0)||'{id}'"
                    );
                    if count(node, &sql) != 0 {
                        continue;
                    }
                    late += 1;
                    let key = format!("mail\0{id}");
                    // As a holder has it, its address too.
                    let held = nodes.iter().find(|n| count(n, &sql) != 0).unwrap();
                    let of = key.clone();
                    let tomb = held
                        .with_target(move |t| t.lookup(&of))
                        .await
                        .unwrap()
                        .unwrap();
                    let live = |deleted| {
                        let mut record = tomb.clone();
                        record.deleted = deleted;
                        if deleted.is_none() {
                            record.row.value = test_row(id).value;
                        }
                        record
                    };
                    // Its live copy, its delete, given away, and the live copy once more.
                    node.first_copy(live(None)).await.unwrap();
                    node.first_copy(live(Some(crate::stray::now())))
                        .await
                        .unwrap();
                    until("given away", &|| count(node, &sql) == 0).await;
                    node.first_copy(live(None)).await.unwrap();
                }
            }
            assert_eq!(late, 24, "each has one node without a copy");
            until("nothing of them but the holders' tombstones", &|| {
                nodes.iter().map(|n| count(n, ALL)).sum::<i64>() == 48
            })
            .await;
            for at in &nodes {
                let page = at.query_stray("mail", "", &[], "", 100, &[]).await.unwrap();
                assert!(page.rows.is_empty() && page.complete, "{wait} s");
                for id in &ids {
                    let found = at.get_stray_from("mail", id, &[]).await.unwrap();
                    assert!(found.is_none(), "{id} is back ({wait} s)");
                }
            }
            for n in followers {
                n.stop().await.unwrap();
            }
            leader.stop().await.unwrap();
        }
    }

    // A config that lists only the stray table, its schema registered by the application on every node: rows are
    // written and copied with their columns, the schema's index and trigger exist on the copy holder, and the
    // tables are reported as such.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_registered_schema_reaches_every_holder_of_a_lean_config() {
        let mut c = test_config(
            "[tables]\ndefault = \"synced\"\nmail = { type = \"stray\", parity = { nodes = 3 } }",
        );
        c.stray_schema(
            "mail",
            "CREATE TABLE IF NOT EXISTS mail(id TEXT PRIMARY KEY, sender TEXT, size INTEGER);
             CREATE INDEX IF NOT EXISTS mail_by_sender ON mail(sender);
             CREATE TABLE IF NOT EXISTS mail_bytes(id INTEGER PRIMARY KEY, bytes INTEGER NOT NULL);
             INSERT OR IGNORE INTO mail_bytes VALUES(1,0);
             CREATE TRIGGER IF NOT EXISTS mail_count AFTER INSERT ON mail BEGIN
              UPDATE mail_bytes SET bytes=bytes+NEW.size WHERE id=1;
             END;",
        )
        .unwrap();
        let (_dir, leader, followers) = wan_cluster_of(&["b", "c"], c).await;
        leader
            .put_stray(
                "mail",
                crate::Row {
                    id: "m1".into(),
                    value: "{\"sender\":\"ann\",\"size\":7}".into(),
                    blob: None,
                },
                &[],
            )
            .await
            .unwrap();
        for node in followers.iter().chain([&leader]) {
            let db = node.connection().unwrap();
            let held = timeout(Duration::from_secs(20), async {
                loop {
                    let row = db
                        .query_row(
                            "SELECT sender, size FROM stray.mail WHERE id='m1'",
                            [],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                        )
                        .ok();
                    if let Some(row) = row {
                        return row;
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("every node holds the row");
            assert_eq!(held, ("ann".to_string(), 7));
            let (index, bytes): (bool, i64) = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM stray.sqlite_schema WHERE name='mail_by_sender'),
                            (SELECT bytes FROM stray.mail_bytes WHERE id=1)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!((index, bytes), (true, 7), "{}", node.id());
            let tables = node.tables().unwrap();
            let mail = tables.iter().find(|t| t.name == "mail").unwrap();
            assert_eq!(
                mail.line(),
                "mail: stray (listed, stray.db), parity 3 nodes in - zones, schema application"
            );
            assert!(tables.iter().all(|t| t.name != "mail_bytes"));
        }
        for n in followers.iter().chain([&leader]) {
            n.stop().await.unwrap();
        }
    }
}
