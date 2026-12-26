// A mesh set up as Oy sets its nodes up (`Store::open` there): redundancy 3 (two copies in two zones), the schemas of its
// `message` and `group_message` with their indexes, deletes collected for 10 s (from `COLLECTED_MOST` on at once), ids of
// 19 digits, rows of 1 to 4 KB, each put at the node that takes it and at the one its device fetches at.
use super::*;

pub(crate) const TABLES: [(&str, &str); 2] = [
    (
        "message",
        "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, envelope TEXT);
         CREATE INDEX IF NOT EXISTS message_idx1 ON message(device,id);
         CREATE INDEX IF NOT EXISTS message_idx2 ON message(received_at);",
    ),
    (
        "group_message",
        "CREATE TABLE IF NOT EXISTS group_message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, least INTEGER, body TEXT, part TEXT);
         CREATE INDEX IF NOT EXISTS group_message_idx1 ON group_message(device,id);
         CREATE INDEX IF NOT EXISTS group_message_idx2 ON group_message(received_at);
         CREATE INDEX IF NOT EXISTS group_message_idx3 ON group_message(body);",
    ),
];
/// `collect_deletes_s` where Oy's hub.toml has none.
pub(crate) const COLLECT: Duration = Duration::from_secs(10);
const NODES: [&str; 3] = ["fra-1", "ord", "nrt"];
/// Their zones: one each, as they stand, or two in one.
const ZONES: [[&str; 3]; 2] = [["eu", "us", "ap"], ["eu", "us", "eu"]];

pub(super) fn config() -> Config {
    let example = include_str!("../../murmur.example.toml");
    let (node, _) = example.split_once("[tables.account]").unwrap();
    let tables = "redundancy = 3\n[tables]\ndefault = \"synced\"\nmessage = { type = \"stray\" }\ngroup_message = { type = \"stray\" }";
    // Its voter seats would stand above the redundancy.
    let node: Vec<&str> = node.lines().filter(|l| !l.starts_with("voters")).collect();
    let mut cfg = Config::from_parts(tables, &node.join("\n")).unwrap();
    cfg.cluster.operator_keys = vec![crate::auth::testing::pin()];
    for (table, schema) in TABLES {
        cfg.stray_schema(table, schema).unwrap();
        cfg.collect_deletes(table, COLLECT).unwrap();
    }
    cfg.node.listen = crate::test_listen();
    assert_eq!(cfg.cluster.voters, 3);
    cfg
}

pub(super) async fn mesh(zones: [&str; 3]) -> (tempfile::TempDir, Vec<Node>) {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes: Vec<Node> = Vec::new();
    for (name, zone) in NODES.into_iter().zip(zones) {
        let mut cfg = config();
        cfg.node.id = name.into();
        cfg.node.zone = zone.into();
        cfg.node.data_dir = dir.path().join(name);
        // `MURM_OY_APPEND`: `message` in `append.db`, on every node (`on`) or on all but the first (`mixed`).
        let way = std::env::var("MURM_OY_APPEND").ok();
        if way.is_some_and(|way| way == "on" || (way == "mixed" && !nodes.is_empty())) {
            cfg.append_store("message", crate::AppendStore::On).unwrap();
        }
        let node = match nodes.first() {
            None => Node::found(cfg).await,
            Some(first) => Node::join(cfg.clone(), &authorize(&cfg, first)).await,
        };
        nodes.push(node.unwrap());
        reach(&nodes).await;
    }
    (dir, nodes)
}
async fn reach(nodes: &[Node]) {
    timeout(Duration::from_secs(60), async {
        while !nodes
            .iter()
            .all(|n| n.live_members().len() == nodes.len() && n.leader().is_some())
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("not all in reach");
}

/// Row `n` of its table (even: `message`), the same each time; put at `from`, its device fetches at `to`: one in
/// three at the same node, where a second one has to be found.
struct Yo {
    table: &'static str,
    id: String,
    from: usize,
    to: usize,
}
impl Yo {
    fn new(n: u64) -> Self {
        let from = (n / 2 % 3) as usize;
        Self {
            table: TABLES[(n % 2) as usize].0,
            id: (1_016_000_000_000_000_000 + n * 7_919).to_string(),
            from,
            to: (from + (n / 6 % 3) as usize) % 3,
        }
    }
    fn key(&self) -> String {
        format!("{}\0{}", self.table, self.id)
    }
    fn row(&self) -> Row {
        let n: usize = self.id[10..].parse().unwrap();
        let (from, to, long) = (NODES[self.from], NODES[self.to], 1024 + n % 3072);
        let head = format!(
            r#""from_node":"{from}","to_node":"{to}","device":"{:032x}","received_at":{n}"#,
            n % 40
        );
        // Base64, as the hub writes it: what stores it as bytes takes nothing else.
        let body = format!("{n:012}").repeat(long / 12);
        Row {
            id: self.id.clone(),
            value: match self.table {
                "message" => format!(r#"{{{head},"envelope":"{body}"}}"#),
                _ => format!(r#"{{{head},"least":1,"body":"{}","part":"{body}"}}"#, n / 8),
            },
            blob: None,
        }
    }
    fn value(&self) -> serde_json::Value {
        serde_json::from_str(&self.row().value).unwrap()
    }
    /// The nodes that keep it while all are in reach, as `put_stray` places it.
    fn homes(&self, by: &Node) -> Vec<u64> {
        let roster = by.0.links.store.roster();
        let addr = |at: usize| {
            let id = roster.binding_id(NODES[at]).unwrap();
            format!("{}\0\0{id}", self.table)
        };
        let mut row = self.row();
        row.id = self.key();
        by.ideal_holders(&Record {
            path: None,
            known_holders: None,
            digest: None,
            has_nodes: true,
            addr: addr(self.from),
            aliases: (self.to != self.from)
                .then(|| addr(self.to))
                .into_iter()
                .collect(),
            written: 0,
            row,
            deleted: None,
        })
    }
}

/// By table and id: every column of the rows.
type Rows = BTreeMap<&'static str, BTreeMap<String, serde_json::Value>>;
/// Each id once.
fn read(db: &Connection, sql: &str) -> rusqlite::Result<BTreeMap<String, serde_json::Value>> {
    use rusqlite::types::Value;
    let mut s = db.prepare(sql)?;
    let names: Vec<String> = s.column_names().map(String::from).collect();
    let (mut rows, mut all) = (s.query([])?, BTreeMap::new());
    while let Some(r) = rows.next()? {
        let mut row = serde_json::Map::new();
        for (i, name) in names.iter().enumerate() {
            let value = match r.get::<_, Value>(i)? {
                Value::Integer(n) => n.into(),
                Value::Text(text) => text.into(),
                other => format!("{other:?}").into(),
            };
            row.insert(name.clone(), value);
        }
        let id = row.remove("id").unwrap().as_str().unwrap().to_owned();
        let twice = all.insert(id.clone(), row.into());
        assert!(twice.is_none(), "{id} comes twice: {sql}");
    }
    Ok(all)
}
/// All a node shows the SQL of its application, of both files together. The envelope of a row of `append.db` comes from
/// the file and all else from the memory: one that is shown and does not lie there is an error here.
fn shown(n: &Node, what: &str) -> Rows {
    let (at, db) = (&n.0.peer.name, n.connection().unwrap());
    let of = |(table, _): (&'static str, &str)| {
        let sql = if n.0.query_readers.both(table) {
            format!("SELECT * FROM {table}")
        } else {
            format!(
                "SELECT m.* FROM stray.{table} m WHERE EXISTS(SELECT 1 FROM stray.records r WHERE r.id='{table}'||char(0)||m.id AND r.deleted IS NULL)"
            )
        };
        let rows = read(&db, &sql);
        let rows = rows.unwrap_or_else(|e| {
            panic!("{what}: {at}: a row of {table} is shown and cannot be read: {e}")
        });
        (table, rows)
    };
    TABLES.into_iter().map(of).collect()
}
/// The rows that live in the two files of a data dir, whatever a node has in its memory; and the ids that are in both.
fn lying(dir: &Path) -> (Rows, Vec<String>) {
    // This way round, as for an archive: a row goes from `append.db` to `stray.db` only.
    let append = Connection::open_in_memory().unwrap();
    append
        .execute_batch(
            "CREATE TABLE records(slot INTEGER PRIMARY KEY,id TEXT,addr TEXT,value TEXT,blob INTEGER,deleted INTEGER,written INTEGER,digest BLOB,has_nodes INTEGER);
             CREATE TABLE aliases(slot INTEGER,addr TEXT);",
        )
        .unwrap();
    append.execute_batch(TABLES[0].1).unwrap();
    let held = crate::AppendRows::read(dir).unwrap();
    held.into_copy(&append).unwrap();
    drop(held);
    let stray = Connection::open(dir.join("stray.db")).unwrap();
    stray.busy_timeout(Duration::from_secs(5)).unwrap();
    let of = |(table, _): (&'static str, &str)| {
        let sql = format!(
            "SELECT m.* FROM {table} m WHERE EXISTS(SELECT 1 FROM records r WHERE r.id='{table}'||char(0)||m.id AND r.deleted IS NULL)"
        );
        (table, read(&stray, &sql).unwrap())
    };
    let mut all: Rows = TABLES.into_iter().map(of).collect();
    let mut twice = Vec::new();
    for (id, row) in read(&append, "SELECT * FROM message").unwrap() {
        if all
            .get_mut("message")
            .unwrap()
            .insert(id.clone(), row)
            .is_some()
        {
            twice.push(id);
        }
    }
    (all, twice)
}

/// xorshift64, as the other series: the seed replays it.
struct Dice(u64);
impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// What has to be: the confirmed rows and the confirmed deletes. The outcome of the others is open.
#[derive(Default)]
struct Wanted {
    live: BTreeSet<u64>,
    gone: BTreeSet<u64>,
    next: u64,
}
impl Wanted {
    async fn put(&mut self, nodes: &[Node], count: usize) {
        let mut tasks = Vec::new();
        for _ in 0..count {
            self.next += 1;
            let n = self.next;
            let node = nodes[Yo::new(n).from].clone();
            tasks.push(tokio::spawn(async move {
                let yo = Yo::new(n);
                let at = [NODES[yo.from], NODES[yo.to]];
                (n, node.put_stray(yo.table, yo.row(), &at).await)
            }));
        }
        for task in tasks {
            if let (n, Ok(())) = task.await.unwrap() {
                self.live.insert(n);
            }
        }
    }
    /// Acknowledged through any node, many at a time, as Oy does it.
    async fn delete(&mut self, nodes: &[Node], dice: &mut Dice, count: usize) -> Vec<u64> {
        let skip = dice.below(self.live.len().saturating_sub(count).max(1));
        let some: Vec<u64> = self.live.iter().copied().skip(skip).take(count).collect();
        let mut done = Vec::new();
        for (t, (table, _)) in TABLES.iter().enumerate() {
            let of: Vec<u64> = some.iter().copied().filter(|n| n % 2 == t as u64).collect();
            let ids: Vec<String> = of.iter().map(|n| Yo::new(*n).id).collect();
            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
            let results = nodes[dice.below(3)]
                .delete_stray_many(table, &ids, &[])
                .await;
            for (n, result) in of.into_iter().zip(results) {
                self.live.remove(&n);
                if result.is_ok() {
                    self.gone.insert(n);
                    done.push(n);
                }
            }
        }
        done
    }
    /// The confirmed rows this node has to keep.
    fn at_home(&self, n: &Node) -> BTreeSet<u64> {
        let home = |yo: Yo| yo.homes(n).contains(&n.id());
        let live = self.live.iter().copied();
        live.filter(|n| home(Yo::new(*n))).collect()
    }
    /// Of the rows `of`, those a node had `before` are there `now`, unchanged. It lets go of none that belongs to it,
    /// so there is nothing to wait for.
    fn kept(&self, of: &BTreeSet<u64>, before: &Rows, now: &Rows, what: &str) {
        let same = |n: &&u64| {
            let yo = Yo::new(**n);
            let had = before[yo.table].get(&yo.id);
            had.is_none() || had == now[yo.table].get(&yo.id)
        };
        let lost: Vec<_> = of.intersection(&self.live).filter(|n| !same(n)).collect();
        assert!(lost.is_empty(), "{what}: lost or changed {lost:?}");
    }
    /// What is wrong with the rows themselves: each confirmed one has to be at every node it belongs to, with its
    /// contents, as SQL shows it, as the node reads it to hand it on, and as it lies in the two files; a deleted one at
    /// none. Copies may still be on their way, so the caller asks again; other contents, or a row that cannot be read,
    /// no time makes good.
    fn whole(&self, nodes: &[Node], what: &str) -> Vec<String> {
        let mut wrong = Vec::new();
        for node in nodes {
            let (at, home) = (&node.0.peer.name, self.at_home(node));
            let shown = shown(node, what);
            let (lies, twice) = lying(&node.0.cfg.node.data_dir);
            if !twice.is_empty() {
                wrong.push(format!("{at}: in both files {twice:?}"));
            }
            for (table, _) in TABLES {
                let (shown, lies) = (&shown[table], &lies[table]);
                let ids = shown.keys().chain(lies.keys()).collect::<BTreeSet<_>>();
                let mut odd = ids.into_iter().filter(|id| shown.get(*id) != lies.get(*id));
                if let Some(id) = odd.next() {
                    let more = odd.count();
                    wrong.push(format!(
                        "{at}: {table} {id} and {more} more are not shown as they lie in the files"
                    ));
                }
            }
            let target = node.0.target.lock().unwrap();
            let lookup = |yo: &Yo| {
                let found = target.lookup(&yo.key());
                let found = found.unwrap_or_else(|e| panic!("{what}: {at}: {}: {e}", yo.key()));
                found.filter(|r| r.deleted.is_none())
            };
            for n in &self.live {
                let yo = Yo::new(*n);
                let row = shown[yo.table].get(&yo.id);
                let handed = lookup(&yo).map(|r| serde_json::from_str(&r.row.value).unwrap());
                if home.contains(n) && (row.is_none() || handed.is_none()) {
                    let (row, handed) = (row.is_some(), handed.is_some());
                    wrong.push(format!(
                        "{at}: {n} belongs here: shown {row}, to hand on {handed}"
                    ));
                }
                let value = yo.value();
                let same = row.is_none_or(|row| *row == value)
                    && handed.is_none_or(|row: serde_json::Value| row == value);
                assert!(same, "{what}: {at}: {n} has other contents");
            }
            for n in &self.gone {
                let yo = Yo::new(*n);
                let there = [&shown, &lies].map(|rows| rows[yo.table].contains_key(&yo.id));
                if there != [false; 2] || lookup(&yo).is_some() {
                    wrong.push(format!("{at}: {n} is deleted and there"));
                }
            }
        }
        wrong.truncate(8);
        wrong
    }
    /// Until every confirmed row is at two nodes, whole, and nothing of a deleted one anywhere but its tombstones; no row
    /// without its record, no record without its row, and nothing left to spread. Then the rows themselves (`whole`).
    async fn holds(&self, nodes: &[Node], what: &str) {
        let end = Instant::now() + Duration::from_secs(40);
        loop {
            let mut wrong = Vec::new();
            let mut copies = BTreeMap::<String, usize>::new();
            for n in nodes {
                let at = &n.0.peer.name;
                let db = n.connection().unwrap();
                for (table, _) in TABLES {
                    let ids = |sql: String| -> Vec<String> {
                        let mut s = db.prepare(&sql).unwrap();
                        let ids = s.query_map([], |r| r.get(0)).unwrap();
                        ids.map(|id| id.unwrap()).collect()
                    };
                    let live = format!(
                        "SELECT 1 FROM stray.records r WHERE r.id='{table}'||char(0)||m.id AND r.deleted IS NULL"
                    );
                    let both = n.0.query_readers.both(table);
                    let mut there = ids(if both {
                        format!("SELECT id FROM {table}")
                    } else {
                        format!("SELECT m.id FROM stray.{table} m WHERE EXISTS({live})")
                    });
                    let rows = there.len();
                    there.sort();
                    there.dedup();
                    assert_eq!(there.len(), rows, "{what}: {at}: a row twice in {table}");
                    for id in there {
                        *copies.entry(id).or_default() += 1;
                    }
                    let half = ids(format!(
                        "SELECT r.id FROM stray.records r WHERE r.deleted IS NULL AND r.id>='{table}'||char(0) AND r.id<'{table}'||char(1)
                         AND NOT EXISTS(SELECT 1 FROM stray.{table} m WHERE r.id='{table}'||char(0)||m.id)"
                    ));
                    if !half.is_empty() {
                        wrong.push(format!("{at}: {} records without their row", half.len()));
                    }
                    let lying = ids(format!(
                        "SELECT m.id FROM stray.{table} m WHERE NOT EXISTS({live})"
                    ));
                    if !lying.is_empty() {
                        wrong.push(format!("{at}: {} rows that are none any more", lying.len()));
                    }
                }
                let spread = n.0.target.lock().unwrap().spread_len().unwrap();
                if spread != 0 {
                    wrong.push(format!("{at}: {spread} to spread"));
                }
            }
            let few = self
                .live
                .iter()
                .filter(|n| copies.get(&Yo::new(**n).id).is_none_or(|c| *c < 2));
            let few: Vec<_> = few.collect();
            let back = self
                .gone
                .iter()
                .filter(|n| copies.contains_key(&Yo::new(**n).id));
            let back: Vec<_> = back.collect();
            if wrong.is_empty() && few.is_empty() && back.is_empty() {
                wrong = self.whole(nodes, what);
                if wrong.is_empty() {
                    break;
                }
            }
            assert!(
                Instant::now() < end,
                "{what}: {wrong:?}; at fewer than two nodes {few:?}; deleted and there {back:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
        // As every node tells it: the same rows, none of a deleted one.
        for n in nodes {
            for (t, (table, _)) in TABLES.iter().enumerate() {
                // Not complete while a node just back is not known live to this one.
                let page = loop {
                    let page = n.query_stray(table, "", &[], "id", 100_000, &[]).await;
                    match page.unwrap() {
                        page if page.complete => break page,
                        _ => assert!(Instant::now() < end, "{what}: {} asks not all", n.id()),
                    }
                    sleep(Duration::from_millis(100)).await;
                };
                let found: BTreeMap<_, _> =
                    page.rows.into_iter().map(|r| (r.id, r.value)).collect();
                for n in self.live.iter().filter(|n| **n % 2 == t as u64) {
                    let row = Yo::new(*n).row();
                    let same = found.get(&row.id).map(|v| {
                        serde_json::from_str::<serde_json::Value>(v).unwrap()
                            == serde_json::from_str::<serde_json::Value>(&row.value).unwrap()
                    });
                    assert_eq!(same, Some(true), "{what}: {}", row.id);
                }
                let back = |n: &&u64| found.contains_key(&Yo::new(**n).id);
                assert_eq!(self.gone.iter().find(back), None, "{what}");
            }
        }
    }
}

/// The network between a node and the others, both ways.
fn apart(node: &Node, others: &[Node], on: bool) {
    let rate = if on { 1000 } else { 0 };
    for other in others {
        cut(node, other, rate);
        cut(other, node, rate);
    }
}

/// Late copies: of rows just deleted, one node that is none of their holders has a copy and the delete, and gives the
/// tombstone away. Cut off then, it gets the live copy once more, and keeps it over the time when what was deleted before
/// leaves its table, and over a start, until a holder tells it of the delete.
/// The same with some confirmed rows nobody deleted (`wanted`): it gives their copies away and gets them once more. So of
/// each id the file has the row that went and the one that came, and what cleans up after the first has to leave the
/// second.
async fn come_late(nodes: &mut [Node], at: usize, of: &[u64], wanted: &Wanted) {
    let has = |n: &Node, key: &str| n.0.target.lock().unwrap().lookup(key).unwrap().is_some();
    let others = nodes.iter().enumerate().filter(|(i, _)| *i != at);
    let others: Vec<Node> = others.map(|(_, n)| n.clone()).collect();
    let mut tombs = Vec::new();
    for n in of {
        let (yo, key) = (Yo::new(*n), Yo::new(*n).key());
        let holder = &nodes[yo.from];
        let of = key.clone();
        let tomb = holder.with_target(move |t| t.lookup(&of)).await;
        let held = nodes[at].with_target(move |t| t.lookup(&key)).await;
        if held.unwrap().is_some() {
            continue; // a holder itself
        }
        tombs.extend(
            tomb.unwrap()
                .filter(|t| t.deleted.is_some())
                .map(|t| (yo, t)),
        );
    }
    let (mut records, mut keys, mut both) = (Vec::new(), Vec::new(), Vec::new());
    let mut rows: Vec<Yo> = Vec::new();
    let last = tombs.last().map(|(_, tomb)| tomb.clone());
    for (yo, tomb) in tombs {
        let mut live = tomb.clone();
        (live.deleted, live.row.value) = (None, yo.row().value);
        keys.push(yo.key());
        rows.push(yo);
        records.push(live.clone());
        for record in [live, tomb] {
            let columns = nodes[at].decode_columns(&record);
            both.push(Write {
                columns,
                record,
                parity: true,
                dependencies: None,
                reply: tokio::sync::oneshot::channel().0,
            });
        }
    }
    // The first ones: long at their holders.
    let home = wanted.at_home(&nodes[at]);
    let mut again = BTreeSet::new();
    for t in 0..TABLES.len() as u64 {
        let of = wanted.live.difference(&home).copied();
        let of = of.filter(|n| n % 2 == t && !has(&nodes[at], &Yo::new(*n).key()));
        let some: Vec<u64> = of.take(8).collect();
        assert!(!some.is_empty(), "each row belongs to {}", NODES[at]);
        again.extend(some);
    }
    for n in &again {
        let (yo, key) = (Yo::new(*n), Yo::new(*n).key());
        let record = nodes[yo.from].with_target(move |t| t.lookup(&key)).await;
        let record = record.unwrap().expect("not at the node that took it");
        assert_eq!(record.deleted, None);
        keys.push(yo.key());
        records.push(record.clone());
        both.push(Write {
            columns: nodes[at].decode_columns(&record),
            record,
            parity: true,
            dependencies: None,
            reply: tokio::sync::oneshot::channel().0,
        });
    }
    // While one reads who began before, `append.db` cleans up after none of them: not before all are there again.
    let reader = nodes[at].0.query_readers.both("message").then(|| {
        let db = nodes[at].connection().unwrap();
        db.execute_batch("SELECT append_hold()").unwrap();
        db
    });
    // At once: between the two it would give the copy away.
    let written = nodes[at].with_target(move |t| {
        t.write_batch(both);
        Ok(())
    });
    written.await.unwrap();
    // A write of its own wakes what gives copies away.
    let last = last.expect("none of the deleted rows is held elsewhere alone");
    nodes[at].first_copy(last).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while keys.iter().any(|key| has(&nodes[at], key)) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its tombstones are not given away");
    apart(&nodes[at], &others, true);
    for record in records {
        nodes[at].first_copy(record).await.unwrap();
    }
    if let Some(db) = reader {
        db.execute_batch("SELECT append_let_go()").unwrap();
    }
    sleep(COLLECT + Duration::from_secs(1)).await;
    let unsettled = |n: &Node| {
        let target = n.0.target.lock().unwrap();
        target.append_store().is_some_and(|s| s.unsettled())
    };
    timeout(Duration::from_secs(20), async {
        while unsettled(&nodes[at]) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("append.db does not clean up");
    // Cut off, it can give none away: it has them all, but for one it was told is deleted.
    let what = format!("{}, cut off", NODES[at]);
    let before = shown(&nodes[at], &what);
    rows.retain(|yo| {
        let found = nodes[at].0.target.lock().unwrap().lookup(&yo.key());
        let found = found.unwrap_or_else(|e| panic!("{what}: {}: {e}", yo.id));
        !found.is_some_and(|r| r.deleted.is_some())
    });
    rows.extend(again.iter().map(|n| Yo::new(*n)));
    let there = |now: &Rows, what: &str| {
        for yo in &rows {
            let same = now[yo.table].get(&yo.id) == Some(&yo.value());
            assert!(same, "{what}: {} {} came again: lost", yo.table, yo.id);
        }
    };
    there(&before, &what);
    // Started again, it reads what it still has to give away from its tables.
    let mut cfg = nodes[at].0.cfg.clone();
    cfg.node.listen = nodes[at].0.peer.addr;
    nodes[at].stop().await.unwrap();
    let (lies, twice) = lying(&cfg.node.data_dir);
    assert!(twice.is_empty(), "{what}: in both files {twice:?}");
    there(&lies, "in the files of the one cut off");
    wanted.kept(&home, &before, &lies, "in the files of the one cut off");
    apart(&nodes[at], &others, false);
    nodes[at] = Node::start(cfg).await.unwrap();
    reach(nodes).await;
}

// `MURM_OY_SEED` and `MURM_OY_COUNT`: to replay a series, or for others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mesh_set_up_as_oy_keeps_what_is_there_and_nothing_deleted() {
    let first: u64 = std::env::var("MURM_OY_SEED").map_or(1, |v| v.parse().unwrap());
    let count: u64 = std::env::var("MURM_OY_COUNT").map_or(1, |v| v.parse().unwrap());
    for seed in first..first + count {
        eprintln!("as-oy seed {seed}");
        let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let zones = ZONES[(seed % 2) as usize];
        let (_dir, mut nodes) = mesh(zones).await;
        let mut wanted = Wanted::default();
        wanted.put(&nodes, 420).await;
        wanted.holds(&nodes, "written").await;
        // More at once than are collected at most.
        wanted.delete(&nodes, &mut dice, 270).await;
        // One that need not hold every row: not the only one of its zone beside a zone of two.
        let at = match zones[0] == zones[2] {
            true => 2 * dice.below(2),
            false => dice.below(3),
        };
        // Four in a row go at once, without being collected.
        for _ in 0..5 {
            wanted.put(&nodes, 1 + dice.below(12)).await;
            wanted.delete(&nodes, &mut dice, 2).await;
        }
        let late = wanted.delete(&nodes, &mut dice, 40).await;
        come_late(&mut nodes, at, &late, &wanted).await;
        wanted
            .holds(&nodes, &format!("seed {seed}: rows came late"))
            .await;
        // Each once away, stopped or as if killed (nothing collected goes with it), while the others go on.
        for away in 0..3 {
            wanted.put(&nodes, 1 + dice.below(24)).await;
            let some = 1 + dice.below(12);
            wanted.delete(&nodes, &mut dice, some).await;
            let killed = dice.below(2) == 0;
            if killed {
                nodes[away]
                    .with_target(|t| {
                        t.forget_collected();
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            let mut cfg = nodes[away].0.cfg.clone();
            cfg.node.listen = nodes[away].0.peer.addr;
            let what = format!("seed {seed}: {} (killed: {killed})", NODES[away]);
            let home = wanted.at_home(&nodes[away]);
            let before = shown(&nodes[away], &what);
            nodes[away].stop().await.unwrap();
            let (lies, twice) = lying(&cfg.node.data_dir);
            assert!(twice.is_empty(), "{what}: in both files {twice:?}");
            wanted.kept(&home, &before, &lies, &format!("{what}, its files"));
            for _ in 0..3 {
                let some = 1 + dice.below(12);
                let n = Yo::new(wanted.next + 1).from;
                if n != away {
                    wanted.put(&nodes, 1).await;
                } else {
                    wanted.next += 1;
                }
                let skip = dice.below(wanted.live.len().saturating_sub(some).max(1));
                let rows: Vec<u64> = wanted.live.iter().copied().skip(skip).take(some).collect();
                let by = &nodes[(away + 1 + dice.below(2)) % 3];
                for n in rows {
                    let yo = Yo::new(n);
                    let done = by.delete_stray(yo.table, &yo.id).await;
                    wanted.live.remove(&n);
                    if done.is_ok() {
                        wanted.gone.insert(n);
                    }
                }
            }
            nodes[away] = Node::start(cfg).await.unwrap();
            // Before the others bring it what it lacks.
            let now = shown(&nodes[away], &what);
            wanted.kept(&home, &before, &now, &format!("{what}, started again"));
            reach(&nodes).await;
        }
        wanted
            .holds(&nodes, &format!("seed {seed}: each was away once"))
            .await;
        for n in &nodes {
            n.stop().await.unwrap();
        }
    }
}
