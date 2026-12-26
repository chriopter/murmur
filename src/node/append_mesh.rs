// The table `message` in `append.db` (`Config::append_store`) on some nodes of a mesh and in `stray.db` on others.
use super::*;
use crate::stray::testing::as_oy;
use crate::stray::testing::{TRACES, trace};
use crate::{AppendStore, append};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, envelope TEXT)";

pub(super) fn message(id: &str) -> Row {
    let n = id
        .bytes()
        .fold(7u64, |n, b| n * 31 % 1_000_003 + u64::from(b));
    // 1 to 4 KB with Oy.
    let long = if as_oy() {
        128 + n as usize % 384
    } else {
        1 + n as usize % 40
    };
    let envelope = append::b64(&n.to_le_bytes().repeat(long));
    Row {
        id: id.into(),
        value: format!(
            r#"{{"from_node":"fra","to_node":"nrt","device":"{:032x}","received_at":{n},"envelope":"{envelope}"}}"#,
            n % 9
        ),
        blob: None,
    }
}
// `MURM_TEST_APPEND_OFF`: all in `stray.db`, to see what is so without `append.db` too.
fn config(from: &Config, name: &str, dir: &std::path::Path, state: AppendStore) -> Config {
    let mut cfg = from.clone();
    cfg.node.id = name.into();
    cfg.node.data_dir = dir.join(name);
    if as_oy() {
        cfg.node.zone = match name {
            "l" | "c" => "eu",
            "b" => "ap",
            _ => "us",
        }
        .into();
    }
    let state = if std::env::var("MURM_TEST_APPEND_OFF").is_ok() {
        AppendStore::Off
    } else {
        state
    };
    cfg.append_store("message", state).unwrap();
    cfg
}
fn again(n: &Node, state: AppendStore) -> Config {
    let mut cfg = n.0.cfg.clone();
    cfg.node.listen = n.0.peer.addr;
    let state = if std::env::var("MURM_TEST_APPEND_OFF").is_ok() {
        AppendStore::Off
    } else {
        state
    };
    cfg.append_store("message", state).unwrap();
    cfg
}
pub(super) async fn mesh(states: &[(&str, AppendStore)]) -> (tempfile::TempDir, Vec<Node>) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = if as_oy() {
        super::as_oy::config()
    } else {
        // The table of the example, at two nodes.
        let example = include_str!("../../murmur.example.toml")
            .replace("parity.nodes = 3", "parity.nodes = 2")
            .replace("parity.share", "# parity.share")
            .replace("parity.zones", "# parity.zones");
        let mut cfg = Config::from_toml(&example).unwrap();
        cfg.cluster.operator_keys = vec![crate::auth::testing::pin()];
        cfg.stray_schema("message", SCHEMA).unwrap();
        cfg
    };
    // `MURM_TEST_FULL_REPAIR`: the hourly check of every row this often, in seconds.
    if let Ok(secs) = std::env::var("MURM_TEST_FULL_REPAIR") {
        cfg.full_repair_every = Some(Duration::from_secs(secs.parse().unwrap()));
    }
    cfg.node.listen = crate::test_listen();
    cfg.cluster.voters = 3;
    let mut nodes: Vec<Node> = Vec::new();
    for (name, state) in states {
        let cfg = config(&cfg, name, dir.path(), *state);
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

/// A node whose writer the test has stopped in the middle of a step (`copied`), until it lets it go on (`go_on`).
#[derive(Clone)]
struct Parked {
    id: u64,
    copied: Arc<std::sync::Mutex<Option<&'static str>>>,
    go_on: Arc<AtomicBool>,
}
impl Parked {
    fn holds(&self, node: &Node) -> bool {
        node.id() == self.id && self.copied.lock().unwrap().is_some() && !self.go_on.load(SeqCst)
    }
}
/// How long a write or delete may take. Through another node than the parked one it may first ask that one, for as long
/// as a call may take (`mesh::CALL_DEADLINE`), and twice.
const PARKED: Duration = Duration::from_secs(10);
const OTHERS: Duration = Duration::from_secs(45);
/// `None`: no answer, and it went through the parked node while that was held. Any other without an answer: `Err`.
async fn answered<T>(
    node: &Node,
    parked: Option<&Parked>,
    what: impl Future<Output = T>,
) -> std::result::Result<Option<T>, String> {
    let mut what = std::pin::pin!(what);
    let begun = Instant::now();
    loop {
        if let Ok(done) = timeout(Duration::from_millis(500), what.as_mut()).await {
            return Ok(Some(done));
        }
        if begun.elapsed() >= PARKED && parked.is_some_and(|p| p.holds(node)) {
            return Ok(None);
        }
        if begun.elapsed() >= OTHERS {
            let at = &node.0.peer.name;
            return Err(format!("no answer through {at} in {:?}", begun.elapsed()));
        }
    }
}

/// What has to be: confirmed rows and confirmed deletions. The outcome of the others is open.
#[derive(Default)]
struct Wanted {
    live: BTreeSet<String>,
    gone: BTreeSet<String>,
    open: BTreeSet<String>,
    /// Of `group_message`: written and deleted beside the others, under the same ids.
    others: BTreeSet<String>,
    others_gone: BTreeSet<String>,
    /// With Oy: the hub that took a row, and where its device fetched then.
    homes: BTreeMap<String, (String, String)>,
    next: u64,
    seed: u64,
    parked: Option<Parked>,
    /// Writes and deletes that got no answer because their node was parked.
    ran_out: [usize; 2],
    /// Such deletes of confirmed rows: asked again once the node is back, and then they have to hold.
    ask_again: Vec<String>,
    /// Where the mesh lies: its history (`stray::testing::trace`).
    root: PathBuf,
}
/// `MURM_TEST_SEED`: to replay one, or to try others.
fn seed(default: u64) -> u64 {
    std::env::var("MURM_TEST_SEED").map_or(default, |n| n.parse().unwrap())
}
impl Wanted {
    fn below(&mut self, n: usize) -> usize {
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        (self.seed % n as u64) as usize
    }
    fn some(&mut self, of: impl Fn(&Self) -> &BTreeSet<String>) -> Option<String> {
        let len = of(self).len();
        let n = self.below(len.max(1));
        of(self).iter().nth(n).cloned()
    }
    /// Through any of the nodes: new rows, the same again, and deletions. Not a deleted row again: written to other
    /// nodes than those that know of the deletion it lives there, whatever store they have. `MURM_TEST_HOMES=changing`:
    /// a row written again names other homes than before, as no sender does.
    async fn work(&mut self, nodes: &[&Node], rounds: usize) {
        let changing = std::env::var("MURM_TEST_HOMES").is_ok_and(|v| v == "changing");
        for _ in 0..rounds {
            let mut puts = Vec::new();
            for _ in 0..12 {
                self.next += 1;
                // Every tenth is none of `append.db`.
                let odd = self.next.is_multiple_of(10);
                let first = if as_oy() {
                    3_141_592_653_589_000_000
                } else {
                    700_000
                };
                let id = format!("{}{}", if odd { "x" } else { "" }, first + self.next);
                let old = match self.below(12) {
                    0 => self.some(|w| &w.live),
                    _ => None,
                };
                puts.push(old.unwrap_or(id));
            }
            puts.sort();
            puts.dedup();
            let tasks: Vec<_> = puts
                .into_iter()
                .map(|id| {
                    let mut node = nodes[self.below(nodes.len())].clone();
                    // A row has the same homes each time it is written, also while they are away.
                    let homes: Vec<String> = if as_oy() && !changing {
                        let homes;
                        (node, homes) = self.as_from_oy(&id, nodes);
                        homes
                    } else if changing {
                        match self.below(3) {
                            0 => vec![],
                            _ => vec![nodes[self.below(nodes.len())].0.peer.name.clone()],
                        }
                    } else {
                        match id.bytes().map(usize::from).sum::<usize>() % 4 {
                            0 => vec![],
                            n => vec![["l", "a", "b"][n - 1].into()],
                        }
                    };
                    let (root, row) = (self.root.clone(), self.row(&id));
                    let parked = self.parked.clone();
                    tokio::spawn(async move {
                        let names: Vec<&str> = homes.iter().map(String::as_str).collect();
                        let put = node.put_stray("message", row, &names);
                        let done = answered(&node, parked.as_ref(), put).await;
                        trace(&root, &format!("message\0{id}"), || {
                            let via = &node.0.peer.name;
                            format!("WRITTEN through {via} for {homes:?}: {done:?}")
                        });
                        (id, done)
                    })
                })
                .collect();
            if as_oy() {
                self.work_beside(nodes).await;
            }
            for task in tasks {
                let (id, done) = task.await.unwrap();
                let done = match done {
                    Ok(Some(done)) => done,
                    Ok(None) => {
                        self.ran_out[0] += 1;
                        Err(crate::timed_out("parked"))
                    }
                    Err(e) => panic!("written: {e}\n{}", self.path_of(&id, nodes)),
                };
                if self.gone.contains(&id) || self.live.contains(&id) {
                    continue;
                }
                match done {
                    Ok(()) => self.live.insert(id),
                    Err(_) => self.open.insert(id),
                };
            }
            for _ in 0..3 {
                let Some(id) = self.some(|w| &w.live) else {
                    break;
                };
                let node = nodes[self.below(nodes.len())];
                let hints: Vec<u64> = match self.homes.get(&id) {
                    Some((from, to)) => {
                        let roster = node.0.links.store.roster();
                        let named = roster
                            .peers
                            .values()
                            .filter(|p| p.name == *from || p.name == *to);
                        named.map(|p| p.id).collect()
                    }
                    None => vec![],
                };
                let delete = node.delete_stray_on("message", &id, &hints);
                let done = answered(node, self.parked.as_ref(), delete).await;
                trace(&self.root, &format!("message\0{id}"), || {
                    format!("DELETED through {}: {done:?}", node.0.peer.name)
                });
                self.live.remove(&id);
                match done {
                    Ok(Some(Ok(()))) => self.gone.insert(id),
                    Ok(Some(Err(_))) => self.open.insert(id),
                    Ok(None) => {
                        self.ran_out[1] += 1;
                        self.ask_again.push(id);
                        continue;
                    }
                    Err(e) => panic!("deleted: {e}\n{}", self.path_of(&id, nodes)),
                };
            }
        }
    }
    /// The deletes that ran out, once their node is back: now they have to go through, and hold.
    async fn delete_again(&mut self, nodes: &[&Node]) {
        let end = Instant::now() + Duration::from_secs(30);
        for id in std::mem::take(&mut self.ask_again) {
            loop {
                let done = answered(nodes[0], None, nodes[0].delete_stray("message", &id)).await;
                trace(&self.root, &format!("message\0{id}"), || {
                    format!("DELETED again through {}: {done:?}", nodes[0].0.peer.name)
                });
                if matches!(done, Ok(Some(Ok(())))) {
                    break;
                }
                if done.is_err() || Instant::now() >= end {
                    panic!("deleted again: {done:?}\n{}", self.path_of(&id, nodes));
                }
                sleep(Duration::from_millis(100)).await;
            }
            self.gone.insert(id);
        }
    }
    /// The row as it was written.
    fn row(&self, id: &str) -> Row {
        let mut row = message(id);
        if let Some((from, to)) = self.homes.get(id) {
            let names = format!(r#""from_node":"{from}","to_node":"{to}""#);
            row.value = row
                .value
                .replace(r#""from_node":"fra","to_node":"nrt""#, &names);
        }
        row
    }
    /// As `store_envelope` of Oy: through one hub, for that one first and then for the one where the device fetches,
    /// which may be away. The same again comes through the hub that took it, while that is there.
    fn as_from_oy(&mut self, id: &str, nodes: &[&Node]) -> (Node, Vec<String>) {
        let at = self.below(nodes.len());
        let roster = nodes[at].0.links.store.roster();
        let members = roster.peers.values().filter(|p| !roster.is_retired(p.id));
        let members: Vec<String> = members.map(|p| p.name.clone()).collect();
        let to = members[self.below(members.len())].clone();
        let took = nodes[at].0.peer.name.clone();
        let (from, to) = self.homes.entry(id.into()).or_insert((took, to)).clone();
        let node = nodes.iter().find(|n| n.0.peer.name == from);
        let mut homes = vec![from, to];
        homes.dedup();
        (Node::clone(node.unwrap_or(&nodes[at])), homes)
    }
    async fn work_beside(&mut self, nodes: &[&Node]) {
        let mut puts = Vec::new();
        for k in 0..3 {
            let node = nodes[self.below(nodes.len())].clone();
            let id = (3_141_592_653_589_000_000 + self.next - k).to_string();
            let device = self.next % 9;
            let value = format!(
                r#"{{"from_node":"l","to_node":"a","device":"{device:032x}","received_at":{k},"least":1,"body":"{device}","part":"{id}"}}"#
            );
            let parked = self.parked.clone();
            puts.push(tokio::spawn(async move {
                let row = Row {
                    id: id.clone(),
                    value,
                    blob: None,
                };
                let put = node.put_stray("group_message", row, &[]);
                (id, answered(&node, parked.as_ref(), put).await)
            }));
        }
        for put in puts {
            let (id, done) = put.await.unwrap();
            let done = done.unwrap_or_else(|e| panic!("{id} beside, written: {e}"));
            self.ran_out[0] += usize::from(done.is_none());
            if done.is_some_and(|d| d.is_ok()) && !self.others_gone.contains(&id) {
                self.others.insert(id);
            }
        }
        for _ in 0..2 {
            let Some(id) = self.some(|w| &w.others) else {
                break;
            };
            let node = nodes[self.below(nodes.len())];
            self.others.remove(&id);
            let delete = node.delete_stray("group_message", &id);
            let done = answered(node, self.parked.as_ref(), delete).await;
            let done = done.unwrap_or_else(|e| panic!("{id} beside, deleted: {e}"));
            self.ran_out[1] += usize::from(done.is_none());
            if done.is_some_and(|d| d.is_ok()) {
                self.others_gone.insert(id);
            }
        }
    }
    /// All that happened to a row, and where it is now.
    fn path_of(&self, id: &str, nodes: &[&Node]) -> String {
        use std::fmt::Write;
        let key = format!("message\0{id}");
        let name = |id: &u64| {
            let node = nodes.iter().find(|n| n.id() == *id);
            node.map_or_else(|| id.to_string(), |n| n.0.peer.name.clone())
        };
        let names =
            |ids: &mut dyn Iterator<Item = u64>| ids.map(|id| name(&id)).collect::<Vec<_>>();
        let mut out = format!("=== {id}\nnodes: ");
        for n in nodes {
            write!(out, "{}={} ", n.0.peer.name, n.id()).unwrap();
        }
        let traces = TRACES.lock().unwrap();
        let steps = traces.get(&self.root).map_or(&[][..], Vec::as_slice);
        for (at, place, of, what) in steps.iter().filter(|s| s.2 == key || s.2.is_empty()) {
            let at = at.duration_since(steps[0].0).as_secs_f64();
            let all = if of.is_empty() { "* " } else { "" };
            write!(out, "\n{at:8.3} {place:9} {all}{what}").unwrap();
        }
        drop(traces);
        for n in nodes {
            write!(out, "\nnow at {}: ", n.0.peer.name).unwrap();
            if self.parked.as_ref().is_some_and(|p| p.holds(n)) {
                write!(out, "its writer is stopped").unwrap();
                continue;
            }
            let t = n.0.target.lock().unwrap();
            let Some(r) = t.lookup(&key).unwrap() else {
                write!(out, "nothing").unwrap();
                continue;
            };
            let kind = r
                .deleted
                .map_or("row".into(), |at| format!("deletion of {at}"));
            let ideal = names(&mut n.ideal_holders(&r).into_iter());
            write!(
                out,
                "{kind}, addr {:?} aliases {:?} has_nodes {}, belongs to {ideal:?}",
                r.addr, r.aliases, r.has_nodes
            )
            .unwrap();
            let mut at = Cursor::default();
            loop {
                let page = t.placements(at, t.last().unwrap(), 500).unwrap();
                let Some(last) = page.last() else { break };
                at.pass(last.slot);
                if let Some(p) = page.iter().find(|p| p.record.row.id == key) {
                    let store = if p.slot > APPEND_SLOTS {
                        "append.db"
                    } else {
                        "stray.db"
                    };
                    let due = names(&mut p.due.iter().copied());
                    let waits = names(&mut p.dependencies.iter().copied());
                    write!(
                        out,
                        " | in {store}, lane {:?}, due {due:?}, depends on {waits:?}",
                        p.lane.map(|l| l as u8)
                    )
                    .unwrap();
                }
            }
        }
        out
    }
    /// Records of `stray.db` without their row, and rows without a record: what a collected clean-up leaves that takes
    /// a row which came again.
    fn halves(nodes: &[&Node]) {
        for n in nodes {
            let db = attached(&n.0.cfg.node.data_dir).unwrap();
            for (what, sql) in [
                (
                    "a record without its row",
                    "SELECT CAST(substr(CAST(r.id AS BLOB),9) AS TEXT) FROM stray.records r WHERE r.deleted IS NULL AND r.id LIKE 'message%'
                     AND NOT EXISTS(SELECT 1 FROM stray.message m WHERE 'message'||char(0)||m.id=r.id)",
                ),
                (
                    "a row without its record",
                    "SELECT m.id FROM stray.message m WHERE m._rowid_>-4611686018427387904
                     AND NOT EXISTS(SELECT 1 FROM stray.records r WHERE r.id='message'||char(0)||m.id)",
                ),
            ] {
                let mut s = db.prepare(sql).unwrap();
                let ids = s.query_map([], |r| r.get::<_, String>(0)).unwrap();
                let ids: Vec<String> = ids.map(|id| id.unwrap()).collect();
                if !ids.is_empty() {
                    eprintln!("HALF at {}: {what}: {ids:?}", n.0.peer.name);
                }
            }
        }
    }
    /// The table there; an id shown twice is told with all there is to know of it.
    fn rows_once(&self, n: &Node, nodes: &[&Node], what: &str) -> Vec<(String, String)> {
        append::tests::SHOWN.set(Some(Vec::new()));
        let all = rows(n);
        let shown = append::tests::SHOWN.take().unwrap();
        let twice = |rows: &[(String, String)]| -> Vec<String> {
            let pairs = rows.windows(2).filter(|p| p[0].0 == p[1].0);
            pairs.map(|p| p[0].0.clone()).collect()
        };
        let doubles = twice(&all);
        if !doubles.is_empty() {
            Self::halves(nodes);
        }
        for id in doubles.iter().take(3) {
            eprintln!(
                "TWICE {id} at {}; the statement took it from:",
                n.0.peer.name
            );
            for (_, from) in shown.iter().filter(|(of, _)| of == id) {
                eprintln!("  {from}");
            }
            if let Some(append) = n.0.target.lock().unwrap().append_store() {
                eprintln!("append.db: {}", append.tell(id.parse().unwrap_or(0)));
            }
            let db = attached(&n.0.cfg.node.data_dir).unwrap();
            for sql in [
                "SELECT 'row',id,received_at,NULL FROM stray.message WHERE id=?1",
                "SELECT 'record',slot,written,deleted FROM stray.records WHERE id='message'||char(0)||?1",
            ] {
                let mut s = db.prepare(sql).unwrap();
                let mut rows = s.query([id]).unwrap();
                while let Some(r) = rows.next().unwrap() {
                    let r: Vec<rusqlite::types::Value> =
                        (0..4).map(|i| r.get(i).unwrap()).collect();
                    eprintln!("stray.db: {r:?}");
                }
            }
            eprintln!("a second read: {:?} twice", twice(&rows(n)));
            eprintln!("{}", self.path_of(id, nodes));
        }
        assert!(
            doubles.is_empty(),
            "{what}: TWICE at {}: {doubles:?}",
            n.0.peer.name
        );
        all
    }
    /// Until each confirmed row is at two of the nodes, and no deleted one anywhere. Twice or changed: at once an
    /// error.
    async fn copied(&self, nodes: &[&Node], what: &str) -> Instant {
        let wait = std::env::var("MURM_TEST_WAIT").map_or(60, |s| s.parse().unwrap());
        let end = Instant::now() + Duration::from_secs(wait);
        loop {
            let mut copies = BTreeMap::<String, usize>::new();
            for n in nodes {
                let rows = self.rows_once(n, nodes, what);
                for (id, value) in rows {
                    assert_eq!(value, self.row(&id).value, "{what}");
                    *copies.entry(id).or_default() += 1;
                }
            }
            let few = |id: &&String| copies.get(*id).is_none_or(|n| *n < 2);
            let lost: Vec<_> = self.live.iter().filter(few).collect();
            let back: Vec<_> = self
                .gone
                .iter()
                .filter(|id| copies.contains_key(*id))
                .collect();
            if lost.is_empty() && back.is_empty() {
                return end;
            }
            if Instant::now() >= end {
                Self::halves(nodes);
                for id in back.iter().take(4).chain(lost.iter().take(2)) {
                    eprintln!("{}", self.path_of(id, nodes));
                }
            }
            let nowhere = lost.iter().filter(|id| !copies.contains_key(**id)).count();
            assert!(
                Instant::now() < end,
                "{what}: of {} at fewer than two {}, nowhere {nowhere}; deleted and there {back:?}; {:?}",
                self.live.len(),
                lost.len(),
                &lost[..lost.len().min(5)]
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
    /// And every node says so, in answers from all members.
    async fn holds(&self, nodes: &[&Node], what: &str) {
        let end = self.copied(nodes, what).await;
        for n in nodes {
            // A member just back may not be reached yet: the page says so.
            let found = loop {
                let found = n
                    .query_stray("message", "", &[], "", 100_000, &[])
                    .await
                    .unwrap();
                if found.complete {
                    break found;
                }
                assert!(Instant::now() < end, "{what}: no whole answer");
                sleep(Duration::from_millis(50)).await;
            };
            let found: BTreeSet<_> = found.rows.into_iter().map(|r| r.id).collect();
            assert!(self.live.is_subset(&found), "{what}");
            assert!(self.gone.is_disjoint(&found), "{what}");
        }
        while as_oy() {
            let found = nodes[0]
                .query_stray("group_message", "", &[], "", 100_000, &[])
                .await;
            let found: BTreeSet<_> = found.unwrap().rows.into_iter().map(|r| r.id).collect();
            if self.others.is_subset(&found) && self.others_gone.is_disjoint(&found) {
                break;
            }
            let lost: Vec<_> = self.others.difference(&found).collect();
            let back: Vec<_> = self.others_gone.intersection(&found).collect();
            assert!(
                Instant::now() < end,
                "{what}: group_message: nowhere {lost:?}, deleted and there {back:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
}
/// As SQL of the application reads them here.
fn rows(n: &Node) -> Vec<(String, String)> {
    let db = n.connection().unwrap();
    // As Oy asks: deleted rows may lie there until they are collected.
    let live = if as_oy() {
        " WHERE NOT EXISTS (SELECT 1 FROM stray.records r WHERE r.id='message'||char(0)||message.id AND r.deleted IS NOT NULL)"
    } else {
        ""
    };
    let sql = format!(
        "SELECT id,from_node,to_node,device,received_at,envelope FROM message{live} ORDER BY id"
    );
    let mut s = db.prepare(&sql).unwrap();
    s.query_map([], |r| {
        let text = |i| r.get::<_, String>(i);
        Ok((
            text(0)?,
            format!(
                r#"{{"from_node":"{}","to_node":"{}","device":"{}","received_at":{},"envelope":"{}"}}"#,
                text(1)?,
                text(2)?,
                text(3)?,
                r.get::<_, i64>(4)?,
                text(5)?
            ),
        ))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}
fn in_append(n: &Node) -> usize {
    let target = n.0.target.lock().unwrap();
    target.append_store().map_or(0, |s| s.counts().0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_with_and_without_append_db_keep_one_table() {
    use AppendStore::{Back, Off, On};
    let (dir, mut nodes) = mesh(&[("l", On), ("a", Off), ("b", On), ("c", Off), ("z", On)]).await;
    TRACES.lock().unwrap().insert(dir.path().into(), Vec::new());
    let mut wanted = Wanted {
        seed: seed(4711),
        root: dir.path().into(),
        ..Default::default()
    };
    wanted.work(&nodes.iter().collect::<Vec<_>>(), 25).await;
    wanted
        .holds(&nodes.iter().collect::<Vec<_>>(), "written")
        .await;
    let off = std::env::var("MURM_TEST_APPEND_OFF").is_ok();
    assert!(off || (in_append(&nodes[0]) > 20 && in_append(&nodes[4]) > 20));
    assert_eq!(in_append(&nodes[1]), 0);
    assert!(
        !dir.path().join("a/append.db").exists()
            && !dir.path().join("a").join(append::LOCK).exists()
    );
    // One with and one without away for a while, and back in another state.
    for (n, state) in [(2, Back), (1, On), (2, On), (1, Back), (2, Off), (1, Off)] {
        let cfg = again(&nodes[n], state);
        nodes[n].stop().await.unwrap();
        let away = nodes.remove(n);
        trace(dir.path(), "", || format!("{} is away", away.0.peer.name));
        wanted.work(&nodes.iter().collect::<Vec<_>>(), 8).await;
        drop(away);
        nodes.insert(n, Node::start(cfg).await.unwrap());
        trace(dir.path(), "", || {
            format!("{} is back as {state:?}", nodes[n].0.peer.name)
        });
        // Those that come now meet what waits for it.
        wanted.work(&nodes.iter().collect::<Vec<_>>(), 4).await;
        reach(&nodes).await;
        let what = format!("node {n} back as {state:?}");
        wanted.holds(&nodes.iter().collect::<Vec<_>>(), &what).await;
    }
    // Both went back to the end.
    for name in ["a", "b"] {
        timeout(Duration::from_secs(20), async {
            while dir.path().join(name).join(append::LOCK).exists() {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("rows still in append.db");
    }
    // One with rows in both hands them over while the others write on.
    let z = nodes.pop().unwrap();
    let others: Vec<&Node> = nodes.iter().collect();
    let (left, ()) = tokio::join!(
        timeout(Duration::from_secs(60), z.leave()),
        wanted.work(&others, 8)
    );
    left.unwrap().unwrap();
    wanted
        .copied(&nodes.iter().collect::<Vec<_>>(), "z left")
        .await;
    // Until it is removed it stays a member that does not answer: no answer is from all of them.
    nodes[0].remove("z").await.unwrap();
    wanted
        .holds(&nodes.iter().collect::<Vec<_>>(), "z removed")
        .await;
    // Removed while it is away: the others make up for it.
    let c = nodes.pop().unwrap();
    c.stop().await.unwrap();
    nodes[0].remove("c").await.unwrap();
    wanted.work(&nodes.iter().collect::<Vec<_>>(), 4).await;
    wanted
        .holds(&nodes.iter().collect::<Vec<_>>(), "c removed")
        .await;
    for n in &nodes {
        n.stop().await.unwrap();
    }
}

/// A removed node that lives, its rows in both stores and known to nobody else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_hands_over_both_stores() {
    let (_dir, nodes) = mesh(&[
        ("l", AppendStore::On),
        ("a", AppendStore::Off),
        ("b", AppendStore::On),
        ("z", AppendStore::On),
    ])
    .await;
    let [l, a, b, z] = &nodes[..] else { panic!() };
    let ids: Vec<String> = (0..300)
        .map(|n| {
            if n % 3 == 0 {
                format!("x{n}")
            } else {
                n.to_string()
            }
        })
        .collect();
    for id in &ids {
        // As a copy that found no other member: only here.
        let mut record = Record {
            path: None,
            known_holders: None,
            digest: None,
            has_nodes: false,
            addr: format!("message\0{id}"),
            aliases: vec![],
            written: 1,
            row: message(id),
            deleted: None,
        };
        record.row.id = record.addr.clone();
        let (reply, done) = tokio::sync::oneshot::channel();
        let write = Write {
            record,
            columns: None,
            parity: false,
            dependencies: None,
            reply,
        };
        z.with_target(move |t| {
            t.write_batch(vec![write]);
            Ok(())
        })
        .await
        .unwrap();
        done.await.unwrap().unwrap().require_stored().unwrap();
    }
    assert_eq!((in_append(z), rows(z).len()), (200, 300));
    remove_unheard(l, z, a).await;
    let wanted = Wanted {
        live: ids.into_iter().collect(),
        ..Default::default()
    };
    timeout(Duration::from_secs(60), async {
        while z.0.fault.get().is_none() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("not told that it is removed");
    wanted.holds(&[l, a, b], "handed over").await;
    let left = z.0.target.lock().unwrap().not_handed_over().unwrap();
    assert_eq!(left, 0);
    for n in &nodes {
        let _ = n.stop().await;
    }
}

/// Killed at any step of its writer, with what the disk has then, in a mesh of three: none lost, doubled or back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_killed_at_any_step_comes_back_to_the_same_rows() {
    use AppendStore::{Back, On};
    let (dir, mut nodes) = mesh(&[("l", On), ("a", AppendStore::Off), ("b", On)]).await;
    TRACES.lock().unwrap().insert(dir.path().into(), Vec::new());
    let mut wanted = Wanted {
        seed: seed(99),
        root: dir.path().into(),
        ..Default::default()
    };
    let mut steps = BTreeMap::<&'static str, usize>::new();
    let mut starts = 0;
    // Back to the end, and on again: each of the ways a row can go.
    for state in [On, On, Back, Back, On, On, Back, On, Back, Back] {
        wanted.work(&nodes.iter().collect::<Vec<_>>(), 5).await;
        let b = nodes[2].clone();
        let data = dir.path().join("b");
        let image = dir.path().join("image");
        std::fs::create_dir(&image).unwrap();
        let mut countdown = 1 + wanted.below(40);
        let copied = Arc::new(std::sync::Mutex::new(None));
        let go_on = Arc::new(AtomicBool::new(false));
        let hook = {
            let (data, image) = (data.clone(), image.clone());
            let (copied, go_on) = (copied.clone(), go_on.clone());
            move |step: &'static str| {
                countdown = countdown.saturating_sub(1);
                if countdown != 0 || copied.lock().unwrap().is_some() {
                    return;
                }
                for file in [
                    "stray.db",
                    "stray.db-wal",
                    "append.db",
                    "append.db-wal",
                    append::LOCK,
                ] {
                    if data.join(file).exists() {
                        std::fs::copy(data.join(file), image.join(file)).unwrap();
                    }
                }
                *copied.lock().unwrap() = Some(step);
                // Nothing it answers from here on may be heard.
                while !go_on.load(SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        };
        let mut has = b
            .with_target(move |t| Ok(t.at_step(Some(Box::new(hook)))))
            .await
            .unwrap();
        if has {
            let everyone: Vec<Node> = nodes.clone();
            wanted.parked = Some(Parked {
                id: b.id(),
                copied: copied.clone(),
                go_on: go_on.clone(),
            });
            // One whose rows are all back takes fewer steps than that: it stops as any other.
            for _ in 0..20 {
                if copied.lock().unwrap().is_some() {
                    break;
                }
                wanted.work(&everyone.iter().collect::<Vec<_>>(), 1).await;
            }
            let at = *copied.lock().unwrap();
            has = at.is_some();
            *steps.entry(at.unwrap_or("no step")).or_default() += 1;
        }
        for other in &nodes[..2] {
            cut(other, &b, 1000);
            cut(&b, other, 1000);
        }
        // What was under way when the links went.
        sleep(Duration::from_millis(300)).await;
        go_on.store(true, SeqCst);
        wanted.parked = None;
        let cfg = again(&b, state);
        b.stop().await.unwrap();
        nodes.pop();
        // The others keep the link they had to it, cut or not, when it comes back soon.
        for other in &nodes {
            cut(other, &b, 0);
        }
        drop(b);
        if has {
            for file in ["stray.db", "append.db"] {
                for end in ["", "-wal", "-shm"] {
                    let _ = std::fs::remove_file(data.join(format!("{file}{end}")));
                }
            }
            let _ = std::fs::remove_file(data.join(append::LOCK));
            for file in std::fs::read_dir(&image).unwrap() {
                let file = file.unwrap();
                std::fs::copy(file.path(), data.join(file.file_name())).unwrap();
            }
        }
        std::fs::remove_dir_all(&image).unwrap();
        wanted.work(&nodes.iter().collect::<Vec<_>>(), 3).await;
        nodes.push(Node::start(cfg).await.unwrap());
        starts += 1;
        trace(dir.path(), "", || format!("b is back from {steps:?}"));
        reach(&nodes).await;
        wanted.delete_again(&nodes.iter().collect::<Vec<_>>()).await;
        let what = format!("killed at {steps:?}, back as {state:?}");
        wanted.holds(&nodes.iter().collect::<Vec<_>>(), &what).await;
    }
    // Each start was followed by `holds`: here only if it found none lost, doubled or back.
    let kills: usize = steps
        .iter()
        .filter(|s| *s.0 != "no step")
        .map(|s| s.1)
        .sum();
    eprintln!(
        "COMPLETE: {starts} starts, {kills} of them after a kill, at {steps:?}; {} rows and {} deletions held, {} unconfirmed; {} writes and {} deletes through the stopped node ran out",
        wanted.live.len(),
        wanted.gone.len(),
        wanted.open.len(),
        wanted.ran_out[0],
        wanted.ran_out[1]
    );
    assert!(kills > 0);
    for n in &nodes {
        n.stop().await.unwrap();
    }
}

/// Normal rows, each with one address, some delivered again, on nodes that write rows of `stray.db` all the time:
/// whoever reads the table meanwhile, all of it or one device, sees no id twice, each row from its confirmation on, and
/// none after its deletion is confirmed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_see_one_table_while_rows_come_and_go() {
    let (dir, nodes) = mesh(&[("l", AppendStore::On), ("a", AppendStore::On)]).await;
    TRACES.lock().unwrap().insert(dir.path().into(), Vec::new());
    // Confirmed, and not about to be deleted; and deleted for good.
    let live = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let gone = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let ended = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for (k, n) in [&nodes[0], &nodes[1], &nodes[0], &nodes[0]]
        .into_iter()
        .enumerate()
    {
        let (n, live, gone, ended) = (n.clone(), live.clone(), gone.clone(), ended.clone());
        readers.push(std::thread::spawn(move || {
            let db = n.connection().unwrap();
            let mut reads = 0;
            while !ended.load(SeqCst) {
                let there = live.lock().unwrap().clone();
                let away = gone.lock().unwrap().clone();
                let mut found = Vec::<String>::new();
                let mut ask = |sql: &str, device: &[String]| {
                    let mut s = db.prepare_cached(sql).unwrap();
                    let ids = s.query_map(rusqlite::params_from_iter(device), |r| r.get(0));
                    found.extend(ids.unwrap().map(|id| id.unwrap()));
                };
                if k < 2 {
                    ask("SELECT id FROM message", &[]);
                } else {
                    for d in 0..9 {
                        let sql = "SELECT id FROM message WHERE device=? ORDER BY id";
                        ask(sql, &[format!("{d:032x}")]);
                    }
                }
                let once: BTreeSet<_> = found.iter().cloned().collect();
                let mut all = found.clone();
                all.sort();
                let twice: Vec<_> = all
                    .windows(2)
                    .filter(|p| p[0] == p[1])
                    .map(|p| &p[0])
                    .collect();
                assert!(twice.is_empty(), "TWICE at {}: {twice:?}", n.0.peer.name);
                let back: Vec<_> = away.intersection(&once).collect();
                assert!(
                    back.is_empty(),
                    "DELETED and shown at {}: {back:?}",
                    n.0.peer.name
                );
                // One deleted since is not missed.
                let still = live.lock().unwrap().clone();
                let missed: Vec<_> = there
                    .difference(&once)
                    .filter(|id| still.contains(*id))
                    .collect();
                assert!(
                    missed.is_empty(),
                    "NOT shown at {}: {missed:?}",
                    n.0.peer.name
                );
                reads += 1;
            }
            reads
        }));
    }
    // Batches of these alone, behind which the others wait.
    let floods: Vec<_> = (0..6)
        .map(|k| {
            let (node, ended) = (nodes[k % 2].clone(), ended.clone());
            tokio::spawn(async move {
                for n in 0..1_500 {
                    if ended.load(SeqCst) {
                        break;
                    }
                    let row = message(&format!("y{k}-{n}"));
                    node.put_stray("message", row, &["l", "a"]).await.unwrap();
                }
            })
        })
        .collect();
    let mut next = 700_000;
    for _ in 0..40 {
        let ids: Vec<String> = (0..24)
            .map(|k| {
                next += 1;
                if k % 3 == 0 {
                    format!("x{next}")
                } else {
                    next.to_string()
                }
            })
            .collect();
        // Those of the round before go while these come.
        let old: Vec<String> = live.lock().unwrap().iter().take(16).cloned().collect();
        live.lock().unwrap().retain(|id| !old.contains(id));
        let puts = ids.iter().enumerate().map(|(k, id)| {
            let node = nodes[k % 2].clone();
            let row = message(id);
            tokio::spawn(async move { node.put_stray("message", row, &["l", "a"]).await })
        });
        let ends = old.iter().enumerate().map(|(k, id)| {
            let (node, id) = (nodes[k % 2].clone(), id.clone());
            tokio::spawn(async move { node.delete_stray("message", &id).await })
        });
        let (puts, ends): (Vec<_>, Vec<_>) = (puts.collect(), ends.collect());
        for (id, done) in old.into_iter().zip(ends) {
            done.await.unwrap().unwrap();
            gone.lock().unwrap().insert(id);
        }
        for done in puts {
            done.await.unwrap().unwrap();
        }
        let again = ids.iter().enumerate().map(|(k, id)| {
            let (node, row) = (nodes[k % 2].clone(), message(id));
            tokio::spawn(async move { node.put_stray("message", row, &["l", "a"]).await })
        });
        for done in again.collect::<Vec<_>>() {
            done.await.unwrap().unwrap();
        }
        // Shown at both: the second copy may be under way still.
        until_at_both(&nodes, &ids).await;
        live.lock().unwrap().extend(ids);
        assert!(readers.iter().all(|r| !r.is_finished()), "a reader ended");
    }
    ended.store(true, SeqCst);
    for f in floods {
        f.await.unwrap();
    }
    let mut reads = Vec::new();
    for r in readers {
        reads.push(r.join().unwrap());
    }
    eprintln!(
        "reads {reads:?}, in append.db {} and {}",
        in_append(&nodes[0]),
        in_append(&nodes[1])
    );
    assert!(reads.iter().all(|n| *n > 20), "{reads:?}");
    // Each in the store it belongs to.
    let numbers = live
        .lock()
        .unwrap()
        .iter()
        .filter(|id| !id.starts_with('x'))
        .count();
    assert_eq!(
        (in_append(&nodes[0]), in_append(&nodes[1])),
        (numbers, numbers)
    );
    for n in &nodes {
        n.stop().await.unwrap();
    }
}
async fn until_at_both(nodes: &[Node], ids: &[String]) {
    timeout(Duration::from_secs(30), async {
        for n in nodes {
            loop {
                let ids = ids.to_vec();
                let all = n.with_target(move |t| {
                    let has = |id: &String| Ok(t.lookup(&format!("message\0{id}"))?.is_some());
                    ids.iter().map(has).collect::<Result<Vec<bool>>>()
                });
                if all.await.unwrap().into_iter().all(|has| has) {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .expect("the second copies do not come");
}

/// A row deleted long ago, its tombstones expired with all, and put again. Then a power cut takes the last commits of
/// `stray.db` at one of its two holders. The deletion that was gone everywhere must not come back there and end the
/// living copy of the other holder too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_power_cut_at_one_holder_ends_no_row_at_the_other() {
    use AppendStore::{Off, On};
    let ids: Vec<String> = (1..5).map(|n| n.to_string()).collect();
    let mut after = Vec::new();
    for state in [Off, On] {
        let (dir, mut nodes) = mesh(&[("l", Off), ("a", Off), ("b", Off)]).await;
        let put = async |nodes: &[Node]| {
            for id in &ids {
                let done = nodes[1].put_stray("message", message(id), &["a", "b"]);
                done.await.unwrap();
            }
        };
        let look = |n: &Node| -> Vec<Option<bool>> {
            let t = n.0.target.lock().unwrap();
            let look = |id| t.lookup(&format!("message\0{id}")).unwrap();
            ids.iter()
                .map(|id| look(id).map(|r| r.deleted.is_none()))
                .collect()
        };
        let until = async |what: &str, ok: &dyn Fn() -> bool| {
            let end = Instant::now() + Duration::from_secs(20);
            while !ok() {
                assert!(Instant::now() < end, "{state:?}: never {what}");
                sleep(Duration::from_millis(20)).await;
            }
        };
        let all = |n: &Node, state: Option<bool>| look(n).iter().all(|r| *r == state);
        put(&nodes).await;
        until("two copies", &|| {
            all(&nodes[1], Some(true)) && all(&nodes[2], Some(true))
        })
        .await;
        for id in &ids {
            nodes[1].delete_stray("message", id).await.unwrap();
        }
        until("deleted at both", &|| {
            all(&nodes[1], Some(false)) && all(&nodes[2], Some(false))
        })
        .await;
        // Two days later; on the disk at `b` with this start.
        for n in &nodes {
            n.with_target(|t| t.age_tombstones()).await.unwrap();
        }
        let b = nodes.pop().unwrap();
        let mut cfg = again(&b, state);
        cfg.full_repair_every = Some(Duration::from_secs(2));
        b.stop().await.unwrap();
        nodes.push(Node::start(cfg.clone()).await.unwrap());
        reach(&nodes).await;
        // Every member was in reach long enough: what is old enough expires with the next look.
        let end = Instant::now() + Duration::from_secs(20);
        while !nodes.iter().all(|n| all(n, None)) {
            assert!(Instant::now() < end, "{state:?}: never expired everywhere");
            for n in &nodes {
                n.with_target(|t| t.seen_all_along()).await.unwrap();
            }
            sleep(Duration::from_millis(200)).await;
        }
        put(&nodes).await;
        until("two copies again", &|| {
            all(&nodes[1], Some(true)) && all(&nodes[2], Some(true))
        })
        .await;
        // The power cut.
        let (data, image) = (dir.path().join("b"), dir.path().join("image"));
        std::fs::create_dir(&image).unwrap();
        let b = nodes.pop().unwrap();
        {
            let _still = b.0.target.lock().unwrap();
            for file in [
                "stray.db",
                "stray.db-wal",
                "append.db",
                "append.db-wal",
                append::LOCK,
            ] {
                if data.join(file).exists() {
                    std::fs::copy(data.join(file), image.join(file)).unwrap();
                }
            }
            let wal = std::fs::File::options()
                .write(true)
                .open(image.join("stray.db-wal"));
            wal.unwrap()
                .set_len(crate::stray::testing::safe(&data.join("stray.db")))
                .unwrap();
        }
        for other in &nodes {
            cut(other, &b, 1000);
            cut(&b, other, 1000);
        }
        b.stop().await.unwrap();
        // In reach again before it starts: what it sends first would else wait for an answer that was lost.
        for other in &nodes {
            cut(other, &b, 0);
        }
        drop(b);
        for file in ["stray.db", "append.db"] {
            for end in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(data.join(format!("{file}{end}")));
            }
        }
        for file in std::fs::read_dir(&image).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), data.join(file.file_name())).unwrap();
        }
        nodes.push(Node::start(cfg).await.unwrap());
        reach(&nodes).await;
        // Several of its full sweeps.
        sleep(Duration::from_secs(7)).await;
        let count = |n: &Node| look(n).iter().filter(|r| **r == Some(true)).count();
        after.push((state, count(&nodes[1]), count(&nodes[2])));
        for n in &nodes {
            n.stop().await.unwrap();
        }
    }
    eprintln!("living copies of 4 at a, which lost nothing, and at b: {after:?}");
    assert_eq!(after[1], (On, 4, 4));
}

/// What the application asks and says while the node runs (`deleted_here`, `append_state`, `append_store_back`,
/// `append_store_holds`, `AppendRows` from beside it), from the start with `On` until the file is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_application_turns_append_db_off_while_the_node_runs() {
    use AppendStore::{Back, Off, On};
    let (dir, mut nodes) = mesh(&[("l", Off), ("a", Off)]).await;
    let path = dir.path().join("a");
    let ids = |from: u64, to: u64| (from..to).map(|n| n.to_string()).collect::<Vec<_>>();
    let put = async |n: &Node, ids: &[String]| {
        for id in ids {
            let done = n.put_stray("message", message(id), &["l", "a"]);
            done.await.unwrap();
        }
    };
    let restart = async |nodes: &mut Vec<Node>, state| {
        let a = nodes.pop().unwrap();
        let cfg = again(&a, state);
        a.stop().await.unwrap();
        drop(a);
        nodes.push(Node::start(cfg).await.unwrap());
        reach(nodes).await;
    };
    // Off: nothing of it is there, and off again changes nothing.
    put(&nodes[1], &ids(1, 4)).await;
    nodes[1].delete_stray("message", "2").await.unwrap();
    nodes[1].append_store_back().unwrap();
    assert!(nodes[1].append_state().is_none() && !path.join("append.db").exists());
    assert!(!crate::append_store_holds(&path));

    restart(&mut nodes, On).await;
    let a = &nodes[1];
    put(a, &ids(10, 40)).await;
    for id in ["3", "11", "12"] {
        a.delete_stray("message", id).await.unwrap();
    }
    let state = a.append_state().unwrap();
    assert_eq!((state.on, state.rows, state.deletions), (true, 28, 2));
    assert!(state.bytes > 0 && crate::append_store_holds(&path));
    // In either store, in no order; an unknown one is not named, and one that is no decimal number does no harm.
    let asked: Vec<String> = ["1", "2", "3", "10", "11", "12", "77", "x"]
        .map(String::from)
        .into();
    let deleted = |n: &Node| {
        let mut deleted = n.deleted_here("message", &asked).unwrap();
        deleted.sort();
        deleted
    };
    assert_eq!(deleted(a), ["11", "12", "2", "3"]);
    assert!(a.deleted_here("nowhere", &asked).is_err());
    let held = crate::AppendRows::read(&path).unwrap();

    a.append_store_back().unwrap();
    assert!(a.append_state().is_none_or(|s| !s.on));
    put(a, &ids(50, 53)).await;
    {
        let db = a.connection().unwrap();
        let sql = "SELECT count(*) FROM stray.message WHERE CAST(id AS INTEGER) BETWEEN 50 AND 52";
        let n: i64 = db.query_row(sql, [], |r| r.get(0)).unwrap();
        assert_eq!(n, 3, "new rows go to stray.db at once");
    }
    let end = Instant::now() + Duration::from_secs(20);
    while a.append_state().is_some() {
        assert!(
            Instant::now() < end,
            "never all back: {:?}",
            a.append_state()
        );
        assert_eq!(deleted(a), ["11", "12", "2", "3"]);
        assert_eq!(rows(a).len(), 32);
        sleep(Duration::from_millis(50)).await;
    }
    assert!(!crate::append_store_holds(&path));
    a.append_store_back().unwrap();
    // Read before the way back, copied after it: each is there already.
    let copy = dir.path().join("copy.db");
    let db = a.connection().unwrap();
    db.execute("VACUUM stray INTO ?", [copy.to_str().unwrap()])
        .unwrap();
    drop(db);
    let copy = rusqlite::Connection::open(&copy).unwrap();
    assert_eq!(held.into_copy(&copy).unwrap(), 0);
    let n: i64 = copy
        .query_row("SELECT count(*) FROM message", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 32);
    let all = rows(a);
    restart(&mut nodes, Back).await;
    assert!(!path.join("append.db").exists() && nodes[1].append_state().is_none());
    assert_eq!(rows(&nodes[1]), all);
    assert_eq!(deleted(&nodes[1]), ["11", "12", "2", "3"]);
    for n in &nodes {
        n.stop().await.unwrap();
    }
}
