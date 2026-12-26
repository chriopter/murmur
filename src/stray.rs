use crate::{Result, RowEvent, RowEventKind, err, events::Events, not_found, relation::Relation};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::{
    fs,
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub id: String,
    pub value: String,
    #[serde(default)]
    pub blob: Option<Vec<u8>>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
    #[serde(skip)]
    pub path: Option<PathBuf>,
    #[serde(skip)]
    // Present only for a queued membership delta. Full repairs deliver to every holder.
    pub known_holders: Option<Vec<u64>>,
    #[serde(skip)]
    pub digest: Option<Vec<u8>>,
    // With explicit nodes, addr is the first qualified node ID and aliases are the rest.
    // Otherwise addr is the qualified row ID.
    pub has_nodes: bool,
    pub addr: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub written: i64,
    pub row: Row,
    pub deleted: Option<i64>,
}
impl Record {
    // Upper bound incl. postcard lengths, timestamps and option tags.
    pub fn wire_budget(&self) -> usize {
        96 + self.row.id.len()
            + self.row.value.len()
            + self.addr.len()
            + self.row.blob.as_ref().map_or(0, Vec::len)
            + self.aliases.iter().map(|a| a.len() + 10).sum::<usize>()
    }
    pub fn node_aliases(&self) -> Option<&[String]> {
        self.has_nodes.then_some(self.aliases.as_slice())
    }
    pub fn id(&self) -> &str {
        self.row
            .id
            .split_once('\0')
            .map_or(&self.row.id, |(_, id)| id)
    }
}
#[cfg(test)]
impl Record {
    pub fn tomb((addr, aliases): (String, Vec<String>), id: String) -> Self {
        Self {
            path: None,
            known_holders: None,
            digest: None,
            has_nodes: false,
            addr,
            aliases,
            row: Row {
                id,
                value: String::new(),
                blob: None,
            },
            written: 0,
            deleted: Some(now()),
        }
    }
}
pub(crate) fn write_time() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64;
    // Concurrent first copies can be stamped in the same clock tick.
    LAST.fetch_max(now, Relaxed);
    LAST.fetch_add(1, Relaxed)
}
/// A copy that contradicts the row here (the same id with other contents or keys): no holder can take it.
pub(crate) fn conflict(e: &'static str) -> std::io::Error {
    std::io::Error::other(Conflict(e))
}
pub(crate) fn is_conflict(e: &std::io::Error) -> bool {
    e.get_ref().is_some_and(|inner| inner.is::<Conflict>())
}
#[derive(Debug)]
struct Conflict(&'static str);
impl std::fmt::Display for Conflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Conflict {}
pub(crate) fn now() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    #[cfg(test)]
    let now = now + CLOCK_SET.load(std::sync::atomic::Ordering::Relaxed);
    now
}
/// Test only: seconds the wall clock of every node in this process is set forward (negative: back).
#[cfg(test)]
pub(crate) static CLOCK_SET: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum CopyAck {
    Released,
    Stored,
}
/// What a member answers for a handed-over row it released on purpose (`forget_local`): it keeps no copy. Its text
/// is what members of every version send, so a handover tells it apart from a member that could not store the row.
pub(crate) const RELEASED_HERE: &str = "row intentionally released here";
impl CopyAck {
    pub fn require_stored(self) -> Result<()> {
        match self {
            Self::Stored => Ok(()),
            Self::Released => Err(err(RELEASED_HERE)),
        }
    }
}
pub(crate) struct Write {
    pub record: Record,
    pub columns: Option<crate::relation::Columns>,
    pub parity: bool,
    pub dependencies: Option<(Vec<u64>, Vec<u64>)>,
    pub reply: tokio::sync::oneshot::Sender<Result<CopyAck>>,
}

#[derive(Default)]
struct MergeEffects {
    queued: Option<(i64, Lane)>,
    event: Option<RowEvent>,
    inserted_blob: Option<tempfile::TempPath>,
    unlink: Option<i64>,
    /// The row stays in its table until `Target::collect`, at most so long.
    collect: Option<Duration>,
}

// Prior holders for a required repair, and replacement dependencies when they changed.
pub(crate) type RepairDelta<'a> =
    dyn Fn(i64, &str, Option<&[String]>, &str) -> (Option<Vec<u64>>, Option<Vec<u64>>) + 'a;

// How long a tombstone stays at least, and the shortest and longest wait after a member's return (seconds).
const TOMBSTONE: i64 = 24 * 60 * 60;
const RETURN_MIN: i64 = 60;
const RETURN_MAX: i64 = 12 * 60 * 60;
// A removed node may come back with its data dir, or hand over what it holds, this long after its removal; and
// every tombstone stays this long after a removal, which leaves what it handed over a day to reach its holders.
pub(crate) const MAY_RETURN: i64 = 23 * 60 * 60;
const REMOVAL_HOLD: i64 = 48 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    Repair = 0,
    Fresh = 1,
    Parked = 2,
}

pub(crate) struct ParityCompletion {
    pub slot: i64,
    pub deleted: Option<i64>,
    pub known: Option<Vec<u64>>,
    pub dependencies: Vec<u64>,
    pub missing: Vec<u64>,
    pub next: Option<Lane>,
}

pub(crate) const FOREGROUND_BATCH: usize = 512;

#[path = "both.rs"]
mod both;
use both::Both;
pub(crate) use both::{Cursor, owed, record};

/// Where a row belongs and what is noted about its copies, without its payload (`placements`).
pub(crate) struct Placed {
    pub slot: i64,
    pub record: Record,
    pub file: bool,
    pub dependencies: std::collections::BTreeSet<u64>,
    /// Holders still owed the row.
    pub due: Vec<u64>,
    pub lane: Option<Lane>,
}

/// What tests ask of the `Target` of a data dir, whichever store has the row. By dir: it stays over a restart.
#[cfg(test)]
pub(crate) mod testing {
    /// Whether tests set a node up as Oy does (`node::as_oy`): deletes are collected, the indexes of its schema, its
    /// ids and sizes, two copies in two zones. `MURM_TEST_PLAIN`: without all that.
    pub fn as_oy() -> bool {
        std::env::var("MURM_TEST_PLAIN").is_err()
    }
    use super::*;
    use std::sync::{Arc, Mutex};
    /// Whether a record is refused as by a failing disk; with true where it would be new, else where it would end a row.
    pub type Refuses = Arc<dyn Fn(&Record, bool) -> bool + Send + Sync>;
    pub static REFUSES: Mutex<BTreeMap<PathBuf, Refuses>> = Mutex::new(BTreeMap::new());
    /// When, where (below the dir that is traced), to which id, and what.
    pub type Step = (Instant, String, String, String);
    pub static TRACES: Mutex<BTreeMap<PathBuf, Vec<Step>>> = Mutex::new(BTreeMap::new());
    /// By the path of `stray.db`: how much of its WAL is on the disk for certain, and how many rows were changed before.
    static SYNCED: Mutex<BTreeMap<String, (u64, Option<u64>)>> = Mutex::new(BTreeMap::new());
    pub fn note_synced(db: &Connection, each: bool) {
        let path = db.path().unwrap().to_owned();
        let changed = |db: &Connection| -> u64 {
            db.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0))
                .unwrap() as u64
        };
        let mut all = SYNCED.lock().unwrap();
        let (safe, before) = all.entry(path.clone()).or_default();
        if !each && before.is_some_and(|before| changed(db) != before) {
            *safe = fs::metadata(format!("{path}-wal")).map_or(0, |m| m.len());
        }
        // Only what changes from here to the end of it.
        *before = each.then(|| changed(db));
    }
    /// What a power cut leaves of the WAL of `stray.db` at worst.
    pub fn safe(path: &std::path::Path) -> u64 {
        let all = SYNCED.lock().unwrap();
        all.get(path.to_str().unwrap()).map_or(0, |s| s.0)
    }
    pub fn trace(at: &std::path::Path, id: &str, what: impl FnOnce() -> String) {
        let mut traces = TRACES.lock().unwrap();
        if let Some((root, steps)) = traces.iter_mut().find(|(root, _)| at.starts_with(root)) {
            let at = at.strip_prefix(root).unwrap().display().to_string();
            steps.push((Instant::now(), at, id.into(), what()));
        }
    }
}

pub(crate) struct Target {
    pub draining: bool,
    pub single_member: bool,
    // Members reachable when last asked.
    present: std::collections::BTreeSet<u64>,
    // The wall clock at the last look at the members, with the monotonic clock then: a jump between them shows.
    clock: Option<(i64, std::time::Instant)>,
    // Lowest committed queue slot touched since the lane last woke.
    pub dirty: std::sync::Arc<[std::sync::atomic::AtomicI64; 2]>,
    pub tables: std::sync::Arc<BTreeMap<String, Relation>>,
    db: Connection,
    dir: PathBuf,
    events: Events,
    collected: std::cell::RefCell<Collected>,
    /// The rows of the table that lies in `append.db` (`open_append`).
    append: Option<Both>,
    /// Which deletions there may go (`expire_more`).
    append_expires: Option<i64>,
    /// Rows only come from there: no event says so.
    quiet: std::cell::Cell<bool>,
}
/// This many deleted rows are taken out at once, before their time: until then every read of the application steps over
/// them, and the writer waits while they leave (looked at after each batch, so a batch more may lie there). A commit for
/// some hundreds writes each page about as seldom as one for thousands.
const COLLECTED_MOST: usize = 256;
/// So many deletes within the time they are collected for take their rows out themselves: for one here and there a
/// second commit costs more than it saves.
const COLLECTED_FROM: usize = 4;
/// What `Config::collect_deletes` leaves in the tables.
struct Collected {
    /// Deleted rows still in their tables, by qualified id.
    ids: Vec<String>,
    /// When `Target::collect` takes them out.
    due: Option<Instant>,
    /// The last deletes, `from` at most, the oldest first.
    recent: std::collections::VecDeque<Instant>,
    /// `COLLECTED_FROM`.
    from: usize,
}
impl Default for Collected {
    fn default() -> Self {
        Self {
            ids: Vec::new(),
            due: None,
            recent: Default::default(),
            from: COLLECTED_FROM,
        }
    }
}
impl Collected {
    /// A row is deleted now: whether it stays for `Target::collect`.
    fn stays(&mut self, wait: Duration) -> bool {
        let now = Instant::now();
        let many = self.recent.len() >= self.from
            && self
                .recent
                .front()
                .is_none_or(|at| now.duration_since(*at) < wait);
        self.recent.push_back(now);
        if self.recent.len() > self.from {
            self.recent.pop_front();
        }
        many || !self.ids.is_empty()
    }
}
impl Target {
    #[cfg(test)]
    pub fn open(
        dir: PathBuf,
        config: &BTreeMap<String, crate::Table>,
        events: Events,
    ) -> Result<Self> {
        Self::open_collecting(dir, config, &BTreeMap::new(), events)
    }
    /// `open`, the deletes of the tables in `collected` collected (`Config::collect_deletes`).
    pub fn open_collecting(
        dir: PathBuf,
        config: &BTreeMap<String, crate::Table>,
        collected: &BTreeMap<String, Duration>,
        events: Events,
    ) -> Result<Self> {
        let mut db = Connection::open(dir.join("stray.db")).map_err(err)?;
        crate::node::stable_plans(&db)?;
        db.set_prepared_statement_cache_capacity(32 + config.len() * 8);
        // Acquire the writer lock before reading merge state. A TRUNCATE checkpoint
        // can hold that lock, and SQLite cannot wait on a deferred lock upgrade.
        db.set_transaction_behavior(rusqlite::TransactionBehavior::Immediate);
        db.execute_batch("PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA wal_autocheckpoint=0;
            PRAGMA journal_size_limit=67108864;
            PRAGMA busy_timeout=5000;
            CREATE TABLE IF NOT EXISTS records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER,written INTEGER NOT NULL DEFAULT 0,digest BLOB,has_nodes INTEGER NOT NULL DEFAULT 0);
            DROP INDEX IF EXISTS by_addr;
            CREATE INDEX IF NOT EXISTS by_deleted ON records(deleted) WHERE deleted IS NOT NULL;").map_err(err)?;
        db.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr)) WITHOUT ROWID;
            DROP INDEX IF EXISTS alias_addr;
            CREATE TABLE IF NOT EXISTS __murm_dependencies(peer INTEGER,slot INTEGER REFERENCES records(slot) ON DELETE CASCADE,PRIMARY KEY(peer,slot)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS dependency_slot ON __murm_dependencies(slot);
            CREATE TABLE IF NOT EXISTS __murm_home_due(peer INTEGER NOT NULL,slot INTEGER NOT NULL REFERENCES records(slot) ON DELETE CASCADE,PRIMARY KEY(peer,slot)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS home_due_slot ON __murm_home_due(slot);
            CREATE TABLE IF NOT EXISTS spread(slot INTEGER PRIMARY KEY REFERENCES records(slot) ON DELETE CASCADE,known_holders TEXT);
            CREATE TABLE IF NOT EXISTS __murm_repair_view(id INTEGER PRIMARY KEY, view BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS __murm_sweep(id INTEGER PRIMARY KEY, plan BLOB NOT NULL, scan INTEGER NOT NULL, slot INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS __murm_handover(id INTEGER PRIMARY KEY, slot INTEGER NOT NULL, failed INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS __murm_handover_left(slot INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS __murm_leave(id INTEGER PRIMARY KEY, slot INTEGER NOT NULL);
            -- Rows this node's application released (forget_local) while it handed over: kept until handed.
            CREATE TABLE IF NOT EXISTS __murm_release_wanted(id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS __murm_clock_jump(at INTEGER NOT NULL, jump INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS __murm_return_closed(peer INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(peer, at)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS __murm_contact(peer INTEGER PRIMARY KEY, last INTEGER NOT NULL, clear INTEGER NOT NULL, gone INTEGER);
            CREATE TABLE IF NOT EXISTS __murm_released(id TEXT PRIMARY KEY) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS __murm_rowid_tables(name TEXT PRIMARY KEY) WITHOUT ROWID;
            ").map_err(err)?;
        let tx = db.transaction().map_err(err)?;
        if !tx
            .prepare_cached("SELECT 1 FROM pragma_table_info('spread') WHERE name='known_holders'")
            .map_err(err)?
            .exists([])
            .map_err(err)?
        {
            tx.execute_batch("ALTER TABLE spread ADD COLUMN known_holders TEXT")
                .map_err(err)?;
        }
        if !tx
            .prepare("SELECT 1 FROM pragma_table_info('spread') WHERE name='lane'")
            .map_err(err)?
            .exists([])
            .map_err(err)?
        {
            tx.execute_batch("ALTER TABLE spread ADD COLUMN lane INTEGER NOT NULL DEFAULT 0")
                .map_err(err)?;
        }
        tx.execute_batch("CREATE INDEX IF NOT EXISTS spread_lane ON spread(lane,slot)")
            .map_err(err)?;
        let has_nodes: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('records') WHERE name='has_nodes')",
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        if !has_nodes {
            // Old writes without preferences used the qualified ID as their sole address.
            // A preferred name identical to that ID is indistinguishable in the old format.
            tx.execute_batch("ALTER TABLE records ADD COLUMN has_nodes INTEGER NOT NULL DEFAULT 0;
                UPDATE records SET has_nodes=1 WHERE addr<>id OR slot IN (SELECT slot FROM aliases)")
                .map_err(err)?;
        }
        let mut tables = BTreeMap::new();
        for (name, rule) in config {
            let crate::Table::Stray { schema, parity } = rule else {
                continue;
            };
            if ["records", "aliases", "spread"]
                .iter()
                .any(|s| name.eq_ignore_ascii_case(s))
                || name.to_lowercase().starts_with("__murm_")
            {
                return Err(err("reserved stray table name"));
            }
            let mut relation = Relation::init(&tx, name, schema.as_deref())?;
            // SQLite folds ASCII case in table names. Distinct Murmur names
            // sharing a physical table still need their qualified records.
            let unique_name = !config
                .keys()
                .any(|other| other != name && other.eq_ignore_ascii_case(name));
            relation.configure_storage(
                &tx,
                name,
                parity.is_none() && unique_name,
                collected.get(name).copied(),
            )?;
            relation.take_out_deleted(&tx, name)?;
            tables.insert(name.clone(), relation);
        }
        let version: u32 = tx
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(err)?;
        if version < 2 {
            Relation::scrub_legacy_tombs(&tx)?;
            tx.execute(
                "UPDATE records SET value='',blob=0,digest=NULL WHERE deleted IS NOT NULL",
                [],
            )
            .map_err(err)?;
            // Version zero still needs its address bindings upgraded against the saved roster.
            if version == 1 {
                tx.pragma_update(None, "user_version", 2).map_err(err)?;
            }
        }
        if version < 3 {
            // A deletion lives in records.deleted alone; nothing read the rows of the tomb tables, which a delete
            // wrote and expiry removed. Emptied here; the tables stay (matches() normalizes through them).
            Relation::empty_tombs(&tx)?;
            if version >= 1 {
                tx.pragma_update(None, "user_version", 3).map_err(err)?;
            }
        }
        tx.commit().map_err(err)?;
        let dir = dir.join("blobs");
        fs::create_dir_all(&dir)?;
        // A crash between a SQLite commit and unlink can leave an unreferenced file.
        for file in fs::read_dir(&dir)? {
            let file = file?;
            let name = file.file_name();
            if name.to_str().is_some_and(|n| n.starts_with("incoming")) {
                fs::remove_file(file.path())?;
            } else if let Some(slot) = name.to_str().and_then(|n| n.parse::<i64>().ok()) {
                let used: bool = db
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM records WHERE slot=? AND blob=1)",
                        [slot],
                        |r| r.get(0),
                    )
                    .map_err(err)?;
                if !used {
                    fs::remove_file(file.path())?;
                }
            }
        }
        Ok(Self {
            single_member: false,
            present: Default::default(),
            clock: None,
            dirty: std::sync::Arc::new([i64::MAX.into(), i64::MAX.into()]),
            draining: false,
            db,
            dir,
            tables: std::sync::Arc::new(tables),
            events,
            collected: Default::default(),
            append: None,
            append_expires: None,
            quiet: false.into(),
        })
    }
    // Bind round-27 names against this node's saved membership before a restart
    // refresh can replace it with a roster containing a new incarnation.
    pub fn bind_legacy_nodes(&mut self, roster: &crate::synchronized::Roster) -> Result<()> {
        let tx = self.db.transaction().map_err(err)?;
        if tx
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .map_err(err)?
            >= 1
        {
            return Ok(());
        }
        let addresses = tx
            .prepare_cached(
                "SELECT addr FROM records WHERE has_nodes UNION SELECT addr FROM aliases",
            )
            .map_err(err)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for address in addresses {
            let (table, name) = address
                .split_once('\0')
                .ok_or_else(|| err("invalid placement address"))?;
            // Unknown legacy preferences previously used hash placement. Keep them
            // unbound even if that name joins the mesh later.
            let binding = roster
                .named_id(name)
                .map_or_else(|| format!("unknown:{name}"), |id| id.to_string());
            let qualified = format!("{table}\0\0{binding}");
            tx.execute(
                "UPDATE records SET addr=?1 WHERE has_nodes AND addr=?2",
                params![qualified, address],
            )
            .map_err(err)?;
            tx.execute(
                "UPDATE aliases SET addr=?1 WHERE addr=?2",
                params![qualified, address],
            )
            .map_err(err)?;
        }
        tx.pragma_update(None, "user_version", 2).map_err(err)?;
        tx.commit().map_err(err)
    }

    pub fn reader(&self, path: &std::path::Path) -> Result<Self> {
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(err)?;
        Ok(Self {
            single_member: false,
            present: Default::default(),
            clock: None,
            dirty: self.dirty.clone(),
            draining: false,
            db,
            dir: self.dir.clone(),
            tables: self.tables.clone(),
            events: self.events.clone(),
            collected: Default::default(),
            append: match self.append_store() {
                Some(store) => Some(Both::new(store.clone())?),
                None => None,
            },
            append_expires: None,
            quiet: false.into(),
        })
    }
    /// How a query's workspace creates each stray table (`query::Workspace`).
    pub fn workspaces(&self) -> Result<BTreeMap<String, String>> {
        self.tables
            .iter()
            .map(|(name, relation)| {
                let columns = Relation::column_definitions(&self.db, name)?;
                let sql = format!("CREATE TABLE {}({columns});", relation.table);
                Ok((name.clone(), sql))
            })
            .collect()
    }
    fn aliases(&self, slot: i64) -> Result<Vec<String>> {
        self.db
            .prepare_cached("SELECT addr FROM aliases WHERE slot=? ORDER BY addr")
            .map_err(err)?
            .query_map([slot], |r| r.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)
    }
    fn node_addresses_old(&self, id: &str) -> Result<Option<Vec<String>>> {
        let binding = self
            .db
            .prepare_cached("SELECT slot,addr,has_nodes FROM records WHERE id=?")
            .map_err(err)?
            .query_row([id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })
            .optional()
            .map_err(err)?;
        let Some((slot, addr, has_nodes)) = binding else {
            return Ok(self.compact_written(id)?.map(|_| Vec::new()));
        };
        let mut addresses = Vec::new();
        if has_nodes {
            addresses.push(addr);
            addresses.extend(self.aliases(slot)?);
        }
        Ok(Some(addresses))
    }
    // Serve one repair page from a committed snapshot without taking the foreground
    // writer's mutex. Drop the read transaction before encoding or sending the reply.
    pub fn missing_records(&self, ids: &[(String, Option<i64>)]) -> Result<Vec<Record>> {
        let snapshot = self.db.unchecked_transaction().map_err(err)?;
        let rows = ids
            .iter()
            .map(|(id, deleted)| {
                self.lookup(id)?
                    .filter(|r| r.path.is_none() && r.deleted >= *deleted)
                    .ok_or_else(|| not_found("copy changed during repair"))
            })
            .collect::<Result<_>>()?;
        snapshot.commit().map_err(err)?;
        Ok(rows)
    }
    fn lookup_old(&self, id: &str) -> Result<Option<Record>> {
        let mut stmt = self
            .db
            .prepare_cached(
                "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,NULL FROM records WHERE id=?",
            )
            .map_err(err)?;
        let mut rows = stmt.query([id]).map_err(err)?;
        let Some(row) = rows.next().map_err(err)? else {
            let Some(written) = self.compact_written(id)? else {
                return Ok(None);
            };
            let (_, key, relation) = named(&self.tables, id).unwrap();
            return Ok(Some(Record {
                addr: id.into(),
                has_nodes: false,
                aliases: vec![],
                written,
                row: Row {
                    id: id.into(),
                    value: relation.value(&self.db, key, false)?,
                    blob: None,
                },
                digest: None,
                path: None,
                known_holders: None,
                deleted: None,
            }));
        };
        self.record(row, None).map(Some)
    }
    // Ordinary unnamed, file-free rows written by a sole member have no
    // records slot. Their negative SQLite rowid encodes the original timestamp.
    fn compact_written(&self, id: &str) -> Result<Option<i64>> {
        let Some((_, key, relation)) = named(&self.tables, id) else {
            return Ok(None);
        };
        if !relation.compact {
            return Ok(None);
        }
        self.db
            .prepare_cached(&format!(
                "SELECT _rowid_ FROM {} WHERE id=?1 AND _rowid_ < ?2",
                relation.table
            ))
            .map_err(err)?
            .query_row(params![key, i64::MIN / 2], |r| r.get::<_, i64>(0))
            .optional()
            .map(|stamp| stamp.map(|n| n - i64::MIN))
            .map_err(err)
    }
    fn index_compact_row(&self, id: &str, written: i64) -> Result<()> {
        self.db.prepare_cached("INSERT INTO records(id,addr,value,blob,written) VALUES(?1,?1,'',0,?2) ON CONFLICT(id) DO NOTHING")
            .map_err(err)?.execute(params![id,written]).map_err(err)?;
        Ok(())
    }
    pub fn compact_high_water(&self, table: &str) -> Result<Option<i64>> {
        let relation = &self.tables[table];
        self.db
            .prepare_cached(&format!(
                "SELECT max(_rowid_) FROM {} WHERE _rowid_ < ?1",
                relation.table
            ))
            .map_err(err)?
            .query_row([i64::MIN / 2], |r| r.get(0))
            .map_err(err)
    }

    pub fn index_compact_page(
        &self,
        table: &str,
        first: i64,
        through: i64,
        limit: usize,
    ) -> Result<Option<i64>> {
        let source = &self.tables[table].table;
        let tx = self.db.unchecked_transaction().map_err(err)?;
        let last:Option<i64> = tx.prepare_cached(&format!("SELECT max(slot) FROM
            (SELECT _rowid_ AS slot FROM {source} WHERE _rowid_ BETWEEN ?1 AND ?2 ORDER BY _rowid_ LIMIT ?3)"))
            .map_err(err)?.query_row(params![first,through,limit as i64], |r|r.get(0)).map_err(err)?;
        if let Some(last) = last {
            tx.prepare_cached(&format!("INSERT INTO records(id,addr,value,blob,written)
                SELECT ?1||id,?1||id,'',0,_rowid_-(-9223372036854775808) FROM {source}
                WHERE _rowid_ BETWEEN ?2 AND ?3 AND NOT EXISTS(SELECT 1 FROM records WHERE records.id=?1||{source}.id)"))
                .map_err(err)?.execute(params![format!("{table}\0"),first,last]).map_err(err)?;
        }
        tx.commit().map_err(err)?;
        Ok(last)
    }
    fn batch_page_old(
        &self,
        after_slot: i64,
        limit: usize,
        lane: Option<Lane>,
    ) -> Result<(Vec<(i64, Record)>, bool)> {
        let sql = if lane.is_some() {
            "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,known_holders, (SELECT json_group_array(addr ORDER BY addr) FROM aliases WHERE slot=records.slot) FROM spread CROSS JOIN records USING(slot) WHERE lane=?3 AND spread.slot>?1 ORDER BY spread.slot LIMIT ?2"
        } else {
            "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,NULL, (SELECT json_group_array(addr ORDER BY addr) FROM aliases WHERE slot=records.slot) FROM records WHERE slot>?1 AND ?3 IS NULL ORDER BY slot LIMIT ?2"
        };
        let mut q = self.db.prepare_cached(sql).map_err(err)?;
        let mut rows = q
            .query(params![after_slot, limit as i64, lane.map(|l| l as i64)])
            .map_err(err)?;
        let mut out = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next().map_err(err)? {
            let aliases: String = row.get(9).map_err(err)?;
            let record = self.record(row, Some(serde_json::from_str(&aliases).map_err(err)?))?;
            let size = record.wire_budget();
            if !out.is_empty() && bytes + size > 1 << 20 {
                return Ok((out, true));
            }
            bytes += size;
            out.push((row.get(0).map_err(err)?, record));
        }
        let more = out.len() == limit;
        Ok((out, more))
    }
    /// A page of rows for the full repair sweep: no payload is read.
    fn placements_old(&self, after: i64, through: i64, limit: usize) -> Result<Vec<Placed>> {
        let mut q = self
            .db
            .prepare_cached(
                "SELECT slot,id,addr,deleted,written,has_nodes,blob,
                (SELECT json_group_array(addr ORDER BY addr) FROM aliases WHERE slot=r.slot),
                (SELECT json_group_array(peer) FROM __murm_dependencies WHERE slot=r.slot),
                (SELECT json_group_array(peer) FROM __murm_home_due WHERE slot=r.slot),
                (SELECT lane FROM spread WHERE slot=r.slot)
                FROM records r WHERE slot>?1 AND slot<=?2 ORDER BY slot LIMIT ?3",
            )
            .map_err(err)?;
        let mut rows = q
            .query(params![after, through, limit as i64])
            .map_err(err)?;
        let mut out = Vec::new();
        let peers = |json: String| -> Result<Vec<u64>> {
            let peers: Vec<i64> = serde_json::from_str(&json).map_err(err)?;
            Ok(peers.into_iter().map(|p| p as u64).collect())
        };
        while let Some(r) = rows.next().map_err(err)? {
            let aliases: String = r.get(7).map_err(err)?;
            out.push(Placed {
                slot: r.get(0).map_err(err)?,
                record: Record {
                    path: None,
                    known_holders: None,
                    digest: None,
                    has_nodes: r.get(5).map_err(err)?,
                    addr: r.get(2).map_err(err)?,
                    aliases: serde_json::from_str(&aliases).map_err(err)?,
                    written: r.get(4).map_err(err)?,
                    row: Row {
                        id: r.get(1).map_err(err)?,
                        value: String::new(),
                        blob: None,
                    },
                    deleted: r.get(3).map_err(err)?,
                },
                file: r.get(6).map_err(err)?,
                dependencies: peers(r.get(8).map_err(err)?)?.into_iter().collect(),
                due: peers(r.get(9).map_err(err)?)?,
                lane: r
                    .get::<_, Option<i64>>(10)
                    .map_err(err)?
                    .map(|lane| match lane {
                        0 => Lane::Repair,
                        1 => Lane::Fresh,
                        _ => Lane::Parked,
                    }),
            });
        }
        Ok(out)
    }
    /// Queues these rows for a parity check with all their holders. One that is gone meanwhile is left out.
    fn queue_slots_old(&self, slots: &[i64]) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for slot in slots {
            tx.prepare_cached(
                "INSERT INTO spread(slot,known_holders) SELECT slot,'[]' FROM records WHERE slot=?
                ON CONFLICT(slot) DO UPDATE SET lane=CASE WHEN lane=2 THEN 0 ELSE lane END,
                known_holders=CASE WHEN lane<>1 THEN '[]' END",
            )
            .map_err(err)?
            .execute([slot])
            .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        if let Some(&first) = slots.iter().min() {
            self.dirty[Lane::Repair as usize]
                .fetch_min(first, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }
    pub fn repair_view(&self) -> Result<Option<Vec<u8>>> {
        self.db
            .query_row("SELECT view FROM __murm_repair_view WHERE id=1", [], |r| {
                r.get(0)
            })
            .optional()
            .map_err(err)
    }
    /// Rows waiting for a parity check or copy (`spread`).
    #[cfg(test)]
    fn spread_len_old(&self) -> Result<u64> {
        self.db
            .query_row("SELECT count(*) FROM spread", [], |r| r.get::<_, i64>(0))
            .map(|n| n as u64)
            .map_err(err)
    }
    pub fn pending_sweep(&self) -> Result<Option<Vec<u8>>> {
        self.db
            .query_row("SELECT plan FROM __murm_sweep WHERE id=1", [], |r| r.get(0))
            .optional()
            .map_err(err)
    }
    pub fn start_sweep(&self, bytes: &[u8]) -> Result<()> {
        self.db
            .execute(
                "INSERT OR IGNORE INTO __murm_sweep VALUES(1,?,0,0)",
                [bytes],
            )
            .map_err(err)?;
        Ok(())
    }
    pub fn sweep_cursor(&self) -> Result<(usize, i64)> {
        self.db
            .query_row("SELECT scan,slot FROM __murm_sweep WHERE id=1", [], |r| {
                Ok((r.get::<_, u32>(0)? as usize, r.get(1)?))
            })
            .map_err(err)
    }
    pub fn advance_scan(&self) -> Result<()> {
        self.db
            .execute("UPDATE __murm_sweep SET scan=scan+1,slot=0", [])
            .map_err(err)?;
        Ok(())
    }
    /// Forget the saved repair view and any sweep under way: the next sweep is a full one.
    pub fn forget_repair_state(&self) -> Result<()> {
        self.db
            .execute_batch("DELETE FROM __murm_repair_view; DELETE FROM __murm_sweep;")
            .map_err(err)
    }
    pub fn save_repair_view(&self, bytes: &[u8]) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        tx.execute("REPLACE INTO __murm_repair_view VALUES(1,?)", [bytes])
            .map_err(err)?;
        tx.execute("DELETE FROM __murm_sweep", []).map_err(err)?;
        tx.commit().map_err(err)
    }
    fn record(&self, r: &rusqlite::Row<'_>, aliases: Option<Vec<String>>) -> Result<Record> {
        let slot: i64 = r.get(0).map_err(err)?;
        let path = r
            .get::<_, bool>(4)
            .map_err(err)?
            .then(|| self.dir.join(slot.to_string()));
        let id: String = r.get(1).map_err(err)?;
        let deleted: Option<i64> = r.get(5).map_err(err)?;
        let known: Option<String> = r.get(8).map_err(err)?;
        let value = match named(&self.tables, &id) {
            _ if deleted.is_some() => String::new(),
            Some((_, key, table)) => table.value(&self.db, key, false)?,
            None => r.get(3).map_err(err)?,
        };
        Ok(Record {
            known_holders: known
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(err)?,
            path,
            digest: None,
            has_nodes: r.get(7).map_err(err)?,
            aliases: if let Some(aliases) = aliases {
                aliases
            } else if r.get(7).map_err(err)? {
                self.aliases(slot)?
            } else {
                Vec::new()
            },
            addr: r.get(2).map_err(err)?,
            row: Row {
                id,
                value,
                blob: None,
            },
            written: r.get(6).map_err(err)?,
            deleted,
        })
    }
    pub fn open_file(&self, id: &str) -> Result<fs::File> {
        let slot: Option<i64> = self
            .db
            .prepare_cached("SELECT slot FROM records WHERE id=? AND deleted IS NULL AND blob=1")
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .optional()
            .map_err(err)?;
        let slot = slot.ok_or_else(|| not_found("file not found"))?;
        fs::File::open(self.dir.join(slot.to_string()))
    }
    // Membership maintenance only queues affected rows. The parity worker owns
    // replication and discards a temporary holder only after delivery.
    pub fn last_slot(&self) -> Result<i64> {
        self.db
            .prepare_cached("SELECT coalesce(max(slot),0) FROM records")
            .map_err(err)?
            .query_row([], |r| r.get(0))
            .map_err(err)
    }
    fn queue_repair_old(
        &mut self,
        peer: Option<u64>,
        after: i64,
        through: i64,
        limit: usize,
        delta: &RepairDelta<'_>,
        audit: bool,
    ) -> Result<Option<i64>> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        let select = match peer {
            Some(_) => {
                "SELECT slot FROM __murm_dependencies WHERE peer=?1 AND slot>?2 AND slot<=?3 ORDER BY slot LIMIT ?4"
            }
            None => "SELECT slot FROM records WHERE slot>?2 AND slot<=?3 ORDER BY slot LIMIT ?4",
        };
        let slots = tx
            .prepare_cached(select)
            .map_err(err)?
            .query_map(
                params![peer.map(|id| id as i64), after, through, limit as i64],
                |r| r.get::<_, i64>(0),
            )
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for slot in &slots {
            // A parked row may have been written under an intermediate live
            // view, even if the before/after placements are identical.
            tx.prepare_cached(
                "UPDATE spread SET lane=0,known_holders='[]' WHERE slot=? AND lane=2",
            )
            .map_err(err)?
            .execute([slot])
            .map_err(err)?;
            let (id, addr, has_nodes): (String, String, bool) = tx
                .prepare_cached("SELECT id,addr,has_nodes FROM records WHERE slot=?")
                .map_err(err)?
                .query_row([slot], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(err)?;
            let aliases = has_nodes.then(|| self.aliases(*slot)).transpose()?;
            let (mut known, deps) = delta(
                *slot,
                &addr,
                aliases.as_deref(),
                id.split_once('\0').map_or(id.as_str(), |(_, id)| id),
            );
            if audit {
                let saved = tx
                    .prepare_cached("SELECT peer FROM __murm_dependencies WHERE slot=?")
                    .map_err(err)?
                    .query_map([slot], |r| r.get::<_, i64>(0).map(|id| id as u64))
                    .map_err(err)?
                    .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()
                    .map_err(err)?;
                if known.as_ref().is_some_and(|expected| {
                    expected
                        .iter()
                        .copied()
                        .collect::<std::collections::BTreeSet<_>>()
                        == saved
                        && deps
                            .as_ref()
                            .is_some_and(|deps| deps.iter().all(|p| saved.contains(p)))
                }) {
                    continue;
                }
                known = Some(Vec::new());
            }
            if let Some(deps) = deps {
                self.dependencies(*slot, &deps)?;
            }
            if let Some(known) = known {
                // Overlapping deltas must check all holders. A pending full repair (NULL) wins.
                tx.prepare_cached("INSERT INTO spread(slot,known_holders) VALUES(?1,?2)
                        ON CONFLICT(slot) DO UPDATE SET lane=CASE WHEN lane=2 THEN 0 ELSE lane END, known_holders=CASE WHEN known_holders IS NOT NULL THEN '[]' END")
                        .map_err(err)?.execute(params![slot, serde_json::to_string(&known).map_err(err)?]).map_err(err)?;
            }
        }
        let last = slots.last().copied();
        if let Some(slot) = last {
            tx.execute("UPDATE __murm_sweep SET slot=? WHERE id=1", [slot])
                .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        if let Some(&first) = slots.first() {
            self.dirty[Lane::Repair as usize]
                .fetch_min(first, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(last)
    }
    fn dependencies(&self, slot: i64, peers: &[u64]) -> Result<()> {
        self.db
            .prepare_cached("DELETE FROM __murm_dependencies WHERE slot=?")
            .map_err(err)?
            .execute([slot])
            .map_err(err)?;
        self.add_dependencies(slot, peers)
    }
    fn add_dependencies(&self, slot: i64, peers: &[u64]) -> Result<()> {
        let mut insert = self
            .db
            .prepare_cached("INSERT OR IGNORE INTO __murm_dependencies(peer,slot) VALUES(?,?)")
            .map_err(err)?;
        for peer in peers {
            insert.execute(params![*peer as i64, slot]).map_err(err)?;
        }
        Ok(())
    }
    fn remember_homes(&self, slot: i64, missing: &[u64]) -> Result<()> {
        for &peer in missing {
            self.db
                .prepare_cached("INSERT OR IGNORE INTO __murm_home_due(peer,slot) VALUES(?,?)")
                .map_err(err)?
                .execute(params![peer as i64, slot])
                .map_err(err)?;
        }
        Ok(())
    }

    // Level-triggered, including after restart: a return notification is only
    // a hint. Seek once per waiting peer, not once per offline record. Transfer
    // a bounded page to durable repair before consuming its home obligations.
    fn wake_homes_old(&self, ready: impl Fn(u64) -> bool, limit: usize) -> Result<usize> {
        let mut peer: Option<i64> = self
            .db
            .prepare_cached("SELECT min(peer) FROM __murm_home_due")
            .map_err(err)?
            .query_row([], |r| r.get(0))
            .map_err(err)?;
        while let Some(id) = peer {
            if ready(id as u64) {
                let tx = self.db.unchecked_transaction().map_err(err)?;
                let slots = tx
                    .prepare_cached(
                        "SELECT slot FROM __murm_home_due WHERE peer=? ORDER BY slot LIMIT ?",
                    )
                    .map_err(err)?
                    .query_map(params![id, limit as i64], |r| r.get::<_, i64>(0))
                    .map_err(err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(err)?;
                for slot in &slots {
                    tx.prepare_cached("INSERT INTO spread(slot,lane,known_holders) VALUES(?,0,'[]')
                        ON CONFLICT(slot) DO UPDATE SET lane=CASE WHEN lane=1 THEN 1 ELSE 0 END, known_holders=CASE WHEN lane<>1 THEN '[]' END")
                        .map_err(err)?.execute([slot]).map_err(err)?;
                    tx.prepare_cached("DELETE FROM __murm_home_due WHERE peer=? AND slot=?")
                        .map_err(err)?
                        .execute(params![id, slot])
                        .map_err(err)?;
                }
                tx.commit().map_err(err)?;
                if let Some(first) = slots.first() {
                    self.dirty[Lane::Repair as usize]
                        .fetch_min(*first, std::sync::atomic::Ordering::Relaxed);
                }
                return Ok(slots.len());
            }
            peer = self
                .db
                .prepare_cached("SELECT min(peer) FROM __murm_home_due WHERE peer>?")
                .map_err(err)?
                .query_row([id], |r| r.get(0))
                .map_err(err)?;
        }
        Ok(0)
    }
    fn clear_copy_work_old(&self) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        tx.execute("DELETE FROM __murm_home_due", []).map_err(err)?;
        tx.prepare_cached("DELETE FROM spread")
            .map_err(err)?
            .execute([])
            .map_err(err)?;
        tx.prepare_cached("DELETE FROM __murm_dependencies")
            .map_err(err)?
            .execute([])
            .map_err(err)?;
        tx.commit().map_err(err)
    }
    fn pending_slots_old(&self, slots: &[i64], lane: Lane) -> Result<Vec<(i64, Record)>> {
        let mut q=self.db.prepare_cached("SELECT slot,id,addr,value,blob,deleted,written,has_nodes,known_holders FROM spread JOIN records USING(slot) WHERE spread.slot=? AND lane=?").map_err(err)?;
        let mut rows = Vec::new();
        for &slot in slots {
            let mut found = q.query(params![slot, lane as i64]).map_err(err)?;
            if let Some(row) = found.next().map_err(err)? {
                rows.push((slot, self.record(row, None)?));
            }
        }
        Ok(rows)
    }
    fn complete_parity_old(
        &self,
        lane: Lane,
        records: impl Iterator<Item = ParityCompletion>,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        let mut stale = false;
        for ParityCompletion {
            slot,
            deleted,
            known,
            dependencies,
            missing,
            next,
        } in records
        {
            let known = known
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(err)?;
            // A newer tombstone or a full sweep queued during delivery still needs its turn.
            let sql = if next.is_some() {
                "UPDATE spread SET lane=?5,known_holders='[]' WHERE slot=?1 AND known_holders IS ?3 AND lane=?4
                 AND EXISTS(SELECT 1 FROM records WHERE slot=?1 AND deleted IS ?2)"
            } else {
                "DELETE FROM spread WHERE slot=?1 AND known_holders IS ?3 AND lane=?4 AND ?5 IS NULL
                 AND EXISTS(SELECT 1 FROM records WHERE slot=?1 AND deleted IS ?2)"
            };
            let changed = tx
                .prepare_cached(sql)
                .map_err(err)?
                .execute(params![
                    slot,
                    deleted,
                    known,
                    lane as i64,
                    next.map(|l| l as i64)
                ])
                .map_err(err)?;
            if changed != 0 {
                self.dependencies(slot, &dependencies)?;
                tx.prepare_cached("DELETE FROM __murm_home_due WHERE slot=?")
                    .map_err(err)?
                    .execute([slot])
                    .map_err(err)?;
                self.remember_homes(slot, &missing)?;
            } else {
                stale = true;
            }
        }
        tx.commit().map_err(err)?;
        if stale {
            return Err(err("parity work changed during copy"));
        }
        Ok(())
    }
    fn copy_status_old(&self, id: &str, deleted: Option<i64>) -> Result<Option<CopyAck>> {
        let stored = self
            .db
            .prepare_cached("SELECT 1 FROM records WHERE id=?1 AND (?2 IS NULL OR deleted>=?2)")
            .map_err(err)?
            .exists(params![id, deleted])
            .map_err(err)?;
        if stored || (deleted.is_none() && self.compact_written(id)?.is_some()) {
            Ok(Some(CopyAck::Stored))
        } else if deleted.is_none() && self.released(id)? {
            Ok(Some(CopyAck::Released))
        } else {
            Ok(None)
        }
    }
    /// Whether this node's application released the row while it handed over (`forget_local`, noted).
    pub fn release_wanted(&self, id: &str) -> Result<bool> {
        self.db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM __murm_release_wanted WHERE id=?)")
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .map_err(err)
    }
    pub fn released(&self, id: &str) -> Result<bool> {
        self.db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM __murm_released WHERE id=?)")
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .map_err(err)
    }
    /// Probe: whether each commit here is on the disk when it returns (`append::Stray`).
    pub fn synced(&self, each: bool) -> Result<()> {
        self.db
            .pragma_update(None, "synchronous", if each { "FULL" } else { "NORMAL" })
            .map_err(err)?;
        #[cfg(test)]
        testing::note_synced(&self.db, each);
        Ok(())
    }
    pub fn write_batch(&self, batch: Vec<Write>) {
        self.write_available(batch, || None)
    }

    pub fn foreground_batch(&self, batch: Vec<Write>, next: impl FnMut() -> Option<Write>) {
        self.write_available(batch, next);
    }

    /// `write_available` for the rows of `stray.db`.
    fn write_old(&self, mut batch: Vec<Write>, mut next: impl FnMut() -> Option<Write>) {
        let _subscriptions = self.events.writing();
        let mut results = Vec::with_capacity(batch.len());
        let moves_files = batch.iter().any(|w| w.record.path.is_some());
        let mut try_commit = |isolate_rows: bool| -> Result<bool> {
            results.clear();
            let mut tx = self.db.unchecked_transaction().map_err(err)?;
            let compact_batch = !isolate_rows
                && self.single_member
                && batch
                    .iter()
                    .all(|w| w.parity && self.compact_relation(&w.record).is_some());
            let mut compact = if compact_batch {
                Some(self.empty_metadata()?)
            } else {
                None
            };
            let mut index = 0;
            while index < batch.len() {
                let write = &batch[index];
                let mut effects = MergeEffects::default();
                let result = (|| {
                    let save = isolate_rows
                        .then(|| tx.savepoint())
                        .transpose()
                        .map_err(err)?;
                    let ack = self.merge(write, &mut effects, compact)?;
                    if let Some(save) = save {
                        save.commit().map_err(err)?;
                    }
                    Ok((ack, effects))
                })();
                if self.db.is_autocommit() {
                    if !isolate_rows {
                        return Ok(false);
                    }
                    return Err(err("SQLite rolled back the stray batch"));
                }
                if !isolate_rows && result.is_err() {
                    tx.rollback().map_err(err)?;
                    return Ok(false);
                }
                results.push(result);
                index += 1;
                if index == batch.len() && !isolate_rows {
                    // Include callers that arrived during this transaction.
                    // Never wait to fill a batch or delay a solitary commit.
                    while batch.len() < FOREGROUND_BATCH {
                        let Some(write) = next() else { break };
                        if compact.is_some()
                            && (!write.parity || self.compact_relation(&write.record).is_none())
                        {
                            compact = None;
                        }
                        let moves_file = write.record.path.is_some();
                        batch.push(write);
                        if moves_file {
                            // No file has moved yet. Replay with row savepoints.
                            tx.rollback().map_err(err)?;
                            return Ok(false);
                        }
                    }
                }
            }
            tx.commit().map_err(err)?;
            Ok(true)
        };
        // Row-only work can be replayed after rollback. A file merge can move
        // its source, so give those batches per-row savepoints on the first pass.
        let commit = try_commit(moves_files).and_then(|committed| {
            if committed {
                Ok(())
            } else {
                try_commit(true).map(|_| ())
            }
        });
        let mut results = results.into_iter();
        for write in batch {
            let result = match &commit {
                Err(e) => Err(err(e)),
                Ok(()) => results.next().unwrap().and_then(|(ack, effects)| {
                    if let Some(wait) = effects.collect {
                        self.collect_later(write.record.row.id.clone(), wait);
                    }
                    self.publish_merge(ack, effects)
                }),
            };
            #[cfg(test)]
            self.trace_write("stray.db", &write, &result);
            let _ = write.reply.send(result);
        }
    }
    fn collect_later(&self, id: String, wait: Duration) {
        let mut collected = self.collected.borrow_mut();
        collected.ids.push(id);
        let at = if collected.ids.len() < COLLECTED_MOST {
            Instant::now() + wait
        } else {
            Instant::now()
        };
        collected.due = Some(collected.due.map_or(at, |due| due.min(at)));
    }
    /// As if the process ended here: what waits to leave the tables lies there at the next start.
    #[cfg(test)]
    pub(crate) fn forget_collected(&self) {
        let mut collected = self.collected.borrow_mut();
        (collected.ids, collected.due) = (Vec::new(), None);
    }
    /// When `collect` is due; none while nothing waits for it.
    pub fn collect_due(&self) -> Option<Instant> {
        self.collected.borrow().due
    }
    /// Takes the rows deleted since the last time out of their tables, in one commit. They are deleted since their own
    /// (`records.deleted`): if this one fails, or the node ends before it, the next start does it.
    pub fn collect(&self) -> Result<()> {
        let mut ids = {
            let mut collected = self.collected.borrow_mut();
            collected.due = None;
            std::mem::take(&mut collected.ids)
        };
        if ids.is_empty() {
            return Ok(());
        }
        // Neighbours in the table and its index one after the other.
        ids.sort_unstable();
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for id in &ids {
            // Its tombstone may be gone and the row here once more meanwhile: that one stays.
            if let Some((table, key, relation)) = named(&self.tables, id) {
                tx.prepare_cached(&format!(
                    "DELETE FROM {} WHERE id=? AND NOT {}",
                    relation.table,
                    relation.live(table)
                ))
                .map_err(err)?
                .execute([key])
                .map_err(err)?;
            }
        }
        tx.commit().map_err(err)
    }
    fn publish_merge(&self, ack: CopyAck, effects: MergeEffects) -> Result<CopyAck> {
        if let Some((slot, lane)) = effects.queued {
            self.dirty[lane as usize].fetch_min(slot, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(mut path) = effects.inserted_blob {
            path.disable_cleanup(true);
        }
        if let Some(event) = effects.event.filter(|_| !self.quiet.get()) {
            self.events.send(event);
        }
        if let Some(slot) = effects.unlink {
            fs::remove_file(self.dir.join(slot.to_string()))?;
        }
        Ok(ack)
    }
    fn compact_relation<'a, 'b>(
        &'a self,
        r: &'b Record,
    ) -> Option<(&'b str, &'b str, &'a Relation)> {
        if r.has_nodes
            || !r.aliases.is_empty()
            || r.addr != r.row.id
            || r.path.is_some()
            || r.deleted.is_some()
            || !(0..i64::MAX / 2).contains(&r.written)
            || r.row.blob.is_some()
        {
            return None;
        }
        named(&self.tables, &r.row.id).filter(|(_, _, t)| t.compact_inserts)
    }

    fn empty_metadata(&self) -> Result<bool> {
        self.db.prepare_cached("SELECT NOT EXISTS(SELECT 1 FROM records) AND NOT EXISTS(SELECT 1 FROM __murm_released)")
            .map_err(err)?.query_row([],|r|r.get(0)).map_err(err)
    }

    fn insert_compact(
        &self,
        r: &Record,
        key: &str,
        relation: &Relation,
        optimistic: bool,
        columns: Option<&crate::relation::Columns>,
    ) -> Result<bool> {
        let mode = if optimistic {
            crate::relation::InsertMode::New(i64::MIN + r.written)
        } else {
            crate::relation::InsertMode::Checked {
                written: r.written,
                qualified: &r.row.id,
            }
        };
        let changes = match columns {
            Some(columns) => relation.insert_columns(&self.db, key, columns, false, mode)?,
            None => relation.insert_row(&self.db, key, &r.row.value, false, mode)?,
        };
        Ok(changes != 0)
    }

    /// Called by each commit, of either store.
    #[cfg(test)]
    pub(crate) fn set_commit_hook<F>(&mut self, hook: Option<F>)
    where
        F: FnMut() -> bool + Send + 'static,
    {
        let hook = hook.map(|hook| std::sync::Arc::new(std::sync::Mutex::new(hook)));
        let one = |hook: &std::sync::Arc<std::sync::Mutex<F>>| {
            let hook = hook.clone();
            move || (hook.lock().unwrap())()
        };
        self.db.commit_hook(hook.as_ref().map(one)).unwrap();
        if let Some(append) = self.append_store() {
            append.set_commit_hook(hook.as_ref().map(one));
        }
    }

    #[cfg(test)]
    pub(crate) fn clear_commit_hook(&mut self) {
        self.set_commit_hook(None::<fn() -> bool>);
    }
    /// From now on what `refuses` says is not stored (`testing::Refuses`).
    #[cfg(test)]
    pub(crate) fn refuse(&self, refuses: Option<testing::Refuses>) {
        let mut all = testing::REFUSES.lock().unwrap();
        match refuses {
            Some(f) => drop(all.insert(self.dir.clone(), f)),
            None => drop(all.remove(&self.dir)),
        }
    }
    #[cfg(test)]
    fn refused(&self, r: &Record, new: bool) -> Result<()> {
        let refuses = testing::REFUSES.lock().unwrap().get(&self.dir).cloned();
        match refuses {
            Some(f) if f(r, new) => Err(err("disk I/O error")),
            _ => Ok(()),
        }
    }
    /// As if this node had released it some time ago.
    #[cfg(test)]
    pub(crate) fn note_released(&self, id: &str) {
        self.db
            .execute("INSERT INTO __murm_released VALUES(?)", [id])
            .unwrap();
    }
    #[cfg(test)]
    fn trace_write(&self, store: &str, write: &Write, answer: &Result<CopyAck>) {
        let r = &write.record;
        testing::trace(&self.dir, &r.row.id, || {
            let kind = r
                .deleted
                .map_or("row".into(), |at| format!("deletion of {at}"));
            let homes = (r.has_nodes).then(|| [vec![r.addr.clone()], r.aliases.clone()].concat());
            let owed = &write.dependencies;
            format!(
                "{store}: {kind} for {homes:?}, parity {}, owed {owed:?}: {answer:?}",
                write.parity
            )
        });
    }

    fn merge(
        &self,
        write: &Write,
        effects: &mut MergeEffects,
        compact: Option<bool>,
    ) -> Result<CopyAck> {
        let r = &write.record;
        if r.row.blob.is_some() {
            return Err(err("inline files are unsupported"));
        }
        self.not_appended(&r.row.id)?;
        let named = named(&self.tables, &r.row.id);
        if let Some(unchecked) = compact {
            let (table, key, relation) = named.unwrap();
            if !self.insert_compact(r, key, relation, unchecked, write.columns.as_ref())? {
                return Err(err("retry checked insert"));
            }
            effects.event = self.insert_event(table, key, relation)?;
            return Ok(CopyAck::Stored);
        }
        if r.deleted.is_none() && self.released(&r.row.id)? {
            return Ok(CopyAck::Released);
        }
        let file = r.path.as_ref().filter(|_| r.deleted.is_none());
        let has_blob = file.is_some();
        let tx = &self.db;
        let old = tx
            .prepare_cached(
                "SELECT slot,addr,value,blob,deleted,digest,has_nodes FROM records WHERE id=?",
            )
            .map_err(err)?
            .query_row([&r.row.id], |s| {
                Ok((
                    s.get::<_, i64>(0)?,
                    s.get::<_, String>(1)?,
                    s.get::<_, String>(2)?,
                    s.get::<_, bool>(3)?,
                    s.get::<_, Option<i64>>(4)?,
                    s.get::<_, Option<Vec<u8>>>(5)?,
                    s.get::<_, bool>(6)?,
                ))
            })
            .optional()
            .map_err(err)?;
        if old.is_none()
            && let Some(written) = self.compact_written(&r.row.id)?
        {
            if r.deleted.is_none() {
                let (_, key, relation) = named.unwrap();
                if r.has_nodes
                    || !r.aliases.is_empty()
                    || r.addr != r.row.id
                    || has_blob
                    || !relation.matches(tx, key, &r.row.value)?
                {
                    return Err(conflict("immutable row ID conflict"));
                }
                if self.single_member {
                    return Ok(CopyAck::Stored);
                }
            }
            self.index_compact_row(&r.row.id, written)?;
            return self.merge(write, effects, None);
        }
        // The speculative batch has already rolled back on any conflict.
        // An incoming timestamp can collide after restart or handoff. Keep its
        // exact value in a normal metadata record in that exceptional case.
        if old.is_none()
            && self.single_member
            && write.parity
            && let Some((table, key, relation)) = self.compact_relation(r)
            && !tx
                .prepare_cached(&format!(
                    "SELECT 1 FROM {} WHERE _rowid_=? OR id=?",
                    relation.table
                ))
                .map_err(err)?
                .exists(params![i64::MIN + r.written, key])
                .map_err(err)?
        {
            if !self.insert_compact(r, key, relation, true, write.columns.as_ref())? {
                return Err(err("stray insert ignored"));
            }
            effects.event = self.insert_event(table, key, relation)?;
            return Ok(CopyAck::Stored);
        }
        let existing = old.is_some();
        let inserted = old.is_none() && r.deleted.is_none();
        let slot = if let Some((slot, addr, value, blob, deleted, digest, has_nodes)) = old {
            if self.aliases(slot)? != r.aliases {
                return Err(conflict("row ID belongs to other keys"));
            }
            if addr != r.addr || has_nodes != r.has_nodes {
                return Err(conflict("row ID belongs to another address"));
            }
            if let Some(at) = r.deleted {
                #[cfg(test)]
                self.refused(r, false)?;
                if deleted.is_none()
                    && let Some((table, key, relation)) = named
                {
                    effects.collect = relation
                        .collected
                        .filter(|wait| self.collected.borrow_mut().stays(*wait));
                    if effects.collect.is_none() {
                        relation.remove(tx, key, false)?;
                    }
                    effects.event = Some(deletion(table, key));
                }
                tx.prepare_cached("UPDATE records SET value='',blob=0,digest=NULL,deleted=max(coalesce(deleted,?1),?1) WHERE slot=?2").map_err(err)?.execute(params![at,slot]).map_err(err)?;
                if blob {
                    effects.unlink = Some(slot)
                }
            } else if write.parity && deleted.is_some() {
                return Err(err("row ID already deleted"));
            } else if deleted.is_none()
                && (!match named {
                    Some((_, key, t)) => t.matches(tx, key, &r.row.value)?,
                    None => value == r.row.value,
                } || blob != has_blob
                    || (blob && digest != r.digest))
            {
                return Err(conflict("immutable row ID conflict"));
            }
            slot
        } else {
            #[cfg(test)]
            self.refused(r, true)?;
            tx.prepare_cached(
                "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES (?,?,?,?,?,?,?,?)").map_err(err)?.execute(
                params![
                    r.row.id,
                    r.addr,
                    if named.is_some() || r.deleted.is_some() { "" } else { &r.row.value },
                    has_blob,
                    r.deleted,
                    r.written, file.and(r.digest.as_ref()), r.has_nodes
                ],
            )
            .map_err(err)?;
            let slot = tx.last_insert_rowid();
            if let Some((_, key, relation)) = named {
                if r.deleted.is_some() {
                    // A deletion lives in records.deleted: no application row.
                } else if let Some(columns) = &write.columns {
                    relation.insert_columns(
                        tx,
                        key,
                        columns,
                        false,
                        crate::relation::InsertMode::Ordinary,
                    )?;
                } else {
                    relation.insert(tx, key, &r.row.value, false)?;
                }
            }
            for addr in &r.aliases {
                tx.prepare_cached("INSERT INTO aliases VALUES(?,?)")
                    .map_err(err)?
                    .execute(params![slot, addr])
                    .map_err(err)?;
            }
            if let Some(source) = file {
                let path = self.dir.join(slot.to_string());
                fs::rename(source, &path)?;
                effects.inserted_blob = Some(tempfile::TempPath::try_from_path(path)?);
            }
            slot
        };
        if !self.single_member
            && let Some((peers, missing)) = &write.dependencies
        {
            if existing {
                self.dependencies(slot, peers)?;
            } else {
                self.add_dependencies(slot, peers)?;
            }
            self.remember_homes(slot, missing)?;
        }
        if write.parity && !self.single_member {
            let lane = if write.dependencies.is_none() {
                Lane::Fresh
            } else {
                Lane::Repair
            };
            tx.prepare_cached("INSERT INTO spread(slot,lane) VALUES(?,?)
                ON CONFLICT(slot) DO UPDATE SET lane=CASE WHEN spread.lane=1 THEN 1 ELSE excluded.lane END,known_holders=NULL")
                .map_err(err)?.execute(params![slot,lane as i64]).map_err(err)?;
            // New slots increase monotonically. Only requeues can precede a reader's tail.
            if existing {
                effects.queued = Some((slot, lane));
            }
        }
        if inserted && let Some((table, key, relation)) = named {
            effects.event = self.insert_event(table, key, relation)?;
        }
        Ok(CopyAck::Stored)
    }
    fn insert_event(
        &self,
        table: &str,
        key: &str,
        relation: &Relation,
    ) -> Result<Option<RowEvent>> {
        if !self.events.listening(table) {
            return Ok(None);
        }
        Ok(Some(RowEvent {
            table: table.into(),
            id: key.into(),
            kind: RowEventKind::Inserted,
            columns: relation.columns(&self.db, key)?,
        }))
    }
    pub fn discard(&mut self, id: &str, deleted: Option<i64>, release: bool) -> Result<()> {
        self.discard_version(id, deleted, release, None)
    }
    pub fn discard_after_copy(&mut self, slot: i64, lane: Lane, record: &Record) -> Result<()> {
        self.discard_version(
            &record.row.id,
            record.deleted,
            false,
            Some((slot, lane, record.known_holders.clone())),
        )
    }
    fn discard_old(
        &self,
        id: &str,
        deleted: Option<i64>,
        release: bool,
        expected: Option<(i64, Lane, Option<Vec<u64>>)>,
    ) -> Result<()> {
        let expected = match expected {
            Some((slot, lane, known)) => {
                let known = known.as_ref().map(serde_json::to_string).transpose();
                Some((slot, lane, known.map_err(err)?))
            }
            None => None,
        };
        let tx = self.db.unchecked_transaction().map_err(err)?;
        if let Some((slot,lane,known)) = expected
            && !tx.prepare_cached("SELECT 1 FROM spread JOIN records USING(slot) WHERE slot=? AND lane=? AND known_holders IS ? AND id=? AND deleted IS ?").map_err(err)?.exists(params![slot,lane as i64,known,id,deleted]).map_err(err)? {
            return Err(err("copy version changed before discard"));
        }
        if release {
            if tx.prepare_cached("SELECT 1 FROM records WHERE id=? AND deleted IS NULL AND
                (EXISTS(SELECT 1 FROM spread WHERE slot=records.slot) OR EXISTS(SELECT 1 FROM __murm_home_due WHERE slot=records.slot))")
                .map_err(err)?.exists([id]).map_err(err)?{
                return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,"home delivery pending"));
            }
            // A node that hands over what it holds may hold the only copy: nothing is let go before it is handed
            // over.
            if self.draining {
                let cursor = handed_until(&tx)?;
                if tx.prepare_cached("SELECT 1 FROM records WHERE id=? AND (slot>? OR slot IN (SELECT slot FROM __murm_handover_left))")
                    .map_err(err)?.exists(params![id, cursor]).map_err(err)? {
                    return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "handover pending"));
                }
            }
            tx.prepare_cached("INSERT OR IGNORE INTO __murm_released VALUES(?)")
                .map_err(err)?
                .execute([id])
                .map_err(err)?;
        }
        let removed: Option<(i64, bool)> = tx
            .prepare_cached("DELETE FROM records WHERE id=?1 AND deleted IS ?2 RETURNING slot,blob")
            .map_err(err)?
            .query_row(params![id, deleted], |s| Ok((s.get(0)?, s.get(1)?)))
            .optional()
            .map_err(err)?;
        let mut event = None;
        if (removed.is_some() || (deleted.is_none() && self.compact_written(id)?.is_some()))
            && let Some((table, key, relation)) = named(&self.tables, id)
        {
            relation.remove(&tx, key, deleted.is_some())?;
            if deleted.is_some() && relation.collected.is_some() {
                // Without its record nothing says any more that it is deleted.
                relation.remove(&tx, key, false)?;
            }
            if deleted.is_none() {
                event = Some(deletion(table, key));
            }
        }
        tx.commit().map_err(err)?;
        if let Some(e) = event {
            self.events.send(e);
        }
        if let Some((slot, true)) = removed {
            fs::remove_file(self.dir.join(slot.to_string()))?
        }
        Ok(())
    }
    /// Handing over to the mesh: what is done (up to this slot) and how many rows nobody could take.
    pub fn handover(&self) -> Result<(i64, u64)> {
        self.db
            .query_row("SELECT slot,failed FROM __murm_handover", [], |r| {
                Ok((r.get(0)?, r.get::<_, i64>(1)? as u64))
            })
            .optional()
            .map(Option::unwrap_or_default)
            .map_err(err)
    }
    /// Done up to `slot`, except the rows at `left`, which no member keeps yet.
    fn set_handover_old(&self, slot: i64, failed: u64, left: &[i64]) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        tx.execute(
            "REPLACE INTO __murm_handover VALUES(1,?,?)",
            params![slot, failed as i64],
        )
        .map_err(err)?;
        for slot in left {
            tx.execute(
                "INSERT OR IGNORE INTO __murm_handover_left VALUES(?)",
                [slot],
            )
            .map_err(err)?;
        }
        tx.commit().map_err(err)
    }
    /// A leave handed over up to `slot`, each row to a member that keeps it. Kept apart from a removed node's
    /// handover: a member that kept a row may be revoked later, and a removed node offers everything again.
    /// How far a leave (a drain) handed over: every row up to this slot is kept by a member.
    pub fn leave_slot(&self) -> Result<i64> {
        self.db
            .query_row(
                "SELECT coalesce((SELECT slot FROM __murm_leave WHERE id=1),0)",
                [],
                |r| r.get(0),
            )
            .map_err(err)
    }
    /// The rows (tombstones too) a leave has still to hand over.
    fn left_to_drain_old(&self) -> Result<u64> {
        self.db
            .query_row(
                "SELECT count(*) FROM records WHERE slot>coalesce((SELECT slot FROM __murm_leave WHERE id=1),0)",
                [],
                |r| r.get::<_, i64>(0),
            )
            .map(|n| n as u64)
            .map_err(err)
    }
    fn set_leave_old(&self, slot: i64) -> Result<()> {
        self.db
            .execute("REPLACE INTO __murm_leave VALUES(1,?)", [slot])
            .map_err(err)?;
        Ok(())
    }
    /// What a leave handed over no longer counts: this node was removed.
    fn clear_leave_old(&self) -> Result<()> {
        self.db
            .execute("DELETE FROM __murm_leave", [])
            .map_err(err)?;
        Ok(())
    }
    /// Nothing handed over beyond `slot`, nothing left over: a new start.
    fn reset_handover_old(&self, slot: i64) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        tx.execute("REPLACE INTO __murm_handover VALUES(1,?,0)", [slot])
            .map_err(err)?;
        tx.execute("DELETE FROM __murm_leave", []).map_err(err)?;
        tx.execute("DELETE FROM __murm_handover_left", [])
            .map_err(err)?;
        tx.commit().map_err(err)
    }
    /// Rows left over before that a member keeps now, or refused for good (counted in `failed`).
    fn handed_old(&self, slots: &[i64], failed: u64) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        tx.execute("UPDATE __murm_handover SET failed=?", [failed as i64])
            .map_err(err)?;
        for slot in slots {
            tx.execute("DELETE FROM __murm_handover_left WHERE slot=?", [slot])
                .map_err(err)?;
        }
        tx.commit().map_err(err)
    }
    /// The rows left over after `after`, in slot order.
    fn left_over_old(&self, after: i64, limit: usize) -> Result<Vec<(i64, Record)>> {
        let mut q = self.db.prepare_cached("SELECT slot,id,addr,value,blob,deleted,written,has_nodes,NULL, (SELECT json_group_array(addr ORDER BY addr) FROM aliases WHERE slot=records.slot) FROM records WHERE slot IN (SELECT slot FROM __murm_handover_left WHERE slot>?1) ORDER BY slot LIMIT ?2").map_err(err)?;
        let mut rows = q.query(params![after, limit as i64]).map_err(err)?;
        let mut out = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next().map_err(err)? {
            let aliases: String = row.get(9).map_err(err)?;
            let record = self.record(row, Some(serde_json::from_str(&aliases).map_err(err)?))?;
            // As much as one page of the scan: large rows come a few at a time.
            let size = record.wire_budget();
            if !out.is_empty() && bytes + size > 1 << 20 {
                break;
            }
            bytes += size;
            out.push((row.get(0).map_err(err)?, record));
        }
        Ok(out)
    }
    fn not_handed_over_old(&self) -> Result<u64> {
        let (slot, failed) = self.handover()?;
        let mut rest: u64 = self
            .db
            // Tombstones too: a delete confirmed here while cut off is handed over like a row.
            .query_row("SELECT count(*) FROM records WHERE slot>?", [slot], |r| {
                r.get::<_, i64>(0).map(|n| n as u64)
            })
            .map_err(err)?;
        for relation in self.tables.values().filter(|t| t.compact) {
            let sql = format!("SELECT count(*) FROM {} WHERE _rowid_ < ?", relation.table);
            rest += self
                .db
                .query_row(&sql, [i64::MIN / 2], |r| {
                    r.get::<_, i64>(0).map(|n| n as u64)
                })
                .map_err(err)?;
        }
        rest += self
            .db
            .query_row(
                "SELECT count(*) FROM records WHERE slot IN (SELECT slot FROM __murm_handover_left WHERE slot<=?)",
                [slot],
                |r| r.get::<_, i64>(0).map(|n| n as u64),
            )
            .map_err(err)?;
        Ok(rest + failed)
    }
    /// Only a tombstone keeps a copy that comes back from being taken for a row. A member out of reach may bring
    /// one, so none expires meanwhile, nor for as long again after its return (the copies come back first), nor
    /// for two days after a member was removed: it may join again with its data dir, or hand over what it holds,
    /// for 23 hours, and what it hands over gets another day to reach the holders. The removal times are the
    /// leader's, from the log: every member judges by the same ones, also one that was away or joined later.
    fn all_copies_seen(
        &self,
        present: &std::collections::BTreeSet<u64>,
        members: &[u64],
        removals: &BTreeMap<u64, i64>,
        now: i64,
    ) -> Result<bool> {
        let saved = self
            .db
            .prepare_cached("SELECT peer,last,clear,gone FROM __murm_contact")
            .map_err(err)?
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)? as u64,
                    (
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                    ),
                ))
            })
            .map_err(err)?
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()
            .map_err(err)?;
        let mut seen = true;
        let save = |peer: u64, last: i64, clear: i64, gone: Option<i64>| {
            self.db
                .prepare_cached("REPLACE INTO __murm_contact VALUES(?,?,?,?)")
                .map_err(err)?
                .execute(params![peer as i64, last, clear, gone])
                .map_err(err)
        };
        for &peer in members {
            let here = present.contains(&peer);
            seen &= here;
            let (last, clear) = match saved.get(&peer) {
                Some(&(last, clear, None)) => (last, clear),
                // Joined, or joined again with what it held when it was removed.
                _ => {
                    let wait = if match removals.get(&peer) {
                        Some(&at) => self.since(at, now)? < REMOVAL_HOLD,
                        None => false,
                    } {
                        RETURN_MAX
                    } else {
                        RETURN_MIN
                    };
                    save(peer, now, now + wait, None)?;
                    seen = false;
                    continue;
                }
            };
            let returned = here && !self.present.contains(&peer);
            if returned || (here && !(0..RETURN_MIN).contains(&(now - last))) {
                let away = (now - last).clamp(RETURN_MIN, RETURN_MAX);
                let clear = if returned {
                    clear.max(now + away)
                } else {
                    clear
                };
                save(peer, now, clear, None)?;
                seen &= clear <= now;
            } else {
                seen &= clear <= now;
            }
        }
        // A member no more: its removal time holds the tombstones. One removed before removal times were kept
        // has none: it is held as before, from when this node noticed it, for as long as a removal is.
        for (&peer, &(last, clear, gone)) in &saved {
            if members.contains(&peer) {
                continue;
            }
            match gone {
                _ if removals.contains_key(&peer) => {}
                None => {
                    save(peer, last, clear, Some(now))?;
                    seen = false;
                    continue;
                }
                Some(gone) if now - gone < REMOVAL_HOLD => {
                    seen = false;
                    continue;
                }
                Some(_) => {}
            }
            self.db
                .prepare_cached("DELETE FROM __murm_contact WHERE peer=?")
                .map_err(err)?
                .execute([peer as i64])
                .map_err(err)?;
        }
        seen &= removals
            .values()
            .all(|&at| self.since(at, now).is_ok_and(|age| age >= REMOVAL_HOLD));
        // Return windows that ended are noted for good; those of removals no longer listed are forgotten.
        for (&peer, &at) in removals {
            self.return_open_at(peer, at, now)?;
        }
        let listed: Vec<(i64, i64)> = removals.iter().map(|(&p, &at)| (p as i64, at)).collect();
        let closed = self
            .db
            .prepare_cached("SELECT peer, at FROM __murm_return_closed")
            .map_err(err)?
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for key in closed {
            if !listed.contains(&key) {
                self.db
                    .prepare_cached("DELETE FROM __murm_return_closed WHERE peer=? AND at=?")
                    .map_err(err)?
                    .execute(params![key.0, key.1])
                    .map_err(err)?;
            }
        }
        Ok(seen)
    }
    /// Whether a removed member may still bring back what it held: every row deleted since still has its
    /// tombstone. `removals` are the leader's times of them, the same on every member. Once over here, it stays
    /// over for that removal: a clock set back, or a restart, does not open it again.
    pub fn return_open(&self, removals: &BTreeMap<u64, i64>, peer: u64) -> Result<bool> {
        let Some(&at) = removals.get(&peer) else {
            return Ok(false);
        };
        self.return_open_at(peer, at, now())
    }
    fn return_open_at(&self, peer: u64, at: i64, now: i64) -> Result<bool> {
        let closed = self
            .db
            .prepare_cached("SELECT 1 FROM __murm_return_closed WHERE peer=? AND at=?")
            .map_err(err)?
            .exists(params![peer as i64, at])
            .map_err(err)?;
        if closed {
            return Ok(false);
        }
        // Over when either age says so. The age less the forward jumps holds tombstones longer, but it would keep
        // a window open after a jump that was taken back (a clock set right again): such a correction is not
        // recorded, and the other members, whose clocks were right all along, collect tombstones meanwhile.
        if now - at < MAY_RETURN && self.since(at, now)? < MAY_RETURN {
            return Ok(true);
        }
        self.db
            .prepare_cached("INSERT OR IGNORE INTO __murm_return_closed VALUES(?,?)")
            .map_err(err)?
            .execute(params![peer as i64, at])
            .map_err(err)?;
        Ok(false)
    }
    // Seconds from `at`, a time of another clock, to `now`: less what this clock jumped forward in between.
    fn since(&self, at: i64, now: i64) -> Result<i64> {
        let jumped: i64 = self
            .db
            .prepare_cached("SELECT coalesce(sum(jump),0) FROM __murm_clock_jump WHERE at>?")
            .map_err(err)?
            .query_row([at], |r| r.get(0))
            .map_err(err)?;
        Ok(now - at - jumped)
    }
    /// `members` and `live` without this node; `removals` from the roster.
    pub fn note_members(
        &mut self,
        members: &[u64],
        live: &[u64],
        removals: &BTreeMap<u64, i64>,
    ) -> Result<bool> {
        let now = now();
        let tx = self.db.unchecked_transaction().map_err(err)?;
        // A wall clock set forward makes every time noted here look older than it is. The times of tombstones
        // and contacts move forward with it, the jump is kept to judge removal times (another clock's) by, and
        // every member counts as just back.
        if let Some((wall, mono)) = self.clock {
            let jump = now - wall - mono.elapsed().as_secs() as i64;
            if jump > RETURN_MIN {
                tracing::warn!(
                    jump,
                    "the clock was set forward; tombstones are kept longer"
                );
                for sql in [
                    "UPDATE records SET deleted=deleted+?1 WHERE deleted IS NOT NULL",
                    "UPDATE __murm_contact SET last=last+?1, clear=clear+?1, gone=gone+?1",
                ] {
                    tx.execute(sql, [jump]).map_err(err)?;
                }
                tx.execute(
                    "INSERT INTO __murm_clock_jump VALUES(?,?)",
                    params![now, jump],
                )
                .map_err(err)?;
                self.present.clear();
            }
        }
        // Removal times are dropped from the members' list a week after; jumps before that matter no more. A
        // jump's age is counted without the jumps after it: a later big jump does not make an earlier one look
        // old enough to drop.
        {
            let jumps = tx
                .prepare_cached("SELECT rowid, at, jump FROM __murm_clock_jump ORDER BY at DESC")
                .map_err(err)?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })
                .map_err(err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(err)?;
            let mut later = 0;
            for (rowid, at, jump) in jumps {
                if now - at - later > 7 * 86400 + REMOVAL_HOLD {
                    tx.execute("DELETE FROM __murm_clock_jump WHERE rowid=?", [rowid])
                        .map_err(err)?;
                }
                later += jump;
            }
        }
        let present = live.iter().copied().collect();
        let seen = self.all_copies_seen(&present, members, removals, now)?;
        tx.commit().map_err(err)?;
        self.clock = Some((now, std::time::Instant::now()));
        self.present = present;
        Ok(seen)
    }
    pub fn expire(
        &mut self,
        members: &[u64],
        live: &[u64],
        removals: &BTreeMap<u64, i64>,
    ) -> Result<()> {
        self.append_expires = None;
        if !self.note_members(members, live, removals)? {
            return Ok(());
        }
        let cutoff = now().saturating_sub(TOMBSTONE);
        if self.append.is_some() {
            self.append_expires = Some(self.append_cutoff(cutoff)?);
        }
        if self.keeps_tombs() {
            return Ok(());
        }
        // As in `discard_version`: gone for good before `append.db` takes a row of the id.
        let ours = self.append.as_ref().is_some_and(|append| append.store.on()) && {
            let table = crate::append::table_name();
            self.db
                .prepare_cached("SELECT 1 FROM records WHERE deleted<? AND id>? AND id<? LIMIT 1")
                .and_then(|mut s| {
                    s.exists(params![
                        cutoff,
                        format!("{table}\0"),
                        format!("{table}\x01")
                    ])
                })
                .map_err(err)?
        };
        self.synced(ours)?;
        let done = self.expire_old(cutoff);
        self.synced(false)?;
        done
    }
    fn expire_old(&mut self, cutoff: i64) -> Result<()> {
        // Handing over (leaving, or removed): the tombstones not handed over yet go to the members first; those
        // handed over expire as anywhere.
        let held_from: Option<i64> = if self.draining {
            Some(handed_until(&self.db)?)
        } else {
            None
        };
        let tx = self.db.transaction().map_err(err)?;
        {
            let mut stmt = tx.prepare_cached("SELECT id FROM records WHERE deleted < ?1 AND slot NOT IN (SELECT slot FROM spread) AND slot NOT IN (SELECT slot FROM __murm_home_due) AND (?2 IS NULL OR (slot <= ?2 AND slot NOT IN (SELECT slot FROM __murm_handover_left)))").map_err(err)?;
            for id in stmt
                .query_map(params![cutoff, held_from], |r| r.get::<_, String>(0))
                .map_err(err)?
            {
                if let Some((_, key, relation)) = named(&self.tables, &id.map_err(err)?) {
                    relation.remove(&tx, key, true)?;
                }
            }
        }
        tx.prepare_cached(
            "DELETE FROM records WHERE deleted < ?1 AND slot NOT IN (SELECT slot FROM spread) AND slot NOT IN (SELECT slot FROM __murm_home_due) AND (?2 IS NULL OR (slot <= ?2 AND slot NOT IN (SELECT slot FROM __murm_handover_left)))",
        )
        .map_err(err)?
        .execute(params![cutoff, held_from])
        .map_err(err)?;
        tx.commit().map_err(err)
    }
}

// Handed over up to this slot, by a removed node's handover or by a leave (not counting rows left over).
fn handed_until(db: &Connection) -> Result<i64> {
    db.query_row(
        "SELECT max(coalesce((SELECT slot FROM __murm_handover WHERE id=1),0), coalesce((SELECT slot FROM __murm_leave WHERE id=1),0))",
        [],
        |r| r.get(0),
    )
    .map_err(err)
}
fn named<'a, 'b>(
    tables: &'a BTreeMap<String, Relation>,
    id: &'b str,
) -> Option<(&'b str, &'b str, &'a Relation)> {
    let (name, key) = id.split_once('\0')?;
    Some((name, key, tables.get(name)?))
}
fn deletion(table: &str, id: &str) -> RowEvent {
    RowEvent {
        table: table.into(),
        id: id.into(),
        kind: RowEventKind::Deleted,
        columns: Vec::new(),
    }
}

#[test]
fn legacy_placement_survives_migration_and_a_repair_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Connection::open(dir.path().join("stray.db")).unwrap();
    db.execute_batch("CREATE TABLE records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER,written INTEGER NOT NULL DEFAULT 0,digest BLOB);
        CREATE TABLE aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr));").unwrap();
    let plain = "mail\0peer-0";
    let routed = "mail\0message";
    let first = "mail\0peer-2";
    let alias = "mail\0peer-1";
    for (id, addr) in [(plain, plain), (routed, first)] {
        db.execute(
            "INSERT INTO records(id,addr,value,blob) VALUES(?,?,'payload',0)",
            [id, addr],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO aliases VALUES(?,?)",
        params![db.last_insert_rowid(), alias],
    )
    .unwrap();
    drop(db);

    let mut source =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let mut roster = crate::synchronized::Roster::default();
    for id in [1, 2, 3] {
        roster.register(crate::Peer {
            id,
            name: format!("peer-{id}"),
            zone: String::new(),
            key: vec![],
            addr: "127.0.0.1:1".parse().unwrap(),
            role: Default::default(),
            markers: Vec::new(),
        });
    }
    source.bind_legacy_nodes(&roster).unwrap();
    source
        .queue_repair(None, 0, i64::MAX, 2, &check, false)
        .unwrap();
    let records: Vec<_> = source
        .batch(0, 2, Some(Lane::Repair))
        .unwrap()
        .into_iter()
        .map(|(_, r)| r)
        .collect();
    let packet = crate::codec::to_vec(&records).unwrap();
    let copies: Vec<Record> = crate::codec::from_slice(&packet).unwrap();

    let dest = tempfile::tempdir().unwrap();
    let target = Target::open(dest.path().into(), &Default::default(), Default::default()).unwrap();
    for record in copies {
        let (reply, mut rx) = tokio::sync::oneshot::channel();
        target.write_batch(vec![Write {
            columns: None,
            record,
            parity: false,
            dependencies: None,
            reply,
        }]);
        rx.try_recv().unwrap().unwrap().require_stored().unwrap();
    }
    assert_eq!(target.lookup(plain).unwrap().unwrap().node_aliases(), None);
    assert_eq!(
        target.node_addresses(routed).unwrap().unwrap(),
        ["mail\0\x002", "mail\0\x001"]
    );
    // Persist the retirement chain through a roster round-trip. Reusing the
    // original name changes future name lookups while both stored IDs follow it.
    assert!(roster.retire(2, 1));
    assert!(roster.retire(1, 3));
    let old = roster.peers.remove(&2).unwrap();
    roster.register(crate::Peer { id: 4, ..old });
    let roster: crate::synchronized::Roster =
        crate::codec::from_slice(&crate::codec::to_vec(&roster).unwrap()).unwrap();
    assert_eq!(roster.resolve("peer-2"), Some(4));
    for address in target.node_addresses(routed).unwrap().unwrap() {
        assert_eq!(roster.resolve(address.split_once('\0').unwrap().1), Some(3));
    }
    assert_eq!(
        target.batch(0, 2, None).unwrap(),
        source.batch(0, 2, None).unwrap()
    );
}

#[test]
fn fresh_and_offer_pages_stop_at_byte_budget_but_include_one_large_row() {
    let dir = tempfile::tempdir().unwrap();
    let t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    for (i, bytes) in [600000, 600000, 1200000].into_iter().enumerate() {
        let (mut write, mut rx) = test_write(&i.to_string());
        write.record.deleted = None;
        write.record.row.value = "x".repeat(bytes);
        t.write_batch(vec![write]);
        rx.try_recv().unwrap().unwrap();
    }
    for lane in [Lane::Fresh, Lane::Repair] {
        let mut cursor = 0;
        for size in [600000, 600000, 1200000] {
            let page = t.batch(cursor, 512, Some(lane)).unwrap();
            assert_eq!(page.len(), 1);
            assert_eq!(page[0].1.row.value.len(), size);
            cursor = page[0].0;
        }
        t.db.execute_batch("UPDATE spread SET known_holders='[]',lane=0")
            .unwrap();
    }
}

#[test]
fn killed_sweeps_resume_at_committed_slots_and_preserve_fresh_work() {
    const CHILD: &str = "MURM_TEST_SWEEP_CHILD";
    let open = |path: &std::path::Path| {
        Target::open(path.into(), &Default::default(), Default::default()).unwrap()
    };
    if let Some(dir) = std::env::var_os(CHILD) {
        let dir = PathBuf::from(dir);
        let mut t = open(&dir);
        let (_, cursor) = t.sweep_cursor().unwrap();
        t.queue_repair(None, cursor, i64::MAX, 1, &check, false)
            .unwrap();
        std::fs::write(dir.join("committed"), []).unwrap();
        loop {
            std::thread::park();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path());
    for id in ["a", "b", "c", "fresh"] {
        let (write, mut rx) = test_write(id);
        t.write_batch(vec![write]);
        rx.try_recv().unwrap().unwrap();
    }
    t.save_repair_view(b"old").unwrap();
    for (before, after) in [("old", "hourly"), ("hourly", "heir"), ("heir", "return")] {
        t.db.execute_batch("UPDATE spread SET lane=2 WHERE slot<=3")
            .unwrap();
        t.start_sweep(after.as_bytes()).unwrap();
        for slot in 1..=2 {
            drop(t);
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "stray::killed_sweeps_resume_at_committed_slots_and_preserve_fresh_work",
                ])
                .env(CHILD, dir.path())
                .spawn()
                .unwrap();
            let marker = dir.path().join("committed");
            let start = std::time::Instant::now();
            while !marker.exists() {
                assert!(child.try_wait().unwrap().is_none());
                assert!(start.elapsed() < std::time::Duration::from_secs(10));
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            child.kill().unwrap();
            child.wait().unwrap();
            std::fs::remove_file(marker).unwrap();
            t = open(dir.path());
            assert_eq!(t.sweep_cursor().unwrap(), (0, slot));
            assert_eq!(t.pending_sweep().unwrap().unwrap(), after.as_bytes());
            assert_eq!(t.repair_view().unwrap().unwrap(), before.as_bytes());
            assert_eq!(
                t.batch(0, 10, Some(Lane::Repair)).unwrap().len(),
                slot as usize
            );
            assert_eq!(t.batch(0, 10, Some(Lane::Fresh)).unwrap().len(), 1);
        }
        t.queue_repair(None, 2, i64::MAX, 10, &check, false)
            .unwrap();
        t.advance_scan().unwrap();
        t.save_repair_view(after.as_bytes()).unwrap();
        assert!(t.pending_sweep().unwrap().is_none());
        assert_eq!(t.batch(0, 10, Some(Lane::Repair)).unwrap().len(), 3);
    }
}

#[test]
fn hourly_sweep_wakes_parked_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let (write, mut reply) = test_write("parked");
    target.write_batch(vec![write]);
    reply.try_recv().unwrap().unwrap();
    target
        .db
        .execute_batch("UPDATE spread SET lane=2,known_holders='[42]'")
        .unwrap();
    target.queue_slots(&[1, 99]).unwrap();
    let page = target.batch(0, 1, Some(Lane::Repair)).unwrap();
    assert_eq!(page.len(), 1);
    assert!(
        page[0]
            .1
            .known_holders
            .as_deref()
            .unwrap_or_default()
            .is_empty()
    );
}

#[test]
fn queued_slots_wait_for_a_parity_check() {
    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    assert_eq!(target.spread_len().unwrap(), 0);
    for id in ["a", "b", "c"] {
        let (reply, mut rx) = tokio::sync::oneshot::channel();
        target.write_batch(vec![Write {
            columns: None,
            record: Record::tomb(("addr".into(), vec![]), id.into()),
            parity: false,
            dependencies: None,
            reply,
        }]);
        rx.try_recv().unwrap().unwrap();
    }
    assert_eq!(
        target.spread_len().unwrap(),
        0,
        "written without parity: nothing queued"
    );
    target.queue_slots(&[1, 2, 3]).unwrap();
    assert_eq!(target.spread_len().unwrap(), 3, "queued: every row");
}

#[test]
fn repair_keeps_a_queued_tombstone_until_parity_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let tomb = Record::tomb(("addr".into(), vec![]), "id".into());
    let (reply, mut rx) = tokio::sync::oneshot::channel();
    target.write_batch(vec![Write {
        columns: None,
        record: tomb.clone(),
        parity: true,
        dependencies: None,
        reply,
    }]);
    rx.try_recv().unwrap().unwrap();
    target
        .queue_repair(None, 0, i64::MAX, 1, &check, false)
        .unwrap();
    assert_eq!(target.batch(0, 1, Some(Lane::Fresh)).unwrap().len(), 1);
    let slot = target.last_slot().unwrap();
    target
        .complete_parity(
            Lane::Fresh,
            std::iter::once(ParityCompletion {
                slot,
                deleted: tomb.deleted,
                known: None,
                dependencies: vec![42],
                missing: vec![],
                next: None,
            }),
        )
        .unwrap();
    target
        .queue_repair(Some(99), 0, i64::MAX, 1, &check, false)
        .unwrap();
    assert!(target.batch(0, 1, Some(Lane::Repair)).unwrap().is_empty());
    target
        .queue_repair(Some(42), 0, i64::MAX, 1, &check, false)
        .unwrap();
    assert_eq!(target.batch(0, 1, Some(Lane::Repair)).unwrap().len(), 1);
    // An arriving replica can acknowledge a late live copy, but must keep its tombstone.
    let mut late = tomb.clone();
    late.deleted = None;
    late.row.value = "late payload".into();
    let (reply, mut rx) = tokio::sync::oneshot::channel();
    target.write_batch(vec![Write {
        columns: None,
        record: late,
        parity: false,
        dependencies: None,
        reply,
    }]);
    rx.try_recv().unwrap().unwrap().require_stored().unwrap();
    assert_eq!(target.lookup("id").unwrap(), Some(tomb.clone()));
    // Late handoff ACK for the previous lane must not delete the new work.
    assert!(target.discard_after_copy(slot, Lane::Fresh, &tomb).is_err());
    assert_eq!(target.lookup("id").unwrap(), Some(tomb.clone()));
    target.discard("id", tomb.deleted, false).unwrap();
    assert!(target.lookup("id").unwrap().is_none());
}

// A delta that finds every row to be checked.
#[cfg(test)]
fn check(_: i64, _: &str, _: Option<&[String]>, _: &str) -> (Option<Vec<u64>>, Option<Vec<u64>>) {
    (Some(Vec::new()), None)
}

#[cfg(test)]
fn test_write(id: &str) -> (Write, tokio::sync::oneshot::Receiver<Result<CopyAck>>) {
    let (reply, rx) = tokio::sync::oneshot::channel();
    let record = Record::tomb((id.into(), vec![]), id.into());
    (
        Write {
            columns: None,
            record,
            parity: true,
            dependencies: None,
            reply,
        },
        rx,
    )
}

#[test]
fn stray_write_waits_for_checkpoint_with_active_reader() {
    use std::{sync::mpsc, thread, time::Duration};

    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let path = dir.path().join("stray.db");
    let reader =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM records")
        .unwrap();

    // TRUNCATE holds the writer lock while it waits for the reader's snapshot.
    let mut checkpoint = Connection::open(&path).unwrap();
    let (locked, ready) = mpsc::channel();
    checkpoint
        .busy_handler(Some(move |attempt| {
            if attempt == 0 {
                locked.send(()).unwrap();
            }
            thread::sleep(Duration::from_millis(1));
            attempt < 5000
        }))
        .unwrap();
    let checkpoint = thread::spawn(move || {
        checkpoint
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                r.get::<_, i32>(0)
            })
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();

    // Release the snapshot when the writer waits. A deferred read-to-write
    // upgrade skips the busy handler and sends SQLITE_BUSY to the caller.
    target
        .db
        .busy_handler(Some(move |attempt| {
            if attempt == 0 && !reader.is_autocommit() {
                reader.execute_batch("ROLLBACK").unwrap();
            }
            thread::sleep(Duration::from_millis(1));
            attempt < 5000
        }))
        .unwrap();
    let (write, mut reply) = test_write("concurrent");
    target.write_batch(vec![write]);
    reply.try_recv().unwrap().unwrap().require_stored().unwrap();
    assert_eq!(checkpoint.join().unwrap(), 0);
}

#[test]
fn invalid_merge_rolls_back_only_its_own_row() {
    let dir = tempfile::tempdir().unwrap();
    let target = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let (first, mut a) = test_write("first");
    let (mut bad, mut b) = test_write("bad");
    // The second alias fails after INSERT INTO records has succeeded.
    bad.record.aliases = vec!["dup".into(), "dup".into()];
    let (last, mut c) = test_write("last");
    target.write_batch(vec![first, bad, last]);
    assert!(a.try_recv().unwrap().is_ok());
    assert!(b.try_recv().unwrap().is_err());
    assert!(c.try_recv().unwrap().is_ok());
    assert!(target.lookup("bad").unwrap().is_none());
    assert_eq!(target.batch(0, 10, Some(Lane::Fresh)).unwrap().len(), 2);
}

#[test]
fn commit_failure_rejects_whole_batch_and_cleans_blob() {
    for with_file in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let target =
            Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
        target.db.execute_batch("CREATE TABLE deferred(slot REFERENCES records(slot) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_commit AFTER INSERT ON spread BEGIN INSERT INTO deferred VALUES(-1); END").unwrap();
        let (mut first, mut a) = test_write("first");
        let (last, mut b) = test_write("last");
        if with_file {
            let source = dir.path().join("incoming");
            fs::write(&source, b"blob").unwrap();
            first.record.deleted = None;
            first.record.path = Some(source);
        }
        target.write_batch(vec![first, last]);
        assert!(a.try_recv().unwrap().is_err());
        assert!(b.try_recv().unwrap().is_err());
        assert!(target.batch(0, 10, None).unwrap().is_empty());
        assert_eq!(fs::read_dir(&target.dir).unwrap().count(), 0);
    }
}

#[cfg(unix)]
#[test]
fn sigkill_preserves_home_work_across_completion_and_wake() {
    use std::{
        io::{BufRead, Write as _},
        process::{Command, Stdio},
    };
    const CHILD: &str = "MURM_TEST_HOME_CRASH_DIR";
    const POINT: &str = "MURM_TEST_HOME_CRASH_POINT";
    let open = |path: PathBuf| Target::open(path, &Default::default(), Default::default()).unwrap();
    fn barrier() -> ! {
        println!("home-work crash barrier");
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }
    if let Some(dir) = std::env::var_os(CHILD) {
        let mut t = open(dir.into());
        let point = std::env::var(POINT).unwrap();
        let (mut live, mut a) = test_write("live");
        live.record.deleted = None;
        let (tomb, mut b) = test_write("deleted");
        t.write_batch(vec![live, tomb]);
        a.try_recv().unwrap().unwrap();
        b.try_recv().unwrap().unwrap();
        let rows = t.batch(0, 2, Some(Lane::Fresh)).unwrap();
        if point == "before-complete" {
            t.db.commit_hook(Some(|| -> bool { barrier() })).unwrap();
        }
        t.complete_parity(
            Lane::Fresh,
            rows.into_iter().map(|(slot, r)| ParityCompletion {
                slot,
                deleted: r.deleted,
                known: None,
                dependencies: vec![42],
                missing: vec![42],
                next: r.deleted.map(|_| Lane::Parked),
            }),
        )
        .unwrap();
        if point == "after-complete" {
            barrier();
        }
        if point == "before-wake" {
            t.db.commit_hook(Some(|| -> bool { barrier() })).unwrap();
        }
        assert_eq!(t.wake_homes(|id| id == 42, 16).unwrap(), 2);
        barrier();
    }
    for point in [
        "before-complete",
        "after-complete",
        "before-wake",
        "after-wake",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "stray::sigkill_preserves_home_work_across_completion_and_wake",
                "--nocapture",
            ])
            .env(CHILD, dir.path())
            .env(POINT, point)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = std::io::BufReader::new(child.stdout.take().unwrap());
        assert!(
            output
                .lines()
                .map_while(Result::ok)
                .any(|s| s.contains("home-work crash barrier")),
            "child stopped before {point}"
        );
        child.kill().unwrap();
        child.wait().unwrap();
        let mut recovered = open(dir.path().into());
        let count = |sql| {
            recovered
                .db
                .query_row(sql, [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        let due = count("SELECT count(*) FROM __murm_home_due WHERE peer=42");
        let fresh = count("SELECT count(*) FROM spread WHERE lane=1");
        let parked = count("SELECT count(*) FROM spread WHERE lane=2");
        let repair = count("SELECT count(*) FROM spread WHERE lane=0");
        let expected = match point {
            "before-complete" => (0, 2, 0, 0),
            "after-wake" => (0, 0, 0, 2),
            _ => (2, 0, 1, 0),
        };
        assert_eq!((due, fresh, parked, repair), expected, "{point}");
        assert_eq!(
            recovered.discard("live", None, true).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        recovered.wake_homes(|_| true, 16).unwrap();
        assert_eq!(
            recovered
                .db
                .query_row(
                    "SELECT count(*) FROM spread JOIN records USING(slot) WHERE lane IN(0,1)",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            2
        );
    }
}

#[test]
fn tombstones_wait_for_removals_and_for_a_clock_set_forward() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let none = BTreeMap::new();
    let clear = |t: &Target, peer: i64| {
        t.db.query_row(
            "SELECT clear-? FROM __murm_contact WHERE peer=?",
            [now(), peer],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    // Member 1 is new, then in reach for long enough.
    assert!(!t.note_members(&[1], &[1], &none).unwrap());
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    assert!(t.note_members(&[1], &[1], &none).unwrap());
    // Member 9 was removed: two days by the leader's time, whenever this node heard of it.
    let removed = |hours: i64| BTreeMap::from([(9, now() - hours * 3600)]);
    assert!(!t.note_members(&[1], &[1], &removed(47)).unwrap());
    assert!(t.note_members(&[1], &[1], &removed(49)).unwrap());
    // Member 9 back with its data dir: the wait of a returning member, not of a new one.
    assert!(!t.note_members(&[1, 9], &[1, 9], &removed(1)).unwrap());
    assert!(clear(&t, 9) > 11 * 3600);
    t.db.execute("DELETE FROM __murm_contact WHERE peer=9", [])
        .unwrap();
    // As if the wall clock had jumped a day ahead since the last look, in no time: the times noted here move
    // with it (the last contact still a moment ago), and every member counts as just back.
    let (wall, mono) = t.clock.unwrap();
    t.clock = Some((wall - 86_400, mono));
    t.db.execute("UPDATE __murm_contact SET last=last-86400, clear=0", [])
        .unwrap();
    assert!(
        !t.note_members(&[1], &[1], &none).unwrap(),
        "tombstones may expire right after the clock jumped"
    );
    assert!(
        (0..=RETURN_MIN).contains(
            &(now()
                - t.db
                    .query_row("SELECT last FROM __murm_contact WHERE peer=1", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap())
        )
    );
    assert!(clear(&t, 1) >= RETURN_MIN - 1, "{}", clear(&t, 1));
}

#[test]
fn a_clock_set_forward_holds_removals_and_tombstones_by_the_true_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let none = BTreeMap::new();
    assert!(!t.note_members(&[1], &[1], &none).unwrap());
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    assert!(t.note_members(&[1], &[1], &none).unwrap());
    // The wall clock jumps two days ahead. Member 9 was removed an hour before, a row deleted half an hour
    // before: by the clock now, 49 and 48.5 hours ago.
    let day = 86_400;
    t.db.execute(
        "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES('gone','gone','',0,?,0,NULL,0)",
        [now() - 2 * day - 1800],
    )
    .unwrap();
    let (wall, mono) = t.clock.unwrap();
    t.clock = Some((wall - 2 * day, mono));
    let removed = BTreeMap::from([(9, now() - 2 * day - 3600)]);
    assert!(!t.note_members(&[1], &[1], &removed).unwrap());
    // Member 1 has been back for long enough: only the removal still holds tombstones.
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    assert!(
        !t.note_members(&[1], &[1], &removed).unwrap(),
        "a removal an hour old by the true time no longer holds tombstones"
    );
    let deleted: i64 =
        t.db.query_row("SELECT deleted FROM records WHERE id='gone'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(
        now() - deleted < 3600,
        "the tombstone looks {} s old after the jump",
        now() - deleted
    );
}

#[test]
fn a_member_removed_before_removal_times_were_kept_still_holds_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let none = BTreeMap::new();
    assert!(!t.note_members(&[1, 5], &[1, 5], &none).unwrap());
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    assert!(t.note_members(&[1, 5], &[1, 5], &none).unwrap());
    // Member 5 is gone from the list, with no removal time: removed by an older version.
    assert!(
        !t.note_members(&[1], &[1], &none).unwrap(),
        "tombstones may expire right after a removal without a time"
    );
    assert!(!t.note_members(&[1], &[1], &none).unwrap());
    // Two days later, by this node's note of it.
    t.db.execute(
        "UPDATE __murm_contact SET gone=gone-2*86400-60 WHERE peer=5",
        [],
    )
    .unwrap();
    assert!(t.note_members(&[1], &[1], &none).unwrap());
}

#[test]
fn a_second_big_clock_jump_keeps_the_first_one_counted() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let none = BTreeMap::new();
    assert!(!t.note_members(&[1], &[1], &none).unwrap());
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    assert!(t.note_members(&[1], &[1], &none).unwrap());
    let day = 86_400;
    // Member 9 was removed an hour before the first jump (two days ahead); minutes later the clock jumps ten
    // days ahead. By the clock now the removal looks 12 days and an hour old; truly it is an hour old.
    let removed = BTreeMap::from([(9, now() - 12 * day - 3600)]);
    for jump in [2 * day, 10 * day] {
        let (wall, mono) = t.clock.unwrap();
        t.clock = Some((wall - jump, mono));
        assert!(!t.note_members(&[1], &[1], &removed).unwrap());
        t.db.execute("UPDATE __murm_contact SET clear=0", [])
            .unwrap();
    }
    // Simulated: the first jump was noted 10 days before now by the clock after both.
    t.db.execute(
        "UPDATE __murm_clock_jump SET at=at-? WHERE jump=?",
        [10 * day, 2 * day],
    )
    .unwrap();
    assert!(
        !t.note_members(&[1], &[1], &removed).unwrap(),
        "a removal an hour old by the true time no longer holds tombstones after a second jump"
    );
}

#[test]
fn a_node_that_hands_over_lets_nothing_go_before_it_is_handed_over() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    for id in ["left", "ahead"] {
        t.db.execute(
            "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES(?1,?1,'v',0,NULL,0,NULL,0)",
            [id],
        )
        .unwrap();
    }
    let slot = |id: &str| {
        t.db.query_row("SELECT slot FROM records WHERE id=?", [id], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    let (left, ahead) = (slot("left"), slot("ahead"));
    // Handed over up to "left", which no member keeps yet; "ahead" is not reached.
    assert!(left < ahead);
    t.set_handover(left, 0, &[left]).unwrap();
    t.draining = true;
    for id in ["left", "ahead"] {
        let e = t.discard(id, None, true).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock, "{id}: {e}");
    }
    assert_eq!(t.not_handed_over().unwrap(), 2);
    // A row handed over already may go.
    t.db.execute(
        "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES('done','done','v',0,NULL,0,NULL,0)",
        [],
    )
    .unwrap();
    let done: i64 =
        t.db.query_row("SELECT slot FROM records WHERE id='done'", [], |r| r.get(0))
            .unwrap();
    t.reset_handover(done).unwrap();
    t.discard("done", None, true).unwrap();
}

#[test]
fn a_node_that_stays_in_handover_expires_the_tombstones_it_handed_over() {
    // A retired node whose leave failed keeps handing over, also after a restart: what it handed over must not
    // stay for good.
    let dir = tempfile::tempdir().unwrap();
    let mut t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let none = BTreeMap::new();
    assert!(!t.note_members(&[1], &[1], &none).unwrap());
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    for id in ["handed", "pending"] {
        t.db.execute(
            "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES(?1,?1,'',0,1,0,NULL,0)",
            [id],
        )
        .unwrap();
    }
    let handed: i64 =
        t.db.query_row("SELECT slot FROM records WHERE id='handed'", [], |r| {
            r.get(0)
        })
        .unwrap();
    t.set_handover(handed, 0, &[]).unwrap();
    t.draining = true;
    t.expire(&[1], &[1], &none).unwrap();
    let left = |id: &str| {
        t.db.query_row("SELECT count(*) FROM records WHERE id=?", [id], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(
        (left("handed"), left("pending")),
        (0, 1),
        "tombstones a handing-over node handed over stay, or one not handed over went"
    );
}

#[test]
fn rows_left_over_are_read_back_a_page_of_bytes_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let big = "x".repeat(400_000);
    let mut slots = Vec::new();
    for i in 0..5 {
        t.db.execute(
            "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES(?1,?1,?2,0,NULL,0,NULL,0)",
            params![format!("big-{i}"), big],
        )
        .unwrap();
        slots.push(t.db.last_insert_rowid());
    }
    t.set_handover(i64::MAX / 2, 0, &slots).unwrap();
    let page = t.left_over(i64::MIN, 256).unwrap();
    assert!(
        (1..5).contains(&page.len()),
        "{} rows of 400 kB read back at once",
        page.len()
    );
}

#[test]
fn a_clock_jump_taken_back_does_not_keep_a_return_window_open() {
    let dir = tempfile::tempdir().unwrap();
    let t = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let h = 3600;
    // Member 9 was removed a day ago by every clock. Since then this node's clock jumped 50 hours ahead and was
    // set right again a minute later: the jump is on record, its correction is not.
    t.db.execute(
        "INSERT INTO __murm_clock_jump VALUES(?,?)",
        params![now() - 60, 50 * h],
    )
    .unwrap();
    let removed = BTreeMap::from([(9, now() - 24 * h)]);
    assert!(
        !t.return_open(&removed, 9).unwrap(),
        "a day after its removal, a jump taken back keeps the window open"
    );
    // A removal an hour ago stays open.
    let recent = BTreeMap::from([(8, now() - h)]);
    assert!(t.return_open(&recent, 8).unwrap());
}

#[cfg(test)]
mod collected {
    use super::*;

    const WAIT: Duration = Duration::from_secs(10);

    fn open(dir: &std::path::Path, wait: Option<Duration>) -> Target {
        let mail = crate::Table::Stray {
            schema: Some(
                "CREATE TABLE IF NOT EXISTS mail(id TEXT PRIMARY KEY, sender TEXT);
                 CREATE INDEX IF NOT EXISTS mail_by_sender ON mail(sender)"
                    .into(),
            ),
            parity: None,
        };
        let tables = [("mail".to_owned(), mail)].into();
        let collected = wait.map(|w| ("mail".to_owned(), w)).into_iter().collect();
        let t =
            Target::open_collecting(dir.into(), &tables, &collected, Default::default()).unwrap();
        // From the first delete on: `a_few_deletes_take_their_rows_out_themselves` has the usual.
        t.collected.borrow_mut().from = 0;
        t
    }

    #[test]
    fn a_few_deletes_take_their_rows_out_themselves() {
        let dir = tempfile::tempdir().unwrap();
        let wait = Duration::from_millis(400);
        let t = open(dir.path(), Some(wait));
        t.collected.borrow_mut().from = COLLECTED_FROM;
        write(&t, &["a", "b", "c", "d", "e", "f", "g", "h"], None);
        for (n, id) in ["a", "b", "c", "d"].into_iter().enumerate() {
            write(&t, &[id], Some(now()));
            assert_eq!(lying(&t).len(), 7 - n, "{id} at once");
        }
        assert!(t.collect_due().is_none());
        write(&t, &["e"], Some(now()));
        write(&t, &["f"], Some(now()));
        assert_eq!(lying(&t), ["e", "f", "g", "h"], "many at a time stay");
        assert_eq!(found(&t), ["g", "h"]);
        t.collect().unwrap();
        assert_eq!(lying(&t), ["g", "h"]);
        // Quiet again: as at first.
        std::thread::sleep(wait);
        write(&t, &["g"], Some(now()));
        assert_eq!(lying(&t), ["h"]);
        assert!(t.collect_due().is_none());
    }

    fn write(t: &Target, ids: &[&str], deleted: Option<i64>) {
        let mut replies = Vec::new();
        let batch = ids.iter().map(|id| {
            let (mut write, reply) = test_write(&format!("mail\0{id}"));
            write.record.deleted = deleted;
            if deleted.is_none() {
                write.record.row.value = "{\"sender\":\"ann\"}".into();
            }
            replies.push(reply);
            write
        });
        t.write_batch(batch.collect());
        for mut reply in replies {
            reply.try_recv().unwrap().unwrap().require_stored().unwrap();
        }
    }

    fn lying(t: &Target) -> Vec<String> {
        let mut rows = t.db.prepare("SELECT id FROM mail ORDER BY id").unwrap();
        rows.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn found(t: &Target) -> Vec<String> {
        let query = crate::query::Query {
            table: "mail".into(),
            predicate: "sender='ann' OR 1".into(),
            params: vec![],
            order: "id".into(),
            take: 10,
            collected: t.tables["mail"].collected.is_some(),
        };
        let mut ids = Vec::new();
        query
            .visit(&t.db, |row| {
                ids.push(row.id.split_once('\0').unwrap().1.to_owned());
                Ok(())
            })
            .unwrap();
        ids
    }

    #[test]
    fn deleted_rows_are_gone_at_once_and_leave_together() {
        let dir = tempfile::tempdir().unwrap();
        let t = open(dir.path(), Some(WAIT));
        write(&t, &["a", "b", "c"], None);
        assert!(t.collect_due().is_none());
        let before = Instant::now();
        write(&t, &["a"], Some(now()));
        let due = t.collect_due().unwrap();
        assert!(due >= before + WAIT && due <= Instant::now() + WAIT);
        write(&t, &["b"], Some(now()));
        // Deleted again: nothing more to collect, and the first sets the time.
        write(&t, &["b"], Some(now()));
        assert_eq!(t.collect_due(), Some(due));
        assert_eq!(lying(&t), ["a", "b", "c"]);
        assert_eq!(found(&t), ["c"]);
        let relation = &t.tables["mail"];
        assert_eq!(relation.point(&t.db, "a").unwrap(), None);
        assert!(relation.point(&t.db, "c").unwrap().is_some());
        let tomb = t.lookup("mail\0a").unwrap().unwrap();
        assert!(tomb.deleted.is_some() && tomb.row.value.is_empty());
        t.collect().unwrap();
        assert_eq!(lying(&t), ["c"]);
        assert!(t.collect_due().is_none());
        // A late copy does not come back.
        write_refused(&t, "a");
        assert_eq!(lying(&t), ["c"]);
    }

    fn write_refused(t: &Target, id: &str) {
        let (mut write, mut reply) = test_write(&format!("mail\0{id}"));
        write.record.deleted = None;
        write.record.row.value = "{\"sender\":\"ann\"}".into();
        t.write_batch(vec![write]);
        assert!(reply.try_recv().unwrap().is_err());
    }

    #[test]
    fn a_start_takes_out_what_a_crash_left() {
        for next in [Some(WAIT), None] {
            let dir = tempfile::tempdir().unwrap();
            let t = open(dir.path(), Some(WAIT));
            write(&t, &["a", "b"], None);
            write(&t, &["a"], Some(now()));
            drop(t);
            let t = open(dir.path(), next);
            assert_eq!(lying(&t), ["b"], "{next:?}");
            assert_eq!(found(&t), ["b"], "{next:?}");
            let triggers: i64 =
                t.db.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE type='trigger'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(triggers, if next.is_some() { 2 } else { 0 });
        }
    }

    // A version without `collect`, started on what a crash left: its second delete of a row (what an application does
    // that was handed it again) writes the tombstone's time alone, which takes the row out. A repeated copy of the
    // same tombstone does not: it would undo the collecting.
    #[test]
    fn the_version_before_takes_out_what_it_deletes_again() {
        let dir = tempfile::tempdir().unwrap();
        let t = open(dir.path(), Some(WAIT));
        write(&t, &["a", "b", "c"], None);
        write(&t, &["a", "b"], Some(1_000));
        write(&t, &["a", "b"], Some(1_000));
        assert_eq!(lying(&t), ["a", "b", "c"]);
        drop(t);
        let before = Connection::open(dir.path().join("stray.db")).unwrap();
        before
            .execute(
                "UPDATE records SET value='',blob=0,digest=NULL,deleted=max(coalesce(deleted,?1),?1) WHERE id=?2",
                params![2_000, "mail\0a"],
            )
            .unwrap();
        let left = || -> String {
            before
                .query_row("SELECT group_concat(id) FROM mail", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(left(), "b,c");
        // Never deleted again there: gone with its tombstone.
        before
            .execute("DELETE FROM records WHERE deleted < 1500", [])
            .unwrap();
        assert_eq!(left(), "c");
    }

    // The copy of a holder that is none any more goes with its record: without it the row would be a live one again.
    #[test]
    fn a_tombstone_given_away_takes_its_row_along() {
        let dir = tempfile::tempdir().unwrap();
        let mut t = open(dir.path(), Some(WAIT));
        write(&t, &["a"], None);
        write(&t, &["a"], Some(1_000));
        t.discard("mail\0a", Some(1_000), false).unwrap();
        assert!(lying(&t).is_empty() && found(&t).is_empty());
        t.collect().unwrap();
    }

    // Its tombstone given away, the same row comes once more before the collecting: it is a live one.
    #[test]
    fn a_row_that_comes_again_is_not_taken_out_with_the_one_before() {
        let dir = tempfile::tempdir().unwrap();
        let mut t = open(dir.path(), Some(WAIT));
        write(&t, &["a"], None);
        write(&t, &["a"], Some(1_000));
        t.discard("mail\0a", Some(1_000), false).unwrap();
        write(&t, &["a"], None);
        assert_eq!(lying(&t), ["a"]);
        t.collect().unwrap();
        assert_eq!(lying(&t), ["a"]);
        assert!(t.lookup("mail\0a").unwrap().unwrap().deleted.is_none());
    }

    // The same, and the node ends in between: stopped (it collects) or killed (the next start takes out what is deleted).
    // The row stays with its record, readable for repair and handover; what is deleted stays deleted.
    #[test]
    fn a_row_that_comes_again_outlives_a_stop_and_a_crash() {
        for stopped in [true, false] {
            for next in [Some(WAIT), None] {
                let dir = tempfile::tempdir().unwrap();
                let mut t = open(dir.path(), Some(WAIT));
                write(&t, &["a", "b", "c"], None);
                write(&t, &["a", "b"], Some(1_000));
                t.discard("mail\0a", Some(1_000), false).unwrap();
                write(&t, &["a"], None);
                if stopped {
                    t.collect().unwrap();
                }
                drop(t);
                let t = open(dir.path(), next);
                let why = format!("stopped {stopped}, then {next:?}");
                assert_eq!(lying(&t), ["a", "c"], "{why}");
                assert_eq!(found(&t), ["a", "c"], "{why}");
                let all = t.batch(0, 10, None).unwrap();
                assert_eq!(all.len(), 3, "{why}");
                write_refused(&t, "b");
                write(&t, &["a"], Some(now()));
                t.collect().unwrap();
                assert_eq!(lying(&t), ["c"], "{why}");
                write_refused(&t, "a");
            }
        }
    }

    // Come again and deleted again before the collecting: that one goes too.
    #[test]
    fn a_row_that_comes_again_and_is_deleted_again_goes() {
        let dir = tempfile::tempdir().unwrap();
        let mut t = open(dir.path(), Some(WAIT));
        write(&t, &["a", "b"], None);
        write(&t, &["a"], Some(1_000));
        t.discard("mail\0a", Some(1_000), false).unwrap();
        write(&t, &["a"], None);
        write(&t, &["a"], Some(2_000));
        assert_eq!(found(&t), ["b"]);
        t.collect().unwrap();
        assert_eq!(lying(&t), ["b"]);
        write_refused(&t, "a");
    }

    #[test]
    fn many_deleted_rows_do_not_wait() {
        let dir = tempfile::tempdir().unwrap();
        let t = open(dir.path(), Some(WAIT));
        let ids: Vec<String> = (0..COLLECTED_MOST).map(|i| format!("{i:05}")).collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        write(&t, &ids, None);
        write(&t, &ids[1..], Some(now()));
        assert!(t.collect_due().unwrap() > Instant::now());
        write(&t, &ids[..1], Some(now()));
        assert!(t.collect_due().unwrap() <= Instant::now());
        t.collect().unwrap();
        assert!(lying(&t).is_empty());
    }

    // Taken out before its time or not, a crash at any moment of it: what is deleted stays deleted, what is not stays.
    #[test]
    fn a_crash_around_an_early_taking_out_loses_and_brings_back_nothing() {
        for stage in ["before", "during", "after"] {
            for next in [Some(WAIT), None] {
                let dir = tempfile::tempdir().unwrap();
                let t = open(dir.path(), Some(WAIT));
                let ids: Vec<String> = (0..COLLECTED_MOST + 8).map(|i| format!("{i:05}")).collect();
                let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                let (kept, gone) = ids.split_at(8);
                write(&t, &ids, None);
                write(&t, gone, Some(now()));
                assert!(t.collect_due().unwrap() <= Instant::now(), "due early");
                assert_eq!(lying(&t).len(), ids.len());
                match stage {
                    "before" => {}
                    "during" => {
                        // The half of it, not committed.
                        t.db.execute_batch("BEGIN IMMEDIATE").unwrap();
                        for id in &gone[..gone.len() / 2] {
                            t.tables["mail"].remove(&t.db, id, false).unwrap();
                        }
                    }
                    _ => t.collect().unwrap(),
                }
                drop(t);
                let t = open(dir.path(), next);
                assert_eq!(lying(&t), kept, "{stage}");
                assert_eq!(found(&t), kept, "{stage}");
                write_refused(&t, gone[0]);
                write_refused(&t, gone[gone.len() - 1]);
                assert_eq!(lying(&t), kept, "{stage}");
            }
        }
    }

    #[test]
    fn without_it_a_delete_takes_its_row_out_itself() {
        let dir = tempfile::tempdir().unwrap();
        let t = open(dir.path(), None);
        write(&t, &["a", "b"], None);
        write(&t, &["a"], Some(now()));
        assert_eq!(lying(&t), ["b"]);
        assert!(t.collect_due().is_none());
    }
}
