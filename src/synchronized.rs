use crate::{Result, err, not_connected};
use futures_util::{FutureExt, StreamExt};
use openraft::{
    BasicNode, OptionalSend, Raft, StoredMembership, entry::RaftEntry, storage::*,
    type_config::alias::*,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fmt::Debug,
    ops::{Bound, RangeBounds},
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, RwLock},
    time::Duration,
};
use tokio::sync::watch;
use tonic::codegen::http::HeaderMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Sql {
        base: u64,
        operations: Vec<Operation>,
    },
    Remove(u64),
    Retire {
        id: u64,
        heir: u64,
    },
    SqlNext(Vec<Operation>),
    /// A removal that carries the leader's time of it, so that every member counts from the same moment.
    Removal {
        id: u64,
        at: u64,
    },
    /// An admission as Murmur 0.1 (58fccc4) wrote it: read from a log of that version, applied as `Admitted` with role
    /// `auto`, no markers, issued 0. Never written. Its place in the enum is that version's.
    Admitted01 {
        token: Vec<u8>,
        admitted: u64,
        peer: crate::config::Peer01,
        signer: u64,
        signer_key: Vec<u8>,
        signature: Vec<u8>,
    },
    /// An admission, signed by the leader that took it (`signer`, whose full public key is `signer_key`), with the
    /// authorization it came with (`token`, its SHA-256) and the leader's time of it, so that a join whose answer was
    /// lost can be repeated. The operator authorization itself is checked by the leader before: its pinned keys
    /// are configuration, which members need not share, and applying an entry depends on the log alone.
    Admitted {
        token: Vec<u8>,
        admitted: u64,
        peer: crate::Peer,
        signer: u64,
        signer_key: Vec<u8>,
        signature: Vec<u8>,
        /// When the operator signed the authorization (`Grant::issued`): a role change must be signed later.
        issued: u64,
    },
    /// A member's role and markers (`peer.role`, `peer.markers`), set by an operator authorization for its key and
    /// name that was issued after the one that set them before. Checked by the leader like an admission; applied from
    /// the log alone.
    Grant {
        id: u64,
        key: Vec<u8>,
        role: crate::Role,
        markers: Vec<String>,
        issued: u64,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Operation {
    Ddl(String),
    Changes(#[serde(with = "crate::codec::bytes")] Vec<u8>),
}
impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Sql { .. } | Self::SqlNext(_) => "synced SQL",
            Self::Admitted { .. } | Self::Admitted01 { .. } => "admit",
            Self::Remove(_) | Self::Removal { .. } => "remove",
            Self::Retire { .. } => "retire",
            Self::Grant { .. } => "grant",
        })
    }
}
impl Command {
    // An entry of Murmur 0.1 as this version applies it.
    fn upgraded(self) -> Self {
        match self {
            Self::Admitted01 {
                token,
                admitted,
                peer,
                signer,
                signer_key,
                signature,
            } => Self::Admitted {
                token,
                admitted,
                peer: peer.into(),
                signer,
                signer_key,
                signature,
                issued: 0,
            },
            other => other,
        }
    }
}
openraft::declare_raft_types!(pub C: D=Command,R=bool,Node=BasicNode);
pub type Group = Raft<C, Store>;

#[derive(Clone)]
pub struct Store {
    meta: Arc<Mutex<Connection>>,
    app: Arc<Mutex<Connection>>,
    app_path: PathBuf,
    snapshot_install: Arc<Mutex<()>>,
    snapshot_cache: Arc<Mutex<Option<CachedSnapshot>>>,
    roster: Arc<RwLock<Arc<Roster>>>,
    events: crate::events::Events,
    applied_watch: Arc<watch::Sender<u64>>,
    pub(crate) marks: Arc<Mutex<crate::marks::Marks>>,
    // The version of the member list that each member named in an answer or a request.
    rosters: Arc<Mutex<std::collections::BTreeMap<u64, u64>>>,
    pub(crate) verify: Verifying,
    purger: Arc<Purger>,
}

// Delete purged raft_log rows in small bounded transactions on a dedicated SQLite connection
// (zero busy_timeout) so Raft reads never contend with purge, and Raft writes / WAL checkpoints
// always take priority. In-memory test stores fall back to try_lock on the shared connection.
const PURGE_BATCH_ROWS: usize = 64;
const PURGE_BATCH_BYTES: usize = 512 << 10;
const PURGE_BATCH_PAUSE: Duration = Duration::from_millis(2);
const PURGE_CONTEND_PAUSE: Duration = Duration::from_millis(2);
const PURGE_ERROR_PAUSE: Duration = Duration::from_millis(50);

struct PurgeState {
    pending: bool,
    stop: bool,
    #[cfg(test)]
    paused: bool,
}

enum PurgeStep {
    More,
    Done,
}

struct Purger {
    state: Arc<(Mutex<PurgeState>, Condvar)>,
    meta_path: Option<PathBuf>,
    meta: Arc<Mutex<Connection>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Purger {
    fn new(meta_path: Option<PathBuf>, meta: Arc<Mutex<Connection>>) -> Self {
        Self {
            state: Arc::new((
                Mutex::new(PurgeState {
                    pending: false,
                    stop: false,
                    #[cfg(test)]
                    paused: false,
                }),
                Condvar::new(),
            )),
            meta_path,
            meta,
            thread: Mutex::new(None),
        }
    }

    fn kick(&self) {
        {
            let mut st = self.state.0.lock().unwrap();
            if st.stop {
                return;
            }
            st.pending = true;
            self.state.1.notify_one();
        }
        let mut slot = self.thread.lock().unwrap();
        if slot.is_none() {
            let meta_path = self.meta_path.clone();
            let meta = self.meta.clone();
            let state = self.state.clone();
            match std::thread::Builder::new()
                .name("raft-log-purge".into())
                .spawn(move || purge_loop(meta_path, meta, state))
            {
                Ok(handle) => *slot = Some(handle),
                Err(error) => tracing::warn!(%error, "could not start raft_log purge worker"),
            }
        }
    }

    #[cfg(test)]
    fn set_paused(&self, paused: bool) {
        let mut st = self.state.0.lock().unwrap();
        st.paused = paused;
        self.state.1.notify_all();
    }
}

impl Drop for Purger {
    fn drop(&mut self) {
        {
            let mut st = self.state.0.lock().unwrap_or_else(|e| e.into_inner());
            st.stop = true;
            self.state.1.notify_all();
        }
        if let Some(thread) = self
            .thread
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = thread.join();
        }
    }
}

fn open_purge_connection(path: &std::path::Path) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    // Back off immediately whenever a Raft write or WAL RESTART checkpoint holds the writer lock.
    db.busy_timeout(Duration::ZERO)?;
    db.execute_batch(
        "PRAGMA synchronous=NORMAL;
         PRAGMA wal_autocheckpoint=0;
         PRAGMA journal_size_limit=67108864;",
    )?;
    Ok(db)
}

fn is_sqlite_busy(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

fn purge_loop(
    meta_path: Option<PathBuf>,
    meta: Arc<Mutex<Connection>>,
    state: Arc<(Mutex<PurgeState>, Condvar)>,
) {
    let mut dedicated: Option<Connection> = None;
    let pause = |duration: Duration| {
        let mut st = state.0.lock().unwrap();
        st.pending = true;
        if !st.stop {
            let _ = state.1.wait_timeout(st, duration).unwrap();
        }
    };
    loop {
        {
            let mut st = state.0.lock().unwrap();
            while !st.stop
                && (!st.pending || {
                    #[cfg(test)]
                    {
                        st.paused
                    }
                    #[cfg(not(test))]
                    {
                        false
                    }
                })
            {
                st = state.1.wait(st).unwrap();
            }
            if st.stop {
                return;
            }
            st.pending = false;
        }

        let step = if let Some(ref path) = meta_path {
            if dedicated.is_none() {
                match open_purge_connection(path) {
                    Ok(conn) => dedicated = Some(conn),
                    Err(e) if is_sqlite_busy(&e) => {
                        pause(PURGE_CONTEND_PAUSE);
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not open raft_log purge connection; retrying");
                        pause(PURGE_ERROR_PAUSE);
                        continue;
                    }
                }
            }
            purge_one_batch(dedicated.as_mut().unwrap())
        } else {
            match meta.try_lock() {
                Ok(mut c) => purge_one_batch(&mut c),
                Err(std::sync::TryLockError::WouldBlock) => {
                    pause(PURGE_CONTEND_PAUSE);
                    continue;
                }
                Err(std::sync::TryLockError::Poisoned(_)) => return,
            }
        };

        match step {
            Ok(PurgeStep::More) => pause(PURGE_BATCH_PAUSE),
            Ok(PurgeStep::Done) => {}
            Err(e) if is_sqlite_busy(&e) => pause(PURGE_CONTEND_PAUSE),
            Err(error) => {
                dedicated = None;
                tracing::warn!(%error, "batched raft_log purge failed; retrying");
                pause(PURGE_ERROR_PAUSE);
            }
        }
    }
}

/// Deletes at most one bounded batch of `raft_log` rows with `idx <= purged`.
fn purge_one_batch(c: &mut Connection) -> rusqlite::Result<PurgeStep> {
    let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let purged_bytes: Option<Vec<u8>> = tx
        .query_row("SELECT value FROM raft_meta WHERE key='purged'", [], |r| {
            r.get(0)
        })
        .optional()?;
    let Some(purged_bytes) = purged_bytes else {
        return Ok(PurgeStep::Done);
    };
    let purged: LogIdOf<C> = serde_json::from_slice(&purged_bytes).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
    })?;
    let limit_idx = purged.index.min(i64::MAX as u64) as i64;
    let mut cutoff = None;
    let mut rows_in_batch = 0usize;
    let mut bytes_in_batch = 0usize;
    let mut hit_byte_limit = false;
    {
        let mut stmt = tx.prepare_cached(
            "SELECT idx, length(entry) FROM raft_log WHERE idx<=? ORDER BY idx ASC LIMIT ?",
        )?;
        let mut rows = stmt.query(params![limit_idx, PURGE_BATCH_ROWS as i64])?;
        while let Some(row) = rows.next()? {
            let idx: i64 = row.get(0)?;
            let len = row.get::<_, i64>(1)?.max(0) as usize;
            if rows_in_batch > 0 && bytes_in_batch.saturating_add(len) > PURGE_BATCH_BYTES {
                hit_byte_limit = true;
                break;
            }
            cutoff = Some(idx);
            rows_in_batch += 1;
            bytes_in_batch = bytes_in_batch.saturating_add(len);
        }
    }
    let Some(cutoff) = cutoff else {
        return Ok(PurgeStep::Done);
    };
    tx.execute("DELETE FROM raft_log WHERE idx<=?", [cutoff])?;
    tx.commit()?;
    Ok(if hit_byte_limit || rows_in_batch == PURGE_BATCH_ROWS {
        PurgeStep::More
    } else {
        PurgeStep::Done
    })
}

/// What a node does when a member's word does not check (`[cluster] verify`), how often it did not, and when each
/// distinct line was last logged.
#[derive(Clone, Default)]
pub(crate) struct Verifying(Arc<VerifyState>);
// Whether to refuse (`enforce`), the warnings counted, and when each line was logged last.
type VerifyState = (
    std::sync::atomic::AtomicBool,
    std::sync::atomic::AtomicU64,
    Mutex<std::collections::HashMap<String, std::time::Instant>>,
);
impl Verifying {
    #[cfg(test)]
    pub(crate) fn enforcing() -> Self {
        let v = Self::default();
        v.set(crate::config::Verify::Enforce);
        v
    }
    pub(crate) fn set(&self, mode: crate::config::Verify) {
        self.0.0.store(
            mode == crate::config::Verify::Enforce,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    /// A member's word that does not check (`what`: what, and of which member): whether to refuse it. The count goes
    /// up either way; with `warn` the word is taken as before. Either way one line in the log, the same line at most every
    /// 10 minutes (a member without an authorization is met at every handshake).
    pub(crate) fn refuses(&self, what: std::fmt::Arguments) -> bool {
        let enforce = self.0.0.load(std::sync::atomic::Ordering::Relaxed);
        self.0.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let line = what.to_string();
        let now = std::time::Instant::now();
        let mut logged = self.0.2.lock().unwrap();
        if logged
            .get(&line)
            .is_none_or(|at| now.duration_since(*at) >= Duration::from_secs(600))
        {
            match enforce {
                true => tracing::warn!("mesh verify: refused: {line}"),
                false => {
                    tracing::warn!("mesh verify warning (taken, as verify = \"warn\"): {line}")
                }
            }
            if logged.len() > 1024 {
                logged.clear();
            }
            logged.insert(line, now);
        }
        enforce
    }
    /// How many words did not check since the start (taken with `warn`, refused with `enforce`).
    pub(crate) fn enforced(&self) -> bool {
        self.0.0.load(std::sync::atomic::Ordering::Relaxed)
    }
    pub(crate) fn warnings(&self) -> u64 {
        self.0.1.load(std::sync::atomic::Ordering::Relaxed)
    }
}

// Meta key: this node's own operator authorization.
const CREDENTIAL: &str = "credential";

// The layout of this data dir's member records and log (meta "format"); Murmur 0.1 wrote none.
const FORMAT: u64 = 2;
fn encode_meta(v: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(err)
}
fn meta<T: DeserializeOwned>(c: &Connection, k: &str) -> Result<Option<T>> {
    let bytes: Option<Vec<u8>> = c
        .query_row("SELECT value FROM raft_meta WHERE key=?", [k], |r| r.get(0))
        .optional()
        .map_err(err)?;
    bytes
        .map(|b| serde_json::from_slice(&b).map_err(err))
        .transpose()
}
fn set(c: &Connection, k: &str, v: &impl Serialize) -> Result<()> {
    c.execute(
        "REPLACE INTO raft_meta VALUES (?,?)",
        params![k, encode_meta(v)?],
    )
    .map_err(err)?;
    Ok(())
}

/// Stores (by their app.db) whose snapshot installation waits until taken out again; `true` once one waits.
#[cfg(test)]
pub(crate) static HOLD_INSTALLS: Mutex<std::collections::BTreeMap<PathBuf, bool>> =
    Mutex::new(std::collections::BTreeMap::new());

#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    sql_index: u64,
    roster: Option<Roster>,
    // The roster may be newer than the image: taken over from another member, valid through this index.
    roster_through: Option<u64>,
}

impl Store {
    /// Whether Murmur 0.1 ran this data dir last: it has a member list and no format mark. Marks it as this version's
    /// (a new data dir too), so that the answer is true once.
    pub(crate) fn take_01(&self) -> Result<bool> {
        let c = self.meta.lock().unwrap();
        let marked = meta::<u64>(&c, "format")?.is_some();
        let members = meta::<serde_json::Value>(&c, "roster")?
            .is_some_and(|r| r["peers"].as_object().is_some_and(|p| !p.is_empty()));
        set(&c, "format", &FORMAT)?;
        Ok(!marked && members)
    }
    pub fn events(&self) -> &crate::events::Events {
        &self.events
    }
    pub fn subscribe(&self, table: &str) -> crate::RowEvents {
        self.events().subscribe(table)
    }
    pub fn init_at(app_path: PathBuf, c: Connection, mut app: Connection) -> Result<Self> {
        // OpenRaft acknowledges log and vote persistence after the metadata commit.
        // The application commit must also survive before its applied index advances.
        c.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA wal_autocheckpoint=0;
             PRAGMA journal_size_limit=67108864;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS raft_meta(key TEXT PRIMARY KEY,value BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS raft_log(idx INTEGER PRIMARY KEY,entry BLOB NOT NULL);",
        )
        .map_err(err)?;
        app.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA wal_autocheckpoint=0;
             PRAGMA journal_size_limit=67108864;
             PRAGMA busy_timeout=5000;
             PRAGMA foreign_keys=ON;",
        )
        .map_err(err)?;
        {
            let path = &app_path;
            // The image already carries the SQL index. After a crash publish it
            // only if the matching Raft metadata transaction committed.
            let pending = path.with_added_extension("pending");
            let tmp = pending.with_added_extension("tmp");
            match std::fs::remove_file(tmp) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            if pending.exists() {
                let source =
                    Connection::open_with_flags(&pending, OpenFlags::SQLITE_OPEN_READ_ONLY)
                        .map_err(err)?;
                if database_index(&source)? == meta(&c, "sql_index")?.unwrap_or(0) {
                    copy_database(&source, &mut app)?;
                }
                remove_installed_image(&pending);
            }
        }
        let marks = crate::marks::Marks::load(&c)?;
        let initial_roster: Roster = meta(&c, "roster")?.unwrap_or_default();
        let initial_applied = applied(&c)?.0.map_or(0, |id| id.index);
        let has_unpurged = match meta::<LogIdOf<C>>(&c, "purged")? {
            Some(p) => c
                .query_row(
                    "SELECT 1 FROM raft_log WHERE idx<=? LIMIT 1",
                    [p.index.min(i64::MAX as u64) as i64],
                    |_| Ok(()),
                )
                .optional()
                .map_err(err)?
                .is_some(),
            None => false,
        };
        let meta_path = c.path().filter(|p| !p.is_empty()).map(PathBuf::from);
        let meta = Arc::new(Mutex::new(c));
        let purger = Arc::new(Purger::new(meta_path, meta.clone()));
        if has_unpurged {
            purger.kick();
        }
        Ok(Self {
            meta,
            app: Arc::new(Mutex::new(app)),
            app_path,
            snapshot_install: Default::default(),
            snapshot_cache: Default::default(),
            roster: Arc::new(RwLock::new(Arc::new(initial_roster))),
            events: Default::default(),
            applied_watch: Arc::new(watch::Sender::new(initial_applied)),
            marks: Arc::new(Mutex::new(marks)),
            rosters: Default::default(),
            verify: Default::default(),
            purger,
        })
    }

    /// A member as a warning names it: its name and key id, as the member list has them.
    pub(crate) fn member_label(&self, id: u64) -> String {
        match self.roster().peers.get(&id) {
            Some(p) => format!(
                "{} ({})",
                p.name,
                p.key.iter().map(|b| format!("{b:02x}")).collect::<String>()
            ),
            None => format!("{id:x} (not in the member list)"),
        }
    }
    /// The operator authorization this node joined with: shown in its certificate, so that members that did not know
    /// it before can tell an operator let it in.
    pub(crate) fn credential(&self) -> Result<Option<crate::auth::Authorization>> {
        meta(&self.meta.lock().unwrap(), CREDENTIAL)
    }
    pub(crate) fn set_credential(&self, authorization: &crate::auth::Authorization) -> Result<()> {
        set(&self.meta.lock().unwrap(), CREDENTIAL, authorization)
    }

    /// Once Raft is running, a busy writer is a stall, not a storage failure.
    /// SQLite runs this on the blocking storage thread, before it acquires
    /// the lock. Never re-run a partially applied batch or its responders.
    pub fn wait_for_writers_until_stop(&self, stop: &watch::Receiver<bool>) -> Result<()> {
        for db in [&self.meta, &self.app] {
            let stop = stop.clone();
            db.lock()
                .unwrap()
                .busy_handler(Some(move |attempt: i32| {
                    if *stop.borrow() || stop.has_changed().is_err() {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis((attempt as u64 + 1).min(50)));
                    true
                }))
                .map_err(err)?;
        }
        Ok(())
    }

    /// Keeps this store from applying anything while the guard lives.
    #[cfg(test)]
    pub(crate) fn hold_apply(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.meta.lock().unwrap()
    }

    pub fn applied_index(&self) -> u64 {
        *self.applied_watch.borrow()
    }

    pub async fn wait_applied(
        &self,
        index: u64,
        budget: Duration,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let mut rx = self.applied_watch.subscribe();
        tokio::select! {
            biased;
            res = tokio::time::timeout(budget, rx.wait_for(|&applied| applied >= index)) => {
                match res {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(_)) => Err(not_connected("store closed while waiting for local apply")),
                    Err(_) => Err(not_connected(format!(
                        "follower apply timed out waiting for log index {index}"
                    ))),
                }
            }
            _ = stop.wait_for(|stopped| *stopped) => Err(not_connected("node stopped while waiting for local apply")),
        }
    }

    // Each request sees the successful prefix in one speculative transaction.
    // Stop at the first error: even ON CONFLICT ROLLBACK cannot invalidate the
    // changesets already captured. The remaining requests see the committed prefix.
    pub async fn prepare_group(
        &self,
        requests: Vec<Arc<crate::value::Statements>>,
    ) -> Result<(Vec<Command>, Vec<Result<crate::value::Results>>)> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let meta_db = store.meta.lock().unwrap();
            let base = meta(&meta_db, "sql_index")?.unwrap_or(0);
            let mut app = store.app.lock().unwrap();
            drop(meta_db);
            app.execute_batch("BEGIN IMMEDIATE").map_err(err)?;
            let mut commands = Vec::new();
            let mut replies = Vec::new();
            let mut bytes = 0;
            for statements in requests {
                match prepare_sql(&mut app, &statements) {
                    Ok((operations, result)) => {
                        bytes += operations
                            .iter()
                            .map(|op| match op {
                                Operation::Ddl(sql) => sql.len(),
                                Operation::Changes(b) => b.len(),
                            })
                            .sum::<usize>();
                        commands.push(if commands.is_empty() {
                            Command::Sql { base, operations }
                        } else {
                            Command::SqlNext(operations)
                        });
                        replies.push(Ok(result));
                        // Bound speculative state independently of the streaming replication page.
                        if bytes >= 4 << 20 {
                            break;
                        }
                    }
                    Err(e) => {
                        replies.push(Err(e));
                        break;
                    }
                }
            }
            if !app.is_autocommit() {
                app.execute_batch("ROLLBACK").map_err(err)?;
            }
            Ok((commands, replies))
        })
        .await
        .map_err(err)?
    }
}

fn prepare_sql(
    db: &mut Connection,
    statements: &crate::value::Statements,
) -> Result<(Vec<Operation>, crate::value::Results)> {
    use rusqlite::fallible_iterator::FallibleIterator;
    use rusqlite::hooks::{AuthAction::*, AuthContext, Authorization};
    let ddl = Arc::new(std::sync::atomic::AtomicBool::new(false));
    use std::sync::atomic::Ordering::Relaxed;
    let internal = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let extracting = internal.clone();
    let flag = ddl.clone();
    db.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
        Savepoint {
            savepoint_name: "changeset",
            ..
        } if extracting.load(Relaxed) => Authorization::Allow,
        Pragma {
            pragma_name: "table_xinfo",
            ..
        } => Authorization::Allow,
        Attach { .. }
        | Detach { .. }
        | Pragma { .. }
        | Transaction { .. }
        | Savepoint { .. }
        | CreateVtable { .. }
        | DropVtable { .. }
        | Analyze { .. } => Authorization::Deny,
        _ if ctx.database_name == Some("temp") => Authorization::Deny,
        CreateTable { .. }
        | AlterTable { .. }
        | DropTable { .. }
        | CreateIndex { .. }
        | DropIndex { .. }
        | CreateTrigger { .. }
        | DropTrigger { .. }
        | CreateView { .. }
        | DropView { .. } => {
            flag.store(true, Relaxed);
            Authorization::Allow
        }
        _ => Authorization::Allow,
    }))
    .map_err(err)?;
    let result = (|| {
        let mut operations = Vec::new();
        let mut results = Vec::new();
        let mut capture = None;
        let flush = |capture: Capture, ops: &mut Vec<Operation>| {
            internal.store(true, Relaxed);
            let result = capture.finish(ops);
            internal.store(false, Relaxed);
            result
        };
        for (sql, args) in statements {
            let mut returned = Vec::new();
            let mut changes = 0;
            let mut batch = rusqlite::Batch::new(db, sql);
            let mut offset = 0;
            loop {
                ddl.store(false, Relaxed);
                let Some(mut stmt) = batch.next().map_err(err)? else {
                    break;
                };
                let is_ddl = ddl.load(Relaxed);
                if is_ddl {
                    if let Some(c) = capture.take() {
                        flush(c, &mut operations)?;
                    }
                } else if capture.is_none() {
                    capture = Some(Capture::new(db)?);
                }
                let end = offset + stmt.parameter_count();
                let params = args
                    .get(offset..end)
                    .ok_or_else(|| err("missing SQL parameters"))?;
                if is_ddl {
                    validate_ddl(
                        db,
                        &stmt.expanded_sql().ok_or_else(|| err("missing DDL text"))?,
                    )?;
                }
                let cols = stmt.column_count();
                let write = !is_ddl && !stmt.readonly();
                let before = db.total_changes();
                let mut rows = stmt
                    .query(rusqlite::params_from_iter(params.iter().map(|p| &p.0)))
                    .map_err(err)?;
                while let Some(row) = rows.next().map_err(err)? {
                    returned.push(
                        (0..cols)
                            .map(|i| row.get(i).map(crate::value::Bound))
                            .collect::<rusqlite::Result<Vec<_>>>()
                            .map_err(err)?,
                    );
                }
                drop(rows);
                if write && db.total_changes() != before {
                    changes += db.changes();
                }
                if is_ddl {
                    let sql = stmt.expanded_sql().ok_or_else(|| err("missing DDL text"))?;
                    operations.push(Operation::Ddl(sql));
                }
                offset = end;
            }
            if offset != args.len() {
                return Err(err("unused SQL parameters"));
            }
            results.push((changes, returned));
        }
        if let Some(c) = capture {
            flush(c, &mut operations)?;
        }
        // Preparing rolls back instead of committing, so check deferred constraints here.
        let mut deferred = 0;
        let mut unused = 0;
        unsafe {
            Capture::check(rusqlite::ffi::sqlite3_db_status(
                db.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
                &mut deferred,
                &mut unused,
                0,
            ))?;
        }
        if deferred != 0 {
            return Err(err("FOREIGN KEY constraint failed"));
        }
        Ok((operations, results))
    })();
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .map_err(err)?;
    result
}

/// DDL from the log, run under the rules the leader wrote it under (`prepare_sql`): schema of the main database only,
/// nothing that attaches a file, sets a pragma, opens a transaction or savepoint, or names a virtual or temporary
/// table. The log is the leader's word alone: a member that passed for a leader, or a leader that lies, cannot have
/// another member run anything else (an `ATTACH` of a path on its disk, say). `false`: refused, run no further.
fn apply_ddl(app: &Connection, sql: &str, verify: &Verifying, leader: &str) -> Result<bool> {
    use rusqlite::ffi::{SQLITE_OK, sqlite3_set_authorizer};
    // With `verify = "warn"`, what the rules refuse runs as before: from the start again, unguarded.
    app.execute_batch("SAVEPOINT murmur_ddl").map_err(err)?;
    // Through the C API: the log is applied on a borrowed transaction, which rusqlite's own hook needs mutably.
    let set =
        unsafe { sqlite3_set_authorizer(app.handle(), Some(log_ddl_rule), std::ptr::null_mut()) };
    if set != SQLITE_OK {
        let _ = app.execute_batch("ROLLBACK TO murmur_ddl; RELEASE murmur_ddl");
        return Err(err(format!("cannot guard DDL from the log (SQLite {set})")));
    }
    let result = app.execute_batch(sql);
    unsafe { sqlite3_set_authorizer(app.handle(), None, std::ptr::null_mut()) };
    let refused = match result {
        Ok(()) => false,
        // Refused by the rules, or an error that is the statement's own (as `VACUUM` in a transaction, or SQL that
        // does not parse), alike on every member: the leader ran what it wrote, so this is none it wrote.
        Err(rusqlite::Error::SqliteFailure(e, _))
            if matches!(
                e.code,
                rusqlite::ErrorCode::AuthorizationForStatementDenied | rusqlite::ErrorCode::Unknown
            ) =>
        {
            true
        }
        Err(e) => {
            app.execute_batch("ROLLBACK TO murmur_ddl; RELEASE murmur_ddl")
                .map_err(err)?;
            return Err(err(e));
        }
    };
    if !refused {
        app.execute_batch("RELEASE murmur_ddl").map_err(err)?;
        return Ok(true);
    }
    app.execute_batch("ROLLBACK TO murmur_ddl; RELEASE murmur_ddl")
        .map_err(err)?;
    let shown: String = sql.chars().take(80).collect();
    if verify.refuses(format_args!(
        "DDL in the log from leader {leader} the leader's rules refuse: {shown:?}"
    )) {
        return Ok(false);
    }
    app.execute_batch(sql).map_err(err)?;
    Ok(true)
}

// `apply_ddl`'s rules, the ones `prepare_sql` writes DDL under.
unsafe extern "C" fn log_ddl_rule(
    _: *mut std::ffi::c_void,
    action: std::ffi::c_int,
    _: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
    database: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
) -> std::ffi::c_int {
    use rusqlite::ffi::*;
    let refused = matches!(
        action,
        SQLITE_ATTACH
            | SQLITE_DETACH
            | SQLITE_PRAGMA
            | SQLITE_TRANSACTION
            | SQLITE_SAVEPOINT
            | SQLITE_CREATE_VTABLE
            | SQLITE_DROP_VTABLE
            | SQLITE_ANALYZE
            | SQLITE_CREATE_TEMP_INDEX
            | SQLITE_CREATE_TEMP_TABLE
            | SQLITE_CREATE_TEMP_TRIGGER
            | SQLITE_CREATE_TEMP_VIEW
            | SQLITE_DROP_TEMP_INDEX
            | SQLITE_DROP_TEMP_TABLE
            | SQLITE_DROP_TEMP_TRIGGER
            | SQLITE_DROP_TEMP_VIEW
    ) || (!database.is_null()
        && unsafe { std::ffi::CStr::from_ptr(database) }.to_bytes() == b"temp");
    if refused { SQLITE_DENY } else { SQLITE_OK }
}

// EXPLAIN exposes functions evaluated by the DDL itself. Defaults stored in
// the schema are evaluated later, when the leader captures the inserted row.
fn validate_ddl(db: &Connection, sql: &str) -> Result<()> {
    let mut explain = db.prepare(&format!("EXPLAIN {sql}")).map_err(err)?;
    let mut rows = explain.raw_query();
    while let Some(row) = rows.next().map_err(err)? {
        if matches!(
            row.get::<_, String>(1).map_err(err)?.as_str(),
            "Function" | "PureFunc"
        ) {
            let function: String = row.get(5).map_err(err)?;
            let name = function.split('(').next().unwrap_or(&function);
            if matches!(
                name,
                "random"
                    | "randomblob"
                    | "current_timestamp"
                    | "current_date"
                    | "current_time"
                    | "date"
                    | "datetime"
                    | "time"
                    | "strftime"
                    | "julianday"
                    | "unixepoch"
                    | "timediff"
                    | "changes"
                    | "last_insert_rowid"
                    | "total_changes"
            ) {
                return Err(err(format!("synced DDL cannot evaluate {name}")));
            }
        }
    }
    Ok(())
}

// rusqlite's Session does not expose SQLITE_SESSION_OBJCONFIG_ROWID.
// Keep the native handle scoped to the connection and free it on every exit.
struct Capture<'a>(
    std::marker::PhantomData<&'a Connection>,
    *mut rusqlite::ffi::sqlite3_session,
);
impl<'a> Capture<'a> {
    fn new(db: &'a Connection) -> Result<Self> {
        use rusqlite::ffi::*;
        let mut ptr = std::ptr::null_mut();
        unsafe {
            Self::check(sqlite3session_create(
                db.handle(),
                c"main".as_ptr(),
                &mut ptr,
            ))?;
            let session = Self(std::marker::PhantomData, ptr);
            let mut enabled = 1_i32;
            Self::check(sqlite3session_object_config(
                ptr,
                SQLITE_SESSION_OBJCONFIG_ROWID,
                (&raw mut enabled).cast(),
            ))?;
            Self::check(sqlite3session_attach(ptr, std::ptr::null()))?;
            Ok(session)
        }
    }
    fn check(code: i32) -> Result<()> {
        if code == rusqlite::ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(err(rusqlite::ffi::Error::new(code)))
        }
    }
    fn finish(self, operations: &mut Vec<Operation>) -> Result<()> {
        use rusqlite::ffi::*;
        unsafe {
            let mut len = 0;
            let mut bytes = std::ptr::null_mut();
            Self::check(sqlite3session_changeset(self.1, &mut len, &mut bytes))?;
            if len > 0 {
                operations.push(Operation::Changes(
                    std::slice::from_raw_parts(bytes.cast(), len as usize).to_vec(),
                ));
            }
            sqlite3_free(bytes);
        }
        Ok(())
    }
}
impl Drop for Capture<'_> {
    fn drop(&mut self) {
        unsafe { rusqlite::ffi::sqlite3session_delete(self.1) };
    }
}
fn copy_database(source: &Connection, app: &mut Connection) -> Result<()> {
    rusqlite::backup::Backup::new(source, app)
        .map_err(err)?
        .run_to_completion(1024, Duration::ZERO, None)
        .map_err(err)
}
// Keep the existing wire format: postcard (SnapshotHeader, length), followed
// by the raw SQLite image. Only the roster and a transport frame live in RAM.
#[derive(Clone)]
pub(crate) struct SnapshotFile {
    pub(crate) prefix: Vec<u8>,
    pub(crate) path: Arc<tempfile::TempPath>,
}

enum ImageSource {
    Pinned {
        db: Connection,
        header: Box<SnapshotHeader>,
        dir: PathBuf,
    },
    File(SnapshotFile),
}

struct CachedSnapshot {
    key: Vec<u8>,
    source: std::sync::Weak<Mutex<ImageSource>>,
}

#[derive(Clone)]
pub struct SnapshotImage(Arc<Mutex<ImageSource>>);
impl SnapshotImage {
    pub(crate) fn received(prefix: Vec<u8>, path: tempfile::TempPath) -> Self {
        Self(Arc::new(Mutex::new(ImageSource::File(SnapshotFile {
            prefix,
            path: Arc::new(path),
        }))))
    }

    // Building the transfer file is transport work. ENOSPC here propagates
    // through full_snapshot's retryable error path, not OpenRaft's SM worker.
    pub(crate) fn file(&self) -> Result<SnapshotFile> {
        let mut source = self.0.lock().unwrap();
        if let ImageSource::Pinned { db, header, dir } = &*source {
            let path = snapshot_database(db, dir)?;
            let prefix = crate::codec::to_vec(&(header, path.metadata()?.len()))?;
            *source = ImageSource::File(SnapshotFile {
                prefix,
                path: Arc::new(path),
            });
        }
        match &*source {
            ImageSource::File(file) => Ok(file.clone()),
            ImageSource::Pinned { .. } => unreachable!(),
        }
    }

    pub(crate) fn prefix_len(bytes: &[u8]) -> Result<Option<(usize, u64)>> {
        match postcard::take_from_bytes::<(SnapshotHeader, u64)>(bytes) {
            Ok(((_, len), rest)) => Ok(Some((bytes.len() - rest.len(), len))),
            Err(postcard::Error::DeserializeUnexpectedEnd) => Ok(None),
            Err(e) => Err(err(e)),
        }
    }
}

fn snapshot_scratch(data_dir: &std::path::Path) -> Result<tempfile::NamedTempFile> {
    // Target::open reclaims incoming files after SIGKILL.
    let dir = data_dir.join("blobs");
    std::fs::create_dir_all(&dir)?;
    tempfile::Builder::new()
        .prefix("incoming-snapshot-")
        .tempfile_in(dir)
}
fn snapshot_database(app: &Connection, dir: &std::path::Path) -> Result<tempfile::TempPath> {
    let path = snapshot_scratch(dir)?.into_temp_path();
    let mut db = Connection::open(&path).map_err(err)?;
    #[cfg(test)]
    if let Some(pages) = SNAPSHOT_PAGE_LIMIT.get() {
        db.pragma_update(None, "max_page_count", pages)
            .map_err(err)?;
    }
    copy_database(app, &mut db)?;
    // Ship a standalone database readable without a WAL or shared memory file.
    db.execute_batch("PRAGMA journal_mode=DELETE")
        .map_err(err)?;
    Ok(path)
}

#[cfg(test)]
thread_local! {
    // Fault injection on this transfer's thread without exhausting the host.
    static SNAPSHOT_PAGE_LIMIT: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

fn event_id(keys: Vec<crate::Value>) -> Result<String> {
    use crate::Value;
    match keys.as_slice() {
        [Value::Text(s)] => Ok(s.clone()),
        [Value::Integer(n)] => Ok(n.to_string()),
        _ => serde_json::to_string(
            &keys
                .into_iter()
                .map(crate::value::Bound)
                .collect::<Vec<_>>(),
        )
        .map_err(err),
    }
}

// A snapshot replaces the entire database. Compare only subscribed tables,
// and notify after the SQLite backup has committed the replacement.
fn visit_snapshot_rows(
    db: &Connection,
    table: &str,
    mut visit: impl FnMut(crate::RowEvent) -> Result<()>,
) -> Result<()> {
    use crate::{RowEvent, RowEventKind, relation::ident};
    if !db.table_exists(None, table).map_err(err)? {
        return Ok(());
    }
    let mut keys: Vec<String> = db
        .prepare("SELECT name FROM pragma_table_info(?) WHERE pk>0 ORDER BY pk")
        .map_err(err)?
        .query_map([table], |r| r.get(0))
        .map_err(err)?
        .collect::<rusqlite::Result<_>>()
        .map_err(err)?;
    if keys.is_empty() {
        keys.push("rowid".into());
    }
    let key_list = keys.iter().map(|s| ident(s)).collect::<Vec<_>>().join(",");
    let mut stmt = db
        .prepare(&format!("SELECT {key_list},* FROM {}", ident(table)))
        .map_err(err)?;
    let names: Vec<_> = stmt
        .column_names()
        .skip(keys.len())
        .map(str::to_owned)
        .collect();
    let mut rows = stmt.query([]).map_err(err)?;
    while let Some(row) = rows.next().map_err(err)? {
        let id = event_id(
            (0..keys.len())
                .map(|i| row.get(i))
                .collect::<rusqlite::Result<_>>()
                .map_err(err)?,
        )?;
        let columns = names
            .iter()
            .enumerate()
            .map(|(i, k)| Ok((k.clone(), row.get(i + keys.len())?)))
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        visit(RowEvent {
            table: table.into(),
            id,
            kind: RowEventKind::Inserted,
            columns,
        })?;
    }
    Ok(())
}

fn snapshot_rows(
    db: &Connection,
    table: &str,
) -> Result<std::collections::BTreeMap<String, crate::RowEvent>> {
    let mut rows = std::collections::BTreeMap::new();
    visit_snapshot_rows(db, table, |row| {
        rows.insert(row.id.clone(), row);
        Ok(())
    })?;
    Ok(rows)
}

// Compare by the API's event ID even if the snapshot changed a table's keys
// or columns. This disk-only index bounds scratch memory to a row and SQLite's
// page cache; DELETE events need no copy of their former payload.
fn publish_snapshot_changes(
    data_dir: &std::path::Path,
    before: &Connection,
    after: &Connection,
    events: &crate::events::Events,
) -> Result<()> {
    let tables = events.watched_tables();
    if tables.is_empty() {
        return Ok(());
    }
    let scratch = snapshot_scratch(data_dir)?;
    let mut spool = Connection::open(scratch.path()).map_err(err)?;
    spool
        .execute_batch(
            "PRAGMA cache_size=-1024; PRAGMA journal_mode=OFF;
        CREATE TABLE diff(t TEXT,id TEXT,old BLOB,new BLOB,PRIMARY KEY(t,id)) WITHOUT ROWID",
        )
        .map_err(err)?;
    let tx = spool.transaction().map_err(err)?;
    for table in &tables {
        for (db, sql) in [
            (
                before,
                "INSERT INTO diff(t,id,old) VALUES(?,?,?) ON CONFLICT(t,id) DO UPDATE SET old=excluded.old",
            ),
            (
                after,
                "INSERT INTO diff(t,id,new) VALUES(?,?,?) ON CONFLICT(t,id) DO UPDATE SET new=excluded.new",
            ),
        ] {
            let mut insert = tx.prepare_cached(sql).map_err(err)?;
            visit_snapshot_rows(db, table, |event| {
                let cols: Vec<_> = event
                    .columns
                    .into_iter()
                    .map(|(name, v)| (name, crate::value::Bound(v)))
                    .collect();
                insert
                    .execute(params![table, event.id, crate::codec::to_vec(&cols)?])
                    .map_err(err)?;
                Ok(())
            })?;
        }
    }
    tx.commit().map_err(err)?;
    let mut q = spool.prepare("SELECT t,id,new FROM diff WHERE t=? AND (new IS NULL)=? AND old IS NOT new ORDER BY id").map_err(err)?;
    for table in tables {
        for deleted in [false, true] {
            let mut rows = q.query(params![table, deleted]).map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                let new: Option<Vec<u8>> = row.get(2).map_err(err)?;
                let (kind, columns) = if let Some(bytes) = new {
                    let cols: Vec<(String, crate::value::Bound)> =
                        crate::codec::from_slice(&bytes)?;
                    (
                        crate::RowEventKind::Inserted,
                        cols.into_iter().map(|(k, v)| (k, v.0)).collect(),
                    )
                } else {
                    (crate::RowEventKind::Deleted, Vec::new())
                };
                events.send(crate::RowEvent {
                    table: row.get(0).map_err(err)?,
                    id: row.get(1).map_err(err)?,
                    kind,
                    columns,
                });
            }
        }
    }
    Ok(())
}

type WatchedRows =
    std::collections::BTreeMap<String, std::collections::BTreeMap<String, crate::RowEvent>>;

fn watched_rows(db: &Connection, events: &crate::events::Events) -> Result<WatchedRows> {
    events
        .watched_tables()
        .into_iter()
        .map(|table| Ok((table.clone(), snapshot_rows(db, &table)?)))
        .collect()
}

fn diff_rows(before: WatchedRows, after: &Connection) -> Result<Vec<crate::RowEvent>> {
    let mut pending = Vec::new();
    for (table, mut previous) in before {
        for (id, event) in snapshot_rows(after, &table)? {
            if previous.remove(&id).as_ref() != Some(&event) {
                pending.push(event);
            }
        }
        for mut removed in previous.into_values() {
            removed.columns.clear();
            removed.kind = crate::RowEventKind::Deleted;
            pending.push(removed);
        }
    }
    Ok(pending)
}

fn changeset_events(
    db: &Connection,
    bytes: &[u8],
    subscriptions: &crate::events::Events,
    pending: &mut Vec<crate::RowEvent>,
) -> Result<()> {
    use crate::{RowEvent, RowEventKind, Value, relation::ident};
    use fallible_streaming_iterator::FallibleStreamingIterator;
    use rusqlite::hooks::Action;
    let mut input = bytes;
    let reader: &mut dyn std::io::Read = &mut input;
    let mut iter = rusqlite::session::ChangesetIter::start_strm(&reader).map_err(err)?;
    while let Some(change) = iter.next().map_err(err)? {
        let op = change.op().map_err(err)?;
        let table = op.table_name();
        if !subscriptions.listening(table) {
            continue;
        }
        let stmt = db
            .prepare_cached(&format!("SELECT * FROM {} LIMIT 0", ident(table)))
            .map_err(err)?;
        let names: Vec<_> = stmt.column_names().collect();
        let pk = change.pk().map_err(err)?;
        // SQLite's session extension prepends rowid for tables with an implicit key.
        let offset = usize::from(pk.len() == names.len() + 1);
        let mut keys = Vec::new();
        let mut where_terms = Vec::new();
        for (i, &position) in pk.iter().enumerate().filter(|(_, p)| **p != 0) {
            let value: Value = if op.code() == Action::SQLITE_INSERT {
                change.new_value(i)
            } else {
                change.old_value(i)
            }
            .map_err(err)?
            .try_into()
            .map_err(err)?;
            let key = if offset == 1 && i == 0 {
                "rowid"
            } else {
                names[i - offset]
            };
            where_terms.push(format!("{} IS ?", ident(key)));
            keys.push((position, value));
        }
        let deleted = op.code() == Action::SQLITE_DELETE;
        let columns = if deleted {
            Vec::new()
        } else {
            let sql = format!(
                "SELECT * FROM {} WHERE {}",
                ident(table),
                where_terms.join(" AND ")
            );
            db.query_row(
                &sql,
                rusqlite::params_from_iter(keys.iter().map(|(_, v)| v)),
                |r| {
                    names
                        .iter()
                        .enumerate()
                        .map(|(i, n)| Ok((n.to_string(), r.get(i)?)))
                        .collect()
                },
            )
            .map_err(err)?
        };
        keys.sort_by_key(|k| k.0);
        let id = event_id(keys.into_iter().map(|(_, v)| v).collect())?;
        pending.push(RowEvent {
            table: table.into(),
            id,
            kind: if deleted {
                RowEventKind::Deleted
            } else {
                RowEventKind::Inserted
            },
            columns,
        });
    }
    Ok(())
}

fn database_index(db: &Connection) -> Result<u64> {
    let high: i32 = db
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .map_err(err)?;
    let low: i32 = db
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(err)?;
    Ok(u64::from(high as u32) << 32 | u64::from(low as u32))
}

fn remove_installed_image(pending: &std::path::Path) {
    if let Err(error) = std::fs::remove_file(pending) {
        tracing::warn!(%error, path = %pending.display(), "installed snapshot; recovery image retained");
    }
}

fn pin_database(path: &std::path::Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(err)?;
    db.execute_batch("BEGIN; SELECT rootpage FROM sqlite_schema LIMIT 1")
        .map_err(err)?;
    Ok(db)
}
fn apply_sql(
    app: &Connection,
    index: u64,
    operations: Vec<Operation>,
    events: &crate::events::Events,
    pending: &mut Vec<crate::RowEvent>,
    verify: &Verifying,
    leader: &str,
) -> Result<bool> {
    // Store the 64-bit index in SQLite's two application-owned header fields.
    // A crash after this commit but before raft_meta commits replays the same entry.
    if database_index(app)? >= index {
        return Ok(true);
    }
    // A command with DDL the rules refuse (`apply_ddl`) changes nothing: every member that applies it refuses it alike,
    // so they stay the same, and none stops applying the log for it.
    app.execute_batch("SAVEPOINT murmur_apply").map_err(err)?;
    match apply_operations(app, index, operations, events, pending, verify, leader) {
        Ok(true) => {
            app.execute_batch("RELEASE murmur_apply").map_err(err)?;
            Ok(true)
        }
        // As an empty command: its index is taken (here and in the SQL index), so a replay after a crash finds it
        // done like any other, and the commands after it chain on it alike on every member.
        Ok(false) => {
            app.execute_batch("ROLLBACK TO murmur_apply; RELEASE murmur_apply")
                .map_err(err)?;
            app.pragma_update(None, "application_id", (index >> 32) as i32)
                .map_err(err)?;
            app.pragma_update(None, "user_version", index as i32)
                .map_err(err)?;
            tracing::error!(
                index,
                "refused DDL in the log: the command at this index changes nothing"
            );
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

// `apply_sql` within its savepoint; `false`: DDL the rules refuse, nothing of the command to keep.
fn apply_operations(
    app: &Connection,
    index: u64,
    operations: Vec<Operation>,
    events: &crate::events::Events,
    pending: &mut Vec<crate::RowEvent>,
    verify: &Verifying,
    leader: &str,
) -> Result<bool> {
    use rusqlite::config::DbConfig::*;
    use rusqlite::session::ConflictAction::SQLITE_CHANGESET_ABORT;
    let first_pending = pending.len();
    // DDL can create, rename or drop populated tables outside a changeset.
    let before = operations
        .iter()
        .any(|op| matches!(op, Operation::Ddl(_)))
        .then(|| watched_rows(app, events))
        .transpose()?;
    for op in &operations {
        match op {
            Operation::Ddl(sql) => {
                if !apply_ddl(app, sql, verify, leader)? {
                    pending.truncate(first_pending);
                    return Ok(false);
                }
            }
            Operation::Changes(bytes) => {
                app.set_db_config(SQLITE_DBCONFIG_ENABLE_TRIGGER, false)
                    .map_err(err)?;
                app.set_db_config(SQLITE_DBCONFIG_ENABLE_FKEY, false)
                    .map_err(err)?;
                let result =
                    app.apply_strm(&mut bytes.as_slice(), None::<fn(&str) -> bool>, |_, _| {
                        SQLITE_CHANGESET_ABORT
                    });
                app.set_db_config(SQLITE_DBCONFIG_ENABLE_FKEY, true)
                    .map_err(err)?;
                app.set_db_config(SQLITE_DBCONFIG_ENABLE_TRIGGER, true)
                    .map_err(err)?;
                result.map_err(err)?;
            }
        }
    }
    app.pragma_update(None, "application_id", (index >> 32) as i32)
        .map_err(err)?;
    app.pragma_update(None, "user_version", index as i32)
        .map_err(err)?;
    if let Some(before) = before {
        pending.extend(diff_rows(before, app)?);
    } else if !events.watched_tables().is_empty() {
        for op in operations {
            if let Operation::Changes(bytes) = op {
                changeset_events(app, &bytes, events, pending)?;
            }
        }
    }
    Ok(true)
}

impl Store {
    async fn log_entries(
        &self,
        r: impl RangeBounds<u64>,
        max_bytes: usize,
    ) -> Result<Vec<EntryOf<C>>> {
        let lo = match r.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(n) => *n,
            Bound::Excluded(n) => n.saturating_add(1),
        };
        let hi = match r.end_bound() {
            Bound::Unbounded => i64::MAX as u64,
            Bound::Included(n) => *n,
            Bound::Excluded(0) => return Ok(vec![]),
            Bound::Excluded(n) => n - 1,
        };
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || {
            let c = meta_db.lock().unwrap();
            let lo = match meta::<LogIdOf<C>>(&c, "purged")? {
                Some(p) => match p.index.checked_add(1) {
                    Some(min) => lo.max(min),
                    None => return Ok(vec![]),
                },
                None => lo,
            };
            let hi = hi.min(i64::MAX as u64);
            if lo > hi {
                return Ok(vec![]);
            }
            let mut s = c
                .prepare_cached("SELECT entry FROM raft_log WHERE idx BETWEEN ? AND ? ORDER BY idx")
                .map_err(err)?;
            let mut rows = s.query(params![lo as i64, hi as i64]).map_err(err)?;
            let mut remaining = max_bytes;
            let mut entries = Vec::new();
            while let Some(row) = rows.next().map_err(err)? {
                let bytes = row.get_ref(0).map_err(err)?.as_blob().map_err(err)?;
                if !entries.is_empty() && bytes.len() > remaining {
                    break;
                }
                entries.push(crate::codec::from_slice(bytes)?);
                remaining = remaining.saturating_sub(bytes.len());
            }
            Ok(entries)
        })
        .await
        .map_err(err)?
    }
}
impl RaftLogReader<C> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        r: R,
    ) -> Result<Vec<EntryOf<C>>> {
        self.log_entries(r, usize::MAX).await
    }
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> Result<Vec<EntryOf<C>>> {
        // A stream can pipeline pages. Keep a large changeset on its own
        // rather than making the next application wait behind a megabyte.
        self.log_entries(start..end, crate::mesh::APPEND_FRAME)
            .await
    }
    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || meta(&meta_db.lock().unwrap(), "vote"))
            .await
            .map_err(err)?
    }
}
impl RaftLogStorage<C> for Store {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn get_log_state(&mut self) -> Result<LogState<C>> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || {
            let c = meta_db.lock().unwrap();
            let last_purged_log_id: Option<LogIdOf<C>> = meta(&c, "purged")?;
            let bytes: Option<Vec<u8>> = match last_purged_log_id {
                Some(p) if p.index >= i64::MAX as u64 => None,
                _ => c
                    .query_row(
                        "SELECT entry FROM raft_log WHERE idx>? ORDER BY idx DESC LIMIT 1",
                        [last_purged_log_id.map_or(-1, |l| l.index as i64)],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(err)?,
            };
            let last_log_id = bytes
                .map(|b| crate::codec::from_slice::<EntryOf<C>>(&b).map(|e| e.log_id()))
                .transpose()?
                .or(last_purged_log_id);
            Ok(LogState {
                last_log_id,
                last_purged_log_id,
            })
        })
        .await
        .map_err(err)?
    }
    async fn save_vote(&mut self, v: &VoteOf<C>) -> Result<()> {
        let meta_db = self.meta.clone();
        let v = *v;
        tokio::task::spawn_blocking(move || set(&meta_db.lock().unwrap(), "vote", &v))
            .await
            .map_err(err)?
    }
    async fn save_committed(&mut self, v: Option<LogIdOf<C>>) -> Result<()> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || set(&meta_db.lock().unwrap(), "commit", &v))
            .await
            .map_err(err)?
    }
    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || Ok(meta(&meta_db.lock().unwrap(), "commit")?.flatten()))
            .await
            .map_err(err)?
    }
    async fn append<I>(&mut self, entries: I, cb: IOFlushed<C>) -> Result<()>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let meta_db = self.meta.clone();
        let batch: Vec<EntryOf<C>> = entries.into_iter().collect();
        tokio::task::spawn_blocking(move || {
            let result = (|| {
                let mut c = meta_db.lock().unwrap();
                let tx = c.transaction().map_err(err)?;
                {
                    let mut stmt = tx
                        .prepare_cached("REPLACE INTO raft_log VALUES (?,?)")
                        .map_err(err)?;
                    for e in batch {
                        stmt.execute(params![e.log_id().index as i64, crate::codec::to_vec(&e)?])
                            .map_err(err)?;
                    }
                }
                tx.commit().map_err(err)
            })();
            cb.io_completed(result.as_ref().map(|_| ()).map_err(err));
            result
        })
        .await
        .map_err(err)?
    }
    async fn truncate_after(&mut self, id: Option<LogIdOf<C>>) -> Result<()> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || {
            let mut c = meta_db.lock().unwrap();
            let tx = c
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(err)?;
            let purged = meta::<LogIdOf<C>>(&tx, "purged")?;
            let after = match (id, purged) {
                (Some(l), Some(p)) => l.index.max(p.index).min(i64::MAX as u64) as i64,
                (Some(l), None) => l.index.min(i64::MAX as u64) as i64,
                (None, Some(p)) => p.index.min(i64::MAX as u64) as i64,
                (None, None) => -1,
            };
            tx.execute("DELETE FROM raft_log WHERE idx>?", [after])
                .map_err(err)?;
            tx.commit().map_err(err)
        })
        .await
        .map_err(err)?
    }
    async fn purge(&mut self, id: LogIdOf<C>) -> Result<()> {
        let meta_db = self.meta.clone();
        let purger = self.purger.clone();
        tokio::task::spawn_blocking(move || {
            {
                let mut c = meta_db.lock().unwrap();
                let tx = c
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .map_err(err)?;
                if meta::<LogIdOf<C>>(&tx, "purged")?.is_none_or(|p| p < id) {
                    set(&tx, "purged", &id)?;
                    tx.commit().map_err(err)?;
                }
            }
            purger.kick();
            Ok(())
        })
        .await
        .map_err(err)?
    }
}

type Applied = (Option<LogIdOf<C>>, StoredMembershipOf<C>);
fn applied(c: &Connection) -> Result<Applied> {
    Ok((meta(c, "applied")?, meta(c, "members")?.unwrap_or_default()))
}

impl RaftSnapshotBuilder<C> for Store {
    type SnapshotData = SnapshotImage;
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<C, SnapshotImage>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            // Serialize the pin with snapshot installation, whose database copy runs off meta.
            let _install = store.snapshot_install.lock().unwrap();
            let c = store.meta.lock().unwrap();
            let (last_log_id, last_membership) = applied(&c)?;
            let header = SnapshotHeader {
                sql_index: meta(&c, "sql_index")?.unwrap_or(0),
                roster: meta(&c, "roster")?,
                roster_through: meta(&c, "roster_through")?,
            };
            let meta = SnapshotMeta {
                last_log_id,
                last_membership,
            };
            let key = crate::codec::to_vec(&(&meta, &header))?;
            let mut cache = store.snapshot_cache.lock().unwrap();
            let source = if let Some(existing) = cache.as_ref()
                && existing.key == key
                && let Some(source) = existing.source.upgrade()
            {
                source
            } else {
                let source = Arc::new(Mutex::new(ImageSource::Pinned {
                    db: pin_database(&store.app_path)?,
                    header: Box::new(header),
                    dir: store.app_path.parent().unwrap().into(),
                }));
                *cache = Some(CachedSnapshot {
                    key,
                    source: Arc::downgrade(&source),
                });
                source
            };
            Ok(Snapshot {
                meta,
                snapshot: SnapshotImage(source),
            })
        })
        .await
        .map_err(err)?
    }
}

impl RaftStateMachine<C> for Store {
    type SnapshotData = SnapshotImage;
    type SnapshotBuilder = Self;
    async fn applied_state(&mut self) -> Result<Applied> {
        let meta_db = self.meta.clone();
        tokio::task::spawn_blocking(move || applied(&meta_db.lock().unwrap()))
            .await
            .map_err(err)?
    }
    async fn apply<S>(&mut self, mut entries: S) -> Result<()>
    where
        S: futures_util::Stream<Item = Result<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        while let Some(first) = entries.next().await {
            let mut batch = vec![first?];
            while let Some(Some(next)) = entries.next().now_or_never() {
                batch.push(next?);
            }
            let store = self.clone();
            tokio::task::spawn_blocking(move || {
                let mut c = store.meta.lock().unwrap();
                let mut app = store.app.lock().unwrap();
                // RESTART checkpoints can briefly hold either WAL's writer lock.
                // A deferred read-to-write upgrade can fail immediately with BUSY,
                // which Raft treats as a fatal apply error. Reserve both slots in
                // the same order as the connection locks, before reading.
                let immediate = rusqlite::TransactionBehavior::Immediate;
                let tx = c.transaction_with_behavior(immediate).map_err(err)?;
                let app_tx = app.transaction_with_behavior(immediate).map_err(err)?;
                let _subscriptions = store.events.writing();
                let mut updated_roster = None;
                let mut pending = Vec::new();
                let mut replies = Vec::new();
                let last = batch.last().unwrap().0.log_id();
                for (e, reply) in batch {
                    let id = e.log_id();
                    use openraft::impls::EntryPayload::*;
                    let mut apply = |base: u64, operations: Vec<Operation>| -> Result<bool> {
                        if base != meta(&tx, "sql_index")?.unwrap_or(0) {
                            Ok(false)
                        } else {
                            let applied = apply_sql(
                                &app_tx,
                                id.index,
                                operations,
                                &store.events,
                                &mut pending,
                                &store.verify,
                                &store.member_label(id.leader_id.node_id),
                            )?;
                            set(&tx, "sql_index", &id.index)?;
                            Ok(applied)
                        }
                    };
                    let won = match e.payload {
                        Blank => true,
                        Membership(m) => {
                            set(&tx, "members", &StoredMembership::new(Some(id), m))?;
                            true
                        }
                        Normal(Command::Sql { base, operations }) => apply(base, operations)?,
                        // client_write_many admits consecutive entries atomically. A stale
                        // or discarded prefix cannot authorize a speculative suffix.
                        Normal(Command::SqlNext(operations)) => apply(id.index - 1, operations)?,
                        Normal(
                            cmd @ (Command::Admitted { .. }
                            | Command::Admitted01 { .. }
                            | Command::Remove(_)
                            | Command::Removal { .. }
                            | Command::Retire { .. }
                            | Command::Grant { .. }),
                        ) => {
                            if meta::<u64>(&tx, "roster_through")?.is_some_and(|i| id.index <= i) {
                                true
                            } else {
                                let mut r: Roster = meta(&tx, "roster")?.unwrap_or_default();
                                let changed = match cmd.upgraded() {
                                    Command::Retire { id: old, heir } => r.retire(old, heir),
                                    Command::Remove(id) => {
                                        r.peers.remove(&id).is_some_and(|peer| {
                                            r.removed.insert(peer.key);
                                            r.forget_role(id);
                                            true
                                        })
                                    }
                                    Command::Removal { id, at } => {
                                        r.peers.remove(&id).is_some_and(|peer| {
                                            r.removed.insert(peer.key);
                                            r.removed_at(id, at);
                                            r.forget_role(id);
                                            true
                                        })
                                    }
                                    Command::Grant {
                                        id,
                                        key,
                                        role,
                                        markers,
                                        issued,
                                    } => r.set_grant(id, &key, role, markers, issued),
                                    Command::Admitted {
                                        token,
                                        admitted,
                                        peer,
                                        signer,
                                        signer_key,
                                        signature,
                                        issued,
                                    } => {
                                        let valid = r.peers.get(&signer).is_some_and(|p| {
                                            p.key == crate::auth::key_id(&signer_key)
                                                && crate::auth::signed(
                                                    &signer_key,
                                                    &peer,
                                                    &signature,
                                                )
                                        });
                                        // A key that was ever a member never comes back: a node whose disk or key
                                        // is lost, or that was removed, joins with a new key.
                                        if valid
                                            && peer.id == crate::auth::node_id(&peer.key)
                                            && !r.peers.contains_key(&peer.id)
                                            && !r.removed.contains(&peer.key)
                                            && !r
                                                .peers
                                                .values()
                                                .any(|p| p.name == peer.name || p.addr == peer.addr)
                                        {
                                            r.aliases.remove(&peer.id.to_string());
                                            // By the time in the entry: the same on every member.
                                            r.forget_admissions_before(admitted);
                                            r.admitted(peer.id, &token, admitted);
                                            r.role_issued_at(peer.id, issued);
                                            r.register(peer);
                                            true
                                        } else {
                                            false
                                        }
                                    }
                                    _ => unreachable!(),
                                };
                                if changed {
                                    r.aliases.insert(VERSION.into(), id.index);
                                    set(&tx, "roster", &r)?;
                                    updated_roster = Some(r);
                                }
                                changed
                            }
                        }
                    };
                    if let Some(reply) = reply {
                        replies.push((reply, won));
                    }
                }
                set(&tx, "applied", &last)?;
                app_tx.commit().map_err(err)?;
                tx.commit().map_err(err)?;
                if let Some(r) = updated_roster {
                    *store.roster.write().unwrap() = Arc::new(r);
                }
                drop(app);
                drop(c);
                for event in pending {
                    store.events.send(event);
                }
                store.applied_watch.send_replace(last.index);
                for (reply, won) in replies {
                    reply.send(won);
                }
                Ok::<_, std::io::Error>(())
            })
            .await
            .map_err(err)??;
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn install_snapshot(
        &mut self,
        m: &SnapshotMetaOf<C>,
        image: SnapshotImage,
    ) -> Result<()> {
        let store = self.clone();
        let m = m.clone();
        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            loop {
                let held = HOLD_INSTALLS
                    .lock()
                    .unwrap()
                    .get_mut(&store.app_path)
                    .map(|h| *h = true);
                if held.is_none() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let image = image.file()?;
            let (header, len): (SnapshotHeader, u64) = crate::codec::from_slice(&image.prefix)?;
            if len < 100 || image.path.metadata()?.len() != len {
                return Err(err("invalid SQLite snapshot length"));
            }
            let source =
                Connection::open_with_flags(&*image.path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .map_err(err)?;
            if database_index(&source)? != header.sql_index {
                return Err(err("snapshot SQL index mismatch"));
            }
            let _install = store.snapshot_install.lock().unwrap();
            store.snapshot_cache.lock().unwrap().take();
            let pending = store.app_path.with_added_extension("pending");
            // Keep the recovery image until both the metadata and the live DB
            // have committed. Install also works for a snapshot on another mount.
            let tmp = tempfile::TempPath::try_from_path(pending.with_added_extension("tmp"))?;
            match std::fs::hard_link(&*image.path, &tmp) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                    std::fs::copy(&*image.path, &tmp)?;
                }
                Err(e) => return Err(e),
            }
            std::fs::File::open(&tmp)?.sync_all()?;
            tmp.persist(&pending).map_err(|e| e.error)?;
            std::fs::File::open(pending.parent().unwrap())?.sync_all()?;
            let mut c = store.meta.lock().unwrap();
            let mut app = store.app.lock().unwrap();
            {
                let tx = c.transaction().map_err(err)?;
                set(&tx, "sql_index", &header.sql_index)?;
                let mut updated = None;
                // The entries up to here are in the roster already; replaying them would apply them twice.
                let valid = m.last_log_id.map(|id| id.index).max(header.roster_through);
                if let Some(r) = header.roster
                    && meta::<u64>(&tx, "roster_through")?
                        .is_none_or(|through| valid.is_some_and(|index| index >= through))
                {
                    set(&tx, "roster", &r)?;
                    if let Some(index) = valid {
                        set(&tx, "roster_through", &index)?;
                    }
                    updated = Some(r);
                }
                set(&tx, "applied", &m.last_log_id)?;
                set(&tx, "members", &m.last_membership)?;
                // From the moment this node knows it is an older copy it installs nothing: `note` learns it under
                // the marks lock, held here through the commit.
                let marks = store.marks.lock().unwrap();
                if marks.stale {
                    return Err(err(crate::node::OLD_COPY));
                }
                tx.commit().map_err(err)?;
                drop(marks);
                if let Some(r) = updated {
                    *store.roster.write().unwrap() = Arc::new(r);
                }
            }
            drop(c);
            let _subscriptions = store.events.writing();
            let before = pin_database(&store.app_path);
            copy_database(&source, &mut app)?;
            drop(app);
            if let Err(error) = before.and_then(|before| {
                publish_snapshot_changes(
                    store.app_path.parent().unwrap(),
                    &before,
                    &source,
                    &store.events,
                )
            }) {
                tracing::warn!(%error, "installed snapshot; subscribers must resync");
                store.events.resync();
            }
            remove_installed_image(&pending);
            if let Some(id) = m.last_log_id {
                store.applied_watch.send_replace(id.index);
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(err)?
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf<C, SnapshotImage>>> {
        if self.applied_state().await?.0.is_none() {
            Ok(None)
        } else {
            self.build_snapshot().await.map(Some)
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Roster {
    pub peers: std::collections::BTreeMap<u64, crate::Peer>,
    #[serde(default)]
    pub removed: std::collections::BTreeSet<Vec<u8>>,
    #[serde(default)]
    // One routing table, replicated and snapshotted with the membership. Names
    // and decimal IDs occupy disjoint key spaces, including numeric node names.
    aliases: std::collections::BTreeMap<String, u64>,
}
// In the alias table, so that rosters saved or snapshotted before it had one read the same.
const VERSION: &str = "version:";
/// How long after its admission a join may be repeated with the same authorization (after a lost answer).
pub(crate) const JOIN_RETRY_SECS: u64 = 300;
// Also there: "removed at:<id>" -> the leader's time of that removal.
const REMOVED_AT: &str = "removed at:";
// And "role at:<id>" -> when the operator signed the authorization that set the member's role and markers.
const ROLE_AT: &str = "role at:";
impl Roster {
    /// The log index of the last change of the members: the same list has the same version everywhere.
    pub fn version(&self) -> u64 {
        self.aliases.get(VERSION).copied().unwrap_or(0)
    }
    // Which authorization admitted a member, and when: a join tried again after a lost answer repeats them.
    fn admitted(&mut self, id: u64, token: &[u8], at: u64) {
        let tag = u64::from_be_bytes(crate::auth::hash(token)[..8].try_into().unwrap());
        self.aliases.insert(format!("admitted:{id}"), tag);
        self.aliases.insert(format!("admitted at:{id}"), at);
    }
    // Records of admissions that can no longer be repeated at `now`.
    fn forget_admissions_before(&mut self, now: u64) {
        let spent: Vec<String> = self
            .aliases
            .range("admitted at:".to_string().."admitted at;".to_string())
            .filter(|(_, at)| now.saturating_sub(**at) >= JOIN_RETRY_SECS)
            .map(|(k, _)| k["admitted at:".len()..].to_string())
            .collect();
        for id in spent {
            self.aliases.remove(&format!("admitted:{id}"));
            self.aliases.remove(&format!("admitted at:{id}"));
        }
    }
    /// Members admitted less than `JOIN_RETRY_SECS` before `now`: their join may still be repeated.
    pub fn recent_admissions(&self, now: u64) -> Vec<u64> {
        self.aliases
            .range("admitted at:".to_string().."admitted at;".to_string())
            .filter(|(_, at)| now.saturating_sub(**at) < JOIN_RETRY_SECS)
            .filter_map(|(k, _)| k["admitted at:".len()..].parse().ok())
            .collect()
    }
    /// Whether this is the join that admitted the member, tried again shortly after.
    pub fn same_admission(&self, id: u64, token: &[u8], now: u64) -> bool {
        let tag = u64::from_be_bytes(crate::auth::hash(token)[..8].try_into().unwrap());
        self.aliases.get(&format!("admitted:{id}")) == Some(&tag)
            && self
                .aliases
                .get(&format!("admitted at:{id}"))
                .is_some_and(|at| now.saturating_sub(*at) < JOIN_RETRY_SECS)
    }
    /// When the operator signed the authorization that set the member's role and markers (0 if none is kept).
    pub fn role_issued(&self, id: u64) -> u64 {
        self.aliases
            .get(&format!("{ROLE_AT}{id}"))
            .copied()
            .unwrap_or(0)
    }
    fn role_issued_at(&mut self, id: u64, issued: u64) {
        self.aliases.insert(format!("{ROLE_AT}{id}"), issued);
    }
    fn forget_role(&mut self, id: u64) {
        self.aliases.remove(&format!("{ROLE_AT}{id}"));
    }
    /// A member's role and markers from an authorization issued after the one that set them; anything else changes
    /// nothing.
    pub fn set_grant(
        &mut self,
        id: u64,
        key: &[u8],
        role: crate::Role,
        markers: Vec<String>,
        issued: u64,
    ) -> bool {
        let later = issued > self.role_issued(id);
        match self.peers.get_mut(&id) {
            Some(peer) if peer.key == key && later => {
                peer.role = role;
                peer.markers = markers;
                self.role_issued_at(id, issued);
                true
            }
            _ => false,
        }
    }
    /// When each recently removed member was removed, by the clock of the leader that removed it: the same for
    /// every member, also for one that was away or joined later.
    /// Every removal time set `secs` back, as if the removals were that much older.
    #[cfg(test)]
    pub fn age_removals(&mut self, secs: u64) {
        for (key, at) in self.aliases.iter_mut() {
            if key.starts_with(REMOVED_AT) {
                *at -= secs;
            }
        }
    }
    /// Which admission of `id` this is: the leader's time of its last removal (0 if none is kept). A removal
    /// changes it, and the member list carries it, so every member reads the same.
    pub fn generation(&self, id: u64) -> u64 {
        self.aliases
            .get(&format!("{REMOVED_AT}{id}"))
            .copied()
            .unwrap_or(0)
    }
    pub fn removals(&self) -> std::collections::BTreeMap<u64, i64> {
        self.aliases
            .range(REMOVED_AT.to_string()..)
            .take_while(|(k, _)| k.starts_with(REMOVED_AT))
            .filter_map(|(k, &at)| Some((k[REMOVED_AT.len()..].parse().ok()?, at as i64)))
            .collect()
    }
    // Removals a week older than this one matter to nobody any more; dropping them by the log's own time keeps
    // every member's list the same.
    fn removed_at(&mut self, id: u64, at: u64) {
        let old: Vec<String> = self
            .aliases
            .range(REMOVED_AT.to_string()..)
            .take_while(|(k, _)| k.starts_with(REMOVED_AT))
            .filter(|(_, then)| then.saturating_add(7 * 86400) < at)
            .map(|(k, _)| k.clone())
            .collect();
        for k in old {
            self.aliases.remove(&k);
        }
        self.aliases.insert(format!("{REMOVED_AT}{id}"), at);
    }
    pub fn register(&mut self, peer: crate::Peer) {
        // A name taken again keeps its former nodes: rows addressed to the name before stay findable by it.
        if let Some(&old) = self.aliases.get(&format!("name:{}", peer.name))
            && old != peer.id
        {
            self.aliases
                .insert(format!("was:{}\0{old}", peer.name), old);
        }
        self.aliases.insert(format!("name:{}", peer.name), peer.id);
        self.peers.insert(peer.id, peer);
    }

    // Decimal successor keys sort before all "name:" and "was:" bindings.
    fn has_successors(&self) -> bool {
        self.aliases
            .first_key_value()
            .is_some_and(|(key, _)| key.starts_with(|c: char| c.is_ascii_digit()))
    }
    pub fn is_retired(&self, id: u64) -> bool {
        self.has_successors() && self.aliases.contains_key(&id.to_string())
    }

    pub fn placement_members(&self) -> usize {
        if !self.has_successors() {
            return self.peers.len();
        }
        self.peers
            .keys()
            .filter(|&&id| !self.is_retired(id))
            .count()
    }

    pub fn retire(&mut self, id: u64, heir: u64) -> bool {
        let Some(peer) = self.peers.get(&id) else {
            return false;
        };
        if id == heir || !self.peers.contains_key(&heir) || self.is_retired(heir) {
            return false;
        }
        // Rosters saved before ID-based placement also need their old name binding.
        self.aliases.insert(format!("name:{}", peer.name), id);
        self.aliases.entry(id.to_string()).or_insert(heir);
        true
    }

    pub fn resolve_id(&self, mut id: u64) -> Option<u64> {
        while self.has_successors()
            && let Some(&heir) = self.aliases.get(&id.to_string())
        {
            id = heir;
        }
        self.peers.contains_key(&id).then_some(id)
    }

    /// How many retired members this one stands in for, also through one that was retired after it inherited.
    pub fn inherited(&self, heir: u64) -> usize {
        self.aliases
            .keys()
            .filter_map(|id| id.parse().ok())
            .filter(|&id| id != heir && self.resolve_id(id) == Some(heir))
            .count()
    }

    pub fn named_id(&self, name: &str) -> Option<u64> {
        self.aliases
            .get(&format!("name:{name}"))
            .copied()
            .or_else(|| self.peers.values().find(|p| p.name == name).map(|p| p.id))
    }

    pub fn binding_id(&self, hint: &str) -> Option<u64> {
        let id = match hint.strip_prefix('\0') {
            Some(id) => id.parse().ok()?,
            None => self.named_id(hint).or_else(|| hint.parse().ok())?,
        };
        (self.peers.contains_key(&id) || self.is_retired(id)).then_some(id)
    }

    pub fn resolve(&self, hint: &str) -> Option<u64> {
        self.resolve_id(self.binding_id(hint)?)
    }

    /// The heirs of the nodes a name was bound to before it was taken again (names only, not ids).
    pub fn former(&self, hint: &str) -> Vec<u64> {
        if hint.starts_with('\0') {
            return Vec::new();
        }
        let prefix = format!("was:{hint}\0");
        self.aliases
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .filter_map(|(_, &old)| self.resolve_id(old))
            .collect()
    }
}

impl Store {
    pub(crate) fn roster(&self) -> Arc<Roster> {
        self.roster.read().unwrap().clone()
    }
    /// The roster and the log index it is valid through: whoever takes it over skips the membership entries
    /// up to there. A roster taken over from another member can be ahead of this node's log.
    pub(crate) fn admission(&self) -> Result<(Roster, u64)> {
        let c = self.meta.lock().unwrap();
        let applied = applied(&c)?
            .0
            .ok_or_else(|| err("missing committed admission"))?
            .index;
        let through = meta::<u64>(&c, "roster_through")?.unwrap_or(0);
        Ok((
            meta(&c, "roster")?.unwrap_or_default(),
            applied.max(through),
        ))
    }
    pub(crate) async fn admission_async(&self) -> Result<(Roster, u64)> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.admission())
            .await
            .map_err(err)?
    }
    /// Whether this node has heard a mark of the member: it ran with a data dir.
    pub(crate) fn has_run(&self, peer: u64) -> bool {
        self.marks.lock().unwrap().knows(peer)
    }
    pub(crate) fn stale(&self) -> bool {
        self.marks.lock().unwrap().stale
    }
    /// Begin a run of this node, or count the present one up.
    pub(crate) fn mark(&self) -> Result<()> {
        let db = self.meta.lock().unwrap();
        let mark = self.marks.lock().unwrap().next()?;
        crate::marks::Marks::write(&db, mark)?;
        self.marks.lock().unwrap().written(mark);
        Ok(())
    }
    pub(crate) fn save_peer_marks(&self) -> Result<()> {
        let marks = self.marks.lock().unwrap().unsaved();
        if marks.is_empty() {
            return Ok(());
        }
        let saved = crate::marks::Marks::save(&self.meta.lock().unwrap(), &marks);
        if saved.is_err() {
            // Not forgotten: tried again with the next save.
            self.marks
                .lock()
                .unwrap()
                .unsave(marks.into_iter().map(|(peer, _, _)| peer));
        }
        saved
    }
    pub(crate) fn stamp(&self, peer: u64, headers: &mut HeaderMap) {
        self.marks.lock().unwrap().stamp(peer, headers);
        headers.insert("roster", self.roster().version().into());
    }
    pub(crate) fn note(&self, peer: u64, headers: &HeaderMap) {
        self.marks.lock().unwrap().note(peer, headers);
        let version: Option<u64> = headers
            .get("roster")
            .and_then(|v| v.to_str().ok()?.parse().ok());
        if let Some(version) = version {
            let mut rosters = self.rosters.lock().unwrap();
            let known = rosters.entry(peer).or_default();
            *known = version.max(*known);
        }
    }
    pub(crate) fn version_of(&self, peer: u64) -> u64 {
        self.rosters
            .lock()
            .unwrap()
            .get(&peer)
            .copied()
            .unwrap_or(0)
    }
    /// A member that named a newer member list than the given one.
    pub(crate) fn newer_than(&self, version: u64) -> Option<u64> {
        let rosters = self.rosters.lock().unwrap();
        let newest = rosters.iter().max_by_key(|(_, version)| **version);
        newest
            .filter(|(_, newest)| **newest > version)
            .map(|(peer, _)| *peer)
            // A list this node has taken over in the meantime.
            .or((self.roster().version() > version).then_some(0))
    }
    // Members and log move on their own: compare and replace under the lock that apply holds.
    pub(crate) fn seed_newer(&self, r: Roster, index: u64) -> Result<bool> {
        let mut c = self.meta.lock().unwrap();
        let through = meta::<u64>(&c, "roster_through")?.unwrap_or(0);
        let applied = applied(&c)?.0.map_or(0, |id| id.index);
        if index < through.max(applied) || r.version() <= self.roster().version() {
            return Ok(false);
        }
        let tx = c.transaction().map_err(err)?;
        set(&tx, "roster", &r)?;
        set(&tx, "roster_through", &index)?;
        tx.commit().map_err(err)?;
        *self.roster.write().unwrap() = Arc::new(r);
        Ok(true)
    }
    pub(crate) fn membership_index(&self) -> Result<u64> {
        let c = self.meta.lock().unwrap();
        Ok(meta::<u64>(&c, "roster_through")?
            .unwrap_or(0)
            .max(applied(&c)?.0.map_or(0, |id| id.index)))
    }
    pub(crate) fn seed(&self, r: Roster, through: Option<u64>) -> Result<()> {
        let mut c = self.meta.lock().unwrap();
        let tx = c.transaction().map_err(err)?;
        set(&tx, "roster", &r)?;
        if let Some(index) = through {
            set(&tx, "roster_through", &index)?
        }
        tx.commit().map_err(err)?;
        *self.roster.write().unwrap() = Arc::new(r);
        Ok(())
    }
}

#[tokio::test]
async fn snapshot_install_resyncs_when_diff_spool_is_unwritable() {
    let open = |dir: &std::path::Path| {
        let path = dir.join("app.db");
        Store::init_at(
            path.clone(),
            Connection::open_in_memory().unwrap(),
            Connection::open(path).unwrap(),
        )
        .unwrap()
    };
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let mut source = open(src.path());
    source
        .app
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE things(k INTEGER PRIMARY KEY); INSERT INTO things VALUES (7)")
        .unwrap();
    let snapshot = source.build_snapshot().await.unwrap();
    let mut follower = open(dst.path());
    let mut events = follower.subscribe("things");
    // ENOTDIR works regardless of the account running this test.
    std::fs::write(dst.path().join("blobs"), b"not a directory").unwrap();
    follower
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    assert_eq!(
        follower
            .app
            .lock()
            .unwrap()
            .query_row("SELECT k FROM things", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        7
    );
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
    ));
    assert!(!dst.path().join("app.db.pending").exists());
}

#[tokio::test]
async fn snapshot_install_finishes_if_pending_unlink_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let mut store = Store::init_at(
        path.clone(),
        Connection::open_in_memory().unwrap(),
        Connection::open(&path).unwrap(),
    )
    .unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE expected(id)")
        .unwrap();
    let snap = store.build_snapshot().await.unwrap();
    snap.snapshot.file().unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE expected")
        .unwrap();
    let pending = path.with_added_extension("pending");
    let meta = store.meta.clone();
    let (ready, locked) = tokio::sync::oneshot::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        let _lock = meta.lock().unwrap();
        ready.send(()).unwrap();
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while !pending.exists() {
            assert!(
                std::time::Instant::now() < until,
                "snapshot did not reach metadata commit"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        // Make unlink return EISDIR independently of uid or permissions.
        std::fs::remove_file(&pending).unwrap();
        std::fs::create_dir(&pending).unwrap();
    });
    locked.await.unwrap();
    store
        .install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    blocker.await.unwrap();
    assert!(
        store
            .app
            .lock()
            .unwrap()
            .table_exists(None, "expected")
            .unwrap()
    );
}

#[tokio::test]
async fn snapshot_transfer_failure_is_retryable_and_crash_debris_is_reclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let open = || {
        Store::init_at(
            path.clone(),
            Connection::open_in_memory().unwrap(),
            Connection::open(&path).unwrap(),
        )
        .unwrap()
    };
    let mut store = open();
    let blobs = dir.path().join("blobs");
    store
        .app
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE payload(b); INSERT INTO payload VALUES(zeroblob(65536))")
        .unwrap();
    std::fs::write(&blobs, b"cannot create transfer file").unwrap();
    let snap = store.build_snapshot().await.unwrap();
    assert!(snap.snapshot.file().is_err());
    std::fs::remove_file(&blobs).unwrap();
    SNAPSHOT_PAGE_LIMIT.set(Some(1));
    let failed = snap.snapshot.file();
    SNAPSHOT_PAGE_LIMIT.set(None);
    assert!(failed.err().unwrap().to_string().contains("full"));
    assert_eq!(std::fs::read_dir(&blobs).unwrap().count(), 0);
    let file = snap.snapshot.file().unwrap();
    // Leave precisely the on-disk state a killed process leaves, without
    // running TempPath's unlink. The node's normal startup opens both stores.
    let abandoned = file.path.to_path_buf();
    drop(snap);
    Arc::try_unwrap(file.path).unwrap().keep().unwrap();
    let staging = path.with_added_extension("pending.tmp");
    std::fs::hard_link(&abandoned, &staging).unwrap();
    drop(store);
    let reopened = open();
    crate::stray::Target::open(
        dir.path().into(),
        &Default::default(),
        reopened.events.clone(),
    )
    .unwrap();
    assert!(!abandoned.exists() && !staging.exists());
}

// A relay whose roster is ahead of its log, as after it took over a newer one; and the log it lags behind.
#[cfg(test)]
async fn ahead_of_its_log() -> (tempfile::TempDir, Store, Vec<EntryOf<C>>, Store) {
    use openraft::vote::RaftLeaderIdExt;
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let path = dir.path().join(name).join("app.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        Store::init_at(
            path.clone(),
            Connection::open_in_memory().unwrap(),
            Connection::open(path).unwrap(),
        )
        .unwrap()
    };
    let identity = |name: &str| {
        let id = crate::auth::Identity::create(&dir.path().join(format!("{name}.key"))).unwrap();
        let key = id.key();
        let peer = crate::Peer {
            id: crate::auth::node_id(&key),
            name: name.into(),
            zone: String::new(),
            addr: format!("127.0.0.{}:1", name.len()).parse().unwrap(),
            key,
            role: Default::default(),
            markers: Vec::new(),
        };
        (id, peer)
    };
    let (a, a_peer) = identity("a");
    let (_, joiner) = identity("joiner");
    let mut start = Roster::default();
    start.register(a_peer.clone());
    let now = crate::auth::now();
    let token = b"token".to_vec();
    let at = |index| {
        openraft::LogId::new(
            <<C as openraft::RaftTypeConfig>::LeaderId as RaftLeaderIdExt>::new_committed(
                1, a_peer.id,
            ),
            index,
        )
    };
    let log = vec![
        EntryOf::<C>::new_blank(at(1)),
        EntryOf::<C>::new_blank(at(2)),
        EntryOf::<C>::new_normal(
            at(3),
            Command::Admitted {
                token,
                admitted: now,
                signature: a.sign(&joiner).unwrap(),
                signer_key: a.public_key().to_vec(),
                peer: joiner,
                signer: a_peer.id,
                issued: 0,
            },
        ),
    ];
    // The member that applied all three; the relay that applied only the first and took over the result.
    let mut member = open("member");
    member.seed(start.clone(), None).unwrap();
    let mut relay = open("relay");
    relay.seed(start, None).unwrap();
    member
        .apply(futures_util::stream::iter(
            log.iter().cloned().map(|e| Ok((e, None))),
        ))
        .await
        .unwrap();
    relay
        .apply(futures_util::stream::iter([Ok((log[0].clone(), None))]))
        .await
        .unwrap();
    let (roster, through) = member.admission().unwrap();
    assert_eq!(through, 3);
    assert_eq!(roster.peers.len(), 2);
    assert!(relay.seed_newer(roster, through).unwrap());
    let lagging = open("lagging");
    (dir, relay, log, lagging)
}

// What a lagging member makes of the relay's roster and the rest of the log must be what the others have.
#[cfg(test)]
async fn catch_up(mut lagging: Store, log: &[EntryOf<C>], from: u64) -> Arc<Roster> {
    let rest = log.iter().filter(|e| e.log_id().index > from).cloned();
    lagging
        .apply(futures_util::stream::iter(rest.map(|e| Ok((e, None)))))
        .await
        .unwrap();
    lagging.roster()
}

#[tokio::test]
async fn a_relayed_roster_names_the_index_it_is_valid_through() {
    let (_dir, relay, log, lagging) = ahead_of_its_log().await;
    let (roster, through) = relay.admission().unwrap();
    lagging.seed(roster, Some(through)).unwrap();
    // It has the first entry; it skips what the roster holds already.
    let roster = catch_up(lagging, &log, 1).await;
    assert_eq!(roster.peers.len(), 2);
    assert_eq!(roster.version(), 3, "the admission was applied twice");
}

#[tokio::test]
async fn a_snapshot_names_the_index_its_roster_is_valid_through() {
    let (_dir, mut relay, log, mut lagging) = ahead_of_its_log().await;
    let snapshot = relay.build_snapshot().await.unwrap();
    assert_eq!(snapshot.meta.last_log_id.unwrap().index, 1);
    lagging
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    let roster = catch_up(lagging, &log, 1).await;
    assert_eq!(roster.peers.len(), 2);
    assert_eq!(roster.version(), 3, "the admission was applied twice");
}

#[tokio::test]
async fn snapshot_events_describe_committed_differences() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::init_at(
        dir.path().join("app.db"),
        Connection::open_in_memory().unwrap(),
        Connection::open(dir.path().join("app.db")).unwrap(),
    )
    .unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TABLE things(k INTEGER PRIMARY KEY); INSERT INTO things VALUES(1),(2)",
        )
        .unwrap();
    let snapshot = store.build_snapshot().await.unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch("DELETE FROM things WHERE k=1; INSERT INTO things VALUES(3)")
        .unwrap();
    let mut rx = store.subscribe("things");
    store
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    let added = rx.try_recv().unwrap();
    assert_eq!(added.kind, crate::RowEventKind::Inserted);
    assert_eq!(added.columns, vec![("k".into(), crate::Value::Integer(1))]);
    let removed = rx.try_recv().unwrap();
    assert_eq!(
        (removed.kind, removed.id.as_str()),
        (crate::RowEventKind::Deleted, "3")
    );
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn disk_snapshot_builds_from_readonly_connection_without_json_bloat() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Connection::open(dir.path().join("synchronized.db")).unwrap();
    let app_path = dir.path().join("app.db");
    let app = Connection::open(&app_path).unwrap();
    let mut store = Store::init_at(app_path.clone(), meta, app).unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TABLE blobs(id INTEGER PRIMARY KEY, data BLOB);
             INSERT INTO blobs VALUES(1, randomblob(65536));",
        )
        .unwrap();
    let snapshot = store.build_snapshot().await.unwrap();
    // Raw SQLite bytes + tiny header must be well under JSON's ~3.5x expansion.
    let file = snapshot.snapshot.file().unwrap();
    assert!(
        file.path.metadata().unwrap().len() + (file.prefix.len() as u64) < 128 * 1024,
        "snapshot was {} bytes",
        file.path.metadata().unwrap().len() + file.prefix.len() as u64
    );
    // Verify install works on a fresh disk store.
    let dir2 = tempfile::tempdir().unwrap();
    let app2_path = dir2.path().join("app.db");
    let mut store2 = Store::init_at(
        app2_path.clone(),
        Connection::open(dir2.path().join("synchronized.db")).unwrap(),
        Connection::open(&app2_path).unwrap(),
    )
    .unwrap();
    store2
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    let len: i64 = store2
        .app
        .lock()
        .unwrap()
        .query_row("SELECT length(data) FROM blobs WHERE id=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(len, 65536);
}

#[tokio::test]
async fn disk_snapshot_builds_cleanly_during_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let app_path = dir.path().join("app.db");
    let mut store = Store::init_at(
        app_path.clone(),
        Connection::open(dir.path().join("synchronized.db")).unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();
    store
        .app
        .lock()
        .unwrap()
        .execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT)")
        .unwrap();
    let app_writer = store.app.clone();
    let writer = tokio::task::spawn_blocking(move || {
        for i in 0..200 {
            let db = app_writer.lock().unwrap();
            db.execute("INSERT INTO items VALUES(?, 'hello')", [i])
                .unwrap();
            drop(db);
            std::thread::yield_now();
        }
    });
    let mut snapshots = Vec::new();
    for _ in 0..5 {
        snapshots.push(store.build_snapshot().await.unwrap());
    }
    writer.await.unwrap();
    for snap in snapshots {
        let mem = Connection::open_with_flags(
            &*snap.snapshot.file().unwrap().path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let count: i64 = mem
            .query_row("SELECT count(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert!((0..=200).contains(&count));
    }
}

#[test]
fn restart_publishes_only_a_committed_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let open = || {
        Store::init_at(
            path.clone(),
            Connection::open(dir.path().join("meta.db")).unwrap(),
            Connection::open(&path).unwrap(),
        )
        .unwrap()
    };
    let store = open();
    let source = Connection::open_in_memory().unwrap();
    source
        .execute_batch("PRAGMA user_version=7; CREATE TABLE installed(id)")
        .unwrap();
    let image = snapshot_database(&source, dir.path()).unwrap();
    for committed in [false, true] {
        std::fs::copy(&image, path.with_added_extension("pending")).unwrap();
        if committed {
            set(&store.meta.lock().unwrap(), "sql_index", &7).unwrap();
        }
        let reopened = open();
        assert_eq!(
            reopened
                .app
                .lock()
                .unwrap()
                .table_exists(None, "installed")
                .unwrap(),
            committed
        );
        assert!(!path.with_added_extension("pending").exists());
    }
}

#[tokio::test]
async fn follower_wait_observes_stop_before_subscribing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::init_at(
        dir.path().join("app.db"),
        Connection::open_in_memory().unwrap(),
        Connection::open(dir.path().join("app.db")).unwrap(),
    )
    .unwrap();
    let stop = watch::Sender::new(true);
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        store.wait_applied(1, Duration::from_secs(30), &mut stop.subscribe()),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotConnected);
}

/// DDL in the log that the leader's rules refuse (a lying leader wrote it): the whole command changes nothing, on
/// every member alike, and the members go on applying the log. Nothing attached, no file written, no pragma set.
#[test]
fn ddl_in_the_log_runs_only_under_the_leaders_rules() {
    let dir = tempfile::tempdir().unwrap();
    let outside = dir.path().join("outside.db");
    let mut app = Connection::open(dir.path().join("app.db")).unwrap();
    let events = Default::default();
    let mut pending = Vec::new();
    let refused = [
        format!("ATTACH DATABASE '{}' AS x", outside.display()),
        format!("VACUUM INTO '{}'", outside.display()),
        "PRAGMA writable_schema = 1".into(),
        "CREATE TEMP TABLE t(a)".into(),
        "CREATE VIRTUAL TABLE v USING fts5(a)".into(),
        "BEGIN".into(),
        "CREATE TABLE fine(a); ATTACH DATABASE ':memory:' AS y".into(),
    ];
    for (i, sql) in refused.iter().enumerate() {
        let tx = app.transaction().unwrap();
        let index = 10 + i as u64;
        let operations = vec![
            Operation::Ddl("CREATE TABLE before_it(a)".into()),
            Operation::Ddl(sql.clone()),
        ];
        // Refused (a VACUUM by its own error in the apply's transaction): an empty command, the log goes on.
        let applied = apply_sql(
            &tx,
            index,
            operations,
            &events,
            &mut pending,
            &Verifying::enforcing(),
            "test",
        );
        assert!(matches!(applied, Ok(false)), "{sql}: {applied:?}");
        match applied {
            Ok(_) => tx.commit().unwrap(),
            Err(_) => tx.rollback().unwrap(),
        }
        assert_eq!(
            database_index(&app).unwrap(),
            index,
            "{sql}: the index taken, as an empty command's"
        );
        let tables: i64 = app
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('before_it', 'fine')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0, "{sql}: nothing of the command kept");
        assert!(!outside.exists(), "{sql}: no file outside");
    }
    let databases: i64 = app
        .query_row("SELECT count(*) FROM pragma_database_list", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(databases, 1, "nothing attached");
    // With verify = "warn": run as before, and counted.
    let warn = Verifying::default();
    let tx = app.transaction().unwrap();
    let operations = vec![Operation::Ddl("ATTACH DATABASE ':memory:' AS w".into())];
    assert!(apply_sql(&tx, 19, operations, &events, &mut pending, &warn, "test").unwrap());
    tx.commit().unwrap();
    assert_eq!(warn.warnings(), 1);
    app.execute_batch("DETACH DATABASE w").unwrap();
    // What a leader writes still goes.
    let tx = app.transaction().unwrap();
    let operations = vec![Operation::Ddl("CREATE TABLE kept(id PRIMARY KEY)".into())];
    assert!(
        apply_sql(
            &tx,
            20,
            operations,
            &events,
            &mut pending,
            &Verifying::enforcing(),
            "test"
        )
        .unwrap()
    );
    tx.commit().unwrap();
    assert_eq!(database_index(&app).unwrap(), 20);
}

#[test]
fn replay_skips_all_sql_in_a_committed_app_batch() {
    let mut app = Connection::open_in_memory().unwrap();
    let events = Default::default();
    let mut pending = Vec::new();
    for _ in 0..2 {
        let tx = app.transaction().unwrap();
        for (index, sql) in [
            (4, "CREATE TABLE replay(id PRIMARY KEY)"),
            (6, "INSERT INTO replay VALUES(1)"),
        ] {
            assert!(
                apply_sql(
                    &tx,
                    index,
                    vec![Operation::Ddl(sql.into())],
                    &events,
                    &mut pending,
                    &Verifying::enforcing(),
                    "test",
                )
                .unwrap()
            );
        }
        tx.commit().unwrap();
    }
    assert_eq!(database_index(&app).unwrap(), 6);
    assert_eq!(
        app.query_row("SELECT count(*) FROM replay", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_snapshots_keep_large_images_on_disk() {
    fn open(dir: &std::path::Path) -> Store {
        let path = dir.join("app.db");
        Store::init_at(
            path.clone(),
            Connection::open(dir.join("meta.db")).unwrap(),
            Connection::open(path).unwrap(),
        )
        .unwrap()
    }
    let dir = tempfile::tempdir().unwrap();
    let source = open(dir.path());
    source
        .app
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TABLE payload(id INTEGER PRIMARY KEY, b BLOB);
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048)
        INSERT INTO payload SELECT i, randomblob(8192) FROM n;",
        )
        .unwrap();
    let snapshots = futures_util::future::join_all((0..3).map(|_| {
        let mut source = source.clone();
        async move {
            let snap = source.build_snapshot().await.unwrap();
            let image = snap.snapshot.clone();
            tokio::task::spawn_blocking(move || image.file())
                .await
                .unwrap()
                .unwrap();
            snap
        }
    }))
    .await;
    assert_eq!(
        std::fs::read_dir(dir.path().join("blobs"))
            .unwrap()
            .flatten()
            .filter(|e| e
                .file_name()
                .to_string_lossy()
                .starts_with("incoming-snapshot-")
                && e.metadata().unwrap().len() > 16 << 20)
            .count(),
        1,
        "concurrent transfers of one snapshot should share the leader image"
    );
    futures_util::future::join_all(snapshots.into_iter().map(|snap| async move {
        let dir = tempfile::tempdir().unwrap();
        let mut follower = open(dir.path());
        let mut changes = follower.subscribe("payload");
        follower
            .install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        assert_eq!(
            follower
                .app
                .lock()
                .unwrap()
                .query_row("SELECT sum(length(b)) FROM payload", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            16 << 20
        );
        assert!(matches!(
            changes.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(1984))
        ));
        let event = changes.try_recv().unwrap();
        assert_eq!(event.kind, crate::RowEventKind::Inserted);
    }))
    .await;
    assert_eq!(
        std::fs::read_dir(dir.path().join("blobs")).unwrap().count(),
        0
    );
}

// The log of a member that admitted a node; `command` makes the admission from (token, time, peer, signer, its key,
// signature).
#[cfg(test)]
fn admitted_under(
    command: impl Fn(Vec<u8>, u64, crate::Peer, u64, Vec<u8>, Vec<u8>) -> Command,
    at_time: u64,
    earlier: bool,
) -> (Roster, Vec<EntryOf<C>>, crate::Peer, Vec<u8>) {
    use openraft::vote::RaftLeaderIdExt;
    let identity = |name: &str| {
        let dir = tempfile::tempdir().unwrap();
        let id = crate::auth::Identity::create(&dir.path().join("key")).unwrap();
        let key = id.key();
        let peer = crate::Peer {
            id: crate::auth::node_id(&key),
            name: name.into(),
            zone: "z".into(),
            addr: format!("127.0.0.{}:1", name.len()).parse().unwrap(),
            key,
            role: Default::default(),
            markers: Vec::new(),
        };
        (id, peer)
    };
    let (a, a_peer) = identity("a");
    let (_, joiner) = identity("joiner");
    let mut start = Roster::default();
    start.register(a_peer.clone());
    if earlier {
        // Admitted longer ago than a join can be repeated.
        let (_, old) = identity("older");
        start.admitted(old.id, b"earlier", at_time - JOIN_RETRY_SECS - 1);
        start.register(old);
    }
    let token = b"token".to_vec();
    let at = |index| {
        openraft::LogId::new(
            <<C as openraft::RaftTypeConfig>::LeaderId as RaftLeaderIdExt>::new_committed(
                1, a_peer.id,
            ),
            index,
        )
    };
    let log = vec![
        EntryOf::<C>::new_blank(at(1)),
        EntryOf::<C>::new_normal(
            at(2),
            command(
                token.clone(),
                at_time,
                joiner.clone(),
                a_peer.id,
                a.public_key().to_vec(),
                a.sign(&joiner).unwrap(),
            ),
        ),
    ];
    (start, log, joiner, token)
}

#[cfg(test)]
async fn replayed(start: Roster, log: &[EntryOf<C>]) -> (tempfile::TempDir, Arc<Roster>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let mut store = Store::init_at(
        path.clone(),
        Connection::open(dir.path().join("meta.db")).unwrap(),
        Connection::open(&path).unwrap(),
    )
    .unwrap();
    store.seed(start, None).unwrap();
    store
        .apply(futures_util::stream::iter(
            log.iter().cloned().map(|e| Ok((e, None))),
        ))
        .await
        .unwrap();
    let roster = store.roster();
    (dir, roster)
}

#[tokio::test]
async fn an_admission_records_its_authorization_and_forgets_those_that_can_no_longer_be_repeated() {
    let now = crate::auth::now();
    let (start, log, joiner, token) = admitted_under(
        |token, admitted, peer, signer, signer_key, signature| Command::Admitted {
            token,
            admitted,
            peer,
            signer,
            signer_key,
            signature,
            issued: 0,
        },
        now,
        true,
    );
    let (_dir, roster) = replayed(start, &log).await;
    assert!(roster.same_admission(joiner.id, &token, now));
    let records = roster
        .aliases
        .keys()
        .filter(|k| k.starts_with("admitted"))
        .count();
    assert_eq!(records, 2, "{:?}", roster.aliases);
}

// Applying an admission depends on the log alone, and refuses on every member alike: a key that was ever a member,
// or a signature that is not of the member named as signer.
#[tokio::test]
async fn an_admission_of_a_removed_key_or_with_a_wrong_signer_key_is_not_applied() {
    let now = crate::auth::now();
    let admit = |token, admitted, peer, signer, signer_key, signature| Command::Admitted {
        token,
        admitted,
        peer,
        signer,
        signer_key,
        signature,
        issued: 0,
    };
    // Removed before: the same key comes back.
    let (mut start, log, joiner, _) = admitted_under(admit, now, false);
    start.removed.insert(joiner.key.clone());
    let (_a, roster) = replayed(start, &log).await;
    assert!(
        !roster.peers.contains_key(&joiner.id),
        "a removed key was admitted again"
    );
    // Signed by a key that is not the signer's.
    let stranger = crate::auth::Identity::from_seed(&[4; crate::auth::SEED_LEN]).unwrap();
    let (start, log, joiner, _) = admitted_under(
        |token, admitted, peer: crate::Peer, signer, _, _| Command::Admitted {
            token,
            admitted,
            signature: stranger.sign(&peer).unwrap(),
            peer,
            signer,
            signer_key: stranger.public_key().to_vec(),
            issued: 0,
        },
        now,
        false,
    );
    let (_b, roster) = replayed(start, &log).await;
    assert!(
        !roster.peers.contains_key(&joiner.id),
        "an admission no member signed was applied"
    );
}

// A log of Murmur 0.1 (58fccc4), read by this version after a mesh switched in place: its entries decode, and an
// admission in it (a member record without role or markers, signed in that layout) is applied as a member `auto`.
#[tokio::test]
async fn a_log_of_murmur_0_1_is_read_and_its_admissions_applied() {
    use openraft::vote::RaftLeaderIdExt;
    // That version's commands, in its order and layout.
    #[derive(Serialize)]
    #[allow(dead_code)]
    enum Command01 {
        Sql {
            base: u64,
            operations: Vec<Operation>,
        },
        Remove(u64),
        Retire {
            id: u64,
            heir: u64,
        },
        SqlNext(Vec<Operation>),
        Removal {
            id: u64,
            at: u64,
        },
        Admitted {
            token: Vec<u8>,
            admitted: u64,
            peer: crate::config::Peer01,
            signer: u64,
            signer_key: Vec<u8>,
            signature: Vec<u8>,
        },
    }
    let dir = tempfile::tempdir().unwrap();
    let identity = |name: &str| {
        let id = crate::auth::Identity::create(&dir.path().join(format!("{name}.key"))).unwrap();
        let key = id.key();
        let peer = crate::config::Peer01 {
            id: crate::auth::node_id(&key),
            name: name.into(),
            zone: "z".into(),
            addr: format!("127.0.0.{}:1", name.len()).parse().unwrap(),
            key,
        };
        (id, peer)
    };
    let (a, a_peer) = identity("a");
    let (_, joiner) = identity("joiner");
    let mut start = Roster::default();
    start.register(a_peer.clone().into());
    let now = crate::auth::now();
    let old = |command: &Command01| {
        let cmd: Command =
            crate::codec::from_slice(&crate::codec::to_vec(command).unwrap()).unwrap();
        cmd
    };
    // A write of that version reads as the same write.
    let write = old(&Command01::Sql {
        base: 0,
        operations: vec![Operation::Ddl(
            "CREATE TABLE t(id INTEGER PRIMARY KEY)".into(),
        )],
    });
    assert!(matches!(&write, Command::Sql { base: 0, operations } if operations.len() == 1));
    let admitted = |signature: Vec<u8>| {
        old(&Command01::Admitted {
            token: b"token".to_vec(),
            admitted: now,
            peer: joiner.clone(),
            signer: a_peer.id,
            signer_key: a.public_key().to_vec(),
            signature,
        })
    };
    let signed_then = admitted(a.sign_record(&joiner).unwrap());
    assert!(
        matches!(signed_then, Command::Admitted01 { .. }),
        "{signed_then:?}"
    );
    let at = |index| {
        openraft::LogId::new(
            <<C as openraft::RaftTypeConfig>::LeaderId as RaftLeaderIdExt>::new_committed(
                1, a_peer.id,
            ),
            index,
        )
    };
    let log = vec![
        EntryOf::<C>::new_blank(at(1)),
        EntryOf::<C>::new_normal(at(2), write),
        EntryOf::<C>::new_normal(at(3), signed_then),
    ];
    // Stored and read back as a log of this version stores it.
    for e in &log {
        let back: EntryOf<C> = crate::codec::from_slice(&crate::codec::to_vec(e).unwrap()).unwrap();
        assert_eq!(back.log_id(), e.log_id());
    }
    let (_d, roster) = replayed(start.clone(), &log).await;
    let member = roster
        .peers
        .get(&joiner.id)
        .expect("the admission of 0.1 was not applied");
    assert_eq!(
        (member.role, member.markers.len(), member.name.as_str()),
        (crate::Role::Auto, 0, "joiner")
    );
    assert_eq!(roster.role_issued(joiner.id), 0);
    // A signature that is not the signer's over that record is refused as before.
    let forged = admitted(a.sign_record(&("not", "the record")).unwrap());
    let (_d, roster) = replayed(
        start,
        &[log[0].clone(), EntryOf::<C>::new_normal(at(2), forged)],
    )
    .await;
    assert!(
        !roster.peers.contains_key(&joiner.id),
        "a forged admission of 0.1 was applied"
    );
}

#[cfg(test)]
fn log_id(term: u64, index: u64) -> LogIdOf<C> {
    use openraft::vote::RaftLeaderIdExt;
    openraft::LogId::new(
        <<C as openraft::RaftTypeConfig>::LeaderId as RaftLeaderIdExt>::new_committed(term, 1),
        index,
    )
}

#[cfg(test)]
fn large_entry(term: u64, index: u64, payload_len: usize) -> EntryOf<C> {
    // Non-uniform bytes so neither SQLite nor filesystem sparse/compression tricks hide I/O.
    let mut bytes = vec![0u8; payload_len];
    let mut state = index.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let b = state.to_le_bytes();
        chunk.copy_from_slice(&b[..chunk.len()]);
    }
    EntryOf::<C>::new_normal(
        log_id(term, index),
        Command::SqlNext(vec![Operation::Changes(bytes)]),
    )
}

#[cfg(test)]
fn insert_raw_log_entries(
    c: &mut Connection,
    range: std::ops::RangeInclusive<u64>,
    payload_len: usize,
) {
    let mut idx = *range.start();
    let end = *range.end();
    while idx <= end {
        let tx = c.transaction().unwrap();
        {
            let mut stmt = tx
                .prepare_cached("REPLACE INTO raft_log VALUES (?,?)")
                .unwrap();
            let batch_end = (idx + 199).min(end);
            while idx <= batch_end {
                let e = if payload_len == 0 {
                    EntryOf::<C>::new_blank(log_id(1, idx))
                } else {
                    large_entry(1, idx, payload_len)
                };
                stmt.execute(params![idx as i64, crate::codec::to_vec(&e).unwrap()])
                    .unwrap();
                idx += 1;
            }
        }
        tx.commit().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_does_not_stall_concurrent_log_io() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    // In memory where there is any: this measures waiting for locks. 320 MiB on a shared disk measured that disk,
    // and held up the tests beside it.
    let memory = std::path::Path::new("/dev/shm");
    let dir = if memory.is_dir() {
        tempfile::tempdir_in(memory).unwrap()
    } else {
        tempfile::tempdir().unwrap()
    };
    let meta_path = dir.path().join("synchronized.db");
    let app_path = dir.path().join("app.db");
    let mut store = Store::init_at(
        app_path.clone(),
        Connection::open(&meta_path).unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();
    let _checkpoint = crate::checkpoint::Checkpoint::start(&meta_path).unwrap();

    const COUNT: u64 = 5_000;
    const ENTRY_BYTES: usize = 64 * 1024;
    {
        let mut c = store.meta.lock().unwrap();
        insert_raw_log_entries(&mut c, 1..=COUNT, ENTRY_BYTES);
        // Move the 320 MiB log into the main file, matching a long-lived node before purge.
        c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA shrink_memory;")
            .unwrap();
    }

    let stop_probe = Arc::new(AtomicBool::new(false));
    let probe_ready = Arc::new(tokio::sync::Notify::new());
    let mut probe_store = store.clone();
    let probe_stop = stop_probe.clone();
    let ready_tx = probe_ready.clone();
    let probe = tokio::spawn(async move {
        let _ = probe_store.read_vote().await.unwrap();
        ready_tx.notify_one();
        let mut next_idx = COUNT + 1;
        let mut max_read = Duration::ZERO;
        let mut max_append = Duration::ZERO;
        let mut appended = 0u64;
        while !probe_stop.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            let _ = probe_store.read_vote().await.unwrap();
            max_read = max_read.max(t0.elapsed());

            let t1 = Instant::now();
            probe_store
                .append(
                    [EntryOf::<C>::new_blank(log_id(1, next_idx))],
                    IOFlushed::<C>::noop(),
                )
                .await
                .unwrap();
            max_append = max_append.max(t1.elapsed());
            next_idx += 1;
            appended += 1;

            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        (max_read, max_append, appended)
    });

    probe_ready.notified().await;
    let purge_start = Instant::now();
    store.purge(log_id(1, COUNT)).await.unwrap();
    let purge_call = purge_start.elapsed();
    let remaining_after_purge: i64 = store
        .meta
        .lock()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM raft_log WHERE idx <= ?",
            [COUNT as i64],
            |r| r.get(0),
        )
        .unwrap();

    // Wait until all purged rows have physically been deleted while the probe keeps running.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let remaining: i64 = {
            let c = store.meta.lock().unwrap();
            c.query_row(
                "SELECT count(*) FROM raft_log WHERE idx <= ?",
                [COUNT as i64],
                |r| r.get(0),
            )
            .unwrap()
        };
        if remaining == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "background purge did not finish within 30s ({remaining} rows left)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let drain_total = purge_start.elapsed();

    stop_probe.store(true, Ordering::Relaxed);
    let (max_read, max_append, appended) = probe.await.unwrap();
    let max_wait = max_read.max(max_append);
    eprintln!(
        "purge_stall_metrics: entries={COUNT}x{ENTRY_BYTES}B purge_call={purge_call:?} remaining_after_purge={remaining_after_purge} max_read_vote={max_read:?} max_append={max_append:?} drain_total={drain_total:?} appended={appended}"
    );

    // Every concurrently appended entry > COUNT must still be present and readable.
    let tail = store
        .try_get_log_entries((COUNT + 1)..=(COUNT + appended))
        .await
        .unwrap();
    assert_eq!(tail.len() as u64, appended);
    assert!(
        remaining_after_purge > 0,
        "purge() blocked until all {COUNT} rows were physically deleted"
    );
    assert!(
        appended >= 10,
        "too few concurrent appends completed during drain ({appended})"
    );
    assert!(
        purge_call < Duration::from_secs(1) && purge_call < drain_total / 4,
        "purge() blocked caller for {purge_call:?} (drain_total={drain_total:?})"
    );
    assert!(
        max_wait < Duration::from_secs(1) && max_wait < drain_total / 4,
        "concurrent Raft log IO stalled for {max_wait:?} during purge (read={max_read:?}, append={max_append:?}, drain_total={drain_total:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_of_large_entries_does_not_block_raft_reads() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    let dir = tempfile::tempdir().unwrap();
    let meta_path = dir.path().join("synchronized.db");
    let app_path = dir.path().join("app.db");
    let mut store = Store::init_at(
        app_path.clone(),
        Connection::open(&meta_path).unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();

    // 4 MiB entries exceed PURGE_BATCH_BYTES individually; each is deleted in its own 1-row
    // batch on the dedicated purge connection so Raft reads and appends stay responsive.
    const COUNT: u64 = 24;
    const ENTRY_BYTES: usize = 4 << 20;
    {
        let mut c = store.meta.lock().unwrap();
        insert_raw_log_entries(&mut c, 1..=COUNT, ENTRY_BYTES);
        insert_raw_log_entries(&mut c, (COUNT + 1)..=(COUNT + 4), 0);
        c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA shrink_memory;")
            .unwrap();
    }

    // Hold the purge worker until after purge() commits and the concurrent probe is active,
    // so reads and appends deterministically overlap the 4 MiB deletions.
    store.purger.set_paused(true);
    let start = Instant::now();
    store.purge(log_id(1, COUNT)).await.unwrap();
    let purge_call = start.elapsed();

    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(tokio::sync::Notify::new());
    let mut probe_store = store.clone();
    let stop_probe = stop.clone();
    let ready_tx = ready.clone();
    let probe = tokio::spawn(async move {
        let mut next_idx = COUNT + 5;
        let mut max_read = Duration::ZERO;
        let mut max_append = Duration::ZERO;
        let mut ops = 0u64;
        while !stop_probe.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            let _ = probe_store.read_vote().await.unwrap();
            let tail = probe_store
                .try_get_log_entries(1..=(COUNT + 4))
                .await
                .unwrap();
            max_read = max_read.max(t0.elapsed());
            assert_eq!(tail.len(), 4);

            let t1 = Instant::now();
            probe_store
                .append(
                    [EntryOf::<C>::new_blank(log_id(1, next_idx))],
                    IOFlushed::<C>::noop(),
                )
                .await
                .unwrap();
            max_append = max_append.max(t1.elapsed());
            next_idx += 1;
            ops += 1;
            if ops == 1 {
                ready_tx.notify_one();
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        (max_read, max_append, ops)
    });

    ready.notified().await;
    store.purger.set_paused(false);

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let remaining: i64 = store
            .meta
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM raft_log WHERE idx <= ?",
                [COUNT as i64],
                |r| r.get(0),
            )
            .unwrap();
        if remaining == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "large-entry purge did not drain ({remaining} rows left)"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let (max_read, max_append, ops) = probe.await.unwrap();
    eprintln!(
        "purge_large_entry_metrics: entries={COUNT}x{ENTRY_BYTES}B purge_call={purge_call:?} max_read={max_read:?} max_append={max_append:?} ops={ops}"
    );
    assert!(
        purge_call < Duration::from_secs(1),
        "purge() blocked for {purge_call:?}"
    );
    assert!(
        max_read.max(max_append) < Duration::from_secs(1),
        "Raft IO blocked during 4 MiB entry purge (read={max_read:?}, append={max_append:?})"
    );
}

#[tokio::test]
async fn purged_entries_are_hidden_before_physical_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let app_path = dir.path().join("app.db");
    let mut store = Store::init_at(
        app_path.clone(),
        Connection::open_in_memory().unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();

    // Populate indices 0..=50, then advance only the `purged` mark (simulating mid-batch state).
    {
        let mut c = store.meta.lock().unwrap();
        insert_raw_log_entries(&mut c, 0..=50, 0);
        set(&c, "purged", &log_id(1, 0)).unwrap();
    }
    let got = store.try_get_log_entries(0..=5).await.unwrap();
    assert_eq!(
        got.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5],
        "index 0 must be hidden when purged=0"
    );

    set(&store.meta.lock().unwrap(), "purged", &log_id(1, 30)).unwrap();
    assert!(store.try_get_log_entries(0..=30).await.unwrap().is_empty());
    let all = store.try_get_log_entries(..).await.unwrap();
    assert_eq!(
        all.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
        (31..=50).collect::<Vec<_>>()
    );
    let limited = store.limited_get_log_entries(1, 51).await.unwrap();
    assert_eq!(limited.first().unwrap().log_id().index, 31);
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 30)));
    assert_eq!(state.last_log_id, Some(log_id(1, 50)));

    // Truncate above purged keeps purged rows untouched and removes only > 40.
    store.truncate_after(Some(log_id(1, 40))).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 30)));
    assert_eq!(state.last_log_id, Some(log_id(1, 40)));
    assert_eq!(
        store
            .try_get_log_entries(0..=50)
            .await
            .unwrap()
            .iter()
            .map(|e| e.log_id().index)
            .collect::<Vec<_>>(),
        (31..=40).collect::<Vec<_>>()
    );

    // When purged moves past all physically present rows (e.g. snapshot install),
    // get_log_state() must report last_log_id == last_purged_log_id, not an older stale row.
    set(&store.meta.lock().unwrap(), "purged", &log_id(3, 60)).unwrap();
    assert!(store.try_get_log_entries(0..=100).await.unwrap().is_empty());
    assert!(
        store
            .limited_get_log_entries(0, 100)
            .await
            .unwrap()
            .is_empty()
    );
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(3, 60)));
    assert_eq!(state.last_log_id, Some(log_id(3, 60)));
}

#[tokio::test]
async fn restart_cleans_up_leftover_purged_rows() {
    let dir = tempfile::tempdir().unwrap();
    let meta_path = dir.path().join("synchronized.db");
    let app_path = dir.path().join("app.db");

    // Simulate a crash after recording `purged = 150` while rows 1..=200 are still on disk.
    {
        let store = Store::init_at(
            app_path.clone(),
            Connection::open(&meta_path).unwrap(),
            Connection::open(&app_path).unwrap(),
        )
        .unwrap();
        let mut c = store.meta.lock().unwrap();
        insert_raw_log_entries(&mut c, 1..=200, 1024);
        set(&c, "purged", &log_id(1, 150)).unwrap();
    }

    let mut reopened = Store::init_at(
        app_path.clone(),
        Connection::open(&meta_path).unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();

    // Immediately after reopen, rows <= 150 must already be invisible.
    let state = reopened.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 150)));
    assert_eq!(state.last_log_id, Some(log_id(1, 200)));
    let visible = reopened.try_get_log_entries(1..=200).await.unwrap();
    assert_eq!(visible.len(), 50);
    assert_eq!(visible.first().unwrap().log_id().index, 151);

    // The startup cleanup must physically delete the leftover rows <= 150 in batches.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let remaining: i64 = reopened
            .meta
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM raft_log WHERE idx <= 150", [], |r| {
                r.get(0)
            })
            .unwrap();
        if remaining == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "restart did not drain leftover purged rows ({remaining} left)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Live rows 151..=200 must remain intact.
    let after = reopened.try_get_log_entries(1..=200).await.unwrap();
    assert_eq!(
        after.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
        (151..=200).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_purge_and_append_preserves_new_entries() {
    let dir = tempfile::tempdir().unwrap();
    let meta_path = dir.path().join("synchronized.db");
    let app_path = dir.path().join("app.db");
    let mut store = Store::init_at(
        app_path.clone(),
        Connection::open(&meta_path).unwrap(),
        Connection::open(&app_path).unwrap(),
    )
    .unwrap();
    {
        let mut c = store.meta.lock().unwrap();
        insert_raw_log_entries(&mut c, 1..=600, 16 * 1024);
    }

    // Hold the background worker while issuing the first purge, starting appends, and advancing
    // to a second purge, so all three deterministically overlap before draining.
    store.purger.set_paused(true);
    store.purge(log_id(1, 300)).await.unwrap();

    let started = Arc::new(tokio::sync::Notify::new());
    let started_tx = started.clone();
    let release_writer = Arc::new(tokio::sync::Notify::new());
    let release_rx = release_writer.clone();
    let mut appender = store.clone();
    let writer = tokio::spawn(async move {
        for idx in 601..=800 {
            appender
                .append(
                    [EntryOf::<C>::new_blank(log_id(2, idx))],
                    IOFlushed::<C>::noop(),
                )
                .await
                .unwrap();
            if idx == 610 {
                started_tx.notify_one();
                release_rx.notified().await;
            }
        }
    });

    started.notified().await;
    let remaining_mid_purge: i64 = store
        .meta
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM raft_log WHERE idx <= 300", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(remaining_mid_purge, 300);

    // Advance the purge mark and resume both the purger and the remaining appends together.
    store.purge(log_id(1, 450)).await.unwrap();
    store.purger.set_paused(false);
    release_writer.notify_one();
    writer.await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let remaining: i64 = store
            .meta
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM raft_log WHERE idx <= 450", [], |r| {
                r.get(0)
            })
            .unwrap();
        if remaining == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "second purge did not finish draining ({remaining} left)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 450)));
    assert_eq!(state.last_log_id, Some(log_id(2, 800)));
    let entries = store.try_get_log_entries(0..=800).await.unwrap();
    assert_eq!(
        entries.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
        (451..=800).collect::<Vec<_>>()
    );
}
