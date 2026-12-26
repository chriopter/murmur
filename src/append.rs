//! A store for small rows that wait a short time (the stray table `message`), which only appends
//! (`Config::append_store`).
//!
//! `append.db` has a table of rows, one of ends and one of stands (who has which copy, `stand`) for each segment (an
//! hour, or 50 MB). Nothing on the disk is an index: all that finds a row is in memory (`Index`), built at the start. A
//! commit is synced before it is answered. Whoever reads goes to the index and, for the envelope alone, to the file by
//! a connection of its own: nobody who reads waits for the writer, nor for its fsync.
//!
//! SQL sees the rows of this store and those of `stray.db` as one table `message` (`attach`).
use crate::{Result, err, stray::Lane};
use rusqlite::{
    Connection, OptionalExtension, ffi, params,
    vtab::{Context, Filters, IndexConstraintOp, IndexInfo, VTab, VTabConnection, VTabCursor},
};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    ffi::CStr,
    hash::{BuildHasherDefault, Hasher},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::AtomicBool,
        atomic::Ordering::{Relaxed, SeqCst},
        mpsc,
    },
    time::{Duration, Instant},
};

const SEGMENT_BYTES: u64 = 50 << 20;
const SEGMENT_SECS: i64 = 3600;
/// The one table whose rows may lie here (`Config::append_store`).
pub(crate) const TABLE_NAME: &str = "message";
pub(crate) fn table_name() -> &'static str {
    #[cfg(test)]
    if raw::on() {
        return "mail";
    }
    TABLE_NAME
}
/// A closed segment with fewer live bytes than this share gives them to the open one.
const SPARSE: u64 = if cfg!(test) { 2 } else { 10 };
/// So many entries are taken at a time where a segment is emptied (tests: steps as small as they get).
const PIECE: i64 = if cfg!(test) { 2 } else { 256 };
/// How long a row that went back to `stray.db` still shows here: longer than any statement that began before it did.
const MOVED_SHOWS: Duration = Duration::from_secs(600);
const CHUNK: u64 = 10;

/// Where a row belongs: the same few for all rows, kept once.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Place {
    pub from: String,
    pub to: String,
    /// Empty: it belongs where its id says (`Record::has_nodes`).
    pub addr: String,
    pub aliases: Vec<String>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Waiting {
    pub id: u64,
    pub device: [u8; 16],
    pub place: Place,
    pub received_at: i64,
    pub written: i64,
    pub envelope: Vec<u8>,
}
#[derive(Clone, Debug)]
pub enum Op {
    Put(Waiting),
    /// At this second. Kept also for an id that is not here (yet).
    Delete(u64, i64),
    /// The copy of a deletion another member has.
    Bury(Tomb),
}
#[derive(Clone, Debug, PartialEq)]
pub struct Tomb {
    pub id: u64,
    pub at: i64,
    pub written: i64,
    /// None: it belongs where its id says (`Record::has_nodes`).
    pub place: Option<Place>,
}
impl From<(u64, i64)> for Tomb {
    fn from((id, at): (u64, i64)) -> Self {
        let (written, place) = (0, None);
        Self {
            id,
            at,
            written,
            place,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Done {
    Stored,
    /// Was here already.
    Held,
    /// A row that lived ended.
    Deleted,
    /// A deletion of what did not live here.
    Buried,
    /// Deleted before it came: not stored.
    Gone,
    /// `stray.db` has the id, as a row or a deletion: the operation is that store's.
    There,
    /// Contradicts what is here under the id, by its place or contents (`stray::conflict`): nothing changed.
    Conflict,
}
/// What `stray.db` has under an id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum There {
    Nothing,
    Row,
    Deleted,
}

#[derive(Default)]
pub struct IdHash(u64);
impl Hasher for IdHash {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.write_u64(u64::from(*b));
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 ^= self.0 >> 32;
    }
}
type Ids<V> = HashMap<u64, V, BuildHasherDefault<IdHash>>;

/// `Entry::moving`.
const HERE: u8 = 0;
/// Going back to `stray.db`: both may have it (`MESSAGE_VIEW`).
const GOING: u8 = 1;
/// It is there, and noted here: shown to those who read already.
const NOTED: u8 = 2;
/// `End::place` of a deletion without one.
const NOWHERE: u16 = u16::MAX;

#[derive(Clone, Copy)]
struct Entry {
    id: u64,
    received_at: i64,
    written: i64,
    device: u32,
    /// The commit that ended it, 0 while it lives.
    dead: u32,
    segment: u32,
    /// `Stands`; that of its deletion counts once it has one.
    stand: u32,
    place: u16,
    /// Of its chunk.
    offset: u16,
    moving: u8,
    start: [u8; 3],
    bytes: u32,
}
impl Entry {
    fn here(&self) -> bool {
        self.dead == 0 && self.moving == HERE
    }
}
/// A deletion, under the `seq` of the row it ended if that was here.
#[derive(Clone, Copy)]
struct End {
    id: u64,
    written: i64,
    at: u32,
    segment: u32,
    stand: u32,
    place: u16,
    offset: u16,
}
trait Lies {
    fn offset(&self) -> u16;
}
impl Lies for Entry {
    fn offset(&self) -> u16 {
        self.offset
    }
}
impl Lies for End {
    fn offset(&self) -> u16 {
        self.offset
    }
}
/// By `seq`, 1024 of them to a chunk.
struct Chunks<T>(BTreeMap<u64, Vec<T>>);
impl<T> Default for Chunks<T> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}
fn offset(seq: u64) -> u16 {
    (seq & ((1 << CHUNK) - 1)) as u16
}
impl<T: Lies> Chunks<T> {
    fn get(&self, seq: u64) -> Option<&T> {
        let chunk = self.0.get(&(seq >> CHUNK))?;
        let at = chunk.binary_search_by_key(&offset(seq), T::offset).ok()?;
        Some(&chunk[at])
    }
    fn get_mut(&mut self, seq: u64) -> Option<&mut T> {
        let chunk = self.0.get_mut(&(seq >> CHUNK))?;
        let at = chunk.binary_search_by_key(&offset(seq), T::offset).ok()?;
        Some(&mut chunk[at])
    }
    /// What was there before.
    fn put(&mut self, seq: u64, t: T) -> Option<T> {
        let chunk = self.0.entry(seq >> CHUNK).or_default();
        match chunk.binary_search_by_key(&offset(seq), T::offset) {
            Ok(at) => Some(std::mem::replace(&mut chunk[at], t)),
            Err(at) => {
                chunk.insert(at, t);
                None
            }
        }
    }
    fn take(&mut self, seq: u64) -> Option<T> {
        let chunk = self.0.get_mut(&(seq >> CHUNK))?;
        let at = chunk.binary_search_by_key(&offset(seq), T::offset).ok()?;
        let t = chunk.remove(at);
        if chunk.is_empty() {
            self.0.remove(&(seq >> CHUNK));
        } else if chunk.capacity() > 32 && chunk.len() * 2 < chunk.capacity() {
            chunk.shrink_to(chunk.len() * 5 / 4);
        }
        Some(t)
    }
    fn after(&self, after: u64) -> impl Iterator<Item = (u64, &T)> {
        self.0
            .range(after >> CHUNK..)
            .flat_map(|(c, ts)| {
                ts.iter()
                    .map(move |t| (c << CHUNK | u64::from(t.offset()), t))
            })
            .skip_while(move |(seq, _)| *seq <= after)
    }
    fn last(&self, wanted: impl Fn(&T) -> bool) -> Option<u64> {
        self.0.iter().rev().find_map(|(c, ts)| {
            let t = ts.iter().rev().find(|t| wanted(t))?;
            Some(c << CHUNK | u64::from(t.offset()))
        })
    }
}
#[derive(Default, Clone, Copy, Debug)]
struct Segment {
    opened: i64,
    /// All that lie in the file, dead or alive.
    rows: u64,
    bytes: u64,
    live: u64,
    live_bytes: u64,
    /// Rows have moved out of it: they lie in it still.
    leaving: bool,
}
#[derive(Default)]
struct Index {
    rows: Chunks<Entry>,
    ids: Ids<u64>,
    /// Under the `seq` of a row that came again: that of the one before, while a reader may still see it.
    before: BTreeMap<u64, u64>,
    /// By device, then as the ids' texts sort (`by_text`).
    waiting: BTreeSet<(u32, u64, u8)>,
    devices: Vec<[u8; 16]>,
    device_no: HashMap<[u8; 16], u32>,
    places: Vec<Place>,
    ends: Chunks<End>,
    gone: Ids<u64>,
    stands: Stands,
    /// What waits in each lane, and for each holder out of reach (as SQLite orders the ids).
    lanes: [BTreeSet<u64>; 3],
    /// How many came to wait in a lane.
    #[cfg(test)]
    queued: u64,
    due: BTreeMap<i64, BTreeSet<u64>>,
    /// Rows, by id, that a way back which broke off left at `GOING`: some are there already (`Store::arrive`).
    halfway: Ids<u64>,
    /// How many of those that show here are in `stray.db` for good (`NOTED`).
    away: u64,
    marks: Marks,
    dead: VecDeque<(u32, u64)>,
    segments: BTreeMap<u32, Segment>,
    commit: u32,
    seq: u64,
}
/// So many dead rows are taken out of the memory at once.
const CLEAN: usize = 2048;
/// What an id is to a commit.
#[derive(Clone, Copy)]
enum State {
    New,
    There,
    Row(u64),
    /// Since this second.
    End(u64, i64),
}
impl Index {
    fn device(&mut self, device: [u8; 16]) -> u32 {
        *self.device_no.entry(device).or_insert_with(|| {
            self.devices.push(device);
            self.devices.len() as u32 - 1
        })
    }
    /// The rows come by `seq`, but for those of a start, where a segment has older ones that moved into it.
    fn insert(&mut self, seq: u64, entry: Entry) {
        // Killed between a move and the drop of the old segment: twice, the later segment counts.
        if let Some(old) = self.rows.put(seq, entry) {
            self.count(&old, false);
        }
        if let Some(old) = self.ids.insert(entry.id, seq)
            && old != seq
            && self.rows.get(old).is_some()
        {
            self.before.insert(seq, old);
        }
        let (text, digits) = by_text(entry.id);
        self.waiting.insert((entry.device, text, digits));
        self.seq = self.seq.max(seq);
        self.count(&entry, true);
    }
    fn count(&mut self, e: &Entry, more: bool) {
        let s = self.segments.entry(e.segment).or_default();
        let bytes = u64::from(e.bytes);
        if more {
            s.rows += 1;
            s.live += 1;
            s.live_bytes += bytes;
            s.bytes += bytes;
        } else {
            s.live -= 1;
            s.live_bytes -= bytes;
        }
    }
    fn end(&mut self, seq: u64) {
        let commit = self.commit;
        if let Some(e) = self.rows.get_mut(seq)
            && e.dead == 0
        {
            e.dead = commit;
            let e = *e;
            self.away -= u64::from(e.moving == NOTED);
            self.count(&e, false);
            self.dead.push_back((commit, seq));
        }
    }
    /// A deletion, in the place of its row. What is owed for it is set after.
    fn bury(&mut self, seq: u64, mut end: End) {
        if let Some(stand) = self.rows.get(seq).map(|e| e.stand) {
            end.stand = stand;
        }
        self.gone.insert(end.id, seq);
        self.ends.put(seq, end);
        self.seq = self.seq.max(seq);
        self.end(seq);
    }
    /// A deletion leaves the memory, and all that is noted of it.
    fn forget(&mut self, seq: u64) {
        self.set_stand(seq, 0);
        if let Some(e) = self.ends.take(seq) {
            self.gone.remove(&e.id);
        }
    }
    /// Takes out what no reader with a pin before `least` can see any more, a part at a time.
    fn clean(&mut self, least: u32) {
        for _ in 0..CLEAN {
            let Some(&(commit, seq)) = self.dead.front() else {
                return;
            };
            if commit > least {
                return;
            }
            self.dead.pop_front();
            let Some(e) = self.rows.take(seq) else {
                continue;
            };
            self.before.remove(&seq);
            if self.ids.get(&e.id) == Some(&seq) {
                self.ids.remove(&e.id);
            }
            // The last of them in the chain: it ended before those that came after it.
            let after = self.all(e.id).last();
            if let Some((after, _)) = after
                && self.before.get(&after) == Some(&seq)
            {
                self.before.remove(&after);
            }
            if self.all(e.id).all(|(_, other)| other.device != e.device) {
                let (text, digits) = by_text(e.id);
                self.waiting.remove(&(e.device, text, digits));
            }
        }
    }
    /// The rows under an id, the last first: more than one only while a reader may see one that was let go of.
    fn all(&self, id: u64) -> impl Iterator<Item = (u64, Entry)> + '_ {
        let mut next = self.ids.get(&id).copied();
        std::iter::from_fn(move || {
            let seq = next?;
            next = self.before.get(&seq).copied();
            self.rows.get(seq).map(|e| (seq, *e))
        })
    }
    fn lives(&self, id: u64) -> Option<(u64, Entry)> {
        let seq = *self.ids.get(&id)?;
        let e = *self.rows.get(seq)?;
        (e.dead == 0).then_some((seq, e))
    }
    fn state(&self, id: u64, stray: impl Fn(u64) -> Result<There>) -> Result<State> {
        if let Some(seq) = self.gone.get(&id) {
            return Ok(State::End(*seq, i64::from(self.ends.get(*seq).unwrap().at)));
        }
        let row = self.lives(id);
        Ok(match row {
            Some((seq, e)) if e.moving == HERE => State::Row(seq),
            _ => match (stray(id)?, row) {
                // It was to go there, and did not get there.
                (There::Nothing, Some((seq, e))) if e.moving == GOING => State::Row(seq),
                (There::Nothing, _) => State::New,
                _ => State::There,
            },
        })
    }
}

struct Shared {
    path: PathBuf,
    /// New rows come here (`AppendStore::On`).
    on: AtomicBool,
    /// The file was emptied: nothing of it counts any more.
    void: AtomicBool,
    /// Whether `stray.db` may have rows of the table: until it has none, whoever reads looks there too.
    both: AtomicBool,
    index: RwLock<Index>,
    /// The commits readers stand at, each with how many.
    pins: Mutex<BTreeMap<u32, usize>>,
    /// As `Target::dirty`.
    dirty: [std::sync::atomic::AtomicI64; 2],
    /// Probe: nanoseconds spent in commits, their fsync with them.
    synced: std::sync::atomic::AtomicU64,
}
impl Shared {
    fn commit(&self, tx: rusqlite::Transaction) -> Result<()> {
        let at = Instant::now();
        let done = tx.commit().map_err(err);
        self.synced
            .fetch_add(at.elapsed().as_nanos() as u64, Relaxed);
        done
    }
    fn pin(&self) -> (u32, u64) {
        let index = self.index.read().unwrap();
        *self.pins.lock().unwrap().entry(index.commit).or_default() += 1;
        (index.commit, index.seq)
    }
    fn unpin(&self, commit: u32) {
        let mut pins = self.pins.lock().unwrap();
        let n = pins.get_mut(&commit).unwrap();
        *n -= 1;
        if *n == 0 {
            pins.remove(&commit);
        }
    }
    fn least(&self) -> u32 {
        let pins = self.pins.lock().unwrap();
        pins.first_key_value().map_or(u32::MAX, |(c, _)| *c)
    }
}

struct Writer {
    db: Connection,
    open: u32,
    places: HashMap<Place, u16>,
    /// Rows given back to `stray.db`, until they show here no more.
    moved: VecDeque<(Instant, u64)>,
    /// What went to `stray.db` or was let go: since which commit no new reader sees it. Its row and the note that it went
    /// leave the file together (`Store::purge`).
    left: VecDeque<(u32, u64)>,
    /// Which of both are noted as gone to `stray.db`, by id and by `seq`: a start gives them again if they are not there.
    noted: Ids<u64>,
    noted_ids: Ids<u64>,
    /// Segments without a live row, and the commit after which no reader looks there.
    empty: Vec<(u32, u32)>,
    /// How many of `Stands::list` are on the disk.
    saved: usize,
    /// Records whose stand in memory is not on the disk yet, all of them done, and since when.
    late: BTreeSet<u64>,
    late_since: Option<Instant>,
    /// Where `expire` goes on.
    expired: u64,
    /// The segment whose rows move, up to which `seq`, and which stands have left it.
    from: u32,
    upto: u64,
    carried: Ids<()>,
}
#[derive(Clone)]
pub struct Store {
    shared: Arc<Shared>,
    writer: Arc<Mutex<Writer>>,
}

/// Called between two steps (tests: a crash there).
pub type Step<'a> = &'a mut dyn FnMut(&'static str);

/// The part of `stray.db` a move needs. `put` and `delete` are on the disk when they return, each record with all that is
/// owed for it.
pub trait Stray {
    fn there(&self, id: u64) -> Result<There>;
    fn put(&self, rows: &[(Waiting, Stand)]) -> Result<()>;
    fn delete(&self, ends: &[(Tomb, Stand)]) -> Result<()>;
    /// Queues what it has under these ids for a check with all their holders, on the disk when this returns.
    fn ask_holders(&self, ids: &[u64]) -> Result<()>;
}

const DELETED: i64 = 0;
const MOVED: i64 = 1;
/// Let go of (`Store::discard`): no deletion, and not in `stray.db` either.
const DROPPED: i64 = 2;
/// The places of a commit: those known, and those that come with it.
struct Places<'a> {
    known: &'a HashMap<Place, u16>,
    list: &'a [Place],
    new: Vec<Place>,
}
impl Places<'_> {
    fn number(&mut self, place: &Place) -> u16 {
        if let Some(n) = self.known.get(place) {
            return *n;
        }
        let at = self.new.iter().position(|p| p == place);
        let at = at.unwrap_or_else(|| {
            self.new.push(place.clone());
            self.new.len() - 1
        });
        (self.list.len() + at) as u16
    }
    /// Whether what lies at `n` belongs there: by address, as `stray.rs` compares.
    fn same(&self, n: u16, place: Option<&Place>) -> bool {
        let n = usize::from(n);
        let lies = self
            .list
            .get(n)
            .or_else(|| self.new.get(n.checked_sub(self.list.len())?));
        let named = |p: Option<&Place>| p.filter(|p| !p.addr.is_empty()).cloned();
        match (named(lies), named(place)) {
            (Some(a), Some(b)) => a.addr == b.addr && a.aliases == b.aliases,
            (a, b) => a.is_none() && b.is_none(),
        }
    }
}
/// A deletion for the disk.
struct NewEnd {
    id: u64,
    at: i64,
    written: i64,
    place: u16,
    /// Where its row lies: `expire` takes it along.
    row: Option<u32>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path).map_err(err)?;
        db.set_prepared_statement_cache_capacity(128);
        db.execute_batch(
            "PRAGMA page_size=1024; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;
             PRAGMA busy_timeout=5000; PRAGMA cache_size=-1024;
             CREATE TABLE IF NOT EXISTS segment(n INTEGER PRIMARY KEY, opened INTEGER NOT NULL, seq INTEGER NOT NULL, leaving INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS place(n INTEGER PRIMARY KEY, place TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS stand(n INTEGER PRIMARY KEY, lane INTEGER, known TEXT, dependencies TEXT NOT NULL, due TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS mark(name TEXT PRIMARY KEY, n INTEGER NOT NULL) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS left_over(seq INTEGER PRIMARY KEY);
             INSERT OR IGNORE INTO stand VALUES(0,NULL,NULL,'[]','[]');",
        )
        .map_err(err)?;
        let store = Self {
            shared: Arc::new(Shared {
                path: path.into(),
                on: false.into(),
                void: false.into(),
                both: true.into(),
                index: Default::default(),
                pins: Default::default(),
                dirty: [i64::MAX.into(), i64::MAX.into()],
                synced: 0.into(),
            }),
            writer: Arc::new(Mutex::new(Writer {
                noted: Default::default(),
                noted_ids: Default::default(),
                db,
                open: 0,
                places: Default::default(),
                moved: Default::default(),
                left: Default::default(),
                empty: Default::default(),
                saved: 0,
                late: Default::default(),
                late_since: None,
                expired: 0,
                from: 0,
                upto: 0,
                carried: Default::default(),
            })),
        };
        store.load()?;
        Ok(store)
    }
    fn load(&self) -> Result<()> {
        let mut w = self.writer.lock().unwrap();
        let index = &mut *self.shared.index.write().unwrap();
        index.commit = 1;
        let segments: Vec<(i64, i64, i64)> =
            w.db.prepare("SELECT n, seq, opened FROM segment ORDER BY n")
                .and_then(|mut s| {
                    s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                        .collect()
                })
                .map_err(err)?;
        let leaving: BTreeSet<i64> =
            w.db.prepare("SELECT n FROM segment WHERE leaving")
                .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
                .map_err(err)?;
        let mut places = HashMap::new();
        {
            let mut s =
                w.db.prepare("SELECT n, place FROM place ORDER BY n")
                    .map_err(err)?;
            let mut rows = s.query([]).map_err(err)?;
            while let Some(r) = rows.next().map_err(err)? {
                let place: Place =
                    serde_json::from_str(&r.get::<_, String>(1).map_err(err)?).map_err(err)?;
                places.insert(place.clone(), index.places.len() as u16);
                index.places.push(place);
            }
        }
        // The ends first: a row that ended takes no memory.
        let mut moved = Ids::<()>::default();
        for &(n, given, _) in &segments {
            index.seq = index.seq.max(given as u64);
            let mut s =
                w.db.prepare(&format!(
                    "SELECT seq,id,at,kind,place,written FROM end_{n} ORDER BY seq"
                ))
                .map_err(err)?;
            let mut rows = s.query([]).map_err(err)?;
            while let Some(r) = rows.next().map_err(err)? {
                let read = || -> rusqlite::Result<_> {
                    let seq = r.get::<_, i64>(0)? as u64;
                    let end = End {
                        id: r.get::<_, i64>(1)? as u64,
                        at: r.get::<_, i64>(2)? as u32,
                        written: r.get(5)?,
                        segment: n as u32,
                        stand: 0,
                        place: r.get::<_, Option<u16>>(4)?.unwrap_or(NOWHERE),
                        offset: offset(seq),
                    };
                    Ok((seq, r.get::<_, i64>(3)? != DELETED, end))
                };
                let (seq, went, end) = read().map_err(err)?;
                if went {
                    index.seq = index.seq.max(seq);
                    moved.insert(seq, ());
                } else {
                    index.bury(seq, end);
                }
            }
        }
        for &(n, _, opened) in &segments {
            let segment = n as u32;
            {
                let s = index.segments.entry(segment).or_default();
                (s.opened, s.leaving) = (opened, leaving.contains(&n));
            }
            let mut s = w
                .db
                .prepare(&format!(
                    "SELECT seq,id,device,place,received_at,written,length(envelope),substr(envelope,1,3) FROM row_{n}"
                ))
                .map_err(err)?;
            let mut rows = s.query([]).map_err(err)?;
            while let Some(r) = rows.next().map_err(err)? {
                let read = || -> rusqlite::Result<_> {
                    let start = r.get_ref(7)?.as_blob()?;
                    let mut first = [0; 3];
                    first[..start.len()].copy_from_slice(start);
                    let seq = r.get::<_, i64>(0)? as u64;
                    let entry = Entry {
                        id: r.get::<_, i64>(1)? as u64,
                        received_at: r.get(4)?,
                        written: r.get(5)?,
                        device: 0,
                        dead: 0,
                        segment,
                        stand: 0,
                        place: r.get(3)?,
                        offset: offset(seq),
                        moving: HERE,
                        start: first,
                        bytes: r.get(6)?,
                    };
                    Ok((seq, r.get::<_, [u8; 16]>(2)?, entry))
                };
                let (seq, device, mut entry) = read().map_err(err)?;
                index.seq = index.seq.max(seq);
                if index.gone.contains_key(&entry.id) || moved.contains_key(&seq) {
                    let s = index.segments.get_mut(&segment).unwrap();
                    s.rows += 1;
                    s.bytes += u64::from(entry.bytes);
                    continue;
                }
                entry.device = index.device(device);
                index.insert(seq, entry);
            }
        }
        stand::load(&w.db, index, &segments)?;
        w.saved = index.stands.list.len();
        w.open = segments.last().map_or(0, |s| s.0 as u32);
        w.places = places;
        Ok(())
    }

    /// `commit_owing` where nothing is owed to anybody.
    pub fn commit(&self, ops: &[Op], stray: impl Fn(u64) -> Result<There>) -> Result<Vec<Done>> {
        let none = Debt::default();
        self.commit_all(&mut ops.iter().map(|op| (op, &none)), &stray)
    }
    /// All of `ops` in one commit, with what is owed for each, synced when this returns. `stray`: what the other store has
    /// under an id; the one writer asks it for every new id, so that none lives in both.
    pub fn commit_owing(
        &self,
        ops: &[(Op, Debt)],
        stray: impl Fn(u64) -> Result<There>,
    ) -> Result<Vec<Done>> {
        self.commit_all(&mut ops.iter().map(|(op, debt)| (op, debt)), &stray)
    }
    fn commit_all(
        &self,
        ops: &mut dyn Iterator<Item = (&Op, &Debt)>,
        stray: &dyn Fn(u64) -> Result<There>,
    ) -> Result<Vec<Done>> {
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        let open = w.open;
        let mut done = Vec::new();
        let mut puts: BTreeMap<u64, (&Waiting, u16)> = BTreeMap::new();
        let mut ends: BTreeMap<u64, NewEnd> = BTreeMap::new();
        // Deleted again, later: which end, and since when now.
        let mut later: BTreeMap<u64, i64> = BTreeMap::new();
        let mut stands: BTreeMap<u64, Stand> = BTreeMap::new();
        let mut again = Vec::new();
        let new: Vec<(u16, Place)>;
        {
            let index = self.shared.index.read().unwrap();
            let mut places = Places {
                known: &w.places,
                list: &index.places,
                new: Vec::new(),
            };
            let mut batch = Ids::<State>::default();
            let mut last = index.seq;
            for (op, debt) in ops {
                let (id, end) = match op {
                    Op::Put(row) => (row.id, None),
                    Op::Delete(id, at) => (*id, Some((*at, None))),
                    Op::Bury(tomb) => (tomb.id, Some((tomb.at, Some(tomb)))),
                };
                let before = match batch.get(&id) {
                    Some(state) => *state,
                    None => index.state(id, stray)?,
                };
                let lies = match before {
                    State::Row(seq) => puts
                        .get(&seq)
                        .map(|p| p.1)
                        .or_else(|| index.rows.get(seq).map(|e| e.place)),
                    State::End(seq, _) => ends
                        .get(&seq)
                        .map(|e| e.place)
                        .or_else(|| index.ends.get(seq).map(|e| e.place)),
                    _ => None,
                };
                let fits = match op {
                    Op::Put(row) => {
                        lies.is_none_or(|n| places.same(n, Some(&row.place)))
                            && match before {
                                State::Row(seq) => match puts.get(&seq) {
                                    Some((other, _)) => same(row, other),
                                    None => {
                                        let segment = index.rows.get(seq).unwrap().segment;
                                        self.lying(&w.db, &index, segment, seq as i64)?
                                            .is_some_and(|other| same(row, &other))
                                    }
                                },
                                _ => true,
                            }
                    }
                    Op::Bury(tomb) => lies.is_none_or(|n| places.same(n, tomb.place.as_ref())),
                    Op::Delete(..) => true,
                };
                if !fits {
                    done.push(Done::Conflict);
                    continue;
                }
                let (seq, now) = match (before, op) {
                    (State::There, _) => {
                        done.push(Done::There);
                        continue;
                    }
                    (State::New, _) => {
                        last += 1;
                        (
                            last,
                            end.map_or(State::Row(last), |(at, _)| State::End(last, at)),
                        )
                    }
                    (State::Row(seq), _) => {
                        (seq, end.map_or(before, |(at, _)| State::End(seq, at)))
                    }
                    (State::End(seq, was), _) => (
                        seq,
                        end.map_or(before, |(at, _)| State::End(seq, at.max(was))),
                    ),
                };
                batch.insert(id, now);
                done.push(match (before, op) {
                    (State::End(..), Op::Put(_)) => Done::Gone,
                    (State::New, Op::Put(_)) => Done::Stored,
                    (_, Op::Put(_)) => Done::Held,
                    (State::Row(_), _) => Done::Deleted,
                    _ => Done::Buried,
                });
                match (before, op, end) {
                    (State::New, Op::Put(row), _) => {
                        puts.insert(seq, (row, places.number(&row.place)));
                    }
                    (State::New, _, Some((at, tomb))) => {
                        let end = NewEnd {
                            id,
                            at,
                            written: tomb.map_or(0, |t| t.written),
                            place: tomb
                                .and_then(|t| t.place.as_ref())
                                .map_or(NOWHERE, |p| places.number(p)),
                            row: None,
                        };
                        ends.insert(seq, end);
                    }
                    (State::Row(_), _, Some((at, _))) => {
                        let (place, written, segment) = match puts.get(&seq) {
                            Some((row, place)) => (*place, row.written, open),
                            None => {
                                let e = index.rows.get(seq).unwrap();
                                (e.place, e.written, e.segment)
                            }
                        };
                        let end = NewEnd {
                            id,
                            at,
                            written,
                            place,
                            row: Some(segment),
                        };
                        ends.insert(seq, end);
                    }
                    (State::End(_, was), _, Some((at, _))) if at > was => {
                        match ends.get_mut(&seq) {
                            Some(end) => end.at = at,
                            None => drop(later.insert(seq, at)),
                        }
                    }
                    // A live copy of a deleted row that would have to be handed on: refused, as in `Target::merge`.
                    (State::End(..), Op::Put(_), _) if debt.parity => continue,
                    _ => {}
                }
                let was = index.stand(seq).cloned().unwrap_or_default();
                let stand = stands.entry(seq).or_insert_with(|| was.clone());
                stand.written(debt);
                if debt.parity && !matches!(before, State::New) {
                    again.push((stand.lane.unwrap(), seq));
                }
            }
            stands.retain(|seq, stand| index.stand(*seq).unwrap_or(&index.stands.list[0]) != stand);
            let from = index.places.len() as u16;
            new = (from..).zip(places.new).collect();
        }
        if puts.is_empty() && ends.is_empty() && later.is_empty() && stands.is_empty() {
            return Ok(done);
        }
        let log = Log::new(w, &mut self.shared.index.write().unwrap(), &stands);
        let tx = w.db.transaction().map_err(err)?;
        for (n, place) in &new {
            tx.execute(
                "INSERT INTO place VALUES(?,?)",
                params![n, serde_json::to_string(place).map_err(err)?],
            )
            .map_err(err)?;
        }
        for (seq, (row, place)) in &puts {
            tx.prepare_cached(&format!("INSERT INTO row_{open} VALUES(?,?,?,?,?,?,?)"))
                .and_then(|mut s| {
                    s.execute(params![
                        *seq as i64,
                        row.id as i64,
                        row.device,
                        place,
                        row.received_at,
                        row.written,
                        row.envelope
                    ])
                })
                .map_err(err)?;
        }
        for (seq, end) in &ends {
            tx.prepare_cached(&format!(
                "INSERT INTO end_{open} VALUES(?,?,?,{DELETED},?,?,?)"
            ))
            .and_then(|mut s| {
                s.execute(params![
                    *seq as i64,
                    end.id as i64,
                    end.at,
                    (end.place != NOWHERE).then_some(end.place),
                    end.written,
                    end.row
                ])
            })
            .map_err(err)?;
        }
        for (seq, at) in &later {
            let lies = self.shared.index.read().unwrap();
            let lies = lies.ends.get(*seq).unwrap().segment;
            let run = |sql: String, seq: i64, at: Option<i64>| {
                let mut s = tx.prepare_cached(&sql)?;
                match at {
                    Some(at) => s.execute([seq, at]),
                    None => s.execute([seq]),
                }
            };
            let seq = *seq as i64;
            if lies != open {
                run(
                    format!("INSERT INTO end_{open} SELECT * FROM end_{lies} WHERE seq=?"),
                    seq,
                    None,
                )
                .and_then(|_| run(format!("DELETE FROM end_{lies} WHERE seq=?"), seq, None))
                .map_err(err)?;
            }
            run(
                format!("UPDATE end_{open} SET at=?2 WHERE seq=?1"),
                seq,
                Some(*at),
            )
            .map_err(err)?;
        }
        log.write(&tx, &self.shared, open, w.saved)?;
        // With `synchronous=FULL` the WAL is synced here. Nobody who reads holds or wants anything this holds.
        self.shared.commit(tx)?;
        let mut index = self.shared.index.write().unwrap();
        index.commit += 1;
        for (n, place) in new {
            debug_assert_eq!(usize::from(n), index.places.len());
            index.places.push(place.clone());
            w.places.insert(place, n);
        }
        for (seq, (row, place)) in puts {
            let mut start = [0; 3];
            let n = row.envelope.len().min(3);
            start[..n].copy_from_slice(&row.envelope[..n]);
            let entry = Entry {
                id: row.id,
                received_at: row.received_at,
                written: row.written,
                device: index.device(row.device),
                dead: 0,
                segment: open,
                stand: 0,
                place,
                offset: offset(seq),
                moving: HERE,
                start,
                bytes: row.envelope.len() as u32,
            };
            index.insert(seq, entry);
        }
        for (seq, end) in ends {
            let end = End {
                id: end.id,
                written: end.written,
                at: end.at as u32,
                segment: open,
                stand: 0,
                place: end.place,
                offset: offset(seq),
            };
            index.bury(seq, end);
        }
        for (seq, at) in later {
            let end = index.ends.get_mut(seq).unwrap();
            (end.at, end.segment) = (at as u32, open);
        }
        log.written(w, &mut index);
        let least = self.shared.least();
        index.clean(least);
        drop(index);
        for (lane, seq) in again {
            self.wake(lane, seq);
        }
        Ok(done)
    }

    pub fn path(&self) -> &Path {
        &self.shared.path
    }
    /// Whether an operation on this id is this store's, whatever `stray.db` has: a deletion, or a row that is not there
    /// for certain.
    pub(crate) fn knows(&self, id: u64) -> bool {
        let index = self.shared.index.read().unwrap();
        index.gone.contains_key(&id) || index.lives(id).is_some_and(|(_, e)| e.moving != NOTED)
    }
    /// Notes still say what went to `stray.db`: until they are gone, a start gives what it misses there again.
    pub(crate) fn unsettled(&self) -> bool {
        let w = self.writer.lock().unwrap();
        !w.moved.is_empty() || !w.left.is_empty()
    }
    /// Whether this store knows the id to be deleted.
    pub fn gone(&self, id: u64) -> bool {
        self.shared.index.read().unwrap().gone.contains_key(&id)
    }
    /// Rows that live here, ends, segments, and the bytes of the rows.
    pub fn counts(&self) -> (usize, usize, usize, u64) {
        let i = self.shared.index.read().unwrap();
        let (live, bytes) = i
            .segments
            .values()
            .fold((0, 0), |(n, b), s| (n + s.live, b + s.bytes));
        (live as usize, i.gone.len(), i.segments.len(), bytes)
    }

    /// One step of what makes room, in one commit and for `HOLD` at most: takes closed segments without live rows away,
    /// and empties those with few into the open one, `most` rows a call at most. True while there is more to do.
    pub fn sweep(&self, most: usize, step: Step) -> Result<bool> {
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        w.stop_showing(&self.shared);
        let until = Instant::now() + HOLD;
        if self.purge(w, until, step)? {
            return Ok(true);
        }
        let closed: Vec<(u32, Segment)> = {
            let index = self.shared.index.read().unwrap();
            let all = index.segments.iter().filter(|(n, _)| **n != w.open);
            w.empty
                .retain(|(n, _)| index.segments.get(n).is_some_and(|s| s.rows > 0));
            for (n, _) in all.clone().filter(|(_, s)| s.live == 0 && s.rows > 0) {
                if !w.empty.iter().any(|(e, _)| e == n) {
                    w.empty.push((*n, index.commit));
                }
            }
            all.map(|(n, s)| (*n, *s)).collect()
        };
        let least = self.shared.least();
        for (n, s) in closed {
            if s.live > 0 {
                if (s.leaving || s.live_bytes * SPARSE < s.bytes)
                    && self.move_rows(w, n, most, until, step)?
                {
                    return Ok(true);
                }
            } else if s.rows > 0 {
                if w.empty.iter().any(|(e, c)| *e == n && *c < least) {
                    self.wipe(w, n, until)?;
                    step("wiped a part of a segment");
                    return Ok(true);
                }
            } else {
                // The ends stay as long as they are needed, in a segment that has nothing else.
                let ends: bool =
                    w.db.query_row(&format!("SELECT EXISTS(SELECT 1 FROM end_{n})"), [], |r| {
                        r.get(0)
                    })
                    .map_err(err)?;
                if !ends {
                    let done = self.carry(w, n, until, step);
                    if done.is_err() {
                        // Not on the disk: none of them counts as carried.
                        w.carried.clear();
                    }
                    return done.map(|()| true);
                }
            }
        }
        Ok(false)
    }
    /// Takes out what left, once no reader can see it: until its row is gone from every segment, the note has to stay. False:
    /// nothing to do.
    fn purge(&self, w: &mut Writer, until: Instant, step: Step) -> Result<bool> {
        let least = self.shared.least();
        let over = |at: Option<&(u32, u64)>| at.is_some_and(|(commit, _)| *commit <= least);
        if !over(w.left.front()) {
            return Ok(false);
        }
        let (segments, given) = {
            let index = self.shared.index.read().unwrap();
            let all = index.segments.iter().map(|(n, s)| (*n, s.rows > 0));
            (all.collect::<Vec<_>>(), index.seq)
        };
        let mut purged = Vec::new();
        let tx = w.db.transaction().map_err(err)?;
        let mut n = 0;
        while over(w.left.get(n)) && n < PIECE as usize && (n == 0 || Instant::now() < until) {
            let seq = w.left[n].1;
            purged.push(seq);
            for (segment, rows) in &segments {
                if *rows {
                    tx.prepare_cached(&format!("DELETE FROM row_{segment} WHERE seq=?"))
                        .and_then(|mut s| s.execute([seq as i64]))
                        .map_err(err)?;
                }
                tx.prepare_cached(&format!(
                    "DELETE FROM end_{segment} WHERE seq=? AND kind<>{DELETED}"
                ))
                .and_then(|mut s| s.execute([seq as i64]))
                .map_err(err)?;
            }
            if seq == given {
                keep_given(&tx, w.open, given)?;
            }
            n += 1;
        }
        self.shared.commit(tx)?;
        w.left.drain(..n);
        for seq in purged {
            // Only this note: the id may have gone there once more.
            if let Some(id) = w.noted_ids.remove(&seq)
                && w.noted.get(&id) == Some(&seq)
            {
                w.noted.remove(&id);
            }
        }
        step("purged");
        Ok(true)
    }
    /// Rows of segment `n` that live go to the open one, each with its stand. False: none found.
    fn move_rows(
        &self,
        w: &mut Writer,
        n: u32,
        most: usize,
        until: Instant,
        step: Step,
    ) -> Result<bool> {
        if w.from != n {
            (w.from, w.upto) = (n, 0);
            w.carried.clear();
        }
        let open = w.open;
        let mut rows = Vec::new();
        let mut ended = false;
        let tx = w.db.transaction().map_err(err)?;
        'all: loop {
            let some: Vec<i64> = tx
                .prepare_cached(&format!(
                    "SELECT seq FROM row_{n} WHERE seq>? ORDER BY seq LIMIT {PIECE}"
                ))
                .and_then(|mut s| s.query_map([w.upto as i64], |r| r.get(0))?.collect())
                .map_err(err)?;
            if some.is_empty() {
                ended = true;
                break;
            }
            for seq in some {
                let lives = {
                    let index = self.shared.index.read().unwrap();
                    let row = index.rows.get(seq as u64);
                    row.is_some_and(|e| e.segment == n && e.dead == 0)
                };
                if lives {
                    if rows.len() == most || (!rows.is_empty() && Instant::now() >= until) {
                        break 'all;
                    }
                    tx.prepare_cached(&format!(
                        "INSERT INTO row_{open} SELECT * FROM row_{n} WHERE seq=?"
                    ))
                    .and_then(|mut s| s.execute([seq]))
                    .map_err(err)?;
                    rows.push(seq as u64);
                }
                w.upto = seq as u64;
            }
            if Instant::now() >= until {
                break;
            }
        }
        if rows.is_empty() {
            // Only dead ones so far: on from there. To the end, though some live: from the start with the next sweep.
            if ended {
                w.upto = 0;
            }
            return Ok(!ended);
        }
        let log = {
            let mut index = self.shared.index.write().unwrap();
            Log::of(&mut index, rows.iter().copied())
        };
        // Told for good: a start could not see any more that rows of it live elsewhere.
        tx.execute(
            "UPDATE segment SET leaving=1 WHERE n=? AND NOT leaving",
            [n],
        )
        .map_err(err)?;
        log.write(&tx, &self.shared, open, w.saved)?;
        self.shared.commit(tx)?;
        step("moved between segments");
        w.carried.extend(rows.iter().map(|seq| (*seq, ())));
        let mut index = self.shared.index.write().unwrap();
        index.commit += 1;
        for seq in rows {
            let e = *index.rows.get(seq).unwrap();
            index.count(&e, false);
            let e = Entry { segment: open, ..e };
            *index.rows.get_mut(seq).unwrap() = e;
            index.count(&e, true);
        }
        index.segments.get_mut(&n).unwrap().leaving = true;
        log.written(w, &mut index);
        Ok(true)
    }
    /// Dead rows of a segment without live ones go. Not by one `DROP`: it reads and frees all 50 MB at once.
    fn wipe(&self, w: &mut Writer, n: u32, until: Instant) -> Result<()> {
        let tx = w.db.transaction().map_err(err)?;
        let mut left = true;
        while left {
            let some: Vec<i64> = tx
                .prepare_cached(&format!(
                    "SELECT seq FROM row_{n} ORDER BY seq LIMIT {}",
                    PIECE.min(16)
                ))
                .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
                .map_err(err)?;
            left = !some.is_empty();
            for seq in some {
                tx.prepare_cached(&format!("DELETE FROM row_{n} WHERE seq=?"))
                    .and_then(|mut s| s.execute([seq]))
                    .map_err(err)?;
            }
            if Instant::now() >= until {
                break;
            }
        }
        self.shared.commit(tx)?;
        if !left {
            let mut index = self.shared.index.write().unwrap();
            let s = index.segments.get_mut(&n).unwrap();
            (s.rows, s.bytes) = (0, 0);
        }
        Ok(())
    }
    /// The stands noted in a segment go to the open one, those of records that are still here as they are now, each part
    /// in the commit that takes it out; then the segment goes. An entry left there is older than the one written here.
    fn carry(&self, w: &mut Writer, n: u32, until: Instant, step: Step) -> Result<()> {
        if w.from != n {
            (w.from, w.upto) = (n, 0);
            w.carried.clear();
        }
        let open = w.open;
        let tx = w.db.transaction().map_err(err)?;
        let (mut log, mut left): (Option<Log>, bool) = (None, true);
        while left {
            let some: Vec<(i64, i64)> = tx
                .prepare_cached(&format!(
                    "SELECT n,seq FROM stand_{n} ORDER BY n LIMIT {PIECE}"
                ))
                .and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
                .map_err(err)?;
            let Some((last, _)) = some.last().copied() else {
                left = false;
                break;
            };
            let part = {
                let mut index = self.shared.index.write().unwrap();
                let seqs = some.iter().map(|(_, seq)| *seq as u64);
                let seqs: Vec<u64> = seqs
                    .filter(|s| index.stand(*s).is_some() && w.carried.insert(*s, ()).is_none())
                    .collect();
                Log::of(&mut index, seqs.into_iter())
            };
            tx.prepare_cached(&format!("DELETE FROM stand_{n} WHERE n<=?"))
                .and_then(|mut s| s.execute([last]))
                .map_err(err)?;
            log = Some(match log {
                Some(before) => before.and(part),
                None => part,
            });
            if Instant::now() >= until {
                break;
            }
        }
        if let Some(log) = &log {
            log.write(&tx, &self.shared, open, w.saved)?;
        }
        if !left {
            tx.execute_batch(&format!(
                "DROP TABLE row_{n}; DROP TABLE end_{n}; DROP TABLE stand_{n}; DELETE FROM segment WHERE n={n}"
            ))
            .map_err(err)?;
        }
        self.shared.commit(tx)?;
        step(if left {
            "carried stands over"
        } else {
            "dropped a segment"
        });
        let mut index = self.shared.index.write().unwrap();
        if let Some(log) = log {
            log.written(w, &mut index);
        }
        if !left {
            index.segments.remove(&n);
            w.carried = Default::default();
            w.from = 0;
        }
        Ok(())
    }

    /// Lets deletions made before `before` go, of which nobody is owed anything, `most` a call at most and for `HOLD`. While
    /// this node hands over (`draining`) only those handed over (`set_handover`, `set_leave`). The row of one, if it still
    /// lies in a segment, goes with it: else it would live again at the next start. How many went, and whether there may
    /// be more: the next call goes on from there.
    pub fn expire(
        &self,
        before: i64,
        draining: bool,
        most: usize,
        step: Step,
    ) -> Result<(usize, bool)> {
        let w = &mut *self.writer.lock().unwrap();
        let until = Instant::now() + HOLD;
        let (old, next, leaving) = {
            let mut index = self.shared.index.write().unwrap();
            index.clean(self.shared.least());
            drop(index);
            let index = self.shared.index.read().unwrap();
            let (old, next) = index.over(w.expired, before, draining, most, until - HOLD / 2);
            let leaving = index.segments.iter().filter(|(_, s)| s.leaving);
            (old, next, leaving.map(|(n, _)| *n).collect::<Vec<_>>())
        };
        w.expired = next.unwrap_or(0);
        if old.is_empty() {
            return Ok((0, next.is_some()));
        }
        let mut n = 0;
        let tx = w.db.transaction().map_err(err)?;
        for (seq, end) in &old {
            let lies = end.segment;
            let row: Option<u32> = tx
                .prepare_cached(&format!("SELECT segment FROM end_{lies} WHERE seq=?"))
                .and_then(|mut s| s.query_row([*seq as i64], |r| r.get(0)))
                .map_err(err)?;
            for segment in row
                .iter()
                .chain(leaving.iter().filter(|n| Some(**n) != row))
            {
                let has = {
                    let index = self.shared.index.read().unwrap();
                    index.segments.get(segment).is_some_and(|s| s.rows > 0)
                };
                if has {
                    tx.prepare_cached(&format!("DELETE FROM row_{segment} WHERE seq=?"))
                        .and_then(|mut s| s.execute([*seq as i64]))
                        .map_err(err)?;
                }
            }
            tx.prepare_cached(&format!("DELETE FROM end_{lies} WHERE seq=?"))
                .and_then(|mut s| s.execute([*seq as i64]))
                .map_err(err)?;
            n += 1;
            if Instant::now() >= until {
                break;
            }
        }
        let last = self.shared.index.read().unwrap().seq;
        if old[..n].iter().any(|(seq, _)| *seq == last) {
            keep_given(&tx, w.open, last)?;
        }
        self.shared.commit(tx)?;
        step("expired");
        let more = n < old.len();
        if more {
            w.expired = old[n - 1].0;
        }
        let mut index = self.shared.index.write().unwrap();
        for (seq, _) in &old[..n] {
            index.forget(*seq);
            w.late.remove(seq);
        }
        Ok((n, more || next.is_some()))
    }

    /// Gives up to `most` rows and deletions back to `stray`, with what is owed for them. Each is on the disk there before
    /// this store lets go of it, and until then SQL sees it once (`moving`). True while there is more.
    pub fn withdraw(&self, stray: &impl Stray, most: usize, step: Step) -> Result<bool> {
        self.arrive(stray)?;
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        self.shared.both.store(true, SeqCst);
        let (rows, ends) = {
            let mut index = self.shared.index.write().unwrap();
            let ends: Vec<(u64, End)> = index
                .ends
                .after(0)
                .take(most)
                .map(|(seq, e)| (seq, *e))
                .collect();
            // Those whose way there failed go again.
            let rows: Vec<(u64, Entry)> = index
                .rows
                .after(0)
                .filter(|(_, e)| e.dead == 0 && e.moving != NOTED)
                .take(most.saturating_sub(ends.len()))
                .map(|(seq, e)| (seq, *e))
                .collect();
            for (seq, _) in &rows {
                index.rows.get_mut(*seq).unwrap().moving = GOING;
            }
            (rows, ends)
        };
        if rows.is_empty() && ends.is_empty() {
            return Ok(false);
        }
        if let Err(e) = self.hand(w, stray, &rows, &ends, step) {
            // Those that did not get there live here as before: repair, a leave and every reader have to see them.
            for (seq, e) in &rows {
                let nothing = stray.there(e.id).is_ok_and(|t| t == There::Nothing);
                let mut index = self.shared.index.write().unwrap();
                if nothing {
                    index.rows.get_mut(*seq).unwrap().moving = HERE;
                } else {
                    index.halfway.insert(e.id, *seq);
                }
            }
            return Err(e);
        }
        Ok(true)
    }
    pub(crate) fn halfway(&self, id: u64) -> bool {
        self.shared.index.read().unwrap().halfway.contains_key(&id)
    }
    /// Settles what a way back that broke off left in both stores, before anything becomes of it there: what got there is
    /// noted as moved, the rest lives here as before.
    pub(crate) fn arrive(&self, stray: &impl Stray) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let halfway: Vec<(u64, u64)> = {
            let index = self.shared.index.read().unwrap();
            index.halfway.iter().map(|(id, seq)| (*seq, *id)).collect()
        };
        if halfway.is_empty() {
            return Ok(());
        }
        w.rotate(&self.shared)?;
        let (mut there, mut here) = (Vec::new(), Vec::new());
        for (seq, id) in halfway {
            match stray.there(id)? {
                There::Nothing => here.push((seq, id)),
                _ => there.push((seq, id)),
            }
        }
        let tx = w.db.transaction().map_err(err)?;
        for (seq, id) in &there {
            note_gone(&tx, w.open, *seq, *id, MOVED)?;
        }
        self.shared.commit(tx)?;
        let mut index = self.shared.index.write().unwrap();
        index.halfway.clear();
        for (seq, _) in here {
            index.rows.get_mut(seq).unwrap().moving = HERE;
        }
        w.went(&mut index, there.into_iter());
        Ok(())
    }
    /// Lets go of a record in this version, without a deletion (`Target::discard`). `expected`: only while it waits so in
    /// its lane. False: it is not here so.
    pub(crate) fn discard(
        &self,
        id: u64,
        deleted: Option<i64>,
        expected: Option<(i64, Lane, &Option<Vec<u64>>)>,
        step: Step,
    ) -> Result<bool> {
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        let found = {
            let index = self.shared.index.read().unwrap();
            let found = index.by_id(id).filter(|(_, r)| r.at() == deleted);
            if let Some((slot, lane, known)) = expected
                && !found.as_ref().is_some_and(|(seq, r)| {
                    let stand = &index.stands.list[r.stand() as usize];
                    stand::slot(*seq) == slot
                        && stand.lane == Some(lane as u8)
                        && stand.known == *known
                })
            {
                return Err(err("copy version changed before discard"));
            }
            found
        };
        let Some((seq, r)) = found else {
            return Ok(false);
        };
        let tx = w.db.transaction().map_err(err)?;
        match &r {
            Rec::Row(e) => note_gone(&tx, w.open, seq, e.id, DROPPED)?,
            Rec::End(e) => end_as(&tx, w.open, seq, e.segment, DROPPED)?,
        }
        self.shared.commit(tx)?;
        step("let go");
        let mut index = self.shared.index.write().unwrap();
        index.commit += 1;
        match r {
            Rec::Row(_) => {
                index.set_stand(seq, 0);
                index.end(seq);
            }
            Rec::End(_) => index.forget(seq),
        }
        w.late.remove(&seq);
        w.left.push_back((index.commit, seq));
        let least = self.shared.least();
        index.clean(least);
        Ok(true)
    }
    /// `stray.db` lets go of a record that may have come from here (`then`; true: it has nothing under the id any more).
    /// Before that the note that it went there ends: a start would give the record again.
    pub(crate) fn let_go_there(&self, id: u64, then: impl FnOnce() -> Result<bool>) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let Some(seq) = w.noted.get(&id).copied() else {
            return then().map(|_| ());
        };
        let segments: Vec<u32> = {
            let index = self.shared.index.read().unwrap();
            index.segments.keys().copied().collect()
        };
        let tx = w.db.transaction().map_err(err)?;
        for s in segments {
            tx.prepare_cached(&format!(
                "UPDATE end_{s} SET kind={DROPPED} WHERE seq=? AND kind={MOVED}"
            ))
            .and_then(|mut q| q.execute([seq as i64]))
            .map_err(err)?;
        }
        self.shared.commit(tx)?;
        if then()? {
            // Its row still shows here for whoever began before it went.
            let mut index = self.shared.index.write().unwrap();
            index.commit += 1;
            index.end(seq);
        }
        Ok(())
    }
    fn hand(
        &self,
        w: &mut Writer,
        stray: &impl Stray,
        rows: &[(u64, Entry)],
        ends: &[(u64, End)],
        step: Step,
    ) -> Result<()> {
        let mut out = Vec::with_capacity(rows.len());
        for (seq, e) in rows {
            if stray.there(e.id)? != There::Nothing {
                continue;
            }
            let index = self.shared.index.read().unwrap();
            let row = Waiting {
                id: e.id,
                device: index.devices[e.device as usize],
                place: index.places[usize::from(e.place)].clone(),
                received_at: e.received_at,
                written: e.written,
                envelope: envelope(&w.db, e.segment, *seq).map_err(err)?,
            };
            out.push((row, index.stand(*seq).cloned().unwrap_or_default()));
        }
        let tombs: Vec<(Tomb, Stand)> = {
            let index = self.shared.index.read().unwrap();
            let tomb = |(seq, e): &(u64, End)| {
                let stand = index.stand(*seq).cloned().unwrap_or_default();
                (index.tomb(e), stand)
            };
            ends.iter().map(tomb).collect()
        };
        step("before the move");
        stray.put(&out)?;
        step("rows on the disk there");
        stray.delete(&tombs)?;
        step("deletions on the disk there");
        let open = w.open;
        let tx = w.db.transaction().map_err(err)?;
        for (seq, e) in rows {
            note_gone(&tx, open, *seq, e.id, MOVED)?;
        }
        for (seq, e) in ends {
            end_as(&tx, open, *seq, e.segment, MOVED)?;
        }
        self.shared.commit(tx)?;
        step("noted as moved here");
        let mut index = self.shared.index.write().unwrap();
        for (seq, e) in ends {
            w.noted.insert(e.id, *seq);
            w.noted_ids.insert(*seq, e.id);
            index.forget(*seq);
            w.late.remove(seq);
            w.left.push_back((index.commit, *seq));
        }
        w.went(&mut index, rows.iter().map(|(seq, e)| (*seq, e.id)));
        Ok(())
    }

    /// After a start, before anyone reads: settles what a crash left in both stores. A deletion in either wins over a row
    /// in the other; a row in both lives in `stray`; one noted as moved that is not there (its disk lost it) goes again.
    pub fn settle(&self, stray: &impl Stray, step: Step) -> Result<usize> {
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        let mut n = 0;
        let (rows, ends) = {
            let index = self.shared.index.read().unwrap();
            let rows = index.rows.after(0).map(|(seq, e)| (seq, e.id));
            let ends = index.ends.after(0).map(|(seq, e)| (seq, *e));
            (rows.collect::<Vec<_>>(), ends.collect::<Vec<_>>())
        };
        let mut here = Vec::new();
        for (seq, id) in rows {
            if stray.there(id)? != There::Nothing {
                here.push((seq, id));
            }
        }
        // Of an id in both one part goes, and with it what it owed.
        let mut both: Vec<u64> = here.iter().map(|(_, id)| *id).collect();
        let mut there = Vec::new();
        for (seq, e) in ends {
            if stray.there(e.id)? == There::Row {
                both.push(e.id);
                let index = self.shared.index.read().unwrap();
                let stand = index.stand(seq).cloned().unwrap_or_default();
                there.push((index.tomb(&e), stand));
            }
        }
        if !there.is_empty() {
            n += there.len();
            stray.delete(&there)?;
            step("settled: deletions there");
        }
        if !both.is_empty() {
            stray.ask_holders(&both)?;
            step("settled: their holders are asked");
        }
        let segments: Vec<u32> = {
            let index = self.shared.index.read().unwrap();
            index.segments.keys().copied().collect()
        };
        let mut again = Vec::new();
        let mut deletions = Vec::new();
        // What was owed went with it. Now all its holders are asked.
        let all = || Stand {
            lane: Some(1),
            ..Default::default()
        };
        for s in &segments {
            type Moved = (i64, i64, i64, Option<u16>, i64);
            let moved: Vec<Moved> =
                w.db.prepare(&format!(
                    "SELECT seq,id,at,place,written FROM end_{s} WHERE kind={MOVED}"
                ))
                .and_then(|mut q| {
                    q.query_map([], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                    })?
                    .collect()
                })
                .map_err(err)?;
            for (seq, id, at, place, written) in moved {
                if stray.there(id as u64)? != There::Nothing {
                    continue;
                }
                if at != 0 {
                    let index = self.shared.index.read().unwrap();
                    let tomb = Tomb {
                        id: id as u64,
                        at,
                        written,
                        place: place.map(|p| index.places[usize::from(p)].clone()),
                    };
                    deletions.push((tomb, all()));
                    continue;
                }
                let index = self.shared.index.read().unwrap();
                for from in &segments {
                    if let Some(row) = self.lying(&w.db, &index, *from, seq)? {
                        again.push((row, all()));
                        break;
                    }
                }
            }
        }
        if !again.is_empty() || !deletions.is_empty() {
            n += again.len() + deletions.len();
            stray.put(&again)?;
            stray.delete(&deletions)?;
            step("settled: lost there, given again");
        }
        if !here.is_empty() {
            n += here.len();
            let tx = w.db.transaction().map_err(err)?;
            for (seq, id) in &here {
                note_gone(&tx, w.open, *seq, *id, MOVED)?;
            }
            self.shared.commit(tx)?;
            step("settled: moved here");
            let mut index = self.shared.index.write().unwrap();
            index.commit += 1;
            for (seq, _) in here {
                index.set_stand(seq, 0);
                index.end(seq);
            }
            while !index.dead.is_empty() {
                index.clean(u32::MAX);
            }
        }
        // Settled: what went is in `stray.db`. Were its note still here once it ended there and that was forgotten, a
        // later start would give it again.
        for s in &segments {
            let sql = format!("SELECT seq FROM end_{s} WHERE kind<>{DELETED}");
            let gone: Vec<i64> =
                w.db.prepare(&sql)
                    .and_then(|mut q| q.query_map([], |r| r.get(0))?.collect())
                    .map_err(err)?;
            w.left.extend(gone.into_iter().map(|seq| (0, seq as u64)));
        }
        while self.purge(w, Instant::now() + HOLD, step)? {}
        Ok(n)
    }
    /// Nothing here counts any more (`is_empty`): a later start takes the file away before it reads anything of it
    /// (`is_void`), however long another version ran on `stray.db` meanwhile.
    pub(crate) fn end_for_good(&self) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let tx = w.db.transaction().map_err(err)?;
        stand::mark(&tx, VOID, 1)?;
        self.shared.commit(tx)
    }
    pub(crate) fn on(&self) -> bool {
        self.shared.on.load(SeqCst)
    }
    pub(crate) fn set_on(&self, on: bool) {
        self.shared.on.store(on, SeqCst);
    }
    pub(crate) fn void(&self) -> bool {
        self.shared.void.load(SeqCst)
    }
    pub(crate) fn set_void(&self) {
        self.shared.void.store(true, SeqCst);
    }
    /// What is here still (`Node::append_state`). It waits for no commit.
    pub(crate) fn state(&self) -> Option<AppendState> {
        if self.void() {
            return None;
        }
        let (rows, deletions) = {
            let index = self.shared.index.read().unwrap();
            let live: u64 = index.segments.values().map(|s| s.live).sum();
            (live - index.away, index.gone.len() as u64)
        };
        let size = |end: &str| {
            let mut path = self.shared.path.clone().into_os_string();
            path.push(end);
            std::fs::metadata(path).map_or(0, |m| m.len())
        };
        Some(AppendState {
            on: self.on(),
            rows,
            deletions,
            bytes: size("") + size("-wal"),
        })
    }
    fn lying(
        &self,
        db: &Connection,
        index: &Index,
        segment: u32,
        seq: i64,
    ) -> Result<Option<Waiting>> {
        db.query_row(
            &format!(
                "SELECT device,place,received_at,written,envelope,id FROM row_{segment} WHERE seq=?"
            ),
            [seq],
            |r| {
                Ok(Waiting {
                    id: r.get::<_, i64>(5)? as u64,
                    device: r.get(0)?,
                    place: index.places[usize::from(r.get::<_, u16>(1)?)].clone(),
                    received_at: r.get(2)?,
                    written: r.get(3)?,
                    envelope: r.get(4)?,
                })
            },
        )
        .optional()
        .map_err(err)
    }
    /// The full repair's page of rows after `after`: where each belongs, and with `whole` its contents.
    pub fn page(
        &self,
        after: u64,
        limit: usize,
        whole: Option<&Connection>,
    ) -> Result<Vec<(u64, Waiting)>> {
        let index = self.shared.index.read().unwrap();
        let rows: Vec<_> = index
            .rows
            .after(after)
            .filter(|(_, e)| e.dead == 0)
            .take(limit)
            .map(|(seq, e)| {
                let row = Waiting {
                    id: e.id,
                    device: index.devices[e.device as usize],
                    place: index.places[usize::from(e.place)].clone(),
                    received_at: e.received_at,
                    written: e.written,
                    envelope: Vec::new(),
                };
                (seq, e.segment, row)
            })
            .collect();
        drop(index);
        rows.into_iter()
            .map(|(seq, segment, mut row)| {
                if let Some(db) = whole {
                    row.envelope = envelope(db, segment, seq).map_err(err)?;
                }
                Ok((seq, row))
            })
            .collect()
    }
    /// Nothing left that only this store has: the version before may start (`lock`).
    pub fn is_empty(&self) -> bool {
        let index = self.shared.index.read().unwrap();
        index.gone.is_empty()
            && index
                .rows
                .after(0)
                .all(|(_, e)| e.dead != 0 || e.moving == NOTED)
    }
    /// Probe: how long commits took so far.
    pub fn synced(&self) -> Duration {
        Duration::from_nanos(self.shared.synced.load(Relaxed))
    }
    /// Test and probe: closes the open segment.
    pub fn close_segment(&self) {
        let open = self.writer.lock().unwrap().open;
        let mut index = self.shared.index.write().unwrap();
        if let Some(s) = index.segments.get_mut(&open) {
            s.opened = 0;
        }
    }

    /// Whether `stray.db` may still have rows of the table. Told by the one writer, once it has none.
    pub fn both(&self, both: bool) {
        self.shared.both.store(both, SeqCst);
    }
    /// Makes `message` in `db`, before any table of that name in a database attached to it: the rows of both stores.
    /// `stray` is the path of `stray.db`.
    pub fn attach(&self, db: &Connection, stray: &Path) -> Result<()> {
        let seen = Arc::new(Seen {
            shared: self.shared.clone(),
            stray: stray.to_owned(),
            reader: Default::default(),
            open: Default::default(),
        });
        db.create_module(
            "append_store",
            const { &rusqlite::vtab::Module::<AppendTable>::read_only_module() },
            Some(seen.clone()),
        )
        .map_err(err)?;
        // Whether the id is deleted: `records.deleted` of those of this store.
        use rusqlite::functions::FunctionFlags as F;
        let shared = self.shared.clone();
        db.create_scalar_function("append_gone", 1, F::SQLITE_UTF8, move |c| {
            let id = c.get_raw(0).as_str().ok().and_then(number);
            Ok(id.is_some_and(|id| shared.index.read().unwrap().gone.contains_key(&id)))
        })
        .map_err(err)?;
        // All statements between the two see one state.
        let held = seen.clone();
        db.create_scalar_function("append_hold", 0, F::SQLITE_DIRECTONLY, move |_| {
            held.pin().map(|_| rusqlite::types::Null)
        })
        .and_then(|()| {
            db.create_scalar_function("append_let_go", 0, F::SQLITE_DIRECTONLY, move |_| {
                seen.unpin();
                Ok(rusqlite::types::Null)
            })
        })
        .map_err(err)?;
        let sql = format!(
            "CREATE VIRTUAL TABLE temp.{} USING append_store",
            table_name()
        );
        db.execute_batch(&sql).map_err(err)
    }
}
impl Index {
    fn tomb(&self, e: &End) -> Tomb {
        Tomb {
            id: e.id,
            at: i64::from(e.at),
            written: e.written,
            place: (e.place != NOWHERE).then(|| self.places[usize::from(e.place)].clone()),
        }
    }
}
/// The same contents. When it was written is none of them, as in `Target::merge`.
fn same(a: &Waiting, b: &Waiting) -> bool {
    let what = |y: &Waiting| (y.device, y.received_at);
    let whom = |y: &Waiting| (y.place.from.clone(), y.place.to.clone());
    what(a) == what(b) && whom(a) == whom(b) && a.envelope == b.envelope
}
const VOID: &str = "void";
/// Whether the store in this file ended (`Store::end_for_good`).
pub(crate) fn is_void(path: &Path) -> Result<bool> {
    let db = Connection::open(path).map_err(err)?;
    let marks = "SELECT 1 FROM sqlite_schema WHERE name='mark'";
    let marks = db.prepare(marks).and_then(|mut s| s.exists([]));
    Ok(marks.map_err(err)?
        && db
            .prepare("SELECT 1 FROM mark WHERE name=?")
            .and_then(|mut s| s.exists([VOID]))
            .map_err(err)?)
}
/// The highest `seq` given, once nothing else on the disk says so any more.
fn keep_given(tx: &Connection, open: u32, given: u64) -> Result<()> {
    tx.execute(
        "UPDATE segment SET seq=? WHERE n=?",
        [given as i64, open.into()],
    )
    .map(|_| ())
    .map_err(err)
}
/// The deletion `seq`, in segment `lies`, counts as gone from here on.
fn end_as(tx: &Connection, open: u32, seq: u64, lies: u32, kind: i64) -> Result<()> {
    let run = |sql: String| {
        tx.prepare_cached(&sql)
            .and_then(|mut s| s.execute([seq as i64]))
            .map_err(err)
    };
    if lies != open {
        run(format!(
            "INSERT INTO end_{open} SELECT * FROM end_{lies} WHERE seq=?"
        ))?;
        run(format!("DELETE FROM end_{lies} WHERE seq=?"))?;
    }
    run(format!("UPDATE end_{open} SET kind={kind} WHERE seq=?")).map(|_| ())
}
/// A row is no more here: what lies under its `seq` does not count.
fn note_gone(tx: &Connection, open: u32, seq: u64, id: u64, kind: i64) -> Result<()> {
    tx.prepare_cached(&format!(
        "INSERT INTO end_{open} VALUES(?,?,0,{kind},NULL,0,NULL)"
    ))
    .and_then(|mut s| s.execute([seq as i64, id as i64]))
    .map(|_| ())
    .map_err(err)
}
impl Writer {
    fn rotate(&mut self, shared: &Shared) -> Result<()> {
        let now = crate::stray::now();
        let (full, given) = {
            let index = shared.index.read().unwrap();
            let open = index.segments.get(&self.open).filter(|_| self.open != 0);
            let full =
                open.is_none_or(|s| s.bytes >= SEGMENT_BYTES || now - s.opened >= SEGMENT_SECS);
            (full, index.seq)
        };
        if !full {
            return Ok(());
        }
        let n = self.open + 1;
        // `segment.seq`: the highest given before. Those of the segments that go are never given again.
        let tx = self.db.transaction().map_err(err)?;
        tx.execute_batch(&format!(
                "INSERT INTO segment VALUES({n},{now},{given},0);
                 CREATE TABLE row_{n}(seq INTEGER PRIMARY KEY, id INTEGER NOT NULL, device BLOB NOT NULL, place INTEGER NOT NULL,
                  received_at INTEGER NOT NULL, written INTEGER NOT NULL, envelope BLOB NOT NULL);
                 CREATE TABLE end_{n}(seq INTEGER PRIMARY KEY, id INTEGER NOT NULL, at INTEGER NOT NULL, kind INTEGER NOT NULL,
                  place INTEGER, written INTEGER NOT NULL, segment INTEGER);
                 CREATE TABLE stand_{n}(n INTEGER PRIMARY KEY, seq INTEGER NOT NULL, stand INTEGER NOT NULL);"
            ))
            .map_err(err)?;
        shared.commit(tx)?;
        self.open = n;
        shared
            .index
            .write()
            .unwrap()
            .segments
            .entry(n)
            .or_default()
            .opened = now;
        Ok(())
    }
    /// These rows, by `seq` and id, are noted as moved.
    fn went(&mut self, index: &mut Index, rows: impl Iterator<Item = (u64, u64)>) {
        let now = Instant::now();
        for (seq, id) in rows {
            self.noted.insert(id, seq);
            self.noted_ids.insert(seq, id);
            index.set_stand(seq, 0);
            index.rows.get_mut(seq).unwrap().moving = NOTED;
            index.away += 1;
            self.late.remove(&seq);
            self.moved.push_back((now, seq));
        }
    }
    /// Rows given back long enough ago end here.
    fn stop_showing(&mut self, shared: &Shared) {
        let mut index = shared.index.write().unwrap();
        index.commit += 1;
        for _ in 0..CLEAN {
            let Some((at, seq)) = self.moved.front().copied() else {
                break;
            };
            if at.elapsed() < MOVED_SHOWS {
                break;
            }
            self.moved.pop_front();
            index.end(seq);
            self.left.push_back((index.commit, seq));
        }
        let least = shared.least();
        index.clean(least);
    }
}

fn envelope(db: &Connection, segment: u32, seq: u64) -> rusqlite::Result<Vec<u8>> {
    db.prepare_cached(&format!("SELECT envelope FROM row_{segment} WHERE seq=?"))?
        .query_row([seq as i64], |r| r.get(0))
}
/// An id as Oy writes it; any other text is none of this store's.
fn number(text: &str) -> Option<u64> {
    #[cfg(test)]
    if raw::on() {
        return Some(raw::number(text));
    }
    let n: u64 = text
        .parse()
        .ok()
        .filter(|n| *n < 10_000_000_000_000_000_000)?;
    (n.to_string() == text).then_some(n)
}
/// The text of an id.
pub(crate) fn name(id: u64) -> String {
    #[cfg(test)]
    if raw::on() {
        return raw::name(id);
    }
    id.to_string()
}
pub(crate) fn b64(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}
pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| [b >> 4, b & 15])
        .map(|d| DIGITS[usize::from(d)] as char)
        .collect()
}
pub(crate) fn unhex(text: &str) -> Option<[u8; 16]> {
    let t = text.as_bytes();
    if t.len() != 32 || t.iter().any(u8::is_ascii_uppercase) {
        return None;
    }
    let mut out = [0; 16];
    for (n, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(text.get(2 * n..2 * n + 2)?, 16).ok()?;
    }
    Some(out)
}

/// An id at the left of 19 digits, and how many it has: sorts as its text does.
fn by_text(id: u64) -> (u64, u8) {
    let digits = id.checked_ilog10().unwrap_or(0) + 1;
    (id * 10u64.pow(19 - digits.min(19)), digits as u8)
}
fn from_text((text, digits): (u64, u8)) -> u64 {
    text / 10u64.pow(19 - u32::from(digits).min(19))
}

#[repr(C)]
struct AppendTable {
    base: ffi::sqlite3_vtab,
    seen: Arc<Seen>,
}
impl std::ops::Deref for AppendTable {
    type Target = Seen;
    fn deref(&self) -> &Seen {
        &self.seen
    }
}
/// What one connection sees of both stores.
struct Seen {
    shared: Arc<Shared>,
    stray: PathBuf,
    /// For envelopes and the rows of `stray.db`; opened with the first.
    reader: std::cell::OnceCell<Connection>,
    /// Open cursors (and `append_hold`), and what they all see: one statement, one state of both stores.
    open: Cell<(usize, View)>,
}
#[derive(Clone, Copy, Default)]
struct View {
    commit: u32,
    seq: u64,
    both: bool,
}
// SAFETY: SQLite uses a table and a function by the connection they belong to only, one thread at a time.
unsafe impl Send for AppendTable {}
unsafe impl Send for Seen {}
unsafe impl Sync for Seen {}
impl std::panic::RefUnwindSafe for Seen {}
/// A connection closed while it holds its view.
impl Drop for Seen {
    fn drop(&mut self) {
        let (n, view) = self.open.get();
        if n > 0 {
            self.shared.unpin(view.commit);
        }
    }
}
impl Seen {
    fn reader(&self) -> rusqlite::Result<&Connection> {
        if let Some(db) = self.reader.get() {
            return Ok(db);
        }
        let db = Connection::open(&self.shared.path)?;
        db.set_prepared_statement_cache_capacity(32);
        // Mapped: pages come from the system's cache without a copy, and the memory is the system's to take back.
        let mapped: i64 = std::env::var("MURM_MMAP").map_or(4 << 30, |m| m.parse().unwrap_or(0));
        db.pragma_update(None, "mmap_size", mapped)?;
        db.execute_batch(
            "PRAGMA query_only=1; PRAGMA cache_size=-256; PRAGMA wal_autocheckpoint=0; PRAGMA busy_timeout=5000",
        )?;
        let stray = self.stray.to_str().ok_or(rusqlite::Error::InvalidQuery)?;
        db.execute("ATTACH ? AS stray", [stray])?;
        db.execute_batch("PRAGMA stray.cache_size=-256")?;
        Ok(self.reader.get_or_init(|| db))
    }
    fn pin(&self) -> rusqlite::Result<View> {
        let (n, mut view) = self.open.get();
        if n == 0 {
            // A row that goes back shows once: `moving` is set here before it is there. So with its state there taken
            // first, one that is there already is known here as moving; one that is not is still shown from here.
            let both = self.shared.both.load(SeqCst);
            let db = self.reader()?;
            db.execute_batch("BEGIN")?;
            if both {
                let first = db
                    .prepare_cached("SELECT 1 FROM stray.records LIMIT 1")
                    .and_then(|mut s| s.exists([]));
                if let Err(e) = first {
                    db.execute_batch("ROLLBACK")?;
                    return Err(e);
                }
            }
            #[cfg(test)]
            tests::between();
            let (commit, seq) = self.shared.pin();
            view = View { commit, seq, both };
        }
        self.open.set((n + 1, view));
        Ok(view)
    }
    fn unpin(&self) {
        let (n, view) = self.open.get();
        if n == 0 {
            return;
        }
        self.open.set((n - 1, view));
        if n == 1 {
            // Statements of a cursor are reset before it is dropped.
            let _ = self.reader.get().unwrap().execute_batch("COMMIT");
            self.shared.unpin(view.commit);
        }
    }
    fn there(&self, id: u64) -> rusqlite::Result<bool> {
        self.reader()?
            .prepare_cached("SELECT 1 FROM stray.records WHERE id=?||char(0)||?")?
            .exists([table_name(), &name(id)])
    }
}
const ID: i32 = 0;
const DEVICE: i32 = 3;
const RECEIVED: i32 = 4;
const ALL: i32 = 0;
const BY_ID: i32 = 1;
const BY_DEVICE: i32 = 2;
const BEFORE: i32 = 3;
unsafe impl VTab for AppendTable {
    type Aux = Arc<Seen>;
    type Cursor<'a> = AppendCursor<'a>;
    fn connect(
        _: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _: &str,
        _: &str,
        _: &str,
        _: &[&str],
    ) -> rusqlite::Result<(Cow<'static, CStr>, Self)> {
        let table = Self {
            base: Default::default(),
            seen: aux.unwrap().clone(),
        };
        // `NOT NULL`: only then SQLite lets `min(id)` end at the first row.
        #[cfg(test)]
        if raw::on() {
            let sql = c"CREATE TABLE x(id TEXT NOT NULL, value TEXT)";
            return Ok((Cow::Borrowed(sql), table));
        }
        let sql = c"CREATE TABLE x(id TEXT NOT NULL, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, envelope TEXT, start TEXT HIDDEN, raw BLOB HIDDEN)";
        Ok((Cow::Borrowed(sql), table))
    }
    fn best_index(&self, info: &mut IndexInfo) -> rusqlite::Result<bool> {
        use IndexConstraintOp::{
            SQLITE_INDEX_CONSTRAINT_EQ as EQ, SQLITE_INDEX_CONSTRAINT_GT as GT,
            SQLITE_INDEX_CONSTRAINT_LT as LT,
        };
        let find = |column, op| {
            info.constraints()
                .position(|c| c.is_usable() && c.column() == column && c.operator() == op)
        };
        let (id, device, after, before) = (
            find(ID, EQ),
            find(DEVICE, EQ),
            find(ID, GT),
            find(RECEIVED, LT),
        );
        let (plan, first, second, cost, rows) = match (id, device, before) {
            (Some(id), ..) => (BY_ID, Some(id), None, 2., 1),
            (_, Some(device), _) => (BY_DEVICE, Some(device), after, 20., 10),
            (.., Some(before)) => (BEFORE, Some(before), None, 5e5, 100_000),
            _ => (ALL, None, None, 1e6, 1_000_000),
        };
        for (n, at) in [first, second].into_iter().flatten().enumerate() {
            info.constraint_usage(at).set_argv_index(n as i32 + 1);
        }
        info.set_idx_num(plan);
        // An id comes once: what the order says after it changes nothing.
        let by_id = info
            .order_bys()
            .next()
            .is_some_and(|o| o.column() == ID && !o.is_order_by_desc());
        if by_id && (plan == BY_ID || plan == BY_DEVICE) {
            info.set_order_by_consumed(true);
        }
        info.set_estimated_cost(cost);
        info.set_estimated_rows(rows);
        Ok(true)
    }
    fn open<'a>(&'a self) -> rusqlite::Result<AppendCursor<'a>> {
        Ok(AppendCursor {
            base: Default::default(),
            table: self,
            pinned: false,
            view: Default::default(),
            plan: ALL,
            device: None,
            text: String::new(),
            before: i64::MAX,
            here: Default::default(),
            next: None,
            there: Default::default(),
            after: None,
            encoded: Default::default(),
        })
    }
}
impl rusqlite::vtab::CreateVTab for AppendTable {
    const KIND: rusqlite::vtab::VTabKind = rusqlite::vtab::VTabKind::Default;
}
/// So many rows at a time: whoever wants the first alone does not pay for all.
const PART: std::ops::Range<usize> = 8..256;
#[repr(C)]
struct AppendCursor<'a> {
    base: ffi::sqlite3_vtab_cursor,
    table: &'a AppendTable,
    pinned: bool,
    view: View,
    plan: i32,
    device: Option<u32>,
    /// The device asked for, as text.
    text: String,
    /// Only rows received before.
    before: i64,
    here: Part<(u64, Entry)>,
    /// Where the part after `here` begins: a chunk, or (`BY_DEVICE`) a place in `Index::waiting`.
    next: Option<(u64, u8)>,
    there: Part<Lying>,
    /// The id after which the part after `there` begins.
    after: Option<String>,
    encoded: RefCell<String>,
}
struct Part<T> {
    rows: VecDeque<T>,
    size: usize,
}
impl<T> Default for Part<T> {
    fn default() -> Self {
        Self {
            rows: VecDeque::new(),
            size: PART.start,
        }
    }
}
/// A row of `stray.db`, but for its envelope.
struct Lying {
    id: String,
    from: Option<String>,
    to: Option<String>,
    device: Option<String>,
    received_at: Option<i64>,
}
impl AppendCursor<'_> {
    fn more_here(&mut self) -> rusqlite::Result<()> {
        while self.here.rows.is_empty()
            && let Some(from) = self.next.take()
        {
            let index = self.table.shared.index.read().unwrap();
            let view = self.view;
            let shown =
                |seq: u64, e: &Entry| seq <= view.seq && (e.dead == 0 || e.dead > view.commit);
            if self.plan == BY_DEVICE {
                let device = self.device.unwrap();
                let mut left = self.here.size;
                for &(_, text, digits) in index
                    .waiting
                    .range((device, from.0, from.1)..=(device, u64::MAX, u8::MAX))
                {
                    if left == 0 {
                        self.next = Some((text, digits));
                        break;
                    }
                    left -= 1;
                    let row = index
                        .all(from_text((text, digits)))
                        .find(|(seq, e)| e.device == device && shown(*seq, e));
                    self.here.rows.extend(row);
                }
                self.here.size = (self.here.size * 4).min(PART.end);
            } else if let Some((c, es)) = index.rows.0.range(from.0..).next()
                && c << CHUNK <= view.seq
            {
                let seqs = es.iter().map(|e| (c << CHUNK | u64::from(e.offset), *e));
                self.here
                    .rows
                    .extend(seqs.filter(|(seq, e)| e.received_at < self.before && shown(*seq, e)));
                self.next = Some((c + 1, 0));
            }
            drop(index);
            self.hide()?;
        }
        Ok(())
    }
    /// Leaves out what `stray.db` has already.
    fn hide(&mut self) -> rusqlite::Result<()> {
        if self.view.both && self.here.rows.iter().any(|(_, e)| e.moving != HERE) {
            for row in std::mem::take(&mut self.here.rows) {
                if row.1.moving == HERE || !self.table.there(row.1.id)? {
                    self.here.rows.push_back(row);
                }
            }
        }
        Ok(())
    }
    fn more_there(&mut self) -> rusqlite::Result<()> {
        while self.there.rows.is_empty()
            && let Some(after) = self.after.take()
        {
            let table = table_name();
            let lives = format!(
                "NOT EXISTS (SELECT 1 FROM stray.records r WHERE r.id='{table}'||char(0)||m.id AND r.deleted IS NOT NULL)"
            );
            let (wanted, key) = match self.plan {
                BY_ID => ("m.id=?1 AND ?2 IS NOT NULL", &self.text),
                BY_DEVICE => ("m.device=?1 AND m.id>?2", &self.text),
                _ => ("?1 IS NOT NULL AND m.id>?2", &self.text),
            };
            let columns = if cfg!(test) && table != TABLE_NAME {
                "NULL,NULL,NULL,0"
            } else {
                "m.from_node,m.to_node,m.device,m.received_at"
            };
            let sql = format!(
                "SELECT m.id,{columns} FROM stray.{table} m WHERE {wanted} AND {lives} ORDER BY m.id LIMIT ?3"
            );
            let size = self.there.size;
            let mut s = self.table.reader()?.prepare_cached(&sql)?;
            let mut rows = s.query(params![key, after, size as i64])?;
            let (mut n, mut last) = (0, None);
            while let Some(r) = rows.next()? {
                n += 1;
                let row = Lying {
                    id: r.get(0)?,
                    from: r.get(1)?,
                    to: r.get(2)?,
                    device: r.get(3)?,
                    received_at: r.get(4)?,
                };
                last = Some(row.id.clone());
                // Its state there is from just before this view. What is here since, as a row or as a deletion, counts;
                // what came after the view does not.
                let View {
                    seq: last, commit, ..
                } = self.view;
                let ours = number(&row.id).is_some_and(|id| {
                    let index = self.table.shared.index.read().unwrap();
                    index.gone.get(&id).is_some_and(|seq| *seq <= last)
                        || index.all(id).any(|(seq, e)| {
                            e.moving == HERE && seq <= last && (e.dead == 0 || e.dead > commit)
                        })
                });
                if !ours
                    && (self.before == i64::MAX
                        || row.received_at.is_some_and(|at| at < self.before))
                {
                    self.there.rows.push_back(row);
                }
            }
            if n == size && self.plan != BY_ID {
                self.after = last;
            }
            self.there.size = (size * 4).min(PART.end);
        }
        Ok(())
    }
    fn envelope(
        &self,
        seq: u64,
        segment: u32,
        take: impl FnOnce(&[u8]) -> rusqlite::Result<()>,
    ) -> rusqlite::Result<()> {
        let sql = format!("SELECT envelope FROM main.row_{segment} WHERE seq=?");
        let mut s = self.table.reader()?.prepare_cached(&sql)?;
        let mut rows = s.query([seq as i64])?;
        take(
            rows.next()?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?
                .get_ref(0)?
                .as_blob()?,
        )
    }
    /// Whether the next row is one of this store.
    fn is_here(&self) -> bool {
        match (self.here.rows.front(), self.there.rows.front()) {
            (Some((_, e)), Some(lying)) if self.plan == BY_DEVICE => number(&lying.id)
                .map_or_else(|| name(e.id) < lying.id, |id| by_text(e.id) < by_text(id)),
            (here, _) => here.is_some(),
        }
    }
}
impl Drop for AppendCursor<'_> {
    fn drop(&mut self) {
        if self.pinned {
            self.table.unpin();
        }
    }
}
unsafe impl VTabCursor for AppendCursor<'_> {
    fn filter(&mut self, plan: i32, _: Option<&CStr>, args: &Filters<'_>) -> rusqlite::Result<()> {
        if !self.pinned {
            self.view = self.table.pin()?;
            self.pinned = true;
        }
        (self.plan, self.before) = (plan, i64::MAX);
        (self.here, self.there) = Default::default();
        // In a join SQLite asks again without a step to the end: this is another row.
        self.encoded.borrow_mut().clear();
        self.next = Some((0, 0));
        self.after = self.view.both.then(String::new);
        match plan {
            BY_ID | BY_DEVICE => {
                // SQLite compares a number with a column of text as text, but hands it over as it is.
                self.text = match args.get::<rusqlite::types::Value>(0)? {
                    rusqlite::types::Value::Text(text) => text,
                    rusqlite::types::Value::Integer(n) => n.to_string(),
                    _ => {
                        (self.next, self.after) = (None, None);
                        return Ok(());
                    }
                };
            }
            // Other than a number: SQLite checks it itself.
            BEFORE => self.before = args.get(0).unwrap_or(i64::MAX),
            _ => {}
        }
        if plan == BY_ID {
            self.next = None;
            let index = self.table.shared.index.read().unwrap();
            if let Some(id) = number(&self.text) {
                let View {
                    seq: last, commit, ..
                } = self.view;
                let shown =
                    |(seq, e): &(u64, Entry)| *seq <= last && (e.dead == 0 || e.dead > commit);
                self.here.rows.extend(index.all(id).find(shown));
            }
            drop(index);
            self.hide()?;
            // An id is in one of the two.
            if !self.here.rows.is_empty() {
                self.after = None;
            }
        } else if plan == BY_DEVICE {
            let index = self.table.shared.index.read().unwrap();
            self.device = unhex(&self.text).and_then(|d| index.device_no.get(&d).copied());
            if self.device.is_none() {
                self.next = None;
            }
            // From an id on: what is before it is checked by SQLite, so any earlier place will do.
            if args.len() > 1
                && let Ok(Some(after)) = args.get::<Option<String>>(1)
            {
                if let Some(id) = number(&after)
                    && self.next.is_some()
                {
                    self.next = Some(by_text(id));
                }
                if self.after.is_some() {
                    self.after = Some(after);
                }
            }
        }
        self.more_here()?;
        self.more_there()
    }
    fn next(&mut self) -> rusqlite::Result<()> {
        self.encoded.borrow_mut().clear();
        if self.is_here() {
            self.here.rows.pop_front();
            self.more_here()
        } else {
            self.there.rows.pop_front();
            self.more_there()
        }
    }
    fn eof(&self) -> bool {
        self.here.rows.is_empty() && self.there.rows.is_empty()
    }
    fn column(&self, ctx: &mut Context, i: i32) -> rusqlite::Result<()> {
        #[cfg(test)]
        if i == ID {
            tests::note_shown(self);
        }
        if !self.is_here() {
            let row = self.there.rows.front().unwrap();
            return match i {
                #[cfg(test)]
                1 if raw::on() => {
                    let sql = format!("SELECT value FROM stray.{} WHERE id=?", table_name());
                    let mut s = self.table.reader()?.prepare_cached(&sql)?;
                    ctx.set_result(&s.query_row([&row.id], |r| r.get::<_, String>(0))?)
                }
                ID => ctx.set_result(&row.id),
                1 => ctx.set_result(&row.from),
                2 => ctx.set_result(&row.to),
                DEVICE => ctx.set_result(&row.device),
                RECEIVED => ctx.set_result(row.received_at),
                7 => {
                    let mut s = self
                        .table
                        .reader()?
                        .prepare_cached("SELECT envelope FROM stray.message WHERE id=?")?;
                    let raw = s.query_row([&row.id], |r| {
                        use base64::Engine;
                        let text = r.get_ref(0)?.as_bytes()?;
                        base64::engine::general_purpose::URL_SAFE_NO_PAD
                            .decode(text)
                            .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))
                    })?;
                    ctx.set_result(&raw)
                }
                _ => {
                    let what = if i == 5 {
                        "envelope"
                    } else {
                        "substr(envelope,1,2)"
                    };
                    let sql = format!("SELECT {what} FROM stray.message WHERE id=?");
                    let mut s = self.table.reader()?.prepare_cached(&sql)?;
                    let text: Option<String> = s.query_row([&row.id], |r| r.get(0))?;
                    ctx.set_result(&text)
                }
            };
        }
        let (seq, e) = self.here.rows.front().unwrap();
        let index = || self.table.shared.index.read().unwrap();
        match i {
            ID => ctx.set_result(name(e.id)),
            #[cfg(test)]
            1 if raw::on() => self.envelope(*seq, e.segment, |blob| {
                ctx.set_result(std::str::from_utf8(blob).unwrap())
            }),
            1 => ctx.set_result(&index().places[usize::from(e.place)].from),
            2 => ctx.set_result(&index().places[usize::from(e.place)].to),
            DEVICE => ctx.set_result(hex(&index().devices[e.device as usize])),
            RECEIVED => ctx.set_result(e.received_at),
            5 => {
                // Asked for more than once a row: `substr(envelope,1,2)`, then the whole.
                let mut encoded = self.encoded.borrow_mut();
                if encoded.is_empty() {
                    self.envelope(*seq, e.segment, |blob| {
                        use base64::Engine;
                        base64::engine::general_purpose::URL_SAFE_NO_PAD
                            .encode_string(blob, &mut encoded);
                        Ok(())
                    })?;
                }
                ctx.set_result(encoded.as_str())
            }
            7 => self.envelope(*seq, e.segment, |blob| ctx.set_result(blob)),
            _ => {
                let start = b64(&e.start[..(e.bytes as usize).min(3)]);
                ctx.set_result(&start[..start.len().min(2)])
            }
        }
    }
    fn rowid(&self) -> rusqlite::Result<i64> {
        Ok(self.here.rows.front().map_or(0, |r| r.0 as i64))
    }
}

type Ask = (Op, mpsc::Sender<Result<Done>>);
/// The one that writes, by itself: whoever waits for a commit waits for its own only, and nobody else for any.
pub struct WriteThread {
    ops: Option<mpsc::SyncSender<Ask>>,
    writer: Option<std::thread::JoinHandle<()>>,
    _copier: Copier,
}
/// Brings the WAL into `append.db`: at 8 MB, or a minute after the last time.
pub struct Copier {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Copier {
    pub fn start(store: &Store) -> Result<Self> {
        let db = Connection::open(store.path()).map_err(err)?;
        db.execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA cache_size=-256")
            .map_err(err)?;
        let stop = Arc::new(AtomicBool::new(false));
        let ended = stop.clone();
        let run = move || {
            let mut since = Instant::now();
            while !ended.load(Relaxed) {
                std::thread::park_timeout(Duration::from_millis(100));
                let frames = |mode: &str| -> rusqlite::Result<i64> {
                    let sql = format!("PRAGMA wal_checkpoint({mode})");
                    db.query_row(&sql, [], |r| Ok(r.get::<_, i64>(1)? - r.get::<_, i64>(2)?))
                };
                let left = frames("NOOP").unwrap_or(0);
                if left == 0 {
                    since = Instant::now();
                } else if left * 1048 >= 8 << 20 || since.elapsed() >= Duration::from_secs(60) {
                    let _ = frames("PASSIVE");
                    since = Instant::now();
                }
            }
        };
        let thread = std::thread::Builder::new().name("append-copier".into());
        Ok(Self {
            stop,
            thread: Some(thread.spawn(run)?),
        })
    }
}
impl Drop for Copier {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
        if let Some(t) = self.thread.take() {
            t.thread().unpark();
            let _ = t.join();
        }
    }
}
impl WriteThread {
    pub fn start(store: Store, stray: impl Fn(u64) -> Result<There> + Send + 'static) -> Self {
        let (ops, asked) = mpsc::sync_channel::<Ask>(1024);
        let _copier = Copier::start(&store).unwrap();
        let writer = std::thread::spawn(move || {
            loop {
                let first = match asked.recv_timeout(Duration::from_secs(1)) {
                    Ok(first) => first,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        // Not written: they stay in memory, and it is tried again.
                        let _ = store.flush(false);
                        continue;
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                };
                let mut batch = vec![first];
                // What came while the last commit was synced goes together.
                batch.extend(asked.try_iter().take(511));
                let (ops, replies): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
                match store.commit(&ops, &stray) {
                    Ok(done) => {
                        for (reply, done) in replies.into_iter().zip(done) {
                            let _ = reply.send(Ok(done));
                        }
                    }
                    Err(e) => replies.into_iter().for_each(|reply| {
                        let _ = reply.send(Err(err(&e)));
                    }),
                }
            }
            while store.flush(true).unwrap_or(false) {}
        });
        Self {
            ops: Some(ops),
            writer: Some(writer),
            _copier,
        }
    }
    pub fn ask(&self, op: Op) -> mpsc::Receiver<Result<Done>> {
        let (reply, done) = mpsc::channel();
        let _ = self.ops.as_ref().unwrap().send((op, reply));
        done
    }
}
impl Drop for WriteThread {
    fn drop(&mut self) {
        self.ops = None;
        let _ = self.writer.take().unwrap().join();
    }
}

/// The mark that keeps an application of before from starting on a data dir whose rows are in `append.db`: one that
/// refuses a restored backup refuses a data dir with this file. Written and synced before the first row, gone after the
/// last.
pub const LOCK: &str = "restored-from-backup";
/// Never the text of a version whose file has another name: that one would take the mark for its own, find none of its
/// rows, and remove it.
const LOCK_TEXT: &str = "Not a backup: append.db holds rows that a version without it does not read. Turn that store off first, \
    with the version that wrote it.\n";
/// The store of 0.7.7, and the text of its mark.
const EARLIER: &str = "yo.db";
pub(crate) const EARLIER_TEXT: &str = "yo.db holds waiting Yos an older version does not know: `oy yo-store off` first. Not a backup.\n";
/// Refuses, for good and with nothing changed, a data dir whose rows lie in the file of 0.7.7: this version does not
/// read it, and without them it must not start, nor make an archive.
pub(crate) fn refuse_earlier(dir: &Path) -> Result<()> {
    if copy::reading(&dir.join(EARLIER))?.is_none() {
        return Ok(());
    }
    Err(crate::refused(format!(
        "{} holds rows, and this version of Murmur does not read that file (append.db took its place). Nothing was changed \
         and nothing is lost: run the version from before (0.7.7) on this data dir again, turn its store off, wait until it \
         says that none is left there, and update after that. Do not delete the file, nor the data dir",
        dir.join(EARLIER).display()
    )))
}
/// What 0.7.7 leaves once its store is off: an ended file, and its mark if it was killed just before that went.
pub(crate) fn remove_earlier(dir: &Path) -> Result<()> {
    refuse_earlier(dir)?;
    remove(dir, EARLIER)?;
    if marked(dir, EARLIER_TEXT) {
        std::fs::remove_file(dir.join(LOCK))?;
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}
/// The file with its WAL, if they are there.
pub(crate) fn remove(dir: &Path, name: &str) -> Result<()> {
    for end in ["", "-wal", "-shm"] {
        match std::fs::remove_file(dir.join(format!("{name}{end}"))) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}
fn marked(dir: &Path, text: &str) -> bool {
    std::fs::read_to_string(dir.join(LOCK)).is_ok_and(|t| t == text)
}
pub fn lock(dir: &Path, locked: bool) -> Result<()> {
    let path = dir.join(LOCK);
    if locked {
        use std::io::Write;
        // Whole or not at all: half of it would pass for the mark of a real backup.
        let new = dir.join(format!("{LOCK}.new"));
        let mut f = std::fs::File::create(&new)?;
        f.write_all(LOCK_TEXT.as_bytes())?;
        f.sync_all()?;
        std::fs::rename(&new, &path)?;
    } else if locks(dir) {
        std::fs::remove_file(&path)?;
    }
    std::fs::File::open(dir)?.sync_all()
}
/// Whether the mark is this store's, not one of a real backup.
pub fn locks(dir: &Path) -> bool {
    marked(dir, LOCK_TEXT)
}
/// As `locks`, or the mark of 0.7.7: no backup either, and what becomes of it the start decides (`remove_earlier`).
pub(crate) fn holds(dir: &Path) -> bool {
    locks(dir) || marked(dir, EARLIER_TEXT)
}

/// What `append.db` of this node holds (`Node::append_state`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendState {
    /// New rows go there. False: they go to `stray.db`, and what is left here follows them.
    pub on: bool,
    /// Rows, and noted deletions, that only `append.db` has.
    pub rows: u64,
    pub deletions: u64,
    /// The file and its WAL. It gets no smaller before it goes: with the first start after its last row left.
    pub bytes: u64,
}

#[path = "append_copy.rs"]
mod copy;
pub use copy::AppendRows;
#[path = "append_stand.rs"]
mod stand;
pub use stand::{APPEND_SLOTS, Debt, Reader, Stand};
use stand::{HOLD, Log, Marks, Rec, Stands};
pub(crate) use stand::{own, qualified};
#[path = "append_old.rs"]
pub mod old;
#[cfg(test)]
#[path = "append_raw.rs"]
pub(crate) mod raw;
#[cfg(test)]
#[path = "append_tests.rs"]
pub(crate) mod tests;
