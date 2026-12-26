//! Who has which copy of the rows and deletions of `append::Store`: what `stray.db` keeps in `spread`,
//! `__murm_home_due` and `__murm_dependencies`, and the operations `Target` has on them, with the same meaning.
//!
//! A row and the deletion that ends it are one record, under one `seq`, as they are one row of `records` there. So:
//! - A sweep (`queue_repair`, `placements`) that has passed the row does not see its deletion. It need not: what a
//!   deletion owes is written in its own commit, and its lane is worked off by itself. Had it a new place instead, a
//!   sweep that ends at the `last_slot` of its start would miss the record at both.
//! - A handover that has passed the row does not see its deletion either. No deletion comes meanwhile: a node that
//!   hands over takes no writes (`Target::draining`). One that came before is offered as what the record is then.
//! - Expiry looks at the end alone, by the same limits as the handover: with the row's place it goes no sooner than
//!   the row was handed over, and `complete_parity` for the row's version fails once `deleted` is another.
//!
//! A `seq` is never given twice, not after a start either (`segment.seq`): a cursor kept somewhere stays true.
use super::*;
use crate::stray::{CopyAck, ParityCompletion, Placed, Record, RepairDelta, Row};
use std::sync::atomic::AtomicI64;

/// The slots of this store's records come after all of `stray.db`: `APPEND_SLOTS + seq`.
pub const APPEND_SLOTS: i64 = 1 << 62;
/// So long the writer works at most before a commit: with the commit's own writes it stays well below 20 ms.
pub(super) const HOLD: Duration = Duration::from_millis(if cfg!(test) { 0 } else { 7 });
/// "Done" waits so long at most for a commit to go along with; looked at each second (`WriteThread`).
const LATE: Duration = Duration::from_secs(9);
/// So many of them go along with one commit.
const LATE_MOST: usize = 1024;
/// As `Lane`.
const REPAIR: u8 = 0;
const FRESH: u8 = 1;
const PARKED: u8 = 2;

/// What is noted about the copies of one record. The default: nobody owed, nothing known.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Stand {
    /// `Lane` as a number. None: nothing to do (no row in `spread`).
    pub lane: Option<u8>,
    /// `spread.known_holders`: none (NULL) is another thing than an empty list (`complete_parity`).
    pub known: Option<Vec<u64>>,
    pub dependencies: Vec<u64>,
    /// Holders out of reach that are owed the record.
    pub due: Vec<u64>,
}
/// What a write says of the copies (`stray::Write`). A node alone in its mesh says nothing.
#[derive(Clone, Debug, Default)]
pub struct Debt {
    pub parity: bool,
    /// Whom the placement depends on, and the holders out of reach.
    pub dependencies: Option<(Vec<u64>, Vec<u64>)>,
}
/// Each peer once, ordered as SQLite has them.
fn set(mut peers: Vec<u64>) -> Vec<u64> {
    peers.sort_unstable_by_key(|p| *p as i64);
    peers.dedup();
    peers
}
impl Stand {
    fn owes(&self) -> bool {
        self.lane.is_some() || !self.due.is_empty()
    }
    /// As `Target::merge`.
    pub(super) fn written(&mut self, debt: &Debt) {
        if let Some((peers, missing)) = &debt.dependencies {
            self.dependencies = set(peers.clone());
            self.due = set(self.due.iter().chain(missing).copied().collect());
        }
        if debt.parity {
            let fresh = self.lane == Some(FRESH) || debt.dependencies.is_none();
            self.lane = Some(if fresh { FRESH } else { REPAIR });
            self.known = None;
        }
    }
    /// As `Target::queue_slots` and `wake_homes`.
    fn queue(&mut self) {
        let fresh = self.lane == Some(FRESH);
        self.lane = Some(if fresh { FRESH } else { REPAIR });
        self.known = (!fresh).then(Vec::new);
    }
    /// As `Target::queue_repair`: deltas that meet check all holders, a full repair that waits (NULL) wins.
    fn repair(&mut self, known: Vec<u64>) {
        self.known = match self.lane {
            None => Some(known),
            Some(_) => self.known.take().map(|_| Vec::new()),
        };
        self.lane = Some(if self.lane == Some(FRESH) {
            FRESH
        } else {
            REPAIR
        });
    }
    fn unpark(&mut self) {
        if self.lane == Some(PARKED) {
            (self.lane, self.known) = (Some(REPAIR), Some(Vec::new()));
        }
    }
}

/// Each stand once: a record has its number here, 0 for one of which nothing is noted.
pub(super) struct Stands {
    pub list: Vec<Stand>,
    no: HashMap<Stand, u32>,
}
impl Default for Stands {
    fn default() -> Self {
        Self {
            list: vec![Stand::default()],
            no: [(Stand::default(), 0)].into(),
        }
    }
}
impl Stands {
    pub fn number(&mut self, stand: &Stand) -> u32 {
        if let Some(n) = self.no.get(stand) {
            return *n;
        }
        let n = self.list.len() as u32;
        self.list.push(stand.clone());
        self.no.insert(stand.clone(), n);
        n
    }
    /// Every record has nothing noted from here on, whatever number it has: a million of them need no visit.
    fn clear(&mut self) {
        self.list.fill(Stand::default());
        self.no = [(Stand::default(), 0)].into();
    }
}

/// How far a handover got (`Target::handover`, `leave_slot`, `left_over`), for the records of this store.
#[derive(Default)]
pub(super) struct Marks {
    pub handover: u64,
    failed: u64,
    pub leave: u64,
    pub left: BTreeSet<u64>,
    /// The last record there was when a member got out of reach (`Store::set_grace`).
    grace: BTreeMap<u64, u64>,
}
const GRACE: &str = "grace ";

#[derive(Clone, Copy)]
pub(super) enum Rec {
    Row(Entry),
    End(End),
}
impl Rec {
    fn id(&self) -> u64 {
        match self {
            Self::Row(e) => e.id,
            Self::End(e) => e.id,
        }
    }
    pub fn at(&self) -> Option<i64> {
        match self {
            Self::Row(_) => None,
            Self::End(e) => Some(i64::from(e.at)),
        }
    }
    pub fn stand(&self) -> u32 {
        match self {
            Self::Row(e) => e.stand,
            Self::End(e) => e.stand,
        }
    }
    /// All but the value and what is known of the holders.
    fn record(&self, index: &Index) -> Record {
        let (place, written) = match self {
            Self::Row(e) => (e.place, e.written),
            Self::End(e) => (e.place, e.written),
        };
        let id = qualified(self.id());
        // Without a place, or one without an address: it belongs where its id says.
        let place = (place != NOWHERE).then(|| &index.places[usize::from(place)]);
        let place = place.filter(|p| !p.addr.is_empty());
        Record {
            path: None,
            known_holders: None,
            digest: None,
            has_nodes: place.is_some(),
            addr: place.map_or_else(|| id.clone(), |p| p.addr.clone()),
            aliases: place.map_or_else(Vec::new, |p| p.aliases.clone()),
            written,
            row: Row {
                id,
                value: String::new(),
                blob: None,
            },
            deleted: self.at(),
        }
    }
}

impl Index {
    /// The records after `after`, rows and deletions, but for rows that are going or gone back to `stray.db`.
    pub(super) fn records(&self, after: u64) -> impl Iterator<Item = (u64, Rec)> + '_ {
        let mut rows = self.rows.after(after).filter(|(_, e)| e.here()).peekable();
        let mut ends = self.ends.after(after).peekable();
        std::iter::from_fn(move || match (rows.peek(), ends.peek()) {
            (Some(row), Some(end)) if row.0 > end.0 => {
                ends.next().map(|(seq, e)| (seq, Rec::End(*e)))
            }
            (Some(_), _) => rows.next().map(|(seq, e)| (seq, Rec::Row(*e))),
            (None, _) => ends.next().map(|(seq, e)| (seq, Rec::End(*e))),
        })
    }
    pub(super) fn record(&self, seq: u64) -> Option<Rec> {
        if let Some(e) = self.ends.get(seq) {
            return Some(Rec::End(*e));
        }
        self.rows
            .get(seq)
            .filter(|e| e.here())
            .map(|e| Rec::Row(*e))
    }
    pub(super) fn by_id(&self, id: u64) -> Option<(u64, Rec)> {
        let seq = self.gone.get(&id).or_else(|| self.ids.get(&id))?;
        Some((*seq, self.record(*seq)?))
    }
    /// Of a record, also of a row on its way back.
    pub(super) fn stand(&self, seq: u64) -> Option<&Stand> {
        let end = self.ends.get(seq).map(|e| e.stand);
        let n = end.or_else(|| {
            let row = self.rows.get(seq);
            row.filter(|e| e.dead == 0 && e.moving != NOTED)
                .map(|e| e.stand)
        })?;
        Some(&self.stands.list[n as usize])
    }
    pub(super) fn set_stand(&mut self, seq: u64, n: u32) {
        let slot = match self.ends.get_mut(seq) {
            Some(e) => &mut e.stand,
            None => match self.rows.get_mut(seq).filter(|e| e.dead == 0) {
                Some(e) => &mut e.stand,
                None => return,
            },
        };
        let old = std::mem::replace(slot, n);
        let (old, new) = (
            &self.stands.list[old as usize],
            &self.stands.list[n as usize],
        );
        #[cfg(test)]
        {
            self.queued += u64::from(old.lane.is_none() && new.lane.is_some());
        }
        if old.lane != new.lane {
            if let Some(lane) = old.lane {
                self.lanes[usize::from(lane)].remove(&seq);
            }
            if let Some(lane) = new.lane {
                self.lanes[usize::from(lane)].insert(seq);
            }
        }
        for peer in old.due.iter().filter(|p| !new.due.contains(p)) {
            let peer = *peer as i64;
            let slots = self.due.get_mut(&peer).unwrap();
            slots.remove(&seq);
            if slots.is_empty() {
                self.due.remove(&peer);
            }
        }
        for peer in new.due.iter().filter(|p| !old.due.contains(p)) {
            self.due.entry(*peer as i64).or_default().insert(seq);
        }
    }
    /// After a start, once each record has its number.
    pub(super) fn find_debts(&mut self) {
        let owing: Vec<(u64, u32)> = self
            .records(0)
            .filter(|(_, r)| self.stands.list[r.stand() as usize].owes())
            .map(|(seq, r)| (seq, r.stand()))
            .collect();
        for (seq, n) in owing {
            let stand = &self.stands.list[n as usize];
            if let Some(lane) = stand.lane {
                self.lanes[usize::from(lane)].insert(seq);
            }
            for peer in &stand.due {
                self.due.entry(*peer as i64).or_default().insert(seq);
            }
        }
    }
    /// Deletions made before `before` for which nothing is owed: the next after `after`, `most` at most, and where to go
    /// on if there may be more.
    pub(super) fn over(
        &self,
        after: u64,
        before: i64,
        draining: bool,
        most: usize,
        until: Instant,
    ) -> (Vec<(u64, End)>, Option<u64>) {
        let held = draining.then(|| self.marks.handover.max(self.marks.leave));
        let (mut over, mut last) = (Vec::new(), after);
        for (n, (seq, e)) in self.ends.after(after).enumerate() {
            if over.len() == most || (n % 256 == 255 && Instant::now() >= until) {
                return (over, Some(last));
            }
            last = seq;
            if i64::from(e.at) < before
                && !self.stands.list[e.stand as usize].owes()
                && held.is_none_or(|h| seq <= h && !self.marks.left.contains(&seq))
                // Whoever stands before the deletion still reads the row.
                && self.rows.get(seq).is_none()
            {
                over.push((seq, *e));
            }
        }
        (over, None)
    }
}

/// Entries of `stand_N` for one commit.
pub(super) struct Log {
    pub entries: Vec<(u64, u32)>,
    /// The stands in memory when it was made: those after `Writer::saved` go to the disk with it.
    upto: usize,
}
impl Log {
    /// `changed`, and of what waits (`Writer::late`) as much as may go along.
    pub fn new(w: &Writer, index: &mut Index, changed: &BTreeMap<u64, Stand>) -> Self {
        let mut entries: Vec<(u64, u32)> = changed
            .iter()
            .map(|(seq, stand)| (*seq, index.stands.number(stand)))
            .collect();
        let late = w.late.iter().filter(|seq| !changed.contains_key(seq));
        entries.extend(current(index, late.take(LATE_MOST).copied()));
        Self {
            entries,
            upto: index.stands.list.len(),
        }
    }
    pub fn and(mut self, more: Self) -> Self {
        self.entries.extend(more.entries);
        self.upto = more.upto;
        self
    }
    /// The stands of these records as they are.
    pub fn of(index: &mut Index, seqs: impl Iterator<Item = u64>) -> Self {
        Self {
            entries: current(index, seqs),
            upto: index.stands.list.len(),
        }
    }
    pub fn write(&self, tx: &Connection, shared: &Shared, open: u32, saved: usize) -> Result<()> {
        let new = shared.index.read().unwrap().stands.list[saved..self.upto].to_vec();
        for (n, stand) in new.iter().enumerate() {
            let peers = |p: &Vec<u64>| serde_json::to_string(p).map_err(err);
            let known = stand.known.as_ref().map(peers).transpose()?;
            tx.prepare_cached("INSERT INTO stand VALUES(?,?,?,?,?)")
                .and_then(|mut s| {
                    s.execute(params![
                        (saved + n) as i64,
                        stand.lane,
                        known,
                        peers(&stand.dependencies).ok(),
                        peers(&stand.due).ok()
                    ])
                })
                .map_err(err)?;
        }
        if self.entries.is_empty() {
            return Ok(());
        }
        let mut s = tx
            .prepare_cached(&format!("INSERT INTO stand_{open}(seq,stand) VALUES(?,?)"))
            .map_err(err)?;
        for (seq, n) in &self.entries {
            s.execute(params![*seq as i64, n]).map_err(err)?;
        }
        Ok(())
    }
    /// It is on the disk.
    pub fn written(&self, w: &mut Writer, index: &mut Index) {
        w.saved = self.upto;
        for (seq, n) in &self.entries {
            index.set_stand(*seq, *n);
            w.late.remove(seq);
        }
        if w.late.is_empty() {
            w.late_since = None;
        }
    }
}
fn current(index: &mut Index, seqs: impl Iterator<Item = u64>) -> Vec<(u64, u32)> {
    let mut entries = Vec::new();
    for seq in seqs {
        // By what it says, not by its number: that may be one from before a `clear`.
        if let Some(stand) = index.stand(seq).cloned() {
            entries.push((seq, index.stands.number(&stand)));
        }
    }
    entries
}

pub(super) fn slot(seq: u64) -> i64 {
    if seq == 0 {
        0
    } else {
        APPEND_SLOTS + seq as i64
    }
}
fn seq(slot: i64) -> u64 {
    slot.saturating_sub(APPEND_SLOTS).max(0) as u64
}
fn lane(n: u8) -> Lane {
    match n {
        REPAIR => Lane::Repair,
        FRESH => Lane::Fresh,
        _ => Lane::Parked,
    }
}
/// The id of a record of this store, from `message\0ID`.
pub(crate) fn own(id: &str) -> Option<u64> {
    number(id.strip_prefix(table_name())?.strip_prefix('\0')?)
}
/// As the record's id in `stray.db`.
pub(crate) fn qualified(id: u64) -> String {
    format!("{}\0{}", table_name(), name(id))
}

pub(super) fn load(db: &Connection, index: &mut Index, segments: &[(i64, i64, i64)]) -> Result<()> {
    index.stands = Stands::default();
    let peers = |text: String| -> rusqlite::Result<Vec<u64>> {
        serde_json::from_str(&text)
            .map_err(|e| rusqlite::Error::UserFunctionError(e.to_string().into()))
    };
    let mut s = db
        .prepare("SELECT lane,known,dependencies,due FROM stand ORDER BY n")
        .map_err(err)?;
    let stands = s
        .query_map([], |r| {
            Ok(Stand {
                lane: r.get(0)?,
                known: r.get::<_, Option<String>>(1)?.map(peers).transpose()?,
                dependencies: peers(r.get(2)?)?,
                due: peers(r.get(3)?)?,
            })
        })
        .map_err(err)?;
    for stand in stands {
        let stand = stand.map_err(err)?;
        // Twice after a `clear`: the later number counts, the one before stays true.
        let n = index.stands.list.len() as u32;
        index.stands.list.push(stand.clone());
        index.stands.no.insert(stand, n);
    }
    let marks: BTreeMap<String, i64> = db
        .prepare("SELECT name,n FROM mark")
        .and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
        .map_err(err)?;
    let mark = |name: &str| marks.get(name).copied().unwrap_or(0);
    index.marks = Marks {
        handover: mark("handover") as u64,
        failed: mark("failed") as u64,
        leave: mark("leave") as u64,
        left: db
            .prepare("SELECT seq FROM left_over")
            .and_then(|mut s| {
                s.query_map([], |r| r.get(0).map(|n: i64| n as u64))?
                    .collect()
            })
            .map_err(err)?,
        grace: marks
            .iter()
            .filter_map(|(name, n)| Some((name.strip_prefix(GRACE)?.parse().ok()?, *n as u64)))
            .collect(),
    };
    let cleared = (mark("cleared segment"), mark("cleared"));
    for &(segment, ..) in segments {
        let mut s = db
            .prepare(&format!(
                "SELECT n,seq,stand FROM stand_{segment} ORDER BY n"
            ))
            .map_err(err)?;
        let mut rows = s.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let read =
                || -> rusqlite::Result<(i64, i64, u32)> { Ok((r.get(0)?, r.get(1)?, r.get(2)?)) };
            let (n, seq, stand) = read().map_err(err)?;
            let seq = seq as u64;
            index.seq = index.seq.max(seq);
            if (segment, n) <= cleared {
                continue;
            }
            if let Some(e) = index.ends.get_mut(seq) {
                e.stand = stand;
            } else if let Some(e) = index.rows.get_mut(seq) {
                e.stand = stand;
            }
        }
    }
    index.find_debts();
    Ok(())
}

impl Store {
    /// Writes `changed`, and what `more` adds, in one commit.
    fn note(
        &self,
        w: &mut Writer,
        changed: &BTreeMap<u64, Stand>,
        more: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        w.rotate(&self.shared)?;
        let log = Log::new(w, &mut self.shared.index.write().unwrap(), changed);
        let tx = w.db.transaction().map_err(err)?;
        log.write(&tx, &self.shared, w.open, w.saved)?;
        more(&tx)?;
        self.shared.commit(tx)?;
        log.written(w, &mut self.shared.index.write().unwrap());
        Ok(())
    }
    /// Work put into a lane, perhaps before where its reader is (`Target::dirty`).
    pub(super) fn wake(&self, lane: u8, seq: u64) {
        self.shared.dirty[usize::from(lane)].fetch_min(slot(seq), Relaxed);
    }
    /// The lowest slot put into the lane again since the last time, as `Target::dirty`.
    pub(crate) fn dirty(&self) -> &[AtomicI64; 2] {
        &self.shared.dirty
    }
    /// What is noted under a slot, if there is a record.
    pub fn stand(&self, slot: i64) -> Option<Stand> {
        let index = self.shared.index.read().unwrap();
        index.stand(seq(slot)).cloned()
    }
    /// Whether "done" waits for a commit.
    pub fn late(&self) -> usize {
        self.writer.lock().unwrap().late.len()
    }
    /// Writes what has waited its time, or `all`. True while there is more.
    pub fn flush(&self, all: bool) -> Result<bool> {
        let w = &mut *self.writer.lock().unwrap();
        let due = w.late_since.is_some_and(|at| all || at.elapsed() >= LATE);
        if due {
            self.note(w, &BTreeMap::new(), |_| Ok(()))?;
        }
        Ok(due && !w.late.is_empty())
    }

    pub fn last_slot(&self) -> i64 {
        let index = self.shared.index.read().unwrap();
        let row = index.rows.last(|e| e.here());
        slot(row.max(index.ends.last(|_| true)).unwrap_or(0))
    }
    pub(crate) fn placements(&self, after: i64, through: i64, limit: usize) -> Vec<Placed> {
        let index = self.shared.index.read().unwrap();
        let through = seq(through);
        index
            .records(seq(after))
            .take_while(|(seq, _)| *seq <= through)
            .take(limit)
            .map(|(seq, r)| {
                let stand = &index.stands.list[r.stand() as usize];
                Placed {
                    slot: slot(seq),
                    record: r.record(&index),
                    file: false,
                    dependencies: stand.dependencies.iter().copied().collect(),
                    due: stand.due.clone(),
                    lane: stand.lane.map(lane),
                }
            })
            .collect()
    }
    /// None: not here, or not with this deletion. What this node released is noted in `stray.db`, for both stores.
    pub(crate) fn copy_status(&self, id: &str, deleted: Option<i64>) -> Option<CopyAck> {
        let index = self.shared.index.read().unwrap();
        let (_, r) = index.by_id(own(id)?)?;
        (deleted.is_none() || r.at() >= deleted).then_some(CopyAck::Stored)
    }

    /// `slots` is one page of the caller's.
    pub fn queue_slots(&self, slots: &[i64]) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let mut changed = BTreeMap::new();
        {
            let index = self.shared.index.read().unwrap();
            for seq in slots.iter().map(|s| seq(*s)) {
                if let Some(r) = index.record(seq) {
                    let mut stand = index.stands.list[r.stand() as usize].clone();
                    stand.queue();
                    changed.insert(seq, stand);
                }
            }
        }
        if let Some((first, _)) = changed.first_key_value() {
            self.note(w, &changed, |_| Ok(()))?;
            self.wake(REPAIR, *first);
        }
        Ok(())
    }
    /// As `Target::queue_repair`, but the caller keeps the sweep's cursor (one that lags costs another check), and a call
    /// ends early once it took its time: the slot it returns may then be one that needed nothing.
    pub(crate) fn queue_repair(
        &self,
        peer: Option<u64>,
        after: i64,
        through: i64,
        limit: usize,
        delta: &RepairDelta<'_>,
        audit: bool,
    ) -> Result<Option<i64>> {
        let w = &mut *self.writer.lock().unwrap();
        let until = Instant::now() + HOLD;
        let through = seq(through);
        let (mut page, mut last) = (Vec::new(), None);
        {
            let index = self.shared.index.read().unwrap();
            // Asked of each stand once, not of each record.
            let stands = index.stands.list.iter();
            let wanted: Vec<bool> = stands
                .map(|s| peer.is_none_or(|p| s.dependencies.contains(&p)))
                .collect();
            if wanted.contains(&true) {
                for (n, (seq, r)) in index.records(seq(after)).enumerate() {
                    if seq > through || page.len() == limit {
                        break;
                    }
                    let wanted = wanted[r.stand() as usize];
                    let over = n % 256 == 255 && Instant::now() >= until - HOLD / 2;
                    if wanted {
                        page.push((seq, r.record(&index), r.stand()));
                    }
                    if wanted || over {
                        last = Some(seq);
                    }
                    if over {
                        break;
                    }
                }
            }
        }
        let mut changed = BTreeMap::new();
        for (at, r, n) in page {
            let before = self.shared.index.read().unwrap().stands.list[n as usize].clone();
            let mut stand = before.clone();
            stand.unpark();
            let (mut known, deps) = delta(slot(at), &r.addr, r.node_aliases(), r.id());
            let mut skip = false;
            if audit {
                let saved = &stand.dependencies;
                skip = known.as_ref().is_some_and(|expected| {
                    set(expected.clone()) == *saved
                        && deps
                            .as_ref()
                            .is_some_and(|deps| deps.iter().all(|p| saved.contains(p)))
                });
                known = Some(Vec::new());
            }
            if !skip {
                if let Some(deps) = deps {
                    stand.dependencies = set(deps);
                }
                if let Some(known) = known {
                    stand.repair(known);
                }
            }
            if stand != before {
                changed.insert(at, stand);
            }
            if Instant::now() >= until {
                last = Some(at);
                break;
            }
        }
        if let Some((first, _)) = changed.first_key_value() {
            self.note(w, &changed, |_| Ok(()))?;
            self.wake(REPAIR, *first);
        }
        Ok(last.map(slot))
    }
    /// A compare-and-set for each: a newer deletion, or a full sweep queued meanwhile, stands. Done alone is not written
    /// at once: until then the disk has the record in its lane, and a crash costs another check.
    pub(crate) fn complete_parity(
        &self,
        lane: Lane,
        records: impl Iterator<Item = ParityCompletion>,
    ) -> Result<()> {
        // The caller's placements are made here, before any lock.
        let records: Vec<_> = records.collect();
        let w = &mut *self.writer.lock().unwrap();
        let mut changed = BTreeMap::<u64, Stand>::new();
        let (mut stale, mut parked) = (false, false);
        {
            let index = self.shared.index.read().unwrap();
            for c in records {
                let seq = seq(c.slot);
                let now = index.record(seq).filter(|r| r.at() == c.deleted);
                let now = now.map(|r| {
                    let stand = &index.stands.list[r.stand() as usize];
                    changed.get(&seq).unwrap_or(stand)
                });
                if now.is_none_or(|s| s.lane != Some(lane as u8) || s.known != c.known) {
                    stale = true;
                    continue;
                }
                parked |= c.next.is_some();
                let stand = Stand {
                    lane: c.next.map(|l| l as u8),
                    known: c.next.map(|_| Vec::new()),
                    dependencies: set(c.dependencies),
                    due: set(c.missing),
                };
                changed.insert(seq, stand);
            }
        }
        if parked || w.late.len() + changed.len() > LATE_MOST {
            self.note(w, &changed, |_| Ok(()))?;
        } else if !changed.is_empty() {
            let mut index = self.shared.index.write().unwrap();
            for (seq, stand) in changed {
                let n = index.stands.number(&stand);
                index.set_stand(seq, n);
                w.late.insert(seq);
            }
            w.late_since.get_or_insert_with(Instant::now);
        }
        if stale {
            return Err(err("parity work changed during copy"));
        }
        Ok(())
    }
    pub fn wake_homes(&self, ready: impl Fn(u64) -> bool, limit: usize) -> Result<usize> {
        let waiting: Vec<i64> = {
            let index = self.shared.index.read().unwrap();
            index.due.keys().copied().collect()
        };
        for peer in waiting {
            if !ready(peer as u64) {
                continue;
            }
            let w = &mut *self.writer.lock().unwrap();
            let changed: BTreeMap<u64, Stand> = {
                let index = self.shared.index.read().unwrap();
                let slots = index.due.get(&peer).into_iter().flatten();
                let stands = slots.filter_map(|seq| {
                    let r = index.record(*seq)?;
                    let mut stand = index.stands.list[r.stand() as usize].clone();
                    stand.queue();
                    stand.due.retain(|p| *p as i64 != peer);
                    Some((*seq, stand))
                });
                stands.take(limit.min(LATE_MOST)).collect()
            };
            let Some((first, _)) = changed.first_key_value() else {
                continue;
            };
            self.note(w, &changed, |_| Ok(()))?;
            self.wake(REPAIR, *first);
            return Ok(changed.len());
        }
        Ok(0)
    }
    /// Nothing is owed to anybody any more: one mark on the disk, before which no entry counts.
    pub fn clear_copy_work(&self) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        w.rotate(&self.shared)?;
        let open = w.open;
        let tx = w.db.transaction().map_err(err)?;
        let last: i64 = tx
            .query_row(
                &format!("SELECT coalesce(max(n),0) FROM stand_{open}"),
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        mark(&tx, "cleared segment", u64::from(open))?;
        mark(&tx, "cleared", last as u64)?;
        self.shared.commit(tx)?;
        w.late.clear();
        w.late_since = None;
        let old = {
            let mut index = self.shared.index.write().unwrap();
            index.stands.clear();
            (
                std::mem::take(&mut index.lanes),
                std::mem::take(&mut index.due),
            )
        };
        // A long queue takes its time to be freed: not the writer's.
        if old.0.iter().any(|l| l.len() > 50_000) || old.1.values().any(|d| d.len() > 50_000) {
            std::thread::spawn(move || drop(old));
        }
        Ok(())
    }

    /// Done up to `slot`, and how many no member could take (`Target::handover`).
    pub fn handover(&self) -> (i64, u64) {
        let marks = &self.shared.index.read().unwrap().marks;
        (slot(marks.handover), marks.failed)
    }
    pub fn set_handover(&self, slot: i64, failed: u64, left: &[i64]) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let left: Vec<u64> = left.iter().map(|s| seq(*s)).filter(|s| *s != 0).collect();
        self.note(w, &BTreeMap::new(), |tx| {
            mark(tx, "handover", seq(slot))?;
            mark(tx, "failed", failed)?;
            for seq in &left {
                tx.prepare_cached("INSERT OR IGNORE INTO left_over VALUES(?)")
                    .and_then(|mut s| s.execute([*seq as i64]))
                    .map_err(err)?;
            }
            Ok(())
        })?;
        let marks = &mut self.shared.index.write().unwrap().marks;
        (marks.handover, marks.failed) = (seq(slot), failed);
        marks.left.extend(left);
        Ok(())
    }
    pub fn leave_slot(&self) -> i64 {
        slot(self.shared.index.read().unwrap().marks.leave)
    }
    /// A leave got to `slot`; 0: none counts any more (`Target::clear_leave`).
    pub fn set_leave(&self, slot: i64) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        self.note(w, &BTreeMap::new(), |tx| mark(tx, "leave", seq(slot)))?;
        self.shared.index.write().unwrap().marks.leave = seq(slot);
        Ok(())
    }
    pub fn reset_handover(&self, slot: i64) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        self.note(w, &BTreeMap::new(), |tx| {
            for (name, n) in [("handover", seq(slot)), ("failed", 0), ("leave", 0)] {
                mark(tx, name, n)?;
            }
            tx.execute("DELETE FROM left_over", []).map_err(err)?;
            Ok(())
        })?;
        let marks = &mut self.shared.index.write().unwrap().marks;
        *marks = Marks {
            handover: seq(slot),
            grace: std::mem::take(&mut marks.grace),
            ..Default::default()
        };
        Ok(())
    }
    /// These members are out of reach since now: the records up to here may wait for them.
    pub(crate) fn set_grace(&self, peers: &[u64]) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        let last = seq(self.last_slot());
        self.note(w, &BTreeMap::new(), |tx| {
            peers
                .iter()
                .try_for_each(|peer| mark(tx, &format!("{GRACE}{peer}"), last))
        })?;
        let marks = &mut self.shared.index.write().unwrap().marks;
        marks.grace.extend(peers.iter().map(|peer| (*peer, last)));
        Ok(())
    }
    /// By member, the last slot of then.
    pub(crate) fn grace(&self) -> BTreeMap<u64, i64> {
        let marks = &self.shared.index.read().unwrap().marks;
        marks.grace.iter().map(|(p, n)| (*p, slot(*n))).collect()
    }
    /// Whether the application may let go of a row here (`Target::discard`): not while a member is owed it, nor before
    /// a node that hands over (`draining`) handed it over.
    pub(crate) fn may_release(&self, id: u64, draining: bool) -> Result<()> {
        let index = self.shared.index.read().unwrap();
        let Some((seq, r)) = index.by_id(id) else {
            return Ok(());
        };
        let wait = |why: &str| Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, why));
        if r.at().is_none() && index.stands.list[r.stand() as usize].owes() {
            return wait("home delivery pending");
        }
        let marks = &index.marks;
        if draining && (seq > marks.handover.max(marks.leave) || marks.left.contains(&seq)) {
            return wait("handover pending");
        }
        Ok(())
    }
    /// Where a record belongs (`Target::node_addresses`).
    pub(crate) fn addresses(&self, id: u64) -> Option<Vec<String>> {
        let index = self.shared.index.read().unwrap();
        let r = index.by_id(id)?.1.record(&index);
        let names = r.has_nodes.then(|| [vec![r.addr], r.aliases].concat());
        Some(names.unwrap_or_default())
    }
    /// How many wait in a lane.
    #[cfg(test)]
    pub fn waiting(&self) -> u64 {
        let index = self.shared.index.read().unwrap();
        index.lanes.iter().map(|l| l.len() as u64).sum()
    }
    pub fn handed(&self, slots: &[i64], failed: u64) -> Result<()> {
        let w = &mut *self.writer.lock().unwrap();
        self.note(w, &BTreeMap::new(), |tx| {
            mark(tx, "failed", failed)?;
            for slot in slots {
                tx.prepare_cached("DELETE FROM left_over WHERE seq=?")
                    .and_then(|mut s| s.execute([seq(*slot) as i64]))
                    .map_err(err)?;
            }
            Ok(())
        })?;
        let marks = &mut self.shared.index.write().unwrap().marks;
        marks.failed = failed;
        for slot in slots {
            marks.left.remove(&seq(*slot));
        }
        Ok(())
    }
    pub fn left_to_drain(&self) -> u64 {
        let index = self.shared.index.read().unwrap();
        index.records(index.marks.leave).count() as u64
    }
    pub fn not_handed_over(&self) -> u64 {
        let index = self.shared.index.read().unwrap();
        let marks = &index.marks;
        let left = marks.left.range(..=marks.handover);
        let left = left.filter(|seq| index.record(**seq).is_some()).count();
        index.records(marks.handover).count() as u64 + left as u64 + marks.failed
    }
    /// For what needs the envelopes: by a connection of its own, so that it waits for no commit.
    pub fn reader(&self) -> Result<Reader> {
        let db = Connection::open(&self.shared.path).map_err(err)?;
        db.execute_batch(
            "PRAGMA query_only=1; PRAGMA cache_size=-256; PRAGMA wal_autocheckpoint=0; PRAGMA busy_timeout=5000",
        )
        .map_err(err)?;
        Ok(Reader {
            store: self.clone(),
            db,
        })
    }
}
pub(super) fn mark(tx: &Connection, name: &str, n: u64) -> Result<()> {
    tx.prepare_cached("INSERT OR REPLACE INTO mark VALUES(?,?)")
        .and_then(|mut s| s.execute(params![name, n as i64]))
        .map(|_| ())
        .map_err(err)
}

pub struct Reader {
    store: Store,
    db: Connection,
}
/// Until it is dropped, no segment goes that a row read before may lie in.
struct Pin<'a>(&'a Shared, u32);
impl Drop for Pin<'_> {
    fn drop(&mut self) {
        self.0.unpin(self.1);
    }
}
impl Reader {
    /// What `pick` takes from the index, whole, in pages as `Target::batch_page` makes them: 1 MiB, or one record.
    fn whole(
        &self,
        limit: usize,
        lane: bool,
        pick: impl for<'i> FnOnce(&'i Index) -> Box<dyn Iterator<Item = (u64, Rec)> + 'i>,
    ) -> Result<(Vec<(i64, Record)>, bool)> {
        let shared = &self.store.shared;
        let _pin = Pin(shared, shared.pin().0);
        let mut found = Vec::new();
        {
            let index = shared.index.read().unwrap();
            let mut bytes = 0;
            for (seq, r) in pick(&index).take(limit) {
                let last = bytes > 1 << 20;
                let mut record = r.record(&index);
                if lane {
                    record.known_holders = index.stands.list[r.stand() as usize].known.clone();
                }
                let mut lies = None;
                if let Rec::Row(e) = &r {
                    lies = Some(e.segment);
                    bytes += e.bytes;
                    let place = &index.places[usize::from(e.place)];
                    let text = |s: &str| serde_json::to_string(s).map_err(err);
                    record.row.value = format!(
                        r#"{{"from_node":{},"to_node":{},"device":"{}","received_at":{},"envelope":""#,
                        text(&place.from)?,
                        text(&place.to)?,
                        hex(&index.devices[e.device as usize]),
                        e.received_at
                    );
                }
                found.push((seq, record, lies));
                if last {
                    break;
                }
            }
        }
        let (mut out, mut bytes) = (Vec::with_capacity(found.len()), 0);
        for (seq, mut record, lies) in found {
            if let Some(segment) = lies {
                let raw = envelope(&self.db, segment, seq).map_err(err)?;
                #[cfg(test)]
                if raw::on() {
                    record.row.value = String::from_utf8(raw).unwrap();
                    bytes += record.wire_budget();
                    out.push((slot(seq), record));
                    continue;
                }
                record.row.value += &b64(&raw);
                record.row.value += "\"}";
            }
            let size = record.wire_budget();
            if !out.is_empty() && bytes + size > 1 << 20 {
                return Ok((out, true));
            }
            bytes += size;
            out.push((slot(seq), record));
        }
        let more = out.len() == limit;
        Ok((out, more))
    }
    pub(crate) fn batch_page(
        &self,
        after: i64,
        limit: usize,
        lane: Option<Lane>,
    ) -> Result<(Vec<(i64, Record)>, bool)> {
        self.whole(limit, lane.is_some(), |index| match lane {
            None => Box::new(index.records(seq(after))),
            Some(lane) => Box::new(
                index.lanes[lane as usize]
                    .range(seq(after) + 1..)
                    .filter_map(|seq| Some((*seq, index.record(*seq)?))),
            ),
        })
    }
    pub(crate) fn pending_slots(&self, slots: &[i64], lane: Lane) -> Result<Vec<(i64, Record)>> {
        let mut out = Vec::new();
        for slot in slots {
            let seq = seq(*slot);
            let (one, _) = self.whole(1, true, |index| {
                let waits = index.lanes[lane as usize].contains(&seq);
                let r = index.record(seq).filter(|_| waits);
                Box::new(r.map(|r| (seq, r)).into_iter())
            })?;
            out.extend(one);
        }
        Ok(out)
    }
    pub(crate) fn lookup(&self, id: &str) -> Result<Option<Record>> {
        let Some(id) = own(id) else { return Ok(None) };
        let (one, _) = self.whole(1, false, |index| Box::new(index.by_id(id).into_iter()))?;
        Ok(one.into_iter().next().map(|(_, r)| r))
    }
    /// The records left over after `after` (`set_handover`).
    pub(crate) fn left_over(&self, after: i64, limit: usize) -> Result<Vec<(i64, Record)>> {
        let page = self.whole(limit, false, |index| {
            let left = index.marks.left.range(seq(after) + 1..);
            Box::new(left.filter_map(|seq| Some((*seq, index.record(*seq)?))))
        });
        page.map(|(rows, _)| rows)
    }
    /// How many records a page of a lane (`Lane` as a number) or of all has, and its last slot.
    pub fn page(&self, after: i64, limit: usize, of: Option<u8>) -> Result<(usize, i64)> {
        let (rows, _) = self.batch_page(after, limit, of.map(lane))?;
        Ok((rows.len(), rows.last().map_or(after, |r| r.0)))
    }
}
