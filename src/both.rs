//! `Target` over both stores: `stray.db`, and `yo.db` (`append::Store`) for the one table that may lie there
//! (`Config::yo_store`). One writer decides for both in one order: a deletion in `yo.db` counts before a row in
//! `stray.db`, and that before a row in `yo.db`.
//!
//! New rows of `stray.db` lie behind any slot of `yo.db`. So whoever goes through the rows keeps a place for each store
//! (`Cursor`): with one, he would pass over them.
use super::*;
use crate::append::{self, Debt, Done, Op, Place, Stand, Store, There, Tomb, YO_SLOTS, Yo};
use crate::{Value, YoStore, refused};
use std::{collections::BTreeSet, path::Path};

/// So many go back to `stray.db` with one step, and so many move within `yo.db`.
const STEP: usize = 64;

/// How far each store was gone through.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub old: i64,
    /// A slot of `yo.db` (`YO_SLOTS`), or anything lower for its beginning.
    pub yo: i64,
}
/// Every slot up to this one.
impl From<i64> for Cursor {
    fn from(slot: i64) -> Self {
        Self {
            old: slot,
            yo: slot,
        }
    }
}
impl Cursor {
    pub fn pass(&mut self, slot: i64) {
        *(if slot > YO_SLOTS {
            &mut self.yo
        } else {
            &mut self.old
        }) = slot;
    }
    /// Whether rows up to `through` may be left.
    pub fn before(&self, through: &Self) -> bool {
        self.old < through.old || self.yo < through.yo
    }
}

pub(crate) struct Both {
    pub store: Store,
    reader: append::Reader,
    /// What went wrong last in `Target::tend`, told once.
    told: std::cell::RefCell<String>,
    /// Rows went to `stray.db` since `Target::moved` was asked.
    moved: std::cell::Cell<bool>,
    /// Called between two steps.
    #[cfg(test)]
    hook: std::cell::RefCell<Option<Hook>>,
}
#[cfg(test)]
pub(crate) type Hook = Box<dyn FnMut(&'static str) + Send>;
impl Both {
    pub fn new(store: Store) -> Result<Self> {
        Ok(Self {
            reader: store.reader()?,
            store,
            told: Default::default(),
            moved: Default::default(),
            #[cfg(test)]
            hook: Default::default(),
        })
    }
    fn at(&self, _step: &'static str) {
        #[cfg(test)]
        if let Some(hook) = &mut *self.hook.borrow_mut() {
            hook(_step);
        }
    }
}

/// Slots of `stray.db`, and those of `yo.db`.
fn split(slots: &[i64]) -> (Vec<i64>, Vec<i64>) {
    slots.iter().partition(|slot| **slot <= YO_SLOTS)
}

/// The columns of the table as `yo.db` keeps them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Columns {
    from_node: String,
    to_node: String,
    device: String,
    received_at: i64,
    envelope: String,
}
const COLUMNS: [&str; 6] = [
    "id",
    "from_node",
    "to_node",
    "device",
    "received_at",
    "envelope",
];

fn place(r: &Record, from: String, to: String) -> Option<Place> {
    let fits = if r.has_nodes {
        !r.addr.is_empty()
    } else {
        r.addr == r.row.id && r.aliases.is_empty()
    };
    if !fits {
        return None;
    }
    Some(Place {
        from,
        to,
        addr: if r.has_nodes {
            r.addr.clone()
        } else {
            String::new()
        },
        aliases: r.aliases.clone(),
    })
}
/// The record as `yo.db` takes it. None: not one that comes back from there as it was.
fn operation(id: u64, r: &Record) -> Option<Op> {
    use base64::Engine;
    if let Some(at) = r.deleted {
        u32::try_from(at).ok()?;
        let place = place(r, String::new(), String::new())?;
        return Some(Op::Bury(Tomb {
            id,
            at,
            written: r.written,
            place: r.has_nodes.then_some(place),
        }));
    }
    if r.path.is_some() || r.row.blob.is_some() {
        return None;
    }
    #[cfg(test)]
    if append::raw::on() {
        return Some(Op::Put(Yo {
            id,
            device: [0; 16],
            place: place(r, String::new(), String::new())?,
            received_at: 0,
            written: r.written,
            envelope: r.row.value.clone().into(),
        }));
    }
    let c: Columns = serde_json::from_str(&r.row.value).ok()?;
    let envelope = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(&c.envelope)
        .ok()
        .filter(|raw| append::b64(raw) == c.envelope)?;
    Some(Op::Put(Yo {
        id,
        device: append::unhex(&c.device)?,
        place: place(r, c.from_node, c.to_node)?,
        received_at: c.received_at,
        written: r.written,
        envelope,
    }))
}
fn empty_record(id: u64, place: Option<&Place>, written: i64) -> Record {
    let id = append::qualified(id);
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
        deleted: None,
    }
}
/// A row of `yo.db` as `stray.db` takes it.
pub(crate) fn record(yo: &Yo) -> Record {
    let mut r = empty_record(yo.id, Some(&yo.place), yo.written);
    #[cfg(test)]
    if append::raw::on() {
        r.row.value = String::from_utf8(yo.envelope.clone()).unwrap();
        return r;
    }
    r.row.value = serde_json::json!({"from_node":yo.place.from,"to_node":yo.place.to,"device":append::hex(&yo.device),
        "received_at":yo.received_at,"envelope":append::b64(&yo.envelope)})
    .to_string();
    r
}
/// A stand as a write there: whatever lane it waits in, all its holders are asked. Never less than was owed.
pub(crate) fn owed(stand: &Stand) -> Debt {
    let nothing = stand.dependencies.is_empty() && stand.due.is_empty();
    let parity = stand.lane.is_some();
    Debt {
        parity,
        dependencies: (!parity || !nothing)
            .then(|| (stand.dependencies.clone(), stand.due.clone())),
    }
}
/// Whether what `yo.db` has under the id belongs where this record does.
fn belongs(yo: &Both, id: u64, r: &Record) -> bool {
    let names = if r.has_nodes {
        [std::slice::from_ref(&r.addr), &r.aliases].concat()
    } else {
        Vec::new()
    };
    yo.store.addresses(id) == Some(names)
}
fn inserted(yo: &Yo) -> RowEvent {
    let text = |s: &str| Value::Text(s.into());
    let id = append::name(yo.id);
    let values = [
        text(&id),
        text(&yo.place.from),
        text(&yo.place.to),
        text(&append::hex(&yo.device)),
        Value::Integer(yo.received_at),
        text(&append::b64(&yo.envelope)),
    ];
    let columns = COLUMNS.map(String::from).into_iter().zip(values).collect();
    #[cfg(test)]
    let columns = if append::raw::on() {
        let value = std::str::from_utf8(&yo.envelope).unwrap();
        vec![("id".into(), text(&id)), ("value".into(), text(value))]
    } else {
        columns
    };
    RowEvent {
        table: append::table_name().into(),
        id,
        kind: RowEventKind::Inserted,
        columns,
    }
}

impl append::Stray for Target {
    fn there(&self, id: u64) -> Result<There> {
        let id = append::qualified(id);
        let deleted: Option<bool> = self
            .db
            .prepare_cached("SELECT deleted IS NOT NULL FROM records WHERE id=?")
            .map_err(err)?
            .query_row([&id], |r| r.get(0))
            .optional()
            .map_err(err)?;
        Ok(match deleted {
            Some(true) => There::Deleted,
            Some(false) => There::Row,
            None if self.compact_written(&id)?.is_some() => There::Row,
            None => There::Nothing,
        })
    }
    fn put(&self, rows: &[(Yo, Stand)]) -> Result<()> {
        self.take_back(rows.iter().map(|(yo, s)| (record(yo), owed(s))).collect())
    }
    fn delete(&self, ends: &[(Tomb, Stand)]) -> Result<()> {
        let jumps = self.clock_jumps()?;
        let ends = ends.iter().map(|(t, s)| {
            // With the row's own addresses where there is one.
            let mut r = match self.lookup_old(&append::qualified(t.id))? {
                Some(r) => r,
                None => empty_record(t.id, t.place.as_ref(), t.written),
            };
            r.row.value.clear();
            // As `note_members` moves the times there.
            let later = jumps.iter().filter(|(at, _)| *at > t.at);
            r.deleted = Some(t.at + later.map(|(_, jump)| jump).sum::<i64>());
            Ok((r, owed(s)))
        });
        self.take_back(ends.collect::<Result<_>>()?)
    }
    fn ask_holders(&self, ids: &[u64]) -> Result<()> {
        let mut slots = Vec::with_capacity(ids.len());
        for id in ids {
            let id = append::qualified(*id);
            if let Some(written) = self.compact_written(&id)? {
                self.index_compact_row(&id, written)?;
            }
            let slot = self
                .db
                .prepare_cached("SELECT slot FROM records WHERE id=?")
                .and_then(|mut s| s.query_row([&id], |r| r.get::<_, i64>(0)).optional());
            slots.extend(slot.map_err(err)?);
        }
        self.synced(true)?;
        let queued = self.queue_slots_old(&slots);
        self.synced(false)?;
        queued
    }
}

impl Target {
    /// The way of the rows of `message` (`Config::yo_store`), before anybody reads or writes: what a crash left in both
    /// stores is settled here.
    pub fn open_yo(&mut self, dir: &Path, state: YoStore) -> Result<()> {
        let path = dir.join("yo.db");
        let mut exists = path.exists();
        if exists && append::is_void(&path)? {
            for end in ["", "-wal", "-shm"] {
                match fs::remove_file(dir.join(format!("yo.db{end}"))) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
            }
            exists = false;
        }
        if !exists {
            // Its slots begin anew.
            self.db
                .execute("DELETE FROM __murm_sweep WHERE id=2", [])
                .map_err(err)?;
            if state != YoStore::On {
                if append::locks(dir) {
                    append::lock(dir, false)?;
                }
                return Ok(());
            }
        }
        if !append::locks(dir) && dir.join(append::LOCK).exists() {
            return Err(refused(format!(
                "{} is from a restored backup: this data dir must not start",
                append::LOCK
            )));
        }
        let fits = self
            .tables
            .get(append::table_name())
            .is_some_and(|t| t.names == COLUMNS);
        #[cfg(test)]
        let fits = fits || append::raw::on();
        if !fits {
            return Err(err(format!(
                "yo.db takes the table {} with the columns {} only",
                append::table_name(),
                COLUMNS.join(", ")
            )));
        }
        // What this file says of an id decides whether `yo.db` takes a row of it, and those are synced: what is said is on
        // the disk too, from before this start on (`discard_version`, `expire`).
        self.db
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .map_err(err)?;
        // On the disk before the first row.
        if !append::locks(dir) {
            append::lock(dir, true)?;
        }
        let store = Store::open(&path)?;
        store.settle(self, &mut |_| ())?;
        // Released, and killed before it was let go of here.
        let released: Vec<String> = self
            .db
            .prepare("SELECT id FROM __murm_released")
            .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
            .map_err(err)?;
        for id in released.iter().filter_map(|id| append::own(id)) {
            store.discard(id, None, None, &mut |_| ())?;
        }
        store.set_on(state == YoStore::On);
        self.yo = Some(Both::new(store)?);
        Ok(())
    }
    /// False: `yo.db` is not in use.
    #[cfg(test)]
    pub fn at_step(&self, hook: Option<Hook>) -> bool {
        let yo = self
            .yo
            .as_ref()
            .filter(|yo| yo.store.on() || !yo.store.void());
        yo.map(|yo| *yo.hook.borrow_mut() = hook).is_some()
    }
    /// Test: the deletions of `stray.db` are two days old.
    #[cfg(test)]
    pub fn age_tombstones(&self) -> Result<()> {
        let sql = "UPDATE records SET deleted=deleted-172800 WHERE deleted IS NOT NULL";
        self.db.execute(sql, []).map(|_| ()).map_err(err)
    }
    /// Test: no member that is in reach was away lately.
    #[cfg(test)]
    pub fn seen_all_along(&self) -> Result<()> {
        let sql = "UPDATE __murm_contact SET clear=0";
        self.db.execute(sql, []).map(|_| ()).map_err(err)
    }
    /// What `YoStore::Back` does at a start: from here on new rows go to `stray.db`, and `tend` carries the others there.
    pub fn yo_back(&self) {
        if let Some(yo) = &self.yo {
            yo.store.set_on(false);
        }
    }
    pub fn yo_store(&self) -> Option<&Store> {
        self.yo.as_ref().map(|yo| &yo.store)
    }
    /// `yo.db` and the id there, if the id may be its own.
    fn of_yo(&self, id: &str) -> Option<(&Both, u64)> {
        Some((self.yo.as_ref()?, append::own(id)?))
    }
    /// Every record gets into `stray.db` past this (`merge`): none whose id is decided in `yo.db`, or it were in both.
    /// But for what `yo.db` gives back.
    pub(super) fn not_of_yo(&self, id: &str) -> Result<()> {
        let known = self.of_yo(id).is_some_and(|(yo, own)| yo.store.knows(own));
        if !known || self.quiet.get() {
            return Ok(());
        }
        debug_assert!(false, "a write for stray.db whose id yo.db has: {id:?}");
        Err(err("this row belongs to yo.db"))
    }
    /// The times of the jumps `note_members` saw, and how far.
    fn clock_jumps(&self) -> Result<Vec<(i64, i64)>> {
        self.db
            .prepare_cached("SELECT at,jump FROM __murm_clock_jump ORDER BY at DESC")
            .and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
            .map_err(err)
    }
    /// What `yo.db` gives back, on the disk when this returns. No change of the table: no event.
    fn take_back(&self, records: Vec<(Record, Debt)>) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut replies = Vec::with_capacity(records.len());
        let batch = records.into_iter().map(|(record, debt)| {
            let (reply, done) = tokio::sync::oneshot::channel();
            replies.push(done);
            Write {
                record,
                columns: None,
                parity: debt.parity,
                dependencies: debt.dependencies,
                reply,
            }
        });
        let batch = batch.collect();
        self.synced(true)?;
        self.quiet.set(true);
        self.write_old(batch, || None);
        self.quiet.set(false);
        self.synced(false)?;
        // One this node released meanwhile is done: it is to be nowhere.
        replies
            .into_iter()
            .try_for_each(|mut r| r.try_recv().map_err(err)?.map(|_| ()))
    }

    pub(super) fn write_available(
        &self,
        mut batch: Vec<Write>,
        mut next: impl FnMut() -> Option<Write>,
    ) {
        if self.draining {
            for write in batch {
                let _ = write.reply.send(Err(crate::not_connected(
                    "member is handing off its copies",
                )));
            }
            return;
        }
        let Some(yo) = &self.yo else {
            return self.write_old(batch, next);
        };
        let own = |w: &Write| append::own(&w.record.row.id).is_some();
        if !batch.iter().any(own) {
            // It takes along what comes meanwhile, up to the first that may be one of `yo.db`.
            let mut held = None;
            self.write_old(batch, || {
                if held.is_none() {
                    held = next();
                }
                held.take_if(|w| !own(w))
            });
            batch = held.into_iter().collect();
            if batch.is_empty() {
                return;
            }
        }
        while batch.len() < FOREGROUND_BATCH
            && let Some(write) = next()
        {
            batch.push(write);
        }
        while !batch.is_empty() {
            batch = self.write_part(yo, batch);
        }
    }
    /// As much of a batch as one commit in each store can take in its order. The rest is given back.
    fn write_part(&self, yo: &Both, batch: Vec<Write>) -> Vec<Write> {
        let subscriptions = self.events.writing();
        // An id that goes to `stray.db` now: what comes after it in this batch goes the same way.
        let (mut pinned, mut taken) = (BTreeSet::new(), BTreeSet::new());
        let (mut ops, mut here, mut there) = (Vec::new(), Vec::new(), Vec::new());
        let mut batch = batch.into_iter().enumerate();
        let mut rest = Vec::new();
        while let Some((n, write)) = batch.next() {
            match self.way(yo, &write, &mut pinned, &taken) {
                Way::Later => {
                    rest.push(write);
                    rest.extend(batch.by_ref().map(|(_, w)| w));
                }
                Way::Here(op) => {
                    taken.extend(append::own(&write.record.row.id));
                    let debt = if self.single_member {
                        Debt::default()
                    } else {
                        Debt {
                            parity: write.parity,
                            dependencies: write.dependencies.clone(),
                        }
                    };
                    ops.push((op, debt));
                    here.push((n, write));
                }
                Way::There => there.push((n, write)),
                Way::Told(answer) => {
                    #[cfg(test)]
                    self.trace_write("yo.db", &write, &answer);
                    drop(write.reply.send(answer));
                }
            }
        }
        match yo
            .store
            .commit_owing(&ops, |id| append::Stray::there(self, id))
        {
            Ok(done) => {
                yo.at("written here");
                for (((n, write), (op, _)), done) in here.into_iter().zip(ops).zip(done) {
                    let answer = match done {
                        Done::There => {
                            there.push((n, write));
                            continue;
                        }
                        Done::Conflict => Err(conflict("immutable row ID conflict")),
                        Done::Gone if write.parity => Err(err("row ID already deleted")),
                        _ => Ok(CopyAck::Stored),
                    };
                    match (done, op) {
                        (Done::Stored, Op::Put(row))
                            if self.events.listening(append::table_name()) =>
                        {
                            self.events.send(inserted(&row));
                        }
                        (Done::Deleted, _) => {
                            let id = write.record.id();
                            self.events.send(deletion(append::table_name(), id));
                        }
                        _ => {}
                    }
                    #[cfg(test)]
                    self.trace_write("yo.db", &write, &answer);
                    let _ = write.reply.send(answer);
                }
            }
            Err(e) => {
                for (_, write) in here {
                    let _ = write.reply.send(Err(err(&e)));
                }
            }
        }
        drop(subscriptions);
        if !there.is_empty() {
            there.sort_unstable_by_key(|(n, _)| *n);
            self.write_old(there.into_iter().map(|(_, w)| w).collect(), || None);
            yo.at("written there");
        }
        rest
    }
    /// `pinned`: ids that go to `stray.db` with this commit; `taken`: those that go to `yo.db`.
    fn way(
        &self,
        yo: &Both,
        write: &Write,
        pinned: &mut BTreeSet<u64>,
        taken: &BTreeSet<u64>,
    ) -> Way {
        let r = &write.record;
        let Some(id) = append::own(&r.row.id).filter(|id| !pinned.contains(id)) else {
            return Way::There;
        };
        if yo.store.halfway(id)
            && let Err(e) = yo.store.arrive(self)
        {
            return Way::Told(Err(e));
        }
        let known = yo.store.knows(id);
        if !known && !yo.store.on() {
            return Way::There;
        }
        if r.deleted.is_none() {
            match self.released(&r.row.id) {
                Ok(true) => return Way::Told(Ok(CopyAck::Released)),
                Ok(false) => {}
                Err(e) => return Way::Told(Err(e)),
            }
        }
        // `stray.db` asks for its own (`merge`).
        #[cfg(test)]
        {
            use append::Stray;
            let new = !known && self.there(id).is_ok_and(|t| t == There::Nothing);
            if (new || (known && r.deleted.is_some()))
                && let Err(e) = self.refused(r, new)
            {
                return Way::Told(Err(e));
            }
        }
        match operation(id, r) {
            Some(op) => Way::Here(op),
            // Only then is it known what this one meets.
            None if taken.contains(&id) => Way::Later,
            None if !known => {
                pinned.insert(id);
                Way::There
            }
            // What is here came in the form this store takes: this is another row.
            None if !yo.store.gone(id) || r.deleted.is_some() || !belongs(yo, id, r) => {
                Way::Told(Err(conflict("immutable row ID conflict")))
            }
            None if write.parity => Way::Told(Err(err("row ID already deleted"))),
            // Deleted here, and it stays so: only what this write owes is noted.
            None => match place(r, String::new(), String::new()) {
                Some(place) => Way::Here(Op::Put(Yo {
                    id,
                    device: [0; 16],
                    place,
                    received_at: 0,
                    written: r.written,
                    envelope: Vec::new(),
                })),
                None => Way::Told(Err(conflict("immutable row ID conflict"))),
            },
        }
    }
    /// One step of what `yo.db` needs beside the writes: "done" that waited long enough, room, and with `Back` the way
    /// of its rows to `stray.db`. True while there is more. Of the one writer, between its batches.
    pub fn tend(&self) -> bool {
        let Some(yo) = &self.yo else { return false };
        let step = self.tend_step(yo);
        let mut told = yo.told.borrow_mut();
        match step {
            Ok(more) => {
                told.clear();
                more
            }
            Err(e) => {
                if *told != e.to_string() {
                    *told = e.to_string();
                    tracing::error!(%e, "yo.db: tried again");
                }
                false
            }
        }
    }
    fn tend_step(&self, yo: &Both) -> Result<bool> {
        let late = yo.store.flush(false)?;
        if yo.store.sweep(STEP, &mut |s| yo.at(s))? || late {
            return Ok(true);
        }
        // Who goes through the rows now would miss one that goes from one store to the other behind them.
        if yo.store.on() || yo.store.void() || self.draining || self.pending_sweep()?.is_some() {
            return Ok(false);
        }
        let step = yo.store.withdraw(self, STEP, &mut |s| yo.at(s));
        yo.moved.set(!matches!(step, Ok(false)));
        if step? {
            return Ok(true);
        }
        if yo.store.is_empty() {
            yo.at("empty");
            yo.store.end_for_good()?;
            yo.at("void");
            append::lock(yo.store.path().parent().expect("in a data dir"), false)?;
            yo.store.set_void();
            tracing::info!("yo.db is empty: its rows are in stray.db again");
        }
        Ok(false)
    }
    /// Whether rows went to `stray.db` since this was asked: copies they owe wait there now, in either lane.
    pub fn moved(&self) -> bool {
        self.yo.as_ref().is_some_and(|yo| yo.moved.take())
    }
    /// What still waits for a commit to go along with, at a stop.
    pub fn flush_yo(&self) -> Result<()> {
        while let Some(yo) = &self.yo
            && yo.store.flush(true)?
        {}
        Ok(())
    }

    pub fn lookup(&self, id: &str) -> Result<Option<Record>> {
        // This way round: a row goes from `yo.db` to `stray.db` only.
        if let Some((yo, _)) = self.of_yo(id)
            && let Some(record) = yo.reader.lookup(id)?
        {
            return Ok(Some(record));
        }
        self.lookup_old(id)
    }
    pub fn node_addresses(&self, id: &str) -> Result<Option<Vec<String>>> {
        if let Some((yo, id)) = self.of_yo(id)
            && let Some(names) = yo.store.addresses(id)
        {
            return Ok(Some(names));
        }
        self.node_addresses_old(id)
    }
    pub fn copy_status(&self, id: &str, deleted: Option<i64>) -> Result<Option<CopyAck>> {
        if let Some((yo, _)) = self.of_yo(id)
            && let Some(ack) = yo.store.copy_status(id, deleted)
        {
            return Ok(Some(ack));
        }
        self.copy_status_old(id, deleted)
    }

    pub fn batch(
        &self,
        after: impl Into<Cursor>,
        limit: usize,
        lane: Option<Lane>,
    ) -> Result<Vec<(i64, Record)>> {
        self.batch_page(after, limit, lane).map(|(rows, _)| rows)
    }
    /// A page of one store: of `stray.db` while that has rows.
    pub fn batch_page(
        &self,
        after: impl Into<Cursor>,
        limit: usize,
        lane: Option<Lane>,
    ) -> Result<(Vec<(i64, Record)>, bool)> {
        let after = after.into();
        let (rows, more) = self.batch_page_old(after.old, limit, lane)?;
        match &self.yo {
            Some(yo) if rows.is_empty() => yo.reader.batch_page(after.yo, limit, lane),
            Some(_) => Ok((rows, true)),
            None => Ok((rows, more)),
        }
    }
    pub fn placements(
        &self,
        after: impl Into<Cursor>,
        through: impl Into<Cursor>,
        limit: usize,
    ) -> Result<Vec<Placed>> {
        let (after, through) = (after.into(), through.into());
        let rows = self.placements_old(after.old, through.old, limit)?;
        Ok(match &self.yo {
            Some(yo) if rows.is_empty() => yo.store.placements(after.yo, through.yo, limit),
            _ => rows,
        })
    }
    pub fn left_over(&self, after: impl Into<Cursor>, limit: usize) -> Result<Vec<(i64, Record)>> {
        let after = after.into();
        let rows = self.left_over_old(after.old, limit)?;
        match &self.yo {
            Some(yo) if rows.is_empty() => yo.reader.left_over(after.yo, limit),
            _ => Ok(rows),
        }
    }
    pub fn pending_slots(&self, slots: &[i64], lane: Lane) -> Result<Vec<(i64, Record)>> {
        let (old, ours) = split(slots);
        let mut rows = self.pending_slots_old(&old, lane)?;
        if let Some(yo) = &self.yo {
            rows.extend(yo.reader.pending_slots(&ours, lane)?);
        }
        Ok(rows)
    }
    /// The end of both stores.
    pub fn last(&self) -> Result<Cursor> {
        Ok(Cursor {
            old: self.last_slot()?,
            yo: self.yo.as_ref().map_or(0, |yo| yo.store.last_slot()),
        })
    }
    /// Where the readers of a lane begin again: the lowest slots put into it again since the last time.
    pub fn take_dirty(&self, lane: Lane) -> Cursor {
        use std::sync::atomic::Ordering::Relaxed;
        let take = |dirty: &[std::sync::atomic::AtomicI64; 2]| {
            dirty[lane as usize].swap(i64::MAX, Relaxed) - 1
        };
        Cursor {
            old: take(&self.dirty),
            yo: self
                .yo
                .as_ref()
                .map_or(i64::MAX, |yo| take(yo.store.dirty())),
        }
    }

    pub fn queue_slots(&mut self, slots: &[i64]) -> Result<()> {
        let (old, ours) = split(slots);
        if let Some(yo) = &self.yo
            && !ours.is_empty()
        {
            yo.store.queue_slots(&ours)?;
        }
        if old.is_empty() {
            return Ok(());
        }
        self.queue_slots_old(&old)
    }
    pub fn queue_repair(
        &mut self,
        peer: Option<u64>,
        after: impl Into<Cursor>,
        through: impl Into<Cursor>,
        limit: usize,
        delta: &RepairDelta<'_>,
        audit: bool,
    ) -> Result<Option<i64>> {
        let (after, through) = (after.into(), through.into());
        if after.old < through.old {
            let last = self.queue_repair_old(peer, after.old, through.old, limit, delta, audit)?;
            if last.is_some() {
                return Ok(last);
            }
        }
        let Some(yo) = self.yo.as_ref().filter(|_| after.yo < through.yo) else {
            return Ok(None);
        };
        let last = yo
            .store
            .queue_repair(peer, after.yo, through.yo, limit, delta, audit)?;
        if let Some(slot) = last {
            // After the work itself: one that lags costs another check.
            self.db
                .prepare_cached("INSERT OR REPLACE INTO __murm_sweep SELECT 2,x'',0,?1 WHERE EXISTS(SELECT 1 FROM __murm_sweep WHERE id=1)")
                .and_then(|mut s| s.execute([slot]))
                .map_err(err)?;
        }
        Ok(last)
    }
    /// Which scan of the saved sweep, and how far.
    pub fn sweep_at(&self) -> Result<(usize, Cursor)> {
        let (scan, old) = self.sweep_cursor()?;
        let yo = self
            .db
            .query_row("SELECT slot FROM __murm_sweep WHERE id=2", [], |r| r.get(0))
            .optional()
            .map_err(err)?
            .unwrap_or(0);
        Ok((scan, Cursor { old, yo }))
    }
    pub fn complete_parity(
        &self,
        lane: Lane,
        records: impl Iterator<Item = ParityCompletion>,
    ) -> Result<()> {
        let Some(yo) = &self.yo else {
            return self.complete_parity_old(lane, records);
        };
        let (old, ours): (Vec<_>, Vec<_>) = records.partition(|c| c.slot <= YO_SLOTS);
        // Each for itself: what is stale in one store holds up nothing in the other.
        let done = yo.store.complete_parity(lane, ours.into_iter());
        if !old.is_empty() {
            self.complete_parity_old(lane, old.into_iter())?;
        }
        done
    }
    pub fn wake_homes(&self, ready: impl Fn(u64) -> bool, limit: usize) -> Result<usize> {
        let n = self.wake_homes_old(&ready, limit)?;
        match &self.yo {
            Some(yo) if n == 0 => yo.store.wake_homes(ready, limit),
            _ => Ok(n),
        }
    }
    pub fn clear_copy_work(&self) -> Result<()> {
        if let Some(yo) = &self.yo {
            yo.store.clear_copy_work()?;
        }
        self.clear_copy_work_old()
    }
    /// These members got out of reach: up to which slot of `stray.db` rows may wait for them. For `yo.db` it is noted
    /// there (`yo_grace`): a version before it would take a slot of it for one of `stray.db`.
    pub fn begin_grace(&self, peers: &[u64]) -> Result<i64> {
        if let Some(yo) = &self.yo {
            yo.store.set_grace(peers)?;
        }
        self.last_slot()
    }
    pub fn yo_grace(&self) -> BTreeMap<u64, i64> {
        self.yo
            .as_ref()
            .map_or_else(Default::default, |yo| yo.store.grace())
    }
    #[cfg(test)]
    pub fn spread_len(&self) -> Result<u64> {
        Ok(self.spread_len_old()? + self.yo.as_ref().map_or(0, |yo| yo.store.waiting()))
    }

    pub(super) fn discard_version(
        &mut self,
        id: &str,
        deleted: Option<i64>,
        release: bool,
        expected: Option<(i64, Lane, Option<Vec<u64>>)>,
    ) -> Result<()> {
        #[cfg(test)]
        testing::trace(&self.dir, id, || {
            format!(
                "let go of the copy (deleted {deleted:?}, released {release}, only as {expected:?})"
            )
        });
        // While this node hands over, its application's release is noted first, whatever holds the copy back: the
        // handover counts it (a row every member released is done everywhere).
        if release && self.draining {
            self.db
                .execute(
                    "INSERT OR IGNORE INTO __murm_release_wanted VALUES(?)",
                    [id],
                )
                .map_err(err)?;
        }
        let Some((yo, own)) = self.of_yo(id) else {
            return self.discard_old(id, deleted, release, expected);
        };
        if yo.store.halfway(own) {
            yo.store.arrive(self)?;
        }
        if !yo.store.knows(own) {
            // A deletion that comes back with a power cut would end a row that `yo.db` took since, here and with all its
            // other holders.
            let last = deleted.is_some() && yo.store.on();
            return yo.store.let_go_there(own, || {
                self.synced(last)?;
                let done = self.discard_old(id, deleted, release, expected);
                self.synced(false)?;
                done?;
                Ok(append::Stray::there(self, own)? == There::Nothing)
            });
        }
        if release {
            yo.store.may_release(own, self.draining)?;
            // There before it is gone here: a start lets go of what is released (`open_yo`).
            self.synced(true)?;
            let noted = self
                .db
                .execute("INSERT OR IGNORE INTO __murm_released VALUES(?)", [id]);
            self.synced(false)?;
            noted.map_err(err)?;
            yo.at("noted as released");
        }
        let expected = expected
            .as_ref()
            .map(|(slot, lane, known)| (*slot, *lane, known));
        if yo
            .store
            .discard(own, deleted, expected, &mut |s| yo.at(s))?
            && deleted.is_none()
        {
            self.events
                .send(deletion(append::table_name(), &append::name(own)));
        }
        Ok(())
    }

    /// Handing over to the mesh: what is done (up to there in each store) and how many rows nobody could take.
    pub fn handover_at(&self) -> Result<(Cursor, u64)> {
        let (old, failed) = self.handover()?;
        let yo = self.yo.as_ref().map_or(0, |yo| yo.store.handover().0);
        Ok((Cursor { old, yo }, failed))
    }
    /// Done up to `at`, except the rows at `left`, which no member keeps yet. `failed` counts for both stores.
    pub fn set_handover(&self, at: impl Into<Cursor>, failed: u64, left: &[i64]) -> Result<()> {
        let at = at.into();
        let (old, ours) = split(left);
        if let Some(yo) = &self.yo
            && (yo.store.handover().0 != at.yo || !ours.is_empty())
        {
            yo.store.set_handover(at.yo, 0, &ours)?;
        }
        self.set_handover_old(at.old, failed, &old)
    }
    pub fn handed(&self, slots: &[i64], failed: u64) -> Result<()> {
        let (old, ours) = split(slots);
        if let Some(yo) = &self.yo
            && !ours.is_empty()
        {
            yo.store.handed(&ours, 0)?;
        }
        self.handed_old(&old, failed)
    }
    pub fn not_handed_over(&self) -> Result<u64> {
        let ours = self.yo.as_ref().map_or(0, |yo| yo.store.not_handed_over());
        Ok(self.not_handed_over_old()? + ours)
    }
    pub fn reset_handover(&self, at: impl Into<Cursor>) -> Result<()> {
        let at = at.into();
        if let Some(yo) = &self.yo {
            yo.store.reset_handover(at.yo)?;
        }
        self.reset_handover_old(at.old)
    }
    /// How far a leave (a drain) handed over in each store.
    pub fn leave_at(&self) -> Result<Cursor> {
        Ok(Cursor {
            old: self.leave_slot()?,
            yo: self.yo.as_ref().map_or(0, |yo| yo.store.leave_slot()),
        })
    }
    /// A leave got to this slot in its store.
    pub fn set_leave(&self, slot: i64) -> Result<()> {
        match &self.yo {
            Some(yo) if slot > YO_SLOTS => yo.store.set_leave(slot),
            _ => self.set_leave_old(slot),
        }
    }
    pub fn clear_leave(&self) -> Result<()> {
        if let Some(yo) = &self.yo {
            yo.store.set_leave(0)?;
        }
        self.clear_leave_old()
    }
    pub fn left_to_drain(&self) -> Result<u64> {
        let ours = self.yo.as_ref().map_or(0, |yo| yo.store.left_to_drain());
        Ok(self.left_to_drain_old()? + ours)
    }

    /// Whether deletions of `stray.db` have to stay for now: `yo.db` still says of some rows that they went there, and
    /// a start would give one again of which nothing is left.
    pub(super) fn keeps_tombs(&self) -> bool {
        self.yo.as_ref().is_some_and(|yo| {
            yo.store.unsettled() || (!yo.store.on() && !yo.store.void() && !yo.store.is_empty())
        })
    }
    /// The deletions of `yo.db` that may go now that every copy was seen: made before this. The times there stay as
    /// they were when a clock jumps. So one that jumped after a deletion makes it look older than it is, and that much
    /// longer everything up to then waits.
    pub(super) fn yo_cutoff(&self, cutoff: i64) -> Result<i64> {
        let (mut before, mut jumped) = (cutoff, 0);
        for (at, jump) in self.clock_jumps()? {
            jumped += jump;
            if cutoff - jumped < at {
                before = before.min(cutoff - jumped);
            }
        }
        Ok(before)
    }
    /// One step of the expiry `expire` began. True while there is more.
    pub fn expire_more(&mut self) -> Result<bool> {
        let (Some(yo), Some(before)) = (&self.yo, self.yo_expires) else {
            return Ok(false);
        };
        let (_, more) = yo
            .store
            .expire(before, self.draining, STEP, &mut |s| yo.at(s))?;
        if !more {
            self.yo_expires = None;
        }
        Ok(more)
    }
}
/// What becomes of a write.
enum Way {
    Here(Op),
    There,
    /// After a commit of those before it.
    Later,
    Told(Result<CopyAck>),
}

#[cfg(test)]
#[path = "both_tests.rs"]
mod tests;
