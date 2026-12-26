//! `Target` over both stores: `stray.db`, and `append.db` (`append::Store`) for the one table that may lie there
//! (`Config::append_store`). One writer decides for both in one order: a deletion in `append.db` counts before a row in
//! `stray.db`, and that before a row in `append.db`.
//!
//! New rows of `stray.db` lie behind any slot of `append.db`. So whoever goes through the rows keeps a place for each
//! store (`Cursor`): with one, he would pass over them.
use super::*;
use crate::append::{
    self, APPEND_SLOTS, Debt, Done, Op, Place, Stand, Store, There, Tomb, Waiting,
};
use crate::{AppendStore, Value, refused};
use std::{collections::BTreeSet, path::Path};

/// So many go back to `stray.db` with one step, and so many move within `append.db`.
const STEP: usize = 64;

/// How far each store was gone through.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub old: i64,
    /// A slot of `append.db` (`APPEND_SLOTS`), or anything lower for its beginning.
    pub append: i64,
}
/// Every slot up to this one.
impl From<i64> for Cursor {
    fn from(slot: i64) -> Self {
        Self {
            old: slot,
            append: slot,
        }
    }
}
impl Cursor {
    pub fn pass(&mut self, slot: i64) {
        *(if slot > APPEND_SLOTS {
            &mut self.append
        } else {
            &mut self.old
        }) = slot;
    }
    /// Whether rows up to `through` may be left.
    pub fn before(&self, through: &Self) -> bool {
        self.old < through.old || self.append < through.append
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

/// Slots of `stray.db`, and those of `append.db`.
fn split(slots: &[i64]) -> (Vec<i64>, Vec<i64>) {
    slots.iter().partition(|slot| **slot <= APPEND_SLOTS)
}

/// The columns of the table as `append.db` keeps them.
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
/// The record as `append.db` takes it. None: not one that comes back from there as it was.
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
        return Some(Op::Put(Waiting {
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
    Some(Op::Put(Waiting {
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
/// A row of `append.db` as `stray.db` takes it.
pub(crate) fn record(row: &Waiting) -> Record {
    let mut r = empty_record(row.id, Some(&row.place), row.written);
    #[cfg(test)]
    if append::raw::on() {
        r.row.value = String::from_utf8(row.envelope.clone()).unwrap();
        return r;
    }
    r.row.value = serde_json::json!({"from_node":row.place.from,"to_node":row.place.to,"device":append::hex(&row.device),
        "received_at":row.received_at,"envelope":append::b64(&row.envelope)})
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
/// Whether what `append.db` has under the id belongs where this record does.
fn belongs(append: &Both, id: u64, r: &Record) -> bool {
    let names = if r.has_nodes {
        [std::slice::from_ref(&r.addr), &r.aliases].concat()
    } else {
        Vec::new()
    };
    append.store.addresses(id) == Some(names)
}
fn inserted(row: &Waiting) -> RowEvent {
    let text = |s: &str| Value::Text(s.into());
    let id = append::name(row.id);
    let values = [
        text(&id),
        text(&row.place.from),
        text(&row.place.to),
        text(&append::hex(&row.device)),
        Value::Integer(row.received_at),
        text(&append::b64(&row.envelope)),
    ];
    let columns = COLUMNS.map(String::from).into_iter().zip(values).collect();
    #[cfg(test)]
    let columns = if append::raw::on() {
        let value = std::str::from_utf8(&row.envelope).unwrap();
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
    fn put(&self, rows: &[(Waiting, Stand)]) -> Result<()> {
        self.take_back(rows.iter().map(|(row, s)| (record(row), owed(s))).collect())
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
    /// The way of the rows of `message` (`Config::append_store`), before anybody reads or writes: what a crash left in
    /// both stores is settled here.
    pub fn open_append(&mut self, dir: &Path, state: AppendStore) -> Result<()> {
        append::remove_earlier(dir)?;
        let path = dir.join("append.db");
        let mut exists = path.exists();
        if exists && append::is_void(&path)? {
            append::remove(dir, "append.db")?;
            exists = false;
        }
        if !exists {
            // Its slots begin anew.
            self.db
                .execute("DELETE FROM __murm_sweep WHERE id=2", [])
                .map_err(err)?;
            if state != AppendStore::On {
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
                "append.db takes the table {} with the columns {} only",
                append::table_name(),
                COLUMNS.join(", ")
            )));
        }
        // What this file says of an id decides whether `append.db` takes a row of it, and those are synced: what is
        // said is on the disk too, from before this start on (`discard_version`, `expire`).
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
        store.set_on(state == AppendStore::On);
        self.append = Some(Both::new(store)?);
        Ok(())
    }
    /// False: `append.db` is not in use.
    #[cfg(test)]
    pub fn at_step(&self, hook: Option<Hook>) -> bool {
        let append = self
            .append
            .as_ref()
            .filter(|append| append.store.on() || !append.store.void());
        append
            .map(|append| *append.hook.borrow_mut() = hook)
            .is_some()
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
    /// What `AppendStore::Back` does at a start: from here on new rows go to `stray.db`, and `tend` carries the others
    /// there.
    pub fn append_back(&self) {
        if let Some(append) = &self.append {
            append.store.set_on(false);
        }
    }
    pub fn append_store(&self) -> Option<&Store> {
        self.append.as_ref().map(|append| &append.store)
    }
    /// `append.db` and the id there, if the id may be its own.
    fn appended(&self, id: &str) -> Option<(&Both, u64)> {
        Some((self.append.as_ref()?, append::own(id)?))
    }
    /// Every record gets into `stray.db` past this (`merge`): none whose id is decided in `append.db`, or it were in
    /// both. But for what `append.db` gives back.
    pub(super) fn not_appended(&self, id: &str) -> Result<()> {
        let known = self
            .appended(id)
            .is_some_and(|(append, own)| append.store.knows(own));
        if !known || self.quiet.get() {
            return Ok(());
        }
        debug_assert!(false, "a write for stray.db whose id append.db has: {id:?}");
        Err(err("this row belongs to append.db"))
    }
    /// The times of the jumps `note_members` saw, and how far.
    fn clock_jumps(&self) -> Result<Vec<(i64, i64)>> {
        self.db
            .prepare_cached("SELECT at,jump FROM __murm_clock_jump ORDER BY at DESC")
            .and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
            .map_err(err)
    }
    /// What `append.db` gives back, on the disk when this returns. No change of the table: no event.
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
        let Some(append) = &self.append else {
            return self.write_old(batch, next);
        };
        let own = |w: &Write| append::own(&w.record.row.id).is_some();
        if !batch.iter().any(own) {
            // It takes along what comes meanwhile, up to the first that may be one of `append.db`.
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
            batch = self.write_part(append, batch);
        }
    }
    /// As much of a batch as one commit in each store can take in its order. The rest is given back.
    fn write_part(&self, append: &Both, batch: Vec<Write>) -> Vec<Write> {
        let subscriptions = self.events.writing();
        // An id that goes to `stray.db` now: what comes after it in this batch goes the same way.
        let (mut pinned, mut taken) = (BTreeSet::new(), BTreeSet::new());
        let (mut ops, mut here, mut there) = (Vec::new(), Vec::new(), Vec::new());
        let mut batch = batch.into_iter().enumerate();
        let mut rest = Vec::new();
        while let Some((n, write)) = batch.next() {
            match self.way(append, &write, &mut pinned, &taken) {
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
                    self.trace_write("append.db", &write, &answer);
                    drop(write.reply.send(answer));
                }
            }
        }
        match append
            .store
            .commit_owing(&ops, |id| append::Stray::there(self, id))
        {
            Ok(done) => {
                append.at("written here");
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
                    self.trace_write("append.db", &write, &answer);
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
            append.at("written there");
        }
        rest
    }
    /// `pinned`: ids that go to `stray.db` with this commit; `taken`: those that go to `append.db`.
    fn way(
        &self,
        append: &Both,
        write: &Write,
        pinned: &mut BTreeSet<u64>,
        taken: &BTreeSet<u64>,
    ) -> Way {
        let r = &write.record;
        let Some(id) = append::own(&r.row.id).filter(|id| !pinned.contains(id)) else {
            return Way::There;
        };
        if append.store.halfway(id)
            && let Err(e) = append.store.arrive(self)
        {
            return Way::Told(Err(e));
        }
        let known = append.store.knows(id);
        if !known && !append.store.on() {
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
            None if !append.store.gone(id) || r.deleted.is_some() || !belongs(append, id, r) => {
                Way::Told(Err(conflict("immutable row ID conflict")))
            }
            None if write.parity => Way::Told(Err(err("row ID already deleted"))),
            // Deleted here, and it stays so: only what this write owes is noted.
            None => match place(r, String::new(), String::new()) {
                Some(place) => Way::Here(Op::Put(Waiting {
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
    /// One step of what `append.db` needs beside the writes: "done" that waited long enough, room, and with `Back` the
    /// way of its rows to `stray.db`. True while there is more. Of the one writer, between its batches.
    pub fn tend(&self) -> bool {
        let Some(append) = &self.append else {
            return false;
        };
        let step = self.tend_step(append);
        let mut told = append.told.borrow_mut();
        match step {
            Ok(more) => {
                told.clear();
                more
            }
            Err(e) => {
                if *told != e.to_string() {
                    *told = e.to_string();
                    tracing::error!(%e, "append.db: tried again");
                }
                false
            }
        }
    }
    fn tend_step(&self, append: &Both) -> Result<bool> {
        let late = append.store.flush(false)?;
        if append.store.sweep(STEP, &mut |s| append.at(s))? || late {
            return Ok(true);
        }
        // Who goes through the rows now would miss one that goes from one store to the other behind them.
        if append.store.on()
            || append.store.void()
            || self.draining
            || self.pending_sweep()?.is_some()
        {
            return Ok(false);
        }
        let step = append.store.withdraw(self, STEP, &mut |s| append.at(s));
        append.moved.set(!matches!(step, Ok(false)));
        if step? {
            return Ok(true);
        }
        if append.store.is_empty() {
            append.at("empty");
            append.store.end_for_good()?;
            append.at("void");
            append::lock(append.store.path().parent().expect("in a data dir"), false)?;
            append.store.set_void();
            tracing::info!("append.db is empty: its rows are in stray.db again");
        }
        Ok(false)
    }
    /// Whether rows went to `stray.db` since this was asked: copies they owe wait there now, in either lane.
    pub fn moved(&self) -> bool {
        self.append
            .as_ref()
            .is_some_and(|append| append.moved.take())
    }
    /// What still waits for a commit to go along with, at a stop.
    pub fn flush_append(&self) -> Result<()> {
        while let Some(append) = &self.append
            && append.store.flush(true)?
        {}
        Ok(())
    }

    pub fn lookup(&self, id: &str) -> Result<Option<Record>> {
        // This way round: a row goes from `append.db` to `stray.db` only.
        if let Some((append, _)) = self.appended(id)
            && let Some(record) = append.reader.lookup(id)?
        {
            return Ok(Some(record));
        }
        self.lookup_old(id)
    }
    pub fn node_addresses(&self, id: &str) -> Result<Option<Vec<String>>> {
        if let Some((append, id)) = self.appended(id)
            && let Some(names) = append.store.addresses(id)
        {
            return Ok(Some(names));
        }
        self.node_addresses_old(id)
    }
    pub fn copy_status(&self, id: &str, deleted: Option<i64>) -> Result<Option<CopyAck>> {
        if let Some((append, _)) = self.appended(id)
            && let Some(ack) = append.store.copy_status(id, deleted)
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
        match &self.append {
            Some(append) if rows.is_empty() => append.reader.batch_page(after.append, limit, lane),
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
        Ok(match &self.append {
            Some(append) if rows.is_empty() => {
                append.store.placements(after.append, through.append, limit)
            }
            _ => rows,
        })
    }
    pub fn left_over(&self, after: impl Into<Cursor>, limit: usize) -> Result<Vec<(i64, Record)>> {
        let after = after.into();
        let rows = self.left_over_old(after.old, limit)?;
        match &self.append {
            Some(append) if rows.is_empty() => append.reader.left_over(after.append, limit),
            _ => Ok(rows),
        }
    }
    pub fn pending_slots(&self, slots: &[i64], lane: Lane) -> Result<Vec<(i64, Record)>> {
        let (old, ours) = split(slots);
        let mut rows = self.pending_slots_old(&old, lane)?;
        if let Some(append) = &self.append {
            rows.extend(append.reader.pending_slots(&ours, lane)?);
        }
        Ok(rows)
    }
    /// The end of both stores.
    pub fn last(&self) -> Result<Cursor> {
        Ok(Cursor {
            old: self.last_slot()?,
            append: self
                .append
                .as_ref()
                .map_or(0, |append| append.store.last_slot()),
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
            append: self
                .append
                .as_ref()
                .map_or(i64::MAX, |append| take(append.store.dirty())),
        }
    }

    pub fn queue_slots(&mut self, slots: &[i64]) -> Result<()> {
        let (old, ours) = split(slots);
        if let Some(append) = &self.append
            && !ours.is_empty()
        {
            append.store.queue_slots(&ours)?;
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
        let Some(append) = self
            .append
            .as_ref()
            .filter(|_| after.append < through.append)
        else {
            return Ok(None);
        };
        let last =
            append
                .store
                .queue_repair(peer, after.append, through.append, limit, delta, audit)?;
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
        let append = self
            .db
            .query_row("SELECT slot FROM __murm_sweep WHERE id=2", [], |r| r.get(0))
            .optional()
            .map_err(err)?
            .unwrap_or(0);
        Ok((scan, Cursor { old, append }))
    }
    pub fn complete_parity(
        &self,
        lane: Lane,
        records: impl Iterator<Item = ParityCompletion>,
    ) -> Result<()> {
        let Some(append) = &self.append else {
            return self.complete_parity_old(lane, records);
        };
        let (old, ours): (Vec<_>, Vec<_>) = records.partition(|c| c.slot <= APPEND_SLOTS);
        // Each for itself: what is stale in one store holds up nothing in the other.
        let done = append.store.complete_parity(lane, ours.into_iter());
        if !old.is_empty() {
            self.complete_parity_old(lane, old.into_iter())?;
        }
        done
    }
    pub fn wake_homes(&self, ready: impl Fn(u64) -> bool, limit: usize) -> Result<usize> {
        let n = self.wake_homes_old(&ready, limit)?;
        match &self.append {
            Some(append) if n == 0 => append.store.wake_homes(ready, limit),
            _ => Ok(n),
        }
    }
    pub fn clear_copy_work(&self) -> Result<()> {
        if let Some(append) = &self.append {
            append.store.clear_copy_work()?;
        }
        self.clear_copy_work_old()
    }
    /// These members got out of reach: up to which slot of `stray.db` rows may wait for them. For `append.db` it is
    /// noted there (`append_grace`): a version before it would take a slot of it for one of `stray.db`.
    pub fn begin_grace(&self, peers: &[u64]) -> Result<i64> {
        if let Some(append) = &self.append {
            append.store.set_grace(peers)?;
        }
        self.last_slot()
    }
    pub fn append_grace(&self) -> BTreeMap<u64, i64> {
        self.append
            .as_ref()
            .map_or_else(Default::default, |append| append.store.grace())
    }
    #[cfg(test)]
    pub fn spread_len(&self) -> Result<u64> {
        Ok(self.spread_len_old()?
            + self
                .append
                .as_ref()
                .map_or(0, |append| append.store.waiting()))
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
        let Some((append, own)) = self.appended(id) else {
            return self.discard_old(id, deleted, release, expected);
        };
        if append.store.halfway(own) {
            append.store.arrive(self)?;
        }
        if !append.store.knows(own) {
            // A deletion that comes back with a power cut would end a row that `append.db` took since, here and with
            // all its other holders.
            let last = deleted.is_some() && append.store.on();
            return append.store.let_go_there(own, || {
                self.synced(last)?;
                let done = self.discard_old(id, deleted, release, expected);
                self.synced(false)?;
                done?;
                Ok(append::Stray::there(self, own)? == There::Nothing)
            });
        }
        if release {
            append.store.may_release(own, self.draining)?;
            // There before it is gone here: a start lets go of what is released (`open_append`).
            self.synced(true)?;
            let noted = self
                .db
                .execute("INSERT OR IGNORE INTO __murm_released VALUES(?)", [id]);
            self.synced(false)?;
            noted.map_err(err)?;
            append.at("noted as released");
        }
        let expected = expected
            .as_ref()
            .map(|(slot, lane, known)| (*slot, *lane, known));
        if append
            .store
            .discard(own, deleted, expected, &mut |s| append.at(s))?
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
        let append = self
            .append
            .as_ref()
            .map_or(0, |append| append.store.handover().0);
        Ok((Cursor { old, append }, failed))
    }
    /// Done up to `at`, except the rows at `left`, which no member keeps yet. `failed` counts for both stores.
    pub fn set_handover(&self, at: impl Into<Cursor>, failed: u64, left: &[i64]) -> Result<()> {
        let at = at.into();
        let (old, ours) = split(left);
        if let Some(append) = &self.append
            && (append.store.handover().0 != at.append || !ours.is_empty())
        {
            append.store.set_handover(at.append, 0, &ours)?;
        }
        self.set_handover_old(at.old, failed, &old)
    }
    pub fn handed(&self, slots: &[i64], failed: u64) -> Result<()> {
        let (old, ours) = split(slots);
        if let Some(append) = &self.append
            && !ours.is_empty()
        {
            append.store.handed(&ours, 0)?;
        }
        self.handed_old(&old, failed)
    }
    pub fn not_handed_over(&self) -> Result<u64> {
        let ours = self
            .append
            .as_ref()
            .map_or(0, |append| append.store.not_handed_over());
        Ok(self.not_handed_over_old()? + ours)
    }
    pub fn reset_handover(&self, at: impl Into<Cursor>) -> Result<()> {
        let at = at.into();
        if let Some(append) = &self.append {
            append.store.reset_handover(at.append)?;
        }
        self.reset_handover_old(at.old)
    }
    /// How far a leave (a drain) handed over in each store.
    pub fn leave_at(&self) -> Result<Cursor> {
        Ok(Cursor {
            old: self.leave_slot()?,
            append: self
                .append
                .as_ref()
                .map_or(0, |append| append.store.leave_slot()),
        })
    }
    /// A leave got to this slot in its store.
    pub fn set_leave(&self, slot: i64) -> Result<()> {
        match &self.append {
            Some(append) if slot > APPEND_SLOTS => append.store.set_leave(slot),
            _ => self.set_leave_old(slot),
        }
    }
    pub fn clear_leave(&self) -> Result<()> {
        if let Some(append) = &self.append {
            append.store.set_leave(0)?;
        }
        self.clear_leave_old()
    }
    pub fn left_to_drain(&self) -> Result<u64> {
        let ours = self
            .append
            .as_ref()
            .map_or(0, |append| append.store.left_to_drain());
        Ok(self.left_to_drain_old()? + ours)
    }

    /// Whether deletions of `stray.db` have to stay for now: `append.db` still says of some rows that they went there,
    /// and a start would give one again of which nothing is left.
    pub(super) fn keeps_tombs(&self) -> bool {
        self.append.as_ref().is_some_and(|append| {
            append.store.unsettled()
                || (!append.store.on() && !append.store.void() && !append.store.is_empty())
        })
    }
    /// The deletions of `append.db` that may go now that every copy was seen: made before this. The times there stay as
    /// they were when a clock jumps. So one that jumped after a deletion makes it look older than it is, and that much
    /// longer everything up to then waits.
    pub(super) fn append_cutoff(&self, cutoff: i64) -> Result<i64> {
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
        let (Some(append), Some(before)) = (&self.append, self.append_expires) else {
            return Ok(false);
        };
        let (_, more) = append
            .store
            .expire(before, self.draining, STEP, &mut |s| append.at(s))?;
        if !more {
            self.append_expires = None;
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
