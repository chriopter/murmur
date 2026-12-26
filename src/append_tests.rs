use super::{old::*, *};
use crate::stray::{Lane, ParityCompletion, Record};
use std::{cell::RefCell, collections::BTreeMap, fs};

fn expire_all(store: &Store, before: i64) -> usize {
    let mut n = 0;
    loop {
        let (went, more) = store.expire(before, false, 10, &mut |_| ()).unwrap();
        n += went;
        if !more {
            return n;
        }
    }
}
struct Rnd(u64);
impl Rnd {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
fn waiting(rnd: &mut Rnd, id: u64) -> Waiting {
    let mut device = [0; 16];
    device[0] = rnd.below(8) as u8;
    let to = ["fra", "nrt"][rnd.below(2) as usize];
    let place = Place {
        from: "ord".into(),
        to: to.into(),
        addr: "message\x001".into(),
        aliases: vec![format!("message\0{to}")],
    };
    let envelope = (0..1 + rnd.below(900)).map(|_| rnd.next() as u8).collect();
    Waiting {
        id,
        device,
        place,
        received_at: 1_700_000_000_000 + rnd.below(1_000_000) as i64,
        written: id as i64,
        envelope,
    }
}
type Rows = Vec<(String, String, String, String, i64, String, String)>;
fn seen(db: &Connection, sql: &str) -> Rows {
    let mut s = db
        .prepare_cached(&format!(
            "SELECT id,from_node,to_node,device,received_at,envelope,start FROM {sql}"
        ))
        .unwrap();
    let row = |r: &rusqlite::Row| {
        Ok((
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
        ))
    };
    s.query_map([], row)
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}
fn told(y: &Waiting) -> (String, String, String, String, i64, String, String) {
    let e = b64(&y.envelope);
    (
        y.id.to_string(),
        y.place.from.clone(),
        y.place.to.clone(),
        hex(&y.device),
        y.received_at,
        e.clone(),
        e[..2].into(),
    )
}
fn reader(dir: &Path, store: &Store) -> Connection {
    let db = Connection::open(dir.join("stray.db")).unwrap();
    store.attach(&db, &dir.join("stray.db")).unwrap();
    db
}
/// The files as they are now: what a crash leaves.
fn copy(from: &Path, to: &Path, name: &str) {
    for end in ["", "-wal"] {
        let file = format!("{name}{end}");
        if from.join(&file).exists() {
            fs::copy(from.join(&file), to.join(&file)).unwrap();
        }
    }
}
/// Neither lost nor twice, nor back after its deletion, by every way SQL asks.
fn holds(db: &Connection, live: &BTreeMap<u64, Waiting>, what: &str) {
    let mut wanted: Rows = live.values().map(told).collect();
    wanted.sort();
    assert_eq!(seen(db, "message ORDER BY id"), wanted, "{what}");
    let before = 1_700_000_500_000;
    let old: Rows = wanted.iter().filter(|r| r.4 < before).cloned().collect();
    assert_eq!(
        seen(
            db,
            &format!("message WHERE received_at<{before} ORDER BY id")
        ),
        old,
        "{what}"
    );
    for d in 0..8u8 {
        let mut device = [0; 16];
        device[0] = d;
        let device = hex(&device);
        let of: Rows = wanted.iter().filter(|r| r.3 == device).cloned().collect();
        assert_eq!(
            seen(db, &format!("message WHERE device='{device}' ORDER BY id")),
            of,
            "{what}"
        );
        let least: Option<String> = db
            .query_row(
                "SELECT min(id) FROM message WHERE device=?",
                [&device],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(least, of.first().map(|r| r.0.clone()), "{what}");
        if let Some(middle) = of.get(of.len() / 2) {
            let later = seen(
                db,
                &format!(
                    "message WHERE device='{device}' AND id>'{}' ORDER BY id",
                    middle.0
                ),
            );
            assert_eq!(later, of[of.len() / 2 + 1..], "{what}");
            let one = seen(db, &format!("message WHERE id='{}'", middle.0));
            assert_eq!(one, std::slice::from_ref(middle), "{what}");
        }
    }
}

fn some_peers(rnd: &mut Rnd) -> Vec<u64> {
    let n = rnd.below(8);
    [1, 2, 3 << 62]
        .into_iter()
        .enumerate()
        .filter(|(i, _)| n >> i & 1 == 1)
        .map(|(_, p)| p)
        .collect()
}
fn debt(rnd: &mut Rnd) -> Debt {
    Debt {
        parity: rnd.below(3) > 0,
        dependencies: (rnd.below(2) == 0).then(|| (some_peers(rnd), some_peers(rnd))),
    }
}
const LANES: [Lane; 3] = [Lane::Repair, Lane::Fresh, Lane::Parked];
/// One of the operations on what is owed, for some of the records.
fn work(rnd: &mut Rnd, store: &Store) -> &'static str {
    let all = store.placements(0, i64::MAX, usize::MAX);
    let some: Vec<i64> = all
        .iter()
        .map(|p| p.slot)
        .filter(|_| rnd.below(3) == 0)
        .collect();
    match rnd.below(12) {
        0..6 => {
            let lane = LANES[rnd.below(3) as usize];
            let parked = rnd.below(5) == 0;
            let records = all
                .iter()
                .filter(|p| p.lane == Some(lane))
                .map(|p| ParityCompletion {
                    slot: p.slot,
                    deleted: p.record.deleted,
                    known: store.stand(p.slot).unwrap().known,
                    dependencies: some_peers(rnd),
                    missing: if rnd.below(3) == 0 {
                        some_peers(rnd)
                    } else {
                        vec![]
                    },
                    next: parked.then_some(Lane::Parked),
                });
            store.complete_parity(lane, records).unwrap();
            // Alone it stays in memory.
            return if parked { "parked" } else { "done" };
        }
        6 => store.queue_slots(&some).unwrap(),
        7 | 8 => drop(store.wake_homes(|p| p != 1, 4).unwrap()),
        9 => {
            let to = Some(some_peers(rnd));
            let peer = (rnd.below(2) == 0).then_some(2);
            let delta = |slot: i64, _: &str, _: Option<&[String]>, _: &str| {
                (
                    (slot % 2 == 0).then(Vec::new),
                    to.clone().filter(|_| slot % 3 == 0),
                )
            };
            store
                .queue_repair(peer, 0, i64::MAX, 50, &delta, false)
                .unwrap();
        }
        10 => drop(store.flush(true).unwrap()),
        _ => store.clear_copy_work().unwrap(),
    }
    "written"
}
/// `stray.db` has the id: deleted there, and what is noted of its copies stays.
fn gone_there(old: &Old, id: u64, at: i64) {
    old.0.synced(true).unwrap();
    old.write(vec![old.tomb(&(id, at).into())]).unwrap();
    old.0.synced(false).unwrap();
}
/// For each id what the disk may say of it: as of its last commit, then each "done" since.
type Owed = BTreeMap<u64, Vec<Stand>>;
fn slot_of(store: &Store, id: u64) -> Option<i64> {
    let index = store.shared.index.read().unwrap();
    let seq = index.gone.get(&id).copied().or_else(|| {
        let row = index.lives(id).filter(|(_, e)| e.here());
        row.map(|(seq, _)| seq)
    });
    seq.map(|seq| APPEND_SLOTS + seq as i64)
}
/// Each debt is there, wherever its record lives. In `stray.db` it may ask for more than was owed, never for less.
fn owes(old: &Old, store: &Store, owed: &Owed, but: Option<u64>, what: &str) {
    let there: BTreeMap<u64, crate::stray::Placed> = old
        .0
        .placements(0, i64::MAX, usize::MAX >> 1)
        .unwrap()
        .into_iter()
        .map(|p| (p.record.id().parse().unwrap(), p))
        .collect();
    for (id, may) in owed.iter().filter(|(id, _)| Some(**id) != but) {
        if let Some(p) = there.get(id) {
            let fits = p.lane.is_some()
                || may.iter().any(|s| {
                    s.lane.is_none()
                        && s.due.iter().all(|peer| p.due.contains(peer))
                        && s.dependencies
                            .iter()
                            .all(|peer| p.dependencies.contains(peer))
                });
            assert!(
                fits,
                "{what}: {id} in stray.db {:?} {:?} {may:?}",
                p.due, p.dependencies
            );
            continue;
        }
        let slot = slot_of(store, *id).unwrap_or_else(|| panic!("{what}: {id} is nowhere"));
        let now = store.stand(slot).unwrap();
        assert!(
            may.contains(&now),
            "{what}: {id} has {now:?}, not one of {may:?}"
        );
        // As its lanes and waiting holders say.
        let index = store.shared.index.read().unwrap();
        let seq = (slot - APPEND_SLOTS) as u64;
        for (n, lane) in index.lanes.iter().enumerate() {
            assert_eq!(lane.contains(&seq), now.lane == Some(n as u8), "{what}");
        }
        for (peer, slots) in &index.due {
            assert_eq!(
                slots.contains(&seq),
                now.due.contains(&(*peer as u64)),
                "{what}"
            );
        }
    }
}

/// Random work; at every step between two commits the files are copied, `stray.db` and `append.db` as of each step
/// since the last sync of either in every pairing the disk can leave, and a start on them has to find each Waiting
/// once, and all that is owed for it.
#[test]
fn a_crash_at_any_step_neither_loses_nor_repeats_nor_revives() {
    let seeds = std::env::var("MURM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12u64);
    let mut images = 0;
    let mut steps = BTreeMap::<&str, u64>::new();
    for seed in 1..=seeds {
        let mut rnd = Rnd(seed * 7_919 + 1);
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("live");
        fs::create_dir(&dir).unwrap();
        let old = Old::open(&dir);
        let store = Store::open(&dir.join("append.db")).unwrap();
        let db = reader(&dir, &store);
        let mut live = BTreeMap::<u64, Waiting>::new();
        let mut deleted = BTreeSet::<u64>::new();
        let mut known = BTreeMap::<u64, Waiting>::new();
        let mut owed = Owed::new();
        let mut back = false;
        for round in 0..60u64 {
            let crash = |step: &'static str| {
                let at = tempfile::tempdir_in(root.path()).unwrap();
                copy(&dir, at.path(), "stray.db");
                copy(&dir, at.path(), "append.db");
                (step, at)
            };
            let taken = RefCell::new(Vec::new());
            let mut step = |name: &'static str| {
                taken.borrow_mut().push(crash(name));
                holds(
                    &db,
                    &live,
                    &format!("seed {seed} round {round} running, {name}"),
                );
            };
            let mut lately = false;
            let before = owed.clone();
            match rnd.below(18) {
                10..16 => lately = work(&mut rnd, &store) == "done",
                16 | 17 => loop {
                    let (_, more) = store
                        .expire(1_800_000_000, false, 1 + rnd.below(4) as usize, &mut step)
                        .unwrap();
                    if !more {
                        break;
                    }
                },
                0..4 => {
                    let mut ops = Vec::new();
                    for n in 0..1 + rnd.below(6) {
                        // Ids of two lengths; now and then one of before, dead or alive.
                        let old = live
                            .keys()
                            .chain(&deleted)
                            .nth(rnd.below(200) as usize)
                            .copied();
                        let id = if n == 0
                            && let Some(id) = old
                        {
                            id
                        } else {
                            9_900 + round * 7 + n
                        };
                        let y = known
                            .entry(id)
                            .or_insert_with(|| waiting(&mut rnd, id))
                            .clone();
                        ops.push((Op::Put(y), debt(&mut rnd)));
                    }
                    if back {
                        // Off: new ones go to `stray.db`, unless this store knows better.
                        for (op, _) in &ops {
                            let Op::Put(y) = op else { unreachable!() };
                            if !store.gone(y.id)
                                && !deleted.contains(&y.id)
                                && !live.contains_key(&y.id)
                            {
                                old.put(&[(y.clone(), Stand::default())]).unwrap();
                                live.insert(y.id, y.clone());
                            }
                        }
                        continue;
                    }
                    let done = store.commit_owing(&ops, |id| old.there(id)).unwrap();
                    for ((op, _), done) in ops.into_iter().zip(done) {
                        let Op::Put(y) = op else { unreachable!() };
                        // One deleted before it came belongs elsewhere than its deletion: refused as well.
                        assert_eq!(
                            matches!(done, Done::Gone | Done::Conflict),
                            deleted.contains(&y.id) && old.there(y.id).unwrap() != There::Deleted
                        );
                        if !deleted.contains(&y.id) {
                            live.insert(y.id, y);
                        }
                    }
                }
                4..6 => {
                    // Of those that wait, or one that has not come yet.
                    for n in 0..1 + rnd.below(4) {
                        let some = live.keys().nth(rnd.below(20) as usize).copied();
                        let id = some.unwrap_or(20_000 + round * 4 + n);
                        // Half of them old enough to expire.
                        let at = 1_800_000_000 - rnd.below(2) as i64;
                        let op = (Op::Delete(id, at), debt(&mut rnd));
                        let done = store.commit_owing(&[op], |id| old.there(id)).unwrap();
                        if done == [Done::There] {
                            gone_there(&old, id, at);
                        }
                        live.remove(&id);
                        deleted.insert(id);
                    }
                }
                // Half of the seeds stay here: what lies here grows old enough to move and go.
                6 if seed % 2 == 0 => {
                    back = true;
                    store
                        .withdraw(&old, 1 + rnd.below(6) as usize, &mut step)
                        .unwrap();
                }
                6..=8 => {
                    store.close_segment();
                    while store.sweep(3, &mut step).unwrap() {}
                }
                _ => back = rnd.below(2) == 0,
            }
            let what = format!("seed {seed} round {round}");
            holds(&db, &live, &what);
            // What expired is no more; the rest is as it was, but for what the work changed.
            deleted.retain(|id| store.gone(*id) || old.there(*id).unwrap() != There::Nothing);
            owed.retain(|id, _| live.contains_key(id) || deleted.contains(id));
            for id in live.keys().chain(&deleted) {
                let Some(slot) = slot_of(&store, *id) else {
                    continue;
                };
                let now = store.stand(slot).unwrap();
                let may = owed.entry(*id).or_default();
                if lately && may.last().is_some_and(|last| *last != now) {
                    may.push(now);
                } else if may.last() != Some(&now) || store.late() == 0 {
                    *may = vec![now];
                }
            }
            owes(&old, &store, &owed, None, &what);
            let given = store.shared.index.read().unwrap().seq;
            let mut states = taken.into_inner();
            states.push(crash("after"));
            for (step, _) in &states {
                *steps.entry(step).or_default() += 1;
            }
            // Each commit of either is synced, so the states are what a power cut leaves too. A disk that lost the last
            // sync of one of the two: the state before in one with this one in the other.
            for n in 0..states.len() {
                for lost in ["none", "stray.db", "append.db"] {
                    if n == 0 && lost != "none" {
                        continue;
                    }
                    let at = tempfile::tempdir_in(root.path()).unwrap();
                    copy(states[n].1.path(), at.path(), "stray.db");
                    copy(states[n].1.path(), at.path(), "append.db");
                    if lost != "none" {
                        let _ = fs::remove_file(at.path().join(format!("{lost}-wal")));
                        copy(states[n - 1].1.path(), at.path(), lost);
                    }
                    let what = format!(
                        "seed {seed} round {round} crash {} lost {lost}",
                        states[n].0
                    );
                    let (old, store) = (
                        Old::open(at.path()),
                        Store::open(&at.path().join("append.db")).unwrap(),
                    );
                    // A second crash, while the first is settled.
                    let twice = tempfile::tempdir_in(root.path()).unwrap();
                    let mut first = true;
                    store
                        .settle(&old, &mut |_| {
                            if std::mem::take(&mut first) {
                                copy(at.path(), twice.path(), "stray.db");
                                copy(at.path(), twice.path(), "append.db");
                            }
                        })
                        .unwrap();
                    holds(&reader(at.path(), &store), &live, &what);
                    // Between two commits of one piece of work a "done" from before it may not be written yet.
                    let mut owed = owed.clone();
                    if n + 1 < states.len() || lost == "append.db" {
                        for (id, may) in &mut owed {
                            may.extend(before.get(id).into_iter().flatten().cloned());
                        }
                    }
                    owes(&old, &store, &owed, None, &what);
                    if lost != "append.db" {
                        let seq = store.shared.index.read().unwrap().seq;
                        assert_eq!(seq, given, "{what}: a seq is given again");
                    }
                    images += 1;
                    if !first {
                        let (old, store) = (
                            Old::open(twice.path()),
                            Store::open(&twice.path().join("append.db")).unwrap(),
                        );
                        store.settle(&old, &mut |_| ()).unwrap();
                        holds(
                            &reader(twice.path(), &store),
                            &live,
                            &format!("{what}, and again"),
                        );
                        owes(&old, &store, &owed, None, &format!("{what}, and again"));
                        images += 1;
                    }
                    // One deleted now, wherever it lives, stays so after one more start.
                    let mut live = live.clone();
                    let mut deleted = deleted.clone();
                    let mut other = None;
                    if let Some(id) = live
                        .keys()
                        .nth(rnd.below(live.len().max(1) as u64) as usize)
                        .copied()
                    {
                        if store
                            .commit(&[Op::Delete(id, 1_800_000_001)], |id| old.there(id))
                            .unwrap()
                            == [Done::There]
                        {
                            gone_there(&old, id, 1_800_000_001);
                        }
                        other = Some(id);
                        live.remove(&id);
                        deleted.insert(id);
                    }
                    drop((old, store));
                    let (old, store) = (
                        Old::open(at.path()),
                        Store::open(&at.path().join("append.db")).unwrap(),
                    );
                    store.settle(&old, &mut |_| ()).unwrap();
                    holds(
                        &reader(at.path(), &store),
                        &live,
                        &format!("{what}, deleted since"),
                    );
                    owes(
                        &old,
                        &store,
                        &owed,
                        other,
                        &format!("{what}, deleted since"),
                    );
                    // All the way back: then `stray.db` alone has them, and what was deleted stays so.
                    while store.withdraw(&old, 5, &mut |_| ()).unwrap() {}
                    assert!(store.is_empty(), "{what}");
                    owes(&old, &store, &owed, other, &format!("{what}, back"));
                    let alone = Connection::open(at.path().join("stray.db")).unwrap();
                    let ids = |sql: &str| -> BTreeSet<u64> {
                        let mut s = alone.prepare(sql).unwrap();
                        s.query_map([], |r| r.get::<_, String>(0))
                            .unwrap()
                            .map(|id| id.unwrap().trim_start_matches("message\0").parse().unwrap())
                            .collect()
                    };
                    assert_eq!(
                        ids("SELECT id FROM message"),
                        live.keys().copied().collect(),
                        "{what}, back"
                    );
                    let gone = ids("SELECT id FROM records WHERE deleted IS NOT NULL");
                    assert!(gone.is_superset(&deleted), "{what}, deletions back");
                }
            }
        }
    }
    println!("{images} starts after a crash, at {steps:?}");
}

/// Rows come, go, and go back while others read: each statement sees one state of both stores.
#[test]
fn readers_see_each_row_once_while_it_moves() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(5);
    let rows: Vec<Waiting> = (0..400).map(|n| waiting(&mut rnd, 5_000 + n)).collect();
    let ops: Vec<Op> = rows.iter().cloned().map(Op::Put).collect();
    store.commit(&ops, |id| old.there(id)).unwrap();
    let ended = AtomicBool::new(false);
    std::thread::scope(|s| {
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(s.spawn(|| {
                let db = reader(dir.path(), &store);
                let mut n = 0;
                while !ended.load(Relaxed) {
                    let (all, ids): (i64, i64) = db
                        .query_row(
                            "SELECT count(*), count(DISTINCT id) FROM message",
                            [],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .unwrap();
                    assert_eq!((all, ids), (400, 400));
                    let whole = seen(
                        &db,
                        "message WHERE device='03000000000000000000000000000000' ORDER BY id",
                    );
                    let wanted = rows
                        .iter()
                        .filter(|y| y.device[0] == 3)
                        .map(told)
                        .collect::<Rows>();
                    assert_eq!(whole, wanted);
                    n += 1;
                }
                n
            }));
        }
        for n in 0..200 {
            std::thread::sleep(Duration::from_millis(3));
            store.close_segment();
            // Between segments first, then back.
            if n < 100 {
                let id = 100_000 + n;
                store
                    .commit(&[Op::Delete(id, 1)], |id| old.there(id))
                    .unwrap();
                store.sweep(7, &mut |_| ()).unwrap();
            } else {
                store.withdraw(&old, 6, &mut |_| ()).unwrap();
            }
        }
        ended.store(true, Relaxed);
        for r in readers {
            assert!(r.join().unwrap() > 5);
        }
    });
}

/// A deletion goes after its time, and the row it ended does not come back with the next start.
#[test]
fn what_expires_stays_away() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let path = dir.path().join("append.db");
    let store = Store::open(&path).unwrap();
    let mut rnd = Rnd(9);
    let rows: Vec<Waiting> = (0..40).map(|n| waiting(&mut rnd, 100 + n)).collect();
    store
        .commit(
            &rows.iter().cloned().map(Op::Put).collect::<Vec<_>>(),
            |id| old.there(id),
        )
        .unwrap();
    store
        .commit(
            &[
                Op::Delete(105, 10),
                Op::Delete(777, 10),
                Op::Delete(106, 90),
            ],
            |id| old.there(id),
        )
        .unwrap();
    store.close_segment();
    store.sweep(100, &mut |_| ()).unwrap();
    assert_eq!(expire_all(&store, 50), 2);
    drop(store);
    let store = Store::open(&path).unwrap();
    assert!(!store.gone(105) && store.gone(106));
    let live = rows
        .into_iter()
        .filter(|y| y.id != 105 && y.id != 106)
        .map(|y| (y.id, y))
        .collect();
    holds(&reader(dir.path(), &store), &live, "after a start");
}

#[test]
fn the_mark_is_told_from_one_of_a_backup() {
    let dir = tempfile::tempdir().unwrap();
    lock(dir.path(), true).unwrap();
    assert!(locks(dir.path()));
    lock(dir.path(), false).unwrap();
    assert!(!dir.path().join(LOCK).exists());
    fs::write(dir.path().join(LOCK), "an Oy backup snapshot").unwrap();
    lock(dir.path(), false).unwrap();
    assert!(!locks(dir.path()) && dir.path().join(LOCK).exists());
}

/// Not from a crash of one store, but the case nobody may ever see: a row in `stray.db` that this store deleted.
#[test]
fn a_deletion_here_wins_over_a_row_there() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(3);
    let (one, two) = (waiting(&mut rnd, 500), waiting(&mut rnd, 501));
    let none = Stand::default;
    old.put(&[(one.clone(), none()), (two.clone(), none())])
        .unwrap();
    store
        .commit(&[Op::Delete(500, 1_800_000_000)], |_| Ok(There::Nothing))
        .unwrap();
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    assert_eq!(store.settle(&old, &mut |_| ()).unwrap(), 1);
    let live = [(501, two)].into();
    holds(&reader(dir.path(), &store), &live, "settled");
    while store.withdraw(&old, 5, &mut |_| ()).unwrap() {}
    assert_eq!(old.there(500).unwrap(), There::Deleted);
    assert_eq!(
        store.commit(&[Op::Put(one)], |id| old.there(id)).unwrap(),
        [Done::There]
    );
    holds(&reader(dir.path(), &store), &live, "sent again");
}

/// The same work for `Target` and this store, and after each piece the same answers: slots, records, lanes, debts, pages,
/// what expires and what is left to hand over.
#[test]
fn the_store_answers_as_stray_db_does() {
    // In a process of its own: another test sets the clock of this one, and `Target` moves its deletions along.
    const CHILD: &str = "MURM_TEST_COMPARE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let name = "append::tests::the_store_answers_as_stray_db_does";
        let ended = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(ended.success());
        return;
    }
    let seeds = std::env::var("MURM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40u64);
    let mut seen = BTreeMap::<&str, u64>::new();
    for seed in 1..=seeds {
        let mut rnd = Rnd(seed * 104_729 + 5);
        let dir = tempfile::tempdir().unwrap();
        let mut old = Old::open(dir.path());
        let path = dir.path().join("append.db");
        let mut store = Store::open(&path).unwrap();
        let mut reader = store.reader().unwrap();
        let mut known = BTreeMap::<u64, Waiting>::new();
        let now = crate::stray::now();
        let here = |slot: i64| if slot == 0 { 0 } else { slot + APPEND_SLOTS };
        for round in 0..120u64 {
            let what = format!("seed {seed} round {round}");
            let all = old.0.placements(0, i64::MAX, 100_000).unwrap();
            let some: Vec<i64> = all
                .iter()
                .map(|p| p.slot)
                .filter(|_| rnd.below(4) == 0)
                .collect();
            let ours = |slots: &[i64]| slots.iter().map(|s| here(*s)).collect::<Vec<_>>();
            match rnd.below(20) {
                0..7 => {
                    let mut ops = Vec::new();
                    for n in 0..1 + rnd.below(5) {
                        let before = known.keys().nth(rnd.below(60) as usize).copied();
                        let id = before
                            .filter(|_| rnd.below(2) == 0)
                            .unwrap_or(9_900 + round * 7 + n);
                        let fresh = !known.contains_key(&id);
                        let mut y = known
                            .entry(id)
                            .or_insert_with(|| waiting(&mut rnd, id))
                            .clone();
                        if rnd.below(12) == 0 {
                            // One that contradicts.
                            y.envelope.push(1);
                        }
                        let at = now - [10, 90_000, 200_000][rnd.below(3) as usize];
                        let op = match rnd.below(6) {
                            0..3 => Op::Put(y),
                            3 | 4 if !fresh => Op::Delete(id, at),
                            _ => Op::Bury(Tomb {
                                id,
                                at,
                                written: y.written,
                                place: (rnd.below(8) > 0).then_some(y.place),
                            }),
                        };
                        ops.push((op, debt(&mut rnd)));
                    }
                    for (op, debt) in &ops {
                        // One by one there: a tomb is made from the row as it is by then.
                        let record = match op {
                            Op::Put(y) => record(y),
                            Op::Delete(id, at) => old.tomb(&(*id, *at).into()),
                            Op::Bury(t) => buried(t),
                        };
                        let there = old.write_owing(vec![(record, debt.clone())]);
                        let one = if rnd.below(2) == 0 {
                            &store
                        } else {
                            &store.clone()
                        };
                        let done = one
                            .commit_owing(&[(op.clone(), debt.clone())], |_| Ok(There::Nothing))
                            .unwrap()[0];
                        *seen
                            .entry(match done {
                                Done::Conflict => "conflict",
                                Done::Gone => "gone",
                                Done::Deleted => "deleted",
                                _ => "stored",
                            })
                            .or_default() += 1;
                        let refused = match &there {
                            Ok(()) => false,
                            Err(e) if crate::stray::is_conflict(e) => {
                                assert_eq!(done, Done::Conflict, "{what} {op:?}");
                                true
                            }
                            Err(e) => {
                                assert_eq!(e.to_string(), "row ID already deleted", "{what}");
                                assert_eq!(done, Done::Gone, "{what}");
                                true
                            }
                        };
                        assert!(refused || done != Done::Conflict, "{what} {op:?}");
                    }
                }
                7..12 => {
                    let lane = LANES[rnd.below(3) as usize];
                    let (rows, _) = old.0.batch_page(0, 100, Some(lane)).unwrap();
                    let next = [None, None, Some(Lane::Parked)][rnd.below(3) as usize];
                    let mut done = Vec::new();
                    for (slot, r) in rows {
                        let mut known = r.known_holders.clone();
                        let mut deleted = r.deleted;
                        // Another deletion or a full sweep came meanwhile.
                        match rnd.below(8) {
                            0 => known = if known.is_some() { None } else { Some(vec![]) },
                            1 => deleted = Some(now + 5),
                            _ => {}
                        }
                        let missing = if rnd.below(3) == 0 {
                            some_peers(&mut rnd)
                        } else {
                            vec![]
                        };
                        done.push((slot, deleted, known, some_peers(&mut rnd), missing));
                    }
                    let list = |add: i64| {
                        done.clone().into_iter().map(move |d| ParityCompletion {
                            slot: d.0 + add,
                            deleted: d.1,
                            known: d.2,
                            dependencies: d.3,
                            missing: d.4,
                            next,
                        })
                    };
                    let a = old.0.complete_parity(lane, list(0));
                    let b = store.complete_parity(lane, list(APPEND_SLOTS));
                    assert_eq!(
                        a.map_err(|e| e.to_string()),
                        b.map_err(|e| e.to_string()),
                        "{what}"
                    );
                    *seen.entry("completed").or_default() += done.len() as u64;
                }
                12 => {
                    old.0.queue_slots(&some).unwrap();
                    store.queue_slots(&ours(&some)).unwrap();
                }
                13 => {
                    let limit = 1 + rnd.below(6) as usize;
                    let away = [1, 2, 3 << 62][rnd.below(3) as usize];
                    let a = old.0.wake_homes(|p| p != away, limit).unwrap();
                    let b = store.wake_homes(|p| p != away, limit).unwrap();
                    assert_eq!(a, b, "{what}");
                    *seen.entry("woken").or_default() += a as u64;
                }
                14 | 15 => {
                    let peer = [None, Some(1), Some(3 << 62)][rnd.below(3) as usize];
                    let through = all.iter().map(|p| p.slot).nth(rnd.below(40) as usize);
                    let through = through.unwrap_or(i64::MAX - APPEND_SLOTS);
                    let (known, deps) = (some_peers(&mut rnd), some_peers(&mut rnd));
                    let (salt, audit) = (rnd.below(5) as i64, rnd.below(2) == 0);
                    let asked = RefCell::new(Vec::new());
                    let delta = |slot: i64, addr: &str, aliases: Option<&[String]>, id: &str| {
                        let slot = slot % APPEND_SLOTS;
                        let to = aliases.map(<[_]>::to_vec);
                        asked
                            .borrow_mut()
                            .push((slot, addr.to_owned(), to, id.to_owned()));
                        let n = slot + salt;
                        let known = (n % 2 == 0).then(|| known.clone());
                        (known, (n % 3 > 0).then(|| deps.clone()))
                    };
                    let mut after = 0;
                    while let Some(last) = old
                        .0
                        .queue_repair(peer, after, through, 7, &delta, audit)
                        .unwrap()
                    {
                        after = last;
                    }
                    let there = asked.take();
                    let mut after = 0;
                    while let Some(last) = store
                        .queue_repair(peer, after, here(through), 7, &delta, audit)
                        .unwrap()
                    {
                        after = last;
                    }
                    assert_eq!(there, asked.take(), "{what}");
                    *seen.entry("repaired").or_default() += there.len() as u64;
                }
                16 => {
                    old.0.draining = rnd.below(3) == 0;
                    let draining = old.0.draining;
                    let before = all.len();
                    old.0.expire(&[], &[], &BTreeMap::new()).unwrap();
                    old.0.draining = false;
                    let cutoff = crate::stray::now() - 86_400;
                    while store.expire(cutoff, draining, 3, &mut |_| ()).unwrap().1 {}
                    let left = old.0.placements(0, i64::MAX, 100_000).unwrap().len();
                    *seen.entry("expired").or_default() += (before - left) as u64;
                }
                17 => {
                    let slot = some.last().copied().unwrap_or(0);
                    match rnd.below(5) {
                        0 => {
                            old.0.set_handover(slot, round, &some).unwrap();
                            store.set_handover(here(slot), round, &ours(&some)).unwrap();
                        }
                        1 => {
                            old.0.handed(&some, 3).unwrap();
                            // Without a handover there is no count to change there.
                            let failed = old.0.handover().unwrap().1;
                            store.handed(&ours(&some), failed).unwrap();
                        }
                        2 => {
                            old.0.set_leave(slot).unwrap();
                            store.set_leave(here(slot)).unwrap();
                        }
                        3 => {
                            old.0.reset_handover(slot).unwrap();
                            store.reset_handover(here(slot)).unwrap();
                        }
                        _ => {
                            old.0.clear_leave().unwrap();
                            store.set_leave(0).unwrap();
                        }
                    }
                }
                18 => {
                    if rnd.below(6) == 0 {
                        old.0.clear_copy_work().unwrap();
                        store.clear_copy_work().unwrap();
                    }
                }
                _ => {
                    // Nothing there corresponds to it: no answer may change.
                    store.close_segment();
                    while store.sweep(3, &mut |_| ()).unwrap() {}
                    if rnd.below(2) == 0 {
                        while store.flush(true).unwrap() {}
                        store = Store::open(&path).unwrap();
                        reader = store.reader().unwrap();
                    }
                }
            }
            let there = old.0.placements(0, i64::MAX, 100_000).unwrap();
            let ours = store.placements(0, i64::MAX, 100_000);
            assert_eq!(there.len(), ours.len(), "{what}");
            for (a, b) in there.iter().zip(&ours) {
                assert_eq!(here(a.slot), b.slot, "{what}");
                assert_eq!(a.record, b.record, "{what}");
                assert_eq!(a.dependencies, b.dependencies, "{what} slot {}", a.slot);
                assert_eq!(a.due, b.due, "{what} slot {}", a.slot);
                assert!(a.lane == b.lane, "{what} slot {}", a.slot);
            }
            let after = there.get(rnd.below(20) as usize).map_or(0, |p| p.slot);
            let limit = 1 + rnd.below(30) as usize;
            let shift = |rows: Vec<(i64, Record)>| {
                rows.into_iter()
                    .map(|(s, r)| (here(s), r))
                    .collect::<Vec<_>>()
            };
            for lane in [
                None,
                Some(Lane::Repair),
                Some(Lane::Fresh),
                Some(Lane::Parked),
            ] {
                let (rows, more) = old.0.batch_page(after, limit, lane).unwrap();
                let page = reader.batch_page(here(after), limit, lane).unwrap();
                assert_eq!((shift(rows), more), page, "{what}");
            }
            let slots: Vec<i64> = there.iter().map(|p| p.slot).take(20).collect();
            let ours: Vec<i64> = slots.iter().map(|s| here(*s)).collect();
            for lane in LANES {
                assert_eq!(
                    shift(old.0.pending_slots(&slots, lane).unwrap()),
                    reader.pending_slots(&ours, lane).unwrap(),
                    "{what}"
                );
            }
            for id in known.keys().rev().take(12) {
                let id = format!("message\0{id}");
                assert_eq!(
                    old.0.lookup(&id).unwrap(),
                    reader.lookup(&id).unwrap(),
                    "{what}"
                );
                for deleted in [None, Some(now - 90_000), Some(now)] {
                    assert_eq!(
                        old.0.copy_status(&id, deleted).unwrap().is_some(),
                        store.copy_status(&id, deleted).is_some(),
                        "{what}"
                    );
                }
            }
            assert_eq!(
                here(old.0.last_slot().unwrap()),
                store.last_slot(),
                "{what}"
            );
            let (slot, failed) = old.0.handover().unwrap();
            assert_eq!((here(slot), failed), store.handover(), "{what}");
            assert_eq!(
                here(old.0.leave_slot().unwrap()),
                store.leave_slot(),
                "{what}"
            );
            assert_eq!(
                old.0.left_to_drain().unwrap(),
                store.left_to_drain(),
                "{what}"
            );
            assert_eq!(
                old.0.not_handed_over().unwrap(),
                store.not_handed_over(),
                "{what}"
            );
            assert_eq!(
                shift(old.0.left_over(after, limit).unwrap()),
                reader.left_over(here(after), limit).unwrap(),
                "{what}"
            );
        }
    }
    println!("compared: {seen:?}");
}
fn buried(t: &Tomb) -> Record {
    let id = format!("message\0{}", t.id);
    let place = t.place.as_ref();
    let mut r = Record::tomb(
        (
            place.map_or_else(|| id.clone(), |p| p.addr.clone()),
            place.map_or_else(Vec::new, |p| p.aliases.clone()),
        ),
        id,
    );
    (r.has_nodes, r.written, r.deleted) = (place.is_some(), t.written, Some(t.at));
    r
}

/// Pages end at 1 MiB, but a larger row comes alone.
#[test]
fn a_page_ends_at_its_budget() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(4);
    let ops: Vec<(Op, Debt)> = [450_000, 450_000, 900_000, 10]
        .into_iter()
        .zip(1..)
        .map(|(bytes, id)| {
            let mut y = waiting(&mut rnd, id);
            y.envelope = vec![1; bytes];
            let parity = true;
            (
                Op::Put(y),
                Debt {
                    parity,
                    dependencies: None,
                },
            )
        })
        .collect();
    store.commit_owing(&ops, |_| Ok(There::Nothing)).unwrap();
    let reader = store.reader().unwrap();
    for lane in [None, Some(Lane::Fresh)] {
        let mut after = 0;
        for (len, more) in [(1, true), (1, true), (1, true), (1, false)] {
            let (rows, further) = reader.batch_page(after, 512, lane).unwrap();
            assert_eq!((rows.len(), further), (len, more));
            after = rows[0].0;
        }
    }
}

/// "Done" waits for a commit to go along with; a crash before it costs another check, nothing more.
#[test]
fn done_waits_for_the_next_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("append.db");
    let store = Store::open(&path).unwrap();
    let mut rnd = Rnd(6);
    let owing = Debt {
        parity: true,
        dependencies: Some((vec![1, 2], vec![])),
    };
    let put = |rnd: &mut Rnd, id| [(Op::Put(waiting(rnd, id)), owing.clone())];
    store
        .commit_owing(&put(&mut rnd, 1), |_| Ok(There::Nothing))
        .unwrap();
    let done = || ParityCompletion {
        slot: APPEND_SLOTS + 1,
        deleted: None,
        known: None,
        dependencies: vec![1, 2],
        missing: vec![],
        next: None,
    };
    let lane = |s: &Store| s.stand(APPEND_SLOTS + 1).unwrap().lane;
    store
        .complete_parity(Lane::Repair, std::iter::once(done()))
        .unwrap();
    assert_eq!((lane(&store), store.late()), (None, 1));
    assert!(!store.flush(false).unwrap(), "not its time yet");
    assert_eq!(store.late(), 1);
    assert_eq!(
        lane(&Store::open(&path).unwrap()),
        Some(0),
        "a crash: checked again"
    );
    assert!(
        store
            .complete_parity(Lane::Repair, std::iter::once(done()))
            .is_err()
    );
    store
        .commit_owing(&put(&mut rnd, 2), |_| Ok(There::Nothing))
        .unwrap();
    assert_eq!(store.late(), 0);
    assert_eq!(lane(&Store::open(&path).unwrap()), None);
}

/// What a statement or a page began with it reads to the end, though all of it is deleted, expires and is swept meanwhile.
#[test]
fn who_reads_already_reads_to_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(8);
    let rows: Vec<Waiting> = (0..2500).map(|n| waiting(&mut rnd, 5_000 + n)).collect();
    let ops: Vec<Op> = rows.iter().cloned().map(Op::Put).collect();
    store.commit(&ops, |id| old.there(id)).unwrap();
    let db = reader(dir.path(), &store);
    let mut s = db.prepare("SELECT id, envelope FROM message").unwrap();
    let mut found = s.query([]).unwrap();
    let mut n = 0;
    while let Some(r) = found.next().unwrap() {
        if n == 3 {
            let ops: Vec<Op> = rows.iter().map(|y| Op::Delete(y.id, 5)).collect();
            store.commit(&ops, |id| old.there(id)).unwrap();
            store.close_segment();
            while store.sweep(100, &mut |_| ()).unwrap() {}
            assert_eq!(expire_all(&store, 50), 0);
        }
        let (id, envelope): (String, String) = (r.get(0).unwrap(), r.get(1).unwrap());
        assert_eq!(
            (id, envelope),
            (rows[n].id.to_string(), b64(&rows[n].envelope))
        );
        n += 1;
    }
    assert_eq!(n, 2500);
    drop(found);
    // Those behind the first are out of the memory a call later.
    let went = expire_all(&store, 50) + expire_all(&store, 50);
    assert_eq!(went, 2500);
    store.close_segment();
    while store.sweep(100, &mut |_| ()).unwrap() {}
    assert_eq!(store.counts(), (0, 0, 1, 0));
}

/// A row that moved lies in its old segment too, until that goes. Deleted and expired meanwhile, it stays away.
#[test]
fn a_moved_row_does_not_live_again_from_its_old_place() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("append.db");
    let store = Store::open(&path).unwrap();
    let mut rnd = Rnd(12);
    let nothing = |_| Ok(There::Nothing);
    let mut ops = Vec::new();
    for id in 1..=20 {
        let mut y = waiting(&mut rnd, id);
        y.envelope = vec![1; 100];
        ops.push(Op::Put(y));
    }
    store.commit(&ops, nothing).unwrap();
    let ops: Vec<Op> = (6..=20).map(|id| Op::Delete(id, 90)).collect();
    store.commit(&ops, nothing).unwrap();
    store.close_segment();
    // One of the five that live moves; the others keep the old segment.
    while store
        .shared
        .index
        .read()
        .unwrap()
        .rows
        .get(1)
        .unwrap()
        .segment
        == 1
    {
        assert!(store.sweep(1, &mut |_| ()).unwrap());
    }
    store.commit(&[Op::Delete(1, 10)], nothing).unwrap();
    assert_eq!(expire_all(&store, 50), 1);
    drop(store);
    let store = Store::open(&path).unwrap();
    assert!(!store.gone(1) && slot_of(&store, 1).is_none());
    assert_eq!(store.counts().0, 4);
}

thread_local! {
    /// Where each row came from that this thread was shown, by id, while it asks for that.
    pub(crate) static SHOWN: RefCell<Option<Vec<(String, String)>>> = const { RefCell::new(None) };
}
type Between = Box<dyn FnOnce()>;
thread_local! {
    /// Runs once, when a view has the state of `stray.db` and not yet that of this store.
    pub(crate) static BETWEEN: RefCell<Option<Between>> = const { RefCell::new(None) };
}
pub(super) fn between() {
    if let Some(then) = BETWEEN.take() {
        then();
    }
}
pub(super) fn note_shown(c: &AppendCursor<'_>) {
    SHOWN.with_borrow_mut(|shown| {
        let Some(shown) = shown else { return };
        let View { commit, seq, both } = c.view;
        let view = format!("view commit {commit} seq {seq} both {both}");
        shown.push(if c.is_here() {
            let (at, e) = c.here.rows.front().unwrap();
            let e = format!("dead {} moving {} segment {}", e.dead, e.moving, e.segment);
            (
                name(c.here.rows.front().unwrap().1.id),
                format!("append.db seq {at} {e}; {view}"),
            )
        } else {
            let id = c.there.rows.front().unwrap().id.clone();
            (id, format!("stray.db; {view}"))
        });
    });
}
impl Store {
    /// All this store has of an id, in memory and in the file.
    pub(crate) fn tell(&self, id: u64) -> String {
        let w = self.writer.lock().unwrap();
        let i = self.shared.index.read().unwrap();
        let rows: Vec<String> = i
            .rows
            .after(0)
            .filter(|(_, e)| e.id == id)
            .map(|(seq, e)| format!("seq {seq} dead {} moving {}", e.dead, e.moving))
            .collect();
        let mut lies = Vec::new();
        for n in i.segments.keys() {
            for what in ["row", "end"] {
                let sql = format!("SELECT seq FROM {what}_{n} WHERE id=?");
                let mut s = w.db.prepare(&sql).unwrap();
                let seqs = s.query_map([id as i64], |r| r.get::<_, i64>(0)).unwrap();
                lies.extend(seqs.map(|seq| format!("{what}_{n}:{}", seq.unwrap())));
            }
        }
        format!(
            "commit {} seq {}, gone {:?}, ids {:?}, rows {rows:?}, in the file {lies:?}",
            i.commit,
            i.seq,
            i.gone.get(&id),
            i.ids.get(&id)
        )
    }
    pub(crate) fn queued(&self) -> u64 {
        self.shared.index.read().unwrap().queued
    }
    /// Not called by the commit that opens the first segment.
    pub(crate) fn set_commit_hook(&self, hook: Option<impl FnMut() -> bool + Send + 'static>) {
        let w = &mut *self.writer.lock().unwrap();
        if hook.is_some() {
            w.rotate(&self.shared).unwrap();
        }
        w.db.commit_hook(hook).unwrap();
    }
    /// From now on each commit fails, or the file cannot grow.
    pub(crate) fn fail(&self, how: Option<&str>) {
        let mut w = self.writer.lock().unwrap();
        let hook = (how == Some("commit")).then_some(|| true);
        w.db.commit_hook(hook).unwrap();
        let pages: i64 =
            w.db.query_row("PRAGMA page_count", [], |r| r.get(0))
                .unwrap();
        let most = if how == Some("full") {
            pages
        } else {
            1_000_000_000
        };
        w.db.query_row(&format!("PRAGMA max_page_count={most}"), [], |_| Ok(()))
            .unwrap();
    }
}

/// `stray.db` fails with the rows, or after them with the deletions: nothing is lost, doubled, or taken for moved, and
/// what is still here is seen by all who go through the rows.
#[test]
fn a_way_back_that_fails_half_way_goes_on_later() {
    struct Failing<'a>(&'a Old, bool);
    impl Stray for Failing<'_> {
        fn there(&self, id: u64) -> Result<There> {
            self.0.there(id)
        }
        fn put(&self, rows: &[(Waiting, Stand)]) -> Result<()> {
            if self.1 {
                return Err(err("full"));
            }
            self.0.put(rows)
        }
        fn delete(&self, _: &[(Tomb, Stand)]) -> Result<()> {
            Err(err("full"))
        }
        fn ask_holders(&self, ids: &[u64]) -> Result<()> {
            self.0.ask_holders(ids)
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(11);
    let rows: Vec<Waiting> = (0..8).map(|n| waiting(&mut rnd, 100 + n)).collect();
    let mut ops: Vec<Op> = rows.iter().cloned().map(Op::Put).collect();
    ops.push(Op::Delete(777, 1_800_000_000));
    store.commit(&ops, |id| old.there(id)).unwrap();
    let live: BTreeMap<u64, Waiting> = rows.into_iter().map(|y| (y.id, y)).collect();
    let db = reader(dir.path(), &store);
    for with_rows in [true, false] {
        let failing = Failing(&old, with_rows);
        store.withdraw(&failing, 5, &mut |_| ()).unwrap_err();
        assert!(!store.is_empty());
        holds(&db, &live, "failed");
        // Each row in one of the two, for repair and a leave too.
        let mut found: Vec<u64> = store
            .placements(0, i64::MAX, 100)
            .iter()
            .chain(&old.0.placements(0, i64::MAX, 100).unwrap())
            .map(|p| p.record.id().parse().unwrap())
            .collect();
        found.sort_unstable();
        let wanted: Vec<u64> = live.keys().copied().chain([777]).collect();
        assert_eq!(found, wanted, "rows failed: {with_rows}");
        let again = Op::Put(live[&100].clone());
        let done = store.commit(&[again], |id| old.there(id)).unwrap();
        let wanted = if with_rows { Done::Held } else { Done::There };
        assert_eq!(done, [wanted]);
    }
    while store.withdraw(&old, 5, &mut |_| ()).unwrap() {}
    assert!(store.is_empty());
    holds(&db, &live, "back");
    assert_eq!(old.there(777).unwrap(), There::Deleted);
}

/// A copy let go of (`discard`) is no deletion, and comes back neither from this file nor by the way back.
#[test]
fn what_was_let_go_of_stays_away() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("live");
    fs::create_dir(&dir).unwrap();
    let old = Old::open(&dir);
    let store = Store::open(&dir.join("append.db")).unwrap();
    let mut rnd = Rnd(12);
    let rows: Vec<Waiting> = (0..6).map(|n| waiting(&mut rnd, 100 + n)).collect();
    let mut ops: Vec<Op> = rows.iter().cloned().map(Op::Put).collect();
    ops.extend([Op::Delete(101, 50), Op::Delete(777, 50)]);
    store.commit(&ops, |id| old.there(id)).unwrap();
    let mut live: BTreeMap<u64, Waiting> = rows.into_iter().map(|y| (y.id, y)).collect();
    live.remove(&101);
    // One that reads already goes on reading.
    let db = reader(&dir, &store);
    db.execute_batch("SELECT append_hold()").unwrap();
    holds(&db, &live, "held before");
    let before = live.clone();
    let mut images = 0;
    let mut check = |live: &BTreeMap<u64, Waiting>, gone: &[u64]| {
        let at = tempfile::tempdir_in(root.path()).unwrap();
        copy(&dir, at.path(), "stray.db");
        copy(&dir, at.path(), "append.db");
        let old = Old::open(at.path());
        let store = Store::open(&at.path().join("append.db")).unwrap();
        store.settle(&old, &mut |_| ()).unwrap();
        holds(&reader(at.path(), &store), live, "after a crash");
        for id in [101, 777] {
            assert_eq!(store.gone(id), gone.contains(&id));
        }
        while store.withdraw(&old, 5, &mut |_| ()).unwrap() {}
        holds(&reader(at.path(), &store), live, "back");
        images += 1;
    };
    store.close_segment();
    while store.sweep(100, &mut |_| ()).unwrap() {}
    assert!(!store.discard(102, Some(4), None, &mut |_| ()).unwrap());
    for (id, at, gone) in [
        (102, None, &[101, 777][..]),
        (101, Some(50), &[777]),
        (777, Some(50), &[]),
    ] {
        live.remove(&id);
        assert!(
            store
                .discard(id, at, None, &mut |_| check(&live, gone))
                .unwrap()
        );
        assert!(!store.discard(id, at, None, &mut |_| ()).unwrap());
    }
    holds(&reader(&dir, &store), &live, "let go of");
    holds(&db, &before, "still held");
    assert!(!store.writer.lock().unwrap().left.is_empty());
    db.execute_batch("SELECT append_let_go()").unwrap();
    store.close_segment();
    while store.sweep(100, &mut |_| check(&live, &[])).unwrap() {}
    assert!(store.writer.lock().unwrap().left.is_empty() && images > 4);
    holds(&db, &live, "let go of");
    // It may come again: it was not deleted.
    let back = Op::Put(before[&102].clone());
    assert_eq!(
        store.commit(&[back], |id| old.there(id)).unwrap(),
        [Done::Stored]
    );
}

/// One that holds its view while a row is let go of and comes again sees it all the time, however it asks.
#[test]
fn a_held_view_keeps_a_row_that_goes_and_comes_again() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(13);
    let row = waiting(&mut rnd, 100);
    let put = || {
        let done = store.commit(&[Op::Put(row.clone())], |id| old.there(id));
        assert_eq!(done.unwrap(), [Done::Stored]);
    };
    put();
    let db = reader(dir.path(), &store);
    db.execute_batch("SELECT append_hold()").unwrap();
    let live = [(100, row.clone())].into();
    holds(&db, &live, "before");
    for _ in 0..2 {
        assert!(store.discard(100, None, None, &mut |_| ()).unwrap());
        holds(&db, &live, "let go of");
        put();
        holds(&db, &live, "there again");
    }
    db.execute_batch("SELECT append_let_go()").unwrap();
    holds(&db, &live, "a new view");
    store
        .commit(&[Op::Delete(100, 5)], |id| old.there(id))
        .unwrap();
    holds(&db, &BTreeMap::new(), "deleted");
}

/// A row goes and comes again a thousand times, each time for another device, while some hold their view: each device is
/// shown its own only, and of the earlier ones nothing stays.
#[test]
fn rows_that_come_again_leave_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let old = Old::open(dir.path());
    let store = Store::open(&dir.path().join("append.db")).unwrap();
    let mut rnd = Rnd(17);
    let first = waiting(&mut rnd, 100);
    let of = |n: u8| {
        let mut row = first.clone();
        row.device = [0; 16];
        row.device[0] = n % 8;
        row
    };
    let put = |row: &Waiting| {
        let done = store.commit(&[Op::Put(row.clone())], |id| old.there(id));
        assert_eq!(done.unwrap(), [Done::Stored]);
    };
    // How many rows, places of an id, earlier ones and dead ones there are in the memory.
    let kept = || {
        let i = store.shared.index.read().unwrap();
        let rows = i.rows.after(0).count();
        (rows, i.waiting.len(), i.before.len(), i.dead.len())
    };
    let (db, holder) = (reader(dir.path(), &store), reader(dir.path(), &store));
    put(&of(0));
    let mut held: Option<BTreeMap<u64, Waiting>> = None;
    let mut most = 0;
    for n in 1..=1_000u32 {
        if n % 10 == 0 {
            holder.execute_batch("SELECT append_hold()").unwrap();
            held = Some([(100, of((n - 1) as u8))].into());
            holds(&holder, held.as_ref().unwrap(), "held");
        }
        assert!(store.discard(100, None, None, &mut |_| ()).unwrap());
        holds(&db, &BTreeMap::new(), "let go of");
        put(&of(n as u8));
        holds(&db, &[(100, of(n as u8))].into(), "there again");
        if let Some(live) = &held {
            holds(&holder, live, "still held");
        }
        if n % 10 == 5 {
            holder.execute_batch("SELECT append_let_go()").unwrap();
            held = None;
        }
        most = most.max(kept().0);
    }
    assert!(most <= 10, "{most} rows for one id");
    holder.execute_batch("SELECT append_let_go()").unwrap();
    // The next commit takes out the last.
    store
        .commit(&[Op::Put(waiting(&mut rnd, 101))], |id| old.there(id))
        .unwrap();
    assert_eq!(kept(), (2, 2, 0, 0));
}

/// Settling what a way back left half-way fails itself, for one id or with its commit: nothing of it is settled then, on
/// the disk or in memory, a start finds each row once, and the next try gets it done.
#[test]
fn settling_a_way_back_that_broke_off_is_all_or_nothing() {
    struct Failing<'a>(&'a Old, Cell<Option<u64>>, bool);
    impl Stray for Failing<'_> {
        fn there(&self, id: u64) -> Result<There> {
            if self.1.get() == Some(id) {
                return Err(err("unreadable"));
            }
            self.0.there(id)
        }
        fn put(&self, rows: &[(Waiting, Stand)]) -> Result<()> {
            if self.2 {
                return self.0.put(rows);
            }
            // The half of them, and of one of the others nobody can tell.
            let (first, rest) = rows.split_at(rows.len() / 2);
            self.0.put(first)?;
            self.1.set(Some(rest[0].0.id));
            Err(err("full"))
        }
        fn delete(&self, ends: &[(Tomb, Stand)]) -> Result<()> {
            self.0.delete(ends)
        }
        fn ask_holders(&self, ids: &[u64]) -> Result<()> {
            self.0.ask_holders(ids)
        }
    }
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("live");
    fs::create_dir(&dir).unwrap();
    let old = Old::open(&dir);
    let store = Store::open(&dir.join("append.db")).unwrap();
    let mut rnd = Rnd(31);
    let rows: Vec<Waiting> = (0..6).map(|n| waiting(&mut rnd, 100 + n)).collect();
    let ops: Vec<Op> = rows.iter().cloned().map(Op::Put).collect();
    store.commit(&ops, |id| old.there(id)).unwrap();
    let live: BTreeMap<u64, Waiting> = rows.into_iter().map(|y| (y.id, y)).collect();
    let db = reader(&dir, &store);
    let mut failing = Failing(&old, Cell::new(None), false);
    store.withdraw(&failing, 6, &mut |_| ()).unwrap_err();
    let state = || {
        let index = store.shared.index.read().unwrap();
        let mut halfway: Vec<u64> = index.halfway.keys().copied().collect();
        halfway.sort_unstable();
        let moving: Vec<(u64, u8)> = index.rows.after(0).map(|(_, e)| (e.id, e.moving)).collect();
        let disk = Connection::open(dir.join("append.db")).unwrap();
        let notes: i64 = disk
            .query_row("SELECT count(*) FROM end_1", [], |r| r.get(0))
            .unwrap();
        (halfway, moving, notes)
    };
    let broken = state();
    // Three are there, and one cannot be told.
    assert_eq!((&broken.0[..], broken.2), (&[100, 101, 102, 103][..], 0));
    let mut starts = 0;
    let mut start = |rows: &BTreeMap<u64, Waiting>, what: &str| {
        let to = root.path().join(starts.to_string());
        fs::create_dir(&to).unwrap();
        for name in ["stray.db", "append.db"] {
            copy(&dir, &to, name);
        }
        let (old, store) = (Old::open(&to), Store::open(&to.join("append.db")).unwrap());
        store.settle(&old, &mut |_| ()).unwrap();
        holds(&reader(&to, &store), rows, what);
        starts += 1;
    };
    // The last one: those before it are looked up already.
    store.arrive(&failing).unwrap_err();
    assert_eq!(state(), broken, "one id is unreadable");
    start(&live, "started after that");
    failing.1.set(None);
    store.fail(Some("commit"));
    store.arrive(&failing).unwrap_err();
    store.fail(None);
    assert_eq!(state(), broken, "its commit failed");
    holds(&db, &live, "failed twice");
    start(&live, "started after that too");
    store.arrive(&failing).unwrap();
    let (halfway, moving, notes) = state();
    assert_eq!((halfway.len(), notes), (0, 3));
    let wanted: Vec<(u64, u8)> = (100..106)
        .map(|id| (id, if id < 103 { NOTED } else { HERE }))
        .collect();
    assert_eq!(moving, wanted);
    holds(&db, &live, "settled");
    start(&live, "started once it is settled");
    failing.2 = true;
    while store.withdraw(&failing, 6, &mut |_| ()).unwrap() {}
    assert!(store.is_empty());
    holds(&db, &live, "back");
}

/// The last row there is goes with its deletion, by the expiry or as one let go of: the next one, after a start, does not
/// get its `seq`. A place that was noted by it (a sweep, a handover) would pass over that one.
#[test]
fn the_seq_of_the_last_row_is_not_given_again_after_a_start() {
    for expires in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let old = Old::open(dir.path());
        let mut rnd = Rnd(77);
        let given = |store: &Store| store.shared.index.read().unwrap().seq;
        let mut last = 0;
        for id in 100..103 {
            let store = Store::open(&dir.path().join("append.db")).unwrap();
            assert_eq!(given(&store), last, "expires {expires}, before {id}");
            let ops = [Op::Put(waiting(&mut rnd, id))];
            store.commit(&ops, |id| old.there(id)).unwrap();
            if expires {
                let ops = [Op::Delete(id, 5)];
                store.commit(&ops, |id| old.there(id)).unwrap();
                assert_eq!(expire_all(&store, 10), 1);
            } else {
                assert!(store.discard(id, None, None, &mut |_| ()).unwrap());
            }
            last = given(&store);
            while store.sweep(7, &mut |_| ()).unwrap() {}
        }
    }
}
