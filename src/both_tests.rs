use super::*;
use crate::append::Stray;
use crate::node::as_oy::{COLLECT, TABLES};
use tokio::sync::oneshot;

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, envelope TEXT)";
fn open(dir: &Path, state: AppendStore) -> Target {
    try_open(dir, state).unwrap()
}
fn try_open(dir: &Path, state: AppendStore) -> Result<Target> {
    open_as(dir, state, testing::as_oy())
}
/// `collects`: deletes are collected, and the table has Oy's indexes.
fn open_as(dir: &Path, state: AppendStore, collects: bool) -> Result<Target> {
    let schema = if collects { TABLES[0].1 } else { SCHEMA };
    let table = crate::Table::Stray {
        schema: Some(schema.into()),
        parity: None,
    };
    let tables = [("message".to_owned(), table)].into();
    let collected = collects.then(|| ("message".to_owned(), COLLECT));
    let collected = collected.into_iter().collect();
    let mut t = Target::open_collecting(dir.into(), &tables, &collected, Events::default())?;
    t.open_append(dir, state)?;
    Ok(t)
}
fn value(n: u64) -> String {
    let envelope = append::b64(&n.to_le_bytes()[..1 + n as usize % 8]);
    format!(
        r#"{{"from_node":"fra","to_node":"nrt","device":"{:032x}","received_at":{n},"envelope":"{envelope}"}}"#,
        n % 5
    )
}
fn row(id: impl std::fmt::Display, n: u64) -> Record {
    Record {
        path: None,
        known_holders: None,
        digest: None,
        has_nodes: true,
        addr: "message\0\x001".into(),
        aliases: vec!["message\0\x002".into()],
        written: n as i64 + 1,
        row: Row {
            id: format!("message\0{id}"),
            value: value(n),
            blob: None,
        },
        deleted: None,
    }
}
fn gone(mut r: Record, at: i64) -> Record {
    (r.deleted, r.row.value) = (Some(at), String::new());
    r
}
type Answers = Vec<Result<CopyAck>>;
/// Batches of rows of `stray.db` alone that one of `append.db` waited behind.
static BEHIND: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Some in the batch, the others while it is written: as they come to a node.
fn write_owing(t: &Target, rows: Vec<(Record, Debt)>) -> Answers {
    let mut answers = Vec::new();
    let batch = rows.into_iter().map(|(record, debt)| {
        let (reply, answer) = oneshot::channel();
        answers.push(answer);
        Write {
            record,
            columns: None,
            parity: debt.parity,
            dependencies: debt.dependencies,
            reply,
        }
    });
    let mut first: Vec<Write> = batch.collect();
    let many = first
        .iter()
        .map(|w| w.record.written as usize)
        .sum::<usize>()
        % first.len().max(1);
    let mut all: std::collections::VecDeque<Write> =
        first.split_off(first.len().min(1 + many)).into();
    let own = |w: &Write| append::own(&w.record.row.id).is_some();
    if t.append.is_some() && !first.iter().any(own) && all.iter().any(own) {
        BEHIND.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    // Behind a refused write nothing is taken along: it goes with the next batch.
    while !first.is_empty() {
        t.foreground_batch(first, || all.pop_front());
        first = all.pop_front().into_iter().collect();
    }
    answers
        .into_iter()
        .map(|mut a| a.try_recv().unwrap())
        .collect()
}
fn write(t: &Target, rows: Vec<Record>) -> Answers {
    write_owing(t, rows.into_iter().map(|r| (r, Debt::default())).collect())
}
fn stored(t: &Target, rows: Vec<Record>) {
    for answer in write(t, rows) {
        answer.unwrap().require_stored().unwrap();
    }
}
fn id(n: impl std::fmt::Display) -> String {
    format!("message\0{n}")
}
fn ids(rows: &[(i64, Record)]) -> Vec<&str> {
    rows.iter().map(|(_, r)| r.id()).collect()
}
/// The table as SQL of the application sees it.
fn seen(t: &Target, dir: &Path) -> Vec<(String, String, String, String, i64, String)> {
    let path = dir.join("stray.db");
    let db = Connection::open(&path).unwrap();
    if let Some(store) = t.append_store() {
        store.attach(&db, &path).unwrap();
    }
    // Of `stray.db` alone the application leaves out what waits to be collected.
    let live = match t.append_store() {
        Some(_) => "",
        None => {
            "WHERE NOT EXISTS (SELECT 1 FROM records r WHERE r.id='message'||char(0)||message.id AND r.deleted IS NOT NULL)"
        }
    };
    let sql = format!(
        "SELECT id,from_node,to_node,device,received_at,envelope FROM message {live} ORDER BY id"
    );
    db.prepare(&sql)
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}
fn all_back(t: &Target) {
    while !t.append.as_ref().unwrap().store.void() {
        t.tend();
        assert!(t.append.as_ref().unwrap().told.borrow().is_empty());
    }
}

/// The same writes for one with `stray.db` alone and one whose rows go to `append.db`, stay there, and go back, with
/// starts in between: the same answers, rows and records.
#[test]
fn both_stores_answer_as_one_does() {
    let mut there_and_here = [0; 2];
    // Events, and operations without one.
    let (mut inserted, mut ended, mut silent) = (0, 0, 0);
    let drain = |events: &mut crate::RowEvents| {
        let mut all = Vec::new();
        while let Ok(e) = events.try_recv() {
            all.push(e);
        }
        // The stores answer one after the other; for one id the order is that of the writes.
        all.sort_by(|a, b| a.id.cmp(&b.id));
        all
    };
    let seeds = std::env::var("MURM_SEEDS").map_or(30, |n| n.parse().unwrap());
    for seed in 1..=seeds {
        let mut state: u64 = seed * 7_919;
        let mut below = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut old = open(one.path(), AppendStore::Off);
        let mut new = open(two.path(), AppendStore::On);
        let mut old_events = old.events.subscribe("message");
        let mut new_events = new.events.subscribe("message");
        for round in 0..60 {
            let mut batch = Vec::new();
            for _ in 0..1 + below(5) {
                // Few ids, so that they meet; some of them no numbers.
                let n = below(24);
                let name = if n < 4 {
                    format!("odd-{n}")
                } else {
                    n.to_string()
                };
                let mut r = row(name, n);
                match below(12) {
                    0 => r.row.value = value(n + 1),
                    // Not as `append.db` keeps it, and to `stray.db` just another row.
                    1 => r.row.value = r.row.value.replace("\"device\":\"0", "\"device\":\"X"),
                    2 => r.aliases.clear(),
                    3 => (r.has_nodes, r.addr, r.aliases) = (false, r.row.id.clone(), vec![]),
                    4..7 => r = gone(r, 1_800_000_000 + below(3) as i64),
                    _ => {}
                }
                let peers = |n: u64| (1..4).filter(|p| n >> p & 1 == 1).collect::<Vec<u64>>();
                let debt = Debt {
                    parity: below(2) == 0,
                    dependencies: (below(2) == 0).then(|| (peers(below(16)), peers(below(16)))),
                };
                batch.push((r, debt));
            }
            let what = format!("seed {seed} round {round}: {batch:?}");
            let told = |answers: Answers| -> Vec<String> {
                let told = answers.iter().map(|a| match a {
                    Ok(CopyAck::Stored) => "stored".into(),
                    Ok(CopyAck::Released) => "released".into(),
                    Err(e) if is_conflict(e) => "conflict".into(),
                    Err(e) => e.to_string(),
                });
                told.collect()
            };
            let n = batch.len();
            let answers = told(write_owing(&old, batch.clone()));
            assert_eq!(answers, told(write_owing(&new, batch)), "{what}");
            let events = drain(&mut old_events);
            assert_eq!(events, drain(&mut new_events), "{what}");
            let inserts = |e: &&RowEvent| e.kind == RowEventKind::Inserted;
            inserted += events.iter().filter(inserts).count();
            ended += events.iter().filter(|e| !inserts(e)).count();
            silent += n - events.len();
            match below(8) {
                0 => {
                    let state =
                        [AppendStore::On, AppendStore::Back, AppendStore::Off][below(3) as usize];
                    new.flush_append().unwrap();
                    drop(new);
                    new = open(two.path(), state);
                    new_events = new.events.subscribe("message");
                }
                1 | 2 => drop(new.tend()),
                3 => {
                    let n = id(below(24));
                    if let Some(r) = old.lookup(&n).unwrap() {
                        old.discard(&n, r.deleted, false).unwrap();
                        new.discard(&n, r.deleted, false).unwrap();
                    }
                }
                4 => {
                    let n = id(below(24));
                    let done =
                        |t: &mut Target| t.discard(&n, None, true).map_err(|e| e.to_string());
                    assert_eq!(done(&mut old), done(&mut new), "{what} released {n}");
                }
                5 => {
                    old.collect().unwrap();
                    new.collect().unwrap();
                }
                _ => {}
            }
            // What was let go of; nothing for a move.
            assert_eq!(drain(&mut old_events), drain(&mut new_events), "{what}");
            assert_eq!(seen(&old, one.path()), seen(&new, two.path()), "{what}");
            for n in (0..4)
                .map(|n| id(format!("odd-{n}")))
                .chain((4..24).map(id))
            {
                assert_eq!(old.lookup(&n).unwrap(), new.lookup(&n).unwrap(), "{what}");
                assert_eq!(
                    old.node_addresses(&n).unwrap(),
                    new.node_addresses(&n).unwrap(),
                    "{what}"
                );
                for at in [None, Some(1_800_000_001)] {
                    let told = |t: &Target| {
                        told(vec![
                            t.copy_status(&n, at).map(|a| a.unwrap_or(CopyAck::Stored)),
                        ])
                    };
                    let has = |t: &Target| t.copy_status(&n, at).unwrap().is_some();
                    assert_eq!((has(&old), told(&old)), (has(&new), told(&new)), "{what}");
                }
                let place = new
                    .append_store()
                    .and_then(|s| Some(s.knows(append::own(&n)?)));
                there_and_here[usize::from(place == Some(true))] += 1;
            }
            // Each owed by one is owed by the other.
            let owed = |t: &Target| {
                let (mut at, mut owed) = (Cursor::default(), BTreeMap::new());
                loop {
                    let page = t.placements(at, i64::MAX, 5).unwrap();
                    let Some(last) = page.last() else { return owed };
                    at.pass(last.slot);
                    for p in page {
                        let twice = owed.insert(p.record.row.id, (p.lane.is_some(), p.due));
                        assert!(twice.is_none(), "{what}: in both");
                    }
                }
            };
            let (old, new) = (owed(&old), owed(&new));
            assert!(old.keys().eq(new.keys()), "{what}");
            for (id, (lane, due)) in old {
                let ours = &new[&id];
                assert!(
                    ours.0 || (!lane && due.iter().all(|p| ours.1.contains(p))),
                    "{id}: lane {lane} due {due:?}, but {ours:?}; {what}"
                );
            }
        }
    }
    assert!(
        inserted > 300 && ended > 100 && silent > 1000,
        "{inserted} {ended} {silent}"
    );
    assert!(
        there_and_here.iter().all(|n| *n > 1000),
        "{there_and_here:?}"
    );
    let behind = BEHIND.load(std::sync::atomic::Ordering::Relaxed);
    assert!(behind > seeds as usize, "{behind} waited");
}

/// Rows of `append.db`, then one of `stray.db`: behind every slot of the first. The test for each who keeps a place
/// that it finds it, and that one place for both would not (`Cursor::from`).
fn a_row_behind(t: &Target) {
    stored(t, (0..6).map(|n| row(n, n)).collect());
    assert_eq!(t.append_store().unwrap().counts().0, 6);
}
#[test]
fn a_leave_finds_what_came_to_stray_db_behind_its_place() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    a_row_behind(&t);
    let mut last = 0;
    loop {
        let page = t.batch(t.leave_at().unwrap(), 1, None).unwrap();
        let Some((slot, _)) = page.last() else { break };
        last = *slot;
        t.set_leave(last).unwrap();
    }
    assert_eq!(t.left_to_drain().unwrap(), 0);
    stored(&t, vec![row("odd", 9)]);
    drop(t);
    let t = open(dir.path(), AppendStore::On);
    assert_eq!(t.left_to_drain().unwrap(), 1);
    assert_eq!(
        ids(&t.batch(t.leave_at().unwrap(), 9, None).unwrap()),
        ["odd"]
    );
    assert!(
        t.batch(last, 9, None).unwrap().is_empty(),
        "one place would do"
    );
    t.clear_leave().unwrap();
    assert_eq!(t.left_to_drain().unwrap(), 7);
}
#[test]
fn a_handover_and_what_it_left_over_have_a_place_in_each_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path(), AppendStore::On);
    a_row_behind(&t);
    let page = t.batch(0, 9, None).unwrap();
    let (first, last) = (page[0].0, page[5].0);
    let (mut at, _) = t.handover_at().unwrap();
    at.pass(last);
    t.set_handover(at, 2, &[first]).unwrap();
    assert_eq!(t.not_handed_over().unwrap(), 3);
    stored(&t, vec![row("odd", 9), row("odd-too", 10)]);
    assert_eq!(t.not_handed_over().unwrap(), 5);
    drop(t);
    t = open(dir.path(), AppendStore::On);
    let (mut at, failed) = t.handover_at().unwrap();
    assert_eq!(failed, 2);
    let page = t.batch(at, 9, None).unwrap();
    assert_eq!(ids(&page), ["odd", "odd-too"]);
    assert!(
        t.batch(last, 9, None).unwrap().is_empty(),
        "one place would do"
    );
    at.pass(page[1].0);
    t.set_handover(at, 2, &[page[0].0]).unwrap();
    // Left over in both: each once.
    let (mut after, mut left) = (Cursor::from(i64::MIN), Vec::new());
    while let Some((slot, r)) = t.left_over(after, 1).unwrap().pop() {
        after.pass(slot);
        left.push(r.id().to_owned());
    }
    assert_eq!(left, ["odd", "0"]);
    assert!(
        t.left_over(first, 9).unwrap().is_empty(),
        "one place would do"
    );
    // Neither goes before it is handed over; the others may.
    t.draining = true;
    for n in ["odd", "0"] {
        let e = t.discard(&id(n), None, true).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock);
    }
    t.discard(&id(3), None, true).unwrap();
    t.handed(&[first, page[0].0], 2).unwrap();
    assert_eq!(t.not_handed_over().unwrap(), 2);
    t.discard(&id("0"), None, true).unwrap();
}
#[test]
fn a_saved_sweep_goes_on_in_each_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path(), AppendStore::On);
    let check = |_: i64, _: &str, _: Option<&[String]>, _: &str| (Some(Vec::new()), None);
    stored(&t, vec![row("odd", 9), row("odd-too", 10)]);
    a_row_behind(&t);
    t.start_sweep(b"plan").unwrap();
    let through = t.last().unwrap();
    // Two of `stray.db`, three of `append.db`; then a start.
    let mut last = 0;
    for _ in 0..5 {
        let (_, at) = t.sweep_at().unwrap();
        last = t
            .queue_repair(None, at, through, 1, &check, false)
            .unwrap()
            .unwrap();
    }
    assert_eq!(t.spread_len().unwrap(), 5);
    drop(t);
    let mut t = open(dir.path(), AppendStore::On);
    let (_, at) = t.sweep_at().unwrap();
    assert_eq!(
        at,
        Cursor {
            old: 2,
            append: last
        }
    );
    while t.sweep_at().unwrap().1.before(&through) {
        let (_, at) = t.sweep_at().unwrap();
        t.queue_repair(None, at, through, 1, &check, false)
            .unwrap()
            .unwrap();
    }
    assert_eq!(t.spread_len().unwrap(), 8);
    // The next scan begins in both anew, and the end of the sweep leaves nothing of it.
    t.advance_scan().unwrap();
    assert_eq!(t.sweep_at().unwrap(), (1, Cursor::default()));
    t.save_repair_view(b"view").unwrap();
    t.start_sweep(b"next").unwrap();
    assert_eq!(t.sweep_at().unwrap(), (0, Cursor::default()));
    // With the place of `append.db` alone, two rows of `stray.db` would never be asked about.
    t.clear_copy_work().unwrap();
    assert_eq!(
        t.queue_repair(None, through.append, through, 9, &check, false)
            .unwrap(),
        None
    );
    assert_eq!(t.spread_len().unwrap(), 0);
}

#[test]
fn an_event_comes_once_also_when_the_row_moves() {
    let dir = tempfile::tempdir().unwrap();
    let mut events;
    let told = |events: &mut crate::RowEvents| {
        let mut all = Vec::new();
        while let Ok(e) = events.try_recv() {
            all.push((e.id, e.kind == RowEventKind::Inserted, e.columns.len()));
        }
        all
    };
    {
        let t = open(dir.path(), AppendStore::On);
        events = t.events.subscribe("message");
        stored(&t, vec![row(1, 1), row(1, 1), row(2, 2), row("odd", 3)]);
        stored(
            &t,
            vec![
                row(1, 1),
                gone(row(2, 2), 5),
                gone(row(2, 2), 6),
                gone(row(7, 7), 5),
            ],
        );
        // Its own order: the store of the numbers answers first.
        assert_eq!(
            told(&mut events),
            [
                ("1".into(), true, 6),
                ("2".into(), true, 6),
                ("odd".into(), true, 6),
                ("2".into(), false, 0)
            ]
        );
    }
    let t = open(dir.path(), AppendStore::Back);
    let mut events = t.events.subscribe("message");
    all_back(&t);
    assert_eq!(told(&mut events), []);
    stored(&t, vec![row(1, 1), gone(row(1, 1), 9), row(4, 4)]);
    assert_eq!(
        told(&mut events),
        [("1".into(), false, 0), ("4".into(), true, 6)]
    );
    let mut t = open(dir.path(), AppendStore::On);
    let mut events = t.events.subscribe("message");
    stored(&t, vec![row(8, 8)]);
    t.discard(&id(8), None, false).unwrap();
    assert_eq!(
        told(&mut events),
        [("8".into(), true, 6), ("8".into(), false, 0)]
    );
}

#[test]
fn a_released_row_stays_away() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path(), AppendStore::On);
    let owed = Debt {
        parity: true,
        dependencies: None,
    };
    write_owing(&t, vec![(row(1, 1), owed)]);
    let e = t.discard(&id(1), None, true).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock);
    stored(&t, vec![row(2, 2)]);
    t.discard(&id(2), None, true).unwrap();
    assert!(t.lookup(&id(2)).unwrap().is_none());
    let status = |t: &Target| t.copy_status(&id(2), None).unwrap();
    assert!(matches!(status(&t), Some(CopyAck::Released)));
    assert!(matches!(
        write(&t, vec![row(2, 2)])[..],
        [Ok(CopyAck::Released)]
    ));
    // Killed after the note in `stray.db`, before the row went.
    t.db.execute("INSERT INTO __murm_released VALUES(?)", [id(1)])
        .unwrap();
    drop(t);
    let t = open(dir.path(), AppendStore::On);
    assert!(seen(&t, dir.path()).is_empty());
    assert!(matches!(
        t.copy_status(&id(1), None).unwrap(),
        Some(CopyAck::Released)
    ));
    drop(t);
    let t = open(dir.path(), AppendStore::Back);
    all_back(&t);
    assert!(seen(&t, dir.path()).is_empty());
}

#[test]
fn a_copy_goes_only_in_the_version_that_was_handed_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path(), AppendStore::On);
    let owed = || Debt {
        parity: true,
        dependencies: None,
    };
    write_owing(&t, vec![(row(1, 1), owed())]);
    let (slot, record) = t.batch(0, 1, Some(Lane::Fresh)).unwrap().pop().unwrap();
    assert!(slot > APPEND_SLOTS);
    write_owing(&t, vec![(gone(row(1, 1), 7), owed())]);
    t.discard_after_copy(slot, Lane::Fresh, &record)
        .unwrap_err();
    let (slot, record) = t.batch(0, 1, Some(Lane::Fresh)).unwrap().pop().unwrap();
    assert_eq!(record.deleted, Some(7));
    t.discard_after_copy(slot, Lane::Repair, &record)
        .unwrap_err();
    t.discard_after_copy(slot, Lane::Fresh, &record).unwrap();
    drop(t);
    let t = open(dir.path(), AppendStore::On);
    assert!(t.lookup(&id(1)).unwrap().is_none() && t.last().unwrap() == Cursor::default());
}

/// A deletion of `append.db` does not move with the clock: what jumped since counts against it.
#[test]
fn a_clock_set_forward_does_not_end_a_deletion_early() {
    let day = 86_400;
    let dir = tempfile::tempdir().unwrap();
    let mut t = open(dir.path(), AppendStore::On);
    let none = BTreeMap::new();
    t.note_members(&[1], &[1], &none).unwrap();
    // The first deleted before a jump of ten days: truly two hours old. The second older than a day by any clock.
    let at = [now() - 10 * day - 7200, now() - 12 * day];
    stored(&t, vec![gone(row(1, 1), at[0]), gone(row(2, 2), at[1])]);
    let (wall, mono) = t.clock.unwrap();
    t.clock = Some((wall - 10 * day, mono));
    t.note_members(&[1], &[1], &none).unwrap();
    let expire = |t: &mut Target| {
        t.db.execute("UPDATE __murm_contact SET clear=0", [])
            .unwrap();
        t.expire(&[1], &[1], &none).unwrap();
        while t.expire_more().unwrap() {}
    };
    expire(&mut t);
    let known = |t: &Target| [1, 2].map(|n| t.lookup(&id(n)).unwrap().is_some());
    assert_eq!(known(&t), [true, false]);
    // As `stray.db` has it once it is there.
    drop(t);
    let mut t = open(dir.path(), AppendStore::Back);
    all_back(&t);
    let moved = t.lookup(&id(1)).unwrap().unwrap().deleted.unwrap();
    assert_eq!(moved, at[0] + 10 * day);
    t.note_members(&[1], &[1], &none).unwrap();
    expire(&mut t);
    assert_eq!(known(&t), [true, false]);
}

#[test]
fn the_mark_is_there_before_the_first_row_and_until_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let (append, mark) = (dir.path().join("append.db"), dir.path().join(append::LOCK));
    let files = |yes: bool| assert_eq!((append.exists(), mark.exists()), (yes, yes));
    drop(open(dir.path(), AppendStore::Off));
    files(false);
    drop(open(dir.path(), AppendStore::Back));
    files(false);
    let t = open(dir.path(), AppendStore::On);
    files(true);
    stored(&t, vec![row(1, 1), gone(row(2, 2), 1_800_000_000)]);
    drop(t);
    // Not named any more, though rows are there: they go back, and none is lost.
    let t = open(dir.path(), AppendStore::Off);
    files(true);
    assert_eq!(seen(&t, dir.path()).len(), 1);
    stored(&t, vec![row(3, 3)]);
    assert_eq!(t.there(3).unwrap(), There::Row);
    all_back(&t);
    assert!(!mark.exists());
    assert_eq!(seen(&t, dir.path()).len(), 2);
    drop(t);
    // Meanwhile another version runs on `stray.db` alone: what it lets go of does not come back from `append.db`.
    let db = Connection::open(dir.path().join("stray.db")).unwrap();
    db.execute_batch("DELETE FROM records; DELETE FROM message")
        .unwrap();
    let t = open(dir.path(), AppendStore::On);
    files(true);
    assert!(seen(&t, dir.path()).is_empty() && t.last().unwrap() == Cursor::default());
    drop(t);
    drop(open(dir.path(), AppendStore::Back));
    // One of a real backup.
    fs::write(&mark, "an Oy backup snapshot").unwrap();
    for state in [AppendStore::On, AppendStore::Off] {
        assert!(try_open(dir.path(), state).is_err());
    }
    assert_eq!(fs::read_to_string(&mark).unwrap(), "an Oy backup snapshot");
}

/// The store as 0.7.7 left it: the same file under its name, its tables of rows, and the text of its mark.
fn as_0_7_7(dir: &Path) {
    let db = Connection::open(dir.join("append.db")).unwrap();
    let names: Vec<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'row_[0-9]*'")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
        .unwrap();
    assert!(!names.is_empty());
    for name in names {
        let was = name.replace("row_", "yo_");
        db.execute_batch(&format!("ALTER TABLE {name} RENAME TO {was}"))
            .unwrap();
    }
    db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .unwrap();
    drop(db);
    fs::rename(dir.join("append.db"), dir.join("yo.db")).unwrap();
    append::remove(dir, "append.db").unwrap();
    fs::write(dir.join(append::LOCK), append::EARLIER_TEXT).unwrap();
}

/// Rows in the file of 0.7.7: no start without them, whatever the state, nor an archive, and that version goes on with
/// all it had. Once its store ended, what it left goes, also where it was killed before its mark went.
#[test]
fn a_store_of_0_7_7_that_holds_rows_is_refused_and_an_ended_one_goes() {
    let dir = tempfile::tempdir().unwrap();
    let (earlier, mark) = (dir.path().join("yo.db"), dir.path().join(append::LOCK));
    let t = open(dir.path(), AppendStore::On);
    stored(
        &t,
        vec![row(1, 1), row(2, 2), gone(row(3, 3), 1_800_000_000)],
    );
    drop(t);
    as_0_7_7(dir.path());
    let was = fs::read(&earlier).unwrap();
    for state in [AppendStore::Off, AppendStore::On, AppendStore::Back] {
        let refused = try_open(dir.path(), state).err().unwrap();
        assert_eq!(refused.kind(), std::io::ErrorKind::PermissionDenied);
        assert!(
            refused.to_string().contains("yo.db holds rows"),
            "{refused}"
        );
    }
    assert!(crate::check_append_store(dir.path()).is_err());
    let refused = append::AppendRows::read(dir.path()).err().unwrap();
    assert!(
        refused.to_string().contains("yo.db holds rows"),
        "{refused}"
    );
    // As it was, and known for no backup: the application lets it through to the refusal above.
    assert!(fs::read(&earlier).unwrap() == was && !dir.path().join("append.db").exists());
    assert_eq!(fs::read_to_string(&mark).unwrap(), append::EARLIER_TEXT);
    assert!(append::holds(dir.path()) && !append::locks(dir.path()));

    let db = Connection::open(&earlier).unwrap();
    db.execute("INSERT INTO mark VALUES('void',1)", []).unwrap();
    drop(db);
    let none = append::AppendRows::read(dir.path()).unwrap();
    let empty = Connection::open_in_memory().unwrap();
    assert_eq!(none.into_copy(&empty).unwrap(), 0);
    drop(none);
    drop(open(dir.path(), AppendStore::Off));
    assert!(!earlier.exists() && !mark.exists());
    // The mark of this version is never the text 0.7.7 takes for its own: it would remove it, and start without the rows.
    fs::write(&mark, append::EARLIER_TEXT).unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, vec![row(4, 4)]);
    assert!(append::locks(dir.path()));
    assert_ne!(fs::read_to_string(&mark).unwrap(), append::EARLIER_TEXT);
}

/// A sweep under way, or a handover, goes through the rows: none moves past it.
#[test]
fn rows_go_back_only_while_nobody_goes_through_them() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    a_row_behind(&t);
    drop(t);
    let mut t = open(dir.path(), AppendStore::Back);
    let here = |t: &Target| t.append_store().unwrap().counts().0;
    t.start_sweep(b"plan").unwrap();
    t.tend();
    assert_eq!((here(&t), t.there(1).unwrap()), (6, There::Nothing));
    assert!(!t.moved());
    t.save_repair_view(b"view").unwrap();
    t.draining = true;
    t.tend();
    assert_eq!(t.there(1).unwrap(), There::Nothing);
    t.draining = false;
    t.tend();
    assert_eq!(t.there(1).unwrap(), There::Row);
    // The lanes are told of what is owed for them there: once each time.
    assert!(t.moved() && !t.moved());
    while t.tend() {}
    t.moved();
    t.tend();
    assert!(!t.moved());
}

/// A commit of `append.db` that fails: refused, nothing of it stays, and the next one works. What goes to `stray.db` is
/// stored all the same.
#[test]
fn a_write_append_db_cannot_take_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, vec![row(1, 1)]);
    let mut events = t.events.subscribe("message");
    let store = t.append_store().unwrap();
    for how in ["commit", "full"] {
        store.fail(Some(how));
        // Enough of them to need another page.
        let batch = (100..300)
            .map(|n| row(n, n))
            .chain([row(format!("odd-{how}"), 9)]);
        let mut answers = write(&t, batch.collect());
        answers.pop().unwrap().unwrap();
        assert!(answers.iter().all(Result::is_err), "{how}");
        assert!(write(&t, vec![gone(row(1, 1), 7)])[0].is_err() || how == "full");
        store.fail(None);
        assert_eq!(events.try_recv().unwrap().id, format!("odd-{how}"));
        if how == "commit" {
            assert!(events.try_recv().is_err());
            assert_eq!(seen(&t, dir.path()).len(), 2);
            assert!(t.lookup(&id(100)).unwrap().is_none());
        }
    }
    stored(&t, (100..300).map(|n| row(n, n)).collect());
    let rows = seen(&t, dir.path());
    drop(t);
    let t = open(dir.path(), AppendStore::On);
    assert_eq!(seen(&t, dir.path()), rows);
    assert!(rows.iter().filter(|r| r.0 != "1").count() == 202);
}

/// Gone back to `stray.db` and let go of there: neither its row still here nor the note that it went brings it back.
#[test]
fn what_went_back_and_was_let_go_of_stays_away() {
    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path(), AppendStore::On));
    let mut t = open(dir.path(), AppendStore::On);
    stored(&t, vec![row(1, 1), gone(row(2, 2), 7), row(3, 3)]);
    drop(t);
    t = open(dir.path(), AppendStore::Back);
    t.tend();
    assert_eq!(t.there(1).unwrap(), There::Row);
    t.discard(&id(1), None, false).unwrap();
    t.discard(&id(2), Some(7), false).unwrap();
    assert_eq!(seen(&t, dir.path()).len(), 1);
    drop(t);
    let t = open(dir.path(), AppendStore::Back);
    assert_eq!(seen(&t, dir.path()).len(), 1);
    assert!(t.lookup(&id(1)).unwrap().is_none() && t.lookup(&id(2)).unwrap().is_none());
}

/// An event only for what changed: a new row, and the end of one that lived. Not for the same again, a later deletion, or
/// one of an id never seen here.
#[test]
fn a_repeat_or_an_unknown_deletion_has_no_event() {
    for state in [AppendStore::Off, AppendStore::On, AppendStore::Back] {
        let dir = tempfile::tempdir().unwrap();
        // The same rows in `append.db` first, with the last state.
        let t = open(
            dir.path(),
            if state == AppendStore::Back {
                AppendStore::On
            } else {
                state
            },
        );
        let mut events = t.events.subscribe("message");
        stored(&t, vec![row(1, 1), row(2, 2)]);
        for _ in 0..2 {
            assert_eq!(events.try_recv().unwrap().kind, RowEventKind::Inserted);
        }
        drop(t);
        let t = open(dir.path(), state);
        let mut events = t.events.subscribe("message");
        let count = |events: &mut crate::RowEvents| {
            let mut n = 0;
            while events.try_recv().is_ok() {
                n += 1;
            }
            n
        };
        for (rows, wanted) in [
            (vec![row(1, 1), row(2, 2)], 0),
            (vec![gone(row(7, 7), 5)], 0),
            (vec![gone(row(7, 7), 5), gone(row(7, 7), 9)], 0),
            (vec![gone(row(1, 1), 5)], 1),
            (vec![gone(row(1, 1), 5)], 0),
            (vec![gone(row(1, 1), 9)], 0),
            (vec![gone(row(1, 1), 3), row(1, 1)], 0),
            // All of it in one batch.
            (
                vec![row(8, 8), row(8, 8), gone(row(8, 8), 5), gone(row(8, 8), 6)],
                2,
            ),
        ] {
            let what = format!("{state:?} {rows:?}");
            write(&t, rows);
            assert_eq!(count(&mut events), wanted, "{what}");
        }
    }
}

/// One write, and what waits while it is written.
fn behind(t: &Target, first: Record, waiting: Vec<Record>) {
    let mut answers = Vec::new();
    let mut all = std::iter::once(first)
        .chain(waiting)
        .map(|record| {
            let (reply, answer) = oneshot::channel();
            answers.push(answer);
            Write {
                record,
                columns: None,
                parity: false,
                dependencies: None,
                reply,
            }
        })
        .collect::<std::collections::VecDeque<_>>();
    let first = all.pop_front().unwrap();
    t.foreground_batch(vec![first], || all.pop_front());
    assert!(all.is_empty(), "left behind: {}", all.len());
    for mut a in answers {
        a.try_recv().unwrap().unwrap().require_stored().unwrap();
    }
}
/// The writer takes what waits along with a batch (`foreground_batch`). Whatever that batch is of, each id goes to its
/// own store: a row the same again is there once, and a deletion ends it.
#[test]
fn what_waits_behind_rows_of_stray_db_goes_to_its_own_store() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, vec![row(1, 1), row(2, 2)]);
    let mut events = t.events.subscribe("message");
    let ids = || -> Vec<String> { seen(&t, dir.path()).into_iter().map(|r| r.0).collect() };
    behind(
        &t,
        row("odd-1", 9),
        vec![row(1, 1), row("odd-2", 10), row(3, 3)],
    );
    assert_eq!(ids(), ["1", "2", "3", "odd-1", "odd-2"]);
    assert_eq!(t.append_store().unwrap().counts().0, 3);
    behind(
        &t,
        row("odd-3", 11),
        vec![gone(row(2, 2), 7), gone(row("odd-1", 9), 7)],
    );
    assert_eq!(ids(), ["1", "3", "odd-2", "odd-3"]);
    assert_eq!(t.lookup(&id(2)).unwrap().unwrap().deleted, Some(7));
    let mut told = Vec::new();
    while let Ok(e) = events.try_recv() {
        told.push((e.id, e.kind == RowEventKind::Inserted));
    }
    told.sort();
    let wanted = [
        ("2", false),
        ("3", true),
        ("odd-1", false),
        ("odd-1", true),
        ("odd-2", true),
        ("odd-3", true),
    ];
    assert_eq!(told, wanted.map(|(id, new)| (id.to_owned(), new)));
}

/// Every tombstone goes that may.
fn expire_all(t: &mut Target) {
    t.clear_copy_work().unwrap();
    while t.tend() {}
    let none = BTreeMap::new();
    t.note_members(&[1], &[1], &none).unwrap();
    t.db.execute("UPDATE __murm_contact SET clear=0", [])
        .unwrap();
    t.expire(&[1], &[1], &none).unwrap();
    while t.expire_more().unwrap() {}
}
/// A confirmed deletion that waited behind a row of `stray.db` ends its row: at once, after a start, and also when nothing
/// says any more that it was deleted.
#[test]
fn a_deletion_behind_rows_of_stray_db_holds() {
    let mut shown = Vec::new();
    for expires in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut t = open(dir.path(), AppendStore::On);
        stored(&t, vec![row(1, 1), row(2, 2)]);
        behind(&t, row("odd-1", 9), vec![gone(row(2, 2), 7)]);
        let mut look = |t: &Target, when: &str| {
            let ids: Vec<String> = seen(t, dir.path()).into_iter().map(|r| r.0).collect();
            if ids != ["1", "odd-1"] {
                shown.push(format!("{when}: {ids:?}"));
            }
        };
        look(&t, "confirmed");
        if expires {
            expire_all(&mut t);
            assert!(
                t.lookup(&id(2))
                    .unwrap()
                    .is_none_or(|r| r.deleted.is_none())
            );
            look(&t, "its tombstone expired");
        }
        t.flush_append().unwrap();
        drop(t);
        let when = if expires {
            "expired, and a start"
        } else {
            "a start"
        };
        look(&open(dir.path(), AppendStore::On), when);
    }
    assert!(shown.is_empty(), "deleted and there: {shown:#?}");
}
/// Ids in both stores, as a write past the choice of the store left them: a start settles each to one row or none, the
/// deletion of either before a row, and the row of `stray.db` before that of `append.db`. So it stays, whichever way
/// the table goes from there.
#[test]
fn what_lies_in_both_stores_settles_to_one() {
    for state in [AppendStore::On, AppendStore::Back] {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut elsewhere = row(5, 5);
        elsewhere.aliases.clear();
        let append = open(a.path(), AppendStore::On);
        stored(&append, [1, 2, 3, 4, 5, 7].map(|n| row(n, n)).into());
        stored(&append, vec![gone(row(4, 4), 7), gone(row(7, 7), 7)]);
        assert_eq!(append.append_store().unwrap().counts().0, 4);
        // Only here it is known that node 2 still has to hear of this deletion.
        append.clear_copy_work().unwrap();
        let debt = Debt {
            parity: true,
            dependencies: Some((vec![], vec![2])),
        };
        for a in write_owing(&append, vec![(gone(row(4, 4), 7), debt)]) {
            a.unwrap().require_stored().unwrap();
        }
        append.flush_append().unwrap();
        drop(append);
        let stray = open(b.path(), AppendStore::Off);
        stored(
            &stray,
            vec![row(1, 1), row(2, 2), row(4, 4), elsewhere.clone()],
        );
        stored(&stray, vec![row(6, 6), row(7, 7)]);
        stored(&stray, vec![gone(row(2, 2), 7), gone(row(7, 7), 9)]);
        stray.clear_copy_work().unwrap();
        drop(stray);
        for end in ["", "-wal"] {
            let name = format!("append.db{end}");
            if a.path().join(&name).exists() {
                fs::copy(a.path().join(&name), b.path().join(&name)).unwrap();
            }
        }
        let check = |t: &Target, deletions: bool, when: &str| {
            let rows = seen(t, b.path());
            let ids: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
            assert_eq!(ids, ["1", "3", "5", "6"], "{state:?} {when}");
            let there = t.lookup(&id(5)).unwrap().unwrap();
            assert_eq!(there.aliases, elsewhere.aliases, "{state:?} {when}");
            for n in [2, 4, 7] {
                let deleted = t.lookup(&id(n)).unwrap().map(|r| r.deleted.is_some());
                assert_eq!(deleted, deletions.then_some(true), "{state:?} {when}: {n}");
            }
        };
        let mut t = open(b.path(), state);
        check(&t, true, "after a start");
        // What stays of an id that was in both waits for a check with all its holders; the others owe nothing.
        let (mut at, mut work) = (Cursor::default(), Vec::new());
        loop {
            let page = t.placements(at, i64::MAX, 5).unwrap();
            let Some(last) = page.last() else { break };
            at.pass(last.slot);
            for p in page {
                let there = split(&[p.slot]).1.is_empty();
                let id = p.record.id().to_owned();
                work.push((id, there && p.lane.is_some(), p.due));
            }
        }
        let queued: BTreeSet<&str> = work.iter().filter(|w| w.1).map(|w| w.0.as_str()).collect();
        assert_eq!(queued, ["1", "2", "4", "5"].into(), "{state:?}");
        let owed = work.iter().any(|w| w.0 == "4" && w.2.contains(&2));
        assert!(owed, "{state:?}: node 2 does not hear of the deletion");
        drop(t);
        t = open(b.path(), state);
        check(&t, true, "after a second one");
        if state == AppendStore::Back {
            all_back(&t);
            check(&t, true, "all in stray.db");
            drop(t);
            t = open(b.path(), AppendStore::Off);
            check(&t, true, "without append.db");
        }
        // What went to `stray.db` is noted here for a while, and until then no deletion there may go.
        let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while t.keeps_tombs() {
            t.tend();
            assert!(std::time::Instant::now() < end, "never settled");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        expire_all(&mut t);
        check(&t, false, "their tombstones expired");
        t.flush_append().unwrap();
        drop(t);
        check(&open(b.path(), state), false, "a start after that");
    }
}
/// The next way past the choice of the store does not stay unseen.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "whose id append.db has")]
fn a_write_for_the_wrong_store_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, vec![row(1, 1)]);
    let (reply, _answer) = oneshot::channel();
    let write = Write {
        record: row(1, 1),
        columns: None,
        parity: false,
        dependencies: None,
        reply,
    };
    t.write_old(vec![write], || None);
}

/// Records of `stray.db` without their row, and rows without a record.
fn halves(dir: &Path) -> Vec<String> {
    let db = Connection::open(dir.join("stray.db")).unwrap();
    let mut s = db
        .prepare(
            "SELECT 'record '||CAST(substr(CAST(r.id AS BLOB),9) AS TEXT) FROM records r WHERE r.deleted IS NULL
              AND NOT EXISTS(SELECT 1 FROM message m WHERE 'message'||char(0)||m.id=r.id)
             UNION ALL SELECT 'row '||m.id FROM message m
              WHERE NOT EXISTS(SELECT 1 FROM records r WHERE r.id='message'||char(0)||m.id)",
        )
        .unwrap();
    let found = s.query_map([], |r| r.get(0)).unwrap();
    found.map(|half| half.unwrap()).collect()
}
/// A connection that may hold its view.
fn holder(t: &Target, dir: &Path) -> Connection {
    let path = dir.join("stray.db");
    let db = Connection::open(&path).unwrap();
    t.append_store().unwrap().attach(&db, &path).unwrap();
    db
}
fn ids_in(db: &Connection) -> Vec<String> {
    let mut s = db.prepare("SELECT id FROM message ORDER BY id").unwrap();
    let ids = s.query_map([], |r| r.get(0)).unwrap();
    ids.map(|id| id.unwrap()).collect()
}
/// Row 1: there once or not at all, whole in its store, and with what is owed for it to node 2.
fn once(t: &Target, dir: &Path, there: bool, owed: bool, what: &str) {
    let rows = seen(t, dir).into_iter().filter(|r| r.0 == "1").count();
    assert_eq!(rows, usize::from(there), "{what}: so often in the table");
    assert_eq!(halves(dir), [""; 0], "{what}");
    let found = t.lookup(&id(1)).unwrap();
    assert_eq!(found.is_some_and(|r| r.deleted.is_none()), there, "{what}");
    let (mut at, mut records) = (Cursor::default(), Vec::new());
    loop {
        let page = t.placements(at, i64::MAX, 5).unwrap();
        let Some(last) = page.last() else { break };
        at.pass(last.slot);
        let of = page.into_iter().filter(|p| p.record.id() == "1");
        records.extend(of.filter(|p| p.record.deleted.is_none()).map(|p| p.due));
    }
    let wanted = there.then(|| if owed { vec![2] } else { vec![] });
    assert_eq!(records, Vec::from_iter(wanted), "{what}: its record");
}
fn owing(parity: bool) -> Debt {
    Debt {
        parity,
        dependencies: Some((vec![2], vec![2])),
    }
}
fn again(t: &Target) {
    let answer = write_owing(t, vec![(row(1, 1), owing(false))]).remove(0);
    answer.unwrap().require_stored().unwrap();
}
fn image(from: &Path, to: &Path) {
    for file in [
        "stray.db",
        "stray.db-wal",
        "append.db",
        "append.db-wal",
        append::LOCK,
    ] {
        if from.join(file).exists() {
            fs::copy(from.join(file), to.join(file)).unwrap();
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    Not,
    BeforeItsDeletion,
    AfterIt,
}

/// An id deleted in `append.db` comes again: refused while its deletion holds, and taken after that, before and after
/// each step that cleans up. No step takes the new row for the old one, nor does a start after a crash at any of them.
#[test]
fn a_deleted_id_comes_again_between_the_steps_that_clean_up() {
    use std::sync::{Arc, Mutex, atomic::AtomicBool, atomic::Ordering::SeqCst};
    let (mut starts, mut steps) = (0, BTreeSet::new());
    for held in [Held::Not, Held::BeforeItsDeletion, Held::AfterIt] {
        for before in 0..8 {
            let what = format!("{held:?}, {before} steps before");
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("live");
            fs::create_dir(&dir).unwrap();
            let mut t = open(&dir, AppendStore::On);
            // So that its segment gives the other one away.
            stored(&t, [1, 8].map(|n| row(n, n)).into());
            t.append_store().unwrap().close_segment();
            stored(&t, [2, 3, 4].map(|n| row(n, n)).into());
            let reader = holder(&t, &dir);
            if held == Held::BeforeItsDeletion {
                reader.execute_batch("SELECT append_hold()").unwrap();
            }
            stored(&t, vec![gone(row(1, 1), 7)]);
            if held == Held::AfterIt {
                reader.execute_batch("SELECT append_hold()").unwrap();
            }
            t.append_store().unwrap().close_segment();
            stored(&t, vec![row(5, 5)]);
            let images = Arc::new(Mutex::new(Vec::new()));
            let there = Arc::new(AtomicBool::new(false));
            let (all, now, from, to) = (
                images.clone(),
                there.clone(),
                dir.clone(),
                root.path().to_owned(),
            );
            t.at_step(Some(Box::new(move |step| {
                let mut all = all.lock().unwrap();
                let at = to.join(all.len().to_string());
                fs::create_dir(&at).unwrap();
                image(&from, &at);
                all.push((at, now.load(SeqCst), step));
            })));
            let refused = |t: &Target| {
                let answer = write_owing(t, vec![(row(1, 1), owing(true))]).remove(0);
                assert!(answer.is_err(), "{what}: taken though deleted");
                once(t, &dir, false, false, &what);
            };
            refused(&t);
            if held == Held::BeforeItsDeletion {
                // Whoever stands before the deletion reads the row still, and until then the deletion stays.
                expire_all(&mut t);
                assert!(t.append_store().unwrap().gone(1), "{what}");
                refused(&t);
                assert_eq!(ids_in(&reader), ["1", "2", "3", "4", "8"], "{what}");
                reader.execute_batch("SELECT append_let_go()").unwrap();
            }
            t.clear_copy_work().unwrap();
            for _ in 0..before / 2 {
                t.tend();
            }
            refused(&t);
            expire_all(&mut t);
            assert!(!t.append_store().unwrap().gone(1), "{what}");
            once(&t, &dir, false, false, &what);
            for _ in 0..before {
                t.append_store().unwrap().close_segment();
                t.tend();
            }
            // On the disk with the first step after it.
            there.store(true, SeqCst);
            again(&t);
            once(&t, &dir, true, true, &what);
            for n in 0..12 {
                if n % 4 == 1 {
                    t.append_store().unwrap().close_segment();
                }
                t.tend();
                once(&t, &dir, true, true, &what);
            }
            if held == Held::AfterIt {
                assert_eq!(ids_in(&reader), ["2", "3", "4", "8"], "{what}");
                reader.execute_batch("SELECT append_let_go()").unwrap();
            }
            while t.tend() {}
            once(&t, &dir, true, true, &what);
            expire_all(&mut t);
            once(&t, &dir, true, false, &what);
            t.at_step(None);
            drop(t);
            for (n, (at, there, step)) in images.lock().unwrap().drain(..).enumerate() {
                let what = format!("{what}, killed at step {n}, {step}");
                steps.insert(step);
                let count = |t: &Target| {
                    let rows = seen(t, &at).into_iter().filter(|r| r.0 == "1").count();
                    assert_eq!(rows, usize::from(there), "{what}");
                    assert_eq!(halves(&at), [""; 0], "{what}");
                };
                count(&open(&at, AppendStore::On));
                let t = open(&at, AppendStore::Back);
                count(&t);
                all_back(&t);
                count(&t);
                drop(t);
                count(&open(&at, AppendStore::Off));
                starts += 3;
            }
        }
    }
    println!("{starts} starts after a crash, at {steps:?}");
    assert!(steps.len() > 3 && starts > 100, "{starts} at {steps:?}");
}

/// Deletes are collected here: rows of `stray.db` that are deleted lie there until `Target::collect`, which knows them by
/// id. One that comes again in the other store is not taken by it.
#[test]
fn a_deleted_id_that_comes_again_in_the_other_store_outlives_the_clean_up() {
    let odd = |n: u64| row(format!("odd-{n}"), n);
    // After these, deletes wait to be collected.
    let many = |t: &Target| {
        stored(t, (10..16).map(odd).collect());
        stored(t, (10..16).map(|n| gone(odd(n), 7)).collect());
        assert!(t.collect_due().is_some());
    };
    // And as a start finds it that comes now.
    let check = |t: &Target, dir: &Path, there: bool, what: &str| {
        once(t, dir, there, there, what);
        let killed = tempfile::tempdir().unwrap();
        image(dir, killed.path());
        for state in [AppendStore::On, AppendStore::Back] {
            let t = open_as(killed.path(), state, true).unwrap();
            let rows = seen(&t, killed.path()).into_iter().filter(|r| r.0 == "1");
            assert_eq!(
                rows.count(),
                usize::from(there),
                "{what}, killed: {state:?}"
            );
            assert_eq!(halves(killed.path()), [""; 0], "{what}, killed: {state:?}");
        }
    };
    // From `stray.db` to `append.db`.
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let t = open_as(dir, AppendStore::Off, true).unwrap();
    stored(&t, vec![row(1, 1)]);
    drop(t);
    let mut t = open_as(dir, AppendStore::On, true).unwrap();
    many(&t);
    stored(&t, vec![gone(row(1, 1), 7)]);
    check(&t, dir, false, "deleted there");
    t.discard(&id(1), Some(7), false).unwrap();
    check(&t, dir, false, "its deletion let go of there");
    again(&t);
    assert!(t.append_store().unwrap().knows(1));
    check(&t, dir, true, "again, here");
    t.collect().unwrap();
    check(&t, dir, true, "again, here, and collected there");
    while t.tend() {}
    t.flush_append().unwrap();
    drop(t);
    check(
        &open_as(dir, AppendStore::On, true).unwrap(),
        dir,
        true,
        "a start",
    );

    // From `append.db` to `stray.db`.
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let t = open_as(dir, AppendStore::On, true).unwrap();
    stored(&t, vec![row(1, 1), row(2, 2)]);
    t.flush_append().unwrap();
    drop(t);
    let mut t = open_as(dir, AppendStore::Back, true).unwrap();
    many(&t);
    stored(&t, vec![gone(row(1, 1), 7)]);
    assert!(t.append_store().unwrap().gone(1));
    check(&t, dir, false, "deleted here");
    all_back(&t);
    check(&t, dir, false, "its deletion given back");
    t.discard(&id(1), Some(7), false).unwrap();
    check(&t, dir, false, "its deletion let go of there");
    again(&t);
    assert!(!t.append_store().unwrap().knows(1));
    check(&t, dir, true, "again, there");
    t.collect().unwrap();
    check(&t, dir, true, "again, there, and collected");
    while t.tend() {}
    check(&t, dir, true, "again, there, and nothing left to do");
}
/// KNOWN FAULT of `stray.db` alone, since 0.7.6: `Target::collect` takes by id also the row that came again. Red until its fix
/// is in here.
#[test]
fn a_deleted_id_that_comes_again_in_stray_db_outlives_the_clean_up() {
    let odd = |n: u64| row(format!("odd-{n}"), n);
    for state in [AppendStore::Off, AppendStore::Back] {
        let dir = tempfile::tempdir().unwrap();
        let mut t = open_as(dir.path(), AppendStore::Off, true).unwrap();
        stored(&t, vec![row(1, 1)]);
        if state == AppendStore::Back {
            drop(t);
            t = open_as(dir.path(), state, true).unwrap();
        }
        stored(&t, (10..16).map(odd).collect());
        stored(&t, (10..16).map(|n| gone(odd(n), 7)).collect());
        stored(&t, vec![gone(row(1, 1), 7)]);
        t.discard(&id(1), Some(7), false).unwrap();
        again(&t);
        once(&t, dir.path(), true, true, "again");
        t.collect().unwrap();
        once(&t, dir.path(), true, true, "again, and collected");
    }
}

/// A held view sees a row of `stray.db` once also when it goes there, comes in `append.db`, and is deleted there; and a
/// view that begins while it changes the store sees it once.
#[test]
fn a_view_sees_a_row_once_that_changes_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::Off);
    stored(&t, vec![row(1, 1), row(2, 2)]);
    drop(t);
    let mut t = open(dir.path(), AppendStore::On);
    let db = holder(&t, dir.path());
    db.execute_batch("SELECT append_hold()").unwrap();
    assert_eq!(ids_in(&db), ["1", "2"]);
    t.discard(&id(1), None, false).unwrap();
    assert_eq!(ids_in(&db), ["1", "2"], "let go of there");
    stored(&t, vec![row(1, 1)]);
    assert!(t.append_store().unwrap().knows(1));
    assert_eq!(ids_in(&db), ["1", "2"], "come here");
    stored(&t, vec![gone(row(1, 1), 7)]);
    assert_eq!(ids_in(&db), ["1", "2"], "deleted here");
    db.execute_batch("SELECT append_let_go()").unwrap();
    assert_eq!(ids_in(&db), ["2"]);

    let changes = std::rc::Rc::new(std::cell::RefCell::new(t));
    let t = changes.clone();
    append::tests::BETWEEN.set(Some(Box::new(move || {
        let mut t = t.borrow_mut();
        t.discard(&id(2), None, false).unwrap();
        stored(&t, vec![row(2, 2)]);
    })));
    assert_eq!(ids_in(&db), ["2"], "while it changes the store");
    let t = changes.clone();
    append::tests::BETWEEN.set(Some(Box::new(move || {
        stored(&t.borrow(), vec![gone(row(2, 2), 7)]);
    })));
    assert_eq!(ids_in(&db), [""; 0], "while it is deleted");
}

/// The way back breaks off with the rows on the disk there and not noted here: they are in both. What is deleted, released
/// or let go of then is so for good, what is written again is there once, also after a crash in between.
#[test]
fn a_row_half_way_back_is_one_row_to_whoever_changes_it() {
    for crash in [false, true] {
        let live = tempfile::tempdir().unwrap();
        let t = open(live.path(), AppendStore::On);
        stored(&t, (1..6).map(|n| row(n, n)).collect());
        t.flush_append().unwrap();
        drop(t);
        let mut t = open(live.path(), AppendStore::Back);
        t.append_store().unwrap().fail(Some("commit"));
        t.tend();
        for n in 1..6 {
            assert_eq!(t.there(n).unwrap(), There::Row);
            assert!(t.append_store().unwrap().knows(n), "in both");
        }
        let ids = |t: &Target, dir: &Path| -> Vec<String> {
            seen(t, dir).into_iter().map(|r| r.0).collect()
        };
        // Refused as long as it cannot be noted; what `append.db` has nothing to do with is stored.
        assert!(write(&t, vec![gone(row(1, 1), 7)])[0].is_err());
        assert!(t.discard(&id(3), None, false).is_err());
        stored(&t, vec![row(6, 6), row("odd-1", 9)]);
        let all = ["1", "2", "3", "4", "5", "6", "odd-1"];
        assert_eq!(ids(&t, live.path()), all);
        t.append_store().unwrap().fail(None);

        stored(&t, vec![gone(row(1, 1), 7), row(4, 4)]);
        t.discard(&id(2), None, true).unwrap();
        t.discard(&id(3), None, false).unwrap();
        // Deleted, its deletion let go of, and there once more.
        stored(&t, vec![gone(row(5, 5), 7)]);
        t.discard(&id(5), Some(7), false).unwrap();
        stored(&t, vec![row(5, 5)]);
        let check = |t: &Target, dir: &Path, what: &str| {
            let what = format!("{what}, crash {crash}");
            assert_eq!(ids(t, dir), ["4", "5", "6", "odd-1"], "{what}");
            assert_eq!(halves(dir), [""; 0], "{what}");
            let one = t.lookup(&id(1)).unwrap().unwrap();
            assert_eq!(one.deleted, Some(7), "{what}");
            assert!(t.released(&id(2)).unwrap(), "{what}");
            assert!(t.lookup(&id(3)).unwrap().is_none(), "{what}");
        };
        check(&t, live.path(), "changed");
        let killed = tempfile::tempdir().unwrap();
        let mut dir = live.path();
        if crash {
            image(live.path(), killed.path());
            dir = killed.path();
            t = open(dir, AppendStore::Back);
        }
        check(&t, dir, "goes on");
        all_back(&t);
        check(&t, dir, "all there");
        drop(t);
        check(&open(dir, AppendStore::Off), dir, "without append.db");
    }
}

/// As in `stray.rs` for collected deletes: a row whose deletion was let go of comes once more before the file is rid of the
/// one before. It outlives what cleans up, a stop and a crash; and deleted again, it goes.
#[test]
fn a_row_that_comes_again_outlives_a_stop_and_a_crash_here_too() {
    for stopped in [true, false] {
        for next in [AppendStore::On, AppendStore::Back] {
            let live = tempfile::tempdir().unwrap();
            let mut t = open(live.path(), AppendStore::On);
            stored(&t, [1, 2, 3].map(|n| row(n, n)).into());
            stored(&t, vec![gone(row(1, 1), 1_000), gone(row(2, 2), 1_000)]);
            t.discard(&id(1), Some(1_000), false).unwrap();
            stored(&t, vec![row(1, 1)]);
            let killed = tempfile::tempdir().unwrap();
            let mut dir = live.path();
            let why = format!("stopped {stopped}, then {next:?}");
            let rows = |t: &Target, dir: &Path| -> Vec<String> {
                seen(t, dir).into_iter().map(|r| r.0).collect()
            };
            if stopped {
                while t.tend() {}
                t.flush_append().unwrap();
                assert!(!t.append_store().unwrap().unsettled());
                assert_eq!(rows(&t, dir), ["1", "3"], "{why}");
            } else {
                image(live.path(), killed.path());
                dir = killed.path();
            }
            drop(t);
            let t = open(dir, next);
            assert_eq!(rows(&t, dir), ["1", "3"], "{why}");
            let (mut at, mut all) = (Cursor::default(), 0);
            loop {
                let page = t.batch(at, 10, None).unwrap();
                let Some((slot, _)) = page.last() else { break };
                at.pass(*slot);
                all += page.len();
            }
            assert_eq!(all, 3, "{why}");
            let refused = |n: u64| {
                let answer = write_owing(&t, vec![(row(n, n), owing(true))]).remove(0);
                assert!(answer.is_err(), "{why}: {n}");
            };
            refused(2);
            stored(&t, vec![gone(row(1, 1), 2_000)]);
            while t.tend() {}
            t.collect().unwrap();
            assert_eq!(rows(&t, dir), ["3"], "{why}");
            refused(1);
            t.flush_append().unwrap();
            drop(t);
            assert_eq!(rows(&open(dir, next), dir), ["3"], "{why}");
        }
    }
}

/// What a power cut leaves: `append.db` syncs each commit, `stray.db` loses all since the last one that was synced.
fn power_cut(from: &Path, to: &Path) {
    image(from, to);
    let wal = to.join("stray.db-wal");
    if wal.exists() {
        let file = fs::File::options().write(true).open(&wal).unwrap();
        let safe = testing::safe(&from.join("stray.db"));
        assert!(safe <= file.metadata().unwrap().len());
        file.set_len(safe).unwrap();
    }
}
/// An id deleted in `stray.db`, its tombstone let go of or expired, and put again. A power cut takes the last commits of
/// `stray.db`. With that alone the put goes with them. With `append.db` the put was synced: it must not meet a
/// tombstone that was gone when it was confirmed.
#[test]
fn a_power_cut_brings_no_deletion_back_over_a_row_confirmed_after_it() {
    for expires in [false, true] {
        for state in [AppendStore::Off, AppendStore::On] {
            let dir = tempfile::tempdir().unwrap();
            let t = open(dir.path(), AppendStore::Off);
            stored(&t, vec![row(1, 1), row(2, 2)]);
            stored(&t, vec![gone(row(1, 1), 7)]);
            drop(t);
            let mut t = open(dir.path(), state);
            if expires {
                expire_all(&mut t);
            } else {
                t.discard(&id(1), Some(7), false).unwrap();
            }
            assert!(t.lookup(&id(1)).unwrap().is_none());
            stored(&t, vec![row(1, 1)]);
            let cut = tempfile::tempdir().unwrap();
            power_cut(dir.path(), cut.path());
            let t = open(cut.path(), state);
            let found = t.lookup(&id(1)).unwrap().map(|r| r.deleted);
            let wanted = if state == AppendStore::On {
                None
            } else {
                Some(7)
            };
            assert_eq!(found, Some(wanted), "{state:?}, expires {expires}");
            assert_eq!(halves(cut.path()), [""; 0]);
        }
    }
}

/// The same with a run before the first start with `On` that was killed: what it let go of last is on no disk yet.
#[test]
fn a_power_cut_brings_back_no_deletion_that_a_killed_run_let_go_of() {
    let root = tempfile::tempdir().unwrap();
    let dirs = ["first", "killed", "cut"].map(|name| root.path().join(name));
    for dir in &dirs {
        fs::create_dir(dir).unwrap();
    }
    let t = open(&dirs[0], AppendStore::Off);
    stored(&t, vec![row(1, 1)]);
    stored(&t, vec![gone(row(1, 1), 7)]);
    drop(t);
    let mut t = open(&dirs[0], AppendStore::Off);
    t.discard(&id(1), Some(7), false).unwrap();
    image(&dirs[0], &dirs[1]);
    let t = open(&dirs[1], AppendStore::On);
    assert!(t.lookup(&id(1)).unwrap().is_none());
    stored(&t, vec![row(1, 1)]);
    power_cut(&dirs[1], &dirs[2]);
    let t = open(&dirs[2], AppendStore::On);
    assert_eq!(t.lookup(&id(1)).unwrap().map(|r| r.deleted), Some(None));
}

/// `AppendRows` first, then the copy of `stray.db`, then the rows: each is in the archive once, also one that moved in
/// between, and the archive is as a node without `append.db` wrote it. Another program reads the same rows by plain
/// SQL.
#[test]
fn an_archive_has_the_rows_of_append_db_in_its_copy_of_stray_db() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::Off);
    stored(&t, vec![row(1, 1), row(2, 2)]);
    stored(&t, vec![gone(row(2, 2), 7)]);
    drop(t);
    let t = open(dir.path(), AppendStore::On);
    stored(&t, (3..12).map(|n| row(n, n)).collect());
    stored(&t, vec![row("odd-1", 9)]);
    let mut own = row(12, 12);
    (own.has_nodes, own.addr, own.aliases) = (false, own.row.id.clone(), vec![]);
    stored(&t, vec![own.clone()]);
    // Some in two segments, one deleted.
    t.append_store().unwrap().close_segment();
    stored(&t, vec![gone(row(3, 3), 7), row(13, 13)]);
    for _ in 0..3 {
        t.tend();
    }
    let wanted = seen(&t, dir.path());
    assert_eq!(wanted.len(), 12);

    // As the admin page may read it.
    let other = Connection::open_with_flags(
        dir.path().join("append.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let segments: Vec<i64> = other
        .prepare("SELECT n FROM segment ORDER BY n")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let each = |f: &dyn Fn(&i64) -> String| segments.iter().map(f).collect::<Vec<_>>();
    let sql = format!(
        "WITH y AS ({}), e AS ({})
         SELECT CAST(y.id AS TEXT), p.place->>'$.from', p.place->>'$.to', lower(hex(y.device)), y.received_at, (y.bytes*4+2)/3
         FROM y JOIN place p ON p.n=y.place WHERE y.seq NOT IN (SELECT seq FROM e) GROUP BY y.seq",
        each(&|n| format!("SELECT seq,id,device,place,received_at,length(envelope) bytes FROM row_{n}")).join(" UNION ALL "),
        each(&|n| format!("SELECT seq FROM end_{n}")).join(" UNION ALL "),
    );
    let mut told: Vec<(String, String, String, String, i64, i64)> = other
        .prepare(&sql)
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    told.sort();
    let ours = wanted
        .iter()
        .filter(|r| r.0 != "1" && r.0 != "odd-1")
        .cloned();
    let ours: Vec<_> = ours
        .map(|r| (r.0, r.1, r.2, r.3, r.4, r.5.len() as i64))
        .collect();
    assert_eq!(told, ours);
    drop(other);

    let held = append::AppendRows::read(dir.path()).unwrap();
    // The way back begins between the two copies.
    t.flush_append().unwrap();
    t.append_back();
    for _ in 0..20 {
        t.tend();
    }
    assert!(t.append_store().unwrap().void(), "all moved meanwhile");
    let copy = tempfile::tempdir().unwrap();
    t.db.execute(
        "VACUUM INTO ?",
        [copy.path().join("stray.db").to_str().unwrap()],
    )
    .unwrap();
    let db = Connection::open(copy.path().join("stray.db")).unwrap();
    assert_eq!(held.into_copy(&db).unwrap(), 0, "all there already");
    assert_eq!(t.append_store().unwrap().state(), None);
    // And for a file that holds nothing any more, or none.
    for data in [dir.path(), copy.path()] {
        let none = append::AppendRows::read(data).unwrap();
        assert_eq!(none.into_copy(&db).unwrap(), 0);
    }
    drop(db);
    let back = open(copy.path(), AppendStore::Off);
    assert_eq!(seen(&back, copy.path()), wanted);
    drop((back, t));

    // Without a move in between, all come from `append.db`.
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, (3..9).map(|n| row(n, n)).collect());
    stored(&t, vec![own.clone(), gone(row(3, 3), 7)]);
    t.append_store().unwrap().close_segment();
    stored(&t, vec![row(20, 20)]);
    let held = append::AppendRows::read(dir.path()).unwrap();
    let copy = tempfile::tempdir().unwrap();
    t.db.execute(
        "VACUUM INTO ?",
        [copy.path().join("stray.db").to_str().unwrap()],
    )
    .unwrap();
    let db = Connection::open(copy.path().join("stray.db")).unwrap();
    assert_eq!(held.into_copy(&db).unwrap(), 7);
    drop(db);
    let back = open(copy.path(), AppendStore::Off);
    assert_eq!(seen(&back, copy.path()), seen(&t, dir.path()));
    assert_eq!(halves(copy.path()), [""; 0]);
    for n in [4, 5, 12, 20] {
        assert_eq!(back.lookup(&id(n)).unwrap(), t.lookup(&id(n)).unwrap());
    }
}

/// Without `append.db`, `Back` is the same as `Off`: no file, no mark.
#[test]
fn back_without_append_db_creates_nothing() {
    for state in [AppendStore::Off, AppendStore::Back] {
        let dir = tempfile::tempdir().unwrap();
        let t = open(dir.path(), state);
        stored(&t, vec![row(1, 1)]);
        t.append_back();
        assert!(!t.tend() && t.append_store().is_none());
        assert_eq!(t.there(1).unwrap(), There::Row);
        let names = fs::read_dir(dir.path()).unwrap();
        let names: Vec<_> = names
            .map(|f| f.unwrap().file_name().into_string().unwrap())
            .collect();
        assert!(
            !names
                .iter()
                .any(|n| n.starts_with("append") || n.starts_with(append::LOCK)),
            "{names:?}"
        );
    }
}
/// Back while it runs: new rows go to `stray.db` at once, the others follow, and what is left is told until nothing is.
#[test]
fn the_way_back_begins_while_the_node_runs() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, (1..4).map(|n| row(n, n)).collect());
    stored(&t, vec![gone(row(3, 3), 7)]);
    let state = || t.append_store().unwrap().state();
    let now = state().unwrap();
    assert_eq!((now.on, now.rows, now.deletions), (true, 2, 1));
    assert!(now.bytes > 0 && append::locks(dir.path()));
    t.append_back();
    t.append_back();
    stored(&t, vec![row(5, 5)]);
    assert_eq!(t.there(5).unwrap(), There::Row);
    let now = state().unwrap();
    assert_eq!((now.on, now.rows, now.deletions), (false, 2, 1));
    let rows = seen(&t, dir.path());
    while state().is_some() {
        t.tend();
        assert_eq!(seen(&t, dir.path()), rows);
        assert!(t.append.as_ref().unwrap().told.borrow().is_empty());
    }
    assert!(!append::locks(dir.path()));
    drop(t);
    let t = open(dir.path(), AppendStore::Off);
    assert!(t.append_store().is_none() && !dir.path().join("append.db").exists());
    assert_eq!(seen(&t, dir.path()), rows);
}

/// One statement that asks for several ids, each by itself and only for its first row: SQLite asks the same cursor again
/// without a step to the end. Each gets its own envelope.
#[test]
fn each_id_of_a_join_has_its_own_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let t = open(dir.path(), AppendStore::On);
    stored(&t, (1..=9).map(|n| row(n, n)).collect());
    let path = dir.path().join("stray.db");
    let db = Connection::open(&path).unwrap();
    t.append_store().unwrap().attach(&db, &path).unwrap();
    let wanted: Vec<String> = (1..=9u64)
        .map(|n| append::b64(&n.to_le_bytes()[..1 + n as usize % 8]))
        .collect();
    for sql in [
        "SELECT (SELECT envelope FROM message WHERE id=w.value LIMIT 1) FROM json_each(?1) w",
        "SELECT m.envelope FROM json_each(?1) w CROSS JOIN message m ON m.id=w.value",
        "SELECT envelope FROM message WHERE id IN (SELECT value FROM json_each(?1)) ORDER BY id",
        "SELECT w.value FROM json_each(?2) w WHERE EXISTS (SELECT 1 FROM message m WHERE m.id=w.key+1 AND m.envelope=w.value)",
    ] {
        let ids = serde_json::json!((1..=9).map(|n| n.to_string()).collect::<Vec<_>>());
        let mut s = db.prepare(sql).unwrap();
        let envelopes = serde_json::json!(wanted).to_string();
        let text = |r: &rusqlite::Row| r.get(0);
        let found: Vec<String> = match sql.contains("?2") {
            true => s.query_map([ids.to_string(), envelopes], text),
            false => s.query_map([ids.to_string()], text),
        }
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
        assert_eq!(found, wanted, "{sql}");
    }
}
