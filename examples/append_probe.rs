//! Measures the store that only appends (`murmur::append`), beside the way of `stray.db`: `append_probe queries DIR
//! ROWS`, `fill DIR ROWS DEVICES`, `start DIR`, `churn DIR`, `owing DIR ROWS`, `holds DIR`, `accept today|new DIR RATE
//! SECS`. As the init of a small VM it mounts /dev/vda and takes these from the kernel's command line
//! (`do=accept,new,/d,10,60`).
use murmur::append::{Op, Place, Store, Waiting, WriteThread, old::*};
use rusqlite::{Connection, types::Value};
use std::{
    fs,
    path::Path,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::{Duration, Instant},
};

const NOW: i64 = 1_798_000_000_000;
struct Rnd(u64);
impl Rnd {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
fn device(n: u64) -> [u8; 16] {
    let mut d = [0; 16];
    d[..8].copy_from_slice(&n.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes());
    d[8..].copy_from_slice(&n.to_be_bytes());
    d
}
/// Device 0 has `deep` of the rows, the others share the rest.
fn waiting(rnd: &mut Rnd, n: u64, devices: u64, deep: u64) -> Waiting {
    let names = ["fra", "nrt", "ord"];
    let (from, to) = (rnd.next() % 3, rnd.next() % 3);
    let addr = |n: u64| format!("message\0{}", 7_123_456_789_012_345_678 + n);
    let place = Place {
        from: format!("hub-{}", names[from as usize]),
        to: format!("hub-{}", names[to as usize]),
        addr: addr(from),
        aliases: if from == to { vec![] } else { vec![addr(to)] },
    };
    let size = if rnd.next() % 100 < 55 { 1024 } else { 4096 };
    let mut envelope: Vec<u8> = (0..size / 8)
        .flat_map(|_| rnd.next().to_le_bytes())
        .collect();
    // A first byte as an ordinary envelope has it.
    envelope[0] = 1;
    Waiting {
        id: 3_141_592_653_589_000_000 + n * 16384,
        device: device(if n < deep {
            0
        } else {
            1 + rnd.next() % devices
        }),
        place,
        received_at: NOW - (rnd.next() % (7 * 86_400_000)) as i64,
        written: 1_798_000_000_000_000 + n as i64,
        envelope,
    }
}
fn memory() -> String {
    let s = fs::read_to_string("/proc/self/status").unwrap();
    let f = |k: &str| {
        s.lines()
            .find(|l| l.starts_with(k))
            .and_then(|l| l.split_whitespace().nth(1))
            .unwrap_or("0")
            .parse::<f64>()
            .unwrap()
            / 1024.
    };
    format!(
        "\"rss_mb\": {:.0}, \"anon_mb\": {:.0}, \"peak_mb\": {:.0}",
        f("VmRSS"),
        f("RssAnon"),
        f("VmHWM")
    )
}
fn hex(d: &[u8]) -> String {
    d.iter().map(|b| format!("{b:02x}")).collect()
}
fn fill(store: &Store, old: Option<&Old>, rows: u64, devices: u64, deep: u64) {
    use murmur::append::Stray;
    let mut rnd = Rnd(88_172_645_463_325_252);
    let mut n = 0;
    while n < rows {
        let some: Vec<Waiting> = (n..(n + 500).min(rows))
            .map(|n| waiting(&mut rnd, n, devices, deep))
            .collect();
        n += some.len() as u64;
        if let Some(old) = old {
            let some: Vec<_> = some
                .iter()
                .map(|y| (y.clone(), Default::default()))
                .collect();
            old.put(&some).unwrap();
        }
        store
            .commit(&some.into_iter().map(Op::Put).collect::<Vec<_>>(), |_| {
                Ok(murmur::append::There::Nothing)
            })
            .unwrap();
        if n % 50_000 == 0 {
            checkpoint(store.path());
        }
    }
    checkpoint(store.path());
}
fn checkpoint(path: &Path) {
    let db = Connection::open(path).unwrap();
    db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .unwrap();
}

const RECORDS: &str = "NOT EXISTS (SELECT 1 FROM T.records r WHERE r.id='message'||char(0)||message.id AND r.deleted IS NOT NULL)";
const PLAIN: &str = "substr(envelope,1,2) NOT BETWEEN 'Ig' AND 'Iv'";
/// What another member asks, as `Query::sql` puts it.
fn asked(predicate: &str, order: &str) -> String {
    format!(
        "SELECT 'message'||char(0)||id,json_object('from_node',from_node,'to_node',to_node,'device',device,'received_at',received_at,'envelope',envelope) FROM MESSAGE WHERE ({predicate}) ORDER BY {order}, id LIMIT ? OFFSET 0"
    )
}
fn queries(dir: &Path, rows: u64) {
    let (devices, deep) = (1600, 5000);
    let old = Old::open(dir);
    let store = Store::open(&dir.join("append.db")).unwrap();
    if store.counts().0 == 0 {
        fill(&store, Some(&old), rows, devices, deep);
        checkpoint(&dir.join("stray.db"));
    }
    // Deleted ones, as many as a day has.
    let gone: Vec<Op> = (0..rows / 4)
        .map(|n| Op::Delete(9_000_000_000_000_000_000 + n, 1_798_000_000))
        .collect();
    store
        .commit(&gone, |_| Ok(murmur::append::There::Nothing))
        .unwrap();
    let open = |new: bool| {
        // The new store beside a `stray.db` without rows of its own.
        let at = if new {
            dir.join("empty")
        } else {
            dir.to_owned()
        };
        fs::create_dir_all(&at).unwrap();
        drop(Old::open(&at));
        let db = Connection::open_in_memory().unwrap();
        db.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG,
            true,
        )
        .unwrap();
        db.set_prepared_statement_cache_capacity(64);
        db.execute("ATTACH ? AS stray", [at.join("stray.db").to_str().unwrap()])
            .unwrap();
        if new {
            store.attach(&db, &at.join("stray.db")).unwrap();
        }
        db
    };
    let (was, is) = (open(false), open(true));
    let (few, many) = (hex(&device(7)), hex(&device(0)));
    let page = |predicate: &str, order: &str| asked(predicate, order);
    let some: Vec<String> = (0..32)
        .map(|n| (3_141_592_653_589_000_000u64 + (rows / 2 + n) * 16384).to_string())
        .collect();
    let some = serde_json::to_string(&some).unwrap();
    let held: Vec<(String, bool)> = (1..201).map(|n| (hex(&device(n)), n % 2 == 0)).collect();
    let held = serde_json::to_string(&held).unwrap();
    let record =
        "SELECT 1 FROM RECORDS r WHERE r.id='message'||char(0)||m.id AND r.deleted IS NOT NULL";
    let oldest = format!(
        "id IN (SELECT (SELECT min(m.id) FROM MESSAGE m WHERE m.device=json_extract(w.value,'$[0]') AND (json_extract(w.value,'$[1]') OR substr(m.envelope,1,2) NOT BETWEEN 'Ig' AND 'Iv') AND NOT EXISTS ({record})) FROM json_each(?) w)"
    );
    let room = format!(
        "id = (SELECT min(m.id) FROM MESSAGE m WHERE m.device=? AND NOT EXISTS ({record})) AND NOT EXISTS (SELECT 1 FROM MESSAGE m WHERE m.device=? AND NOT EXISTS ({record}) LIMIT 1 OFFSET ?)"
    );
    let live = RECORDS;
    let t = |s: &str| Value::Text(s.to_owned());
    let i = Value::Integer;
    let mut list: Vec<(&str, String, Vec<Value>)> = Vec::new();
    for (name, d) in [("few", &few), ("5000", &many)] {
        let n = |s: &str| -> &'static str {
            Box::leak(format!("{s}, device with {name}").into_boxed_str())
        };
        list.extend([
            (n("fetch here"), format!("SELECT id, envelope, received_at FROM MESSAGE WHERE device=?1 AND (?3 OR {PLAIN}) AND {live} ORDER BY CAST(id AS INTEGER) LIMIT ?2"), vec![t(d), i(100), i(0)]),
            (n("count for room"), format!("SELECT count(*) FROM (SELECT 1 FROM MESSAGE WHERE device=?1 AND {live} LIMIT ?2)"), vec![t(d), i(10_000)]),
            (n("does one wait"), format!("SELECT EXISTS(SELECT 1 FROM MESSAGE WHERE device=?1 AND substr(envelope,1,2)<>?2 AND (?3 OR {PLAIN}) AND {live})"), vec![t(d), t("Xh"), i(0)]),
            (n("earlier keys count"), format!("SELECT count(*) FROM MESSAGE WHERE device=?1 AND substr(envelope,1,2)=?2 AND {live}"), vec![t(d), t("Xh")]),
            (n("asked: is it full"), page(&room, "id"), vec![t(d), t(d), i(999), i(1)]),
            (n("asked: all of a device"), page("device=?", "CAST(id AS INTEGER)"), vec![t(d), i(100)]),
            (n("asked: page after id"), page("device=? AND id>?", "id"), vec![t(d), t("3141592653600"), i(128)]),
        ]);
    }
    list.extend([
        ("asked: oldest of 200 devices", page(&oldest, "id"), vec![t(&held), i(4096)]),
        ("asked: 32 ids of a device", page("device=? AND id IN (SELECT value FROM json_each(?))", "id"), vec![t(&few), t(&some), i(32)]),
        ("one id", page("id=?", "id"), vec![t("3141592653589163840"), i(1)]),
        ("nobody's rows (warm)", page("device=?", "id"), vec![t(""), i(1)]),
        ("admin: how many wait", format!("SELECT count(*) FROM (SELECT 1 FROM MESSAGE WHERE {live})"), vec![]),
        ("admin: the oldest", format!("SELECT coalesce(max(0, (?1 - min(received_at)) / 1000), 0) FROM MESSAGE WHERE {live}"), vec![i(NOW)]),
        ("admin: by age", format!("SELECT coalesce(sum(age < 3600000), 0), coalesce(sum(age >= 3600000 AND age < 21600000), 0), coalesce(sum(age >= 21600000 AND age < 86400000), 0), coalesce(sum(age >= 86400000 AND age < 604800000), 0), coalesce(sum(age >= 604800000), 0) FROM (SELECT ?1 - received_at AS age FROM MESSAGE WHERE {live})"), vec![i(NOW)]),
        ("prune: page of old ones", format!("SELECT id,received_at FROM MESSAGE WHERE received_at<?1 AND (received_at,id)>(?2,?3) AND {live} ORDER BY received_at,id LIMIT 512"), vec![i(NOW - 7 * 86_400_000 + 600_000), i(0), t("")]),
        ("backup: count", "SELECT count(*) FROM MESSAGE m WHERE NOT EXISTS (SELECT 1 FROM RECORDS r WHERE r.id='message'||char(0)||m.id AND r.deleted IS NOT NULL)".into(), vec![]),
    ]);
    store.both(std::env::var("BOTH").is_ok());
    println!("| Abfrage | heute µs | neu µs | neu, Anfang aus dem Index µs |\n|---|---|---|---|");
    let run = |db: &Connection, sql: &str, args: &[Value]| -> (f64, Vec<Vec<Value>>) {
        let once = || {
            let mut s = db
                .prepare_cached(sql)
                .unwrap_or_else(|e| panic!("{e}: {sql}"));
            let n = s.column_count();
            let rows = s
                .query_map(rusqlite::params_from_iter(args), |r| {
                    (0..n).map(|c| r.get(c)).collect()
                })
                .unwrap();
            rows.collect::<rusqlite::Result<Vec<Vec<Value>>>>().unwrap()
        };
        let rows = once();
        once();
        let (mut times, from) = (Vec::new(), Instant::now());
        while times.len() < 5 || (from.elapsed() < Duration::from_millis(700) && times.len() < 2000)
        {
            let at = Instant::now();
            once();
            times.push(at.elapsed().as_secs_f64() * 1e6);
        }
        times.sort_by(f64::total_cmp);
        (times[times.len() / 2], rows)
    };
    // What Oy would ask itself: the envelope as it is, which it decodes today.
    let decode = |db: &Connection, sql: &str, args: &[Value], raw: bool| {
        use base64::Engine;
        let mut times = Vec::new();
        for _ in 0..200 {
            let at = Instant::now();
            let mut s = db.prepare_cached(sql).unwrap();
            let rows = s
                .query_map(rusqlite::params_from_iter(args), |r| {
                    if raw {
                        r.get::<_, Vec<u8>>(1)
                    } else {
                        let text: String = r.get(1)?;
                        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD
                            .decode(text)
                            .unwrap())
                    }
                })
                .unwrap();
            let all: Vec<Vec<u8>> = rows.map(Result::unwrap).collect();
            assert!(!all.is_empty());
            times.push(at.elapsed().as_secs_f64() * 1e6);
        }
        times.sort_by(f64::total_cmp);
        times[100]
    };
    for (name, d) in [("few", &few), ("5000", &many)] {
        let args = [t(d), i(100), i(0)];
        let old = format!(
            "SELECT id, envelope, received_at FROM stray.message WHERE device=?1 AND (?3 OR {PLAIN}) AND {} ORDER BY CAST(id AS INTEGER) LIMIT ?2",
            live.replace("T.", "stray.")
                .replace("message.id", "stray.message.id")
        );
        let new = "SELECT id, raw, received_at FROM message WHERE device=?1 AND (?3 OR start NOT BETWEEN 'Ig' AND 'Iv') ORDER BY id LIMIT ?2";
        println!(
            "| fetch here and decode, device with {name} | {:.0} | | {:.0} |",
            decode(&was, &old, &args, false),
            decode(&is, new, &args, true)
        );
    }
    for (name, sql, args) in &list {
        let before = sql
            .replace("MESSAGE", "stray.message")
            .replace("T.records", "stray.records")
            .replace("RECORDS", "stray.records");
        let after = sql
            .replace("MESSAGE", "message")
            .replace("T.records", "stray.records")
            .replace("RECORDS", "stray.records");
        let start = after
            .replace("substr(m.envelope,1,2)", "m.start")
            .replace("substr(envelope,1,2)", "start");
        let (a, one) = run(&was, &before, args);
        let (b, two) = run(&is, &after, args);
        let (c, three) = run(&is, &start, args);
        assert!(
            one == two && one == three,
            "{name}: other rows: {} {} {}",
            one.len(),
            two.len(),
            three.len()
        );
        println!("| {name} | {a:.0} | {b:.0} | {c:.0} |");
    }
    {
        use murmur::append::Stray;
        old.delete(
            &(0..32)
                .map(|n| {
                    (
                        (9_000_000_000_000_000_000 + n, 1_798_000_000).into(),
                        Default::default(),
                    )
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let ids: Vec<Value> = (0..32u64)
            .map(|n| t(&(9_000_000_000_000_000_000 + n).to_string()))
            .collect();
        let look = |db: &Connection, sql: &str| {
            let at = Instant::now();
            for _ in 0..1000 {
                let mut s = db.prepare_cached(sql).unwrap();
                assert!(ids.iter().all(|id| s.exists([id]).unwrap()));
            }
            at.elapsed().as_secs_f64() * 1e3
        };
        let there =
            "SELECT 1 FROM stray.records WHERE id='message'||char(0)||?1 AND deleted IS NOT NULL";
        let a = look(&was, there);
        let b = look(
            &is,
            &format!("SELECT 1 WHERE append_gone(?1) UNION ALL {there}"),
        );
        println!("| which of 32 ids are deleted | {a:.0} | | {b:.0} |");
    }
    // Repair, which goes by slots and not by SQL.
    let reader = Connection::open(dir.join("append.db")).unwrap();
    let time = |f: &mut dyn FnMut()| {
        let mut times: Vec<f64> = (0..40)
            .map(|_| {
                let at = Instant::now();
                f();
                at.elapsed().as_secs_f64() * 1e6
            })
            .collect();
        times.sort_by(f64::total_cmp);
        times[20]
    };
    let (mut a, mut b) = (0, 0);
    let was_ = time(&mut || {
        let (n, last) = old.placements(a, 1000);
        assert_eq!(n, 1000);
        a = last
    });
    let is_ = time(&mut || {
        let r = store.page(b, 1000, None).unwrap();
        assert_eq!(r.len(), 1000);
        b = r[999].0
    });
    println!("| repair: 1000 places | {was_:.0} | {is_:.0} | |");
    let (mut a, mut b) = (0, 0);
    let was_ = time(&mut || {
        let (n, last) = old.page(a, 200);
        assert_eq!(n, 200);
        a = last
    });
    let is_ = time(&mut || {
        let r = store.page(b, 200, Some(&reader)).unwrap();
        assert_eq!(r.len(), 200);
        b = r[199].0
    });
    println!("| repair: 200 rows with contents | {was_:.0} | {is_:.0} | |");
}

fn accept(way: &str, dir: &Path, rate: f64, secs: f64) {
    enum Way {
        Today(Today),
        New(WriteThread, Store),
    }
    let mut rnd = Rnd(88_172_645_463_325_252);
    let store = (way == "new").then(|| Store::open(&dir.join("append.db")).unwrap());
    let way_ = match &store {
        Some(store) => {
            drop(Old::open(dir));
            fill(store, None, 5000, 1600, 0);
            let stray = Connection::open(dir.join("stray.db")).unwrap();
            let there = move |id: u64| {
                let mut s = stray
                    .prepare_cached("SELECT 1 FROM records WHERE id='message'||char(0)||?")
                    .map_err(std::io::Error::other)?;
                Ok(
                    if s.exists([id.to_string()]).map_err(std::io::Error::other)? {
                        murmur::append::There::Row
                    } else {
                        murmur::append::There::Nothing
                    },
                )
            };
            Way::New(WriteThread::start(store.clone(), there), store.clone())
        }
        None => {
            let today = Today::start(dir);
            for n in 0..5000 {
                let y = waiting(&mut rnd, n, 1600, 0);
                today.ask(Op::Put(y)).recv().unwrap().unwrap();
            }
            Way::Today(today)
        }
    };
    println!("READY");
    std::thread::sleep(Duration::from_secs(3));
    let ended = AtomicBool::new(false);
    let share = |mut times: Vec<f64>| {
        times.sort_by(f64::total_cmp);
        let at = |p: f64| times[((times.len() as f64 * p) as usize).min(times.len() - 1)] * 1000.;
        format!(
            "\"n\": {}, \"p50_ms\": {:.3}, \"p99_ms\": {:.2}, \"p999_ms\": {:.1}, \"max_ms\": {:.1}, \"over_100_ms\": {}",
            times.len(),
            at(0.5),
            at(0.99),
            at(0.999),
            times[times.len() - 1] * 1000.,
            times.iter().filter(|t| **t > 0.1).count()
        )
    };
    let looks = |look: &mut dyn FnMut(u64)| {
        let (mut times, mut n) = (Vec::new(), 0);
        while !ended.load(Relaxed) {
            let at = Instant::now();
            look(n);
            times.push(at.elapsed().as_secs_f64());
            n += 1;
            std::thread::sleep(Duration::from_millis(5));
        }
        times
    };
    std::thread::scope(|s| {
        let fetches = s.spawn(|| {
            let db = Connection::open(dir.join("stray.db")).unwrap();
            if let Some(store) = &store {
                store.attach(&db, &dir.join("stray.db")).unwrap();
                store.both(false);
            }
            looks(&mut |n| {
                let mut s = db
                    .prepare_cached(&format!(
                        "SELECT id,envelope FROM {} WHERE device=? ORDER BY id LIMIT 100",
                        if store.is_some() {
                            "message"
                        } else {
                            "main.message"
                        }
                    ))
                    .unwrap();
                s.query_map([hex(&device(n % 1600))], |r| r.get::<_, String>(1))
                    .unwrap()
                    .for_each(|r| drop(r.unwrap()));
            })
        });
        let points = s.spawn(|| {
            looks(&mut |n| match &way_ {
                Way::Today(t) => drop(t.old.lock().unwrap().placements(n as i64 % 4000, 1)),
                Way::New(_, store) => drop(store.page(n % 4000, 1, None).unwrap()),
            })
        });
        let (began, mut next, mut n, mut waits) = (Instant::now(), 0f64, 10_000, Vec::new());
        let (done, answers) = std::sync::mpsc::channel::<(
            Instant,
            std::sync::mpsc::Receiver<murmur::Result<murmur::append::Done>>,
        )>();
        // Every arrival is timed from when it came, however many wait before it.
        let taker = s.spawn(move || {
            let mut times = Vec::new();
            for (at, reply) in answers {
                reply.recv().unwrap().unwrap();
                times.push(at.elapsed().as_secs_f64());
            }
            times
        });
        while next < secs {
            let left = next - began.elapsed().as_secs_f64();
            if left > 0. {
                std::thread::sleep(Duration::from_secs_f64(left));
            }
            let op = Op::Put(waiting(&mut rnd, n, 1600, 0));
            let at = Instant::now();
            let reply = match &way_ {
                Way::Today(t) => t.ask(op),
                Way::New(w, _) => w.ask(op),
            };
            done.send((at, reply)).unwrap();
            if n % 3 != 0 {
                let op = Op::Delete(
                    3_141_592_653_589_000_000 + (n - 5_000) * 16384,
                    1_798_000_000,
                );
                waits.push(match &way_ {
                    Way::Today(t) => t.ask(op),
                    Way::New(w, _) => w.ask(op),
                });
            }
            n += 1;
            next += -(1. - (rnd.next() % 1_000_000) as f64 / 1e6).ln() / rate;
        }
        drop(done);
        let accepted = taker.join().unwrap();
        ended.store(true, Relaxed);
        println!(
            "RESULT {{\"way\": \"{way}\", \"rate\": {rate}, \"accept\": {{{}}}}}",
            share(accepted)
        );
        println!(
            "RESULT {{\"way\": \"{way}\", \"rate\": {rate}, \"fetch\": {{{}}}}}",
            share(fetches.join().unwrap())
        );
        println!(
            "RESULT {{\"way\": \"{way}\", \"rate\": {rate}, \"look\": {{{}}}}}",
            share(points.join().unwrap())
        );
    });
}

/// Ten times a tenth of all rows leaves and as many come: what the allocator keeps.
fn churn(dir: &Path) {
    let from = Instant::now();
    let store = Store::open(&dir.join("append.db")).unwrap();
    let rows = store.counts().0 as u64;
    println!(
        "RESULT {{\"what\": \"start\", \"rows\": {rows}, \"secs\": {:.2}, {}}}",
        from.elapsed().as_secs_f64(),
        memory()
    );
    let mut rnd = Rnd(77);
    let nothing = |_| Ok(murmur::append::There::Nothing);
    for round in 0..10u64 {
        for part in 0..rows / 10 / 500 {
            let at = round * (rows / 10) + part * 500;
            let mut ops: Vec<Op> = (at..at + 500)
                .map(|n| Op::Delete(3_141_592_653_589_000_000 + n * 16384, 1_798_000_000))
                .collect();
            ops.extend(
                (rows + at..rows + at + 500).map(|n| Op::Put(waiting(&mut rnd, n, 10_000, 0))),
            );
            store.commit(&ops, nothing).unwrap();
        }
        checkpoint(store.path());
        while store.sweep(5000, &mut |_| ()).unwrap() {}
        checkpoint(store.path());
        if round % 3 == 0 {
            println!(
                "RESULT {{\"what\": \"round {round}\", \"counts\": \"{:?}\", \"file_mb\": {}, {}}}",
                store.counts(),
                fs::metadata(store.path()).unwrap().len() >> 20,
                memory()
            );
        }
    }
    let at = Instant::now();
    store.close_segment();
    store.sweep(1, &mut |_| ()).unwrap();
    let mut longest = 0f64;
    loop {
        let one = Instant::now();
        let (_, more) = store
            .expire(1_799_000_000, false, 500, &mut |_| ())
            .unwrap();
        longest = longest.max(one.elapsed().as_secs_f64());
        if !more {
            break;
        }
    }
    let one = Instant::now();
    checkpoint(store.path());
    println!(
        "RESULT {{\"longest_expire_ms\": {:.1}, \"checkpoint_s\": {:.1}}}",
        longest * 1000.,
        one.elapsed().as_secs_f64()
    );
    println!(
        "RESULT {{\"what\": \"expired\", \"secs\": {:.1}, \"counts\": \"{:?}\", {}}}",
        at.elapsed().as_secs_f64(),
        store.counts(),
        memory()
    );
}

/// Rows as a mesh leaves them: two holders each, both have it, nobody is owed anything.
fn owing(dir: &Path, rows: u64) {
    use murmur::append::Debt;
    let store = Store::open(&dir.join("append.db")).unwrap();
    let nothing = |_| Ok(murmur::append::There::Nothing);
    let mut rnd = Rnd(88_172_645_463_325_252);
    let pairs = [(1u64, 2u64), (1, 3), (2, 3), (3, 4), (2, 4), (1, 4)];
    let mut n = 0;
    while n < rows {
        let ops: Vec<(Op, Debt)> = (n..(n + 500).min(rows))
            .map(|n| {
                let (a, b) = pairs[(rnd.next() % 6) as usize];
                let big = |p: u64| p * 0x1234_5678_9abc_def1;
                let dependencies = Some((vec![big(a), big(b)], vec![]));
                let parity = false;
                let debt = Debt {
                    parity,
                    dependencies,
                };
                (Op::Put(waiting(&mut rnd, n, 10_000, 0)), debt)
            })
            .collect();
        n += ops.len() as u64;
        store.commit_owing(&ops, nothing).unwrap();
        if n % 50_000 == 0 {
            checkpoint(store.path());
        }
    }
    checkpoint(store.path());
}
/// The longest that each kind of work holds the writer, with its commits and without: over all rows, then deletions.
fn holds(dir: &Path) {
    use murmur::append::Debt;
    let store = Store::open(&dir.join("append.db")).unwrap();
    let (rows, given, ..) = store.counts();
    let rows = rows as u64;
    println!(
        "RESULT {{\"what\": \"start\", \"rows\": {rows}, \"ends\": {given}, {}}}",
        memory()
    );
    let nothing = |_| Ok(murmur::append::There::Nothing);
    let mut since = Instant::now();
    // Each call by itself; the WAL goes into the file between them, by another connection as in a node.
    let mut all = |what: &str, call: &mut dyn FnMut() -> bool| {
        let (mut times, mut alone) = (Vec::new(), Vec::new());
        loop {
            let (at, synced) = (Instant::now(), store.synced());
            let more = call();
            let took = at.elapsed();
            times.push(took.as_secs_f64() * 1000.);
            alone.push((took - (store.synced() - synced)).as_secs_f64() * 1000.);
            if since.elapsed() > Duration::from_secs(2) {
                checkpoint(store.path());
                since = Instant::now();
            }
            if !more {
                break;
            }
        }
        times.sort_by(f64::total_cmp);
        alone.sort_by(f64::total_cmp);
        let at = |p: f64| times[((times.len() as f64 * p) as usize).min(times.len() - 1)];
        println!(
            "RESULT {{\"what\": \"{what}\", \"without_commit_p99_max_ms\": [{:.2}, {:.2}], \"calls\": {}, \"p50_ms\": {:.2}, \"p99_ms\": {:.2}, \"max_ms\": {:.2}, \"over_20\": {}, \"total_s\": {:.1}, {}}}",
            alone[(alone.len() as f64 * 0.99) as usize],
            alone[alone.len() - 1],
            times.len(),
            at(0.5),
            at(0.99),
            times[times.len() - 1],
            times.iter().filter(|t| **t > 20.).count(),
            times.iter().sum::<f64>() / 1000.,
            memory()
        );
    };
    let mut slots: Vec<i64> = Vec::new();
    all("queue every row", &mut || {
        let from = slots.last().copied().unwrap_or(0) % murmur::append::APPEND_SLOTS;
        slots.clear();
        slots.extend(
            (from + 1..=(from + 96).min(rows as i64)).map(|s| murmur::append::APPEND_SLOTS + s),
        );
        store.queue_slots(&slots).unwrap();
        (from as u64) + 96 < rows
    });
    let reader = store.reader().unwrap();
    let mut after = 0;
    all("pages of a lane, by a reader", &mut || {
        let (n, last) = reader.page(after, 512, Some(0)).unwrap();
        after = last;
        n > 0 && after < murmur::append::APPEND_SLOTS + 100_000
    });
    after = 0;
    all("done with every row, one holder away", &mut || {
        after = murmur::append::old::finish_step(&store, after).unwrap_or(0);
        after != 0
    });
    all("wake that holder", &mut || {
        store.wake_homes(|_| true, 256).unwrap() > 0
    });
    after = 0;
    all("sweep over all placements", &mut || {
        after = murmur::append::old::repair_step(&store, after).unwrap_or(0);
        after != 0
    });
    all("count what is left to hand over", &mut || {
        store.not_handed_over();
        false
    });
    all("clear the work of all", &mut || {
        store.clear_copy_work().unwrap();
        false
    });
    // Nine of ten go; the tenth moves.
    let mut n = 0;
    all("delete 500", &mut || {
        let ops: Vec<(Op, Debt)> = (n..n + 500)
            .filter(|n| n % 20 != 0)
            .map(|n| {
                (
                    Op::Delete(3_141_592_653_589_000_000 + n * 16384, 1_798_000_000),
                    Debt::default(),
                )
            })
            .collect();
        store.commit_owing(&ops, nothing).unwrap();
        n += 500;
        n < rows / 2
    });
    store.close_segment();
    let mut most = 0;
    all("expire, the rows still lying there", &mut || {
        let (n, more) = store
            .expire(1_799_000_000, false, 500, &mut |_| ())
            .unwrap();
        most += n;
        more && most < rows as usize / 8
    });
    all("sweep", &mut || store.sweep(5000, &mut |_| ()).unwrap());
    all("expire", &mut || {
        store
            .expire(1_799_000_000, false, 500, &mut |_| ())
            .unwrap()
            .1
    });
    all("sweep what is left", &mut || {
        store.sweep(5000, &mut |_| ()).unwrap()
    });
    println!("RESULT {{\"counts\": \"{:?}\"}}", store.counts());
}

fn main() {
    let args: Vec<String> = if std::process::id() == 1 {
        let mount = |what: &str, at: &str, kind: &str| {
            let _ = fs::create_dir_all(at);
            rustix::mount::mount(
                what,
                at,
                kind,
                if std::env::var("MURM_NOATIME").is_ok() {
                    rustix::mount::MountFlags::NOATIME
                } else {
                    rustix::mount::MountFlags::empty()
                },
                None,
            )
            .unwrap_or_else(|e| println!("mount {at}: {e}"));
        };
        mount("proc", "/proc", "proc");
        mount("sys", "/sys", "sysfs");
        mount("dev", "/dev", "devtmpfs");
        mount("/dev/vda", "/d", "ext4");
        let cmd = fs::read_to_string("/proc/cmdline").unwrap();
        cmd.split_whitespace()
            .find_map(|w| w.strip_prefix("do="))
            .unwrap()
            .split(',')
            .map(Into::into)
            .collect()
    } else {
        std::env::args().skip(1).collect()
    };
    let ended = std::panic::catch_unwind(|| {
        let a: Vec<&str> = args.iter().map(String::as_str).collect();
        let n = |s: &str| s.parse::<u64>().unwrap();
        match a[..] {
            ["queries", dir, rows] => queries(Path::new(dir), n(rows)),
            ["fill", dir, rows, devices] => fill(
                &Store::open(&Path::new(dir).join("append.db")).unwrap(),
                None,
                n(rows),
                n(devices),
                0,
            ),
            ["start", dir] => {
                let from = Instant::now();
                let store = Store::open(&Path::new(dir).join("append.db")).unwrap();
                println!(
                    "RESULT {{\"what\": \"start\", \"counts\": \"{:?}\", \"secs\": {:.2}, {}}}",
                    store.counts(),
                    from.elapsed().as_secs_f64(),
                    memory()
                );
            }
            ["churn", dir] => churn(Path::new(dir)),
            ["owing", dir, rows] => owing(Path::new(dir), n(rows)),
            ["holds", dir] => holds(Path::new(dir)),
            ["accept", way, dir, rate, secs] => accept(
                way,
                Path::new(dir),
                rate.parse().unwrap(),
                secs.parse().unwrap(),
            ),
            _ => panic!("what? {a:?}"),
        }
    });
    if std::process::id() == 1 {
        if ended.is_err() {
            println!("FAILED");
        }
        rustix::fs::sync();
        let _ = rustix::system::reboot(rustix::system::RebootCommand::PowerOff);
    }
}
