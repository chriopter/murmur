use futures_util::future::join_all;
use murmur::{Authorization, Config, Grant, Node, OperatorKey, Row};
use std::{path::PathBuf, time::Duration};

/// Where a node listens: an address of the loopback net that is its alone, so that a test that starts it again finds its
/// port free. On 127.0.0.1 the kernel may have given it to anyone in between.
fn own_address() -> std::net::SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Relaxed);
    let process = 1 + (std::process::id() % 254) as u8;
    let ip = std::net::Ipv4Addr::new(127, process, (n / 254) as u8, 1 + (n % 254) as u8);
    (ip, 0).into()
}
// The operator key of these tests; every config pins it.
fn operator() -> OperatorKey {
    OperatorKey::from_seed(&[7u8; 32]).unwrap()
}
fn pinned(mut c: Config) -> Config {
    c.cluster.operator_keys = vec![operator().pin()];
    c
}
// A key file as `murmur node-key new` leaves it: its owner's alone.
fn owner_only(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
// A join authorization for the node of `c` (its key made first if there is none) through `via`, valid an hour.
fn authorize(c: &Config, via: &Node) -> Authorization {
    let key = c.node.data_dir.join(&c.node.key);
    let id = murmur::new_node_key(&key)
        .or_else(|_| murmur::node_key_id(&key))
        .unwrap();
    operator()
        .authorize(&Grant {
            mesh: c.cluster.mesh.clone(),
            node: murmur::from_hex(&id).unwrap(),
            name: c.node.id.clone(),
            expires: now() + 3600,
            via: vec![via.contact()],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap()
}
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};
static CLUSTER_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
struct Cluster {
    _guard: tokio::sync::MutexGuard<'static, ()>,
    nodes: Vec<Node>,
    cfg: Vec<Config>,
    dir: PathBuf,
}
impl Cluster {
    async fn start(size: usize) -> Self {
        Self::configured(size, "").await
    }
    async fn configured(size: usize, tables: &str) -> Self {
        Self::configured_with_grace(size, tables, None).await
    }
    async fn configured_with_grace(size: usize, tables: &str, grace: Option<u32>) -> Self {
        let guard = CLUSTER_TEST.lock().await;
        let example = include_str!("../murmur.example.toml");
        let mut config = pinned(Config::from_toml(&format!("{example}\n{tables}")).unwrap());
        if let Some(seconds) = grace {
            config.cluster.repair_grace_secs = seconds;
        }
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "test-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let mut cfg = vec![];
        let mut nodes: Vec<Node> = vec![];
        for i in 0..size {
            let socket = TcpListener::bind(own_address()).await.unwrap();
            let mut c = config.clone();
            c.node.listen = socket.local_addr().unwrap();
            c.node.data_dir = dir.join(i.to_string());
            c.node.id = format!("peer-{i}");
            c.node.zone = if i == 2 { String::new() } else { "eu".into() };
            c.cluster.voters = 3;
            let token = if i == 0 {
                None
            } else {
                Some(authorize(&c, &nodes[i - 1]))
            };
            let node = if let Some(token) = token {
                drop(socket);
                Node::join(c.clone(), &token).await.unwrap()
            } else {
                Node::found_from_listener(c.clone(), socket).await.unwrap()
            };
            nodes.push(node);
            cfg.push(c);
            eventually(|| {
                nodes
                    .iter()
                    .all(|n| n.leader() == Some(nodes[0].id()) && n.live_members().len() == i + 1)
            })
            .await;
        }
        Self {
            nodes,
            cfg,
            dir,
            _guard: guard,
        }
    }
    async fn finish(self) {
        for n in self.nodes {
            n.stop().await.unwrap()
        }
        std::fs::remove_dir_all(self.dir).unwrap()
    }
}
async fn eventually(mut f: impl FnMut() -> bool) {
    timeout(Duration::from_secs(15), async {
        while !f() {
            sleep(Duration::from_millis(40)).await
        }
    })
    .await
    .unwrap()
}
fn row(i: usize) -> Row {
    Row {
        id: format!("row-{i:03}"),
        value: format!("value {i}"),
        blob: None,
    }
}
fn count(n: &Node, sql: &str) -> usize {
    n.connection()
        .unwrap()
        .query_row(sql, [], |r| r.get::<_, i64>(0))
        .unwrap() as usize
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parity_all_stores_immutable_rows_on_every_member() {
    let c = Cluster::configured(
        3,
        r#"[tables.notice]
type = "stray"
[tables.zoned]
type = "stray"
parity.zones = 2
[tables.two]
type = "stray"
parity.nodes = 2
[tables.unplaceable]
type = "stray"
parity.zones = 3"#,
    )
    .await;
    let n = &c.nodes[0];
    let zoned = n.placement("zoned\0id", &[]);
    assert_eq!(zoned.len(), 2);
    assert!(zoned.contains(&c.nodes[2].id()));
    assert_eq!(n.placement("two\0id", &[]).len(), 2);
    n.put_stray("notice", row(0), &[]).await.unwrap();
    let mut changed = row(0);
    changed.value.push('!');
    assert!(n.put_stray("notice", changed, &[]).await.is_err());
    eventually(|| {
        c.nodes.iter().all(|node| {
            count(
                node,
                "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
            ) == 1
        })
    })
    .await;
    assert_eq!(
        n.get_stray_from("notice", &row(0).id, &[]).await.unwrap(),
        Some(row(0))
    );
    let id = row(0).id;
    n.delete_stray("notice", &id).await.unwrap();
    n.put_stray("notice", row(1), &[]).await.unwrap();
    n.delete_stray("notice", &row(1).id).await.unwrap();
    for holder in &c.nodes {
        assert_eq!(
            count(
                holder,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL"
            ),
            2
        );
    }
    assert!(n.put_stray("notice", row(1), &[]).await.is_err());
    n.put_stray("zoned", row(2), &[]).await.unwrap();
    eventually(|| {
        let zoned_copies: Vec<_> = c
            .nodes
            .iter()
            .map(|node| {
                count(
                    node,
                    "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
                )
            })
            .collect();
        zoned_copies[2] == 1 && zoned_copies.iter().sum::<usize>() == 2
    })
    .await;
    n.put_stray("unplaceable", row(3), &[]).await.unwrap();
    assert_eq!(
        n.get_stray_from("unplaceable", &row(3).id, &[])
            .await
            .unwrap(),
        Some(row(3))
    );
    c.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_node_unique_race_and_transfer() {
    let c = Cluster::start(5).await;
    let n = &c.nodes;
    n[4].execute_synced("CREATE TABLE names(name TEXT UNIQUE)", &[])
        .await
        .unwrap();
    let wins = join_all(
        n.iter()
            .map(|node| node.execute_synced("INSERT INTO names VALUES('alice')", &[])),
    )
    .await;
    assert_eq!(wins.iter().filter(|r| r.is_ok()).count(), 1);
    let old = n[0].leader().unwrap();
    n.iter()
        .find(|n| n.id() == old)
        .unwrap()
        .leave()
        .await
        .unwrap();
    eventually(|| {
        n.iter()
            .filter(|p| p.id() != old)
            .all(|p| p.leader().is_some_and(|l| l != old))
    })
    .await;
    n[4].execute_synced("INSERT INTO names VALUES('bob')", &[])
        .await
        .unwrap();
    c.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_sql_and_tombstone_expiry() {
    let c = Cluster::configured(3, "[tables.box]\ntype='stray'").await;
    let db = c.nodes[0].connection().unwrap();
    db.execute_batch(
        "CREATE TABLE local.private(value TEXT); INSERT INTO local.private VALUES ('mine');",
    )
    .unwrap();
    assert_eq!(
        count(
            &c.nodes[1],
            "SELECT count(*) FROM local.sqlite_schema WHERE name='private'"
        ),
        0
    );
    assert_eq!(
        count(
            &c.nodes[0],
            "SELECT count(*) FROM pragma_database_list WHERE name IN ('synchronized','stray','local')"
        ),
        3
    );
    c.nodes[0].put_stray("box", row(0), &[]).await.unwrap();
    c.nodes[0].delete_stray("box", &row(0).id).await.unwrap();
    // Let every holder finish acknowledging this deletion before changing its timestamp.
    eventually(|| {
        c.nodes.iter().all(|n| {
            count(
                n,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
            ) == 1
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    // Each has met the others already.
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| count(n, "SELECT count(*) FROM stray.__murm_contact") == 2)
    })
    .await;
    // Age the persisted markers instead of making the suite wait out the grace.
    for n in &c.nodes {
        n.connection()
            .unwrap()
            .execute(
                "UPDATE stray.records SET deleted=1 WHERE deleted IS NOT NULL",
                [],
            )
            .unwrap();
        // As if every member had been in contact for long.
        n.connection()
            .unwrap()
            .execute("UPDATE stray.__murm_contact SET clear=0", [])
            .unwrap();
    }
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| count(n, "SELECT count(*) FROM stray.records") == 0)
    })
    .await;
    drop(db);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authorization_replay_and_revocation() {
    let c = Cluster::start(3).await;
    let leader = &c.nodes[0];
    let mut cfg = c.cfg[0].clone();
    cfg.node.listen = own_address();
    cfg.node.id = "guest".into();
    cfg.node.data_dir = c.dir.join("guest");
    let token = authorize(&cfg, leader);
    let guest_cfg = cfg.clone();
    let guest = Node::join(cfg.clone(), &token).await.unwrap();
    // Another node with the guest's authorization: it is for the guest's key only.
    cfg.node.id = "another".into();
    cfg.node.data_dir = c.dir.join("another");
    murmur::new_node_key(&cfg.node.data_dir.join(&cfg.node.key)).unwrap();
    let error = Node::join(cfg, &token).await.map(|_| ()).unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    eventually(|| {
        guest.leader() == Some(leader.id())
            && c.nodes
                .iter()
                .all(|n| n.live_members().contains(&guest.id()))
    })
    .await;
    guest
        .execute_synced("CREATE TABLE members(name TEXT)", &[])
        .await
        .unwrap();
    c.nodes[1].remove("guest").await.unwrap();
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| !n.live_members().contains(&guest.id()))
    })
    .await;
    assert!(
        guest
            .execute_synced("INSERT INTO members VALUES('removed')", &[])
            .await
            .is_err()
    );
    guest.stop().await.unwrap();
    let error = Node::start(guest_cfg.clone())
        .await
        .err()
        .expect("removed guest restarted");
    assert!(
        error
            .to_string()
            .contains("removed from the mesh; a removed key never joins again"),
        "{error}"
    );
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    // Not with a fresh authorization either.
    let error = Node::join(guest_cfg.clone(), &authorize(&guest_cfg, leader))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn secondary_deletes_without_a_raft_majority() {
    let c = Cluster::configured(3, "[tables.prekey]\ntype='stray'\nparity.nodes=2").await;
    let n = &c.nodes;
    let r = Row {
        id: "k1".into(),
        value: r#"{"owner_node":"peer-0"}"#.into(),
        blob: None,
    };
    n[0].put_stray("prekey", r.clone(), &["peer-0"])
        .await
        .unwrap();
    let secondary = n[0].placement_for_row("prekey\0peer-0", &[], &r.id)[1];
    let holder = n.iter().find(|p| p.id() == secondary).unwrap();
    eventually(|| count(holder, "SELECT count(*) FROM stray.records") == 1).await;
    for node in n.iter().filter(|p| p.id() != secondary) {
        node.stop().await.unwrap();
    }
    eventually(|| holder.live_members() == [secondary]).await;
    holder.delete_stray("prekey", &r.id).await.unwrap();
    assert!(
        holder
            .get_stray_from("prekey", &r.id, &[])
            .await
            .unwrap()
            .is_none()
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_hands_off_single_copies() {
    let c = Cluster::configured(3, "[tables.queue]\ntype='stray'\nparity.nodes=1").await;
    let home = &c.nodes[1];
    home.put_stray("queue", row(9), &["peer-1"]).await.unwrap();
    home.put_stray("queue", row(1), &["peer-1"]).await.unwrap();
    home.leave().await.unwrap();
    assert!(!c.nodes[0].live_members().contains(&home.id()));
    for i in [9, 1] {
        assert_eq!(
            c.nodes[0]
                .get_stray_from("queue", &row(i).id, &[])
                .await
                .unwrap(),
            Some(row(i))
        );
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_finishes_only_once_a_member_keeps_each_row() {
    // Every other member released the row on purpose some time ago (`forget_local`): a handoff they answer with
    // their release saves nothing, and the leaving node holds the only copy.
    let c = Cluster::configured(3, "[tables.queue]\ntype='stray'\nparity.nodes=1").await;
    let home = &c.nodes[1];
    home.put_stray("queue", row(9), &["peer-1"]).await.unwrap();
    let release = |n: &Node, on: bool| {
        let sql = if on {
            "INSERT INTO stray.__murm_released VALUES('queue'||char(0)||?)"
        } else {
            "DELETE FROM stray.__murm_released WHERE id='queue'||char(0)||?"
        };
        assert_eq!(
            n.connection().unwrap().execute(sql, [&row(9).id]).unwrap(),
            1
        );
    };
    for i in [0, 2] {
        release(&c.nodes[i], true);
    }
    let left = timeout(Duration::from_secs(30), home.leave()).await;
    let held = |c: &Cluster| {
        [0, 2]
            .iter()
            .map(|&i| {
                count(
                    &c.nodes[i],
                    "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
                )
            })
            .sum::<usize>()
    };
    assert!(
        !matches!(left, Ok(Ok(()))),
        "left while no member keeps its row ({} copies elsewhere)",
        held(&c)
    );
    // One member keeps it again: the leave goes on from where it stopped.
    release(&c.nodes[2], false);
    home.leave().await.unwrap();
    assert_eq!(
        c.nodes[0]
            .get_stray_from("queue", &row(9).id, &[])
            .await
            .unwrap(),
        Some(row(9))
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_finishes_only_once_a_member_keeps_each_delete() {
    // The leaving node holds the delete of a row another member still holds live, and every other member (the
    // holders of the row once it is gone, and the one asked after them) fails to store a delete (a failing
    // disk): the leave must not finish, or the row is back once it is gone.
    let c = Cluster::configured(4, "[tables.queue]\ntype='stray'\nparity.nodes=2").await;
    let home = &c.nodes[1];
    home.put_stray("queue", row(4), &["peer-1", "peer-0"])
        .await
        .unwrap();
    eventually(|| count(&c.nodes[0], "SELECT count(*) FROM stray.queue") == 1).await;
    let others = [0, 2, 3];
    let failing = |n: &Node, on: bool| {
        let sql = if on {
            "CREATE TRIGGER stray.no_delete_u BEFORE UPDATE ON records WHEN NEW.deleted IS NOT NULL
             BEGIN SELECT RAISE(ABORT,'disk I/O error'); END;
             CREATE TRIGGER stray.no_delete_i BEFORE INSERT ON records WHEN NEW.deleted IS NOT NULL
             BEGIN SELECT RAISE(ABORT,'disk I/O error'); END;"
        } else {
            "DROP TRIGGER stray.no_delete_u; DROP TRIGGER stray.no_delete_i;"
        };
        n.connection().unwrap().execute_batch(sql).unwrap();
    };
    for i in others {
        failing(&c.nodes[i], true);
    }
    let _ = home.delete_stray("queue", &row(4).id).await;
    let tombstones = "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL";
    assert_eq!(
        count(home, tombstones),
        1,
        "the delete is held by the leaving node"
    );
    let left = timeout(Duration::from_secs(30), home.leave()).await;
    let live = |c: &Cluster| {
        others
            .iter()
            .map(|&i| count(&c.nodes[i], "SELECT count(*) FROM stray.queue"))
            .sum::<usize>()
    };
    let refusal = match &left {
        Ok(Err(e)) => e.to_string(),
        other => panic!(
            "leave: {:?} ({} live copies elsewhere)",
            other
                .as_ref()
                .map(|r| r.as_ref().map(|_| ()).map_err(|e| e.to_string())),
            live(&c)
        ),
    };
    assert!(
        refusal.contains("no member keeps row") && refusal.contains(&row(4).id),
        "{refusal}"
    );
    // The members store deletes again: the leave goes on, and the row is gone everywhere.
    for i in others {
        failing(&c.nodes[i], false);
    }
    home.leave().await.unwrap();
    eventually(|| live(&c) == 0).await;
    assert_eq!(
        c.nodes[0]
            .get_stray_from("queue", &row(4).id, &[])
            .await
            .unwrap(),
        None
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_home_stores_at_both_homes_with_parity() {
    let c = Cluster::configured(3, "[tables.mail]\ntype='stray'\nparity={}").await;
    let n = &c.nodes[0];
    let recipient = "peer-2";
    let mut r = row(0);
    r.value = serde_json::json!({"sender":"peer-1","recipient":recipient}).to_string();
    n.put_stray("mail", r.clone(), &["peer-1", recipient])
        .await
        .unwrap();
    eventually(|| {
        c.nodes.iter().enumerate().all(|(i, node)| {
            count(node, "SELECT count(*) FROM stray.records") == usize::from(i != 0)
        })
    })
    .await;
    assert_eq!(
        n.get_stray_from("mail", &r.id, &[]).await.unwrap(),
        Some(r.clone())
    );
    n.delete_stray("mail", &r.id).await.unwrap();
    for (i, node) in c.nodes.iter().enumerate() {
        assert_eq!(
            count(
                node,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL"
            ),
            usize::from(i != 0)
        );
    }
    let mut same = row(1);
    same.value = r#"{"sender":"peer-1","recipient":"peer-1"}"#.into();
    n.put_stray("mail", same, &["peer-1", "peer-1"])
        .await
        .unwrap();
    let copies: Vec<_> = c
        .nodes
        .iter()
        .map(|node| {
            count(
                node,
                "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
            )
        })
        .collect();
    assert_eq!(copies[1], 1);
    assert_eq!(copies.iter().sum::<usize>(), 1);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn row_nodes_survive_parity_and_leave() {
    let c = Cluster::configured(4, "[tables.mail]\ntype='stray'\nparity.nodes=2").await;
    let n = &c.nodes;
    // This ID hashes to peer-0 and peer-1. Prefer peer-2 for the second copy.
    let r = row(11);
    n[0].put_stray("mail", r.clone(), &["peer-2"])
        .await
        .unwrap();
    let copies = |i| count(&n[i], "SELECT count(*) FROM stray.mail");
    eventually(|| [copies(0), copies(1), copies(2), copies(3)] == [1, 0, 1, 0]).await;
    let id = n[2].id().to_string();
    let hints = [id.as_str()];
    for hints in [&hints[..], &[]] {
        assert_eq!(
            n[3].get_stray_from("mail", &r.id, hints)
                .await
                .unwrap()
                .as_ref(),
            Some(&r)
        );
    }
    n[2].leave().await.unwrap();
    eventually(|| {
        !n[3].live_members().contains(&n[2].id())
            && copies(0) == 1
            && copies(1) == 1
            && copies(3) == 0
    })
    .await;
    for hints in [&hints[..], &[]] {
        assert_eq!(
            n[3].get_stray_from("mail", &r.id, hints)
                .await
                .unwrap()
                .as_ref(),
            Some(&r)
        );
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_then_reusing_a_name_preserves_the_old_home() {
    let c = Cluster::configured(3, "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let leader = &c.nodes[0];
    let reader = &c.nodes[1];
    let mut cfg = c.cfg[0].clone();
    cfg.node.id = "C".into();
    cfg.node.listen = own_address();
    cfg.node.data_dir = c.dir.join("first-C");
    let old = Node::join(cfg.clone(), &authorize(&cfg, leader))
        .await
        .unwrap();
    eventually(|| leader.live_members().contains(&old.id()) && old.leader().is_some()).await;
    let original = row(1);
    leader
        .put_stray("mail", original.clone(), &["C"])
        .await
        .unwrap();
    assert_eq!(count(&old, "SELECT count(*) FROM stray.mail"), 1);

    leader.remove("C").await.unwrap();
    eventually(|| !reader.members().iter().any(|m| m.id == old.id())).await;
    old.leave().await.unwrap();
    assert_eq!(
        reader
            .get_stray_from("mail", &original.id, &["C"])
            .await
            .unwrap(),
        Some(original.clone())
    );
    let page = reader
        .query_stray("mail", "", &[], "id", 10, &["C"])
        .await
        .unwrap();
    assert!(page.complete);
    assert_eq!(page.rows.as_slice(), std::slice::from_ref(&original));

    cfg.node.data_dir = c.dir.join("second-C");
    let new = Node::join(cfg.clone(), &authorize(&cfg, leader))
        .await
        .unwrap();
    assert_ne!(old.id(), new.id());
    eventually(|| reader.live_members().contains(&new.id())).await;
    let fresh = row(2);
    reader
        .put_stray("mail", fresh.clone(), &["C"])
        .await
        .unwrap();
    // The name finds what was addressed to it before and after it was taken again.
    let page = reader
        .query_stray("mail", "", &[], "id", 10, &["C"])
        .await
        .unwrap();
    assert!(page.complete);
    assert_eq!(page.rows, [original.clone(), fresh]);
    let old_id = old.id().to_string();
    let page = reader
        .query_stray("mail", "", &[], "id", 10, &[&old_id])
        .await
        .unwrap();
    assert!(page.complete);
    assert_eq!(page.rows, [original]);
    new.stop().await.unwrap();
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hinted_queries_only_scan_the_requested_members() {
    let c = Cluster::configured(3, "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let reader = &c.nodes[0];
    for (i, home) in ["peer-0", "peer-1", "peer-2"].iter().enumerate() {
        reader.put_stray("mail", row(i), &[home]).await.unwrap();
    }
    c.nodes[2].stop().await.unwrap();
    eventually(|| !reader.live_members().contains(&c.nodes[2].id())).await;
    let page = reader
        .query_stray("mail", "", &[], "id", 10, &["peer-1"])
        .await
        .unwrap();
    assert_eq!(page.rows, [row(1)]);
    assert!(page.complete);
    // The exact-ID fast path ordinarily finds this local row.
    let page = reader
        .query_stray("mail", "id=?", &[row(0).id.into()], "id", 1, &["peer-1"])
        .await
        .unwrap();
    assert!(page.rows.is_empty());
    assert!(page.complete);
    let page = reader
        .query_stray("mail", "", &[], "id", 10, &["peer-1", "peer-2"])
        .await
        .unwrap();
    assert_eq!(page.rows, [row(1)]);
    assert!(!page.complete);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eventual_replication_reaches_all_three_nodes_with_row_and_tombstone() {
    let c = Cluster::configured(3, "[tables.broadcast]\ntype='stray'\nparity.share=1.0").await;
    let n = &c.nodes[0];
    let r = row(0);
    assert_eq!(n.placement("broadcast\0row-000", &[]).len(), 3);
    n.put_stray("broadcast", r.clone(), &[]).await.unwrap();
    assert_eq!(
        n.get_stray_from("broadcast", &r.id, &[]).await.unwrap(),
        Some(r.clone())
    );
    eventually(|| {
        c.nodes.iter().all(|p| {
            count(
                p,
                "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
            ) == 1
        })
    })
    .await;
    n.delete_stray("broadcast", &r.id).await.unwrap();
    eventually(|| {
        c.nodes.iter().all(|p| {
            count(
                p,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
            ) == 1
        })
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn percentage_parity_refills_a_lost_spare() {
    let c =
        Cluster::configured_with_grace(5, "[tables.mail]\ntype='stray'\nparity.share=0.6", Some(1))
            .await;
    let mut r = row(0);
    r.value = r#"{"hub":"peer-1"}"#.into();
    c.nodes[4]
        .put_stray("mail", r.clone(), &["peer-1"])
        .await
        .unwrap();
    let copies = || {
        c.nodes
            .iter()
            .map(|node| count(node, "SELECT count(*) FROM stray.records") == 1)
            .collect::<Vec<_>>()
    };
    eventually(|| copies().into_iter().filter(|p| *p).count() == 3).await;
    let initial = copies();
    assert!(initial[1]);
    assert_eq!(initial.iter().filter(|&&present| present).count(), 3);
    let reader = initial.iter().position(|present| !*present).unwrap();
    assert_eq!(
        c.nodes[reader]
            .get_stray_from("mail", &r.id, &[])
            .await
            .unwrap(),
        Some(r.clone())
    );
    let spare = (0..5).find(|&i| i != 1 && initial[i]).unwrap();
    c.nodes[spare].stop().await.unwrap();
    eventually(|| {
        let present = copies();
        present[1] && (0..5).filter(|&i| i != spare && present[i]).count() == 3
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_returns_a_row_to_its_restarted_home() {
    let mut c = Cluster::configured(3, "[tables.mail]\ntype='stray'\nparity.nodes=2").await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[..2].iter().all(|n| n.live_members().len() == 2)).await;
    let mut r = row(0);
    r.value = r#"{"hub":"peer-2"}"#.into();
    c.nodes[0]
        .put_stray("mail", r.clone(), &["peer-2"])
        .await
        .unwrap();
    let sql = "SELECT count(*) FROM stray.records";
    eventually(|| c.nodes[..2].iter().all(|n| count(n, sql) == 1)).await;
    assert_eq!(
        c.nodes[1].get_stray_from("mail", &r.id, &[]).await.unwrap(),
        Some(r)
    );
    // A restart must also find the holders when only the seed address is current.
    c.cfg[2].cluster.seeds = vec![c.cfg[0].node.listen.to_string()];
    {
        let db =
            rusqlite::Connection::open(c.cfg[2].node.data_dir.join("synchronized.db")).unwrap();
        let data: Vec<u8> = db
            .query_row("SELECT value FROM raft_meta WHERE key='roster'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let mut roster: serde_json::Value = serde_json::from_slice(&data).unwrap();
        for peer in roster["peers"].as_object_mut().unwrap().values_mut() {
            if peer["name"] != "peer-2" {
                peer["addr"] = "127.0.0.1:1".into();
            }
        }
        db.execute(
            "UPDATE raft_meta SET value=? WHERE key='roster'",
            [serde_json::to_vec(&roster).unwrap()],
        )
        .unwrap();
    }
    // Only the seed still points to a reachable member in this saved roster.
    c.cfg[2].cluster.seeds = vec![c.cfg[0].node.listen.to_string()];
    {
        let db =
            rusqlite::Connection::open(c.cfg[2].node.data_dir.join("synchronized.db")).unwrap();
        let data: Vec<u8> = db
            .query_row("SELECT value FROM raft_meta WHERE key='roster'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let mut roster: serde_json::Value = serde_json::from_slice(&data).unwrap();
        for peer in roster["peers"].as_object_mut().unwrap().values_mut() {
            if peer["name"] != "peer-2" {
                peer["addr"] = "127.0.0.1:1".into();
            }
        }
        db.execute(
            "UPDATE raft_meta SET value=? WHERE key='roster'",
            [serde_json::to_vec(&roster).unwrap()],
        )
        .unwrap();
    }
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| {
        count(&c.nodes[2], sql) == 1
            && c.nodes[..2].iter().map(|n| count(n, sql)).sum::<usize>() == 1
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_writer_resumes_an_undelivered_fresh_row() {
    const CHILD_DIR: &str = "MURM_TEST_KILLED_WRITER";
    if let Some(dir) = std::env::var_os(CHILD_DIR) {
        let mut cfg = pinned(
            Config::from_toml(&format!(
                "{}\n{TWO_COPY_MAIL}",
                include_str!("../murmur.example.toml")
            ))
            .unwrap(),
        );
        cfg.node.id = "peer-1".into();
        cfg.node.zone = "eu".into();
        cfg.cluster.voters = 3;
        cfg.node.data_dir = PathBuf::from(dir);
        cfg.node.listen = std::env::var("MURM_TEST_WRITER_LISTEN")
            .unwrap()
            .parse()
            .unwrap();
        let marker = cfg.node.data_dir.join("acknowledged");
        let node = Node::start(cfg).await.unwrap();
        eventually(|| node.live_members().len() == 3).await;
        node.put_stray("mail", row(91), &["peer-1", "peer-2"])
            .await
            .unwrap();
        eventually(|| node.outbound_copy_count() > 0).await;
        std::fs::write(marker, []).unwrap();
        std::future::pending::<()>().await;
        return;
    }
    let mut c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let receiver = c.nodes[2].connection().unwrap();
    receiver.execute_batch("CREATE TRIGGER stray.hold BEFORE INSERT ON mail WHEN NEW.id='row-091' BEGIN SELECT RAISE(ABORT,'retry'); END").unwrap();
    c.nodes[1].stop().await.unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "killed_writer_resumes_an_undelivered_fresh_row"])
        .env(CHILD_DIR, &c.cfg[1].node.data_dir)
        .env("MURM_TEST_WRITER_LISTEN", c.cfg[1].node.listen.to_string())
        .spawn()
        .unwrap();
    eventually(|| {
        assert!(child.try_wait().unwrap().is_none());
        c.cfg[1].node.data_dir.join("acknowledged").exists()
    })
    .await;
    child.kill().unwrap();
    child.wait().unwrap();
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    assert_eq!(
        count(
            &c.nodes[1],
            "SELECT count(*) FROM stray.spread WHERE lane=1"
        ),
        1
    );
    receiver.execute_batch("DROP TRIGGER stray.hold").unwrap();
    eventually(|| {
        count(
            &c.nodes[2],
            "SELECT count(*) FROM stray.mail WHERE id='row-091'",
        ) == 1
            && count(&c.nodes[1], "SELECT count(*) FROM stray.spread") == 0
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrelated_disconnect_does_not_repeat_a_finished_copy() {
    let c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let source = &c.nodes[0];
    let receiver = c.nodes[1].connection().unwrap();
    receiver
        .execute_batch("BEGIN; UPDATE stray.mail SET id=id WHERE 0")
        .unwrap();
    let before = source.outbound_copy_count();
    source
        .put_stray("mail", row(1), &["peer-0", "peer-1"])
        .await
        .unwrap();
    eventually(|| source.outbound_copy_count() > before).await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| source.live_members().len() == 2).await;
    receiver.execute_batch("COMMIT").unwrap();
    eventually(|| count(source, "SELECT count(*) FROM stray.spread") == 0).await;
    assert_eq!(count(&c.nodes[1], "SELECT count(*) FROM stray.mail"), 1);
    assert_eq!(source.outbound_copy_count() - before, 1);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_offline_home_drains_parked_tombstone() {
    let c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let source = &c.nodes[0];
    source
        .put_stray("mail", row(1), &["peer-0", "peer-2"])
        .await
        .unwrap();
    eventually(|| count(&c.nodes[2], "SELECT count(*) FROM stray.mail") == 1).await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| source.live_members().len() == 2).await;
    source.delete_stray("mail", &row(1).id).await.unwrap();
    eventually(|| count(source, "SELECT count(*) FROM stray.spread WHERE lane=2") == 1).await;
    source.remove("peer-2").await.unwrap();
    eventually(|| {
        count(source, "SELECT count(*) FROM stray.spread") == 0
            && count(
                &c.nodes[1],
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
            ) == 1
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_row_reaches_a_healthy_peer_while_another_fresh_copy_is_blocked() {
    let c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let source = &c.nodes[1];
    let blocker = c.nodes[2].connection().unwrap();
    blocker
        .execute_batch("BEGIN; UPDATE stray.mail SET id=id WHERE 0")
        .unwrap();
    let before = source.outbound_copy_count();
    source
        .put_stray("mail", row(1), &["peer-1", "peer-2"])
        .await
        .unwrap();
    eventually(|| source.outbound_copy_count() > before).await;
    let mut delivered = c.nodes[0].subscribe("mail");
    source
        .put_stray("mail", row(2), &["peer-1", "peer-0"])
        .await
        .unwrap();
    timeout(Duration::from_secs(1), delivered.recv())
        .await
        .expect("healthy peer waited for blocked peer")
        .unwrap();
    blocker.execute_batch("COMMIT").unwrap();
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_passes_a_hung_peers_full_window() {
    let mut c = Cluster::configured(3, TWO_COPY_MAIL).await;
    c.nodes[1].stop().await.unwrap();
    seed_queued_copies(&c, 0, 20_000);
    let blocker = c.nodes[2].connection().unwrap();
    blocker
        .execute_batch("BEGIN; UPDATE stray.mail SET value=value WHERE 0")
        .unwrap();
    let mut delivered = c.nodes[0].subscribe("mail");
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    timeout(Duration::from_secs(2), async {
        while delivered.recv().await.unwrap().id != "healthy-repair" {}
    })
    .await
    .expect("repair to healthy peer waited for hung peer");
    timeout(Duration::from_secs(1),async {while count(&c.nodes[1], "SELECT count(*) FROM stray.spread JOIN stray.records USING(slot) WHERE instr(id,'healthy-repair')>0")!=0 {sleep(Duration::from_millis(10)).await;}}).await.expect("ack to healthy peer waited for unrelated repair");
    blocker.execute_batch("COMMIT").unwrap();
    c.finish().await;
}

// Seed the same durable queue a restarted node would find, without timing
// 20,000 foreground writes as part of the isolation experiment.
fn seed_queued_copies(c: &Cluster, lane: i64, count: usize) {
    let mut db = rusqlite::Connection::open(c.cfg[1].node.data_dir.join("stray.db")).unwrap();
    let tx = db.transaction().unwrap();
    let home = format!("mail\0\0{}", c.nodes[1].id());
    for i in 0..=count {
        let (id, peer) = if i == count {
            ("healthy-repair".to_owned(), 0)
        } else {
            (format!("blocked-{i}"), 2)
        };
        tx.prepare_cached("INSERT INTO mail(id,value) VALUES(?,'value')")
            .unwrap()
            .execute([&id])
            .unwrap();
        tx.prepare_cached(
            "INSERT INTO records(id,addr,value,blob,written,has_nodes) VALUES(?,?,'',0,1,1)",
        )
        .unwrap()
        .execute(rusqlite::params![format!("mail\0{id}"), home])
        .unwrap();
        let slot = tx.last_insert_rowid();
        tx.prepare_cached("INSERT INTO aliases VALUES(?,?)")
            .unwrap()
            .execute(rusqlite::params![
                slot,
                format!("mail\0\0{}", c.nodes[peer].id())
            ])
            .unwrap();
        tx.prepare_cached("INSERT INTO spread(slot,lane,known_holders) VALUES(?,?,?)")
            .unwrap()
            .execute(rusqlite::params![slot, lane, (lane == 0).then_some("[]")])
            .unwrap();
    }
    tx.commit().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_fresh_backlog_leaves_cpu_and_healthy_peer_available() {
    let mut c = Cluster::configured(3, TWO_COPY_MAIL).await;
    c.nodes[1].stop().await.unwrap();
    seed_queued_copies(&c, 1, 20_000);
    let blocker = c.nodes[2].connection().unwrap();
    blocker
        .execute_batch("BEGIN; UPDATE stray.mail SET value=value WHERE 0")
        .unwrap();
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    let source = &c.nodes[1];
    eventually(|| source.outbound_copy_count() >= 512).await;
    let mut healthy = c.nodes[0].subscribe("mail");
    let mut samples = Vec::new();
    for i in 0..100 {
        let start = std::time::Instant::now();
        let id = format!("latency-{i}");
        let homes: &[&str] = if i % 10 == 0 {
            &["peer-1", "peer-2", "peer-0"]
        } else {
            &["peer-1", "peer-0"]
        };
        let mut r = row(i);
        r.id = id.clone();
        source.put_stray("mail", r, homes).await.unwrap();
        timeout(Duration::from_secs(2), async {
            while healthy.recv().await.unwrap().id != id {}
        })
        .await
        .expect("healthy copy blocked");
        samples.push(start.elapsed());
    }
    samples.sort_unstable();
    assert!(
        samples[98] < Duration::from_secs(1),
        "p99 {:?}",
        samples[98]
    );
    // Include every node and its SQLite threads in the CPU budget.
    let ticks = || {
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        stat.rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .skip(11)
            .take(2)
            .map(|v| v.parse::<u64>().unwrap())
            .sum::<u64>()
    };
    let hz = String::from_utf8(
        std::process::Command::new("getconf")
            .arg("CLK_TCK")
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .parse::<f64>()
    .unwrap();
    let start = std::time::Instant::now();
    let before = ticks();
    sleep(Duration::from_secs(3)).await;
    let cores = (ticks() - before) as f64 / hz / start.elapsed().as_secs_f64();
    println!(
        "20k blocked: healthy p99 {:?}, max {:?}, quiet CPU {cores:.3} cores",
        samples[98], samples[99]
    );
    assert!(cores < 0.75, "blocked backlog used {cores:.2} cores");
    assert_eq!(
        count(
            &c.nodes[2],
            "SELECT count(*) FROM stray.mail WHERE id LIKE 'blocked-%'"
        ),
        0
    );
    blocker.execute_batch("COMMIT").unwrap();
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_resumes_pending_parity_and_new_rows_bypass_repair() {
    const BACKLOG: usize = 2048;
    // This fixture needs the settled rows on substitutes before restarting the source.
    let mut c = Cluster::configured_with_grace(3, TWO_COPY_MAIL, Some(1)).await;
    let write = |node: Node, prefix: &'static str, i, homes: [&'static str; 2]| async move {
        let mut r = row(i);
        r.id = format!("{prefix}-{i}");
        node.put_stray("mail", r, &homes).await.unwrap();
    };
    for i in 0..256 {
        write(c.nodes[1].clone(), "settled", i, ["peer-1", "peer-0"]).await;
    }
    eventually(|| {
        count(&c.nodes[0], "SELECT count(*) FROM stray.mail") == 256
            && count(&c.nodes[1], "SELECT count(*) FROM stray.spread") == 0
    })
    .await;
    // Keep real first copies pending across the restart, in front of the new row.
    let receiver = c.nodes[2].connection().unwrap();
    receiver
        .execute_batch(
            "CREATE TRIGGER stray.reject_backlog BEFORE INSERT ON mail
        WHEN NEW.id LIKE 'backlog-%' BEGIN SELECT RAISE(ABORT,'not ready'); END",
        )
        .unwrap();
    for page in (0..BACKLOG).step_by(64) {
        join_all(
            (page..page + 64)
                .map(|i| write(c.nodes[1].clone(), "backlog", i, ["peer-1", "peer-2"])),
        )
        .await;
    }
    c.nodes[1].stop().await.unwrap();
    eventually(|| c.nodes[0].live_members().len() == 2).await;
    eventually(|| {
        count(
            &c.nodes[2],
            "SELECT count(*) FROM stray.mail WHERE id LIKE 'settled-%'",
        ) == 256
            && c.nodes[2].live_members().len() == 2
            && count(&c.nodes[0], "SELECT count(*) FROM stray.spread") == 0
    })
    .await;
    // Tombstones must wait for the offline original holder even after copying to its spare.
    for i in 0..16 {
        write(c.nodes[0].clone(), "offline", i, ["peer-0", "peer-1"]).await;
        c.nodes[0]
            .delete_stray("mail", &format!("offline-{i}"))
            .await
            .unwrap();
    }
    eventually(|| {
        count(
            &c.nodes[0],
            "SELECT count(*) FROM stray.spread WHERE lane=2",
        ) == 16
            && count(
                &c.nodes[0],
                "SELECT count(*) FROM stray.spread WHERE lane<>2",
            ) == 0
    })
    .await;
    let before = c.nodes[0].outbound_copy_count();
    for i in 0..8 {
        write(c.nodes[0].clone(), "awake", i, ["peer-0", "peer-2"]).await;
        eventually(|| {
            count(
                &c.nodes[0],
                "SELECT count(*) FROM stray.spread WHERE lane<>2",
            ) == 0
        })
        .await;
    }
    assert_eq!(
        c.nodes[0].outbound_copy_count() - before,
        8,
        "parked rows sent again"
    );

    let via = c.nodes[1].connection().unwrap();
    via.execute_batch(
        "CREATE TABLE stray.requeued(id);
        CREATE TRIGGER stray.count_requeues AFTER INSERT ON spread
        WHEN EXISTS(SELECT 1 FROM records WHERE slot=NEW.slot AND instr(id,'settled-')>0)
        BEGIN INSERT INTO requeued VALUES(NEW.slot); END",
    )
    .unwrap();
    receiver
        .execute_batch(
            "DROP TRIGGER stray.reject_backlog; BEGIN; UPDATE stray.mail SET id=id WHERE 0",
        )
        .unwrap();
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    eventually(|| c.nodes[1].outbound_copy_count() > 0).await;
    let mut delivered = c.nodes[0].subscribe("mail");
    timeout(Duration::from_secs(1), async {
        write(c.nodes[1].clone(), "fresh", 0, ["peer-1", "peer-0"]).await;
        while delivered.recv().await.unwrap().id != "fresh-0" {}
    })
    .await
    .expect("fresh row waited behind a blocked repair page");
    let healthy = c.nodes[0].connection().unwrap();
    healthy.execute_batch("CREATE TRIGGER stray.transient BEFORE INSERT ON mail WHEN NEW.id='retry-0' BEGIN SELECT RAISE(ABORT,'temporary'); END").unwrap();
    write(c.nodes[1].clone(), "retry", 0, ["peer-1", "peer-0"]).await;
    // Leave time for a failed delivery before clearing the receiver error.
    sleep(Duration::from_millis(350)).await;
    assert_eq!(
        count(
            &c.nodes[1],
            "SELECT count(*) FROM stray.spread JOIN stray.records USING(slot) WHERE lane=1 AND instr(id,'retry-0')>0"
        ),
        1
    );
    healthy
        .execute_batch("DROP TRIGGER stray.transient")
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while delivered.recv().await.unwrap().id != "retry-0" {}
    })
    .await
    .expect("transient error stranded fresh work behind a blocked peer");
    assert!(count(&c.nodes[1], "SELECT count(*) FROM stray.spread") >= BACKLOG);
    receiver.execute_batch("COMMIT").unwrap();
    eventually(|| {
        count(
            &c.nodes[2],
            "SELECT count(*) FROM stray.mail WHERE id LIKE 'backlog-%'",
        ) == BACKLOG
            && count(&c.nodes[0], "SELECT count(*) FROM stray.spread") == 0
            && count(&c.nodes[1], "SELECT count(*) FROM stray.spread") == 0
    })
    .await;
    assert_eq!(count(&c.nodes[1], "SELECT count(*) FROM stray.requeued"), 0);
    assert_eq!(
        count(
            &c.nodes[1],
            "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL AND instr(id,'offline-')>0"
        ),
        16
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stray_write_and_mesh_read_precede_parity() {
    let mut c = Cluster::configured(3, "[tables.triplicate]\ntype='stray'\nparity.nodes=3").await;
    c.nodes[2].stop().await.unwrap();
    let reader = &c.nodes[1];
    reader.connection().unwrap().execute_batch("CREATE TRIGGER stray.reject_insert BEFORE INSERT ON records BEGIN SELECT RAISE(ABORT,'parity blocked'); END").unwrap();
    let mut first = c.nodes[0].subscribe("triplicate");
    let mut parity = reader.subscribe("triplicate");
    let r = row(9);
    c.nodes[0]
        .put_stray("triplicate", r.clone(), &[])
        .await
        .unwrap();
    let sql = "SELECT count(*) FROM stray.records";
    assert_eq!(count(&c.nodes[0], sql), 1);
    assert_eq!(count(reader, sql), 0);
    assert_eq!(first.try_recv().unwrap().id, r.id);
    assert!(matches!(
        parity.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    eventually(|| reader.live_members().len() == 2).await;
    assert_eq!(
        reader
            .get_stray_from("triplicate", &r.id, &[])
            .await
            .unwrap(),
        Some(r)
    );
    reader
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER stray.reject_insert")
        .unwrap();
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| c.nodes.iter().all(|node| count(node, sql) == 1)).await;
    assert_eq!(parity.try_recv().unwrap().id, "row-009");
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stray_read_combines_home_and_other_holders() {
    let c = Cluster::configured(3, "[tables.inbox]\ntype='stray'").await;
    let addr = "inbox\0peer-0";
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    for (index, entries) in [
        vec![("a", None), ("b", None)],
        vec![("a", Some(now - 1)), ("c", None)],
        vec![("a", Some(now)), ("b", None)],
    ]
    .into_iter()
    .enumerate()
    {
        let db = c.nodes[index].connection().unwrap();
        for (id, deleted) in entries {
            let target = if deleted.is_some() {
                "__murm_deleted_inbox"
            } else {
                "inbox"
            };
            db.execute(
                &format!("INSERT OR IGNORE INTO stray.{target}(id,value) VALUES(?,'msg')"),
                [id],
            )
            .unwrap();
            db.execute(
                "INSERT INTO stray.records(id,addr,value,blob,deleted) VALUES(?,?,'msg',0,?) ON CONFLICT(id) DO UPDATE SET deleted=excluded.deleted WHERE excluded.deleted IS NOT NULL",
                rusqlite::params![format!("inbox\0{id}"), addr, deleted],
            )
            .unwrap();
        }
    }
    for node in &c.nodes[1..] {
        node.connection()
            .unwrap()
            .execute_batch(
                "BEGIN;
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO stray.__murm_deleted_inbox SELECT printf('%05d',i),'msg' FROM n;
             INSERT INTO stray.records(id,addr,value,blob,deleted)
             SELECT 'inbox'||char(0)||id,'inbox'||char(0)||id,'',0,unixepoch()
             FROM stray.__murm_deleted_inbox WHERE id<'a';
             COMMIT;",
            )
            .unwrap();
    }
    let rows = c.nodes[1]
        .query_stray("inbox", "", &[], "id", 10, &[])
        .await
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["b", "c"]
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_sql_from_followers_is_ordered_and_table_scoped() {
    let mut c = Cluster::configured(3, "[tables.profile]\ntype='synced'").await;
    c.nodes[1]
        .execute_synced(
            "CREATE TABLE account(seq INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE,
            value TEXT CHECK(length(value)>0), token BLOB DEFAULT(randomblob(16)),
            created TEXT DEFAULT CURRENT_TIMESTAMP);
         CREATE INDEX account_value ON account(value);
         CREATE TABLE profile(id TEXT PRIMARY KEY,value TEXT)",
            &[],
        )
        .await
        .unwrap();
    let insert = "INSERT INTO account(name,value) VALUES(?,?)";
    let args = |value: &str| {
        [
            murmur::Value::Text("alice".into()),
            murmur::Value::Text(value.into()),
        ]
    };
    let one = args("one");
    let two = args("two");
    let (a, b) = tokio::join!(
        c.nodes[1].execute_synced(insert, &one),
        c.nodes[2].execute_synced(insert, &two)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    assert!(a.err().or(b.err()).unwrap().to_string().contains("UNIQUE"));
    c.nodes[1]
        .execute_synced("INSERT INTO profile VALUES('alice','profile')", &[])
        .await
        .unwrap();
    c.nodes[2]
        .execute_synced(
            "UPDATE account SET value=? WHERE name=?",
            &[
                murmur::Value::Text("new".into()),
                murmur::Value::Text("alice".into()),
            ],
        )
        .await
        .unwrap();
    eventually(|| {
        c.nodes.iter().all(|n| {
            count(
                n,
                "SELECT count(*) FROM synchronized.account WHERE value='new'",
            ) == 1
        })
    })
    .await;
    c.nodes[2].stop().await.unwrap();
    c.nodes[0]
        .execute_synced("CREATE TABLE audit AS SELECT token FROM account", &[])
        .await
        .unwrap();
    c.cfg[2].cluster.seeds = vec![c.cfg[0].node.listen.to_string()];
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| {
        count(
            &c.nodes[2],
            "SELECT count(*) FROM synchronized.sqlite_master WHERE name='audit'",
        ) == 1
    })
    .await;
    assert_eq!(
        count(
            &c.nodes[2],
            "SELECT count(*) FROM synchronized.audit JOIN synchronized.account USING(token)"
        ),
        1
    );
    let values: Vec<_> = c
        .nodes
        .iter()
        .map(|node| {
            node.connection()
                .unwrap()
                .query_row(
                    "SELECT seq,hex(token),created FROM synchronized.account",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    },
                )
                .unwrap()
        })
        .collect();
    assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
    c.nodes[1]
        .execute_synced(
            "DELETE FROM account WHERE name=?",
            &[murmur::Value::Text("alice".into())],
        )
        .await
        .unwrap();
    eventually(|| {
        c.nodes.iter().all(|n| {
            count(n, "SELECT count(*) FROM synchronized.account") == 0
                && count(
                    n,
                    "SELECT count(*) FROM synchronized.profile WHERE value='profile'",
                ) == 1
        })
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_logs_join_and_acknowledges_admin_commands() {
    use std::process::{Command, Stdio};

    let c = Cluster::start(3).await;
    let config = c.dir.join("cli.toml");
    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_murmur"));
        cmd.env("MURMUR_CONFIG", &config)
            .env("RUST_LOG", "murmur=info")
            .env("TOKIO_WORKER_THREADS", "2");
        cmd
    };
    let out = |args: &[&str]| {
        let output = command().args(args).output().unwrap();
        assert!(output.status.success(), "murmur {args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    // The operator's key, and its pin: what the operator keeps and what every config holds.
    let operator_key = c.dir.join("operator.key");
    let pin = out(&["operator-key", "new", operator_key.to_str().unwrap()]);
    assert_eq!(
        pin,
        out(&["operator-key", "public", operator_key.to_str().unwrap()])
    );
    std::fs::write(&config, format!(
        "[node]\nid='cli'\nlisten='127.0.0.1:0'\ndata_dir='{}'\nkey='node.key'\n[cluster]\nmesh='example'\noperator_keys=['{pin}']\nvoters=3\nseeds=[]",
        c.dir.join("cli").display()
    )).unwrap();
    // The members trust that operator key too: their configs pin it, and they start again with it.
    // (Here: the test operator's authorization would not do, the CLI's own key must.)
    let mut c = c;
    for i in 0..3 {
        c.nodes[i].stop().await.unwrap();
        c.cfg[i].cluster.operator_keys.push(pin.clone());
    }
    let started = join_all(c.cfg.iter().map(|cfg| Node::start(cfg.clone()))).await;
    c.nodes = started.into_iter().map(Result::unwrap).collect();
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| n.leader().is_some() && n.live_members().len() == 3)
    })
    .await;
    // The node's key is made on its machine; the operator signs for it.
    let node_key = out(&["node-key", "new"]);
    assert_eq!(node_key, out(&["node-key", "public"]));
    let via = c.nodes[0].contact();
    let via = format!("{}={}", via.addr, murmur::key_id_hex(&via.key));
    let authorization = c.dir.join("cli.authorization");
    out(&[
        "authorize",
        "--operator-key",
        operator_key.to_str().unwrap(),
        "--node-pub",
        &node_key,
        "--name",
        "cli",
        "--via",
        &via,
        "--role",
        "learner",
        "--valid",
        "10m",
        "--out",
        authorization.to_str().unwrap(),
    ]);
    let log = c.dir.join("cli.log");
    let mut child = command()
        .args(["join", authorization.to_str().unwrap()])
        .stderr(Stdio::from(std::fs::File::create(&log).unwrap()))
        .spawn()
        .unwrap();
    let result = timeout(Duration::from_secs(15), async {
        loop {
            if child.try_wait().unwrap().is_some() {
                return false;
            }
            if c.nodes[0]
                .members()
                .iter()
                .any(|m| m.name == "cli" && m.live)
                && std::os::unix::net::UnixStream::connect(c.dir.join("cli/admin.sock")).is_ok()
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        // A client that disconnects mid-command or never finishes its request
        // must not prevent later commands from reaching the node.
        use std::io::Write;
        let socket = c.dir.join("cli/admin.sock");
        let mut broken = std::os::unix::net::UnixStream::connect(&socket).unwrap();
        broken.write_all(&[0xff]).unwrap();
        drop(broken);
        let _idle = std::os::unix::net::UnixStream::connect(socket).unwrap();
        // The members with id and generation; a remove names both, not a name.
        let listed = command().arg("members").output().unwrap();
        let text = String::from_utf8_lossy(&listed.stdout).to_string();
        let Some(line) = text.lines().find(|l| l.split('\t').nth(2) == Some("cli")) else {
            eprintln!("murmur members returned {listed:?}");
            return false;
        };
        let fields: Vec<String> = line.split('\t').map(String::from).collect();
        let (id, generation) = (fields[0].clone(), fields[1].clone());
        // Live, not retired, learner-only as authorized, no voter, no markers.
        if fields[4..] != ["true", "false", "learner", "false", "-"] {
            eprintln!("murmur members returned {line}");
            return false;
        }
        // The operator changes its role: an authorization without --via, signed later than the join's (seconds).
        sleep(Duration::from_millis(1100)).await;
        let role = c.dir.join("cli.role");
        let signed = command()
            .args([
                "authorize",
                "--operator-key",
                operator_key.to_str().unwrap(),
                "--node-pub",
                &node_key,
                "--name",
                "cli",
                "--role",
                "auto",
                "--marker",
                "backup",
                "--out",
                role.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        let changed = command()
            .args(["grant", role.to_str().unwrap()])
            .output()
            .unwrap();
        if !signed.status.success() || !changed.status.success() || changed.stdout != b"ok\n" {
            eprintln!("murmur authorize/grant returned {signed:?} {changed:?}");
            return false;
        }
        let listed = command().arg("members").output().unwrap();
        let text = String::from_utf8_lossy(&listed.stdout).to_string();
        let line = text
            .lines()
            .find(|l| l.split('\t').nth(2) == Some("cli"))
            .unwrap_or_default();
        if !line.ends_with("\tauto\tfalse\tbackup")
            || c.nodes[0]
                .members()
                .iter()
                .find(|m| m.name == "cli")
                .map(|m| m.role)
                != Some(murmur::Role::Auto)
        {
            eprintln!("the role and marker did not change: {line}");
            return false;
        }
        // The same file again: done already. Sent again with a role file that is no authorization: refused.
        let again = command()
            .args(["grant", role.to_str().unwrap()])
            .output()
            .unwrap();
        let garbage = c.dir.join("cli.garbage");
        std::fs::write(&garbage, "no authorization").unwrap();
        let refused = command()
            .args(["grant", garbage.to_str().unwrap()])
            .output()
            .unwrap();
        if again.stdout != b"ok\n" || refused.status.success() {
            eprintln!("murmur grant again/garbage returned {again:?} {refused:?}");
            return false;
        }
        let status = command().arg("status").output().unwrap();
        let said = String::from_utf8_lossy(&status.stdout).to_string();
        let leader = c.nodes[0].leader().and_then(|id| {
            let members = c.nodes[0].members();
            let m = members.iter().find(|m| m.id == id)?;
            Some(format!("leader: {} ({id})", m.name))
        });
        if !status.status.success()
            || leader.is_none_or(|l| !said.lines().any(|s| s == l))
            || !said.contains("safe to upgrade: no")
            || !said.contains("joined less than 5 minutes ago")
        {
            eprintln!("murmur status returned {status:?}");
            return false;
        }
        let by_name = command().args(["remove", "cli"]).output().unwrap();
        if by_name.status.success() {
            eprintln!("murmur remove by name returned {by_name:?}");
            return false;
        }
        for args in [
            vec!["remove", id.as_str(), generation.as_str()],
            vec!["leave"],
        ] {
            let output = command().args(&args).output().unwrap();
            if !output.status.success() || output.stdout != b"ok\n" {
                eprintln!("murmur {args:?} returned {output:?}");
                return false;
            }
        }
        true
    })
    .await;
    if result != Ok(true) {
        let _ = child.kill();
    }
    let status = child.wait().unwrap();
    let logs = std::fs::read_to_string(log).unwrap();
    assert!(
        result == Ok(true) && status.success() && logs.contains("joined mesh"),
        "{logs}"
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_row_insert_has_small_raft_entry() {
    let c = Cluster::start(3).await;
    let node = &c.nodes[0];
    node.execute_synced(
        "CREATE TABLE large AS WITH RECURSIVE rows(id) AS
         (VALUES(1) UNION ALL SELECT id+1 FROM rows WHERE id<100000) SELECT id FROM rows",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        count(node, "SELECT count(*) FROM synchronized.large"),
        100000
    );
    node.execute_synced("INSERT INTO large VALUES(100001)", &[])
        .await
        .unwrap();
    eventually(|| {
        c.nodes.iter().all(|n| {
            count(
                n,
                "SELECT count(*) FROM synchronized.sqlite_schema WHERE name='large'",
            ) == 1
                && count(n, "SELECT count(*) FROM synchronized.large WHERE id=100001") == 1
        })
    })
    .await;
    let raft = rusqlite::Connection::open(c.cfg[0].node.data_dir.join("synchronized.db")).unwrap();
    let size: i64 = raft.query_row(
        "SELECT length(entry) FROM raft_log WHERE idx=(SELECT CAST(value AS INTEGER) FROM raft_meta WHERE key='sql_index')",
        [], |r| r.get(0),
    ).unwrap();
    assert!(size < 4096, "one insert occupied {size} bytes");
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_transaction_returns_each_result_and_rolls_back_on_error() {
    use murmur::Value::*;
    let c = Cluster::start(3).await;
    let n = &c.nodes;
    n[0].execute_synced("CREATE TABLE item(id INTEGER PRIMARY KEY, amount REAL, label TEXT, payload BLOB, missing TEXT)", &[]).await.unwrap();
    let args = vec![
        Integer(1),
        Real(1.5),
        Text("one".into()),
        Blob(vec![0, 255]),
        Null,
    ];
    let insert = "INSERT INTO item SELECT ?,?,?,?,? RETURNING *";
    let results = n[1]
        .transaction_synced(vec![
            (insert.into(), args.clone()),
            (
                "UPDATE item SET amount=amount+1 WHERE id=1 RETURNING amount".into(),
                vec![],
            ),
        ])
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].changes, 1);
    assert_eq!(results[0].rows, std::slice::from_ref(&args));
    assert_eq!(results[1].changes, 1);
    assert_eq!(results[1].rows, [vec![Real(2.5)]]);
    assert!(
        n[2].transaction_synced(vec![
            ("DELETE FROM item".into(), vec![]),
            (insert.into(), args.clone()),
            (insert.into(), args)
        ])
        .await
        .is_err()
    );
    assert_eq!(
        count(
            &n[0],
            "SELECT count(*) FROM synchronized.item WHERE amount=2.5"
        ),
        1
    );
    let guard = "INSERT INTO item(id) SELECT 2 WHERE NOT EXISTS (SELECT 1 FROM item WHERE id=2) RETURNING id";
    let (a, b) = tokio::join!(
        n[1].execute_synced(guard, &[]),
        n[2].execute_synced(guard, &[])
    );
    let mut results = [a.unwrap(), b.unwrap()];
    results.sort_by_key(|r| r.changes);
    assert_eq!((results[0].changes, results[1].changes), (0, 1));
    assert!(results[0].rows.is_empty());
    assert_eq!(results[1].rows, [vec![Integer(2)]]);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stray_sql_merges_pages_and_reports_a_missing_preferred_holder() {
    use murmur::{RowEventKind, Value};
    let c = Cluster::configured(3, r#"[tables.inbox]
type='stray'
schema='CREATE TABLE IF NOT EXISTS inbox(id TEXT PRIMARY KEY,to_node TEXT,rank INTEGER,pad TEXT); CREATE INDEX IF NOT EXISTS inbox_home ON inbox(to_node,rank DESC)'
parity.nodes=2
parity.zones=2"#).await;
    let n = &c.nodes;
    let mut arrivals = n[1].subscribe("inbox");
    let routed = Row {
        id: "immediate".into(),
        value: r#"{"to_node":"peer-1","rank":-1,"pad":null}"#.into(),
        blob: None,
    };
    let (written, ()) = tokio::join!(
        n[0].put_stray("inbox", routed.clone(), &["peer-1"]),
        async {
            let e = timeout(Duration::from_millis(100), arrivals.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (e.table.as_str(), e.id.as_str(), e.kind),
                ("inbox", "immediate", RowEventKind::Inserted)
            );
            assert!(e.columns.contains(&("rank".into(), Value::Integer(-1))));
            assert_eq!(
                count(
                    &n[1],
                    "SELECT count(*) FROM stray.inbox WHERE id='immediate' AND rank=-1"
                ),
                1
            );
        }
    );
    written.unwrap();
    assert_eq!(
        n[2].get_stray_from("inbox", "immediate", &[])
            .await
            .unwrap(),
        Some(routed.clone())
    );
    let params = [Value::Text("peer-1".into())];
    let db = n[1].connection().unwrap();
    let plan:String = db.query_row("EXPLAIN QUERY PLAN SELECT id FROM stray.inbox WHERE to_node=? ORDER BY rank DESC LIMIT 1",["peer-1"],|r|r.get(3)).unwrap();
    assert!(plan.contains("inbox_home"), "{plan}");
    assert_eq!(
        count(&n[1], "SELECT count(*) FROM stray.records WHERE value<>''"),
        0
    );
    let pad = "x".repeat(2_150_000);
    for (i, node) in n.iter().enumerate() {
        let mut db = node.connection().unwrap();
        let tx = db.transaction().unwrap();
        for rank in [i, i + 3] {
            let home = format!("peer-{i}");
            tx.execute(
                "INSERT INTO stray.inbox VALUES(?,?,?,?)",
                rusqlite::params![rank.to_string(), home, rank as i64, pad],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO stray.records(id,addr,value,blob,written) VALUES(?,?,'',0,(unixepoch()+60)*1000000)",
                rusqlite::params![format!("inbox\0{rank}"), format!("inbox\0{home}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    let mut db = n[0].connection().unwrap();
    let tx = db.transaction().unwrap();
    tx.execute(
        "INSERT INTO stray.__murm_deleted_inbox VALUES('5','peer-2',5,NULL)",
        [],
    )
    .unwrap();
    // This holder's delete clock is behind the clock that timestamped the live candidates.
    tx.execute(
        "INSERT INTO stray.records(id,addr,value,blob,deleted) VALUES(?,?,'',0,unixepoch())",
        rusqlite::params![concat!("inbox\0", "5"), "inbox\0peer-2"],
    )
    .unwrap();
    tx.commit().unwrap();
    let result = n[2]
        .query_stray(
            "inbox",
            "to_node IN (?, ?, ?)",
            &["peer-0", "peer-1", "peer-2"].map(|s| Value::Text(s.into())),
            "rank DESC",
            4,
            &[],
        )
        .await
        .unwrap();
    assert!(result.complete);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>(),
        ["4", "3", "2", "1"]
    );
    // SQL filters must include matches on holders independent of the column value.
    let mut db = n[2].connection().unwrap();
    let tx = db.transaction().unwrap();
    tx.execute(
        "INSERT INTO stray.inbox VALUES('fallback','peer-1',99,NULL)",
        [],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO stray.records(id,addr,value,blob) VALUES(?,?,'',0)",
        ["inbox\0fallback", "inbox\0peer-1"],
    )
    .unwrap();
    tx.commit().unwrap();
    let result = n[2]
        .query_stray("inbox", "to_node = ?", &params, "rank DESC", 1, &[])
        .await
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.rows[0].id, "fallback");
    n[0].delete_stray("inbox", "immediate").await.unwrap();
    let e = arrivals.recv().await.unwrap();
    assert_eq!(
        (e.id.as_str(), e.kind),
        ("immediate", RowEventKind::Deleted)
    );
    assert!(e.columns.is_empty());
    assert_eq!(
        count(
            &n[1],
            "SELECT count(*) FROM stray.inbox WHERE id='immediate'"
        ),
        0
    );
    n[1].stop().await.unwrap();
    eventually(|| n[2].live_members().len() == 2).await;
    let result = n[2]
        .query_stray("inbox", "to_node = ?", &params, "rank DESC", 1, &[])
        .await
        .unwrap();
    assert!(!result.complete);
    assert_eq!(result.rows[0].id, "fallback");
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_files_stream_to_reader_and_parity_holder() {
    use tokio::io::AsyncReadExt;
    let c = Cluster::configured(3, "[tables.files]\ntype='stray'\nparity={}").await;
    let mut buf = vec![0; 256 * 1024];
    // Exercise both local and forwarded first copies. The producer and both
    // checks use bounded buffers even for the 100 MiB file.
    for (mib, writer) in [(20u64, 0), (100, 2)] {
        let id = format!("{mib}MiB");
        let size = mib * 1024 * 1024;
        let row = Row {
            id: id.clone(),
            value: "{}".into(),
            blob: None,
        };

        let source = futures_util::stream::iter((0..size.div_ceil(65536)).map(|i| {
            let offset = i * 65536;
            let bytes: Vec<u8> = (offset..size.min(offset + 65536))
                .map(|n| (n % 251) as u8)
                .collect();
            Ok::<_, std::io::Error>(tonic::codegen::Bytes::from(bytes))
        }));
        c.nodes[writer]
            .put_stray_reader(
                "files",
                row,
                tokio_util::io::StreamReader::new(source),
                &["peer-0", "peer-1"],
            )
            .await
            .unwrap();
        let mut reader = c.nodes[2]
            .open_stray_file_from("files", &id, None)
            .await
            .unwrap();
        let qualified = format!("files\0{id}");
        let slot = || {
            c.nodes[1]
                .connection()
                .unwrap()
                .query_row(
                    "SELECT slot FROM stray.records WHERE id=? AND blob=1",
                    [&qualified],
                    |r| r.get::<_, i64>(0),
                )
                .ok()
        };
        eventually(|| slot().is_some()).await;
        let path = c.cfg[1]
            .node
            .data_dir
            .join("blobs")
            .join(slot().unwrap().to_string());
        let mut parity = tokio::fs::File::open(path).await.unwrap();
        let mut copy = vec![0; buf.len()];
        let mut received = 0;
        loop {
            let n = reader.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            parity.read_exact(&mut copy[..n]).await.unwrap();
            assert_eq!(&buf[..n], &copy[..n]);
            assert!(
                buf[..n]
                    .iter()
                    .enumerate()
                    .all(|(i, b)| *b == ((received + i as u64) % 251) as u8)
            );
            received += n as u64;
        }
        assert_eq!(received, size);
        assert_eq!(parity.read(&mut copy).await.unwrap(), 0);
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_events_follow_local_commit_and_report_lag() {
    use murmur::{RowEventKind, Value};
    let c = Cluster::configured(3, "[tables.notes]\ntype='synced'").await;
    let mut subscriptions: Vec<_> = c.nodes.iter().map(|n| n.subscribe("notes")).collect();
    c.nodes[1].execute_synced("CREATE TABLE notes(id TEXT PRIMARY KEY, body BLOB); INSERT INTO notes VALUES('a',x'00ff')",&[]).await.unwrap();
    for (n, rx) in c.nodes.iter().zip(&mut subscriptions) {
        let e = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (e.table.as_str(), e.id.as_str(), e.kind),
            ("notes", "a", RowEventKind::Inserted)
        );
        assert_eq!(
            e.columns,
            vec![
                ("id".into(), Value::Text("a".into())),
                ("body".into(), Value::Blob(vec![0, 255]))
            ]
        );
        assert_eq!(
            count(
                n,
                "SELECT count(*) FROM synchronized.notes WHERE id='a' AND body=x'00ff'"
            ),
            1
        );
    }
    c.nodes[1]
        .execute_synced("UPDATE notes SET body=x'ff' WHERE id='a'", &[])
        .await
        .unwrap();
    for rx in &mut subscriptions {
        let e = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(e.id, "a");
        assert!(e.columns.contains(&("body".into(), Value::Blob(vec![255]))));
    }
    c.nodes[2]
        .execute_synced("DELETE FROM notes WHERE id='a'", &[])
        .await
        .unwrap();
    for rx in &mut subscriptions {
        let e = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(e.kind, RowEventKind::Deleted);
        assert!(e.columns.is_empty());
    }
    c.nodes[0].execute_synced("WITH RECURSIVE nums(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM nums WHERE i<150) INSERT INTO notes SELECT i,NULL FROM nums",&[]).await.unwrap();
    eventually(|| count(&c.nodes[0], "SELECT count(*) FROM synchronized.notes") == 150).await;
    assert!(matches!(
        subscriptions[0].recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
    ));
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hinted_miss_and_delete_search_beyond_eight_peers() {
    let c = Cluster::configured(10, "[tables.media]\ntype='stray'\nparity.nodes=1").await;
    let reader = &c.nodes[0];
    assert_eq!(
        reader
            .get_stray_from("media", "unknown", &["peer-1"])
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        reader
            .delete_stray("media", "unknown")
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_only_holder_prevents_definitive_misses() {
    let mut c = Cluster::configured(3, "[tables.media]\ntype='stray'\nparity.nodes=1").await;
    let record = row(17);
    let id = record.id.as_str();
    c.nodes[2]
        .put_stray_reader("media", record.clone(), &b"photo"[..], &["peer-2"])
        .await
        .unwrap();
    let reader = c.nodes[0].clone();
    assert_eq!(
        reader
            .get_stray_from("media", id, &["peer-2"])
            .await
            .unwrap(),
        Some(record.clone())
    );
    c.nodes[2].stop().await.unwrap();
    eventually(|| reader.live_members().len() == 2).await;
    assert_eq!(
        reader
            .get_stray_from("media", id, &["peer-2"])
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotConnected
    );
    assert_eq!(
        reader.delete_stray("media", id).await.unwrap_err().kind(),
        std::io::ErrorKind::NotConnected
    );
    assert_eq!(
        reader
            .open_stray_file_from("media", id, Some(c.nodes[2].id()))
            .await
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::NotConnected
    );
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| reader.live_members().len() == 3).await;
    assert_eq!(
        reader
            .get_stray_from("media", id, &["peer-2"])
            .await
            .unwrap(),
        Some(record.clone())
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exact_reads_finish_with_an_unresponsive_peer() {
    use tokio::io::AsyncReadExt;
    let c = Cluster::configured(3, "[tables.media]\ntype='stray'").await;
    let r = row(7);
    c.nodes[0]
        .put_stray_reader("media", r.clone(), &[0, 7, 255][..], &[])
        .await
        .unwrap();
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| count(n, "SELECT count(*) FROM stray.media") == 1)
    })
    .await;
    let mut ordered: Vec<_> = c.nodes.iter().enumerate().collect();
    ordered.sort_by_key(|(_, n)| n.id());
    let (i, slow) = ordered[0];
    let reader = ordered[2].1;
    slow.stop().await.unwrap();
    // Accept TCP connections at the old endpoint without completing TLS.
    let _stalled = TcpListener::bind(c.cfg[i].node.listen).await.unwrap();
    assert!(reader.live_members().contains(&slow.id()));
    let missing = reader.open_stray_file_from("media", "absent", Some(slow.id()));
    let quick = timeout(Duration::from_millis(500), async {
        let (metadata, file) = tokio::join!(
            reader.get_stray_from("media", &r.id, &[]),
            reader.open_stray_file_from("media", &r.id, None)
        );
        let query = reader
            .query_stray(
                "media",
                "id = ?",
                &[murmur::Value::Text(r.id.clone())],
                "id",
                1,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(query.rows[0].id, r.id);
        assert_eq!(metadata.unwrap().unwrap().value, r.value);
        let mut bytes = Vec::new();
        file.unwrap().read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, [0, 7, 255]);
    });
    let (missing, quick) = tokio::join!(biased; missing, quick);
    quick.unwrap();
    assert!(matches!(
        missing.err().unwrap().kind(),
        std::io::ErrorKind::NotConnected | std::io::ErrorKind::TimedOut
    ));
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preferred_copy_failure_does_not_hold_up_either_writer() {
    use tokio::io::AsyncReadExt;
    let c = Cluster::configured(3, "[tables.media]\ntype='stray'\nschema='CREATE TABLE IF NOT EXISTS media(id TEXT PRIMARY KEY,home TEXT)'\nparity.nodes=3").await;
    c.nodes[1].connection().unwrap().execute_batch("CREATE TRIGGER stray.reject BEFORE INSERT ON records BEGIN SELECT RAISE(ABORT,'preferred unavailable'); END").unwrap();
    for i in 0..2 {
        let mut r = row(i);
        r.value = r#"{"home":"peer-1"}"#.into();
        let blob = [0, i as u8, 255];
        c.nodes[0]
            .put_stray_reader("media", r.clone(), blob.as_slice(), &["peer-1"])
            .await
            .unwrap();
        assert_eq!(
            count(&c.nodes[0], "SELECT count(*) FROM stray.media"),
            i + 1
        );
        assert_eq!(count(&c.nodes[1], "SELECT count(*) FROM stray.media"), 0);
        assert_eq!(
            c.nodes[1]
                .get_stray_from("media", &r.id, &[])
                .await
                .unwrap(),
            Some(r.clone())
        );
        let result = c.nodes[1]
            .query_stray(
                "media",
                "home=? AND id=?",
                &[
                    murmur::Value::Text("peer-1".into()),
                    murmur::Value::Text(r.id.clone()),
                ],
                "id",
                1,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(result.rows.as_slice(), std::slice::from_ref(&r));
        let mut data = Vec::new();
        c.nodes[1]
            .open_stray_file_from("media", &r.id, None)
            .await
            .unwrap()
            .read_to_end(&mut data)
            .await
            .unwrap();
        assert_eq!(data, blob);
    }
    eventually(|| count(&c.nodes[2], "SELECT count(*) FROM stray.media") == 2).await;
    c.nodes[1]
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER stray.reject")
        .unwrap();
    eventually(|| count(&c.nodes[1], "SELECT count(*) FROM stray.media") == 2).await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_reads_use_preferred_or_requested_copy_and_fall_back_after_release() {
    use tokio::io::AsyncReadExt;
    let mut c = Cluster::configured(3, "[tables.media]\ntype='stray'\nparity.nodes=2").await;
    let mut r = row(0);
    r.value = r#"{"home":"peer-1"}"#.into();
    c.nodes[1]
        .put_stray_reader("media", r.clone(), &[0, 0, 255][..], &["peer-1"])
        .await
        .unwrap();
    let holders = c.nodes[1].placement_for_row("media\0peer-1", &[], &r.id);
    let spare = c.nodes.iter().position(|n| n.id() == holders[1]).unwrap();
    let reader = c
        .nodes
        .iter()
        .find(|n| !holders.contains(&n.id()))
        .unwrap()
        .clone();
    let sql = "SELECT count(*) FROM stray.records";
    eventually(|| count(&c.nodes[spare], sql) == 1).await;
    // Distinguishable fixture bytes reveal which file stream actually answered.
    std::fs::write(c.cfg[spare].node.data_dir.join("blobs/1"), b"spare").unwrap();
    let mut bytes = Vec::new();
    reader
        .open_stray_file_from("media", &r.id, None)
        .await
        .unwrap()
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, [0, 0, 255]);
    bytes.clear();
    reader
        .open_stray_file_from("media", &r.id, Some(holders[1]))
        .await
        .unwrap()
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, b"spare");

    c.nodes[1].forget_local("media", &r.id).unwrap();
    c.nodes[1].forget_local("media", &r.id).unwrap();
    assert_eq!(count(&c.nodes[1], sql), 0);
    assert_eq!(count(&c.nodes[1], "SELECT count(*) FROM stray.media"), 0);
    assert!(!c.cfg[1].node.data_dir.join("blobs/1").exists());
    bytes.clear();
    reader
        .open_stray_file_from("media", &r.id, None)
        .await
        .unwrap()
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, b"spare");
    c.nodes[1].stop().await.unwrap();
    eventually(|| {
        reader
            .members()
            .iter()
            .any(|p| p.name == "peer-1" && !p.live)
    })
    .await;
    let roster = reader.members();
    assert_eq!(roster.len(), 3);
    for (i, cfg) in c.cfg.iter().enumerate() {
        assert!(roster.contains(&murmur::Member {
            id: c.nodes[i].id(),
            name: cfg.node.id.clone(),
            zone: cfg.node.zone.clone(),
            live: i != 1,
            generation: 0,
            retired: false,
            role: murmur::Role::Auto,
            markers: Vec::new(),
            // Not what this test is about.
            voter: roster.iter().any(|m| m.id == c.nodes[i].id() && m.voter),
        }));
    }
    bytes.clear();
    reader
        .open_stray_file_from("media", &r.id, Some(holders[0]))
        .await
        .unwrap()
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes, b"spare");
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    eventually(|| reader.members().iter().all(|p| p.live)).await;
    // A fresh row on the same placement witnesses replication after restart.
    let mut fresh = (1..1000)
        .map(row)
        .find(|r| reader.placement_for_row("media\0peer-1", &[], &r.id) == holders)
        .unwrap();
    let fresh_id = fresh.id.clone();
    fresh.value = r.value;
    c.nodes[spare]
        .put_stray("media", fresh, &["peer-1"])
        .await
        .unwrap();
    eventually(|| {
        count(
            &c.nodes[1],
            &format!("SELECT count(*) FROM stray.media WHERE id='{fresh_id}'"),
        ) == 1
    })
    .await;
    sleep(Duration::from_secs(4)).await;
    assert_eq!(count(&c.nodes[1], sql), 1);
    assert_eq!(count(&c.nodes[spare], sql), 2);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_rank_extra_holders_by_row_id_and_member_name() {
    use aws_lc_rs::digest::{SHA256, digest};
    let c = Cluster::configured(
        4,
        "[tables.mail]\ntype='stray'\nparity.nodes=3\nparity.zones=2",
    )
    .await;
    for value in ["peer-0", "peer-1", "missing-home", "another-home"] {
        let mut roster = c.nodes[0].members();
        roster.sort_by_cached_key(|p| {
            let input = serde_json::to_vec(&(["row-key"], &p.name)).unwrap();
            (
                p.name != value,
                std::cmp::Reverse(digest(&SHA256, &input).as_ref().to_vec()),
            )
        });
        let mut expected = vec![&roster[0], &roster[1]];
        expected.push(
            roster[2..]
                .iter()
                .find(|p| expected[0].zone != expected[1].zone || p.zone != expected[0].zone)
                .unwrap(),
        );
        let ids: Vec<_> = expected.iter().map(|p| p.id).collect();
        for writer in &c.nodes {
            assert_eq!(
                writer.placement_for_row(&format!("mail\0{value}"), &[], "row-key"),
                ids
            );
        }
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_read_your_writes_immediately_after_synced_write() {
    use murmur::Value;
    let c = Cluster::start(3).await;
    let n = &c.nodes;
    // Follower creates table and immediately reads it locally without any wait.
    n[1].execute_synced(
        "CREATE TABLE devices(id INTEGER PRIMARY KEY, pubkey BLOB NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(count(&n[1], "SELECT count(*) FROM synchronized.devices"), 0);
    for i in 1i64..=30 {
        let follower = &n[1 + (i as usize % 2)];
        let blob = vec![(i % 251) as u8; 1024];
        follower
            .execute_synced(
                "INSERT INTO devices VALUES(?, ?)",
                &[Value::Integer(i), Value::Blob(blob)],
            )
            .await
            .unwrap();
        // Read-your-writes: the follower's own app.db MUST already contain row `i`.
        assert_eq!(
            count(
                follower,
                &format!("SELECT count(*) FROM synchronized.devices WHERE id={i}")
            ),
            1,
            "follower did not see its own committed write {i}"
        );
    }
    // Concurrent burst across both followers: every caller sees its own write immediately.
    let futs = (100i64..120).map(|i| {
        let follower = n[1 + (i as usize % 2)].clone();
        async move {
            follower
                .execute_synced(
                    "INSERT INTO devices VALUES(?, ?)",
                    &[Value::Integer(i), Value::Blob(vec![42; 256])],
                )
                .await
                .unwrap();
            assert_eq!(
                count(
                    &follower,
                    &format!("SELECT count(*) FROM synchronized.devices WHERE id={i}")
                ),
                1
            );
        }
    });
    join_all(futs).await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_synced_write_preserves_concurrent_commits() {
    let c = Cluster::start(3).await;
    let n = &c.nodes;
    n[0].execute_synced(
        "CREATE TABLE log_items(id INTEGER PRIMARY KEY, tag TEXT)",
        &[],
    )
    .await
    .unwrap();
    // Repeatedly cancel follower writes mid-flight while concurrent writes proceed.
    for round in 0..5 {
        let base = round * 10000;
        let follower1 = n[1].clone();
        let big_sql = format!(
            "WITH RECURSIVE nums(x) AS (VALUES({base}) UNION ALL SELECT x+1 FROM nums WHERE x<{}) INSERT INTO log_items SELECT x, 'big' FROM nums",
            base + 2000
        );
        let cancel_me = tokio::spawn(async move {
            let _ = follower1.execute_synced(&big_sql, &[]).await;
        });
        sleep(Duration::from_millis(2)).await;
        cancel_me.abort();
        let _ = cancel_me.await;

        let writers = (0..6).map(|j| {
            let follower = n[1 + (j % 2)].clone();
            let id = base + 5000 + j as i64;
            async move {
                follower
                    .execute_synced(
                        "INSERT INTO log_items VALUES(?, 'ok')",
                        &[murmur::Value::Integer(id)],
                    )
                    .await
            }
        });
        for res in join_all(writers).await {
            res.expect("subsequent write must not fail after a cancelled write");
        }
    }
    assert_eq!(
        count(
            &n[0],
            "SELECT count(*) FROM synchronized.log_items WHERE tag='ok'"
        ),
        30
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_filter_on_node_name_finds_rows_placed_elsewhere() {
    let c = Cluster::configured(
        3,
        r#"[tables.inbox]
type = "stray"
schema = "CREATE TABLE inbox(id TEXT PRIMARY KEY, to_node TEXT)"
parity.nodes = 1"#,
    )
    .await;
    let n = &c.nodes;
    let r = Row {
        id: "planted".into(),
        value: r#"{"to_node":"peer-1"}"#.into(),
        blob: None,
    };
    n[0].put_stray("inbox", r.clone(), &["peer-0"])
        .await
        .unwrap();
    let result = n[1]
        .query_stray(
            "inbox",
            "to_node = ?",
            &["peer-1".to_string().into()],
            "id",
            1,
            &[],
        )
        .await
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.rows, [r]);

    // Also verify missing file returns io::ErrorKind::NotFound.
    let missing_err = n[1]
        .open_stray_file_from("inbox", "nonexistent", None)
        .await
        .err()
        .unwrap();
    assert_eq!(missing_err.kind(), std::io::ErrorKind::NotFound);

    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_delete_finds_local_and_remote_rows_and_keeps_tombstones() {
    let c = Cluster::configured(3, "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let node = &c.nodes[0];
    let names = ["peer-0", "peer-1", "peer-2"];
    let rows: Vec<_> = (0..99).map(row).collect();
    for (i, row) in rows.iter().enumerate() {
        node.put_stray("mail", row.clone(), &[names[i % 3]])
            .await
            .unwrap();
    }
    let mut ids: Vec<_> = rows.iter().map(|r| r.id.as_str()).collect();
    ids.insert(50, "missing");
    ids.push(ids[0]);
    for _ in 0..2 {
        let replies = node
            .delete_stray_many("mail", &ids, &[c.nodes[1].id()])
            .await;
        assert_eq!(replies.len(), ids.len());
        for (id, reply) in ids.iter().zip(replies) {
            if *id == "missing" {
                assert_eq!(reply.unwrap_err().kind(), std::io::ErrorKind::NotFound);
            } else {
                reply.unwrap();
            }
        }
    }
    for (i, holder) in c.nodes.iter().enumerate() {
        assert_eq!(count(holder, "SELECT count(*) FROM stray.mail"), 0);
        assert_eq!(
            count(
                holder,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL"
            ),
            33
        );
        assert!(
            holder
                .put_stray("mail", rows[i].clone(), &[names[i]])
                .await
                .is_err()
        );
        assert!(
            holder
                .query_stray("mail", "", &[], "id", 100, &[names[i]])
                .await
                .unwrap()
                .rows
                .is_empty()
        );
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_succeeds_with_holder_down_and_propagates_on_return() {
    let mut c = Cluster::configured(
        3,
        r#"[tables.mail]
type = "stray"
parity.nodes = 2"#,
    )
    .await;
    let mut r = row(42);
    r.value = r#"{"home":"peer-1"}"#.into();
    c.nodes[1]
        .put_stray("mail", r.clone(), &["peer-1"])
        .await
        .unwrap();
    let holders = c.nodes[1].placement_for_row("mail\0peer-1", &[], &r.id);
    assert_eq!(holders.len(), 2);
    let spare = c.nodes.iter().position(|n| n.id() == holders[1]).unwrap();
    eventually(|| {
        count(
            &c.nodes[spare],
            "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
        ) == 1
    })
    .await;

    // Kill the spare holder and immediately delete the row (before heartbeat notices it's down).
    c.nodes[spare].stop().await.unwrap();
    c.nodes[1].delete_stray("mail", &r.id).await.unwrap();
    assert_eq!(
        count(
            &c.nodes[1],
            "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL"
        ),
        1
    );
    assert!(
        c.nodes[1]
            .get_stray_from("mail", &r.id, &[])
            .await
            .unwrap()
            .is_none()
    );

    // Bring the spare back online; parity must propagate the tombstone to it.
    c.nodes[spare] = Node::start(c.cfg[spare].clone()).await.unwrap();
    eventually(|| {
        count(
            &c.nodes[spare],
            "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
        ) == 0
            && count(
                &c.nodes[spare],
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
            ) == 1
    })
    .await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_node_steady_state_rpc_rate_stays_bounded() {
    let guard = CLUSTER_TEST.lock().await;
    let example = include_str!("../murmur.example.toml");
    let config = pinned(Config::from_toml(&format!(
        "{example}\n[tables.inbox]\ntype='stray'\nschema='CREATE TABLE IF NOT EXISTS inbox(id TEXT PRIMARY KEY, to_node TEXT)'\nparity.nodes=2"
    ))
    .unwrap());
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "test-20node-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
    let mut cfg = Vec::with_capacity(20);
    let mut sockets = Vec::with_capacity(20);
    for i in 0..20 {
        let socket = TcpListener::bind(own_address()).await.unwrap();
        let mut c = config.clone();
        c.node.listen = socket.local_addr().unwrap();
        c.node.data_dir = dir.join(i.to_string());
        c.node.id = format!("peer-{i}");
        c.node.zone = format!("zone-{}", i % 3);
        c.cluster.voters = 5;
        cfg.push(c);
        sockets.push(Some(socket));
    }
    let leader = Node::found_from_listener(cfg[0].clone(), sockets[0].take().unwrap())
        .await
        .unwrap();
    eventually(|| leader.leader() == Some(leader.id())).await;
    let mut tokens = Vec::with_capacity(19);
    for c in &cfg[1..20] {
        tokens.push(authorize(c, &leader));
    }
    let mut nodes = vec![leader];
    // Join all 19 followers concurrently.
    let joined = join_all((1..20).map(|i| {
        let c = cfg[i].clone();
        let token = tokens[i - 1].clone();
        let sock = sockets[i].take();
        async move {
            drop(sock);
            Node::join(c, &token).await.unwrap()
        }
    }))
    .await;
    nodes.extend(joined);

    let leader_id = nodes[0].id();
    timeout(Duration::from_secs(30), async {
        while !nodes
            .iter()
            .all(|n| n.leader() == Some(leader_id) && n.live_members().len() == 20)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("20-node cluster did not converge");

    // Write stray rows so stray.db is populated, then wait for parity to settle.
    for (i, node) in nodes.iter().enumerate() {
        let r = Row {
            id: format!("msg-{i:03}"),
            value: format!(r#"{{"to_node":"peer-{i}"}}"#),
            blob: None,
        };
        node.put_stray("inbox", r, &[&format!("peer-{i}")])
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(15), async {
        while !nodes
            .iter()
            .all(|n| count(n, "SELECT count(*) FROM stray.spread") == 0)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("parity did not settle");

    // Allow initial startup/join probes to finish, then measure steady-state RPCs over 4 s
    // (spanning > 1 old 3 s repair interval and 8 heartbeat ticks).
    sleep(Duration::from_secs(1)).await;
    let before: Vec<u64> = nodes.iter().map(|n| n.outbound_rpc_count()).collect();
    let start = std::time::Instant::now();
    sleep(Duration::from_secs(4)).await;
    let elapsed = start.elapsed().as_secs_f64();
    let deltas: Vec<u64> = nodes
        .iter()
        .zip(&before)
        .map(|(n, b)| n.outbound_rpc_count() - b)
        .collect();
    let total_rpcs: u64 = deltas.iter().sum();
    let total_rate = total_rpcs as f64 / elapsed;
    let max_follower_rate = deltas[1..].iter().copied().max().unwrap_or(0) as f64 / elapsed;

    // Before our scaling fixes: 20*19 = 380 pings/s + 19*10 = 190 Raft heartbeats/s + 3s repair scans
    // (> 570 RPCs/s cluster-wide, ~19+ RPCs/s per follower).
    // After our fixes: O(1) per follower (<= 2 pings/s) and O(N) total (~75 RPCs/s).
    assert!(
        max_follower_rate <= 4.0,
        "steady-state follower RPC rate too high: {max_follower_rate:.1} RPCs/s (deltas={deltas:?})"
    );
    assert!(
        total_rate <= 120.0,
        "steady-state 20-node cluster RPC rate too high: {total_rate:.1} RPCs/s (deltas={deltas:?})"
    );

    for n in nodes {
        n.stop().await.unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
    drop(guard);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "50k writes on real disk"]
async fn bench_stray_group_commit() {
    let root = std::env::temp_dir().join("murm-bench");
    std::fs::create_dir_all(&root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.data_dir = dir.path().into();
    let socket = TcpListener::bind(own_address()).await.unwrap();
    let node = Node::found_from_listener(cfg, socket).await.unwrap();
    let start = std::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..64 {
        let node = node.clone();
        tasks.spawn(async move {
            for i in (worker..50_000).step_by(64) {
                node.put_stray(
                    "message",
                    Row {
                        id: i.to_string(),
                        value: r#"{"from_node":"a","to_node":"b","body":"test envelope"}"#.into(),
                        blob: None,
                    },
                    &[],
                )
                .await
                .unwrap();
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let rate = 50_000.0 / start.elapsed().as_secs_f64();
    std::io::Write::write_fmt(
        &mut std::io::stdout(),
        format_args!("bench_stray_group_commit {rate:.0} rows/s\n"),
    )
    .unwrap();
    assert_eq!(count(&node, "SELECT count(*) FROM message"), 50_000);
    node.stop().await.unwrap();
}

const TWO_COPY_MAIL: &str = "[tables.mail]\ntype='stray'\nparity.nodes=2";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "80k rows on four nodes, run in release mode"]
async fn bench_stray_two_copies() {
    bench_two_copies(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "80k rows on four nodes, run in release mode"]
async fn bench_stray_two_copies_mixed() {
    bench_two_copies(true).await;
}

async fn bench_two_copies(mixed: bool) {
    use std::time::Instant;
    const ROWS: usize = 80_000;
    let c = Cluster::configured(4, TWO_COPY_MAIL).await;
    let readers: Vec<_> = c.nodes.iter().map(|n| n.connection().unwrap()).collect();
    let (samples, received) = std::sync::mpsc::channel::<(usize, Instant)>();
    // Poll a sparse sample through independent WAL readers while intake runs.
    let lag = tokio::task::spawn_blocking(move || {
        let mut pending = Vec::new();
        let mut max = Duration::ZERO;
        loop {
            match received.recv_timeout(Duration::from_millis(20)) {
                Ok(sample) => pending.push(sample),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) if pending.is_empty() => break,
                _ => (),
            }
            pending.extend(received.try_iter());
            pending.retain(|&(id, confirmed)| {
                let copies = readers
                    .iter()
                    .filter(|conn| {
                        conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM stray.mail WHERE id=?)")
                            .unwrap()
                            .query_row([id.to_string()], |r| r.get::<_, bool>(0))
                            .unwrap()
                    })
                    .count();
                let age = confirmed.elapsed();
                assert!(age < Duration::from_secs(15), "replica timeout for {id}");
                if copies == 2 {
                    max = max.max(age);
                }
                copies < 2
            });
            std::thread::sleep(Duration::from_millis(20));
        }
        max
    });
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..128 {
        let home = worker % 4;
        let node = c.nodes[home].clone();
        let samples = samples.clone();
        tasks.spawn(async move {
            let mut latencies = Vec::new();
            let to = if mixed { (home + worker / 4) % 4 } else { home };
            let value = format!(
                r#"{{"from_node":"peer-{home}","to_node":"peer-{to}","body":"test envelope"}}"#
            );
            for i in (worker..ROWS).step_by(128) {
                let sent = Instant::now();
                node.put_stray(
                    "mail",
                    Row {
                        id: i.to_string(),
                        value: value.clone(),
                        blob: None,
                    },
                    &[&format!("peer-{home}"), &format!("peer-{to}")],
                )
                .await
                .unwrap();
                let confirmed = Instant::now();
                latencies.push(confirmed - sent);
                if i % 503 == 0 {
                    samples.send((i, confirmed)).unwrap();
                }
            }
            latencies
        });
    }
    drop(samples);
    let mut latencies = Vec::with_capacity(ROWS);
    while let Some(result) = tasks.join_next().await {
        latencies.extend(result.unwrap());
    }
    let confirmed = start.elapsed();
    let copies = || {
        c.nodes
            .iter()
            .map(|n| count(n, "SELECT count(*) FROM stray.mail"))
            .sum::<usize>()
    };
    let replicated_at_confirm = copies() - ROWS;
    eventually(|| copies() == ROWS * 2).await;
    let elapsed = start.elapsed();
    let max_lag = lag.await.unwrap();
    latencies.sort_unstable();
    eprintln!(
        "{} first-copy {:.0} rows/s, confirm p99 {:.2} ms, second-copy {:.0} rows/s overall, tail {:.3}s, sampled max lag {:.3}s, {replicated_at_confirm}/{ROWS} already replicated at end of intake",
        if mixed { "mixed" } else { "same-hub" },
        ROWS as f64 / confirmed.as_secs_f64(),
        latencies[ROWS * 99 / 100 - 1].as_secs_f64() * 1000.0,
        ROWS as f64 / elapsed.as_secs_f64(),
        (elapsed - confirmed).as_secs_f64(),
        max_lag.as_secs_f64()
    );
    let mut copies = vec![0; ROWS];
    for node in &c.nodes {
        let conn = node.connection().unwrap();
        let mut stmt = conn
            .prepare("SELECT CAST(id AS INTEGER) FROM stray.mail")
            .unwrap();
        for id in stmt.query_map([], |r| r.get::<_, u32>(0)).unwrap() {
            copies[id.unwrap() as usize] += 1;
        }
    }
    assert!(copies.iter().all(|&n| n == 2));
    c.finish().await;
    assert!(
        (elapsed - confirmed).max(max_lag) < Duration::from_secs(2),
        "parity lag exceeded two seconds"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_waits_out_an_election() {
    let mut c = Cluster::start(3).await;
    let mut cfg = c.cfg[2].clone();
    let socket = TcpListener::bind(own_address()).await.unwrap();
    cfg.node.listen = socket.local_addr().unwrap();
    drop(socket);
    cfg.node.data_dir = c.dir.join("3");
    cfg.node.id = "peer-3".into();
    let token = authorize(&cfg, &c.nodes[0]);
    // The leader it joins through restarts just before the join: refused, then no leader known until an election
    // is over.
    c.nodes.remove(0).stop().await.unwrap();
    let join = tokio::spawn(async move { Node::join(cfg, &token).await });
    sleep(Duration::from_secs(2)).await;
    let first = c.cfg[0].clone();
    c.nodes.insert(0, Node::start(first).await.unwrap());
    let joined = timeout(Duration::from_secs(60), join)
        .await
        .expect("join hangs")
        .unwrap()
        .unwrap();
    eventually(|| joined.leader().is_some() && joined.live_members().len() == 4).await;
    c.nodes.push(joined);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_s_data_dir_does_not_join_again_but_starts() {
    let mut c = Cluster::start(3).await;
    let joined = c.nodes.remove(2);
    joined.stop().await.unwrap();
    let token = authorize(&c.cfg[2], &c.nodes[0]);
    let error = Node::join(c.cfg[2].clone(), &token)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(error.to_string().contains("start it"), "{error}");
    let again = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| again.live_members().len() == 3).await;
    c.nodes.push(again);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_lost_its_disk_cannot_join_again_with_its_old_key() {
    // Its log and its vote are gone: counted as the same Raft node it could elect a second leader
    // that lacks confirmed writes.
    let mut c = Cluster::start(5).await;
    for (i, member) in [(4, "non-voter"), (1, "voter")] {
        c.nodes[0]
            .execute_synced(&format!("CREATE TABLE t{i}(id)"), &[])
            .await
            .unwrap();
        let cfg = c.cfg[i].clone();
        let key = std::fs::read(cfg.node.data_dir.join(&cfg.node.key)).unwrap();
        let old = c.nodes.remove(i);
        eventually(|| {
            count(
                &old,
                &format!("SELECT count(*) FROM synchronized.sqlite_schema WHERE name='t{i}'"),
            ) == 1
        })
        .await;
        old.stop().await.unwrap();
        drop(old);
        std::fs::remove_dir_all(&cfg.node.data_dir).unwrap();
        std::fs::create_dir_all(&cfg.node.data_dir).unwrap();
        std::fs::write(cfg.node.data_dir.join(&cfg.node.key), &key).unwrap();
        owner_only(&cfg.node.data_dir.join(&cfg.node.key));
        for removed in [false, true] {
            if removed {
                c.nodes[0].remove(&cfg.node.id).await.unwrap();
            }
            let token = authorize(&cfg, &c.nodes[0]);
            let error = Node::join(cfg.clone(), &token)
                .await
                .err()
                .unwrap_or_else(|| panic!("{member} without its disk joined, removed: {removed}"));
            assert!(error.to_string().contains("was a member"), "{error}");
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        }
        // With a new key it is a new node.
        std::fs::remove_dir_all(&cfg.node.data_dir).unwrap();
        let token = authorize(&cfg, &c.nodes[0]);
        let fresh = Node::join(cfg, &token).await.unwrap();
        eventually(|| {
            count(
                &fresh,
                &format!("SELECT count(*) FROM synchronized.sqlite_schema WHERE name='t{i}'"),
            ) == 1
        })
        .await;
        c.nodes.insert(i, fresh);
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_voter_without_its_disk_cannot_join_after_a_change_of_leader() {
    // A new leader has not replicated to it yet: that must not make its old key look unused.
    let mut c = Cluster::start(5).await;
    c.nodes[0]
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let cfg = c.cfg[4].clone();
    eventually(|| {
        count(
            &c.nodes[4],
            "SELECT count(*) FROM synchronized.sqlite_schema WHERE name='t'",
        ) == 1
    })
    .await;
    let key = std::fs::read(cfg.node.data_dir.join(&cfg.node.key)).unwrap();
    c.nodes.remove(4).stop().await.unwrap();
    std::fs::remove_dir_all(&cfg.node.data_dir).unwrap();
    std::fs::create_dir_all(&cfg.node.data_dir).unwrap();
    std::fs::write(cfg.node.data_dir.join(&cfg.node.key), &key).unwrap();
    owner_only(&cfg.node.data_dir.join(&cfg.node.key));
    // A restarted leader process, re-elected or not, starts with no replication state either.
    c.nodes.remove(0).stop().await.unwrap();
    c.nodes
        .insert(0, Node::start(c.cfg[0].clone()).await.unwrap());
    eventually(|| {
        let leader = c.nodes[1].leader();
        leader.is_some() && c.nodes.iter().all(|n| n.leader() == leader)
    })
    .await;
    let token = authorize(&cfg, &c.nodes[1]);
    let error = Node::join(cfg, &token)
        .await
        .err()
        .expect("a non-voter without its disk joined with its old key");
    assert!(error.to_string().contains("was a member"), "{error}");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    c.finish().await;
}

#[cfg(test)]
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for file in std::fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        if file.file_type().unwrap().is_dir() {
            copy_dir(&file.path(), &to.join(file.file_name()));
        } else {
            std::fs::copy(file.path(), to.join(file.file_name())).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_restored_from_an_older_copy_neither_starts_nor_joins() {
    let mut c = Cluster::start(3).await;
    // A follower, the leader itself, a follower again.
    for i in [1, 0, 2] {
        let dir = c.cfg[i].node.data_dir.clone();
        let copy = c.dir.join("copy");
        c.nodes[i].stop().await.unwrap();
        copy_dir(&dir, &copy);
        let up = |c: &Cluster| {
            let leader = c.nodes[0].leader();
            leader.is_some()
                && c.nodes
                    .iter()
                    .all(|n| n.leader() == leader && n.live_members().len() == 3)
        };
        // A copy that nothing has happened since is as good as the original.
        copy_dir(&copy, &dir);
        c.nodes[i] = Node::start(c.cfg[i].clone()).await.unwrap();
        eventually(|| up(&c)).await;
        c.nodes[i]
            .execute_synced(&format!("CREATE TABLE t{i}(id)"), &[])
            .await
            .unwrap();
        sleep(Duration::from_secs(6)).await;
        c.nodes[i].stop().await.unwrap();
        let last = c.dir.join("last");
        copy_dir(&dir, &last);
        copy_dir(&copy, &dir);
        let error = Node::start(c.cfg[i].clone()).await.err();
        let error = error.expect("an old copy started");
        assert!(error.to_string().contains("older copy"), "{error}");
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        let other = &c.nodes[(i + 1) % 3];
        eventually(|| other.leader().is_some_and(|l| l != c.nodes[i].id())).await;
        // A data dir with a member list never joins: it is refused before it asks anyone.
        let token = authorize(&c.cfg[i], other);
        let error = Node::join(c.cfg[i].clone(), &token).await.err();
        let error = error.expect("an old copy joined");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{error}"
        );
        // The last state itself starts.
        copy_dir(&last, &dir);
        c.nodes[i] = Node::start(c.cfg[i].clone()).await.unwrap();
        eventually(|| up(&c)).await;
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_from_an_older_copy_is_not_taken_in_again() {
    let mut c = Cluster::start(4).await;
    let dir = c.cfg[3].node.data_dir.clone();
    let copy = c.dir.join("copy");
    c.nodes[3].stop().await.unwrap();
    copy_dir(&dir, &copy);
    c.nodes[3] = Node::start(c.cfg[3].clone()).await.unwrap();
    // Long enough for every member to hear its new mark.
    sleep(Duration::from_secs(6)).await;
    c.nodes.remove(3).stop().await.unwrap();
    c.nodes[0].remove("peer-3").await.unwrap();
    copy_dir(&copy, &dir);
    let token = authorize(&c.cfg[3], &c.nodes[0]);
    let error = Node::join(c.cfg[3].clone(), &token).await.err();
    let error = error.expect("an older copy of a removed node joined");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    sleep(Duration::from_secs(1)).await;
    for n in &c.nodes {
        assert!(
            !n.members().iter().any(|m| m.name == "peer-3"),
            "the mesh took the older copy in again before it was refused"
        );
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_taken_while_the_node_ran_is_found_out_too() {
    let c = Cluster::start(3).await;
    let dir = c.cfg[1].node.data_dir.clone();
    let copy = c.dir.join("copy");
    sleep(Duration::from_secs(3)).await;
    copy_dir(&dir, &copy);
    sleep(Duration::from_secs(36)).await;
    c.nodes[1].stop().await.unwrap();
    copy_dir(&copy, &dir);
    let error = Node::start(c.cfg[1].clone()).await.err();
    let error = error.expect("an old copy started");
    assert!(error.to_string().contains("older copy"), "{error}");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tombstone_outlives_members_that_are_away_and_just_back() {
    let mut c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let homes = ["peer-0", "peer-1"];
    c.nodes[0].put_stray("mail", row(1), &homes).await.unwrap();
    let settled = |c: &Cluster| {
        c.nodes[..2]
            .iter()
            .all(|n| count(n, "SELECT count(*) FROM stray.spread") == 0)
    };
    eventually(|| count(&c.nodes[1], "SELECT count(*) FROM stray.mail") == 1 && settled(&c)).await;
    // It may hold a copy nobody here knows of: it was a substitute while others were away.
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[..2].iter().all(|n| n.live_members().len() == 2)).await;
    c.nodes[0].delete_stray("mail", &row(1).id).await.unwrap();
    let tombstones = |c: &Cluster| {
        let sql = "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL";
        c.nodes[..2].iter().map(|n| count(n, sql)).sum::<usize>()
    };
    eventually(|| tombstones(&c) == 2 && settled(&c)).await;
    let set = |c: &Cluster, sql: &str| {
        for n in &c.nodes[..2] {
            n.connection().unwrap().execute(sql, []).unwrap();
        }
    };
    set(
        &c,
        "UPDATE stray.records SET deleted=1 WHERE deleted IS NOT NULL",
    );
    for n in &c.nodes[..2] {
        let aged = "UPDATE stray.__murm_contact SET clear=0";
        assert_eq!(n.connection().unwrap().execute(aged, []).unwrap(), 2);
    }
    sleep(Duration::from_secs(6)).await;
    assert_eq!(tombstones(&c), 2, "expired while a member was away");
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| c.nodes.iter().all(|n| n.live_members().len() == 3)).await;
    sleep(Duration::from_secs(6)).await;
    assert_eq!(tombstones(&c), 2, "expired before its copies were back");
    set(&c, "UPDATE stray.__murm_contact SET clear=0");
    eventually(|| tombstones(&c) == 0).await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_of_a_healthy_voter_is_refused_while_another_is_down() {
    let c = Cluster::start(5).await;
    let write =
        |sql: &'static str| timeout(Duration::from_secs(8), c.nodes[0].execute_synced(sql, &[]));
    let remove = |name: &'static str| timeout(Duration::from_secs(30), c.nodes[0].remove(name));
    write("CREATE TABLE t(id)").await.unwrap().unwrap();
    c.nodes[1].stop().await.unwrap();
    let error = remove("peer-2").await.expect("remove hangs").unwrap_err();
    assert!(
        error.to_string().contains("only 1 of 2 voters")
            && error.to_string().contains("majority is 2")
            && error.to_string().contains("peer-1"),
        "{error}"
    );
    write("INSERT INTO t VALUES(1)")
        .await
        .expect("no majority left")
        .unwrap();
    // The right order still works: the dead one, then (replaced by another node) the healthy one.
    remove("peer-1").await.expect("remove hangs").unwrap();
    let mut removed = false;
    for _ in 0..20 {
        removed = remove("peer-2").await.expect("remove hangs").is_ok();
        if removed {
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(removed);
    write("INSERT INTO t VALUES(2)").await.unwrap().unwrap();
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_can_be_removed() {
    let c = Cluster::start(4).await;
    c.nodes[0]
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let mut stopped = Vec::new();
    // Asked on another node, then on the leader itself.
    for on_leader in [false, true] {
        let running = |n: &&Node| !stopped.contains(&n.id());
        let leader = c
            .nodes
            .iter()
            .filter(running)
            .find(|n| n.leader() == Some(n.id()))
            .unwrap();
        let name = leader
            .members()
            .into_iter()
            .find(|m| m.id == leader.id())
            .unwrap()
            .name;
        let asking = if on_leader {
            leader
        } else {
            c.nodes
                .iter()
                .filter(running)
                .find(|n| n.id() != leader.id())
                .unwrap()
        };
        timeout(Duration::from_secs(30), asking.remove(&name))
            .await
            .expect("remove hangs")
            .unwrap_or_else(|e| panic!("removing the leader: {e}"));
        let other = c
            .nodes
            .iter()
            .filter(running)
            .find(|n| n.id() != leader.id())
            .unwrap();
        eventually(|| !other.members().iter().any(|m| m.name == name)).await;
        leader.stop().await.unwrap();
        stopped.push(leader.id());
        let other = other.clone();
        timeout(Duration::from_secs(15), async {
            while other
                .execute_synced("INSERT INTO t VALUES(1)", &[])
                .await
                .is_err()
            {
                sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("no synced write after removing the leader");
    }
    for n in c.nodes.iter().filter(|n| !stopped.contains(&n.id())) {
        n.stop().await.unwrap();
    }
    std::fs::remove_dir_all(&c.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_voter_may_not_leave_before_the_first_is_back() {
    let mut c = Cluster::start(5).await;
    let write = |n: &Node, sql: &'static str| {
        let n = n.clone();
        async move { timeout(Duration::from_secs(8), n.execute_synced(sql, &[])).await }
    };
    write(&c.nodes[0], "CREATE TABLE t(id)")
        .await
        .unwrap()
        .unwrap();
    c.nodes[1].leave().await.unwrap();
    let error = c.nodes[2].leave().await.expect_err("second voter left");
    assert!(
        error.to_string().contains("only 1 of 3 voters")
            && error.to_string().contains("majority is 2"),
        "{error}"
    );
    write(&c.nodes[0], "INSERT INTO t VALUES(1)")
        .await
        .expect("no majority left")
        .unwrap();
    // A node that is no voter may always leave.
    c.nodes[4].leave().await.unwrap();
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    c.nodes[2].leave().await.unwrap();
    write(&c.nodes[0], "INSERT INTO t VALUES(2)")
        .await
        .expect("no majority left")
        .unwrap();
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_copies_only_rows_with_new_holders() {
    const N: usize = 384;
    let mut c = Cluster::configured(3, TWO_COPY_MAIL).await;
    let keys: Vec<_> = (0..N).map(row).collect();
    for r in &keys {
        c.nodes[0].put_stray("mail", r.clone(), &[]).await.unwrap();
    }
    let actual = |node: &Node| {
        node.connection()
            .unwrap()
            .prepare("SELECT id FROM stray.mail ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let expected = |node: &Node| {
        keys.iter()
            .filter(|r| {
                node.placement_for_row(&format!("mail\0{}", r.id), &[], &r.id)
                    .contains(&node.id())
            })
            .map(|r| r.id.clone())
            .collect::<Vec<_>>()
    };
    eventually(|| {
        c.nodes
            .iter()
            .all(|n| actual(n) == expected(n) && count(n, "SELECT count(*) FROM stray.spread") == 0)
    })
    .await;
    let baseline: u64 = c.nodes.iter().map(Node::outbound_copy_count).sum();
    let mut cfg = c.cfg[0].clone();
    cfg.node.id = "peer-3".into();
    cfg.node.data_dir = c.dir.join("3");
    cfg.node.listen = own_address();
    let fourth = Node::join(cfg.clone(), &authorize(&cfg, &c.nodes[0]))
        .await
        .unwrap();
    c.nodes.push(fourth);
    eventually(|| {
        c.nodes.iter().all(|n| {
            n.live_members().len() == 4
                && actual(n) == expected(n)
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    let changed = actual(&c.nodes[3]).len() as u64;
    assert!(changed > 0 && changed < N as u64);
    let sent = c.nodes.iter().map(Node::outbound_copy_count).sum::<u64>() - baseline;
    assert_eq!(sent, changed);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tombstones_drop_payload_and_files_and_migrate_old_markers() {
    let mut c = Cluster::configured(1, "[tables.mail]\ntype='stray'\nschema='CREATE TABLE IF NOT EXISTS mail(id TEXT PRIMARY KEY,body TEXT DEFAULT 42)'").await;
    let row = Row {
        id: "deleted".into(),
        value: r#"{"body":"secret"}"#.into(),
        blob: None,
    };
    let n = &c.nodes[0];
    n.put_stray_reader("mail", row.clone(), &b"bytes"[..], &[])
        .await
        .unwrap();
    n.delete_stray("mail", &row.id).await.unwrap();
    assert_eq!(
        std::fs::read_dir(c.cfg[0].node.data_dir.join("blobs"))
            .unwrap()
            .count(),
        0
    );
    // A deletion lives in records.deleted; the tomb table keeps no row of it.
    let check = |n: &Node| {
        assert_eq!(
            count(n, "SELECT count(*) FROM stray.__murm_deleted_mail"),
            0
        );
        assert_eq!(
            count(
                n,
                "SELECT count(*) FROM stray.__murm_deleted_mail WHERE body IS NOT NULL"
            ),
            0
        );
        assert_eq!(
            count(
                n,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL AND value='' AND blob=0 AND digest IS NULL"
            ),
            1
        );
    };
    check(n);
    assert_eq!(
        n.open_stray_file_from("mail", &row.id, None)
            .await
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    let released = Row {
        id: "released".into(),
        ..row.clone()
    };
    n.put_stray_reader("mail", released.clone(), &b"release"[..], &[])
        .await
        .unwrap();
    n.forget_local("mail", &released.id).unwrap();
    assert_eq!(
        n.open_stray_file_from("mail", &released.id, None)
            .await
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    n.stop().await.unwrap();
    rusqlite::Connection::open(c.cfg[0].node.data_dir.join("stray.db"))
        .unwrap()
        .execute_batch(
            "PRAGMA user_version=1;
             ALTER TABLE spread DROP COLUMN known_holders;
             INSERT INTO __murm_deleted_mail(id,body) VALUES('deleted','old ciphertext');
             CREATE TABLE __murm_deleted_retired(id TEXT PRIMARY KEY,value TEXT);
             INSERT INTO __murm_deleted_retired VALUES('old','retired payload')",
        )
        .unwrap();
    c.nodes[0] = Node::start(c.cfg[0].clone()).await.unwrap();
    let n = &c.nodes[0];
    check(n);
    // An earlier version's tomb rows, of a table still configured or not, are gone after the upgrade.
    assert_eq!(
        count(n, "SELECT count(*) FROM stray.__murm_deleted_retired"),
        0
    );
    assert_eq!(count(n, "PRAGMA stray.user_version"), 3);
    assert!(n.put_stray("mail", row.clone(), &[]).await.is_err());
    assert!(
        n.get_stray_from("mail", &row.id, &[])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        n.query_stray("mail", "", &[], "id", 10, &[])
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn singleton_rows_survive_restart_and_repair_on_first_join() {
    let mut c = Cluster::configured(1, "[tables.mail]\ntype='stray'").await;
    let first = &c.nodes[0];
    let mut events = first.subscribe("mail");
    for i in 0..4 {
        first.put_stray("mail", row(i), &[]).await.unwrap();
        assert_eq!(events.try_recv().unwrap().id, row(i).id);
    }
    first.put_stray("mail", row(0), &[]).await.unwrap();
    assert!(events.try_recv().is_err());
    assert_eq!(count(first, "SELECT count(*) FROM stray.records"), 0);
    assert_eq!(count(first, "SELECT count(*) FROM stray.spread"), 0);
    let mut conflict = row(0);
    conflict.value.push('!');
    assert!(first.put_stray("mail", conflict, &[]).await.is_err());
    first.delete_stray("mail", &row(2).id).await.unwrap();
    first.forget_local("mail", &row(3).id).unwrap();
    let db = first.connection().unwrap();
    db.execute_batch("VACUUM stray").unwrap();
    drop(db);
    first.stop().await.unwrap();
    c.nodes[0] = Node::start(c.cfg[0].clone()).await.unwrap();
    let first = &c.nodes[0];
    assert_eq!(
        first.get_stray_from("mail", &row(1).id, &[]).await.unwrap(),
        Some(row(1))
    );
    for i in [2, 3] {
        assert!(first.put_stray("mail", row(i), &[]).await.is_err());
    }

    let mut cfg = c.cfg[0].clone();
    cfg.node.id = "second".into();
    cfg.node.listen = own_address();
    cfg.node.data_dir = c.dir.join("second");
    eventually(|| first.leader() == Some(first.id())).await;
    let second = Node::join(cfg.clone(), &authorize(&cfg, first))
        .await
        .unwrap();
    c.nodes.push(second);
    eventually(|| {
        c.nodes.iter().all(|n| {
            count(
                n,
                "SELECT count(*) FROM stray.mail WHERE id IN ('row-000','row-001')",
            ) == 2
                && count(
                    n,
                    "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
                ) == 1
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    assert_eq!(count(&c.nodes[1], "SELECT count(*) FROM stray.mail"), 2);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grace_defers_old_copies_but_delivers_new_rows_and_deletes_and_repairs_a_second_loss() {
    let c = Cluster::configured(5, "[tables.mail]\ntype='stray'\nparity.nodes=3").await;
    let homes = ["peer-0", "peer-1", "peer-2"];
    for i in 0..2 {
        c.nodes[0].put_stray("mail", row(i), &homes).await.unwrap();
    }
    eventually(|| {
        c.nodes[..3].iter().all(|n| {
            count(n, "SELECT count(*) FROM stray.records") == 2
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[0].live_members().len() == 4).await;
    c.nodes[0].put_stray("mail", row(2), &homes).await.unwrap();
    c.nodes[0].delete_stray("mail", &row(1).id).await.unwrap();
    let spare_count = |predicate: &str| {
        c.nodes[3..]
            .iter()
            .map(|n| {
                count(
                    n,
                    &format!("SELECT count(*) FROM stray.records WHERE {predicate}"),
                )
            })
            .sum::<usize>()
    };
    eventually(|| {
        spare_count("instr(id,'row-002')>0") == 1 && spare_count("deleted IS NOT NULL") == 1
    })
    .await;
    assert_eq!(spare_count("instr(id,'row-000')>0"), 0);
    c.nodes[1].stop().await.unwrap();
    eventually(|| spare_count("instr(id,'row-000')>0") == 2).await;
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grace_return_delivers_missed_row_without_resending_settled_rows() {
    let mut c = Cluster::configured(4, "[tables.mail]\ntype='stray'\nparity.nodes=3").await;
    let homes = ["peer-0", "peer-1", "peer-2"];
    c.nodes[0].put_stray("mail", row(0), &homes).await.unwrap();
    eventually(|| {
        c.nodes[..3].iter().all(|n| {
            count(n, "SELECT count(*) FROM stray.records") == 1
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    c.nodes[0].put_stray("mail", row(3), &homes).await.unwrap();
    c.nodes[0].delete_stray("mail", &row(3).id).await.unwrap();
    eventually(|| {
        c.nodes[..3].iter().all(|n| {
            count(
                n,
                "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL",
            ) == 1
                && count(n, "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    // Record every attempted repair enqueue for either already-settled row,
    // including work that could drain between two observations of the backlog.
    for n in &c.nodes {
        n.connection().unwrap().execute_batch("CREATE TABLE stray.grace_audit(slot INTEGER);
            CREATE TRIGGER stray.observe_grace AFTER INSERT ON spread
            WHEN EXISTS(SELECT 1 FROM records WHERE slot=NEW.slot AND (instr(id,'row-000')>0 OR instr(id,'row-003')>0))
            BEGIN INSERT INTO grace_audit VALUES(NEW.slot); END;").unwrap();
    }
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[0].live_members().len() == 3).await;
    c.nodes[0].put_stray("mail", row(1), &homes).await.unwrap();
    eventually(|| {
        count(
            &c.nodes[3],
            "SELECT count(*) FROM stray.records WHERE instr(id,'row-001')>0",
        ) == 1
    })
    .await;
    assert_eq!(count(&c.nodes[3], "SELECT count(*) FROM stray.records"), 1);
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| {
        count(&c.nodes[2], "SELECT count(*) FROM stray.records") == 3
            && count(&c.nodes[3], "SELECT count(*) FROM stray.records") == 0
    })
    .await;
    for n in &c.nodes {
        assert_eq!(count(n, "SELECT count(*) FROM stray.grace_audit"), 0);
    }
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grace_deadline_survives_observer_restart_and_removal_bypasses_it() {
    let mut c =
        Cluster::configured_with_grace(4, "[tables.mail]\ntype='stray'\nparity.nodes=2", Some(5))
            .await;
    let present = "SELECT count(*) FROM stray.records";
    c.nodes[1]
        .put_stray("mail", row(0), &["peer-1", "peer-2"])
        .await
        .unwrap();
    eventually(|| {
        [1, 2].iter().all(|i| {
            count(&c.nodes[*i], present) == 1
                && count(&c.nodes[*i], "SELECT count(*) FROM stray.spread") == 0
        })
    })
    .await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[1].live_members().len() == 3).await;
    // Allow the maintenance tick to finish; a new observation after restart would
    // use 120s, longer than the test's bounded wait for expiry.
    sleep(Duration::from_secs(1)).await;
    assert_eq!(count(&c.nodes[0], present) + count(&c.nodes[3], present), 0);
    c.nodes[1].stop().await.unwrap();
    c.cfg[1].cluster.repair_grace_secs = 120;
    c.nodes[1] = Node::start(c.cfg[1].clone()).await.unwrap();
    eventually(|| count(&c.nodes[0], present) + count(&c.nodes[3], present) == 1).await;
    c.nodes[2] = Node::start(c.cfg[2].clone()).await.unwrap();
    eventually(|| {
        c.nodes[1].live_members().len() == 4
            && count(&c.nodes[0], present) + count(&c.nodes[3], present) == 0
    })
    .await;
    c.nodes[2].stop().await.unwrap();
    eventually(|| c.nodes[1].live_members().len() == 3).await;
    c.nodes[0].remove("peer-2").await.unwrap();
    eventually(|| count(&c.nodes[0], present) + count(&c.nodes[3], present) == 1).await;
    c.finish().await;
}
