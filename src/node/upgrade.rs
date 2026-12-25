// A mesh of Murmur 0.1 (58fccc4) switches to this version in place: every node stops, then starts on this one with
// its data dir as it is. What changed in the layout is read here; nodes of the two versions refuse each other.
use super::*;

fn db(path: &std::path::Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

// The founder's config with its own listen address, a write, then stopped.
async fn founded(dir: &std::path::Path) -> Config {
    let mut cfg = test_config("[tables.t]\ntype='stray'\n");
    cfg.node.data_dir = dir.join("n");
    cfg.node.listen = crate::test_listen();
    cfg.cluster.seeds.clear();
    let node = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while node.leader() != Some(node.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    node.execute_synced("CREATE TABLE w(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    node.execute_synced("INSERT INTO w DEFAULT VALUES", &[])
        .await
        .unwrap();
    cfg.node.listen = node.0.peer.addr;
    node.stop().await.unwrap();
    cfg
}

// A data dir last run by 0.1 has no format mark, and its saved repair view holds member records of that layout,
// which this version reads wrong or not at all: it is left once, and the node starts with everything else as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_data_dir_of_murmur_0_1_starts_and_leaves_its_repair_view_once() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = founded(dir.path()).await;
    let data = &cfg.node.data_dir;
    // As 0.1 leaves it: no mark, a view this version cannot read.
    let unreadable = |data: &std::path::Path| {
        db(&data.join("stray.db"))
            .execute("REPLACE INTO __murm_repair_view VALUES(1, x'ffffffff')", [])
            .unwrap();
    };
    db(&data.join("synchronized.db"))
        .execute("DELETE FROM raft_meta WHERE key='format'", [])
        .unwrap();
    unreadable(data);
    let node = Node::start(cfg.clone())
        .await
        .expect("a data dir of 0.1 did not start");
    timeout(Duration::from_secs(10), async {
        while node.leader() != Some(node.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let rows: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM synchronized.w", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    node.execute_synced("INSERT INTO w DEFAULT VALUES", &[])
        .await
        .unwrap();
    assert_eq!(member(&node).role, crate::Role::Auto);
    node.stop().await.unwrap();
    // Marked now: a view of this version that does not decode is a fault, as before, not a data dir of 0.1.
    unreadable(data);
    let error = Node::start(cfg)
        .await
        .err()
        .expect("an unreadable view of this version was taken for 0.1's");
    assert!(!error.to_string().is_empty());
}
fn member(node: &Node) -> Member {
    node.members()
        .into_iter()
        .find(|m| m.id == node.id())
        .unwrap()
}

// A node of 0.1 names no wire version: its requests are not read, nor its answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_and_answers_of_another_version_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = founded(dir.path()).await;
    let node = Node::start(cfg).await.unwrap();
    let packet = || Packet {
        method: "ping".into(),
        data: Vec::new(),
    };
    // A request without the version: refused before anything of it is read.
    let refused = Mesh::call(&node, tonic::Request::new(packet()))
        .await
        .unwrap_err();
    assert_eq!(
        refused.code(),
        tonic::Code::FailedPrecondition,
        "{refused:?}"
    );
    assert!(
        refused.message().contains("another Murmur version"),
        "{refused:?}"
    );
    // With it, the request goes on to the identity checks (here: no certificate).
    let mut request = tonic::Request::new(packet());
    request.metadata_mut().insert(
        crate::mesh::WIRE,
        tonic::metadata::MetadataValue::from_static(crate::mesh::WIRE_VERSION),
    );
    let unknown = Mesh::call(&node, request).await.unwrap_err();
    assert_eq!(unknown.code(), tonic::Code::Unauthenticated, "{unknown:?}");
    // An answer without the version is not taken: its outcome is unknown.
    let link = Link::new(&node.0.peer, &node.0.links.identity).unwrap();
    let error = link.answer(tonic::Response::new(())).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    let mut answer = tonic::Response::new(());
    answer.metadata_mut().insert(
        crate::mesh::WIRE,
        tonic::metadata::MetadataValue::from_static(crate::mesh::WIRE_VERSION),
    );
    link.answer(answer).unwrap();
    // Two nodes of this version talk as before.
    node.read_barrier().await.unwrap();
    node.stop().await.unwrap();
}
