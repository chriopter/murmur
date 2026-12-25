// Roles: a learner-only member never becomes a voter; the operator sets and changes roles with authorizations.
use super::*;
use crate::Role::{self, *};

fn peer(id: u64, role: Role) -> crate::Peer {
    crate::Peer {
        zone: String::new(),
        id,
        name: format!("n{id}"),
        addr: "127.0.0.1:1".parse().unwrap(),
        key: vec![id as u8],
        role,
        markers: Vec::new(),
    }
}
fn set(ids: &[u64]) -> BTreeSet<u64> {
    ids.iter().copied().collect()
}

#[test]
fn a_learner_only_member_gets_no_seat() {
    // The first members: the learners come first by id and are live, three seats.
    let peers = [
        peer(1, Learner),
        peer(2, Learner),
        peer(3, Auto),
        peer(4, Auto),
    ];
    assert_eq!(
        choose_voters(&set(&[3]), &peers, &[1, 2, 3, 4], 3).0,
        set(&[3, 4])
    );
    // A voter that is down keeps its seat; no learner takes the free one.
    assert_eq!(
        choose_voters(&set(&[3, 4]), &peers, &[1, 2, 3], 3).0,
        set(&[3, 4])
    );
    // A removed voter's seat stays free rather than go to a learner.
    assert_eq!(
        choose_voters(&set(&[3, 4]), &peers[..3], &[1, 2, 3], 3),
        (set(&[3]), false)
    );
    // A voter made a learner leaves the voters, stays a learner, and a live member that may vote takes the seat.
    let peers = [
        peer(1, Learner),
        peer(2, Auto),
        peer(3, Auto),
        peer(4, Learner),
        peer(5, Auto),
    ];
    assert_eq!(
        choose_voters(&set(&[2, 3, 4]), &peers, &[1, 2, 3, 4, 5], 3),
        (set(&[2, 3, 5]), true)
    );
    // A free seat goes to a voter before an auto member; a voter pushes nobody out.
    let peers = [peer(1, Auto), peer(2, Voter), peer(3, Auto)];
    assert_eq!(
        choose_voters(&set(&[3]), &peers, &[1, 2, 3], 2).0,
        set(&[2, 3])
    );
    assert_eq!(
        choose_voters(&set(&[1, 3]), &peers, &[1, 2, 3], 2).0,
        set(&[1, 3])
    );
    // Only learners: no voters (the leader keeps those of now).
    assert!(
        choose_voters(
            &set(&[1]),
            &[peer(1, Learner), peer(2, Learner)],
            &[1, 2],
            3
        )
        .0
        .is_empty()
    );
}

// An authorization of the test operator: `key` may join as `name` in `role` through `via` (none: a role change).
fn signed(
    mesh: &str,
    key: &[u8],
    name: &str,
    via: &[&Node],
    role: Role,
    issued: u64,
    expires: u64,
) -> crate::auth::Authorization {
    crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: mesh.into(),
            node: key.to_vec(),
            name: name.into(),
            expires,
            via: via.iter().map(|n| n.contact()).collect(),
            role,
            markers: Vec::new(),
            issued,
        })
        .unwrap()
}
// A grant for member `n`: its role and markers, issued at `issued`.
fn grant_of(n: &Node, role: Role, markers: &[&str], issued: u64) -> crate::auth::Authorization {
    crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: n.0.cfg.cluster.mesh.clone(),
            node: n.0.peer.key.clone(),
            name: n.0.peer.name.clone(),
            expires: crate::auth::now() + 3600,
            via: Vec::new(),
            role,
            markers: markers.iter().map(|m| m.to_string()).collect(),
            issued,
        })
        .unwrap()
}
// A role change for member `n`, issued at `issued`.
fn role_of(n: &Node, role: Role, issued: u64) -> crate::auth::Authorization {
    signed(
        &n.0.cfg.cluster.mesh,
        &n.0.peer.key,
        &n.0.peer.name,
        &[],
        role,
        issued,
        crate::auth::now() + 3600,
    )
}
async fn found(dir: &std::path::Path, seats: usize) -> (Config, Node) {
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.join("fsn-1");
    cfg.node.id = "fsn-1".into();
    cfg.cluster.voters = seats;
    let f = Node::found(cfg.clone()).await.unwrap();
    until("the founder leads", 10, || f.leader() == Some(f.id())).await;
    (cfg, f)
}
async fn join_as(cfg: &Config, dir: &std::path::Path, name: &str, via: &Node, role: Role) -> Node {
    let mut cfg = cfg.clone();
    cfg.node.id = name.into();
    cfg.node.data_dir = dir.join(name);
    let key = crate::auth::Identity::open_or_create(&cfg.node.data_dir.join(&cfg.node.key))
        .unwrap()
        .key();
    let authorization = signed(
        &cfg.cluster.mesh,
        &key,
        name,
        &[via],
        role,
        0,
        crate::auth::now() + 3600,
    );
    Node::join(cfg, &authorization).await.unwrap()
}
async fn until(what: &str, secs: u64, done: impl Fn() -> bool) {
    timeout(Duration::from_secs(secs), async {
        while !done() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}: not within {secs} s"));
}
// `holds` holds for the whole time, which the leader's membership rounds (each second or so) run in.
async fn throughout(what: &str, secs: u64, holds: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < end {
        assert!(holds(), "{what}");
        sleep(Duration::from_millis(50)).await;
    }
}
fn member(of: &Node, n: &Node) -> Member {
    of.members().into_iter().find(|m| m.id == n.id()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_only_members_never_become_voters() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 3).await;
    // Seats are free and both are live: without roles they would be the second and third voters.
    let tokyo = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    let chicago = join_as(&cfg, dir.path(), "chicago", &f, Learner).await;
    let a = join_as(&cfg, dir.path(), "fsn-2", &f, Auto).await;
    until("the auto member becomes a voter", 15, || {
        voter_set(&f).contains(&a.id())
    })
    .await;
    let two = set(&[f.id(), a.id()]);
    throughout("a learner-only member became a voter", 3, || {
        voter_set(&f) == two
    })
    .await;
    for n in [&f, &tokyo, &chicago, &a] {
        until("every member knows the roles", 10, || {
            let (t, c, m) = (member(n, &tokyo), member(n, &chicago), member(n, &a));
            t.role == Learner
                && c.role == Learner
                && m.role == Auto
                && !t.voter
                && !c.voter
                && m.voter
        })
        .await;
    }
    // A third voter, down: it keeps its seat, and no learner takes another.
    let b = join_as(&cfg, dir.path(), "fsn-3", &f, Auto).await;
    let three = set(&[f.id(), a.id(), b.id()]);
    until("the third auto member becomes a voter", 15, || {
        voter_set(&f) == three
    })
    .await;
    let (b_id, b_generation) = (b.id(), member(&f, &b).generation);
    b.stop().await.unwrap();
    throughout("a learner took the seat of a voter that is down", 3, || {
        voter_set(&f) == three
    })
    .await;
    // Removed: its seat stays free.
    f.remove_id(b_id, b_generation).await.unwrap();
    throughout("a learner took the seat of a removed voter", 4, || {
        voter_set(&f) == two
    })
    .await;
    // They follow, serve reads, and send writes on.
    f.execute_synced("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    tokyo
        .execute_synced("INSERT INTO t DEFAULT VALUES", &[])
        .await
        .unwrap();
    chicago.read_barrier().await.unwrap();
    let count: i64 = chicago
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM synchronized.t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
    for n in [&tokyo, &chicago, &a, &f] {
        n.stop().await.unwrap();
    }
}

// One voter in Falkenstein, cheap learners far away: a write commits on the voter alone, whatever the learners' RTT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_voter_with_two_learner_only_members_commits_writes_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 3).await;
    let tokyo = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    let chicago = join_as(&cfg, dir.path(), "chicago", &f, Learner).await;
    f.execute_synced("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    // Every append to the learners takes three seconds: a write that needs one of them takes at least as long.
    for l in [&tokyo, &chicago] {
        f.0.links
            .get(l.id())
            .unwrap()
            .append_delay_ms
            .store(3000, std::sync::atomic::Ordering::Relaxed);
    }
    throughout("a learner-only member became a voter", 3, || {
        voter_set(&f) == set(&[f.id()])
    })
    .await;
    let mut took = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        f.execute_synced("INSERT INTO t DEFAULT VALUES", &[])
            .await
            .unwrap();
        took.push(start.elapsed());
    }
    took.sort();
    // The median: a busy test machine may stall one write's disk sync, but not the round trip it would need.
    assert!(
        took[2] < Duration::from_millis(1000),
        "the writes waited for a learner: {took:?}"
    );
    for l in [&tokyo, &chicago] {
        f.0.links
            .get(l.id())
            .unwrap()
            .append_delay_ms
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }
    // A learner sends its write on to the voter and reads it back.
    tokyo
        .execute_synced("INSERT INTO t DEFAULT VALUES", &[])
        .await
        .unwrap();
    let count: i64 = tokyo
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM synchronized.t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 6);
    // The only voter is not made a learner while no member may take its seat.
    let error = tokyo
        .apply_grant(&role_of(&f, Learner, 1))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("only voter"), "{error}");
    assert_eq!(member(&f, &f).role, Auto);
    assert_eq!(voter_set(&f), set(&[f.id()]));
    for n in [&tokyo, &chicago, &f] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_takes_the_role_the_operator_signed() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 3).await;
    // A joiner asks for a role its authorization does not give.
    let identity = crate::auth::Identity::create(&dir.path().join("greedy.key")).unwrap();
    let key = identity.key();
    let mut asked = crate::Peer {
        id: crate::auth::node_id(&key),
        name: "greedy".into(),
        zone: String::new(),
        addr: "127.0.0.1:1".parse().unwrap(),
        key: key.clone(),
        role: Voter,
        markers: Vec::new(),
    };
    let authorization = signed(
        &cfg.cluster.mesh,
        &key,
        "greedy",
        &[&f],
        Learner,
        0,
        crate::auth::now() + 3600,
    );
    let request = |peer: &crate::Peer| {
        (
            peer.clone(),
            identity.public_key().to_vec(),
            identity.sign(peer).unwrap(),
            authorization.clone(),
        )
    };
    let error = f.check_join(&request(&asked)).unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(error.to_string().contains("role learner"), "{error}");
    // Through a member, as `Node::join` sends it.
    let link = Link::new(
        &f.0.peer,
        &identity.with_authorization(&authorization).unwrap(),
    )
    .unwrap();
    let error = link
        .call_as_guest::<_, (Roster, u64)>("join", &request(&asked))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(!f.0.links.store.roster().peers.contains_key(&asked.id));
    asked.role = Learner;
    assert!(f.check_join(&request(&asked)).is_ok());
    // A real join: the record says learner, on the leader and on the joiner.
    let tokyo = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    let voter = join_as(&cfg, dir.path(), "fsn-2", &f, Voter).await;
    for n in [&f, &tokyo, &voter] {
        until("the roles are in every member list", 10, || {
            member(n, &tokyo).role == Learner && member(n, &voter).role == Voter
        })
        .await;
    }
    assert_eq!(member(&f, &f).role, Auto);
    until("the voter takes a seat", 15, || {
        voter_set(&f) == set(&[f.id(), voter.id()])
    })
    .await;
    for n in [&tokyo, &voter, &f] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_changes_a_role_with_a_later_authorization() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 3).await;
    let a = join_as(&cfg, dir.path(), "fsn-2", &f, Auto).await;
    let l = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    until("the auto member becomes a voter", 15, || {
        voter_set(&f) == set(&[f.id(), a.id()])
    })
    .await;
    // Made a voter, asked at the learner itself (sent on to the leader).
    l.apply_grant(&role_of(&l, Voter, 10)).await.unwrap();
    assert_eq!(member(&l, &l).role, Voter);
    until("the new voter takes the free seat", 15, || {
        voter_set(&f) == set(&[f.id(), a.id(), l.id()])
    })
    .await;
    // A voter made a learner leaves the voters, and stays a member that follows and sends writes on.
    f.apply_grant(&role_of(&a, Learner, 11)).await.unwrap();
    until("the demoted voter leaves the voters", 15, || {
        voter_set(&f) == set(&[f.id(), l.id()])
    })
    .await;
    f.execute_synced("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    a.execute_synced("INSERT INTO t DEFAULT VALUES", &[])
        .await
        .unwrap();
    // The same authorization again: done. An older one, or its join's, changes nothing: no replay.
    f.apply_grant(&role_of(&a, Learner, 11)).await.unwrap();
    for issued in [0, 5, 11] {
        let error = a.apply_grant(&role_of(&a, Auto, issued)).await.unwrap_err();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{error}"
        );
    }
    // Not for another name, not expired, not from an operator the mesh does not pin.
    let other_name = signed(
        &cfg.cluster.mesh,
        &a.0.peer.key,
        "tokyo",
        &[],
        Auto,
        20,
        crate::auth::now() + 3600,
    );
    let expired = signed(
        &cfg.cluster.mesh,
        &a.0.peer.key,
        "fsn-2",
        &[],
        Auto,
        21,
        crate::auth::now() - 1,
    );
    let stranger = crate::auth::OperatorKey::from_seed(&[9; crate::auth::SEED_LEN]).unwrap();
    let unpinned = stranger
        .authorize(
            &crate::codec::from_slice::<crate::auth::Grant>(&role_of(&a, Auto, 22).grant).unwrap(),
        )
        .unwrap();
    for (what, authorization) in [
        ("another name", other_name),
        ("expired", expired),
        ("unpinned", unpinned),
    ] {
        let error = a
            .apply_grant(&authorization)
            .await
            .map(|_| what)
            .unwrap_err();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{what}: {error}"
        );
    }
    throughout(
        "an old or invalid authorization gave a vote back",
        3,
        || voter_set(&f) == set(&[f.id(), l.id()]) && member(&f, &a).role == Learner,
    )
    .await;
    // The leader made a learner: another voter takes over and makes the change.
    f.apply_grant(&role_of(&f, Learner, 12)).await.unwrap();
    until("the leader leaves the voters", 15, || {
        voter_set(&l) == set(&[l.id()]) && l.leader() == Some(l.id())
    })
    .await;
    f.execute_synced("INSERT INTO t DEFAULT VALUES", &[])
        .await
        .unwrap();
    for n in [&a, &f, &l] {
        n.stop().await.unwrap();
    }
}

// One seat: the voter moves to another site. Made a learner, the only voter hands its seat to a live auto member in
// one change and steps down; a learner-only member is not considered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_only_voter_made_a_learner_hands_its_seat_over() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 1).await;
    let tokyo = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    let next = join_as(&cfg, dir.path(), "fsn-2", &f, Auto).await;
    f.execute_synced("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    throughout("a member took a second seat", 2, || {
        voter_set(&f) == set(&[f.id()])
    })
    .await;
    tokyo.apply_grant(&role_of(&f, Learner, 1)).await.unwrap();
    until("the auto member holds the seat and leads", 15, || {
        voter_set(&next) == set(&[next.id()]) && next.leader() == Some(next.id())
    })
    .await;
    assert_eq!(member(&next, &f).role, Learner);
    for n in [&f, &tokyo, &next] {
        n.execute_synced("INSERT INTO t DEFAULT VALUES", &[])
            .await
            .unwrap();
    }
    throughout("a learner-only member got the seat back", 3, || {
        voter_set(&next) == set(&[next.id()])
    })
    .await;
    for n in [&tokyo, &f, &next] {
        n.stop().await.unwrap();
    }
}

// Markers ride with the role: signed into the member record at the join, replaced by a later grant, visible in
// members(); Murmur keeps them only. First use: the member that runs backups.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn markers_are_signed_into_the_member_record_and_move_with_a_later_grant() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, f) = found(dir.path(), 3).await;
    // A join with a marker: the joiner's record must name exactly the markers of its authorization.
    let mut joining = cfg.clone();
    joining.node.id = "fsn-2".into();
    joining.node.data_dir = dir.path().join("fsn-2");
    let identity =
        crate::auth::Identity::open_or_create(&joining.node.data_dir.join(&joining.node.key))
            .unwrap();
    let authorization = crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: cfg.cluster.mesh.clone(),
            node: identity.key(),
            name: "fsn-2".into(),
            expires: crate::auth::now() + 3600,
            via: vec![f.contact()],
            role: Auto,
            markers: vec!["backup".into()],
            issued: 1,
        })
        .unwrap();
    let mut asked = crate::Peer {
        id: crate::auth::node_id(&identity.key()),
        name: "fsn-2".into(),
        zone: String::new(),
        addr: "127.0.0.1:1".parse().unwrap(),
        key: identity.key(),
        role: Auto,
        markers: Vec::new(),
    };
    let request = |peer: &crate::Peer| {
        (
            peer.clone(),
            identity.public_key().to_vec(),
            identity.sign(peer).unwrap(),
            authorization.clone(),
        )
    };
    let error = f.check_join(&request(&asked)).unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    asked.markers = vec!["backup".into()];
    assert!(f.check_join(&request(&asked)).is_ok());
    let b = Node::join(joining, &authorization).await.unwrap();
    let tokyo = join_as(&cfg, dir.path(), "tokyo", &f, Learner).await;
    for n in [&f, &b, &tokyo] {
        until("the marker is in every member list", 10, || {
            member(n, &b).markers == ["backup"]
        })
        .await;
    }
    // Moved: a later grant for the learner gives it the marker, one for b takes it away; role kept as signed.
    tokyo
        .apply_grant(&grant_of(&tokyo, Learner, &["backup", "tokyo"], 10))
        .await
        .unwrap();
    f.apply_grant(&grant_of(&b, Auto, &[], 11)).await.unwrap();
    for n in [&f, &b, &tokyo] {
        until("the marker moved everywhere", 10, || {
            member(n, &tokyo).markers == ["backup", "tokyo"] && member(n, &b).markers.is_empty()
        })
        .await;
    }
    assert_eq!(member(&f, &tokyo).role, Learner);
    // An older grant does not bring it back; markers that are no labels, unsorted or twice are refused.
    let error = b
        .apply_grant(&grant_of(&b, Auto, &["backup"], 1))
        .await
        .unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    for bad in [&["Backup"][..], &["a b"], &["x", "x"], &["b", "a"], &[""]] {
        let error = f
            .apply_grant(&grant_of(&b, Auto, bad, 20))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{bad:?}: {error}"
        );
    }
    assert!(member(&f, &b).markers.is_empty());
    for n in [&tokyo, &b, &f] {
        n.stop().await.unwrap();
    }
}
