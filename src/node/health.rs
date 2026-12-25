// Round 23: seats spread over zones (#2), and a node cut off from its leader stops serving (#1).
use super::*;
use crate::Role::{self, *};

fn peer(id: u64, zone: &str, role: Role) -> crate::Peer {
    crate::Peer {
        zone: zone.into(),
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
fn free_seats_go_to_zones_without_one_first() {
    let all = |peers: &[crate::Peer]| peers.iter().map(|p| p.id).collect::<Vec<_>>();
    // Two in zone a come first by id: the third seat goes to b and c, not to the second of a.
    let peers = [
        peer(1, "a", Auto),
        peer(2, "a", Auto),
        peer(3, "b", Auto),
        peer(4, "c", Auto),
    ];
    assert_eq!(
        choose_voters(&set(&[]), &peers, &all(&peers), 3).0,
        set(&[1, 3, 4])
    );
    // A seat held in a: the next one goes elsewhere.
    assert_eq!(
        choose_voters(&set(&[1]), &peers, &all(&peers), 2).0,
        set(&[1, 3])
    );
    // Seats already held are not taken away to spread them.
    assert_eq!(
        choose_voters(&set(&[1, 2]), &peers, &all(&peers), 3).0,
        set(&[1, 2, 3])
    );
    // A member pinned `voter` comes first, whatever its zone; `auto` then by zone.
    let peers = [peer(1, "a", Auto), peer(2, "a", Voter), peer(3, "b", Auto)];
    assert_eq!(
        choose_voters(&set(&[]), &peers, &all(&peers), 2).0,
        set(&[2, 3])
    );
    // A learner never gets one, also as the only member of an empty zone.
    let peers = [
        peer(1, "a", Auto),
        peer(2, "a", Auto),
        peer(3, "b", Learner),
    ];
    assert_eq!(
        choose_voters(&set(&[]), &peers, &all(&peers), 3).0,
        set(&[1, 2])
    );
    // All in one zone (or none set): id order (the member list's), as before.
    let peers = [
        peer(1, "", Auto),
        peer(2, "", Auto),
        peer(3, "", Auto),
        peer(4, "", Auto),
    ];
    assert_eq!(
        choose_voters(&set(&[]), &peers, &[1, 2, 3, 4], 2).0,
        set(&[1, 2])
    );
}

#[test]
fn a_zone_is_weak_when_its_loss_takes_the_majority() {
    let weak = |zones: &[&str]| weak_zones(zones.iter().copied());
    assert!(weak(&["a", "b", "c"]).is_empty());
    assert_eq!(weak(&["a", "a", "b"]), ["a"]);
    assert_eq!(weak(&["a", "b"]), ["a", "b"]);
    assert_eq!(weak(&["a"]), ["a"]);
    assert!(weak(&["a", "a", "b", "b", "c"]).is_empty());
    assert_eq!(weak(&["a", "a", "a", "b", "c"]), ["a"]);
}

async fn until(what: &str, within: Duration, done: impl Fn() -> bool) -> Duration {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < within, "{what}: not within {within:?}");
        sleep(Duration::from_millis(100)).await;
    }
    started.elapsed()
}
fn serving(n: &Node) -> bool {
    n.serving().serving
}
fn sever(a: &Node, b: &Node, rate: u64) {
    cut(a, b, rate);
    cut(b, a, rate);
}

// Three voters; one follower loses its link to the leader and keeps its link to the third node: it stops serving
// within the bound (it may not elect: the third still hears the leader), the leader and the third serve on; healed, it
// serves again on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_cut_off_from_the_leader_stops_serving_and_comes_back() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (cut_off, third) = (&followers[0], &followers[1]);
    until("all serve", Duration::from_secs(15), || {
        [&leader, cut_off, third].into_iter().all(serving)
    })
    .await;
    let seats = leader.seat_map();
    assert_eq!(seats.members.iter().filter(|m| m.voter).count(), 3);
    // The example's zone for all three: one zone takes the majority.
    assert!(!seats.survives_zone_loss());
    assert_eq!(seats.weak_zones, ["eu"]);
    sever(&leader, cut_off, 1000);
    let took = until(
        "the cut-off follower stops serving",
        STALE_AFTER + ELECTION_MAX,
        || !serving(cut_off),
    )
    .await;
    let why = cut_off.serving().stale_reason.unwrap();
    assert!(why.contains("leader"), "{why}");
    eprintln!("cut off: not serving after {took:?} ({why})");
    for _ in 0..30 {
        assert!(
            serving(&leader) && serving(third),
            "{:?} {:?}",
            leader.serving(),
            third.serving()
        );
        sleep(Duration::from_millis(100)).await;
    }
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    sever(&leader, cut_off, 0);
    let back = until(
        "serving again after the heal",
        Duration::from_secs(20),
        || serving(cut_off),
    )
    .await;
    eprintln!("healed: serving again after {back:?}");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// The leader cut off from both followers: it stops serving (no majority answers), the two others elect and serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_a_majority_stops_serving() {
    let (_dir, leader, followers) = wan_cluster().await;
    until("all serve", Duration::from_secs(15), || {
        followers.iter().chain([&leader]).all(serving)
    })
    .await;
    for f in &followers {
        sever(&leader, f, 1000);
    }
    until(
        "the cut-off leader stops serving",
        STALE_AFTER + ELECTION_MAX,
        || !serving(&leader),
    )
    .await;
    assert!(leader.serving().stale_reason.unwrap().contains("majority"));
    until(
        "the others elect and serve",
        Duration::from_secs(30),
        || followers.iter().all(serving),
    )
    .await;
    for f in &followers {
        sever(&leader, f, 0);
    }
    until(
        "the old leader serves again",
        Duration::from_secs(30),
        || serving(&leader),
    )
    .await;
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// One voter and a learner (today's single-voter layout): the learner cut off from the voter stops serving, the voter
// serves on; healed, the learner comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learner_cut_off_from_the_only_voter_stops_serving_and_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("voter");
    cfg.cluster.voters = 1;
    let voter = Node::found(cfg.clone()).await.unwrap();
    until("the voter leads", Duration::from_secs(10), || {
        voter.leader() == Some(voter.id())
    })
    .await;
    cfg.node.id = "learner".into();
    cfg.node.data_dir = dir.path().join("learner");
    let learner = Node::join(cfg.clone(), &authorize(&cfg, &voter))
        .await
        .unwrap();
    until("both serve", Duration::from_secs(15), || {
        serving(&voter) && serving(&learner)
    })
    .await;
    sever(&voter, &learner, 1000);
    until(
        "the learner stops serving",
        STALE_AFTER + ELECTION_MAX,
        || !serving(&learner),
    )
    .await;
    assert!(serving(&voter), "{:?}", voter.serving());
    sever(&voter, &learner, 0);
    until("the learner serves again", Duration::from_secs(20), || {
        serving(&learner)
    })
    .await;
    learner.stop().await.unwrap();
    voter.stop().await.unwrap();
}

const ELECTION_MAX: Duration = Duration::from_millis(ELECTION_MAX_MS);
