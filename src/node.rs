use crate::{
    Config, Result,
    append::APPEND_SLOTS,
    err, io_to_status, is_transport_error,
    mesh::{
        Link, Links, SeenMap,
        wire::{
            Packet,
            mesh_server::{Mesh, MeshServer},
        },
    },
    not_connected, not_found, refused,
    stray::{CopyAck, Cursor, Lane, Record, Row, Target, Write},
    synchronized::{C, Command, Group, Roster, Store},
    timed_out,
};
use futures_util::{StreamExt, future::join_all};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{
    BasicNode,
    raft::StreamAppendResult,
    storage::Snapshot,
    type_config::alias::{SnapshotMetaOf, VoteOf},
};
use rusqlite::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};
#[cfg(test)]
pub(crate) mod as_oy;
mod audit;
mod detector;
mod dispatch;
mod handoff;
pub use handoff::HANDOFF_ON_STOP;
#[cfg(test)]
mod health;
mod tables;
pub use tables::TableReport;
#[cfg(test)]
mod append_mesh;
#[cfg(test)]
mod roles;
mod rpc;
#[cfg(test)]
mod upgrade;
pub(crate) use detector::Suspicion;

const POINT_PROBES: usize = 8;
/// A remove waits for its member's drain while rows still go; this long without one, it gives up.
const DRAIN_STALL: Duration = Duration::from_secs(60);
const DRAIN_POLL: Duration = Duration::from_millis(500);
const FULL_REPAIR_INTERVAL: Duration = Duration::from_secs(3600);
const REPAIR_BATCH_SIZE: usize = 256;
// Keep wire pages large, but yield the SQLite writer between replica commits.
const PARITY_COMMIT_ROWS: usize = 96;
const PARITY_PAGE: usize = 512;
const PARITY_IN_FLIGHT: usize = 8;
type PlacementView = (Arc<Roster>, Vec<u64>);
// A completed repair view and an interrupted sweep each carry their own snapshot.
// A slot high-water mark is local and monotonic, unlike a writer's wall clock.
type Grace = BTreeMap<u64, (i64, i64)>; // peer -> (deadline in Unix ms, last old slot)
fn decode_repair<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<(T, Grace)> {
    crate::codec::from_slice(bytes)
        .or_else(|_| crate::codec::from_slice(bytes).map(|old| (old, Grace::new())))
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct RepairView {
    roster: Roster,
    live: Vec<u64>,
    rules: Vec<u8>,
    last_full: i64,
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct RepairSweep {
    view: RepairView,
    scans: Vec<Option<u64>>,
    changed: BTreeSet<u64>,
    // Always false now; a sweep left by an earlier version may say that it was the hourly one.
    full: bool,
}
enum ParityWrite {
    Merge(Vec<Write>),
    Maintenance(Box<dyn FnOnce(&mut Target) + Send>),
}
const ELECTION_MIN_MS: u64 = 2000;
const ELECTION_MAX_MS: u64 = 4000;
const HEARTBEAT_TICK: Duration = Duration::from_millis(500);
const REFRESH_BATCH_INTERVAL: Duration = Duration::from_millis(1250);
const PING_BATCH: usize = 4;
const FOLLOWER_APPLY_WAIT: Duration = Duration::from_secs(5);
const SQL_GROUP_SIZE: usize = 64;

#[derive(Debug, PartialEq)]
pub struct StrayQueryResult {
    pub rows: Vec<Row>,
    pub complete: bool,
}
/// How far this node's state is behind the leader. Raft's own commit index on a follower only counts entries it
/// already has, so a follower that receives nothing looks caught up by it; `leader_committed` is what the leader
/// last said it had committed, with any append or heartbeat this node accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncProgress {
    /// Log index applied here.
    pub applied: u64,
    /// Committed index the leader last reported (on the leader: its own).
    pub leader_committed: u64,
    /// `leader_committed - applied`, 0 if not behind.
    pub behind: u64,
    /// Since the leader was last heard (a follower), or since a majority last answered (the leader).
    pub leader_heard: Option<Duration>,
}
/// Whether this node should take clients now (`Node::serving`), and why not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Serving {
    pub serving: bool,
    /// Why it does not: no leader known, the leader not heard (a follower) or no majority answering (the leader) for
    /// longer than `STALE_AFTER`, more than `SERVING_BEHIND` entries behind what the leader last said it committed,
    /// leaving, removed, an older copy, or stopped on its own.
    pub stale_reason: Option<String>,
}
/// How long the leader may go unheard (a follower or learner), or a majority unanswered (the leader), before a node
/// stops serving: two of the longest election timeouts.
pub const STALE_AFTER: Duration = Duration::from_millis(2 * ELECTION_MAX_MS);
/// How far behind the leader's committed index, as the leader last said it, a node may be and still serve.
pub const SERVING_BEHIND: u64 = 256;
/// The voter seats as this node knows them (`Node::seat_map`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeatMap {
    /// Every member: its zone, its role, whether it holds a seat.
    pub members: Vec<Member>,
    /// Zones whose loss alone would take the voters' majority (empty: the mesh survives the loss of any one zone).
    pub weak_zones: Vec<String>,
}
impl SeatMap {
    /// Whether the voters left after the loss of any one zone are still a majority.
    pub fn survives_zone_loss(&self) -> bool {
        self.weak_zones.is_empty()
    }
}
// Zones whose voters are so many that the others are no majority of all the voters.
fn weak_zones<'a>(voter_zones: impl Iterator<Item = &'a str> + Clone) -> Vec<String> {
    let total = voter_zones.clone().count();
    let mut zones: Vec<&str> = voter_zones.clone().collect();
    zones.sort();
    zones.dedup();
    zones
        .into_iter()
        .filter(|z| total - voter_zones.clone().filter(|v| v == z).count() <= total / 2)
        .map(String::from)
        .collect()
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Member {
    pub id: u64,
    pub name: String,
    pub zone: String,
    pub live: bool,
    /// Which admission of this id: changes when the member is removed (and admitted again). `remove_id` with it
    /// removes this admission only.
    pub generation: u64,
    /// A leave or a remove of this member began and has not ended (it is handing over, or that failed): finish it
    /// (`leave` again, or `remove_id`) before any other change of the members.
    pub retired: bool,
    /// Whether it may become a voter, as the operator authorized it.
    pub role: crate::Role,
    /// The labels the operator signed for it (for example `backup`); Murmur keeps them, the application reads them.
    pub markers: Vec<String>,
    /// A voter, as this node knows the voters (after `read_barrier`, at least as recent as the leader's then).
    pub voter: bool,
}
#[derive(Clone)]
pub struct Node(Arc<Inner>);
enum Launch<'a> {
    Start,
    Found,
    Join(&'a crate::auth::Authorization),
}
/// What a joiner sends: its member record, its full public key and its signature over the record, and the operator
/// authorization for its key.
pub(crate) type JoinRequest = (crate::Peer, Vec<u8>, Vec<u8>, crate::auth::Authorization);
struct SqlRequest {
    statements: Arc<crate::value::Statements>,
    reply: tokio::sync::oneshot::Sender<Result<(crate::value::Results, u64)>>,
}
struct Inner {
    // Serialize overlapping repair offers while a missing copy is in flight.
    repair_offers: Mutex<BTreeSet<String>>,
    copy_count: std::sync::atomic::AtomicU64,
    cfg: Config,
    peer: crate::Peer,
    bootstrap: bool,
    sql_queue: tokio::sync::Mutex<std::collections::VecDeque<SqlRequest>>,
    sql_work: tokio::sync::Notify,
    slow_local_write: std::sync::atomic::AtomicU64,
    membership_lock: tokio::sync::Mutex<()>,
    handoff_complete: tokio::sync::OnceCell<()>,
    /// A drain asked for by a remove (`drain_left`): running, and why the last one stopped short.
    draining: std::sync::Mutex<(bool, Option<String>)>,
    // Why it stopped on its own; set once.
    fault: std::sync::OnceLock<String>,
    // Read points: one round at a time; whoever arrives while one runs shares the next.
    // A read round is running (in a task of its own); its end is announced on read_finished.
    read_running: Mutex<bool>,
    read_finished: tokio::sync::watch::Sender<u64>,
    // The leader the detector held unreachable, and when it last did: no read or write is sent to it until it
    // answers again (the detector's verdict on a silent leader lapses between renewals).
    shunned: Mutex<Option<(u64, Instant)>>,
    read_started: std::sync::atomic::AtomicU64,
    read_done: Mutex<ReadDone>,
    // Told by a member that the mesh has removed this node.
    removed: std::sync::atomic::AtomicBool,
    // A removed node's handover is under way and has not ended (nor been given up).
    handing_over: std::sync::atomic::AtomicBool,
    // The members of now a removed node learned to hand over to, with the version of their list. Kept here only:
    // never in the replicated member list, never served as one.
    handover_peers: Mutex<Option<(u64, Vec<crate::Peer>)>>,
    // Leaves under way on this node; while one is, it does not count as a voter that stays.
    departing: std::sync::atomic::AtomicUsize,
    links: Links,
    raft: Group,
    target: Arc<Mutex<Target>>,
    repair_reader: Mutex<Target>,
    query_readers: Arc<crate::query::Readers>,
    // Database work of this node's queries; of those it answers (itself included): `Readers::answering`.
    asking: crate::limit::Limit,
    // Members' lookups of one row, a delete's among them: not behind their queries.
    lookups: crate::limit::Limit,
    // In front of `target`: whoever is not next waits for it without a thread.
    target_line: crate::limit::Limit,
    // The DDL of a query's workspace, by stray table.
    workspaces: BTreeMap<String, String>,
    relations: Arc<BTreeMap<String, crate::relation::Relation>>,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    checkpoints: Mutex<Vec<crate::checkpoint::Checkpoint>>,
    append_copier: Mutex<Option<crate::append::Copier>>,
    writes: tokio::sync::mpsc::Sender<Write>,
    parity_writes: tokio::sync::mpsc::Sender<ParityWrite>,
    parity_work: Arc<tokio::sync::Notify>,
    fresh_work: Arc<tokio::sync::Notify>,
    membership_work: tokio::sync::Notify,
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

type Score = [u8; 32];
// Keep the existing wire-independent score for tables addressed by ID: the hash of
// the JSON tuple ([id], member). The part every member shares is written once.
fn holder_scores(id: &str) -> impl FnMut(&str) -> Score {
    let mut json = vec![b'['];
    serde_json::to_writer(&mut json, &[id]).expect("string");
    json.push(b',');
    let shared = json.len();
    move |member| {
        json.truncate(shared);
        serde_json::to_writer(&mut json, member).expect("string");
        json.push(b']');
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &json);
        digest.as_ref().try_into().expect("SHA-256")
    }
}

type Scored = (std::cmp::Reverse<Score>, u64);
// Take the best candidate, one scan per copy still needed. A copy that must open a
// new zone comes from the zones not covered yet, if there are any.
fn select_spares<'a>(
    mut candidates: Vec<Scored>,
    required: usize,
    zones: usize,
    zone: impl Fn(u64) -> &'a str,
    covered: &mut BTreeSet<&'a str>,
    dest: &mut Vec<u64>,
) {
    while dest.len() < required || covered.len() < zones {
        let missing = zones.saturating_sub(covered.len());
        let spread = missing > 0 && required.saturating_sub(dest.len()) <= missing;
        let best = |new_zone: bool| {
            (0..candidates.len())
                .filter(|&i| !new_zone || !covered.contains(zone(candidates[i].1)))
                .min_by(|&a, &b| candidates[a].cmp(&candidates[b]))
        };
        let Some(index) = spread.then(|| best(true)).flatten().or_else(|| best(false)) else {
            break;
        };
        let (_, id) = candidates.swap_remove(index);
        covered.insert(zone(id));
        dest.push(id);
    }
}

impl Node {
    pub async fn start(cfg: Config) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::from_listener(cfg, socket).await
    }
    pub async fn from_listener(cfg: Config, socket: TcpListener) -> Result<Self> {
        Self::launch(cfg, socket, Launch::Start).await
    }
    /// Create a one-node mesh in a data directory without a saved roster.
    pub async fn found(cfg: Config) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::found_from_listener(cfg, socket).await
    }
    /// Found a mesh using an already bound listener.
    pub async fn found_from_listener(cfg: Config, socket: TcpListener) -> Result<Self> {
        Self::launch(cfg, socket, Launch::Found).await
    }
    /// Join a mesh with an empty data dir, the node key at `cfg.node.key` and an operator authorization for that
    /// key (`murmur authorize`).
    pub async fn join(cfg: Config, authorization: &crate::auth::Authorization) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::launch(cfg, socket, Launch::Join(authorization)).await
    }
    async fn launch(mut cfg: Config, socket: TcpListener, mode: Launch<'_>) -> Result<Self> {
        crate::without_access_times();
        cfg.resolve()?;
        let dir = cfg.node.data_dir.clone();
        let key_path = dir.join(&cfg.node.key);
        let tables = cfg.effective_tables();
        let collected = cfg.collected.clone();
        #[cfg(not(test))]
        let append = cfg.append;
        #[cfg(test)]
        let append = crate::append::raw::state(&cfg);
        let trust = crate::auth::Trust::of(&cfg)?;
        let founding = matches!(mode, Launch::Found);
        let (identity, store, mut target, (repair_queue, fresh_queue, repair_reader), checkpoints) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                std::fs::create_dir_all(&dir)?;
                // Before anything there is opened: the version that reads it goes on with it as it is.
                crate::append::refuse_earlier(&dir)?;
                // Only the founder makes its key here; every other node's key is made on its machine before an
                // operator authorizes it (murmur node-key new).
                let identity = Arc::new(if founding {
                    crate::auth::Identity::open_or_create(&key_path)?
                } else {
                    crate::auth::Identity::open(&key_path)?
                });
                let app_path = dir.join("app.db");
                let app = Connection::open(&app_path).map_err(err)?;
                let meta = Connection::open(dir.join("synchronized.db")).map_err(err)?;
                let store = Store::init_at(app_path, meta, app)?;
                let mut target = Target::open_collecting(
                    dir.clone(),
                    &tables,
                    &collected,
                    store.events().clone(),
                )?;
                // Last run by Murmur 0.1 (the whole mesh switched to this version in place): its saved repair view and
                // sweep hold member records of that layout. They are left; the first sweep is a full one, as after a
                // change of the parity rules. Everything else of the data dir is read as it is.
                if store.take_01()? {
                    tracing::warn!("data dir of Murmur 0.1: read in place; its repair view is left, a full sweep follows");
                    target.forget_repair_state()?;
                }
                target.bind_legacy_nodes(&store.roster())?;
                target.open_append(&dir, append)?;
                Connection::open(dir.join("local.db"))
                    .map_err(err)?
                    .execute_batch(
                        "PRAGMA journal_mode=WAL;
                 PRAGMA synchronous=NORMAL;
                 PRAGMA wal_autocheckpoint=0;
                 PRAGMA busy_timeout=5000;",
                    )
                    .map_err(err)?;
                attached(&dir)?;
                let path = dir.join("stray.db");
                let readers = (
                    target.reader(&path)?,
                    target.reader(&path)?,
                    target.reader(&path)?,
                );
                let checkpoints = ["stray.db", "app.db", "local.db", "synchronized.db"]
                    .iter()
                    .map(|file| crate::checkpoint::Checkpoint::start(&dir.join(file)))
                    .collect::<Result<Vec<_>>>()?;
                Ok((identity, store, target, readers, checkpoints))
            })
            .await
            .map_err(err)??;
        let saved = store.roster();
        match mode {
            Launch::Start if saved.peers.is_empty() => {
                return Err(refused(format!(
                    "no mesh in {}: join one with an operator authorization, or found a new mesh explicitly (murmur start --new-mesh / Node::found)",
                    cfg.node.data_dir.display()
                )));
            }
            Launch::Join(_) if !saved.peers.is_empty() => {
                return Err(refused(
                    "this data dir belongs to a mesh already: start it. A key that was a member never joins again: \
                     join with an empty data dir, a new node key and a new authorization",
                ));
            }
            Launch::Found if !saved.peers.is_empty() => {
                return Err(refused("data dir already belongs to a mesh; use start"));
            }
            _ => {}
        }
        let mut identity = identity;
        store.verify.set(cfg.cluster.verify);
        // The operator authorization it joined with (or was given since, `apply_grant`), in its certificate at every
        // start: what the members check (`auth::vouched`).
        if let Some(credential) = store.credential()? {
            identity = Arc::new(identity.with_authorization(&credential)?);
        }
        // From here on (also when it asks the members for a newer list at start) the members it calls must show
        // theirs; a joiner's own identity, made for the join, is guarded below.
        identity.guard(store.clone(), trust.clone());
        let key = identity.key();
        let mut addr = socket.local_addr()?;
        if addr.ip().is_unspecified() {
            let own = cfg
                .cluster
                .seeds
                .iter()
                .find(|s| s.split('.').next() == Some(&cfg.node.id))
                .map(|s| s.as_str())
                .unwrap_or(&cfg.node.id);
            let host = own.rsplit_once(':').map_or(own, |(host, _)| host);
            addr = tokio::net::lookup_host((host, addr.port()))
                .await?
                .next()
                .ok_or_else(|| err("cannot resolve advertised node address"))?;
        }
        let mut peer = crate::Peer {
            id: crate::auth::node_id(&key),
            name: cfg.node.id.clone(),
            zone: cfg.node.zone.clone(),
            addr,
            key,
            role: Default::default(),
            markers: Vec::new(),
        };
        let mut contacted = BTreeSet::new();
        // Removed while it held rows no member has: it starts only to hand them over.
        let mut handing_over = false;
        let seed = match mode {
            Launch::Start => {
                let refreshed = if saved.removed.contains(&peer.key) {
                    Err(refused(REMOVED))
                } else {
                    refresh_roster(&cfg, &peer, &identity, &store).await
                };
                if store.stale() {
                    return Err(refused(OLD_COPY));
                }
                contacted = match refreshed {
                    Err(e) if e.to_string() == REMOVED => match target.not_handed_over()? {
                        0 => return Err(e),
                        n => {
                            tracing::warn!(
                                rows = n,
                                "removed from the mesh; started only to hand over the rows not handed over"
                            );
                            handing_over = true;
                            BTreeSet::new()
                        }
                    },
                    other => other?,
                };
                None
            }
            Launch::Found => {
                let mut r = Roster::default();
                r.register(peer.clone());
                Some((r, None))
            }
            Launch::Join(authorization) => {
                // The joiner's config pins the operator keys too: it trusts the members the grant names only
                // because an operator signed them. Expiry is for the members to judge, by their clocks.
                let grant = authorization.grant_for(&trust, &peer.key, &peer.name)?;
                if grant.via.is_empty() {
                    return Err(refused(
                        "the join authorization names no member to join through",
                    ));
                }
                // Its record asks for the role and markers the operator signed, and the leader admits no other.
                peer.role = grant.role;
                peer.markers = grant.markers.clone();
                // Its certificate carries the authorization: members accept the handshake of an authorized key.
                let joining = identity.with_authorization(authorization)?;
                let request: JoinRequest = (
                    peer.clone(),
                    identity.public_key().to_vec(),
                    identity.sign(&peer)?,
                    authorization.clone(),
                );
                // An election in progress (no leader known, or a member unreachable a moment): try again for a
                // while instead of failing the join, which an operator would then retry by hand. Each try goes to
                // the next member the grant names. One deadline for all of them, well within the time the leader
                // answers a repeated join.
                let deadline = Instant::now() + JOIN_PATIENCE;
                let mut tries = 0usize;
                // A refusal may be one member's own (it does not pin the operator key yet, or lags behind on the
                // member list): final only once every member the grant names refused.
                let mut refused_by = BTreeSet::new();
                let (r, index) = loop {
                    let at = tries % grant.via.len();
                    let contact = &grant.via[at];
                    tries += 1;
                    let attempt = async {
                        let addr = tokio::net::lookup_host(contact.addr.as_str())
                            .await
                            .map_err(|e| not_connected(format!("{}: {e}", contact.addr)))?
                            .next()
                            .ok_or_else(|| {
                                not_connected(format!("{}: no address", contact.addr))
                            })?;
                        let member = crate::Peer {
                            zone: String::new(),
                            id: crate::auth::node_id(&contact.key),
                            name: contact.addr.clone(),
                            addr,
                            key: contact.key.clone(),
                            role: Default::default(),
                            markers: Vec::new(),
                        };
                        Link::new(&member, &joining)?
                            .call_as_guest::<_, (Roster, u64)>("join", &request)
                            .await
                    };
                    match tokio::time::timeout_at(deadline.into(), attempt).await {
                        Err(_) => {
                            return Err(crate::timed_out(
                                "no leader took the join in time; its outcome is unknown, try the same authorization again",
                            ));
                        }
                        Ok(Err(e)) if join_retryable(&e) => {
                            if Instant::now() >= deadline {
                                return Err(crate::timed_out(format!(
                                    "no leader took the join in time ({e}); its outcome is unknown, try the same authorization again"
                                )));
                            }
                            tracing::warn!(error=%e, via=%contact.addr, "join not taken yet; trying again");
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        }
                        Ok(Err(e)) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                            refused_by.insert(at);
                            if refused_by.len() == grant.via.len() {
                                return Err(e);
                            }
                            tracing::warn!(error=%e, via=%contact.addr, "join refused by this member; trying the next");
                        }
                        Ok(result) => break result?,
                    }
                };
                tracing::info!(node=%peer.name, "joined mesh");
                target.reset_handover(0)?;
                store.set_credential(authorization)?;
                identity = Arc::new(joining);
                Some((r, Some(index)))
            }
        };
        if let Some((roster, through)) = seed {
            let seeded = store.clone();
            tokio::task::spawn_blocking(move || seeded.seed(roster, through))
                .await
                .map_err(err)??;
        }
        let run = store.clone();
        tokio::task::spawn_blocking(move || run.mark())
            .await
            .map_err(err)??;
        let roster = store.roster();
        if !handing_over
            && !roster.peers.get(&peer.id).is_some_and(|member| {
                member.key == peer.key && member.name == peer.name && member.addr == peer.addr
            })
        {
            return Err(err(
                "local identity or address differs from admitted member",
            ));
        }
        let bootstrap = roster.peers.len() == 1;
        let saved_view = target
            .repair_view()?
            .map(|bytes| decode_repair::<RepairView>(&bytes))
            .transpose()?;
        let pending = target
            .pending_sweep()?
            .map(|bytes| decode_repair::<RepairSweep>(&bytes))
            .transpose()?;
        let seed = pending
            .as_ref()
            .map(|(s, _)| &s.view)
            .or(saved_view.as_ref().map(|(v, _)| v));
        // A joiner's identity, made for the join: guarded too (the others were above; set once, the same).
        identity.guard(store.clone(), trust.clone());
        let tls = tokio_rustls::TlsAcceptor::from(identity.server(store.clone(), trust.clone())?);
        let seen: SeenMap = Arc::new(Mutex::new(crate::mesh::Contacts {
            peers: roster
                .peers
                .keys()
                // A live, authenticated reply is newer than the saved repair view.
                .filter(|id| {
                    contacted.contains(id) || seed.is_none_or(|view| view.live.contains(id))
                })
                .map(|&id| (id, crate::mesh::Contact::Seen(Instant::now())))
                .collect(),
            ..Default::default()
        }));
        let links = Links {
            store: store.clone(),
            identity,
            cache: Default::default(),
            seen,
            rpc_count: Default::default(),
            #[cfg(test)]
            stream_opens: Default::default(),
        };
        let settings = openraft::Config {
            cluster_name: "murmur".into(),
            // OpenRaft wraps the heartbeat round trip in this same timeout.
            heartbeat_interval: 650,
            election_timeout_min: ELECTION_MIN_MS,
            election_timeout_max: ELECTION_MAX_MS,
            // A voter asks first whether it could win (Pre-Vote) and raises its term only then: one that is cut off
            // on its own does not count up terms, and on its return the leader stays, instead of stepping down for
            // a term nobody can win in (with two voters, the one with the shorter log; seen in split tests).
            enable_pre_vote: Some(true),
            ..Default::default()
        }
        .validate()
        .map_err(err)?;
        let (stop, mut rx) = watch::channel(false);
        store.wait_for_writers_until_stop(&rx)?;
        let raft = Group::new(
            peer.id,
            Arc::new(settings),
            links.clone(),
            store.clone(),
            store,
        )
        .await
        .map_err(err)?;
        target.draining = handing_over || roster.is_retired(peer.id);
        let relations = target.tables.clone();
        let workspaces = target.workspaces()?;
        let queries = cfg
            .node
            .queries
            .map_or_else(crate::limit::default_queries, |n| n.get().into());
        let append_store = target.append_store().cloned();
        let append_copier = match &append_store {
            Some(store) => Some(crate::append::Copier::start(store)?),
            None => None,
        };
        let target = Arc::new(Mutex::new(target));
        let (writes, mut queued) = tokio::sync::mpsc::channel::<Write>(256);
        let (parity_writes, mut replicas) = tokio::sync::mpsc::channel::<ParityWrite>(32);
        let fresh_work = Arc::new(tokio::sync::Notify::new());
        let committed = fresh_work.clone();
        let parity_work = Arc::new(tokio::sync::Notify::new());
        let repair_committed = parity_work.clone();
        let writer_target = target.clone();
        let writer_store = links.store.clone();
        let mut writer_stop = stop.subscribe();
        let runtime = tokio::runtime::Handle::current();
        let mut tend = append_store.is_some().then(Instant::now);
        let writer = std::thread::Builder::new()
            .name("stray-writer".into())
            .spawn(move || {
                let mut last_replica = Instant::now();
                // Whether the last foreground batch held more than one write: others are writing at the same time.
                let mut concurrent = false;
                // When deleted rows are due to leave their tables (`Target::collect`).
                let mut collect: Option<Instant> = None;
                loop {
                    let mut first = Vec::new();
                    let next = runtime.block_on(async {
                        tokio::select! {
                            biased;
                            _ = writer_stop.changed() => None,
                            n = queued.recv_many(&mut first, 256) => {
                                if n == 0 { return None }
                                Some((last_replica.elapsed() >= Duration::from_millis(4))
                                    .then(|| replicas.try_recv().ok()).flatten())
                            }
                            job = replicas.recv() => {
                                job.map(Some)
                            }
                            () = async {
                                match collect.into_iter().chain(tend).min() {
                                    Some(due) => tokio::time::sleep_until(due.into()).await,
                                    None => std::future::pending().await,
                                }
                            } => Some(None),
                        }
                    });
                    let Some(replica) = next else { break };
                    // While several write at once, a short wait for what else is on its way: one commit for all of
                    // it. A commit is quick (no fsync in WAL mode), so without the wait each held a row or two, every
                    // one rewriting a page of each B-tree it touches: twice the bytes per row and a sixth of the CPU in
                    // commits. A lone writer, one row after the other, never waits.
                    if concurrent && !first.is_empty() && first.len() < 256 {
                        std::thread::sleep(GROUP_WAIT);
                    }
                    if replica.is_some() {
                        last_replica = Instant::now();
                    }
                    {
                        let mut target = writer_target.lock().unwrap();
                        target.single_member = writer_store.roster().peers.len() == 1;
                        // Include arrivals while the writer was acquiring the lock.
                        while first.len() < 256 {
                            let Ok(write) = queued.try_recv() else { break };
                            first.push(write);
                        }
                        if !first.is_empty() {
                            concurrent = first.len() > 1;
                            target.foreground_batch(first, || queued.try_recv().ok());
                            if !target.single_member {
                                committed.notify_one();
                            }
                        }
                        if let Some(job) = replica {
                            let mut merges = Vec::new();
                            let mut repair_pending = false;
                            for job in std::iter::once(job)
                                .chain(std::iter::from_fn(|| replicas.try_recv().ok()))
                                .take(32)
                            {
                                match job {
                                    ParityWrite::Merge(rows) => {
                                        repair_pending |= rows.iter().any(|w| w.parity);
                                        merges.extend(rows);
                                    }
                                    ParityWrite::Maintenance(work) => {
                                        if !merges.is_empty() {
                                            target.write_batch(std::mem::take(&mut merges));
                                        }
                                        work(&mut target);
                                    }
                                }
                                if merges.len() >= 256 || !queued.is_empty() {
                                    break;
                                }
                            }
                            if !merges.is_empty() {
                                target.write_batch(merges);
                            }
                            // The request can be cancelled after submission. Only the writer
                            // is guaranteed to outlive the commit and wake its durable work.
                            if repair_pending {
                                repair_committed.notify_one();
                            }
                        }
                        if target.collect_due().is_some_and(|due| due <= Instant::now())
                            && let Err(e) = target.collect()
                        {
                            tracing::error!(%e, "deleted rows stay in their tables until the next start");
                        }
                        collect = target.collect_due();
                        // What `append.db` needs besides (`Target::tend`), a step at a time: the writes go first.
                        let now = Instant::now();
                        if tend.is_some_and(|due| due <= now) {
                            let more = target.tend();
                            if target.moved() && !target.single_member {
                                committed.notify_one();
                                repair_committed.notify_one();
                            }
                            let pause = if more {
                                now.elapsed().max(TEND_PAUSE)
                            } else {
                                TEND_EVERY
                            };
                            tend = Some(Instant::now() + pause);
                        }
                    }
                }
                if let Err(e) = writer_target.lock().unwrap().flush_append() {
                    tracing::warn!(%e, "copies noted since are checked again");
                }
                // None left lying for a version that may not know of them.
                if let Err(e) = writer_target.lock().unwrap().collect() {
                    tracing::error!(%e, "deleted rows stay in their tables until the next start");
                }
            })?;
        let n = Self(Arc::new(Inner {
            writer: Mutex::new(Some(writer)),
            relations,
            query_readers: Arc::new(crate::query::Readers::new(
                cfg.node.data_dir.join("stray.db"),
                queries,
                append_store,
            )),
            append_copier: Mutex::new(append_copier),
            asking: crate::limit::Limit::new(queries),
            lookups: crate::limit::Limit::new(2),
            target_line: crate::limit::Limit::new(2),
            workspaces,
            cfg,
            peer,
            bootstrap,
            sql_queue: Default::default(),
            sql_work: Default::default(),
            slow_local_write: Default::default(),
            membership_lock: Default::default(),
            repair_offers: Default::default(),
            copy_count: Default::default(),
            handoff_complete: Default::default(),
            draining: Default::default(),
            fault: Default::default(),
            read_running: Mutex::new(false),
            read_finished: tokio::sync::watch::Sender::new(0),
            shunned: Default::default(),
            read_started: Default::default(),
            read_done: Mutex::new((0, Ok(0))),
            removed: Default::default(),
            handing_over: Default::default(),
            handover_peers: Default::default(),
            departing: Default::default(),
            links,
            raft,
            target,
            repair_reader: Mutex::new(repair_reader),
            checkpoints: Mutex::new(checkpoints),
            writes,
            parity_writes,
            parity_work,
            fresh_work,
            membership_work: Default::default(),
            stop,
            tasks: Mutex::new(vec![]),
        }));
        // Snapshot and file requests can exceed tonic's default 4 MiB limit.
        let service = MeshServer::new(n.clone()).max_decoding_message_size(u32::MAX as usize);
        let store = n.0.links.store.clone();
        let stamp = tower::layer::layer_fn(move |service| rpc::Stamped {
            store: store.clone(),
            service,
        });
        let server = tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .http2_keepalive_interval(Some(Duration::from_secs(10)))
                .http2_keepalive_timeout(Some(Duration::from_secs(5)))
                .max_concurrent_streams(1024)
                .concurrency_limit_per_connection(1024)
                .initial_connection_window_size(Some(4 * 1024 * 1024))
                .initial_stream_window_size(Some(1024 * 1024))
                .tcp_nodelay(true)
                .layer(stamp)
                .add_service(service)
                .serve_with_incoming_shutdown(incoming(socket, tls), async move {
                    let _ = rx.changed().await;
                })
                .await
            {
                tracing::error!(%e, "mesh server stopped")
            }
        });
        let bg = n.clone();
        let sql = tokio::spawn(async move { bg.commit_sql_groups().await });
        let bg = n.clone();
        let heart = tokio::spawn(async move { bg.heartbeat().await });
        let bg = n.clone();
        let maintenance = tokio::spawn(async move { bg.maintain(saved_view, pending).await });
        let bg = n.clone();
        let parity = tokio::spawn(async move { bg.apply_parity(repair_queue, Lane::Repair).await });
        let bg = n.clone();
        let fresh = tokio::spawn(async move { bg.apply_parity(fresh_queue, Lane::Fresh).await });
        let bg = n.clone();
        let detect = tokio::spawn(async move { bg.detect().await });
        n.0.tasks
            .lock()
            .unwrap()
            .extend([server, heart, maintenance, parity, fresh, sql, detect]);
        if matches!(mode, Launch::Join(_)) {
            // It learns the leader from its first append, over a connection that needs a full handshake (a few
            // milliseconds with ML-DSA-87 certificates): a joined node is returned knowing its leader, as one
            // started is, unless an election takes longer.
            let _ = timeout(Duration::from_millis(ELECTION_MAX_MS), async {
                while n.leader().is_none() {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
        }
        if handing_over {
            n.removed_from_mesh().await;
        } else if matches!(mode, Launch::Start) && !bootstrap {
            let confirmed = timeout(Duration::from_secs(10), async {
                loop {
                    if n.0.links.store.stale() {
                        return Err(refused(OLD_COPY));
                    }
                    if let Some(leader) = n.leader() {
                        let check = if leader == n.id() {
                            n.confirm_member(n.id()).await
                        } else {
                            n.0.links.get(leader)?.call("confirm_member", &()).await
                        };
                        if let Ok(member) = check {
                            return if member {
                                Ok(())
                            } else {
                                Err(refused(REMOVED))
                            };
                        }
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                Err(not_connected(
                    "cannot confirm membership with the mesh leader",
                ))
            });
            if let Err(error) = confirmed {
                n.stop().await?;
                return Err(error);
            }
        }
        n.log_tables();
        Ok(n)
    }

    async fn with_target<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Target) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let target = self.0.target.clone();
        let line = &self.0.target_line;
        line.run(move || f(&mut target.lock().unwrap())).await
    }

    /// Receive committed row arrivals and removals on this node. On
    /// broadcast::error::RecvError::Lagged, re-query the table to recover missed changes.
    pub fn subscribe(&self, table: &str) -> crate::RowEvents {
        self.0.links.store.subscribe(table)
    }
    pub fn id(&self) -> u64 {
        self.0.peer.id
    }
    /// This node as a joiner may join through it: its address and key id (for `Grant::via`).
    pub fn contact(&self) -> crate::auth::Contact {
        crate::auth::Contact {
            addr: self.0.peer.addr.to_string(),
            key: self.0.peer.key.clone(),
        }
    }
    pub fn connection(&self) -> Result<Connection> {
        sync_io(|| {
            let db = attached(&self.0.cfg.node.data_dir)?;
            self.0.query_readers.attach(&db)?;
            #[cfg(test)]
            self.0.query_readers.attach_all(&db)?;
            Ok(db)
        })
    }
    /// Retired from the mesh (a leave under way): its synced copy no longer follows, so its reads are stale.
    /// A linearizable read point, on any member, without a log entry. Once it returns, every write confirmed
    /// anywhere before it was called is applied here, so a read on this node that follows sees it. The leader
    /// confirms its office with a majority (Raft ReadIndex) and names its commit index; this node waits until it has
    /// applied that index. Fails like a write when no majority answers the leader (`TimedOut`, after 4 s) or no
    /// leader is reachable within 5 s of the call, a change of leader included (`NotConnected`), and with
    /// `NotConnected` when this node cannot catch up within 5 s after that. Callers that arrive while a round runs
    /// share the next one; waiting for it counts against the caller's own 5 s.
    pub async fn read_barrier(&self) -> Result<()> {
        self.read_point().await.map(|_| ())
    }
    pub(super) async fn read_point(&self) -> Result<u64> {
        // One deadline for this caller, its wait for a round that is already out included.
        let deadline = Instant::now() + Duration::from_millis(ELECTION_MAX_MS + 1000);
        let index = tokio::time::timeout_at(deadline.into(), self.shared_read_index())
            .await
            .unwrap_or_else(|_| {
                Err(not_connected(format!(
                    "no read point within 5 s: {}",
                    self.read_wait_reason()
                )))
            })?;
        // Outside the round: a slow apply on this node holds up no other caller's round.
        self.0
            .links
            .store
            .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
            .await
            .map_err(|e| {
                not_connected(format!(
                    "this node is applying behind: read point {index}, applied {} ({e})",
                    self.0.links.store.applied_index()
                ))
            })?;
        Ok(index)
    }
    // The read index of a round that began after this call, shared by the callers that wait for it.
    async fn shared_read_index(&self) -> Result<u64> {
        use std::sync::atomic::Ordering::SeqCst;
        let mut finished = self.0.read_finished.subscribe();
        // A round that began before this call may have taken its index before a write this caller saw confirmed:
        // only a round that begins after it counts. The round runs in a task of its own: a caller that gives up
        // (its own 5 s) does not cancel it for the others. Otherwise, after a slow round, every next round would be
        // run by the waiter with the least time left, cancelled at its deadline, and none would ever finish.
        let wanted = {
            let mut running = self.0.read_running.lock().unwrap();
            let next = self.0.read_started.load(SeqCst) + 1;
            if !*running {
                self.start_read_round(&mut running);
            }
            next
        };
        loop {
            {
                let (round, result) = &*self.0.read_done.lock().unwrap();
                if *round >= wanted {
                    return result
                        .clone()
                        .map_err(|(kind, text)| std::io::Error::new(kind, text));
                }
            }
            {
                // The round that was running when this call came has ended: the next one is this caller's.
                let mut running = self.0.read_running.lock().unwrap();
                if !*running {
                    self.start_read_round(&mut running);
                }
            }
            if finished.changed().await.is_err() {
                return Err(not_connected("node stopped"));
            }
        }
    }
    fn start_read_round(&self, running: &mut bool) {
        use std::sync::atomic::Ordering::SeqCst;
        *running = true;
        let round = self.0.read_started.fetch_add(1, SeqCst) + 1;
        let node = self.clone();
        tokio::spawn(async move {
            let result = node.read_round().await;
            *node.0.read_done.lock().unwrap() =
                (round, result.map_err(|e| (e.kind(), e.to_string())));
            *node.0.read_running.lock().unwrap() = false;
            node.0.read_finished.send_replace(round);
        });
    }
    // Why no read point came in time, for the error a caller gets: no leader, an unreachable one, or a slow one.
    fn read_wait_reason(&self) -> String {
        match self.leader() {
            None => "no leader is known (an election is under way)".into(),
            Some(l) if l == self.id() => {
                "this node leads, but no majority confirmed it in time".into()
            }
            Some(l) if self.suspects().contains(&l) => {
                format!("the leader {l:x} is held unreachable")
            }
            Some(l) => format!("the leader {l:x} gave no read point in time"),
        }
    }
    async fn read_round(&self) -> Result<u64> {
        let deadline = Instant::now() + Duration::from_millis(ELECTION_MAX_MS + 1000);
        loop {
            let leader = self.leader();
            let index = match leader {
                Some(id) if id == self.id() => self.leader_read_index().await,
                // The detector holds it unreachable: not asked, the next leader is waited for.
                Some(id) if self.shunned(id) => {
                    Err(retry_write("the leader is suspected unreachable"))
                }
                Some(id) => {
                    let ask = async {
                        self.0
                            .links
                            .get(id)?
                            .call::<_, u64>("read_index", &())
                            .await
                    };
                    tokio::select! {
                        answer = ask => answer,
                        // A leader that went silent is not waited for once another one leads, or once the detector
                        // holds it unreachable. A read index has no effect: asking again is safe.
                        _ = self.led_by_other_than(Some(id)) => Err(retry_write("leader changed")),
                        _ = self.suspected(id) => Err(retry_write("the leader is suspected unreachable")),
                        _ = tokio::time::sleep_until(deadline.into()) => {
                            Err(not_connected("the leader gave no read point within 5 s"))
                        }
                    }
                }
                None => Err(retry_write("leader election in progress")),
            };
            match index {
                Ok(index) => return Ok(index),
                // A leader that has gone, or steps down: the next one is asked, until the deadline.
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::NotConnected
                            | std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::BrokenPipe
                    ) =>
                {
                    if Instant::now() >= deadline {
                        return Err(not_connected(format!("no leader gives a read point: {e}")));
                    }
                    sleep(Duration::from_millis(100)).await;
                }
                // TimedOut is the leader's own answer: no majority answers it.
                Err(e) => return Err(e),
            }
        }
    }
    // Resolves once the detector holds `id` unreachable.
    async fn suspected(&self, id: u64) {
        while !self.shunned(id) {
            sleep(Duration::from_millis(100)).await;
        }
    }
    /// Whether to send nothing to `leader` for now: the detector holds it unreachable, or did since its last answer
    /// (within 15 s, the life of a verdict). A routing hint like suspicion: sending nothing is always safe.
    fn shunned(&self, leader: u64) -> bool {
        let now = Instant::now();
        let mut shunned = self.0.shunned.lock().unwrap();
        if self.suspects().contains(&leader) {
            *shunned = Some((leader, now));
            return true;
        }
        let Some((id, at)) = *shunned else {
            return false;
        };
        let answered = self.0.links.seen.lock().unwrap().answered.get(&id).copied();
        if id != leader
            || answered.is_some_and(|a| a > at)
            || now.duration_since(at) > Duration::from_secs(15)
        {
            *shunned = None;
            return false;
        }
        true
    }
    // Resolves once the leader this node knows is a known one other than `leader`.
    async fn led_by_other_than(&self, leader: Option<u64>) {
        let mut rx = self.0.raft.metrics();
        loop {
            let now = rx.borrow_watched().current_leader;
            if now.is_some() && now != leader {
                return;
            }
            if rx.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
    // A read index for a member that asks this node as its leader. Once this node no longer leads, the member is
    // sent on at once instead of waiting here for a round that may forward or wait for an election.
    pub(super) async fn read_index_for_member(&self) -> Result<u64> {
        let stepped_down = async {
            let mut rx = self.0.raft.metrics();
            loop {
                if rx.borrow_watched().current_leader != Some(self.id()) {
                    return;
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            index = self.shared_read_index() => index,
            _ = stepped_down => Err(retry_write("forward to leader: no longer the leader")),
        }
    }
    // The leader's commit index, once a majority confirmed that it still leads, and applied here.
    pub(super) async fn leader_read_index(&self) -> Result<u64> {
        use openraft::error::{LinearizableReadError, RaftError};
        tokio::select! {
            read = self.0.raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex) => match read {
                Ok(read) => Ok(read.log_id().index),
                Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(f))) => {
                    Err(retry_write(format!("forward to leader: {f}")))
                }
                Err(e) => Err(not_connected(e)),
            },
            e = self.lost_majority() => Err(e),
        }
    }
    /// Why this node stopped on its own while it ran; `None` while it runs, and after `stop()`. Once set it stays
    /// set, and its kind is `PermissionDenied`: starting the same data dir again is refused too. The cases: its
    /// data dir turned out to be an older copy (the text is the one start gives), or it was removed from the mesh
    /// and has handed over the rows only it held (the text begins with the one start gives).
    /// While this node, removed from the mesh, still hands over what only it holds: how many rows (deletes
    /// included) are left. Its owner should keep it running meanwhile; `fault` tells when it has ended.
    pub async fn handover_pending(&self) -> Option<u64> {
        if !self
            .0
            .handing_over
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return None;
        }
        self.with_target(|t| t.not_handed_over()).await.ok()
    }
    pub fn fault(&self) -> Option<std::io::Error> {
        self.0.fault.get().map(refused)
    }
    pub fn leaving(&self) -> bool {
        self.0.links.store.roster().is_retired(self.id())
            || self.0.removed.load(std::sync::atomic::Ordering::Relaxed)
    }
    /// See [`SyncProgress`].
    pub fn sync_progress(&self) -> SyncProgress {
        use openraft::Instant as _;
        let metrics = self.0.raft.metrics();
        let m = metrics.borrow_watched();
        let applied = m.last_applied.as_ref().map_or(0, |id| id.index);
        let committed = |id: &Option<_>| {
            id.as_ref()
                .map_or(0, |id: &openraft::type_config::alias::LogIdOf<C>| id.index)
        };
        let leader_committed = committed(&m.cluster_committed).max(committed(&m.local_committed));
        let leader_heard = if m.current_leader == Some(self.id()) {
            m.last_quorum_acked.as_ref().map(|at| at.elapsed())
        } else {
            m.last_leader_contact.as_ref().map(|at| at.elapsed())
        };
        SyncProgress {
            applied,
            leader_committed,
            behind: leader_committed.saturating_sub(applied),
            leader_heard,
        }
    }
    /// Whether this node should take clients now. A node cut off from its leader still has its own data and says lag
    /// 0, but writes and synced reads through it wait and fail: it serves only while it has heard the leader (or, the
    /// leader, a majority) within `STALE_AFTER` and is no more than `SERVING_BEHIND` entries behind what the leader
    /// last said it committed. It serves again on its own once that holds again. For health checks (load balancers,
    /// tunnel rotation).
    pub fn serving(&self) -> Serving {
        let no = |why: String| Serving {
            serving: false,
            stale_reason: Some(why),
        };
        if let Some(fault) = self.fault() {
            return no(fault.to_string());
        }
        if self.0.links.store.stale() {
            return no(OLD_COPY.into());
        }
        if self.0.removed.load(std::sync::atomic::Ordering::Relaxed) {
            return no("removed from the mesh".into());
        }
        if self.leaving() {
            return no("leaving the mesh".into());
        }
        let Some(leader) = self.leader() else {
            return no("no leader known".into());
        };
        let progress = self.sync_progress();
        let alone = leader == self.id() && {
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow_watched();
            m.membership_config
                .membership()
                .voter_ids()
                .all(|id| id == self.id())
        };
        let ms = |d: Duration| d.as_millis();
        match progress.leader_heard {
            _ if alone => {}
            Some(heard) if heard <= STALE_AFTER => {}
            heard if leader == self.id() => {
                return no(match heard {
                    Some(d) => format!(
                        "leader without a majority: none answered for {} ms (at most {} ms)",
                        ms(d),
                        ms(STALE_AFTER)
                    ),
                    None => "leader without a majority: none answered yet".into(),
                });
            }
            heard => {
                return no(match heard {
                    Some(d) => format!(
                        "the leader was last heard {} ms ago (at most {} ms)",
                        ms(d),
                        ms(STALE_AFTER)
                    ),
                    None => "the leader was not heard yet".into(),
                });
            }
        }
        if progress.behind > SERVING_BEHIND {
            return no(format!(
                "{} entries behind what the leader last said it committed (at most {SERVING_BEHIND})",
                progress.behind
            ));
        }
        Serving {
            serving: true,
            stale_reason: None,
        }
    }
    /// The voter seats: every member with its zone, role and seat, and the zones whose loss alone would take the
    /// voters' majority.
    pub fn seat_map(&self) -> SeatMap {
        let members = self.members();
        let weak_zones = weak_zones(members.iter().filter(|m| m.voter).map(|m| m.zone.as_str()));
        SeatMap {
            members,
            weak_zones,
        }
    }
    /// What should keep the mesh from being stopped for an update now, as the leader's member list tells it (after
    /// a read barrier) and this node: empty when nothing does. A member that is retired (a leave or remove that
    /// has not ended); a node removed less than 23 hours ago, which may still hand over its rows unless it is dead
    /// or stopped after its handover; a node that joined less than 5 minutes ago, whose join may be repeated; and
    /// this node, if it is removed and still hands over. Fails when the read barrier fails.
    pub async fn upgrade_blockers(&self) -> Result<Vec<String>> {
        self.read_barrier().await?;
        let roster = self.0.links.store.roster();
        let now = crate::auth::now();
        let mut why = Vec::new();
        for p in roster.peers.values().filter(|p| roster.is_retired(p.id)) {
            why.push(format!(
                "{} (id {}, generation {}) is retired but still a member: finish its leave, or remove it, first",
                p.name,
                p.id,
                roster.generation(p.id)
            ));
        }
        for (id, at) in roster.removals() {
            let age = now as i64 - at;
            if age < crate::stray::MAY_RETURN {
                why.push(format!(
                    "node {id} was removed {} h ago and may still hand over its rows for up to 23 h: wait until its handover_pending is None, or make sure it is dead or stopped",
                    age.max(0) / 3600
                ));
            }
        }
        for id in roster.recent_admissions(now) {
            why.push(format!(
                "node {id} joined less than 5 minutes ago: its join may still be repeated"
            ));
        }
        if let Some(n) = self.handover_pending().await {
            why.push(format!(
                "this node is removed and still hands over {n} rows"
            ));
        }
        Ok(why)
    }
    pub fn leader(&self) -> Option<u64> {
        self.0.raft.metrics().borrow_watched().current_leader
    }
    /// Total outbound mesh RPCs sent by this node since start.
    pub fn outbound_rpc_count(&self) -> u64 {
        self.0.links.rpc_count()
    }
    /// Number of parity and delete record copies sent since start, including retries.
    pub fn outbound_copy_count(&self) -> u64 {
        self.0.copy_count.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn live_ttl(peer_count: usize) -> Duration {
        let batches = peer_count.saturating_sub(1).div_ceil(PING_BATCH) as u64;
        // heartbeat awaits the slowest probe (up to one second) in each batch.
        let cycle_ms = batches.saturating_mul(1000);
        Duration::from_millis(cycle_ms.saturating_mul(2).max(4000))
    }
    pub fn live_members(&self) -> Vec<u64> {
        self.live_in(&self.0.links.store.roster())
    }
    fn live_in(&self, roster: &Roster) -> Vec<u64> {
        let ttl = Self::live_ttl(roster.peers.len());
        let seen = self.0.links.seen.lock().unwrap();
        roster
            .peers
            .keys()
            .copied()
            .filter(|id| *id == self.id() || seen.peers.get(id).is_some_and(|c| c.recent(ttl)))
            .collect()
    }
    /// Registered members, including those currently unreachable.
    pub fn members(&self) -> Vec<Member> {
        let roster = self.0.links.store.roster();
        let ttl = Self::live_ttl(roster.peers.len());
        let voters: BTreeSet<u64> = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        let seen = self.0.links.seen.lock().unwrap();
        roster
            .peers
            .values()
            .map(|p| Member {
                id: p.id,
                generation: roster.generation(p.id),
                retired: roster.is_retired(p.id),
                role: p.role,
                markers: p.markers.clone(),
                voter: voters.contains(&p.id),
                name: p.name.clone(),
                zone: p.zone.clone(),
                live: p.id == self.id()
                    || seen.peers.get(&p.id).is_some_and(|last| last.recent(ttl)),
            })
            .collect()
    }
    fn note_inbound_peer(&self, id: u64) {
        self.0.links.seen.lock().unwrap().touch(id);
    }
    /// Rank holders using the primary address value as the row ID. For distinct
    /// preferred values and row IDs, use [Self::placement_for_row].
    pub fn placement(&self, addr: &str, aliases: &[String]) -> Vec<u64> {
        self.placement_for_row(
            addr,
            aliases,
            addr.split_once('\0').map_or(addr, |(_, id)| id),
        )
    }
    /// Rank holders for an addressed row using its unqualified row ID.
    pub fn placement_for_row(&self, addr: &str, aliases: &[String], id: &str) -> Vec<u64> {
        self.placement_on(
            addr,
            Some(aliases),
            id,
            self.live_members(),
            &self.0.links.store.roster(),
        )
    }
    fn ideal_holders(&self, r: &Record) -> Vec<u64> {
        let roster = self.0.links.store.roster();
        self.ideal_on(r, &roster)
    }
    fn ideal_on(&self, r: &Record, roster: &Roster) -> Vec<u64> {
        self.placement_on(
            &r.addr,
            r.node_aliases(),
            r.id(),
            roster.peers.keys().copied().collect(),
            roster,
        )
    }
    fn placement_on(
        &self,
        addr: &str,
        aliases: Option<&[String]>,
        id: &str,
        mut live: Vec<u64>,
        roster: &Roster,
    ) -> Vec<u64> {
        let Some((table, value)) = addr.split_once('\0') else {
            return Vec::new();
        };
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Vec::new();
        };
        live.retain(|p| !roster.is_retired(*p));
        let Some(rule) = parity else { return live };
        let peers = &roster.peers;
        let homes = aliases
            .into_iter()
            .flat_map(|aliases| {
                std::iter::once(value).chain(
                    aliases
                        .iter()
                        .filter_map(|a| a.split_once('\0').map(|(_, v)| v)),
                )
            })
            .filter_map(|value| roster.resolve(value));
        let required = rule.required_copies(
            roster.placement_members(),
            aliases.map_or(0, |a| a.len() + 1),
        );
        let zones = rule.zones.map_or(1, |n| n.get());
        let zone = |id| peers.get(&id).map_or("", |p| p.zone.as_str());
        let mut covered = BTreeSet::new();
        let mut dest = Vec::new();
        let mut candidates = live;
        // Preferred homes have a fixed order. Hash only when a spare is needed.
        for home in homes {
            if let Some(i) = candidates.iter().position(|&p| p == home) {
                candidates.swap_remove(i);
                dest.push(home);
                covered.insert(zone(home));
            }
        }
        if dest.len() >= required && covered.len() >= zones {
            return dest;
        }
        let mut score = holder_scores(id);
        select_spares(
            candidates
                .into_iter()
                .map(|peer| {
                    let name = peers.get(&peer).map_or("", |p| p.name.as_str());
                    (std::cmp::Reverse(score(name)), peer)
                })
                .collect(),
            required,
            zones,
            zone,
            &mut covered,
            &mut dest,
        );
        dest
    }
    /// Store an immutable row. With parity configured, prefer the named nodes
    /// before filling the remaining copies by row ID. Pass an empty slice for hash placement.
    pub async fn put_stray(&self, table: &str, row: Row, nodes: &[&str]) -> Result<()> {
        self.put_stray_source(table, row, nodes, None).await
    }
    async fn incoming_file(&self) -> Result<(tempfile::TempPath, tokio::fs::File)> {
        let dir = self.0.cfg.node.data_dir.join("blobs");
        tokio::task::spawn_blocking(move || {
            let (file, path) = tempfile::Builder::new()
                .prefix("incoming")
                .tempfile_in(dir)?
                .into_parts();
            Ok((path, tokio::fs::File::from_std(file)))
        })
        .await
        .map_err(err)?
    }
    /// Store a streamed file with the same placement rules as [Self::put_stray].
    pub async fn put_stray_reader(
        &self,
        table: &str,
        row: Row,
        mut reader: impl tokio::io::AsyncRead + Unpin,
        nodes: &[&str],
    ) -> Result<()> {
        let (tmp, mut file) = self.incoming_file().await?;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        let mut buf = vec![0; 64 * 1024];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            digest.update(&buf[..n]);
            file.write_all(&buf[..n]).await?;
        }
        tokio::io::AsyncWriteExt::flush(&mut file).await?;
        self.put_stray_source(
            table,
            row,
            nodes,
            Some((tmp.to_path_buf(), digest.finish().as_ref().to_vec())),
        )
        .await
    }
    async fn put_stray_source(
        &self,
        table: &str,
        mut row: Row,
        nodes: &[&str],
        file: Option<(std::path::PathBuf, Vec<u8>)>,
    ) -> Result<()> {
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Err(err("expected stray table"));
        };
        row.id = format!("{table}\0{}", row.id);
        let roster = self.0.links.store.roster();
        let mut addresses = nodes.iter().map(|name| {
            let id = roster
                .binding_id(name)
                .ok_or_else(|| not_found(format!("unknown placement node {name}")))?;
            Ok(format!("{table}\0\0{id}"))
        });
        let addr = addresses
            .next()
            .transpose()?
            .unwrap_or_else(|| row.id.clone());
        let mut aliases = addresses.collect::<Result<Vec<_>>>()?;
        aliases.retain(|a| a != &addr);
        aliases.sort_unstable();
        aliases.dedup();
        if row.blob.is_some() {
            return Err(err("use put_stray_reader for files"));
        }
        let (path, digest) = file.unzip();
        let record = Record {
            known_holders: None,
            path,
            digest,
            addr,
            has_nodes: !nodes.is_empty(),
            aliases,
            row,
            written: crate::stray::write_time(),
            deleted: None,
        };
        // When the rule covers every member, ranking every node cannot
        // change the first holder: a non-retired writer is itself a holder.
        let members = roster.peers.len();
        if roster.peers.contains_key(&self.id())
            && !roster.is_retired(self.id())
            && (members == 1
                || parity.as_ref().is_none_or(|p| {
                    p.required_copies(members, record.node_aliases().map_or(0, |a| a.len() + 1))
                        >= members
                }))
        {
            return self.first_copy(record).await;
        }
        let mut tried = BTreeSet::new();
        let mut last_err = None;
        for _ in 0..2 {
            let mut candidates = self.record_holders(&record);
            if candidates.contains(&self.id()) {
                return self.first_copy(record).await;
            }
            candidates.retain(|id| !tried.contains(id));
            self.prefer_unsuspected(&mut candidates);
            if candidates.is_empty() {
                break;
            }
            for id in candidates {
                tried.insert(id);
                let result = match self.0.links.get(id) {
                    Ok(link) => link.copy_record::<()>("first_copy", &record).await,
                    Err(e) => Err(e),
                };
                match result {
                    Ok(()) => return Ok(()),
                    Err(e) if is_transport_error(&e) => {
                        self.0.links.evict(id);
                        last_err = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Err(last_err.unwrap_or_else(|| not_connected("no valid holder")))
    }
    pub async fn delete_stray(&self, table: &str, id: &str) -> Result<()> {
        self.delete_stray_on(table, id, &[]).await
    }
    /// Delete a stray row, checking `self` and `hint_nodes` (e.g. known home holders)
    /// before any broader search, and replicating the tombstone only to the row's holders.
    pub async fn delete_stray_on(&self, table: &str, id: &str, hint_nodes: &[u64]) -> Result<()> {
        self.delete_stray_many(table, &[id], hint_nodes)
            .await
            .pop()
            .unwrap()
    }

    /// Delete immutable rows in batches, returning one result per ID in input order.
    pub async fn delete_stray_many(
        &self,
        table: &str,
        ids: &[&str],
        hint_nodes: &[u64],
    ) -> Vec<Result<()>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return ids
                .iter()
                .map(|_| Err(err("expected stray table")))
                .collect();
        }
        let roster = self.0.links.store.roster();
        let hints: Vec<_> = hint_nodes
            .iter()
            .filter_map(|&id| roster.resolve_id(id))
            .collect();
        let mut results = Vec::with_capacity(ids.len());
        for page in ids.chunks(REPAIR_BATCH_SIZE) {
            let keys: Vec<_> = page.iter().map(|id| format!("{table}\0{id}")).collect();
            let local = self
                .with_target(move |t| {
                    Ok(keys
                        .into_iter()
                        .map(|key| {
                            let row = t.lookup(&key);
                            (key, row)
                        })
                        .collect::<Vec<_>>())
                })
                .await;
            let local = match local {
                Ok(rows) => rows,
                Err(e) => {
                    results.extend(page.iter().map(|_| Err(err(&e))));
                    continue;
                }
            };
            let hints = &hints;
            let mut found = futures_util::stream::iter(local.into_iter().enumerate().map(
                |(i, (key, row))| async move {
                    let copies = match row {
                        Ok(Some(row)) => Ok((row, vec![self.id()])),
                        Ok(None) => self.remote_delete_source(&key, hints).await,
                        Err(e) => Err(e),
                    };
                    (i, copies)
                },
            ))
            .buffer_unordered(POINT_PROBES);
            let start = results.len();
            results.extend(page.iter().map(|_| Ok(())));
            let mut tombs = Vec::new();
            while let Some((i, source)) = found.next().await {
                match source {
                    Ok((mut row, mut dest)) => {
                        row.path = None;
                        row.row.value.clear();
                        row.deleted = Some(crate::stray::now());
                        dest.extend(self.record_holders(&row));
                        dest.sort_unstable();
                        dest.dedup();
                        tombs.push((start + i, row, dest));
                    }
                    Err(e) => results[start + i] = Err(e),
                }
            }
            let copies: Vec<_> = tombs
                .iter()
                .map(|(_, row, dest)| (row, dest.as_slice()))
                .collect();
            let remote = self.copy_batch(&copies).await;
            let mut local = Vec::new();
            let mut indices = Vec::new();
            let mut repair = Vec::new();
            for ((i, row, dest), ack) in tombs.into_iter().zip(remote) {
                // A holder that knows newer members: another node may hold the row by now.
                if ack.is_err()
                    || self.0.links.store.newer_than(roster.version()).is_some()
                    || self.ideal_holders(&row).iter().any(|id| !dest.contains(id))
                {
                    repair.push(async move { (i, self.first_copy(row).await) });
                } else if dest.contains(&self.id()) {
                    indices.push(i);
                    local.push(row);
                }
            }
            if !local.is_empty() {
                match self.merge_batch(local).await {
                    Ok(acks) => {
                        for (i, ack) in indices.into_iter().zip(acks) {
                            results[i] = ack.map(|_| ());
                        }
                    }
                    Err(e) => {
                        for i in indices {
                            results[i] = Err(err(&e));
                        }
                    }
                }
            }
            for (i, result) in join_all(repair).await {
                results[i] = result;
            }
        }
        results
    }
    /// Release this node's copy of an immutable stray ID, including future repairs.
    pub fn forget_local(&self, table: &str, id: &str) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        sync_io(|| {
            self.0
                .target
                .lock()
                .unwrap()
                .discard(&format!("{table}\0{id}"), None, true)
        })
    }
    /// Of these ids of a stray table, those this node knows to be deleted, wherever its rows lie
    /// (`Config::append_store`). One it does not name may still be deleted elsewhere: the holders of a row know that,
    /// not every node.
    pub fn deleted_here(&self, table: &str, ids: &[String]) -> Result<Vec<String>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        sync_io(|| {
            let mut deleted = Vec::new();
            for part in ids.chunks(1000) {
                let part: Vec<String> = part.iter().map(|id| format!("{table}\0{id}")).collect();
                let found = self.0.query_readers.deleted_ids(&part)?;
                deleted.extend(found.iter().map(|id| id[table.len() + 1..].to_owned()));
            }
            Ok(deleted)
        })
    }
    /// What `AppendStore::Back` does at a start (`Config::append_store`), while the node runs: once this returns, new
    /// rows go to `stray.db`, and those in `append.db` follow a few at a time. No deletion of the table expires until
    /// all are there; then the data dir loses its mark (`append_store_holds`), and the next start removes the file. It
    /// holds for this run: start the node with `Back` or `Off` from then on. Again, or without `append.db`, it changes
    /// nothing.
    pub fn append_store_back(&self) -> Result<()> {
        sync_io(|| {
            self.0.target.lock().unwrap().append_back();
            Ok(())
        })
    }
    /// What `append.db` of this node holds. None: it has none, or all of it is in `stray.db` again. Cheap: from memory,
    /// and the size of the file.
    pub fn append_state(&self) -> Option<crate::AppendState> {
        self.0.query_readers.append_state()
    }
    async fn heartbeat(&self) {
        let mut timer = tokio::time::interval(HEARTBEAT_TICK);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cursor = 0;
        loop {
            timer.tick().await;
            let started = tokio::time::Instant::now();
            let roster = self.0.links.store.roster();
            let peers: Vec<_> = roster
                .peers
                .keys()
                .copied()
                .filter(|p| *p != self.id())
                .collect();
            let ttl = Self::live_ttl(roster.peers.len());
            let (batch, paced) = {
                let seen = self.0.links.seen.lock().unwrap();
                // When a healthy roster ages together, four probes every
                // half second bursts above the steady follower RPC budget.
                // Start earlier and spread complete refreshes over the TTL.
                // Discovery and recovery still use the fast tick.
                let paced = peers.len() > 2 * PING_BATCH
                    && peers
                        .iter()
                        .all(|p| seen.peers.get(p).is_some_and(|c| c.recent(ttl)));
                let fresh = if paced {
                    ttl.saturating_sub(
                        REFRESH_BATCH_INTERVAL * peers.len().div_ceil(PING_BATCH) as u32
                            + HEARTBEAT_TICK,
                    )
                } else {
                    ttl / 2
                };
                let batch = peers
                    .iter()
                    .cycle()
                    .skip(cursor)
                    .take(peers.len())
                    .filter(|p| seen.peers.get(p).is_none_or(|t| !t.recent(fresh)))
                    .take(PING_BATCH)
                    .copied()
                    .collect::<Vec<_>>();
                (batch, paced)
            };
            if let Some(last) = batch.last() {
                cursor = (peers.iter().position(|p| p == last).unwrap() + 1) % peers.len();
                if paced {
                    timer.reset_at(started + REFRESH_BATCH_INTERVAL);
                }
            }
            join_all(batch.into_iter().map(|id| async move {
                if timeout(Duration::from_secs(1), async {
                    self.0.links.get(id)?.call::<_, ()>("ping", &()).await
                })
                .await
                .is_err()
                {
                    self.0.links.evict(id);
                }
            }))
            .await;
        }
    }
    async fn maintain(
        &self,
        saved: Option<(RepairView, Grace)>,
        mut pending: Option<(RepairSweep, Grace)>,
    ) {
        let rules: Vec<_> = self
            .0
            .cfg
            .tables
            .iter()
            .filter_map(|(name, t)| match t {
                crate::Table::Stray { parity, .. } => Some((name, parity)),
                _ => None,
            })
            .collect();
        let rules = crate::codec::to_vec(&rules).expect("serializable parity rules");
        let mut previous_leader = None;
        let (mut previous, mut repaired, mut last_full, mut grace) =
            match saved.filter(|(v, _)| v.rules == rules) {
                Some((v, g)) => (Some(Arc::new(v.roster)), v.live, v.last_full, g),
                // Legacy stores with no completed view may have lost the old
                // hourly marker. Treat the first sweep as due.
                None => (None, Vec::new(), 0, Grace::new()),
            };
        // An hourly sweep cut short under an earlier version: what it queued stays queued, and the check of every row
        // is still due.
        if let Some((sweep, _)) = &mut pending
            && std::mem::take(&mut sweep.full)
        {
            sweep.view.last_full = last_full;
        }
        let mut audit: Option<audit::Audit> = None;
        let mut last_expire = Instant::now();
        let mut marked = Instant::now();
        let mut behind = (Instant::now(), 0);
        loop {
            if self.0.bootstrap && matches!(self.0.raft.is_initialized().await, Ok(false)) {
                let _ = self
                    .0
                    .raft
                    .initialize(BTreeMap::from([(
                        self.id(),
                        BasicNode::new(self.0.peer.addr.to_string()),
                    )]))
                    .await;
            }
            #[cfg(test)]
            let stops = !rpc::STAYS_UP.lock().unwrap().contains(&self.id());
            #[cfg(not(test))]
            let stops = true;
            if stops && self.0.links.store.stale() {
                let _ = self.0.fault.set(OLD_COPY.into());
                // Nothing leaves or enters already. Not from here: stopping waits for this task.
                let node = self.clone();
                tokio::spawn(async move { node.stop().await });
                return;
            }
            let count_up = marked.elapsed() >= MARK_INTERVAL;
            let store = self.0.links.store.clone();
            // Each on its own: a failed mark of this run does not keep the others' marks unsaved, and is tried
            // again at the next tick, not only after the next interval.
            let saved = tokio::task::spawn_blocking(move || {
                let own = if count_up { store.mark() } else { Ok(()) };
                (own, store.save_peer_marks())
            })
            .await;
            if let Ok((own, peers)) = saved {
                match own {
                    Ok(()) if count_up => marked = Instant::now(),
                    Ok(()) => {}
                    Err(e) => tracing::warn!(%e, "run not marked"),
                }
                if let Err(e) = peers {
                    tracing::warn!(%e, "marks of other members not saved");
                }
            }
            self.refresh_members(&mut behind).await;
            // Or the log told it, if it still reached this node.
            let roster = self.0.links.store.roster();
            if !roster.peers.contains_key(&self.id()) && roster.removed.contains(&self.0.peer.key) {
                self.removed_from_mesh().await;
            }
            let leader = self.leader();
            if leader != previous_leader {
                tracing::info!(?leader, "leader changed");
                previous_leader = leader;
            }
            if leader == Some(self.id())
                && let Ok(Err(e)) | Err(e) =
                    timeout(Duration::from_secs(3), self.update_membership())
                        .await
                        .map_err(timed_out)
            {
                tracing::debug!(%e, "membership pending");
            }
            let roster = self.0.links.store.roster();
            let roster_changed = previous.as_ref().is_none_or(|old| {
                !Arc::ptr_eq(old, &roster)
                    && !old
                        .peers
                        .keys()
                        .map(|&p| (p, old.resolve_id(p)))
                        .eq(roster.peers.keys().map(|&p| (p, roster.resolve_id(p))))
            });
            let live = self.live_members();
            let mut changed = std::mem::take(&mut self.0.links.seen.lock().unwrap().changed);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            changed.extend(
                grace
                    .iter()
                    .filter(|(_, (until, _))| *until <= now)
                    .map(|(id, _)| *id),
            );
            if pending.is_some() || roster_changed || live != repaired || !changed.is_empty() {
                if pending.is_some() {
                    self.0
                        .links
                        .seen
                        .lock()
                        .unwrap()
                        .changed
                        .append(&mut changed);
                }
                changed.extend(
                    live.iter()
                        .chain(&repaired)
                        .copied()
                        .filter(|p| live.contains(p) != repaired.contains(p)),
                );
                let scans = if roster_changed {
                    vec![None]
                } else {
                    changed.iter().copied().map(Some).collect()
                };
                if pending.is_none() {
                    let mut next = grace.clone();
                    next.retain(|id, (until, _)| {
                        *until > now
                            && !live.contains(id)
                            && roster.peers.contains_key(id)
                            && !roster.is_retired(*id)
                    });
                    let lost = repaired
                        .iter()
                        .filter(|id| {
                            !live.contains(id)
                                && roster.peers.contains_key(id)
                                && !roster.is_retired(**id)
                        })
                        .collect::<Vec<_>>();
                    if !lost.is_empty() && self.0.cfg.cluster.repair_grace_secs > 0 {
                        let peers: Vec<u64> = lost.iter().map(|id| **id).collect();
                        let Ok(slot) = self.with_target(move |t| t.begin_grace(&peers)).await
                        else {
                            sleep(Duration::from_millis(350)).await;
                            continue;
                        };
                        for id in lost {
                            next.insert(
                                *id,
                                (
                                    now + i64::from(self.0.cfg.cluster.repair_grace_secs) * 1000,
                                    slot,
                                ),
                            );
                        }
                    }
                    pending = Some((
                        RepairSweep {
                            scans,
                            changed,
                            full: false,
                            view: RepairView {
                                roster: (*roster).clone(),
                                live: live.clone(),
                                rules: rules.clone(),
                                last_full,
                            },
                        },
                        next,
                    ));
                }
                let (sweep, next_grace) = pending.as_ref().unwrap().clone();
                let roster = Arc::new(sweep.view.roster.clone());
                let live = sweep.view.live.clone();
                let plan = crate::codec::to_vec(&(&sweep, &next_grace))
                    .expect("serializable repair sweep");
                let queued = if let Err(e) = self.parity_write(move |t| t.start_sweep(&plan)).await
                {
                    Err(e)
                } else if roster.peers.len() == 1 {
                    let store = self.0.links.store.clone();
                    self.parity_write(move |t| {
                        if store.roster().peers.len() == 1 {
                            t.clear_copy_work()?;
                        }
                        Ok(())
                    })
                    .await
                } else {
                    self.queue_repairs(
                        sweep.scans,
                        previous.as_ref().map(|old| (old.clone(), repaired.clone())),
                        (roster.clone(), live.clone()),
                        Arc::new(sweep.changed),
                        Arc::new((grace.clone(), next_grace.clone())),
                    )
                    .await
                };
                let view = sweep.view;
                let stamp = view.last_full;
                let current_rules = view.rules == rules;
                let saved =
                    crate::codec::to_vec(&(view, &next_grace)).expect("serializable repair view");
                if queued.is_ok()
                    && self
                        .parity_write(move |t| t.save_repair_view(&saved))
                        .await
                        .is_ok()
                {
                    if roster.peers.len() > 1 {
                        self.0.parity_work.notify_one();
                    }
                    // A round of the full sweep may have ended meanwhile.
                    last_full = if current_rules {
                        last_full.max(stamp)
                    } else {
                        0
                    };
                    previous = current_rules.then_some(roster);
                    repaired = live;
                    grace = next_grace;
                    pending = None;
                }
            }
            // Every row with its holders, hourly: only while the members are settled (a change queues the rows it
            // touches first), and never two rounds at once.
            let settled = pending.is_none() && grace.is_empty() && previous.is_some();
            let others = roster.peers.len() > 1 && roster.peers.contains_key(&self.id());
            if !others {
                audit = None;
            } else if audit.is_none()
                && settled
                && crate::stray::now().saturating_sub(last_full)
                    >= self.full_repair_interval().as_secs() as i64
            {
                match audit::Audit::start(self).await {
                    Ok(round) => audit = Some(round),
                    Err(e) => tracing::warn!(%e, "full repair sweep is pending"),
                }
            }
            if let Some(round) = &mut audit
                && round.tick(self, settled).await
            {
                // From its end: a round that takes longer than the interval is not followed by the next at once.
                last_full = crate::stray::now();
                audit = None;
                // With a sweep under way its own end saves the view: until then this round would be done again
                // after a restart.
                if let (Some(view), None) = (&previous, &pending) {
                    let view = RepairView {
                        roster: (**view).clone(),
                        live: repaired.clone(),
                        rules: rules.clone(),
                        last_full,
                    };
                    let saved =
                        crate::codec::to_vec(&(view, &grace)).expect("serializable repair view");
                    if let Err(e) = self.parity_write(move |t| t.save_repair_view(&saved)).await {
                        tracing::warn!(%e, "full repair sweep not noted");
                    }
                }
            }
            // Completion and wake both run on the stray writer. If contact
            // changes during either transaction, the next observation sees
            // either the obligation or the durable spread row, also after reboot.
            let node = self.clone();
            match self
                .parity_write(move |t| {
                    let roster = node.0.links.store.roster();
                    let live = node.live_in(&roster);
                    t.wake_homes(
                        |id| {
                            live.contains(&id)
                                || !roster.peers.contains_key(&id)
                                || roster.is_retired(id)
                        },
                        REPAIR_BATCH_SIZE,
                    )
                })
                .await
            {
                Ok(n) if n > 0 => {
                    self.0.parity_work.notify_one();
                    self.0.membership_work.notify_one();
                }
                Err(e) => tracing::warn!(%e,"home obligations pending"),
                _ => {}
            }
            if last_expire.elapsed() >= Duration::from_secs(2) {
                let (members, live, removals) = self.other_members();
                if let Err(e) = self
                    .with_target(move |t| t.expire(&members, &live, &removals))
                    .await
                {
                    tracing::error!(%e, "expire failed");
                }
                // The rest a step at a time, the writes in between.
                while self
                    .with_target(|t| t.expire_more())
                    .await
                    .unwrap_or_else(|e| {
                        tracing::error!(%e, "expire failed");
                        false
                    })
                {}
                last_expire = Instant::now();
            }
            tokio::select! {
                _ = self.0.membership_work.notified() => (),
                _ = sleep(Duration::from_millis(350)) => (),
            }
        }
    }
    // The members no longer count this node. From here on it confirms nothing, and what it holds, perhaps the only
    // copies of rows it confirmed while it was cut off, goes to whoever of them answers.
    async fn removed_from_mesh(&self) {
        if self
            .0
            .removed
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        tracing::warn!("removed from the mesh; no more writes are confirmed here");
        let fenced = self
            .with_target(|t| {
                t.draining = true;
                Ok(())
            })
            .await;
        if let Err(e) = fenced {
            tracing::error!(%e, "cannot fence writes");
        }
        // A leave cut short may have handed rows to members that are gone by now: none of it counts any more,
        // everything is offered again (a member that has a row says so).
        if !self.0.handoff_complete.initialized()
            && let Err(e) = self.with_target(|t| t.clear_leave()).await
        {
            tracing::error!(%e, "cannot drop what a leave handed over");
        }
        // Handed over before it was removed: by a leave of its owner (no fault, it goes as asked), or not.
        if self.0.handoff_complete.initialized() {
            if self.staying() {
                let _ = self.0.fault.set(REMOVED.into());
            }
            return;
        }
        let node = self.clone();
        self.0
            .handing_over
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let job = tokio::spawn(async move {
            let mut pause = Duration::from_secs(1);
            let refused = loop {
                match node.hand_over_removed().await {
                    Ok(refused) => break refused,
                    Err(e) if is_too_late(&e) => {
                        tracing::error!(%e, "the members take nothing from this node any more");
                        // Nothing more can leave: its owner may stop it, and learns why the rest stayed.
                        node.handover_fault(Some(e.to_string())).await;
                        node.0
                            .handing_over
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(%e, "handing over is pending");
                        sleep(pause).await;
                        pause = (pause * 2).min(Duration::from_secs(60));
                    }
                }
            };
            // Only now may its owner stop it: nothing is left here that the others lack, or what is left (a row
            // that contradicts one with the same id) no member can take; the fault names those as well.
            node.handover_fault((refused > 0).then(|| {
                format!("{refused} of them contradict a row with the same id at the members and were given up")
            }))
            .await;
            node.0
                .handing_over
                .store(false, std::sync::atomic::Ordering::SeqCst);
        });
        self.0.tasks.lock().unwrap().push(job);
    }
    // A removed node asks a member for the members of now (its own list stopped at its removal), so that it can
    // hand over to a member that joined meanwhile, and count the members of now when they say it is too late.
    // The members a removed node offers its rows to: those of now if a member told it, else those of its own list
    // (which stopped at its removal), without itself.
    fn handover_members(&self) -> Vec<crate::Peer> {
        let roster = self.0.links.store.roster();
        let mut peers = match &*self.0.handover_peers.lock().unwrap() {
            Some((version, peers)) if *version > roster.version() => peers.clone(),
            _ => roster.peers.values().cloned().collect(),
        };
        peers.retain(|p| p.id != self.id());
        peers
    }
    // A removed node asks the members for the members of now, so that it can hand over to a member that joined
    // meanwhile, and count the members of now when they say it is too late. Every member at once; the newest list
    // wins. Kept apart from the member list (see `handover_peers`).
    async fn refresh_removed_roster(&self) {
        let ask: BTreeMap<u64, crate::Peer> = self
            .handover_members()
            .into_iter()
            .chain(self.0.links.store.roster().peers.values().cloned())
            .filter(|p| p.id != self.id())
            .map(|p| (p.id, p))
            .collect();
        let replies = join_all(ask.into_values().map(|p| async move {
            timeout(Duration::from_secs(2), async {
                self.0
                    .links
                    .get_peer(&p)?
                    .call::<_, (u64, Vec<crate::Peer>)>("removal_roster", &())
                    .await
            })
            .await
            .ok()
            .and_then(Result::ok)
        }))
        .await;
        if let Some(newest) = replies
            .into_iter()
            .flatten()
            .max_by_key(|(version, _)| *version)
        {
            let mut known = self.0.handover_peers.lock().unwrap();
            if known
                .as_ref()
                .is_none_or(|(version, _)| newest.0 > *version)
            {
                tracing::info!(version = newest.0, "learned the members of now");
                *known = Some(newest);
            }
        }
    }
    /// Whether removed member `id` may still come back with its data dir or hand over what it holds.
    async fn return_open(&self, id: u64) -> Result<bool> {
        let removals = self.0.links.store.roster().removals();
        self.with_target(move |t| t.return_open(&removals, id))
            .await
    }
    // What the owner of a removed node learns once it hands over no more, in the words of a start of this data dir.
    async fn handover_fault(&self, why: Option<String>) {
        let left = self.with_target(|t| t.not_handed_over()).await;
        let text = match (left, why) {
            (Ok(0), _) => REMOVED.to_string(),
            (Ok(n), None) => format!(
                "{REMOVED}; {n} rows in this data dir were not handed over, starting it again hands them over"
            ),
            (Ok(n), Some(why)) => {
                format!("{REMOVED}; {n} rows in this data dir were not handed over: {why}")
            }
            (Err(e), _) => format!("{REMOVED}; rows not handed over unknown: {e}"),
        };
        let _ = self.0.fault.set(text);
    }
    // The number of rows no member could take, once everything else is handed over.
    async fn hand_over_removed(&self) -> Result<u64> {
        self.index_standalone_rows().await?;
        // Members may have been replaced while this node was cut off: offer to those of now.
        self.refresh_removed_roster().await;
        let (mut slot, mut failed) = self.with_target(|t| t.handover_at()).await?;
        let mut retried = None;
        // First every row once, from the saved point on; rows no member keeps yet are noted and tried again at
        // the end, so that one of them holds back no other.
        let (mut again_left, mut left_after, mut still_left) =
            (false, Cursor::from(i64::MIN), false);
        loop {
            let after = if again_left { left_after } else { slot };
            let page = if again_left {
                self.with_target(move |t| t.left_over(after, REPAIR_BATCH_SIZE))
                    .await?
            } else {
                self.with_target(move |t| t.batch(after, REPAIR_BATCH_SIZE, None))
                    .await?
            };
            let Some(&(last, _)) = page.last() else {
                if !again_left {
                    again_left = true;
                    continue;
                }
                if still_left {
                    return Err(not_connected(format!(
                        "{} rows wait for a member that keeps them",
                        self.with_target(|t| t.not_handed_over()).await?
                    )));
                }
                if failed > 0 {
                    tracing::error!(failed, "rows of this removed node could not be saved");
                } else {
                    tracing::info!("handed over everything held here");
                }
                return Ok(failed);
            };
            let slots: Vec<i64> = page.iter().map(|(s, _)| *s).collect();
            let (rows, files): (Vec<_>, Vec<_>) = page
                .into_iter()
                .enumerate()
                .partition(|(_, (_, r))| r.path.is_none());
            let mut refused = Vec::new();
            let mut left = Vec::new();
            if !rows.is_empty() {
                let records: Vec<Record> = rows.iter().map(|(_, (_, r))| r.clone()).collect();
                let offer = self
                    .offer_to_members(&records, |link, rows| {
                        Box::pin(async move { link.call("salvage", rows).await })
                    })
                    .await?;
                refused.extend(
                    offer
                        .refused
                        .into_iter()
                        .map(|(i, e)| (records[i].row.id.clone(), e)),
                );
                left.extend(offer.left.into_iter().map(|i| slots[rows[i].0]));
            }
            let mut again = false;
            for (i, (_, file)) in files {
                let taken = self
                    .offer_to_members(std::slice::from_ref(&file), |link, file| {
                        Box::pin(async move {
                            link.copy_record("salvage", &file[0])
                                .await
                                .map(|taken| vec![taken])
                        })
                    })
                    .await;
                match taken {
                    Ok(offer) => {
                        refused.extend(
                            offer
                                .refused
                                .into_iter()
                                .map(|(_, e)| (file.row.id.clone(), e)),
                        );
                        if !offer.left.is_empty() {
                            left.push(slots[i]);
                        }
                    }
                    // Deleted or discarded since the page was read: read it again.
                    Err(_)
                        if file.path.as_ref().is_some_and(|p| !p.exists())
                            && retried != Some((again_left, after)) =>
                    {
                        again = true;
                    }
                    Err(e) => return Err(e),
                }
            }
            if again {
                retried = Some((again_left, after));
                continue;
            }
            for (id, error) in &refused {
                tracing::error!(%id, %error, "row of this removed node cannot be saved");
            }
            failed += refused.len() as u64;
            if again_left {
                // What is still left stays; the rest of the page is done.
                let done: Vec<i64> = slots
                    .iter()
                    .copied()
                    .filter(|s| !left.contains(s))
                    .collect();
                self.with_target(move |t| t.handed(&done, failed)).await?;
                still_left |= !left.is_empty();
                left_after.pass(last);
            } else {
                slot.pass(last);
                self.with_target(move |t| t.set_handover(slot, failed, &left))
                    .await?;
            }
        }
    }
    /// Offers `what` to one member after the other, those in reach first, until every item is taken or refused
    /// for good. Returns the refusals by index, and the items that every member that answered declined for now
    /// (released there, a busy disk, handing off itself), to be tried again. Fails when no member answered: then
    /// nothing is known, or, when one said so and none answered otherwise, the removal is too long ago (the
    /// members judge it by the same removal time).
    async fn offer_to_members<T: Clone + Sync>(
        &self,
        what: &[T],
        send: impl for<'l> Fn(
            &'l Link,
            &'l Vec<T>,
        )
            -> Pin<Box<dyn Future<Output = Result<Vec<Salvaged>>> + Send + 'l>>,
    ) -> Result<Offer> {
        // Those in reach first.
        let live = self.live_members();
        let mut members = self.handover_members();
        members.sort_by_key(|p| !live.contains(&p.id));
        let mut pending: Vec<usize> = (0..what.len()).collect();
        let mut refused = Vec::new();
        let mut last = not_connected("no member to hand over to");
        let (mut answered, mut too_late, asked) = (0, 0, members.len());
        for peer in members {
            let id = peer.id;
            let link = match self.0.links.get_peer(&peer) {
                Ok(link) => link,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            let batch: Vec<T> = pending.iter().map(|&i| what[i].clone()).collect();
            let replies = match send(&link, &batch).await {
                Ok(replies) if replies.len() == batch.len() => replies,
                Ok(_) => {
                    last = err("incomplete handover reply");
                    continue;
                }
                Err(e) if is_too_late(&e) => {
                    too_late += 1;
                    continue;
                }
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            answered += 1;
            let mut left = Vec::new();
            for (i, reply) in pending.into_iter().zip(replies) {
                match reply {
                    Salvaged::Taken => {}
                    Salvaged::Refused(e) => refused.push((i, e)),
                    Salvaged::Elsewhere(e) => {
                        tracing::debug!(id, %e, "member took no copy");
                        left.push(i);
                    }
                }
            }
            pending = left;
            if pending.is_empty() {
                break;
            }
        }
        if answered > 0 {
            return Ok(Offer {
                refused,
                left: pending,
            });
        }
        // Over for good only when most members it knows say so: one member with a fast clock, while the others
        // are away for a moment, does not end it.
        if too_late * 2 > asked {
            return Err(crate::node::too_late());
        }
        Err(last)
    }
    // Normally the log brings a change of the members at once. It cannot if its sender is a member this node has
    // not heard of, and it never tells a node that it was removed: ask one that named the newer list.
    async fn refresh_members(&self, (since, tries): &mut (Instant, usize)) {
        let store = &self.0.links.store;
        // Told already that it was removed: there is no newer list for it to learn.
        if self.0.removed.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let Some(peer) = store.newer_than(store.roster().version()) else {
            (*since, *tries) = (Instant::now(), 0);
            return;
        };
        if since.elapsed() < Duration::from_secs(1) {
            return;
        }
        *since = Instant::now();
        let mut members = self.live_members();
        members.retain(|id| *id != self.id() && *id != peer);
        members.insert(0, peer);
        let peer = members[*tries % members.len()];
        *tries += 1;
        let reply = timeout(Duration::from_secs(2), async {
            self.0
                .links
                .get(peer)?
                .call::<_, Option<(Roster, u64)>>("membership", &())
                .await
        })
        .await;
        if matches!(reply, Ok(Ok(None))) && store.version_of(peer) > store.roster().version() {
            self.removed_from_mesh().await;
        }
        if let Ok(Ok(Some((roster, index)))) = reply {
            let store = store.clone();
            match tokio::task::spawn_blocking(move || store.seed_newer(roster, index)).await {
                Ok(Ok(true)) => tracing::info!(peer, "took over a newer member list"),
                Ok(Err(e)) => tracing::warn!(%e, "newer member list not saved"),
                _ => {}
            }
        }
    }
    // The other members, those of them in reach, and when members were removed.
    fn other_members(&self) -> (Vec<u64>, Vec<u64>, BTreeMap<u64, i64>) {
        let roster = self.0.links.store.roster();
        let mut live = self.live_in(&roster);
        live.retain(|id| *id != self.id());
        let members = roster.peers.keys().copied();
        let members = members.filter(|id| *id != self.id()).collect();
        (members, live, roster.removals())
    }
    async fn index_standalone_rows(&self) -> Result<()> {
        for (table, relation) in self.0.relations.iter() {
            if !relation.compact {
                continue;
            }
            let name = table.clone();
            let Some(through) = self
                .with_target(move |t| t.compact_high_water(&name))
                .await?
            else {
                continue;
            };
            let mut first = i64::MIN;
            while first <= through {
                let name = table.clone();
                let last = self
                    .parity_write(move |t| {
                        t.index_compact_page(&name, first, through, REPAIR_BATCH_SIZE)
                    })
                    .await?;
                let Some(last) = last else { break };
                first = last + 1;
            }
        }
        Ok(())
    }
    fn full_repair_interval(&self) -> Duration {
        #[cfg(test)]
        if let Some(every) = self.0.cfg.full_repair_every {
            return every;
        }
        FULL_REPAIR_INTERVAL
    }
    async fn queue_repairs(
        &self,
        scans: Vec<Option<u64>>,
        old: Option<PlacementView>,
        new: PlacementView,
        changed: Arc<BTreeSet<u64>>,
        grace: Arc<(Grace, Grace)>,
    ) -> Result<()> {
        // Bound the sweep even when new first copies are arriving continuously.
        if scans.contains(&None) {
            self.index_standalone_rows().await?;
        }
        let through = self.with_target(|t| t.last()).await?;
        let (scan, mut after) = self.with_target(|t| t.sweep_at()).await?;
        let append_grace = Arc::new(self.with_target(|t| Ok(t.append_grace())).await?);
        for peer in scans.into_iter().skip(scan) {
            while after.before(&through) {
                let old = old.clone();
                let new = new.clone();
                let node = self.clone();
                let changed = changed.clone();
                let grace = grace.clone();
                let append_grace = append_grace.clone();
                let next = self
                    .parity_write(move |t| {
                        let compare =
                            |slot: i64, addr: &str, aliases: Option<&[String]>, id: &str| {
                                let place = |(roster, live): &PlacementView, g: &Grace| {
                                    let mut eligible = live.clone();
                                    eligible.extend(
                                        g.iter()
                                            .filter(|(id, (_, through))| {
                                                let ours = append_grace.get(id).copied();
                                                slot <= if slot > APPEND_SLOTS {
                                                    ours.unwrap_or(0)
                                                } else {
                                                    *through
                                                }
                                            })
                                            .map(|(id, _)| *id),
                                    );
                                    if eligible.len() != live.len() {
                                        let holders = node.placement_on(
                                            addr,
                                            aliases,
                                            id,
                                            eligible.clone(),
                                            roster,
                                        );
                                        let remaining =
                                            holders.iter().filter(|p| live.contains(p)).count();
                                        if remaining == 0 || (remaining == 1 && holders.len() >= 3)
                                        {
                                            eligible = live.clone();
                                        }
                                    }
                                    let held = node.placement_and_dependencies(
                                        addr, aliases, id, &eligible, roster,
                                    );
                                    let deferred = held
                                        .0
                                        .iter()
                                        .filter(|p| !live.contains(p))
                                        .copied()
                                        .collect::<Vec<_>>();
                                    (held, deferred)
                                };
                                let ((after, new_deps), deferred) = place(&new, &grace.1);
                                let Some(old) = &old else {
                                    // Legacy stores and interrupted sweeps have durable dependencies
                                    // but no completed placement view. Audit them locally.
                                    return (
                                        after.contains(&node.id()).then(|| {
                                            after.into_iter().filter(|p| *p != node.id()).collect()
                                        }),
                                        Some(new_deps),
                                    );
                                };
                                let ((mut before, old_deps), was_deferred) = place(old, &grace.0);
                                let moved = before.len() != after.len()
                                    || before.iter().any(|p| !after.contains(p));
                                // A lost and restored connection between scans can hide a peer restart.
                                let needs_check = |p: &u64| {
                                    changed.contains(p)
                                        && !(node.0.cfg.cluster.repair_grace_secs != 0
                                            && old.1.contains(p)
                                            && new.1.contains(p))
                                        && !deferred.contains(p)
                                        && !was_deferred.contains(p)
                                };
                                // A substitute may have accepted a row between the contact change
                                // and our maintenance tick. It must hand the row back even if its
                                // local slot fell before the high-water mark.
                                let hand_back = (!was_deferred.is_empty()
                                    || before
                                        .iter()
                                        .any(|p| changed.contains(p) && after.contains(p)))
                                    && !after.contains(&node.id())
                                    && deferred.is_empty();
                                let reconnected =
                                    before.iter().any(|p| needs_check(p) && after.contains(p));
                                before.retain(|p| !needs_check(p));
                                (
                                    (moved || reconnected || hand_back).then_some(before),
                                    (old_deps != new_deps).then_some(new_deps),
                                )
                            };
                        t.queue_repair(
                            peer,
                            after,
                            through,
                            REPAIR_BATCH_SIZE,
                            &compare,
                            old.is_none(),
                        )
                    })
                    .await?;
                let Some(slot) = next else { break };
                after.pass(slot);
                self.0.parity_work.notify_one();
            }
            self.parity_write(|t| t.advance_scan()).await?;
            after = Cursor::default();
        }
        Ok(())
    }
    fn record_holders(&self, r: &Record) -> Vec<u64> {
        self.placement_on(
            &r.addr,
            r.node_aliases(),
            r.id(),
            self.live_members(),
            &self.0.links.store.roster(),
        )
    }
    fn holders_and_dependencies(
        &self,
        r: &Record,
        live: &[u64],
        roster: &Roster,
    ) -> (Vec<u64>, Vec<u64>) {
        let (mut dest, mut deps) =
            self.placement_and_dependencies(&r.addr, r.node_aliases(), r.id(), live, roster);
        if live.len() != roster.peers.len() {
            for peer in self.ideal_on(r, roster) {
                if live.contains(&peer) && !dest.contains(&peer) {
                    dest.push(peer);
                }
                if peer != self.id() && !deps.contains(&peer) {
                    deps.push(peer);
                }
            }
        }
        (dest, deps)
    }
    fn missing_homes(&self, r: &Record, roster: &Roster, live: &[u64], dest: &[u64]) -> Vec<u64> {
        if live.len() == roster.peers.len() {
            return Vec::new();
        }
        self.ideal_on(r, roster)
            .into_iter()
            .filter(|p| !dest.contains(p))
            .collect()
    }
    fn placement_and_dependencies(
        &self,
        addr: &str,
        aliases: Option<&[String]>,
        id: &str,
        live: &[u64],
        roster: &Roster,
    ) -> (Vec<u64>, Vec<u64>) {
        // Replication needs the set, not the ranking. When every member holds
        // the row, hashing its id for every receiver buys nothing.
        if let Some((table, _)) = addr.split_once('\0')
            && let Some(crate::Table::Stray { parity, .. }) = self.0.cfg.tables.get(table)
            && parity.as_ref().is_none_or(|rule| {
                let count = roster.peers.len();
                rule.required_copies(count, aliases.map_or(0, |a| a.len() + 1)) >= count
            })
        {
            return (
                live.iter()
                    .copied()
                    .filter(|p| !roster.is_retired(*p))
                    .collect(),
                roster
                    .peers
                    .keys()
                    .copied()
                    .filter(|p| *p != self.id() && !roster.is_retired(*p))
                    .collect(),
            );
        }
        let holders = self.placement_on(addr, aliases, id, live.to_vec(), roster);
        // Only remote liveness changes trigger a dependency repair.
        let mut deps: Vec<_> = holders
            .iter()
            .copied()
            .filter(|&peer| peer != self.id())
            .collect();
        if live.len() == roster.peers.len() {
            return (holders, deps);
        }
        for peer in roster.peers.keys().filter(|p| !live.contains(p)) {
            let mut returned = live.to_vec();
            returned.push(*peer);
            if self
                .placement_on(addr, aliases, id, returned, roster)
                .contains(peer)
            {
                deps.push(*peer);
            }
        }
        (holders, deps)
    }
    // Decode payloads outside SQLite's single writer.
    fn decode_columns(&self, record: &Record) -> Option<crate::relation::Columns> {
        let (table, _) = record.row.id.split_once('\0')?;
        self.0
            .relations
            .get(table)
            .filter(|_| record.deleted.is_none())
            .and_then(|t| t.decode(&record.row.value).ok())
    }
    /// The writer thread commits every first copy queued meanwhile in one transaction (group commit); the caller
    /// is answered after that commit, so what it was told is stored survives a crash.
    async fn first_copy(&self, record: Record) -> Result<()> {
        let columns = self.decode_columns(&record);
        let (reply, rx) = tokio::sync::oneshot::channel();
        let write = Write {
            columns,
            record,
            parity: true,
            dependencies: None,
            reply,
        };
        self.0.writes.send(write).await.map_err(err)?;
        rx.await.map_err(err)??.require_stored()?;
        Ok(())
    }

    /// A copy handed over by a leaving or removed node. A tombstone already here means the row is deleted: the
    /// delete stands and reaches the holders from here. A release (`forget_local`) means this node keeps no copy:
    /// another member must. A conflict means no member can take it; any other failure, that another may.
    async fn handoff_copy(&self, record: Record) -> Result<Salvaged> {
        #[cfg(test)]
        {
            let delay = rpc::HANDOFF_DELAY_MS
                .lock()
                .unwrap()
                .get(&self.id())
                .copied();
            if let Some(ms) = delay {
                sleep(Duration::from_millis(ms)).await;
            }
        }
        let live = record.deleted.is_none();
        Ok(match self.first_copy(record).await {
            Ok(()) => Salvaged::Taken,
            Err(e) if live && e.to_string() == "row ID already deleted" => Salvaged::Taken,
            Err(e) if crate::stray::is_conflict(&e) => Salvaged::Refused(e.to_string()),
            Err(e) if is_transport_error(&e) => return Err(e),
            Err(e) => Salvaged::Elsewhere(e.to_string()),
        })
    }

    async fn parity_write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Target) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.0
            .parity_writes
            .send(ParityWrite::Maintenance(Box::new(move |t| {
                let _ = reply.send(f(t));
            })))
            .await
            .map_err(err)?;
        rx.await.map_err(err)?
    }

    fn missing_peers<'a>(
        &self,
        record: &'a Record,
        dest: &'a [u64],
    ) -> impl Iterator<Item = u64> + 'a {
        let local = self.id();
        let known = if dest.contains(&local) {
            record.known_holders.as_deref().unwrap_or_default()
        } else {
            &[]
        };
        dest.iter()
            .copied()
            .filter(move |id| *id != local && !known.contains(id))
    }
    async fn copy_batch(&self, batch: &[(&Record, &[u64])]) -> Vec<Result<bool>> {
        let mut peers = BTreeMap::<u64, Vec<usize>>::new();
        for (index, (record, dest)) in batch.iter().enumerate() {
            for peer in self.missing_peers(record, dest) {
                peers.entry(peer).or_default().push(index);
            }
        }
        let mut results: Vec<_> = batch.iter().map(|_| Ok(false)).collect();
        let calls = peers.into_iter().map(|(peer, indices)| async move {
            let selected: Vec<_> = indices.iter().map(|&i| batch[i].0).collect();
            let replies = self.copy_to_peer(peer, &selected).await;
            replies
                .into_iter()
                .map(|(i, ack)| (indices[i], ack))
                .collect::<Vec<_>>()
        });
        for (i, ack) in join_all(calls).await.into_iter().flatten() {
            match ack {
                Ok(CopyAck::Stored) => {
                    if let Ok(stored) = &mut results[i] {
                        *stored = true;
                    }
                }
                Ok(CopyAck::Released) => (),
                Err(e) => results[i] = Err(e),
            }
        }
        results
    }
    async fn copy_to_peer(&self, peer: u64, records: &[&Record]) -> Vec<(usize, Result<CopyAck>)> {
        let (offers, indices): (Vec<_>, Vec<_>) = (0..records.len())
            .partition(|&i| records[i].known_holders.is_some() && records[i].path.is_none());
        let mut replies = Vec::new();
        if !offers.is_empty() {
            let keys: Vec<_> = offers
                .iter()
                .map(|&i| (&records[i].row.id, records[i].deleted))
                .collect();
            let reply: Result<Vec<Option<CopyAck>>> =
                async { self.0.links.get(peer)?.call("offer", &keys).await }.await;
            match reply {
                Ok(acks) if acks.len() == offers.len() => replies.extend(
                    offers.into_iter().zip(
                        acks.into_iter()
                            .map(|a| a.ok_or_else(|| retry_write("repair in progress"))),
                    ),
                ),
                _ => replies.extend(
                    offers
                        .into_iter()
                        .map(|i| (i, Err(not_connected("repair offer incomplete")))),
                ),
            }
        }
        self.0
            .copy_count
            .fetch_add(indices.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let (rows, files): (Vec<_>, Vec<_>) = indices
            .into_iter()
            .partition(|&i| records[i].path.is_none());
        if !rows.is_empty() {
            let result: Result<Vec<std::result::Result<CopyAck, String>>> = async {
                let records: Vec<_> = rows.iter().map(|&i| records[i]).collect();
                let acks: Vec<_> = self
                    .0
                    .links
                    .get(peer)?
                    .call("merge_batch", &records)
                    .await?;
                if acks.len() != records.len() {
                    return Err(err("incomplete batch acknowledgement"));
                }
                Ok(acks)
            }
            .await;
            match result {
                Ok(acks) => replies.extend(
                    rows.into_iter()
                        .zip(acks.into_iter().map(|ack| ack.map_err(err))),
                ),
                Err(e) => replies.extend(rows.into_iter().map(|i| (i, Err(err(&e))))),
            }
        }
        for i in files {
            let ack = async {
                let link = self.0.links.get(peer)?;
                let r = records[i];
                if r.known_holders.is_some()
                    && let Some(ack) = link
                        .call::<_, Option<CopyAck>>("copy_status", &(&r.row.id, r.deleted))
                        .await?
                {
                    return Ok(ack);
                }
                link.copy_record("merge", r).await
            }
            .await;
            replies.push((i, ack));
        }
        replies
    }
    async fn merge_batch(&self, records: Vec<Record>) -> Result<Vec<Result<CopyAck>>> {
        if records.len() > PARITY_PAGE {
            return Err(err("too many records in merge batch"));
        }
        let mut writes = Vec::with_capacity(records.len());
        let mut replies = Vec::with_capacity(records.len());
        let roster = self.0.links.store.roster();
        let live = self.live_in(&roster);
        for record in records {
            // live_in filters this very Arc's unique roster keys. Contact
            // changes and replacement rosters cannot introduce any other ID;
            // equal lengths therefore imply equal sets in both helpers below.
            let (reply, rx) = tokio::sync::oneshot::channel();
            let (holders, dependencies) = self.holders_and_dependencies(&record, &live, &roster);
            let missing = self.missing_homes(&record, &roster, &live, &holders);
            let parity = !holders.contains(&self.id());
            writes.push(Write {
                columns: self.decode_columns(&record),
                record,
                parity,
                dependencies: Some((dependencies, missing)),
                reply,
            });
            replies.push(rx);
        }
        let mut writes = writes.into_iter();
        while writes.len() > 0 {
            self.0
                .parity_writes
                .send(ParityWrite::Merge(
                    writes.by_ref().take(PARITY_COMMIT_ROWS).collect(),
                ))
                .await
                .map_err(err)?;
        }
        let mut acks = Vec::with_capacity(replies.len());
        for rx in replies {
            acks.push(rx.await.map_err(err)?);
        }
        Ok(acks)
    }
    fn check_placement(&self, dest: &[u64], r: &Record) -> Result<()> {
        let required = match r.addr.split_once('\0').map(|(t, _)| self.0.cfg.table(t)) {
            Some(crate::Table::Stray { parity, .. }) => {
                let roster = self.0.links.store.roster();
                let peers = &roster.peers;
                if let Some(rule) = parity {
                    if r.deleted.is_none()
                        && rule.zones.is_some_and(|n| {
                            peers
                                .values()
                                .filter(|p| dest.contains(&p.id))
                                .map(|p| &p.zone)
                                .collect::<BTreeSet<_>>()
                                .len()
                                < n.get()
                        })
                    {
                        return Err(err("not enough distinct zones for configured replication"));
                    }
                    rule.required_copies(
                        roster.placement_members(),
                        r.node_aliases().map_or(0, |a| a.len() + 1),
                    )
                } else {
                    roster.placement_members()
                }
            }
            _ => return Err(err("expected qualified stray address")),
        };
        if r.deleted.is_none() && dest.len() < required {
            return Err(err("not enough holders for configured replication"));
        }
        Ok(())
    }
    async fn merge(&self, record: Record) -> Result<CopyAck> {
        // If we are receiving a copy while not currently in our own view of holders
        // (asymmetric failure detection during handoff/repair), queue parity so we
        // either confirm the peer is down or hand it back and discard once converged.
        self.merge_batch(vec![record]).await?.pop().unwrap()
    }
    async fn deleted_ids(&self, ids: Vec<String>) -> Result<Vec<String>> {
        let readers = self.0.query_readers.clone();
        self.0
            .query_readers
            .answering
            .run(move || readers.deleted_ids(&ids))
            .await
    }

    /// Whether deleted rows of the stray table may still lie in it here (`Config::collect_deletes`).
    fn collects(&self, table: &str) -> bool {
        self.0
            .relations
            .get(table)
            .is_some_and(|r| r.collected.is_some())
            // Read with those of `append.db`, without deleted ones.
            && !self.0.query_readers.both(table)
    }

    async fn visit_peer<F>(
        &self,
        peer: u64,
        query: &crate::query::Query,
        mut visit: impl FnMut(Vec<Row>) -> F + Send,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send,
    {
        if peer == self.id() {
            let mut query = query.clone();
            query.collected = self.collects(&query.table);
            return self.0.query_readers.answer(query, Ok, visit).await;
        }
        let packet = Packet {
            method: String::new(),
            data: crate::codec::to_vec(query)?,
        };
        let link = self
            .0
            .links
            .get(peer)
            .map_err(|e| not_connected(e.to_string()))?;
        let mut client = link.bulk_client()?;
        link.note_rpc_start();
        #[cfg(test)]
        link.lose_request().await;
        let stream = client.query(link.request(packet)).await;
        let mut stream = link.answer(stream.map_err(|s| link.handle_status(s))?)?;
        while let Some(chunk) = stream.message().await.map_err(|s| link.handle_status(s))? {
            let hits: Vec<Row> = crate::codec::from_slice(&chunk.data)?;
            visit(hits).await?;
        }
        link.note_success();
        Ok(())
    }
    /// Filter the declared SQL columns on the hinted names or decimal IDs (including heirs).
    /// Empty hints scan all reachable members.
    ///
    /// `order_by` must put the same rows in the same order every time it is evaluated. A member reads more than 4096
    /// rows page by page and orders them anew for each: with `random()`, say, some rows of a larger answer are missing,
    /// though it says `complete`.
    pub async fn query_stray(
        &self,
        table: &str,
        where_sql: &str,
        params: &[crate::Value],
        order_by: &str,
        limit: usize,
        hint_nodes: &[&str],
    ) -> Result<StrayQueryResult> {
        let known = self.0.links.store.roster().version();
        let mut page = self
            .query_members(table, where_sql, params, order_by, limit, hint_nodes)
            .await?;
        // Somebody who was asked knows members this node does not: one of them may hold more rows.
        page.complete &= self.0.links.store.newer_than(known).is_none();
        Ok(page)
    }
    async fn query_members(
        &self,
        table: &str,
        where_sql: &str,
        params: &[crate::Value],
        order_by: &str,
        limit: usize,
        hint_nodes: &[&str],
    ) -> Result<StrayQueryResult> {
        use crate::query::Query;
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        let roster = self.0.links.store.roster();
        let live = self.live_in(&roster);
        let (mut peers, mut complete) = if hint_nodes.is_empty() {
            let complete = live.len() == roster.peers.len();
            (live, complete)
        } else {
            let mut peers = BTreeSet::new();
            let mut complete = true;
            for hint in hint_nodes {
                if let Some(id) = roster.resolve(hint).filter(|id| live.contains(id)) {
                    peers.insert(id);
                } else {
                    complete = false;
                }
                // A name taken again by a new node: what was addressed to it before lives with the old node's heir.
                for id in roster.former(hint) {
                    if live.contains(&id) {
                        peers.insert(id);
                    } else {
                        complete = false;
                    }
                }
            }
            (peers.into_iter().collect(), complete)
        };
        let limit = i64::try_from(limit).map_err(err)?;
        let scan_limit = limit.max(crate::query::PAGE_LIMIT);
        let query = |take| Query {
            table: table.into(),
            predicate: if where_sql.is_empty() { "1" } else { where_sql }.into(),
            params: params.iter().cloned().map(crate::value::Bound).collect(),
            order: if order_by.is_empty() { "id" } else { order_by }.into(),
            take,
            collected: false,
        };
        if peers == [self.id()] {
            let mut query = query(limit);
            query.collected = self.collects(table);
            let readers = self.0.query_readers.clone();
            let read = move || {
                readers.snapshot(|db| {
                    let mut rows = Vec::new();
                    query.visit(db, |row| {
                        rows.push(unqualify_row(row)?);
                        Ok(())
                    })?;
                    Ok(rows)
                })
            };
            let rows = self.0.asking.run(read).await?;
            return Ok(StrayQueryResult { rows, complete });
        }
        if hint_nodes.is_empty()
            && limit > 0
            && let [crate::Value::Text(id)] = params
            && crate::query::exact_id(where_sql)
        {
            let row = self.get_stray_from(table, id, &[]).await?;
            return Ok(StrayQueryResult {
                rows: row.into_iter().collect(),
                complete,
            });
        }
        // A page that skips a suspect says so, as it does for an unreachable member.
        let suspects = self.suspects();
        if peers.iter().any(|p| suspects.contains(p)) {
            peers.retain(|p| !suspects.contains(p));
            complete = false;
            if peers.is_empty() {
                return Ok(StrayQueryResult {
                    rows: Vec::new(),
                    complete,
                });
            }
        }
        let mut take = limit;
        'scan: loop {
            let (pages, mut incoming) = tokio::sync::mpsc::channel::<Vec<Row>>(4);
            let request = &query(take);
            let mut fetches = Vec::with_capacity(peers.len());
            for &peer in &peers {
                let pages = pages.clone();
                fetches.push(async move {
                    let pages = &pages;
                    let mut live_rows = 0;
                    let result = self
                        .visit_peer(peer, request, |hits| {
                            live_rows += hits.len();
                            async move { pages.send(hits).await.map_err(err) }
                        })
                        .await;
                    (peer, result.map(|_| live_rows))
                });
            }
            let mut full = false;
            let mut failed = Vec::new();
            drop(pages);
            let replies = futures_util::stream::iter(fetches)
                .buffer_unordered(POINT_PROBES)
                .collect::<Vec<_>>();
            // Only rows that are here take a slot and a thread: waiting for a member takes neither, and an answer
            // without rows needs no workspace.
            let gather = async move {
                let mut workspace: Option<crate::query::Workspace> = None;
                let mut batches = Vec::new();
                while incoming.recv_many(&mut batches, 4).await > 0 {
                    let rows = std::mem::take(&mut batches).into_iter().flatten();
                    let table = table.to_owned();
                    let create = self.0.workspaces.get(&table).cloned();
                    let add = move || {
                        let w = match workspace {
                            Some(w) => w,
                            None => {
                                let create = create.ok_or_else(|| err("unknown stray table"))?;
                                crate::query::Workspace::open(&table, &create)?
                            }
                        };
                        w.add(rows)?;
                        Ok(w)
                    };
                    workspace = Some(self.0.asking.run(add).await?);
                }
                Ok::<_, std::io::Error>(workspace)
            };
            let (replies, workspace) = tokio::join!(replies, gather);
            let workspace = workspace?;
            for (peer, result) in replies {
                match result {
                    Ok(n) => full |= n as i64 == take,
                    Err(e) if is_transport_error(&e) => {
                        self.0.links.evict(peer);
                        failed.push(peer);
                    }
                    Err(e) => return Err(e),
                }
            }
            if !failed.is_empty() {
                complete = false;
                peers.retain(|p| !failed.contains(p));
                if !peers.is_empty() {
                    continue;
                }
                return Ok(StrayQueryResult {
                    rows: Vec::new(),
                    complete,
                });
            }
            let Some(workspace) = workspace else {
                return Ok(StrayQueryResult {
                    rows: Vec::new(),
                    complete,
                });
            };
            // Check only candidate IDs. Independent clocks (and retried immutable puts)
            // make a wall-clock cutoff unsafe for a stale copy from another holder.
            let (workspace, invalid) = if peers.len() <= 1 {
                (workspace, Vec::new())
            } else {
                let (workspace, keys) = self
                    .0
                    .asking
                    .run(move || {
                        let keys = workspace.ids()?;
                        Ok((workspace, keys))
                    })
                    .await?;
                let mut invalid = Vec::new();
                for &peer in &peers {
                    for ids in keys.chunks(crate::query::PAGE_LIMIT as usize) {
                        let deleted: Vec<String> = if peer == self.id() {
                            self.deleted_ids(ids.to_vec()).await?
                        } else {
                            let reply =
                                async { self.0.links.get(peer)?.call("deleted_ids", &ids).await }
                                    .await;
                            match reply {
                                Ok(deleted) => deleted,
                                Err(e) if is_transport_error(&e) => {
                                    self.0.links.evict(peer);
                                    complete = false;
                                    peers.retain(|p| *p != peer);
                                    continue 'scan;
                                }
                                Err(e) => return Err(e),
                            }
                        };
                        invalid.extend(deleted);
                    }
                }
                (workspace, invalid)
            };
            let final_query = query(limit);
            let answer = move || {
                let mut rows = Vec::new();
                workspace.answer(invalid, &final_query, |row| {
                    rows.push(unqualify_row(row)?);
                    Ok(())
                })?;
                Ok(rows)
            };
            let rows = self.0.asking.run(answer).await?;
            if rows.len() as i64 == limit || !full {
                return Ok(StrayQueryResult { rows, complete });
            }
            if take == scan_limit {
                return Ok(StrayQueryResult {
                    rows,
                    complete: false,
                });
            }
            take = take.saturating_mul(2).min(scan_limit);
        }
    }
    async fn file_from(
        &self,
        peer: u64,
        id: &str,
    ) -> Result<Pin<Box<dyn tokio::io::AsyncBufRead + Send>>> {
        if peer == self.id() {
            let key = id.to_owned();
            let file = self.with_target(move |t| t.open_file(&key)).await?;
            return Ok(Box::pin(tokio::io::BufReader::new(
                tokio::fs::File::from_std(file),
            )));
        }
        let packet = Packet {
            method: String::new(),
            data: crate::codec::to_vec(id)?,
        };
        let link = self.0.links.get(peer)?;
        let mut client = link.bulk_client()?;
        link.note_rpc_start();
        #[cfg(test)]
        link.lose_request().await;
        let response = client
            .read_file(link.request(packet))
            .await
            .map_err(|s| link.handle_status(s))?;
        link.note_success();
        Ok(Box::pin(packet_reader(link.answer(response)?)))
    }
    pub async fn open_stray_file_from(
        &self,
        table: &str,
        id: &str,
        node: Option<u64>,
    ) -> Result<impl tokio::io::AsyncRead + Unpin + use<>> {
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Err(err("expected stray table"));
        };
        let key = format!("{table}\0{id}");
        let roster = self.0.links.store.roster();
        let live = self.live_in(&roster);
        let preferred = match node {
            Some(peer) => roster.resolve_id(peer).into_iter().collect(),
            None if parity.is_some() => self.preferred_file_peers(&key).await?,
            None => vec![self.id()],
        };
        let mut failure = None;
        // A suspect's turn comes with the parallel reads instead of holding them up.
        let suspects = self.suspects();
        let (suspected, reachable): (Vec<u64>, Vec<u64>) = preferred
            .iter()
            .filter(|p| live.contains(p))
            .partition(|p| suspects.contains(p));
        for &peer in &reachable {
            match self.file_from(peer, &key).await {
                Ok(file) => return Ok(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => failure = Some(e),
            }
        }
        let budget = if node.is_some() {
            usize::MAX
        } else {
            POINT_PROBES
        };
        let mut remaining: Vec<u64> = live
            .iter()
            .copied()
            .filter(|p| !preferred.contains(p))
            .collect();
        let incomplete = live.len() != roster.peers.len() || remaining.len() > budget;
        // Which members are asked stays as it was; a suspect among them does not take an early slot.
        remaining.truncate(budget);
        self.prefer_unsuspected(&mut remaining);
        let probes: Vec<_> = remaining
            .iter()
            .chain(&suspected)
            .map(|p| self.file_from(*p, &key))
            .collect();
        let mut reads = futures_util::stream::iter(probes).buffer_unordered(POINT_PROBES);
        while let Some(reply) = reads.next().await {
            match reply {
                Ok(file) => return Ok(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => failure = Some(e),
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
        if incomplete || self.0.links.store.newer_than(roster.version()).is_some() {
            return Err(not_connected("incomplete file lookup"));
        }
        Err(not_found("file not found on reachable holders"))
    }
    async fn preferred_file_peers(&self, key: &str) -> Result<Vec<u64>> {
        let k = key.to_owned();
        let mut addresses = self.with_target(move |t| t.node_addresses(&k)).await?;
        let mut holder = self.id();
        if addresses.is_none() {
            for peer in self.point_peers(key, &[], POINT_PROBES).0 {
                if let Ok(link) = self.0.links.get(peer)
                    && let Ok(Some(binding)) = link.call("stray_node_addresses", &key).await
                {
                    addresses = Some(binding);
                    holder = peer;
                    break;
                }
            }
        }
        let roster = self.0.links.store.roster();
        let mut preferred: Vec<_> = addresses
            .into_iter()
            .flatten()
            .filter_map(|addr| {
                let (_, name) = addr.split_once('\0')?;
                roster.resolve(name)
            })
            .collect();
        if !preferred.contains(&holder) {
            preferred.push(holder);
        }
        Ok(preferred)
    }
    /// Prefer the named members or decimal node IDs, following any recorded heirs.
    pub async fn get_stray_from(
        &self,
        table: &str,
        id: &str,
        hint_nodes: &[&str],
    ) -> Result<Option<Row>> {
        if let Some(hit) = self.local_row(table, id)? {
            return Ok(hit);
        }
        let roster = self.0.links.store.roster();
        let hints: Vec<_> = hint_nodes
            .iter()
            .filter_map(|name| roster.binding_id(name))
            .collect();
        self.remote_row(table, id, &hints).await
    }

    pub async fn get_stray_from_ids(
        &self,
        table: &str,
        id: &str,
        hint_nodes: &[u64],
    ) -> Result<Option<Row>> {
        if let Some(hit) = self.local_row(table, id)? {
            return Ok(hit);
        }
        self.remote_row(table, id, hint_nodes).await
    }

    // Outer None is a local miss. A tombstone is a definitive Some(None).
    fn local_row(&self, table: &str, id: &str) -> Result<Option<Option<Row>>> {
        let relation = self
            .0
            .relations
            .get(table)
            .ok_or_else(|| err("expected stray table"))?;
        let db = self.0.query_readers.point()?;
        if let Some(value) = relation.point(db, id)? {
            return Ok(Some(Some(Row {
                id: id.into(),
                value,
                blob: None,
            })));
        }
        let id = format!("{table}\0{id}");
        // This way round: a deletion goes from `append.db` to `stray.db` only.
        let tomb = self.0.query_readers.gone(&id)
            || db
                .prepare_cached("SELECT 1 FROM records WHERE id=? AND deleted IS NOT NULL")
                .map_err(err)?
                .exists([id])
                .map_err(err)?;
        Ok(tomb.then_some(None))
    }

    async fn remote_row(&self, table: &str, id: &str, hint_nodes: &[u64]) -> Result<Option<Row>> {
        let key = format!("{table}\0{id}");
        let row = |hit: Record| {
            if hit.deleted.is_some() {
                Ok(None)
            } else {
                unqualify_row(hit.row).map(Some)
            }
        };
        let roster = self.0.links.store.roster();
        let hint_nodes: Vec<_> = hint_nodes
            .iter()
            .filter_map(|&id| roster.resolve_id(id))
            .collect();
        let budget = if hint_nodes.is_empty() {
            POINT_PROBES
        } else {
            usize::MAX
        };
        let (peers, incomplete) = self.point_peers(&key, &hint_nodes, budget);
        let suspects = self.suspects();
        let mut unavailable = None;
        for hinted in [true, false] {
            let probes: Vec<_> = peers
                .iter()
                .copied()
                .filter(|p| (hint_nodes.contains(p) && !suspects.contains(p)) == hinted)
                .map(|peer| self.lookup(peer, &key))
                .collect();
            let mut reads = futures_util::stream::iter(probes).buffer_unordered(POINT_PROBES);
            while let Some(result) = reads.next().await {
                match result {
                    Ok(Some(hit)) => return row(hit),
                    Err(e) if !is_transport_error(&e) => return Err(e),
                    Err(e) => unavailable = Some(e),
                    Ok(None) => (),
                }
            }
        }
        if let Some(error) = unavailable {
            return Err(error);
        }
        // The peers that answered name the member list they know.
        if incomplete || self.0.links.store.newer_than(roster.version()).is_some() {
            return Err(not_connected("incomplete row lookup"));
        }
        Ok(None)
    }
    fn point_peers(&self, key: &str, hints: &[u64], budget: usize) -> (Vec<u64>, bool) {
        let roster = self.0.links.store.roster();
        let live = self.live_in(&roster);
        let mut peers = Vec::new();
        // Without a stored record its preferences are unknown. Try the hash
        // holders first, then other live members within the point-read budget.
        let row_id = key.split_once('\0').map_or(key, |(_, id)| id);
        let holders = self.placement_on(key, None, row_id, live.clone(), &roster);
        for id in hints.iter().chain(&holders).chain(&live) {
            if *id != self.id() && live.contains(id) && !peers.contains(id) {
                peers.push(*id);
            }
        }
        let incomplete = live.len() != roster.peers.len() || peers.len() > budget;
        // Which peers are asked within the budget stays as it was.
        peers.truncate(budget);
        self.prefer_unsuspected(&mut peers);
        (peers, incomplete)
    }
    async fn lookup(&self, peer: u64, id: &str) -> Result<Option<Record>> {
        if peer == self.id() {
            let id = id.to_owned();
            self.with_target(move |t| t.lookup(&id)).await
        } else {
            self.0.links.get(peer)?.call("lookup", &id).await
        }
    }
    async fn remote_delete_source(&self, id: &str, hints: &[u64]) -> Result<(Record, Vec<u64>)> {
        let known = self.0.links.store.roster().version();
        let (peers, incomplete) = self.point_peers(id, hints, usize::MAX);
        let mut unavailable = None;
        for group in peers.chunks(POINT_PROBES) {
            let replies = join_all(group.iter().map(|&peer| self.lookup(peer, id))).await;
            let mut record = None;
            let mut holders = Vec::new();
            for (&peer, reply) in group.iter().zip(replies) {
                match reply {
                    Ok(Some(row)) => {
                        record.get_or_insert(row);
                        holders.push(peer);
                    }
                    Ok(None) => (),
                    Err(e) => unavailable = Some(e),
                }
            }
            if let Some(row) = record {
                return Ok((row, holders));
            }
        }
        Err(unavailable.unwrap_or_else(|| {
            if incomplete || self.0.links.store.newer_than(known).is_some() {
                not_connected("incomplete delete lookup")
            } else {
                not_found("row ID not found on reachable holders")
            }
        }))
    }
    async fn client_write_classified(
        &self,
        cmd: Command,
    ) -> Result<openraft::raft::WriteResponse<C>> {
        let answer = async {
            // An error here: the Raft core never took the entry.
            let mut answers = self
                .0
                .raft
                .client_write_many([cmd], Default::default())
                .await
                .map_err(not_connected)?;
            match answers.next().await {
                Some(Ok(answer)) => answer.map_err(write_refused),
                // Taken, then the Raft core stopped: the entry may be in the log.
                Some(Err(_)) | None => Err(interrupted()),
            }
        };
        tokio::select! {
            answer = answer => answer,
            e = self.lost_majority() => Err(e),
        }
    }
    async fn write(&self, cmd: Command) -> Result<bool> {
        Ok(self.client_write_classified(cmd).await?.response)
    }
    pub async fn execute_synced(
        &self,
        sql: &str,
        params: &[crate::Value],
    ) -> Result<crate::WriteResult> {
        Ok(self
            .transaction_synced(vec![(sql.to_owned(), params.to_vec())])
            .await?
            .remove(0))
    }
    /// Commit the entire batch on the leader and return results in input order.
    pub async fn transaction_synced(
        &self,
        statements: Vec<(String, Vec<crate::Value>)>,
    ) -> Result<Vec<crate::WriteResult>> {
        let statements = statements
            .into_iter()
            .map(|(s, p)| (s, p.into_iter().map(crate::value::Bound).collect()))
            .collect();
        Ok(self
            .submit_sql(statements)
            .await?
            .into_iter()
            .map(|(changes, rows)| crate::WriteResult {
                changes,
                rows: rows
                    .into_iter()
                    .map(|row| row.into_iter().map(|v| v.0).collect())
                    .collect(),
            })
            .collect())
    }
    async fn submit_sql(
        &self,
        statements: crate::value::Statements,
    ) -> Result<crate::value::Results> {
        let deadline = Instant::now() + Duration::from_millis(ELECTION_MAX_MS);
        let mut backoff = Duration::from_millis(50);
        loop {
            let leader = self.leader();
            let response = match leader {
                Some(id) if id == self.id() => self.write_sql(statements.clone()).await,
                Some(id) => {
                    if self.0.links.store.applied_index()
                        < self
                            .0
                            .slow_local_write
                            .load(std::sync::atomic::Ordering::Relaxed)
                    {
                        return Err(not_connected("home is catching up to a committed write"));
                    }
                    if self.shunned(id) {
                        // Not sent to a leader the detector holds unreachable: nothing left, so it may be tried
                        // again, with the next leader or as NotConnected after the election budget.
                        Err(retry_write("the leader is suspected unreachable"))
                    } else {
                        // Once it may have left, a failure is TimedOut: a write must not run twice.
                        self.0.links.get(id)?.call_once("write", &statements).await
                    }
                }
                None => Err(retry_write("leader election in progress")),
            };
            match response {
                Ok((results, index)) => {
                    if leader != Some(self.id()) {
                        // Confirmed by the leader: from here on the write has run, whatever happens on this node.
                        let unapplied = |e: std::io::Error| confirmed_unapplied(index, e);
                        let mut stop = self.0.stop.subscribe();
                        let applied =
                            self.0
                                .links
                                .store
                                .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut stop);
                        tokio::pin!(applied);
                        tokio::select! {
                            result = &mut applied => result.map_err(unapplied)?,
                            _ = sleep(Duration::from_secs(1)) => {
                                // This request still waits for its own commit. Subsequent
                                // requests can be refused before modifying the leader.
                                self.0.slow_local_write.fetch_max(index, std::sync::atomic::Ordering::Relaxed);
                                applied.await.map_err(unapplied)?;
                            }
                        }
                    }
                    return Ok(results);
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(250));
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::ResourceBusy
                    ) =>
                {
                    // Election retries expired or the leader refused admission.
                    // Report unavailability only at the application boundary.
                    return Err(not_connected(e));
                }
                Err(e) => return Err(e),
            }
        }
    }
    async fn wait_leader_caught_up(&self) -> Result<()> {
        // The leader's blank entry fences preparation against unapplied writes
        // from previous terms. In steady state the first metrics read suffices.
        let mut rx = self.0.raft.metrics();
        let budget = Duration::from_millis(ELECTION_MAX_MS);
        match timeout(budget, async {
            loop {
                {
                    let cur = rx.borrow_watched();
                    if cur.current_leader != Some(self.id()) {
                        return Err(retry_write("forward to leader: leadership changed"));
                    }
                    if cur.last_applied.map(|id| id.leader_id) == Some(cur.vote.leader_id) {
                        return Ok(());
                    }
                }
                if rx.changed().await.is_err() {
                    return Err(not_connected("raft stopped"));
                }
            }
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(timed_out("timed out waiting for leader apply catch-up")),
        }
    }
    async fn write_sql(
        &self,
        statements: crate::value::Statements,
    ) -> Result<(crate::value::Results, u64)> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        let mut stopped = self.0.stop.subscribe();
        let statements = Arc::new(statements);
        {
            let mut queue = self.0.sql_queue.lock().await;
            // At most one group waiting behind the group being committed.
            if queue.len() >= SQL_GROUP_SIZE {
                queue.retain(|r| !r.reply.is_closed());
                if queue.len() >= SQL_GROUP_SIZE {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::ResourceBusy,
                        "leader write queue full",
                    ));
                }
            }
            queue.push_back(SqlRequest {
                statements: statements.clone(),
                reply,
            });
        }
        self.0.sql_work.notify_one();
        tokio::select! {
            res = rx => return res.unwrap_or_else(|_| Err(interrupted())),
            _ = stopped.wait_for(|v| *v) => {}
            e = self.lost_majority() => return Err(e),
        }
        Err(self.withdraw_sql(&statements).await)
    }
    // A write that still waits in the queue never went out and may be sent again; once the committer took it, it
    // may be in the log.
    async fn withdraw_sql(&self, statements: &Arc<crate::value::Statements>) -> std::io::Error {
        let mut queue = self.0.sql_queue.lock().await;
        match queue
            .iter()
            .position(|r| Arc::ptr_eq(&r.statements, statements))
        {
            Some(waiting) => {
                queue.remove(waiting);
                not_connected("node stopped before the write was proposed")
            }
            None => interrupted(),
        }
    }
    // Resolves once a call has waited the election retry budget and for as long no majority has answered this
    // leader. A slow write whose majority answers is not bounded by it. What was proposed can still be committed
    // later, by this leader or the next one.
    async fn lost_majority(&self) -> std::io::Error {
        use openraft::Instant as _;
        let budget = Duration::from_millis(ELECTION_MAX_MS);
        sleep(budget).await;
        loop {
            let silent = {
                let metrics = self.0.raft.metrics();
                let m = metrics.borrow_watched();
                let alone = m
                    .membership_config
                    .membership()
                    .voter_ids()
                    .all(|id| id == self.id());
                // While an election is open nobody answers either.
                !alone
                    && m.last_quorum_acked
                        .is_none_or(|at| at.into_inner().elapsed() >= budget)
            };
            if silent {
                return timed_out("no majority answers the leader; the outcome is unknown");
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
    // Work that needs the voters, given up like a write when no majority answers this leader. What it proposed
    // may still be committed.
    async fn bounded_by_majority<T>(
        &self,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            done = work => done,
            e = self.lost_majority() => Err(e),
        }
    }
    async fn commit_sql_groups(&self) {
        loop {
            self.0.sql_work.notified().await;
            loop {
                let mut queue = self.0.sql_queue.lock().await;
                let len = queue.len().min(SQL_GROUP_SIZE);
                if len == 0 {
                    break;
                }
                let mut batch: Vec<_> = queue.drain(..len).collect();
                drop(queue);
                while !batch.is_empty() {
                    batch.retain(|r| !r.reply.is_closed());
                    if batch.is_empty() {
                        break;
                    }
                    if let Err(e) = self.commit_sql_prefix(&mut batch).await {
                        for r in batch.drain(..) {
                            let _ = r
                                .reply
                                .send(Err(std::io::Error::new(e.kind(), e.to_string())));
                        }
                    }
                }
            }
        }
    }
    async fn commit_sql_prefix(&self, batch: &mut Vec<SqlRequest>) -> Result<()> {
        self.wait_leader_caught_up().await?;
        if batch.iter().any(|r| r.reply.is_closed()) {
            return Ok(());
        }
        let requests = batch.iter().map(|r| r.statements.clone()).collect();
        let (commands, results) = self.0.links.store.prepare_group(requests).await?;
        if batch
            .iter()
            .take(results.len())
            .any(|r| r.reply.is_closed())
        {
            return Ok(());
        }
        if commands.is_empty() {
            let result = results.into_iter().next().expect("nonempty SQL group");
            let _ = batch.remove(0).reply.send(result.map(|rows| (rows, 0)));
            return Ok(());
        }
        // An error here: the Raft core took none of the group, every write of it may be sent again.
        let mut applied = self
            .0
            .raft
            .client_write_many(commands, Default::default())
            .await
            .map_err(not_connected)?;
        // Once the core stopped answering, every write of the group it took may be in the log.
        let mut cut_off = false;
        // An earlier write of the group that was not confirmed (discarded, or its outcome unknown): the writes
        // prepared after it saw it as done, so their own SQL errors may not hold.
        let mut unconfirmed = false;
        for result in results {
            let answer = match result {
                Ok(_) if cut_off => Err(interrupted()),
                Ok(rows) => match applied.next().await {
                    Some(Ok(Ok(response))) => {
                        if !response.response {
                            break;
                        }
                        Ok((rows, response.log_id.index))
                    }
                    Some(Ok(Err(refusal))) => {
                        let e = write_refused(refusal);
                        // The core admits a group as a whole: refused, none of it was appended.
                        if e.kind() == std::io::ErrorKind::WouldBlock {
                            return Err(e);
                        }
                        unconfirmed = true;
                        Err(e)
                    }
                    Some(Err(_)) | None => {
                        cut_off = true;
                        unconfirmed = true;
                        Err(interrupted())
                    }
                },
                // Never proposed: prepared again on its own (WouldBlock is tried again), not failed on the
                // strength of a write that may never commit.
                Err(e) if unconfirmed || cut_off => Err(retry_write(format!(
                    "an earlier write of its group was not confirmed; prepared again ({e})"
                ))),
                Err(e) => Err(e),
            };
            let _ = batch.remove(0).reply.send(answer);
        }
        Ok(())
    }
    pub async fn leave(&self) -> Result<()> {
        // Another voter's leave must not count on this one, which answers until it has handed over. The mark
        // belongs to this call: it ends when the call fails or its caller gives up on it (the future is dropped),
        // and stays once the node has stopped. A node whose leave was retired but not finished is asked again
        // before it stops (`hand_over_and_stop`).
        struct Departing<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for Departing<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        self.0
            .departing
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let departing = Departing(&self.0.departing);
        let left = self.hand_over_and_stop().await;
        if left.is_ok() {
            std::mem::forget(departing);
        }
        left
    }
    // No leave under way on this node.
    pub(super) fn staying(&self) -> bool {
        self.0.departing.load(std::sync::atomic::Ordering::SeqCst) == 0
    }
    async fn hand_over_and_stop(&self) -> Result<()> {
        if self.leader() == Some(self.id()) {
            // Refused here rather than after leadership has moved for nothing.
            self.require_majority_without(self.id(), false, true)
                .await?;
            if let Err(e) = self.hand_over_leadership().await {
                if !matches!(e.kind(), std::io::ErrorKind::NotConnected) {
                    return Err(e);
                }
                // No other voter answers: a live member may become one.
                let _ = timeout(Duration::from_secs(2), self.update_membership()).await;
                self.hand_over_leadership().await?;
            }
        }
        // Removal can retire and drain us before leave is called. Once revoked,
        // we can no longer request retirement from the leader.
        let retired = || self.0.links.store.roster().is_retired(self.id());
        if !retired() {
            let leader = self
                .leader()
                .ok_or_else(|| not_connected("no leader for handoff"))?;
            match self.0.links.get(leader)?.call("retire", &()).await {
                Ok(index) => self.wait_for_retirement(index).await?,
                Err(_) if retired() => (), // A concurrent removal committed first.
                Err(e) => return Err(e),
            }
        }
        self.handoff().await?;
        // The hand-over can take long, and the voters were counted before it: asked again right before this one
        // goes. Refused, it keeps running as a retired voter, and a later leave goes on from here. The voters are
        // those the leader has: this node may not have a change of them yet that a majority already took, so it
        // catches up with the leader before each count.
        let until = Instant::now() + Duration::from_secs(6);
        loop {
            if let Err(e) = self.read_barrier().await {
                // A node the mesh removed gets no read point. Only the leader's own answer that it was removed lets
                // it go without the count (the removal took it out of the voters first); any other failure stands.
                if self.removed_by_leader().await {
                    break;
                }
                return Err(e);
            }
            let refused = self.majority_without(self.id(), false).await;
            if refused.is_ok() {
                break;
            }
            if Instant::now() + Duration::from_millis(500) >= until {
                return refused;
            }
            sleep(Duration::from_millis(500)).await;
        }
        self.stop().await
    }
    // The leader says, once a majority confirmed that it still leads, that this node's key is among the removed
    // (confirm_member answers false; a key it does not know at all is refused, and that is no such answer).
    async fn removed_by_leader(&self) -> bool {
        let Some(leader) = self.leader().filter(|id| *id != self.id()) else {
            return false;
        };
        let answer = timeout(Duration::from_secs(5), async {
            self.0
                .links
                .get(leader)?
                .call::<_, bool>("confirm_member", &())
                .await
        })
        .await;
        matches!(answer, Ok(Ok(false)))
    }
    async fn wait_for_retirement(&self, index: u64) -> Result<()> {
        self.0
            .links
            .store
            .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
            .await
    }
    /// For a remove: the drain started (or going on) in the background; `None` once everything is handed over,
    /// else the rows left and why the last try stopped short.
    pub(super) async fn drain_left(&self, index: u64) -> Result<(Option<u64>, Option<String>)> {
        self.wait_for_retirement(index).await?;
        if self.0.handoff_complete.initialized() {
            return Ok((None, None));
        }
        let start = {
            let mut d = self.0.draining.lock().unwrap();
            !std::mem::replace(&mut d.0, true)
        };
        if start {
            let node = self.clone();
            tokio::spawn(async move {
                let done = node.handoff().await;
                *node.0.draining.lock().unwrap() = (false, done.err().map(|e| e.to_string()));
            });
        }
        let left = self.with_target(|t| t.left_to_drain()).await?;
        let why = self.0.draining.lock().unwrap().1.clone();
        Ok((Some(left), why))
    }
    async fn handoff(&self) -> Result<()> {
        if !self.0.links.store.roster().is_retired(self.id()) {
            return Err(err("handoff requires a committed retirement"));
        }
        self.0
            .handoff_complete
            .get_or_try_init(|| self.drain())
            .await?;
        Ok(())
    }
    async fn drain(&self) -> Result<()> {
        // Serialize the fence with foreground and parity commits. A stale writer
        // cannot receive an acknowledgement for a row arriving after the scan.
        self.with_target(|t| {
            t.draining = true;
            Ok(())
        })
        .await?;
        self.index_standalone_rows().await?;
        let peers: Vec<_> = self
            .live_members()
            .into_iter()
            .filter(|id| *id != self.id())
            .collect();
        join_all(
            peers
                .iter()
                .copied()
                .map(|id| async move { self.0.links.get(id)?.call::<_, ()>("leaving", &()).await }),
        )
        .await;
        // From where an earlier drain of this leave got to: the rows before are kept by a member already.
        let mut slot = self.with_target(|t| t.leave_at()).await?;
        let mut retried = None;
        loop {
            let s = slot;
            let next = self
                .with_target(move |t| Ok(t.batch(s, 1, None)?.pop()))
                .await?;
            let Some((k, record)) = next else {
                self.with_target(|t| t.reset_handover(t.last()?)).await?;
                return Ok(());
            };
            let holders = self.placement_on(
                &record.addr,
                record.node_aliases(),
                record.id(),
                peers.clone(),
                &self.0.links.store.roster(),
            );
            if holders.is_empty() {
                return Err(not_connected("no reachable holder for handoff"));
            }
            let mut deleted_meanwhile = false;
            // A row or a delete is handed over only once a member keeps it: if no holder took it (each released
            // the row on purpose, or failed to store it), the other members are asked in turn. A row that every
            // member asked released on purpose, none failed to take, and this node's application released too
            // (`forget_local` while it hands over: noted, the copy kept until here) is done everywhere: handed over.
            let mut kept = false;
            let (mut released, mut declined) = (0, 0);
            let others: Vec<u64> = peers
                .iter()
                .copied()
                .filter(|p| !holders.contains(p))
                .collect();
            for (i, id) in holders.iter().chain(&others).copied().enumerate() {
                if i >= holders.len() && kept {
                    break;
                }
                match self
                    .0
                    .links
                    .get(id)?
                    .copy_record::<Salvaged>("handoff", &record)
                    .await
                {
                    Ok(Salvaged::Taken) => kept = true,
                    Ok(Salvaged::Elsewhere(e)) if e == crate::stray::RELEASED_HERE => released += 1,
                    Ok(Salvaged::Elsewhere(e)) => {
                        declined += 1;
                        tracing::debug!(id, %e, "member keeps no copy of a handed-over row")
                    }
                    Ok(Salvaged::Refused(e)) => return Err(err(e)),
                    // Deleted since the scan, its file with it: the slot is read again, now as a tombstone.
                    Err(_)
                        if record.path.as_ref().is_some_and(|p| !p.exists())
                            && retried != Some(k) =>
                    {
                        deleted_meanwhile = true;
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            if deleted_meanwhile {
                retried = Some(k);
                continue;
            }
            let id = record.row.id.clone();
            let everywhere = !kept
                && released > 0
                && declined == 0
                && self.with_target(move |t| t.release_wanted(&id)).await?;
            if !kept && !everywhere {
                return Err(not_connected(format!(
                    "no member keeps row {}: handoff is pending",
                    record.row.id
                )));
            }
            slot.pass(k);
            // Handed over up to here: what lies before may be let go and its tombstones expire, also if this
            // leave fails and the node stays retired. Should it be removed instead, it offers everything again.
            self.with_target(move |t| t.set_leave(k)).await?;
            tokio::task::yield_now().await;
        }
    }
    /// How many times since its start a member's word did not check (Trust, `[cluster] verify`): taken all the same
    /// with `warn`, refused with `enforce`. It must stay 0 on every node before a mesh switches to `enforce`.
    pub fn verify_warnings(&self) -> u64 {
        self.0.links.store.verify.warnings()
    }
    /// Whether this node refuses what does not check (`[cluster] verify = "enforce"`).
    pub fn verify_enforced(&self) -> bool {
        self.0.links.store.verify.enforced()
    }
    /// Stop without requesting a leadership transfer.
    pub async fn stop(&self) -> Result<()> {
        self.0.stop.send_replace(true);
        let tasks = std::mem::take(&mut *self.0.tasks.lock().unwrap());
        for t in tasks {
            t.abort();
            let _ = t.await;
        }
        let stopped = self.0.raft.shutdown().await.map_err(err);
        // What this node heard of the others' runs, also in its last moments: saved once it hears no more.
        let store = self.0.links.store.clone();
        let marks = tokio::task::spawn_blocking(move || store.save_peer_marks())
            .await
            .map_err(err)
            .flatten();
        if let Err(e) = &marks {
            tracing::warn!(%e, "marks of other members not saved");
        }
        let checkpoints = std::mem::take(&mut *self.0.checkpoints.lock().unwrap());
        let copier = self.0.append_copier.lock().unwrap().take();
        let writer = self.0.writer.lock().unwrap().take();
        tokio::task::spawn_blocking(move || {
            if let Some(writer) = writer {
                writer.join().expect("stray writer panicked");
            }
            drop((checkpoints, copier));
        })
        .await
        .map_err(err)?;
        stopped?;
        marks
    }
}

// Synchronous hub calls can hand a multi-thread runtime worker back to Tokio.
fn sync_io<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "synchronous database access requires a thread outside the current-thread runtime",
        )),
        Err(_) => work(),
    }
}

// The last read round: its number, and the index it gave or why it failed.
type ReadDone = (u64, std::result::Result<u64, (std::io::ErrorKind, String)>);

fn retry_write(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::WouldBlock, e.to_string())
}

// The Raft core stopped (the node stops, leaves, or found it is an older copy) after it took the entry.
fn interrupted() -> std::io::Error {
    timed_out(
        "the node stopped while the write was being committed; its outcome is unknown, it may be committed",
    )
}

// The leader confirmed it; this node did not apply it in time. Not to be sent again: it ran.
fn confirmed_unapplied(index: u64, e: std::io::Error) -> std::io::Error {
    timed_out(format!(
        "confirmed at log index {index}, but not applied on this node yet ({e}); it ran, do not send it again: a read here sees it after read_barrier succeeds"
    ))
}

// Only a proposal refused before its entry was appended is tried again. An entry discarded later (its log taken
// over by another leader's, or by a snapshot) may be committed already, or still be: running it again could run
// it twice, so its outcome is unknown, as after a lost majority.
fn write_refused(e: openraft::errors::ClientWriteError<C>) -> std::io::Error {
    use openraft::errors::ClientWriteError;
    match e {
        ClientWriteError::ForwardToLeader(fwd) => retry_write(format!("forward to leader: {fwd}")),
        ClientWriteError::LogEntryDiscarded(fwd) => timed_out(format!(
            "log entry discarded on leader change; the outcome is unknown, it may be committed: {fwd}"
        )),
        other => err(other),
    }
}

fn attached(dir: &Path) -> Result<Connection> {
    let c = Connection::open_in_memory().map_err(err)?;
    stable_plans(&c)?;
    for (name, file) in [
        ("synchronized", "app.db"),
        ("stray", "stray.db"),
        ("local", "local.db"),
    ] {
        let path = dir.join(file);
        let path = path.to_str().ok_or_else(|| err("non-UTF8 path"))?;
        let uri = if name == "synchronized" {
            format!(
                "file:{}?mode=ro",
                path.replace('%', "%25")
                    .replace('?', "%3F")
                    .replace('#', "%23")
            )
        } else {
            path.to_owned()
        };
        c.execute(&format!("ATTACH DATABASE ? AS {name}"), [uri])
            .map_err(err)?;
    }
    c.execute_batch(
        "PRAGMA busy_timeout=5000;
         PRAGMA local.synchronous=NORMAL;
         PRAGMA stray.synchronous=NORMAL;
         PRAGMA wal_autocheckpoint=0;",
    )
    .map_err(err)?;
    Ok(c)
}

/// How often the stray writer looks what `append.db` needs, and its shortest pause between two steps of it.
const TEND_EVERY: Duration = Duration::from_secs(1);
const TEND_PAUSE: Duration = Duration::from_millis(5);

/// How long the stray writer waits after the first of a few foreground writes before it commits them (group commit).
const GROUP_WAIT: Duration = Duration::from_millis(2);

/// Plans that do not depend on the values bound (SQLite's query planner stability guarantee): else a statement whose
/// plan SQLite judged by a bound value is prepared again for every new value, which was half of all SQLite time.
pub(crate) fn stable_plans(c: &Connection) -> Result<()> {
    c.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG,
        true,
    )
    .map_err(err)?;
    Ok(())
}

fn packet_reader(stream: tonic::Streaming<Packet>) -> impl tokio::io::AsyncBufRead + Unpin {
    use futures_util::TryStreamExt;
    tokio_util::io::StreamReader::new(
        stream
            .map_ok(|p| tonic::codegen::Bytes::from(p.data))
            .map_err(crate::status_err),
    )
}
pub(crate) const OLD_COPY: &str = "this data dir is an older copy of this node's, members know a later state of it: remove this member and join with an empty data dir and a new key";
// A copy of the data dir taken while the node ran is found out once the others have heard of a later mark.
const MARK_INTERVAL: Duration = Duration::from_secs(30);
const REMOVED: &str = "removed from the mesh; a removed key never joins again: join with an empty data dir, a new node key and a new authorization";
// Why the leader refuses a key it knew: Raft counts on the log and the vote of everyone who ever took part.
const WAS_MEMBER: &str = "this key was a member: a removed node, or one whose disk or key is gone, joins with an empty data dir, a new node key (murmur node-key new) and a new authorization";
// A member's refusal of what a node removed too long ago still holds.
const TOO_LATE: &str = "removed more than 23 hours ago: rows deleted since then would come back";
/// A member's refusal of what a removed node hands over because its return window is over: typed, so that no
/// other error that happens to say the same can count as one, also when it comes over the wire.
#[derive(Debug)]
pub(crate) struct TooLate;
impl std::fmt::Display for TooLate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(TOO_LATE)
    }
}
impl std::error::Error for TooLate {}
pub(crate) fn too_late() -> std::io::Error {
    std::io::Error::other(TooLate)
}
pub(crate) fn is_too_late(e: &std::io::Error) -> bool {
    e.get_ref().is_some_and(|inner| inner.is::<TooLate>())
}
// What one offer of rows to the members came to.
struct Offer {
    // Refused for good by a member: by index, with why.
    refused: Vec<(usize, String)>,
    // Kept by no member that answered, for now.
    left: Vec<usize>,
}
/// A member's answer for one row a removed node hands over.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) enum Salvaged {
    /// Stored here, or deleted here already: in the mesh's hands now.
    Taken,
    /// Contradicts the row with that id: no member can take it.
    Refused(String),
    /// Not taken here (released here on purpose, a busy disk, a node handing off): offer it to another member.
    Elsewhere(String),
}
/// Seconds a join keeps trying while the mesh has no leader to take it (an election, a restarting member).
// Within JOIN_RETRY_SECS, so that the same authorization still answers a join tried again after this.
const JOIN_PATIENCE: Duration = Duration::from_secs(60);

fn join_retryable(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(
        e.kind(),
        NotConnected | TimedOut | WouldBlock | ConnectionRefused | ConnectionReset
    ) || e.to_string().contains("has to forward request")
}

// Seeds are alternate endpoints, not trust anchors. Authenticate each against
// an admitted key before accepting its committed membership information.
async fn refresh_roster(
    cfg: &Config,
    me: &crate::Peer,
    identity: &crate::auth::Identity,
    store: &Store,
) -> Result<BTreeSet<u64>> {
    let saved = store.roster();
    let mut endpoints = Vec::new();
    for seed in &cfg.cluster.seeds {
        if let Ok(addrs) = tokio::net::lookup_host(seed).await {
            endpoints.extend(addrs.filter(|addr| *addr != me.addr));
        }
    }
    let mut contacts = Vec::new();
    for peer in saved.peers.values().filter(|p| p.id != me.id) {
        let mut addresses = endpoints.iter().copied().collect::<BTreeSet<_>>();
        addresses.insert(peer.addr);
        for addr in addresses {
            let mut p = peer.clone();
            p.addr = addr;
            contacts.push(p);
        }
    }
    let replies = join_all(contacts.into_iter().map(|p| async move {
        let reply = timeout(Duration::from_secs(2), async {
            let mut link = Link::new(&p, identity)?;
            link.store = Some(store.clone());
            link.call::<_, Option<(crate::synchronized::Roster, u64)>>("membership", &())
                .await
        })
        .await
        .ok()?
        .ok()?;
        Some((p.id, reply))
    }))
    .await;
    let mut newest = None;
    let mut contacted = BTreeSet::new();
    // The newest member list that says "removed", and the newest one that lists this node with its key.
    let (mut denied, mut listed) = (None, None);
    for (id, reply) in replies.into_iter().flatten() {
        contacted.insert(id);
        let Some((roster, index)) = reply else {
            // A refusal names its member list too.
            denied = denied.max(Some(store.version_of(id)));
            continue;
        };
        if roster.peers.get(&me.id).is_some_and(|p| p.key == me.key) {
            listed = listed.max(Some(roster.version()));
        }
        if newest.as_ref().is_none_or(|(_, i)| index > *i) {
            newest = Some((roster, index));
        }
    }
    // A member that has not yet applied a later admission still says "removed", and one that has not yet applied
    // the removal still lists this node: the later of the two lists is the word. Otherwise the leader decides, as
    // every start must ask it.
    if let Some(denied) = denied
        && listed.is_none_or(|listed| denied > listed)
    {
        return Err(refused(REMOVED));
    }
    if let Some((roster, index)) = newest {
        let store = store.clone();
        tokio::task::spawn_blocking(move || {
            if index >= store.membership_index()? {
                store.seed(roster, Some(index))?;
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(err)??;
    }
    Ok(contacted)
}

fn incoming(
    socket: TcpListener,
    tls: tokio_rustls::TlsAcceptor,
) -> impl futures_util::Stream<Item = Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>>
{
    use futures_util::StreamExt;
    tokio_stream::wrappers::TcpListenerStream::new(socket)
        .then(|result| async {
            if result.is_err() {
                sleep(Duration::from_millis(200)).await;
            }
            result
        })
        .map(move |tcp| {
            let tls = tls.clone();
            async move {
                let tcp = tcp?;
                crate::mesh::configure_tcp(&tcp)?;
                timeout(Duration::from_secs(5), tls.accept(tcp))
                    .await
                    .map_err(timed_out)?
            }
        })
        .buffer_unordered(128)
        .filter_map(|r| async move { r.ok().map(Ok) })
}
impl Node {
    async fn update_membership(&self) -> Result<()> {
        let _guard = self.0.membership_lock.lock().await;
        let peers: Vec<crate::Peer> = self
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .cloned()
            .collect();
        let mut m = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        let mut added_learner = false;
        for p in &peers {
            if m.membership().get_node(&p.id).is_none() {
                self.0
                    .raft
                    .add_learner(p.id, BasicNode::new(p.addr.to_string()), false)
                    .await
                    .map_err(err)?;
                added_learner = true;
            }
        }
        if added_learner {
            m = self
                .0
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
        }
        let (voters, retain) = choose_voters(
            &m.membership().voter_ids().collect(),
            &peers,
            &self.live_members(),
            self.0.cfg.cluster.voters,
        );
        if !voters.is_empty() && voters != m.membership().voter_ids().collect() {
            self.0
                .raft
                .change_membership(voters, retain)
                .await
                .map_err(err)?;
        }
        // A leader that is no voter (it made itself a learner as the only voter, and was cut short before it handed
        // over) leads on until it hands over: to a live voter of the committed set, chosen by the clock, so that one
        // that does not take it is not asked for ever.
        let next = {
            let live = self.live_members();
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow_watched();
            let committed = m.committed_membership_config.membership();
            let voters: Vec<u64> = committed
                .voter_ids()
                .filter(|id| live.contains(id))
                .collect();
            (committed.get_joint_config().len() == 1
                && !committed.voter_ids().any(|id| id == self.id())
                && !voters.is_empty())
            .then(|| voters[crate::auth::now() as usize % voters.len()])
        };
        if let Some(next) = next {
            self.0
                .raft
                .trigger()
                .transfer_leader(next)
                .await
                .map_err(err)?;
        }
        Ok(())
    }
    /// Set a member's role and markers with an operator authorization for its key and name (`Grant::role`,
    /// `Grant::markers`), issued after the one that set them before (`murmur authorize ... --role`, no `--via`
    /// needed; `murmur grant <file>`). Sent on to the leader, which checks it with the operator keys it pins and writes
    /// it to the log. A voter made a learner leaves the voters at once, if the voters now and after the change keep a
    /// majority that answers; a member made a voter or `auto` takes the next free seat. Repeating the same
    /// authorization is answered as done.
    pub async fn apply_grant(&self, authorization: &crate::auth::Authorization) -> Result<()> {
        let leader = self
            .leader()
            .ok_or_else(|| retry_write("leader election in progress"))?;
        if leader == self.id() {
            self.change_grant(authorization).await?;
        } else {
            let index: u64 = self
                .0
                .links
                .get(leader)?
                .call_once("grant", authorization)
                .await?;
            self.0
                .links
                .store
                .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
                .await
                .map_err(|e| confirmed_unapplied(index, e))?;
        }
        // For this node itself: kept as the authorization it shows in its certificate from its next start on
        // (Trust), as one it joined with. So a member that joined before the members checked them gets one.
        let own = authorization.verify(&crate::auth::Trust::of(&self.0.cfg)?)?;
        if own.node == self.0.peer.key && own.name == self.0.peer.name {
            let (store, authorization) = (self.0.links.store.clone(), authorization.clone());
            tokio::task::spawn_blocking(move || store.set_credential(&authorization))
                .await
                .map_err(err)??;
        }
        Ok(())
    }
    // At the leader: returns the index through which the change is in the log.
    pub(super) async fn change_grant(
        &self,
        authorization: &crate::auth::Authorization,
    ) -> Result<u64> {
        if self.leader() != Some(self.id()) {
            return Err(retry_write("forward to leader: not the leader"));
        }
        let grant = authorization.verify(&crate::auth::Trust::of(&self.0.cfg)?)?;
        let voter = |id| {
            self.0
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .voter_ids()
                .any(|v| v == id)
        };
        let member = |roster: &Roster| -> Result<crate::Peer> {
            let peer = roster
                .peers
                .values()
                .find(|p| p.key == grant.node)
                .cloned()
                .ok_or_else(|| not_found("no member has the node key of this authorization"))?;
            if peer.name != grant.name {
                return Err(refused(format!(
                    "the authorization is for name {:?}, the member with that key is {:?}",
                    grant.name, peer.name
                )));
            }
            Ok(peer)
        };
        let roster = self.0.links.store.roster();
        let peer = member(&roster)?;
        // The same authorization again (its answer was lost): done already.
        if peer.role == grant.role
            && peer.markers == grant.markers
            && roster.role_issued(peer.id) == grant.issued
        {
            return Ok(roster.version());
        }
        if grant.issued <= roster.role_issued(peer.id) {
            return Err(refused(
                "the member's role and markers were set by an authorization issued later than (or at the same second as) this one; sign a new one",
            ));
        }
        if grant.expires <= crate::auth::now() {
            return Err(refused("the authorization has expired"));
        }
        crate::config::check_markers(&grant.markers)?;
        if grant.role == crate::Role::Learner && voter(peer.id) {
            self.require_demotion(&roster, peer.id).await?;
            if peer.id == self.id() {
                // As for a remove of the leader: refused here rather than after leadership has moved for nothing,
                // then another voter takes over and makes the change. The only voter makes it itself, and steps
                // down once the voters after it have taken it.
                match self.hand_over_leadership().await {
                    Ok(next) => {
                        return self
                            .0
                            .links
                            .get(next)?
                            .call_once("grant", authorization)
                            .await;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotConnected => (),
                    Err(e) => return Err(e),
                }
            }
        }
        let written = {
            let _guard = self
                .bounded_by_majority(async { Ok(self.0.membership_lock.lock().await) })
                .await?;
            // Asked again under the lock: a removal or another change may have come between.
            let roster = self.0.links.store.roster();
            let peer = member(&roster)?;
            if grant.issued <= roster.role_issued(peer.id) {
                return Err(refused(
                    "the member's role or markers changed meanwhile; sign a new authorization",
                ));
            }
            self.client_write_classified(Command::Grant {
                id: peer.id,
                key: peer.key,
                role: grant.role,
                markers: grant.markers.clone(),
                issued: grant.issued,
            })
            .await?
        };
        if !written.response {
            return Err(refused(
                "the member's role or markers changed meanwhile, or it was removed",
            ));
        }
        tracing::info!(member = %grant.name, role = %grant.role, markers = ?grant.markers, "grant applied");
        // A demoted voter leaves the voters now, and a free seat is taken: the leader's own round would do it too,
        // within seconds.
        self.bounded_by_majority(self.update_membership()).await?;
        self.0.membership_work.notify_one();
        // The only voter made itself a learner: Raft lets it lead on, the new voter hearing its heartbeats and
        // never standing, and the leader would sit where no voter is. It hands over now.
        if !voter(self.id()) && self.leader() == Some(self.id()) {
            self.hand_over_leadership().await?;
        }
        Ok(written.log_id.index)
    }
    // A voter made a learner leaves the voters, and a live member may take its seat in the same change. The voters
    // of now and those after it must each have a majority that answers (and stays), or the change could neither be
    // completed nor taken back.
    async fn require_demotion(&self, roster: &Roster, id: u64) -> Result<()> {
        let configs = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_joint_config()
            .clone();
        if configs.len() > 1 {
            return Err(err(
                "refused: a change of the voters is under way; try again once it has ended",
            ));
        }
        let now: BTreeSet<u64> = configs.iter().flatten().copied().collect();
        let mut peers: Vec<crate::Peer> = roster.peers.values().cloned().collect();
        for p in peers.iter_mut().filter(|p| p.id == id) {
            p.role = crate::Role::Learner;
        }
        let (next, _) = choose_voters(
            &now,
            &peers,
            &self.live_members(),
            self.0.cfg.cluster.voters,
        );
        let name = |id: &u64| {
            roster
                .peers
                .get(id)
                .map_or(id.to_string(), |p| p.name.clone())
        };
        if next.is_empty() {
            return Err(err(format!(
                "refused: {} is the only voter and no live member may take its seat; first make another member \
                 voter or auto (with a seat free: cluster.voters), or remove it",
                name(&id)
            )));
        }
        let all: Vec<u64> = now.union(&next).copied().collect();
        let answers = join_all(all.iter().map(|&voter| async move {
            let up = if voter == self.id() {
                self.staying()
            } else {
                timeout(Duration::from_secs(1), async {
                    self.0
                        .links
                        .get(voter)?
                        .call::<_, bool>("staying", &())
                        .await
                })
                .await
                .is_ok_and(|r| r.is_ok_and(|staying| staying))
            };
            (voter, up)
        }))
        .await;
        for (set, when) in [(&now, "now"), (&next, "after the change")] {
            let up = set
                .iter()
                .filter(|v| answers.contains(&(**v, true)))
                .count();
            if up <= set.len() / 2 {
                let down: Vec<_> = set
                    .iter()
                    .filter(|v| !answers.contains(&(**v, true)))
                    .map(name)
                    .collect();
                return Err(err(format!(
                    "refused: only {up} of the {} voters {when} answer, a majority is {}; first bring back {}",
                    set.len(),
                    set.len() / 2 + 1,
                    down.join(", ")
                )));
            }
        }
        Ok(())
    }
    // A join as a member received it: the record names the key its certificate showed and is signed by that key,
    // and an operator key this node pins authorized exactly that key, under that name and in that role, for this
    // mesh. Returns the authorization's token and its grant, whose expiry only a new admission must be within.
    pub(super) fn check_join(
        &self,
        request: &JoinRequest,
    ) -> Result<(Vec<u8>, crate::auth::Grant)> {
        let (peer, public, signature, authorization) = request;
        if peer.id != crate::auth::node_id(&peer.key)
            || crate::auth::key_id(public) != peer.key
            || !crate::auth::signed(public, peer, signature)
        {
            return Err(refused("identity mismatch"));
        }
        let grant = authorization.grant_for(
            &crate::auth::Trust::of(&self.0.cfg)?,
            &peer.key,
            &peer.name,
        )?;
        if grant.role != peer.role {
            return Err(refused(format!(
                "the join authorization is for role {}, not {}",
                grant.role, peer.role
            )));
        }
        if grant.markers != peer.markers {
            return Err(refused(format!(
                "the join authorization is for markers {:?}, not {:?}",
                grant.markers, peer.markers
            )));
        }
        crate::config::check_markers(&grant.markers)?;
        Ok((authorization.token()?, grant))
    }
    async fn admit(
        &self,
        peer: crate::Peer,
        token: Vec<u8>,
        grant: crate::auth::Grant,
    ) -> Result<(crate::synchronized::Roster, u64)> {
        let (expires, issued) = (grant.expires, grant.issued);
        // The lock may be held by a membership change that waits for voters that are gone.
        let _guard = self
            .bounded_by_majority(async { Ok(self.0.membership_lock.lock().await) })
            .await?;
        let roster = self.0.links.store.roster();
        let now = crate::auth::now();
        // Raft counts on the log and the vote of everyone who ever took part: a key that is a voter, or that this
        // leader has replicated to, has run, whatever else says it has not. Checked before the retry below: a new
        // leader may know the admission and the voters but never have heard the node run itself.
        let (voter, replicated) = {
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow_watched();
            (
                m.membership_config
                    .membership()
                    .voter_ids()
                    .any(|id| id == peer.id),
                m.replication
                    .as_ref()
                    .and_then(|r| r.get(&peer.id))
                    .is_some_and(Option::is_some),
            )
        };
        // Admitted already: the same join tried again after its answer was lost (the same authorization, within
        // minutes, no voter, not replicated to, and nobody here has heard the node run) gets the same answer as
        // the first time.
        if !voter
            && !replicated
            && roster.peers.get(&peer.id).is_some_and(|member| {
                member.key == peer.key && member.name == peer.name && member.addr == peer.addr
            })
            && !roster.is_retired(peer.id)
            && roster.same_admission(peer.id, &token, now)
            && !self.0.links.store.has_run(peer.id)
        {
            return self.0.links.store.admission_async().await;
        }
        // A key that was ever a member never joins again. Replication and voters are only further evidence: they
        // reset with a change of leader.
        if roster.peers.values().any(|m| m.key == peer.key)
            || roster.removed.contains(&peer.key)
            || voter
            || replicated
        {
            return Err(refused(WAS_MEMBER));
        }
        // An expired authorization admits no new node; it changes nothing else.
        if expires <= now {
            return Err(refused("the join authorization has expired"));
        }
        if let Some(old) = roster
            .peers
            .values()
            .find(|p| p.name == peer.name && roster.is_retired(p.id))
        {
            // A graceful leave keeps its offline member visible until removal or replacement.
            // Use the normal drain and Raft removal before granting the name to a new key.
            if old.id != peer.id
                && !roster
                    .peers
                    .values()
                    .any(|p| p.id == peer.id || (p.id != old.id && p.addr == peer.addr))
            {
                // Its ping and drain take their own time; a lost majority must not keep the admission waiting for
                // them. Cut short, a later try goes on from where it got.
                self.bounded_by_majority(self.remove_registered(old.id))
                    .await?;
            }
        }
        let signature = self.0.links.identity.sign(&peer)?;
        if !self
            .write(Command::Admitted {
                peer,
                signature,
                signer: self.id(),
                signer_key: self.0.links.identity.public_key().to_vec(),
                token,
                admitted: now,
                issued,
            })
            .await?
        {
            // The name or address taken meanwhile, or the key a member: the same join cannot succeed.
            return Err(refused(
                "the name or address is another member's, or this key was a member",
            ));
        }
        let (members, live, removals) = self.other_members();
        self.with_target(move |t| t.note_members(&members, &live, &removals))
            .await?;
        self.0.membership_work.notify_one();
        tracing::info!("member joined");
        self.0.links.store.admission_async().await
    }
    /// Remove the member of this name. The name is resolved here to the member's id and admission (as `members`
    /// reports them), and the remove acts on that admission only: a retry within this call cannot hit a later node
    /// that took the name, nor the same node admitted again. After `TimedOut`, check `members` and repeat with
    /// `remove_id` and the id and generation meant.
    pub async fn remove(&self, name: &str) -> Result<()> {
        let roster = self.0.links.store.roster();
        let found = roster.peers.values().find(|p| p.name == name);
        self.remove_target(RemoveTarget {
            name: Some(name.to_owned()),
            id: found.map(|p| p.id),
            generation: found.map(|p| roster.generation(p.id)),
        })
        .await
    }
    /// Remove the member with this id, as admitted at `generation` (`Member::generation`). Safe to repeat: once that
    /// admission is removed, a repeat finds no such member, also when the same node was admitted again meanwhile.
    pub async fn remove_id(&self, id: u64, generation: u64) -> Result<()> {
        self.remove_target(RemoveTarget {
            name: None,
            id: Some(id),
            generation: Some(generation),
        })
        .await
    }
    async fn remove_target(&self, target: RemoveTarget) -> Result<()> {
        let leader = self
            .leader()
            .ok_or_else(|| retry_write("leader election in progress"))?;
        let itself = target.id == Some(self.id())
            || target.id.is_none() && target.name.as_deref() == Some(self.0.peer.name.as_str());
        if leader == self.id() {
            self.remove_member(&target).await?;
        } else {
            let index = self
                .0
                .links
                .get(leader)?
                .call_once("remove", &target)
                .await?;
            if !itself {
                self.0
                    .links
                    .store
                    .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
                    .await
                    .map_err(|e| confirmed_unapplied(index, e))?;
            }
        }
        Ok(())
    }
    async fn retire_member(&self, id: u64) -> Result<u64> {
        let roster = self.0.links.store.roster();
        let heir = if roster.is_retired(id) {
            roster.resolve_id(id)
        } else {
            self.members()
                .into_iter()
                .filter(|m| m.id != id && m.live && !roster.is_retired(m.id))
                // Not always the same one: an heir holds a copy of every row addressed to whom it stands in for.
                .min_by_key(|m| (roster.inherited(m.id), m.name.clone()))
                .map(|m| m.id)
        }
        .ok_or_else(|| not_connected("no successor"))?;
        let response = self
            .client_write_classified(Command::Retire { id, heir })
            .await?;
        if !response.response {
            return Err(retry_write("membership changed during retirement"));
        }
        Ok(response.log_id.index)
    }

    async fn remove_member(&self, target: &RemoveTarget) -> Result<u64> {
        if target.name.is_none() && target.id.is_none() {
            return Err(err("a remove names a member"));
        }
        let known = self.0.links.store.roster();
        if let Some(peer) = known.peers.values().find(|p| target.names(&known, p)) {
            // The leader itself, for example a voter elected after a remove of it was cut short: another voter
            // takes over and removes it.
            if peer.id == self.id() {
                // Refused here rather than after leadership has moved for nothing.
                self.require_majority_without(peer.id, true, true).await?;
                let next = self.hand_over_leadership().await?;
                // Sent on: once it may have left, a lost answer is an unknown outcome (TimedOut), never "not run";
                // and it names this node's id, so that it can only ever remove this node.
                let onward = RemoveTarget {
                    name: target.name.clone(),
                    id: Some(peer.id),
                    generation: Some(known.generation(peer.id)),
                };
                return self.0.links.get(next)?.call_once("remove", &onward).await;
            }
            self.require_majority_without(peer.id, true, true).await?;
        }
        let _guard = self
            .bounded_by_majority(async { Ok(self.0.membership_lock.lock().await) })
            .await?;
        let roster = self.0.links.store.roster();
        let peer = roster
            .peers
            .values()
            .find(|p| target.names(&roster, p))
            .cloned()
            .ok_or_else(|| not_found(target.missing()))?;
        self.remove_registered(peer.id).await
    }

    async fn hand_over_leadership(&self) -> Result<u64> {
        let others: Vec<u64> = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .filter(|id| *id != self.id())
            .collect();
        // Voters that answer now and stay, not those merely not missed for long enough.
        let staying = join_all(others.iter().map(|&id| async move {
            let answer = timeout(Duration::from_secs(1), async {
                self.0.links.get(id)?.call::<_, bool>("staying", &()).await
            })
            .await;
            matches!(answer, Ok(Ok(true))).then_some(id)
        }))
        .await;
        let mut tried = false;
        for next in staying.into_iter().flatten() {
            if let Some(leader) = self.leader().filter(|id| *id != self.id()) {
                return Ok(leader);
            }
            tried = true;
            self.0
                .raft
                .trigger()
                .transfer_leader(next)
                .await
                .map_err(err)?;
            let moved = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(leader) = self.leader().filter(|id| *id != self.id()) {
                        return leader;
                    }
                    sleep(Duration::from_millis(25)).await
                }
            })
            .await;
            if let Ok(leader) = moved {
                return Ok(leader);
            }
        }
        if tried {
            Err(timed_out("no other voter took over leadership"))
        } else {
            Err(not_connected("no other voter to take over"))
        }
    }
    // Asks the voters now. A change whose new voters cannot confirm it can neither be completed nor taken back.
    // `removed`: the node also stops being a voter; after a leave it still counts as one that is down.
    // `wait`: outside the membership lock, so that a node that has just joined can become a voter meanwhile; for
    // a few seconds, so that a leave's request to the leader has its answer before it times out.
    async fn require_majority_without(&self, id: u64, removed: bool, wait: bool) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(if wait { 6 } else { 0 });
        loop {
            let refused = self.majority_without(id, removed).await;
            if refused.is_ok() || Instant::now() + Duration::from_millis(500) >= until {
                return refused;
            }
            sleep(Duration::from_millis(500)).await;
        }
    }
    async fn majority_without(&self, id: u64, removed: bool) -> Result<()> {
        let configs = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_joint_config()
            .clone();
        let voters: BTreeSet<u64> = configs.iter().flatten().copied().collect();
        if !voters.contains(&id) {
            return Ok(());
        }
        // Between two sets of voters each must have its majority; one count over both of them can hold while one
        // set has none. Such a change ends in moments, or stays because its new voters do not answer.
        if configs.len() > 1 {
            return Err(err(
                "refused: a change of the voters is under way; try again once it has ended",
            ));
        }
        let roster = self.0.links.store.roster();
        let answers = join_all(voters.iter().map(|&voter| async move {
            let up = if voter == self.id() {
                // Asked of this node too: a voter that is leaving does not count on itself either.
                self.staying()
            } else {
                timeout(Duration::from_secs(1), async {
                    self.0
                        .links
                        .get(voter)?
                        .call::<_, bool>("staying", &())
                        .await
                })
                .await
                .is_ok_and(|r| r.is_ok_and(|staying| staying))
            };
            (voter, up)
        }))
        .await;
        let reachable = |id: &u64| answers.contains(&(*id, true));
        let rest: Vec<u64> = voters.iter().copied().filter(|v| *v != id).collect();
        let up = rest.iter().filter(|v| reachable(v)).count();
        let set = if removed { rest.len() } else { voters.len() };
        // The present voters confirm the change too.
        let now = up + usize::from(reachable(&id));
        if up > set / 2 && (!removed || now > voters.len() / 2) {
            return Ok(());
        }
        let name = |id: &u64| {
            roster
                .peers
                .get(id)
                .map_or(id.to_string(), |p| p.name.clone())
        };
        if up > set / 2 {
            // The voters left would do; the present ones must agree to the change, and too few answer.
            let down: Vec<_> = voters.iter().filter(|v| !reachable(v)).map(name).collect();
            return Err(err(format!(
                "refused: only {now} of the {} voters answer, a majority is {}; first bring back {}",
                voters.len(),
                voters.len() / 2 + 1,
                down.join(", "),
            )));
        }
        let down: Vec<_> = rest.iter().filter(|v| !reachable(v)).map(name).collect();
        let next = if down.is_empty() {
            "first let another node become a voter".into()
        } else {
            format!("first bring back or remove {}", down.join(", "))
        };
        Err(err(format!(
            "refused: without {} only {up} of {set} voters would be reachable, a majority is {}; {next}",
            name(&id),
            set / 2 + 1,
        )))
    }

    // Caller holds membership_lock across drain, revocation and any subsequent admission.
    /// Has the retired member `id` hand over what it holds, and waits while it does: as long as the rows left go down
    /// (said in the log as they do), without a deadline; refused once they have not for `DRAIN_STALL`, with how
    /// many are left and why. A member of a version without progress is asked as before, in one call.
    async fn drain_member(&self, id: u64, link: &Link, index: u64) -> Result<()> {
        let mut best = (u64::MAX, Instant::now());
        loop {
            // The member is retired already: a lost answer is an unknown outcome (TimedOut), not "not run". The
            // remove goes on from here when repeated.
            let state = link
                .call_once::<_, (Option<u64>, Option<String>)>("drain_left", &index)
                .await;
            match state {
                Ok((None, _)) => return Ok(()),
                Ok((Some(left), why)) => {
                    if left < best.0 {
                        if best.0 != u64::MAX {
                            tracing::info!(member = id, left, "draining: rows still to hand over");
                        }
                        best = (left, Instant::now());
                    } else if best.1.elapsed() >= DRAIN_STALL {
                        return Err(not_connected(format!(
                            "the member hands over nothing more ({left} rows left for {} s){}; remove it again \
                             once that is fixed",
                            DRAIN_STALL.as_secs(),
                            why.map(|w| format!(": {w}")).unwrap_or_default()
                        )));
                    }
                    sleep(DRAIN_POLL).await;
                }
                // A member of a version without drain_left: its drain in one call, as before.
                Err(e) if e.to_string().contains("unknown method") => {
                    return link.call_once::<_, ()>("drain", &index).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
    async fn remove_registered(&self, id: u64) -> Result<u64> {
        if id == self.id() {
            return Err(err("transfer leadership before removing this node"));
        }
        self.require_majority_without(id, true, false).await?;
        let index = self.retire_member(id).await?;
        // A reachable member can still own the only copy. Drain it before revocation.
        let link = self.0.links.get(id)?;
        match link.call::<_, ()>("ping", &()).await {
            Ok(()) => self.drain_member(id, &link, index).await?,
            Err(e) if is_transport_error(&e) => (),
            Err(e) => return Err(e),
        }
        // The drain can take long, and a voter can go meanwhile: asked again right before the change that needs
        // them. Refused, the node stays a retired voter, and a later remove goes on from here.
        self.require_majority_without(id, true, false).await?;
        let current = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        if current.membership().voter_ids().any(|voter| voter == id) {
            let voters: BTreeSet<_> = current
                .membership()
                .voter_ids()
                .filter(|voter| *voter != id)
                .collect();
            self.bounded_by_majority(async {
                self.0
                    .raft
                    .change_membership(voters, false)
                    .await
                    .map_err(err)
            })
            .await?;
        }
        self.bounded_by_majority(async {
            self.0
                .raft
                .change_membership(
                    openraft::impls::ChangeMembers::RemoveNodes(BTreeSet::from([id])),
                    false,
                )
                .await
                .map_err(err)
        })
        .await?;
        let removed = self
            .client_write_classified(Command::Removal {
                id,
                at: crate::auth::now(),
            })
            .await?;
        if !removed.response {
            return Err(err("member already removed"));
        }
        // From now on its copies are those of a removed node.
        let (members, live, removals) = self.other_members();
        self.with_target(move |t| t.note_members(&members, &live, &removals))
            .await?;
        self.0.links.evict(id);
        self.0.links.reset_channel(id);
        Ok(removed.log_id.index)
    }
}

/// The voters: those of now that are still members and may vote (a learner-only member leaves them), then free seats
/// up to `seats` for live members, `voter` before `auto`; among them the one whose zone holds the fewest seats yet
/// (a zone without a seat first), then id order: seats spread over zones, so that the loss of one zone takes no
/// majority when another choice exists. A learner-only member never gets one. A voter that is down keeps its seat,
/// and no seat is taken away to spread them. Also whether members leaving the voters stay as learners (`retain`):
/// yes when they are all still members (demoted), no when one was removed.
fn choose_voters(
    current: &BTreeSet<u64>,
    peers: &[crate::Peer],
    live: &[u64],
    seats: usize,
) -> (BTreeSet<u64>, bool) {
    let role = |id: &u64| peers.iter().find(|p| p.id == *id).map(|p| p.role);
    let mut voters: BTreeSet<u64> = current
        .iter()
        .copied()
        .filter(|id| role(id).is_some_and(|r| r != crate::Role::Learner))
        .collect();
    let zone = |id: &u64| {
        peers
            .iter()
            .find(|p| p.id == *id)
            .map_or("", |p| p.zone.as_str())
    };
    for wanted in [crate::Role::Voter, crate::Role::Auto] {
        let mut pool: Vec<&crate::Peer> = peers
            .iter()
            .filter(|p| p.role == wanted && live.contains(&p.id) && !voters.contains(&p.id))
            .collect();
        while voters.len() < seats && !pool.is_empty() {
            // The first (in id order) of those whose zone holds the fewest seats now.
            let held = |z: &str| voters.iter().filter(|v| zone(v) == z).count();
            let next = (0..pool.len())
                .min_by_key(|&i| held(&pool[i].zone))
                .expect("not empty");
            voters.insert(pool.remove(next).id);
        }
    }
    let retain = current
        .iter()
        .filter(|id| !voters.contains(id))
        .all(|id| role(id).is_some());
    (voters, retain)
}

/// Whom a remove means: a member by name, by id, or both (then both must match).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct RemoveTarget {
    name: Option<String>,
    id: Option<u64>,
    generation: Option<u64>,
}
impl RemoveTarget {
    fn names(&self, roster: &Roster, p: &crate::Peer) -> bool {
        self.id.is_none_or(|id| p.id == id)
            && self.name.as_ref().is_none_or(|name| p.name == *name)
            && self.generation.is_none_or(|g| roster.generation(p.id) == g)
    }
    fn missing(&self) -> String {
        if self.generation.is_some() && self.id.is_some() {
            return "no such member of that admission: removed already, or removed and admitted again since".into();
        }
        match (&self.name, self.id) {
            (Some(name), Some(_)) => format!(
                "no member {name} with that key: removed already, or the name is another node's now"
            ),
            (_, Some(id)) => format!("no member with id {id}: removed already"),
            _ => "unknown member".into(),
        }
    }
}

fn unqualify_row(mut row: Row) -> Result<Row> {
    row.id = row
        .id
        .split_once('\0')
        .ok_or_else(|| err("invalid table row id"))?
        .1
        .to_owned();
    Ok(row)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn founding_a_mesh_requires_explicit_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = crate::test_listen();
    cfg.cluster.seeds.clear();

    // No key: it is made on the machine first, not by a start.
    let error = Node::start(cfg.clone())
        .await
        .err()
        .expect("node without a key started");
    assert!(error.to_string().contains("murmur node-key new"), "{error}");
    assert!(!dir.path().join("node.key").exists());
    crate::auth::new_node_key(&dir.path().join("node.key")).unwrap();
    let error = Node::start(cfg.clone())
        .await
        .err()
        .expect("empty node started");
    assert_eq!(
        error.to_string(),
        format!(
            "no mesh in {}: join one with an operator authorization, or found a new mesh explicitly (murmur start --new-mesh / Node::found)",
            dir.path().display()
        )
    );
    let meta = Connection::open(dir.path().join("synchronized.db")).unwrap();
    assert!(
        !meta
            .prepare("SELECT 1 FROM raft_meta WHERE key='roster'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    drop(meta);

    let node = Node::found(cfg.clone()).await.unwrap();
    let id = node.id();
    cfg.node.listen = node.0.peer.addr;
    node.stop().await.unwrap();

    let error = Node::found(cfg.clone())
        .await
        .err()
        .expect("existing mesh refounded");
    assert_eq!(
        error.to_string(),
        "data dir already belongs to a mesh; use start"
    );
    let node = Node::start(cfg).await.unwrap();
    assert_eq!(node.id(), id);
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_queued_write_does_not_submit_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = crate::test_listen();
    let node = Node::found(cfg).await.unwrap();
    node.execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    let guard = node.0.sql_queue.lock().await;
    let mut write =
        Box::pin(node.write_sql(vec![("INSERT INTO account VALUES(1)".into(), vec![])]));
    assert!(futures_util::poll!(&mut write).is_pending());
    drop(write);
    tokio::task::yield_now().await;
    drop(guard);
    node.execute_synced("INSERT INTO account VALUES(2)", &[])
        .await
        .unwrap();
    let count: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM synchronized.account", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
    node.stop().await.unwrap();
}

#[test]
fn liveness_budget_counts_parallel_ping_batches() {
    assert_eq!(Node::live_ttl(1), Duration::from_secs(4));
    assert_eq!(Node::live_ttl(9), Duration::from_secs(4));
    assert_eq!(Node::live_ttl(10), Duration::from_secs(6));
    assert_eq!(Node::live_ttl(40), Duration::from_secs(20));
}

#[test]
fn one_pass_spares_equal_the_sorted_selection() {
    // The function this replaced, kept verbatim as the oracle.
    fn sorted<'a>(
        mut candidates: Vec<Scored>,
        required: usize,
        zones: usize,
        zone: impl Fn(u64) -> &'a str,
        covered: &mut BTreeSet<&'a str>,
        dest: &mut Vec<u64>,
    ) {
        candidates.sort();
        let mut candidates: Vec<_> = candidates.into_iter().map(|c| c.1).collect();
        while !candidates.is_empty() && (dest.len() < required || covered.len() < zones) {
            let index = if required.saturating_sub(dest.len())
                <= zones.saturating_sub(covered.len())
                && covered.len() < zones
            {
                candidates
                    .iter()
                    .position(|id| !covered.contains(zone(*id)))
                    .unwrap_or(0)
            } else {
                0
            };
            let id = candidates.remove(index);
            covered.insert(zone(id));
            dest.push(id);
        }
    }
    let mut state = 1u64;
    let mut next = |n: usize| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize % n
    };
    let names = ["", "a", "b", "c", "d", "e", "f", "g"];
    let mut spread = 0;
    for case in 0..200_000 {
        // Small rosters and few score values make ties, missing zones and
        // impossible rules common; the last bits of a score decide otherwise.
        let n = next(if case % 8 == 0 { 101 } else { 12 });
        let zones_there = 1 + next(names.len());
        let place: BTreeMap<u64, &str> = (0..n as u64 + 2)
            .map(|id| (id, names[next(zones_there)]))
            .collect();
        let zone = |id: u64| place.get(&id).copied().unwrap_or("");
        let values = 1 + next(300);
        let mut pool: Vec<u64> = (0..n as u64).collect();
        for i in (1..pool.len()).rev() {
            pool.swap(i, next(i + 1));
        }
        let candidates: Vec<Scored> = pool
            .iter()
            .map(|&id| {
                let mut score = [0; 32];
                score[30..].copy_from_slice(&(next(values) as u16).to_be_bytes());
                (std::cmp::Reverse(score), id)
            })
            .collect();
        let required = next(n + 3);
        let zones = next(names.len() + 2);
        // Homes already chosen.
        let homes: Vec<u64> = (0..next(3) as u64).map(|i| n as u64 + i).collect();
        let covered: BTreeSet<&str> = homes.iter().map(|&h| zone(h)).collect();
        let (mut c1, mut c2) = (covered.clone(), covered);
        let (mut d1, mut d2) = (homes.clone(), homes);
        sorted(candidates.clone(), required, zones, zone, &mut c1, &mut d1);
        select_spares(candidates, required, zones, zone, &mut c2, &mut d2);
        assert_eq!((&d1, &c1), (&d2, &c2), "case {case}");
        spread += usize::from(c1.len() > 1 && zones > 1);
    }
    assert!(spread > 10_000, "rules that spread over zones: {spread}");
}

#[test]
fn scores_equal_the_hash_of_the_json_tuple() {
    let odd = [
        "",
        "a",
        "p10",
        "quote\"",
        "back\\slash",
        "\n\u{1}\0",
        "ü\u{10ffff}",
    ];
    for id in odd {
        let mut score = holder_scores(id);
        // One scorer serves a whole roster: longer and shorter names alternate.
        for member in odd.iter().chain(odd.iter().rev()) {
            let json = serde_json::to_vec(&([id], member)).unwrap();
            assert_eq!(score(member).to_vec(), crate::auth::hash(&json));
        }
    }
}

#[test]
fn extra_holder_distribution() {
    let candidates = ["peer-1", "peer-2", "peer-3"];
    let mut counts = [0; 3];
    for i in 0u32..12_000 {
        let id = format!("{:x?}", crate::auth::hash(&i.to_le_bytes()));
        let winner = (0..3)
            .max_by_key(|&n| holder_scores(&id)(candidates[n]))
            .unwrap();
        counts[winner] += 1;
    }
    assert!(
        counts.iter().all(|&n| (3800..=4200).contains(&n)),
        "{counts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_writes_commit_over_a_slow_voter_link() {
    let (_dir, leader, followers) = wan_cluster().await;
    let slow = &followers[1];
    let term = leader.0.raft.metrics().borrow_watched().current_term;
    let link = leader.0.links.get(slow.id()).unwrap();
    link.append_delay_ms
        .store(300, std::sync::atomic::Ordering::Relaxed);
    leader
        .execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    // Require the slow voter's acknowledgement, including a round trip beyond the former 500 ms budget.
    followers[0].stop().await.unwrap();
    timeout(Duration::from_secs(15), async {
        for delay in [300, 450, 600] {
            link.append_delay_ms
                .store(delay, std::sync::atomic::Ordering::Relaxed);
            let start = Instant::now();
            slow.execute_synced("INSERT INTO account DEFAULT VALUES", &[])
                .await
                .unwrap();
            assert!(start.elapsed() >= Duration::from_millis(delay));
        }
        sleep(Duration::from_millis(ELECTION_MAX_MS + 100)).await;
    })
    .await
    .unwrap();
    for node in [&leader, slow] {
        assert_eq!(node.0.raft.metrics().borrow_watched().current_term, term);
        assert_eq!(node.leader(), Some(leader.id()));
        let count: i64 = node
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM synchronized.account", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 3);
    }
    slow.stop().await.unwrap();
    leader.stop().await.unwrap();
}

#[cfg(test)]
async fn wan_cluster() -> (tempfile::TempDir, Node, Vec<Node>) {
    wan_cluster_with(&["fast", "slow"]).await
}
#[cfg(test)]
async fn wan_cluster_with(names: &[&str]) -> (tempfile::TempDir, Node, Vec<Node>) {
    wan_cluster_configured(names, "").await
}
// The example config, with the tables given and the test operator key pinned.
#[cfg(test)]
fn test_config(tables: &str) -> Config {
    let mut cfg = Config::from_toml(&format!(
        "{}\n{tables}",
        include_str!("../murmur.example.toml")
    ))
    .unwrap();
    cfg.cluster.operator_keys = vec![crate::auth::testing::pin()];
    // `MURM_TEST_COLLECT`: every test with the deletes of its stray tables collected for that many seconds.
    if let Ok(secs) = std::env::var("MURM_TEST_COLLECT") {
        let strays = cfg.tables.iter();
        let strays = strays.filter(|(_, t)| matches!(t, crate::Table::Stray { .. }));
        let strays: Vec<String> = strays.map(|(name, _)| name.clone()).collect();
        for table in strays {
            cfg.collect_deletes(&table, Duration::from_secs(secs.parse().unwrap()))
                .unwrap();
        }
    }
    cfg
}
// An authorization of the test operator for node key `key` as `name`, through member `via`.
#[cfg(test)]
fn grant(key: &[u8], name: &str, via: &Node, expires: u64) -> crate::auth::Authorization {
    crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: via.0.cfg.cluster.mesh.clone(),
            node: key.to_vec(),
            name: name.into(),
            expires,
            via: vec![crate::auth::Contact {
                addr: via.0.peer.addr.to_string(),
                key: via.0.peer.key.clone(),
            }],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap()
}
// A join authorization for the node of `cfg` (its key made first, if there is none), through `via`, valid an hour.
#[cfg(test)]
fn authorize(cfg: &Config, via: &Node) -> crate::auth::Authorization {
    let key = crate::auth::Identity::open_or_create(&cfg.node.data_dir.join(&cfg.node.key))
        .unwrap()
        .key();
    grant(&key, &cfg.node.id, via, crate::auth::now() + 3600)
}
// A grant for an admission made directly at the leader in a test: role auto, valid until `expires`.
#[cfg(test)]
fn test_grant(expires: u64) -> crate::auth::Grant {
    crate::auth::Grant {
        mesh: String::new(),
        node: Vec::new(),
        name: String::new(),
        expires,
        via: Vec::new(),
        role: Default::default(),
        markers: Vec::new(),
        issued: 0,
    }
}
// A join request of a new node `name` (its key in `dir`) through member `via`, and a link to `via` that shows the
// authorization in its handshake, as `Node::join` sends it.
#[cfg(test)]
fn raw_join(dir: &std::path::Path, name: &str, via: &Node) -> (crate::Peer, JoinRequest, Link) {
    let identity = crate::auth::Identity::create(&dir.join(format!("{name}.key"))).unwrap();
    let key = identity.key();
    let peer = crate::Peer {
        id: crate::auth::node_id(&key),
        name: name.into(),
        zone: String::new(),
        addr: "127.0.0.1:1".parse().unwrap(),
        key: key.clone(),
        role: Default::default(),
        markers: Vec::new(),
    };
    let authorization = grant(&key, name, via, crate::auth::now() + 3600);
    let request = (
        peer.clone(),
        identity.public_key().to_vec(),
        identity.sign(&peer).unwrap(),
        authorization.clone(),
    );
    let link = Link::new(
        &via.0.peer,
        &identity.with_authorization(&authorization).unwrap(),
    )
    .unwrap();
    (peer, request, link)
}
#[cfg(test)]
async fn wan_cluster_configured(
    names: &[&str],
    tables: &str,
) -> (tempfile::TempDir, Node, Vec<Node>) {
    wan_cluster_of(names, test_config(tables)).await
}
// As `wan_cluster_configured`, from a config made beforehand (a schema registered, say).
#[cfg(test)]
async fn wan_cluster_of(names: &[&str], mut cfg: Config) -> (tempfile::TempDir, Node, Vec<Node>) {
    let dir = tempfile::tempdir().unwrap();
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("leader");
    cfg.cluster.voters = 3;
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let mut followers = Vec::new();
    for &name in names {
        cfg.node.id = name.into();
        cfg.node.data_dir = dir.path().join(name);
        followers.push(
            Node::join(cfg.clone(), &authorize(&cfg, &leader))
                .await
                .unwrap(),
        );
    }
    timeout(Duration::from_secs(15), async {
        while leader
            .0
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .membership()
            .voter_ids()
            .count()
            != 3
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    (dir, leader, followers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_election_retries_report_service_unavailable() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader.stop().await.unwrap();
    followers[0].stop().await.unwrap();
    let isolated = &followers[1];
    isolated.0.raft.trigger().elect(false).await.unwrap();
    timeout(Duration::from_secs(12), async {
        while isolated.leader().is_some() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("isolated voter still reports the stopped leader");
    let e = isolated
        .execute_synced("CREATE TABLE absent(id INTEGER)", &[])
        .await
        .unwrap_err();
    assert!(e.to_string().contains("leader election"), "{e}");
    assert_eq!(e.kind(), std::io::ErrorKind::NotConnected);
    isolated.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_node_stops_when_a_member_knows_a_later_run_of_it() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (old, witness) = (&followers[0], &followers[1]);
    let term = leader.0.raft.metrics().borrow_watched().current_term;
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("mark", "abc-1".parse().unwrap());
    witness.0.links.store.note(old.id(), &later);
    timeout(Duration::from_secs(10), async {
        while !*old.0.stop.borrow() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("goes on");
    let error = old.execute_synced("CREATE TABLE t(id)", &[]).await;
    assert!(error.is_err());
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    assert_eq!(leader.0.raft.metrics().borrow_watched().current_term, term);
    assert!(!leader.0.links.store.stale() && !witness.0.links.store.stale());
    witness.stop().await.unwrap();
    leader.stop().await.unwrap();
}

// What `remove` does to a node it cannot reach, without its being told anything.
// Returns the members' list from before.
#[cfg(test)]
async fn remove_unheard(leader: &Node, gone: &Node, heir: &Node) -> Roster {
    remove_quietly(leader, gone, heir, false).await
}
#[cfg(test)]
async fn remove_quietly(leader: &Node, gone: &Node, heir: &Node, by_log: bool) -> Roster {
    let before = (*leader.0.links.store.roster()).clone();
    let _guard = leader.0.membership_lock.lock().await;
    let id = gone.id();
    let voters: BTreeSet<u64> = leader
        .0
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .filter(|v| *v != id)
        .collect();
    leader
        .0
        .raft
        .change_membership(voters, false)
        .await
        .unwrap();
    if !by_log {
        leader
            .0
            .raft
            .change_membership(
                openraft::impls::ChangeMembers::RemoveNodes(BTreeSet::from([id])),
                false,
            )
            .await
            .unwrap();
        sleep(Duration::from_millis(300)).await;
    }
    let heir = heir.id();
    assert!(leader.write(Command::Retire { id, heir }).await.unwrap());
    let at = crate::auth::now();
    assert!(leader.write(Command::Removal { id, at }).await.unwrap());
    leader.0.links.evict(id);
    leader.0.links.reset_channel(id);
    if !by_log {
        assert!(gone.0.links.store.roster().peers.contains_key(&id) && !gone.leaving());
    }
    before
}
#[cfg(test)]
fn test_row(id: &str) -> Row {
    Row {
        id: id.into(),
        value: "body".into(),
        blob: None,
    }
}
// From now on the node stores nothing `refuses` says, as with a failing disk, also after a restart; none: all again.
// With true for a record that is new there, false for a deletion of what it has.
#[cfg(test)]
fn refuse(n: &Node, refuses: Option<fn(&Record, bool) -> bool>) {
    let refuses = refuses.map(|f| Arc::new(f) as crate::stray::testing::Refuses);
    n.0.target.lock().unwrap().refuse(refuses);
}
// The node loses what it has under these ids, and does not know it.
#[cfg(test)]
fn lose(t: &mut Target, ids: &[String]) -> Result<()> {
    for id in ids {
        let r = t
            .lookup(id)?
            .unwrap_or_else(|| panic!("{id:?} is not here"));
        t.discard(id, r.deleted, false)?;
        assert!(t.lookup(id)?.is_none());
    }
    Ok(())
}
// Live copies in table mail: all, or of one row.
#[cfg(test)]
fn live_copies(n: &Node, id: &str) -> u32 {
    let (sql, args) = if id.is_empty() {
        (
            "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
            vec![],
        )
    } else {
        ("SELECT count(*) FROM stray.mail WHERE id=?", vec![id])
    };
    n.connection()
        .unwrap()
        .query_row(sql, rusqlite::params_from_iter(args), |r| r.get(0))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_that_is_alive_hands_over_its_rows_and_confirms_no_more() {
    removed_and_alive(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_that_learns_it_from_the_log_hands_over_too() {
    removed_and_alive(true).await;
}

#[cfg(test)]
async fn removed_and_alive(by_log: bool) {
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let z = &followers[2];
    for i in 0..600 {
        z.put_stray("mail", test_row(&format!("only-{i}")), &["z"])
            .await
            .unwrap();
    }
    z.put_stray_reader("mail", test_row("file"), &[7u8; 100_000][..], &["z"])
        .await
        .unwrap();
    // Deletes only z knows of.
    for i in 0..5 {
        z.delete_stray("mail", &format!("only-{i}")).await.unwrap();
    }
    remove_quietly(&leader, z, &followers[0], by_log).await;
    let mut confirmed: BTreeSet<String> = (5..600).map(|i| format!("only-{i}")).collect();
    confirmed.insert("file".into());
    let mut stopped = false;
    for i in 0..60 {
        let id = format!("late-{i}");
        if z.put_stray("mail", test_row(&id), &["z"]).await.is_err() {
            stopped = true;
            break;
        }
        confirmed.insert(id);
        sleep(Duration::from_millis(100)).await;
    }
    assert!(stopped, "still confirms writes six seconds later");
    assert!(z.leaving());
    let held = || followers[..2].iter().chain([&leader]);
    // Every row z confirmed is held by a member, and no row z deleted.
    let ids = |deleted: bool| {
        let mut ids = BTreeSet::new();
        for n in held() {
            let db = n.connection().unwrap();
            let sql = format!(
                "SELECT id FROM stray.records WHERE deleted IS {}NULL",
                if deleted { "NOT " } else { "" }
            );
            let mut stmt = db.prepare(&sql).unwrap();
            ids.extend(
                stmt.query_map([], |r| r.get::<_, String>(0))
                    .unwrap()
                    .map(|id| id.unwrap().trim_start_matches("mail\0").to_string()),
            );
        }
        ids
    };
    let gone: BTreeSet<String> = (0..5).map(|i| format!("only-{i}")).collect();
    let handed = timeout(Duration::from_secs(10), async {
        while !(ids(false) == confirmed && gone.is_subset(&ids(true))) {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        handed.is_ok(),
        "{} of {} confirmed rows held, {:?} live; deletes of {:?} missing",
        ids(false).intersection(&confirmed).count(),
        confirmed.len(),
        ids(false).difference(&confirmed).collect::<Vec<_>>(),
        gone.difference(&ids(true)).collect::<Vec<_>>()
    );
    let found = leader.get_stray_from("mail", "only-7", &[]).await.unwrap();
    assert_eq!(found, Some(test_row("only-7")));
    use tokio::io::AsyncReadExt;
    // Taken over like a first copy: the row may be counted at its first holder before the file has moved on.
    let mut body = Vec::new();
    for _ in 0..50 {
        if let Ok(mut file) = leader.open_stray_file_from("mail", "file", None).await {
            body.clear();
            file.read_to_end(&mut body).await.unwrap();
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(body, [7; 100_000]);
    // It has handed over what only it held: from now on its owner may stop it for good.
    timeout(Duration::from_secs(10), async {
        while z.fault().is_none() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a removed node that handed over says nothing");
    let fault = z.fault().unwrap();
    assert_eq!(
        (fault.kind(), fault.to_string()),
        (std::io::ErrorKind::PermissionDenied, REMOVED.into())
    );
    let mut cfg = z.0.cfg.clone();
    cfg.node.listen = z.0.peer.addr;
    z.stop().await.unwrap();
    let error = Node::start(cfg.clone()).await.err().expect("started again");
    assert_eq!(error.to_string(), REMOVED);
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    // Nor does it join again, with this data dir or another: its key was a member.
    let refused = Node::join(cfg.clone(), &authorize(&cfg, &leader))
        .await
        .map(|_| ())
        .expect_err("a removed data dir joined again");
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    for n in held() {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_s_rows_reach_the_member_that_can_store_them() {
    // The first member in reach fails to store some rows (as a failing disk would) and released the others on
    // purpose some time ago, the second in reach can store none: neither saves anything. Only the third, which z
    // does not count as in reach, holds them afterwards.
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let z = &followers[2];
    let ids: Vec<String> = (0..40)
        .map(|i| format!("{}-{i}", if i % 2 == 0 { "busy" } else { "gone" }))
        .collect();
    for id in &ids {
        z.put_stray("mail", test_row(id), &["z"]).await.unwrap();
    }
    let mut others: Vec<&Node> = vec![&leader, &followers[0], &followers[1]];
    others.sort_by_key(|n| n.id());
    let [first, second, taker] = others[..] else {
        panic!()
    };
    refuse(
        first,
        Some(|r, new| new && r.row.id.starts_with("mail\0busy-")),
    );
    refuse(second, Some(|_, new| new));
    // The fixture itself: the busy rows, and only they, fail at the first, and all at the second.
    let probe = |n: &Node, id: &'static str| {
        let n = n.clone();
        async move {
            let mut row = test_row(id);
            row.id = format!("mail\0{id}");
            let record = Record {
                path: None,
                known_holders: None,
                digest: None,
                has_nodes: false,
                addr: row.id.clone(),
                aliases: vec![],
                written: 1,
                row,
                deleted: None,
            };
            let key = record.row.id.clone();
            let done = n.merge_batch(vec![record]).await.unwrap().pop().unwrap();
            if done.is_ok() {
                n.with_target(move |t| lose(t, &[key])).await.unwrap();
            }
            done
        }
    };
    for (n, id) in [
        (first, "busy-probe"),
        (second, "busy-probe"),
        (second, "gone-probe"),
    ] {
        let busy = probe(n, id).await.expect_err("nothing fails there");
        assert!(busy.to_string().contains("disk I/O error"), "{busy}");
    }
    probe(first, "gone-probe").await.unwrap();
    {
        let target = first.0.target.lock().unwrap();
        for id in ids.iter().filter(|id| id.starts_with("gone")) {
            target.note_released(&format!("mail\0{id}"));
        }
    }
    // z's view of who is in reach, held for the whole test.
    let view = tokio::spawn({
        let (z, near, far) = (z.clone(), [first.id(), second.id()], taker.id());
        async move {
            loop {
                {
                    let mut seen = z.0.links.seen.lock().unwrap();
                    seen.peers.remove(&far);
                    for id in near {
                        seen.touch(id);
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
    });
    sleep(Duration::from_millis(100)).await;
    remove_unheard(&leader, z, taker).await;
    // Rows of z each member holds.
    let held_at = |n: &Node| {
        let db = n.connection().unwrap();
        let mut stmt = db
            .prepare("SELECT id FROM stray.records WHERE deleted IS NULL")
            .unwrap();
        let held: BTreeSet<String> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|id| id.unwrap())
            .collect();
        ids.iter()
            .filter(|id| held.contains(&format!("mail\0{id}")))
            .count()
    };
    let held = || held_at(taker);
    let handed = timeout(Duration::from_secs(30), async {
        loop {
            let (slot, _) = z.with_target(|t| t.handover_at()).await.unwrap();
            if slot != Cursor::default()
                && z.with_target(|t| t.not_handed_over()).await.unwrap() == 0
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    view.abort();
    let (_, failed) = z.with_target(|t| t.handover_at()).await.unwrap();
    assert!(
        handed.is_ok() && failed == 0 && held() == ids.len(),
        "{} of {} rows held by the member that can store them, {failed} given up",
        held(),
        ids.len()
    );
    // The first two kept none: the first failed the busy rows and had released the others.
    assert_eq!((held_at(first), held_at(second)), (0, 0));
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_no_member_keeps_holds_back_no_other() {
    // Every member released one row on purpose: none keeps it, and z must keep trying. The rows after it must
    // reach the members meanwhile.
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let (a, z) = (&followers[0], &followers[1]);
    z.put_stray("mail", test_row("kept-by-none"), &["z"])
        .await
        .unwrap();
    for i in 0..3 {
        z.put_stray("mail", test_row(&format!("after-{i}")), &["z"])
            .await
            .unwrap();
    }
    z.put_stray_reader("mail", test_row("file"), &[5u8; 10_000][..], &["z"])
        .await
        .unwrap();
    for n in [&leader, a] {
        let target = n.0.target.lock().unwrap();
        target.note_released("mail\0kept-by-none");
    }
    remove_unheard(&leader, z, &leader).await;
    let others = ["after-0", "after-1", "after-2", "file"];
    let arrived = timeout(Duration::from_secs(20), async {
        while others
            .iter()
            .any(|id| live_copies(&leader, id) + live_copies(a, id) == 0)
        {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let missing: Vec<_> = others
        .iter()
        .filter(|id| live_copies(&leader, id) + live_copies(a, id) == 0)
        .collect();
    assert!(
        arrived.is_ok(),
        "held back behind a row no member keeps: {missing:?}"
    );
    // The row nobody keeps is still z's to hand over, and counted so; its owner can see that it is pending.
    let left = z.with_target(|t| t.not_handed_over()).await.unwrap();
    assert_eq!(left, 1);
    assert!(z.fault().is_none());
    assert_eq!(z.handover_pending().await, Some(1));
    for n in [z, a, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_that_say_too_late_end_the_handover_though_one_is_away() {
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [a, b, z] = &followers[..] else { panic!() };
    z.put_stray("mail", test_row("only"), &["z"]).await.unwrap();
    // z does not hand over on its own: the test does, once.
    {
        let mut tasks = z.0.tasks.lock().unwrap();
        assert_eq!(tasks.len(), 7, "launch starts other tasks now");
        tasks.remove(2).abort();
    }
    remove_unheard(&leader, z, &leader).await;
    for n in [&leader, a] {
        timeout(Duration::from_secs(10), async {
            while n.0.links.store.roster().peers.contains_key(&z.id()) {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        // A day after the removal, by the time every member shares.
        let mut roster = (*n.0.links.store.roster()).clone();
        roster.age_removals(24 * 3600);
        n.0.links.store.seed(roster, None).unwrap();
    }
    b.stop().await.unwrap();
    let handed = timeout(Duration::from_secs(60), z.hand_over_removed()).await;
    assert!(
        matches!(&handed, Ok(Err(e)) if is_too_late(e)),
        "{handed:?}"
    );
    for n in [z, a, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_holder_holds_back_only_its_own_rows() {
    // The leader takes in z's rows. One holder (a) takes calls but never answers; the rows it holds wait, the
    // others (held by b, and a delete) are taken in within the removed node's own deadline.
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [a, b, z] = &followers[..] else { panic!() };
    a.put_stray("mail", test_row("at-a"), &["a"]).await.unwrap();
    b.put_stray("mail", test_row("at-b"), &["b"]).await.unwrap();
    b.put_stray("mail", test_row("deleted"), &["b"])
        .await
        .unwrap();
    b.delete_stray("mail", "deleted").await.unwrap();
    let lookup = |n: &Node, id: &'static str| {
        let n = n.clone();
        async move { n.with_target(move |t| t.lookup(id)).await.unwrap().unwrap() }
    };
    let records = vec![
        lookup(a, "mail\0at-a").await,
        lookup(b, "mail\0at-b").await,
        lookup(b, "mail\0deleted").await,
    ];
    assert!(records[2].deleted.is_some());
    remove_unheard(&leader, z, &leader).await;
    timeout(Duration::from_secs(10), async {
        while leader.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // From now on a swallows what the leader sends it.
    let to_a = leader.0.links.get(a.id()).unwrap();
    to_a.lost[0].store(1000, std::sync::atomic::Ordering::Relaxed);
    let started = Instant::now();
    let answer =
        z.0.links
            .get(leader.id())
            .unwrap()
            .call::<_, Vec<Salvaged>>("salvage", &records)
            .await;
    let took = started.elapsed();
    to_a.lost[0].store(0, std::sync::atomic::Ordering::Relaxed);
    let answer = answer.unwrap_or_else(|e| panic!("no answer after {took:?}: {e}"));
    assert!(
        matches!(
            &answer[..],
            [Salvaged::Elsewhere(_), Salvaged::Taken, Salvaged::Taken]
        ),
        "{answer:?}"
    );
    assert!(took < Duration::from_secs(8), "answered after {took:?}");
    assert_eq!(
        live_copies(&leader, "at-a"),
        0,
        "took in a row whose holder did not answer"
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_window_once_over_stays_over_when_the_clock_goes_back() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let z = &followers[1];
    let mut cfg = z.0.cfg.clone();
    cfg.node.listen = z.0.peer.addr;
    z.stop().await.unwrap();
    leader.remove("z").await.unwrap();
    // A day after the removal by the leader's clock: too late.
    let mut aged = (*leader.0.links.store.roster()).clone();
    aged.age_removals(24 * 3600);
    leader.0.links.store.seed(aged, None).unwrap();
    let _ = &cfg;
    assert!(
        !leader.return_open(z.id()).await.unwrap(),
        "open a day after the removal"
    );
    // The clock is set back a day: by it the removal is minutes old again.
    struct SetBack;
    impl Drop for SetBack {
        fn drop(&mut self) {
            crate::stray::CLOCK_SET.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let _back = SetBack;
    crate::stray::CLOCK_SET.store(-24 * 3600, std::sync::atomic::Ordering::Relaxed);
    assert!(
        !leader.return_open(z.id()).await.unwrap(),
        "the window opened again when the clock went back"
    );
    for n in [&followers[0], &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_offers_again_what_a_failed_leave_gave_a_member_now_gone() {
    // a's leave hands r1 to b, the only member that can store it then, and fails at r2. b is removed without
    // being drained, and then a: a must offer r1 again, or its only copy is gone with b.
    let (_dir, leader, followers) = wan_cluster_configured(
        &["c1", "c2", "a", "b"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [c1, c2, a, b] = &followers[..] else {
        panic!()
    };
    for id in ["r1", "r2"] {
        a.put_stray("mail", test_row(id), &["a"]).await.unwrap();
    }
    for n in [&leader, c1, c2] {
        refuse(
            n,
            Some(|r, new| new && ["mail\0r1", "mail\0r2"].contains(&r.row.id.as_str())),
        );
    }
    refuse(b, Some(|r, new| new && r.row.id.as_str() == "mail\0r2"));
    // The leave asks the members a sees: all of them.
    timeout(Duration::from_secs(20), async {
        while a.live_members().len() != 5 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a does not see every member");
    let left = timeout(Duration::from_secs(30), a.leave()).await;
    assert!(
        matches!(&left, Ok(Err(e)) if e.to_string().contains("no member keeps row")),
        "{:?}",
        left.as_ref()
            .map(|r| r.as_ref().map(|_| ()).map_err(|e| e.to_string()))
    );
    assert_eq!(
        live_copies(b, "r1"),
        1,
        "b took r1 in the leave: {:?}",
        left.as_ref()
            .map(|r| r.as_ref().map(|_| ()).map_err(|e| e.to_string()))
    );
    // b is gone without handing anything over.
    b.stop().await.unwrap();
    timeout(Duration::from_secs(30), async {
        while leader.remove("b").await.is_err() {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("b not removed");
    for n in [&leader, c1, c2] {
        refuse(n, None);
    }
    // Then a, which learns it from the log and hands over what it holds.
    remove_quietly(&leader, a, c1, true).await;
    let held = || {
        [&leader, c1, c2]
            .iter()
            .map(|n| live_copies(n, "r1"))
            .sum::<u32>()
    };
    // Handing over retries back off up to a minute.
    let saved = timeout(Duration::from_secs(90), async {
        while held() == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        saved.is_ok(),
        "r1, given only to a member that is gone, was not offered again"
    );
    for n in [a, c1, c2, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_learns_the_members_only_within_its_window() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let z = &followers[1];
    remove_unheard(&leader, z, &leader).await;
    timeout(Duration::from_secs(10), async {
        while leader.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let link = z.0.links.get(leader.id()).unwrap();
    // The members' records and the list's version: no log index, no member list.
    let (version, peers) = link
        .call::<_, (u64, Vec<crate::Peer>)>("removal_roster", &())
        .await
        .unwrap();
    assert!(peers.iter().any(|p| p.id == leader.id()));
    assert_eq!(version, leader.0.links.store.roster().version());
    // A day after the removal: nothing more.
    let mut aged = (*leader.0.links.store.roster()).clone();
    aged.age_removals(24 * 3600);
    leader.0.links.store.seed(aged, None).unwrap();
    let late = link
        .call::<_, (u64, Vec<crate::Peer>)>("removal_roster", &())
        .await;
    assert!(
        late.as_ref().is_err_and(is_too_late),
        "{:?}",
        late.map(|_| ())
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_removed_node_learns_does_not_reach_a_lagging_member() {
    // a lags: it hears nothing from the leader, c1 or c2, and still lists z. z is removed and asks for the members of
    // now. a then hears of a newer member list only from z. Whatever z learned must not become a's member list: a
    // would skip the entries that list holds when it replays its log, and could refuse a later admission.
    let (dir, leader, followers) = wan_cluster_configured(
        &["c1", "c2", "a", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [c1, c2, a, z] = &followers[..] else {
        panic!()
    };
    // z has applied log entries, as any member that ran a while has.
    leader
        .execute_synced("CREATE TABLE lag(x)", &[])
        .await
        .unwrap();
    let applied = leader.0.links.store.membership_index().unwrap();
    timeout(Duration::from_secs(10), async {
        while [a, z]
            .iter()
            .any(|n| n.0.links.store.membership_index().unwrap() < applied)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a and z did not apply the write");
    let cut = |on: u64| {
        for n in [&leader, c1, c2] {
            for (from, to) in [(n, a), (a, n)] {
                from.0.links.get(to.id()).unwrap().lost[0]
                    .store(on, std::sync::atomic::Ordering::Relaxed);
            }
        }
    };
    cut(1000);
    remove_unheard(&leader, z, &leader).await;
    let issued = leader.0.links.store.roster().version();
    z.refresh_removed_roster().await;
    // z tells a of what it knows (its member list, with every request it sends).
    let link = z.0.links.get(a.id()).unwrap();
    for _ in 0..100 {
        let _ = link.call::<_, ()>("ping", &()).await;
        if a.0.links.store.roster().version() >= issued {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    // Only its own log brings a to the removal.
    let roster = a.0.links.store.roster();
    assert!(
        roster.version() < issued,
        "a took a member list from the removed node (version {})",
        roster.version()
    );
    let taken = roster.version() >= issued;
    cut(0);
    // d joins; a, caught up from its log, applies the admission as the others do.
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "d".into();
    cfg.node.data_dir = dir.path().join("d");
    let d = Node::join(cfg.clone(), &authorize(&cfg, &leader))
        .await
        .unwrap();
    let admitted = timeout(Duration::from_secs(20), async {
        while !a.0.links.store.roster().peers.contains_key(&d.id()) {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        admitted.is_ok(),
        "a lagging member refused an admission the others applied (took z's list: {taken})"
    );
    for n in followers.iter().chain([&leader, &d]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_salvaged_copy_does_not_bring_back_a_row_its_holders_deleted() {
    // z held a copy of a row whose holder is a. The row is deleted at a after z was cut off and removed; z's copy
    // arrives late at the leader, which never held the row and has no tombstone for it. Had the leader taken it
    // in, its copy would reach a only after a's tombstone is gone (its hold over), and the row would be back.
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let (a, z) = (&followers[0], &followers[1]);
    a.put_stray("mail", test_row("gone"), &["a"]).await.unwrap();
    a.put_stray("mail", test_row("kept"), &["a"]).await.unwrap();
    let held = |id: &'static str| async move {
        a.with_target(move |t| t.lookup(id))
            .await
            .unwrap()
            .expect("a holds the row")
    };
    let copy: Record = held("mail\0gone").await;
    let kept: Record = held("mail\0kept").await;
    remove_unheard(&leader, z, &leader).await;
    a.delete_stray("mail", "gone").await.unwrap();
    let records = |n: &Node| {
        n.connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM stray.records WHERE id='mail'||char(0)||'gone'",
                [],
                |r| r.get::<_, u32>(0),
            )
            .unwrap()
    };
    assert_eq!(records(&leader), 0, "the leader is no holder of the row");
    timeout(Duration::from_secs(10), async {
        while leader.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // The leader's copies reach a late; meanwhile a's tombstone ends.
    let to_a = leader.0.links.get(a.id()).unwrap();
    to_a.copy_delay_ms
        .store(3000, std::sync::atomic::Ordering::Relaxed);
    let taken = leader.salvage(&z.0.peer.key, vec![copy, kept]).await;
    assert!(
        matches!(taken.as_deref(), Ok([Salvaged::Taken, Salvaged::Taken])),
        "{taken:?}"
    );
    // The row that was not deleted is taken in: the leader holds it.
    assert_eq!(
        live_copies(&leader, "kept"),
        1,
        "a row its holders still have was not taken in"
    );
    a.with_target(|t| {
        let r = t.lookup("mail\0gone")?.expect("a has no tombstone");
        assert!(r.deleted.is_some());
        lose(t, &["mail\0gone".into()])
    })
    .await
    .unwrap();
    to_a.copy_delay_ms
        .store(0, std::sync::atomic::Ordering::Relaxed);
    sleep(Duration::from_secs(6)).await;
    assert_eq!(
        (live_copies(&leader, "gone"), live_copies(a, "gone")),
        (0, 0),
        "a late copy brought a deleted row back"
    );
    assert_eq!(
        leader.get_stray_from("mail", "gone", &[]).await.unwrap(),
        None
    );
    for n in [z, a, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_counts_the_members_of_now() {
    // z's own member list stopped at its removal: the leader, a and b. While z was cut off, a and b were removed
    // and d joined. Of z's list only the leader answers; the members of now (leader and d) both say z's removal
    // is too long ago: that ends it.
    let (dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [a, b, z] = &followers[..] else { panic!() };
    z.put_stray("mail", test_row("only"), &["z"]).await.unwrap();
    {
        let mut tasks = z.0.tasks.lock().unwrap();
        assert_eq!(tasks.len(), 7, "launch starts other tasks now");
        tasks.remove(2).abort();
    }
    remove_unheard(&leader, z, &leader).await;
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "d".into();
    cfg.node.data_dir = dir.path().join("d");
    let d = Node::join(cfg.clone(), &authorize(&cfg, &leader))
        .await
        .unwrap();
    let voter = |n: &Node| {
        leader
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .any(|id| id == n.id())
    };
    for gone in [a, b] {
        gone.stop().await.unwrap();
        timeout(Duration::from_secs(30), async {
            while leader.remove(&gone.0.cfg.node.id).await.is_err() {
                sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("member not removed");
        timeout(Duration::from_secs(30), async {
            while !voter(&d) {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("d never became a voter");
    }
    for n in [&leader, &d] {
        timeout(Duration::from_secs(10), async {
            while n.0.links.store.roster().peers.contains_key(&z.id()) {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }
    assert!(
        !z.0.links.store.roster().peers.contains_key(&d.id()),
        "z knows d already"
    );
    // Within its window z asks for the members of now, as each of its attempts does.
    z.refresh_removed_roster().await;
    assert!(
        z.handover_members().iter().any(|p| p.id == d.id()),
        "z did not learn of d"
    );
    assert!(
        !z.0.links.store.roster().peers.contains_key(&d.id()),
        "z took the members of now as its own member list"
    );
    for n in [&leader, &d] {
        let mut roster = (*n.0.links.store.roster()).clone();
        roster.age_removals(24 * 3600);
        n.0.links.store.seed(roster, None).unwrap();
    }
    let handed = timeout(Duration::from_secs(60), z.hand_over_removed()).await;
    assert!(
        matches!(&handed, Ok(Err(e)) if is_too_late(e)),
        "{handed:?}"
    );
    for n in [z, &d, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_member_that_says_too_late_does_not_end_the_handover() {
    // One member's clock runs ahead and says the removal is too long ago; the others are away for a moment.
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let [a, b, z] = &followers[..] else { panic!() };
    z.put_stray("mail", test_row("only"), &["z"]).await.unwrap();
    {
        let mut tasks = z.0.tasks.lock().unwrap();
        assert_eq!(tasks.len(), 7, "launch starts other tasks now");
        tasks.remove(2).abort();
    }
    remove_unheard(&leader, z, &leader).await;
    timeout(Duration::from_secs(10), async {
        while leader.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let mut roster = (*leader.0.links.store.roster()).clone();
    roster.age_removals(24 * 3600);
    leader.0.links.store.seed(roster, None).unwrap();
    a.stop().await.unwrap();
    b.stop().await.unwrap();
    let handed = timeout(Duration::from_secs(60), z.hand_over_removed()).await;
    assert!(
        // Not over: the members away could not be reached, which says nothing of the removal.
        matches!(&handed, Ok(Err(e)) if !is_too_late(e) && e.kind() == std::io::ErrorKind::NotConnected),
        "{handed:?}"
    );
    for n in [z, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custody_is_taken_only_within_the_return_window() {
    // The request of a removed node passed the check of its removal time when it began; the rows are taken in
    // only after the window closed (a long upload): they must not be.
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let (a, z) = (&followers[0], &followers[1]);
    z.put_stray("mail", test_row("late"), &["z"]).await.unwrap();
    let records = z.with_target(|t| t.batch(0, 10, None)).await.unwrap();
    let records: Vec<Record> = records.into_iter().map(|(_, r)| r).collect();
    remove_unheard(&leader, z, &leader).await;
    timeout(Duration::from_secs(10), async {
        while a.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let mut roster = (*a.0.links.store.roster()).clone();
    roster.age_removals(23 * 3600 + 60);
    a.0.links.store.seed(roster, None).unwrap();
    let taken = a.salvage(&z.0.peer.key, records).await;
    assert!(taken.as_ref().is_err_and(is_too_late), "{taken:?}");
    assert_eq!(
        live_copies(a, "late"),
        0,
        "took a row in after the window closed"
    );
    for n in [z, a, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_copy_takes_nothing_from_a_removed_node() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let (old, z) = (&followers[0], &followers[1]);
    z.put_stray("mail", test_row("only"), &["z"]).await.unwrap();
    let records = z.with_target(|t| t.batch(0, 10, None)).await.unwrap();
    let records: Vec<Record> = records.into_iter().map(|(_, r)| r).collect();
    assert_eq!(records.len(), 1);
    remove_unheard(&leader, z, &leader).await;
    // `old` knows of the removal: only being an older copy may make it refuse.
    timeout(Duration::from_secs(10), async {
        while old.0.links.store.roster().peers.contains_key(&z.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let link = z.0.links.get(old.id()).unwrap();
    // It would stop itself within a moment, and the call find nobody.
    rpc::STAYS_UP.lock().unwrap().insert(old.id());
    old.0.links.store.marks.lock().unwrap().stale = true;
    let answer = link.call::<_, Vec<Salvaged>>("salvage", &records).await;
    rpc::STAYS_UP.lock().unwrap().remove(&old.id());
    assert!(
        answer
            .as_ref()
            .is_err_and(|e| e.to_string().contains(OLD_COPY)),
        "{answer:?}"
    );
    let held: u32 = old
        .connection()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM stray.records WHERE id='mail'||char(0)||'only'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        held, 0,
        "a node that knows it is an older copy took a row in"
    );
    for n in [z, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_joined_after_a_removal_counts_from_the_same_time() {
    // `d` joins after `z` was removed and never saw `z`. It must keep tombstones for that removal, as the members
    // that saw it do: what `z` hands over within its window must not bring a deleted row back.
    let (dir, leader, followers) = wan_cluster_with(&["a", "z"]).await;
    let z = &followers[1];
    let z_id = z.id();
    z.stop().await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.live_members().contains(&z_id) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    leader.remove("z").await.unwrap();
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "d".into();
    cfg.node.data_dir = dir.path().join("d");
    let d = Node::join(cfg.clone(), &authorize(&cfg, &leader))
        .await
        .unwrap();
    let db = d.connection().unwrap();
    let count = |sql: &str| db.query_row(sql, [], |r| r.get::<_, u32>(0)).unwrap();
    // d has met the other two members.
    timeout(Duration::from_secs(20), async {
        while count("SELECT count(*) FROM stray.__murm_contact") != 2 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("d never looked at the members");
    leader
        .put_stray("news", test_row("old"), &[])
        .await
        .unwrap();
    leader.delete_stray("news", "old").await.unwrap();
    let tombstones = "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL";
    timeout(Duration::from_secs(10), async {
        while count(tombstones) != 1 || count("SELECT count(*) FROM stray.spread") != 0 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("d got no settled tombstone");
    // As far as d can tell, the delete is a day old and every member has long been in reach.
    db.execute_batch(
        "UPDATE stray.records SET deleted=1 WHERE deleted IS NOT NULL;
         UPDATE stray.__murm_contact SET clear=0",
    )
    .unwrap();
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
        count(tombstones),
        1,
        "a member that joined later dropped a tombstone the removal still needs"
    );
    for n in [&d, &followers[0], &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_after_removal_hands_over_the_rows_not_handed_over() {
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let z = &followers[2];
    for i in 0..3 {
        z.put_stray("mail", test_row(&format!("only-{i}")), &["z"])
            .await
            .unwrap();
    }
    z.stop().await.unwrap();
    leader.remove("z").await.unwrap();
    let mut cfg = z.0.cfg.clone();
    cfg.node.listen = z.0.peer.addr;
    // It starts only to hand them over: it confirms nothing, and says so once they are with the members.
    let back = Node::start(cfg.clone()).await.unwrap();
    assert!(back.leaving());
    assert!(
        back.put_stray("mail", test_row("late"), &["z"])
            .await
            .is_err()
    );
    timeout(Duration::from_secs(15), async {
        while leader
            .get_stray_from("mail", "only-1", &[])
            .await
            .ok()
            .flatten()
            .is_none()
        {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("rows did not come back");
    timeout(Duration::from_secs(15), async {
        while back.fault().is_none() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a removed node that handed over says nothing");
    assert_eq!(back.fault().unwrap().to_string(), REMOVED);
    for n in followers[..2].iter().chain([&leader, &back]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_s_acknowledgement_replaces_neither_copy_nor_delete() {
    let (_dir, leader, followers) = wan_cluster_configured(
        &["a", "b", "z"],
        "[tables.mail]\ntype='stray'\nparity.nodes=2",
    )
    .await;
    let [a, b, z] = &followers[..] else { panic!() };
    timeout(Duration::from_secs(10), async {
        while followers.iter().any(|n| n.live_members().len() != 4) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    for i in 0..20 {
        b.put_stray("mail", test_row(&format!("old-{i}")), &["z", "b"])
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(10), async {
        while live_copies(z, "") != 20 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // It never learns of its removal: nothing may depend on its handing over. Heartbeat, maintenance and both
    // parity lanes stop, in the order `launch` starts them.
    {
        let mut tasks = z.0.tasks.lock().unwrap();
        assert_eq!(tasks.len(), 7, "launch starts other tasks now");
        for task in tasks.drain(1..5) {
            task.abort();
        }
    }
    let before = remove_unheard(&leader, z, &leader).await;
    timeout(Duration::from_secs(10), async {
        while live_copies(&leader, "") != 20 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // A node that was cut off together with it and has not caught up yet.
    b.0.links.store.seed(before.clone(), None).unwrap();
    for i in 0..20 {
        b.put_stray("mail", test_row(&format!("new-{i}")), &["b", "z"])
            .await
            .unwrap();
        b.delete_stray("mail", &format!("old-{i}")).await.unwrap();
    }
    let state = || {
        [&leader, a, b].map(|n| {
            (0..20).fold((0, 0), |(old, new), i| {
                (
                    old + live_copies(n, &format!("old-{i}")),
                    new + live_copies(n, &format!("new-{i}")),
                )
            })
        })
    };
    let right = timeout(Duration::from_secs(15), async {
        // The removed node's rows go to its heir.
        while state() != [(0, 20), (0, 0), (0, 20)] {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        right.is_ok(),
        "(deleted, confirmed) rows on leader, a, b: {:?}",
        state()
    );
    z.stop().await.unwrap();
    for n in [&leader, a, b] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_follows_a_leader_that_is_not_in_its_member_list() {
    let (_dir, leader, followers) = wan_cluster().await;
    let behind = &followers[1];
    // What it knew before the leader joined, as if it had been cut off since.
    let mut old = (*behind.0.links.store.roster()).clone();
    old.peers.remove(&leader.id());
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "joined".into();
    cfg.node.data_dir = leader.0.cfg.node.data_dir.with_file_name("joined");
    let token = authorize(&cfg, &leader);
    let joined = Node::join(cfg, &token).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while behind.0.links.store.roster().peers.len() != 4 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // Its maintenance, which would fetch the newer list, waits until the refusal is shown; it is run by hand
    // below.
    stop_maintenance(behind).await;
    pin_members(behind, &old).await;
    let has_table = || {
        let db = behind.connection().unwrap();
        let sql = "SELECT 1 FROM synchronized.sqlite_schema WHERE name='while_away'";
        db.prepare(sql).unwrap().exists([]).unwrap()
    };
    // It refuses the leader now. The leader's connection is set up again, so this shows the refusal at the
    // handshake; a stream that stays open is checked per frame (rpc.rs), which another test shows.
    leader.0.links.reset_channel(behind.id());
    let refused = leader
        .0
        .links
        .get(behind.id())
        .unwrap()
        .call::<_, ()>("ping", &())
        .await;
    assert!(refused.is_err(), "the leader still reaches it");
    leader
        .execute_synced("CREATE TABLE while_away(id)", &[])
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;
    assert!(!has_table(), "took entries from a leader it does not know");
    assert!(
        !behind
            .0
            .links
            .store
            .roster()
            .peers
            .contains_key(&leader.id())
    );
    // Another member named the newer list: it is fetched from one that answers.
    timeout(Duration::from_secs(15), async {
        let mut tries = 0;
        while behind.0.links.store.roster().peers.len() != 4 {
            let mut state = (Instant::now() - Duration::from_secs(2), tries);
            behind.refresh_members(&mut state).await;
            tries = state.1;
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("never fetched the newer member list");
    let caught_up = timeout(Duration::from_secs(15), async {
        loop {
            let db = behind.connection().unwrap();
            let sql = "SELECT 1 FROM synchronized.sqlite_schema WHERE name='while_away'";
            if db.prepare(sql).unwrap().exists([]).unwrap() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(caught_up.is_ok(), "never caught up");
    assert_eq!(behind.0.links.store.roster().peers.len(), 4);
    behind
        .execute_synced("INSERT INTO while_away VALUES(1)", &[])
        .await
        .unwrap();
    for n in followers.iter().chain([&leader, &joined]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_member_list_makes_no_row_absent() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "b"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let reader = &followers[1];
    let old = (*reader.0.links.store.roster()).clone();
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "joined".into();
    cfg.node.data_dir = leader.0.cfg.node.data_dir.with_file_name("joined");
    let token = authorize(&cfg, &leader);
    let joined = Node::join(cfg, &token).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while reader.0.links.store.roster().peers.len() != 4
            || [&leader, reader, &joined]
                .iter()
                .any(|n| n.live_members().len() != 4)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let row = Row {
        id: "kept".into(),
        value: "body".into(),
        blob: None,
    };
    joined
        .put_stray("mail", row.clone(), &["joined"])
        .await
        .unwrap();
    // A row with a file too, for the file read.
    let body = [5u8; 1000];
    joined
        .put_stray_reader("mail", test_row("file"), &body[..], &["joined"])
        .await
        .unwrap();
    let all = |n: &Node| {
        let n = n.clone();
        async move { n.query_stray("mail", "", &[], "id", 10, &[]).await }
    };
    // As after a split in which that node joined, and it stays so: its maintenance, which would fetch the newer
    // list, is stopped, so every read below meets the newer list only in the answers of the others. The row is
    // only on the node it does not know: each read must end in the retryable error, none in an absence.
    stop_maintenance(reader).await;
    pin_members(reader, &old).await;
    for round in 0..5 {
        let incomplete = |answer: std::io::Result<()>| match answer {
            Err(e) => assert_eq!(
                e.kind(),
                std::io::ErrorKind::NotConnected,
                "round {round}: {e}"
            ),
            Ok(()) => panic!("round {round}: answered with members unknown here"),
        };
        match round {
            0 | 1 => incomplete(
                reader
                    .get_stray_from("mail", "kept", &[])
                    .await
                    .map(|found| assert_eq!(found, None, "round {round}")),
            ),
            2 => {
                let page = all(reader).await.unwrap();
                assert!(!page.complete && page.rows.is_empty(), "round 2: {page:?}");
            }
            3 => incomplete(
                reader
                    .open_stray_file_from("mail", "file", None)
                    .await
                    .map(|_| ()),
            ),
            _ => incomplete(reader.delete_stray("mail", "kept").await),
        }
        let now = reader.0.links.store.roster();
        assert!(
            now.version() == old.version() && now.peers.keys().eq(old.peers.keys()),
            "the old list was replaced"
        );
    }
    // A node whose list is current still answers definitely, and finds what the old list hid.
    assert_eq!(
        leader.get_stray_from("mail", "none", &[]).await.unwrap(),
        None
    );
    assert_eq!(
        leader.get_stray_from("mail", "kept", &[]).await.unwrap(),
        Some(row.clone())
    );
    {
        use tokio::io::AsyncReadExt;
        let mut read = Vec::new();
        leader
            .open_stray_file_from("mail", "file", None)
            .await
            .unwrap()
            .read_to_end(&mut read)
            .await
            .unwrap();
        assert_eq!(read, body);
    }
    assert!(all(&leader).await.unwrap().complete);
    for n in followers.iter().chain([&leader, &joined]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_a_leader_without_a_majority_fails_in_time() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id INTEGER)", &[])
        .await
        .unwrap();
    for n in &followers {
        n.stop().await.unwrap();
    }
    let limit = Duration::from_millis(2 * ELECTION_MAX_MS + 1500);
    let first = timeout(limit, leader.execute_synced("INSERT INTO t VALUES(1)", &[]));
    // Queued behind the first, which stays open.
    let second = async {
        sleep(Duration::from_secs(1)).await;
        timeout(limit, leader.execute_synced("INSERT INTO t VALUES(2)", &[])).await
    };
    let (first, second) = tokio::join!(first, second);
    for answer in [
        first.expect("write hangs").err(),
        second.expect("queued write hangs").err(),
    ] {
        let error = answer.expect("confirmed without a majority");
        // As documented: the outcome is unknown, not a refusal to try again.
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error:?}");
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_write_whose_majority_answers_is_not_cut_short() {
    let (dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id INTEGER)", &[])
        .await
        .unwrap();
    // The leader cannot apply for longer than the bound for a lost majority; the voters keep answering.
    let writer = Connection::open(dir.path().join("leader/app.db")).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let hold = Duration::from_millis(ELECTION_MAX_MS + 2000);
    let release = async {
        sleep(hold).await;
        writer.execute_batch("COMMIT").unwrap();
    };
    let started = Instant::now();
    let (written, ()) = tokio::join!(
        leader.execute_synced("INSERT INTO t VALUES(1)", &[]),
        release
    );
    written.expect("cut short although its majority answers");
    assert!(started.elapsed() >= hold, "the write did not wait");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_admission_behind_a_stuck_membership_change_fails_in_time() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (peer, token) = join_request("late");
    for n in &followers {
        n.stop().await.unwrap();
    }
    // As a membership change that waits for the voters that are gone.
    let held = leader.0.membership_lock.lock().await;
    let limit = Duration::from_millis(2 * ELECTION_MAX_MS + 1500);
    let answer = timeout(
        limit,
        leader.admit(peer, token, test_grant(crate::auth::now() + 3600)),
    )
    .await
    .expect("admission hangs");
    let Err(error) = answer else {
        panic!("admitted without a majority")
    };
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    drop(held);
    leader.stop().await.unwrap();
}

// Stops a node's maintenance, which also fetches newer member lists, and waits until it has ended. Its place
// among the node's tasks: where start collects them (server, heartbeat, maintenance, ...).
#[cfg(test)]
async fn stop_maintenance(n: &Node) {
    const MAINTENANCE: usize = 2;
    let task = n.0.tasks.lock().unwrap().remove(MAINTENANCE);
    task.abort();
    let _ = task.await;
    // What it had handed to the writer, or begun on the rows itself, still runs: wait for that too.
    n.parity_write(|_| Ok(())).await.unwrap();
    n.with_target(|_| Ok(())).await.unwrap();
}
// Gives a node the member list old and checks that it keeps it: a fetch of a newer one that was under way when
// the maintenance stopped may still land.
#[cfg(test)]
async fn pin_members(n: &Node, old: &Roster) {
    for _ in 0..5 {
        n.0.links.store.seed(old.clone(), None).unwrap();
        sleep(Duration::from_millis(300)).await;
        if n.0.links.store.roster().version() == old.version() {
            return;
        }
    }
    panic!("the old member list does not stay");
}
// The voters as this node has them.
#[cfg(test)]
fn voter_set(n: &Node) -> BTreeSet<u64> {
    n.0.raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect()
}
// Until every follower is in the leader's Raft membership (a learner at least).
#[cfg(test)]
async fn all_in_raft(leader: &Node, followers: &[Node]) {
    timeout(Duration::from_secs(15), async {
        while followers.iter().any(|f| {
            leader
                .0
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .get_node(&f.id())
                .is_none()
        }) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("not all followers are in the membership");
}
// Holds a node's stray store until the returned sender is used or dropped: a drain waits meanwhile.
#[cfg(test)]
async fn hold_store(n: &Node) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (taken, take) = tokio::sync::oneshot::channel();
    let target = n.0.target.clone();
    let holder = std::thread::spawn(move || {
        let _store = target.lock().unwrap();
        taken.send(()).unwrap();
        let _ = held.recv();
    });
    take.await.unwrap();
    (release, holder)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_voter_skips_its_count_only_when_the_leader_says_it_was_removed() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (other, leaving) = (&followers[0], &followers[1]);
    let (release, holder) = hold_store(leaving).await;
    let left = {
        let n = leaving.clone();
        tokio::spawn(async move { n.leave().await })
    };
    timeout(Duration::from_secs(20), async {
        while !leaving.leaving() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("not retired");
    // The leader refuses it as a member it does not know (an old list, say), but has not removed it: that refusal
    // is no removal.
    stop_maintenance(&leader).await;
    let mut list = (*leader.0.links.store.roster()).clone();
    list.peers.remove(&leaving.id());
    assert!(!list.removed.contains(&leaving.0.peer.key));
    pin_members(&leader, &list).await;
    // Without it, the leader is the only voter left that answers.
    other.stop().await.unwrap();
    release.send(()).unwrap();
    holder.join().unwrap();
    let left = timeout(Duration::from_secs(40), left)
        .await
        .expect("leave hangs")
        .unwrap();
    assert!(
        left.is_err(),
        "left without its count on a refusal that is no removal"
    );
    assert!(!*leaving.0.stop.borrow());
    for n in [leaving, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_voter_counts_the_voters_the_leader_has() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c"]).await;
    all_in_raft(&leader, &followers).await;
    let voters = voter_set(&leader);
    let (mut voting, others): (Vec<&Node>, Vec<&Node>) =
        followers.iter().partition(|n| voters.contains(&n.id()));
    let (leaving, kept, learner) = (voting.remove(0), voting.remove(0), others[0]);
    // Its hand-over waits for its store, held here until the voters have changed behind its back.
    let (release, holder) = hold_store(leaving).await;
    let left = {
        let n = leaving.clone();
        tokio::spawn(async move { n.leave().await })
    };
    timeout(Duration::from_secs(20), async {
        while !leaving.leaving() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("not retired");
    // From now on it hears nothing from the leader, and does not learn that the learner takes the place of the
    // other voter, which stays a member and answers.
    let lost = |rate| {
        leader.0.links.get(leaving.id()).unwrap().lost[0]
            .store(rate, std::sync::atomic::Ordering::Relaxed)
    };
    lost(1000);
    leader
        .0
        .raft
        .change_membership(
            BTreeSet::from([leader.id(), leaving.id(), learner.id()]),
            true,
        )
        .await
        .unwrap();
    assert!(voter_set(leaving).contains(&kept.id()));
    // Without the leaving one, the leader is the only voter left that answers.
    learner.stop().await.unwrap();
    release.send(()).unwrap();
    holder.join().unwrap();
    let left = timeout(Duration::from_secs(40), left)
        .await
        .expect("leave hangs")
        .unwrap();
    assert!(
        left.is_err(),
        "left although the voters the leader has lose their majority without it"
    );
    assert!(!*leaving.0.stop.borrow());
    lost(0);
    for n in [kept, leaving, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_is_refused_while_the_voters_change() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    all_in_raft(&leader, &followers).await;
    let voters = voter_set(&leader);
    let learners: Vec<&Node> = followers
        .iter()
        .filter(|n| !voters.contains(&n.id()))
        .collect();
    let (x, y) = (learners[0], learners[1]);
    let name = x.0.peer.name.clone();
    x.stop().await.unwrap();
    y.stop().await.unwrap();
    // A change to voters that do not answer: the leader has both sets, the old and the new, and stays so.
    let change = {
        let l = leader.clone();
        let new = BTreeSet::from([leader.id(), x.id(), y.id()]);
        tokio::spawn(async move { l.0.raft.change_membership(new, true).await })
    };
    timeout(Duration::from_secs(5), async {
        while leader
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_joint_config()
            .len()
            < 2
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no joint membership");
    // Counted over both sets, three of the four voters without x answer; the new set has one of three.
    let answer = timeout(Duration::from_secs(20), leader.remove(&name))
        .await
        .expect("remove hangs");
    let error = answer.expect_err("removed while the voters change");
    assert!(
        error
            .to_string()
            .contains("change of the voters is under way"),
        "{error}"
    );
    change.abort();
    for n in followers
        .iter()
        .filter(|n| voters.contains(&n.id()))
        .chain([&leader])
    {
        n.stop().await.unwrap();
    }
}

// A new node of the given name as an admission names it, and the token of an authorization for it.
#[cfg(test)]
fn join_request(name: &str) -> (crate::Peer, Vec<u8>) {
    let mut seed = [0u8; crate::auth::SEED_LEN];
    aws_lc_rs::rand::fill(&mut seed).unwrap();
    let key = crate::auth::Identity::from_seed(&seed).unwrap().key();
    let peer = crate::Peer {
        zone: String::new(),
        id: crate::auth::node_id(&key),
        name: name.into(),
        addr: "127.0.0.1:9".parse().unwrap(),
        key,
        role: Default::default(),
        markers: Vec::new(),
    };
    (peer, b"token".to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_admission_that_replaces_a_member_fails_in_time_without_a_majority() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c"]).await;
    all_in_raft(&leader, &followers).await;
    let voters = voter_set(&leader);
    let old = followers
        .iter()
        .find(|n| !voters.contains(&n.id()))
        .unwrap();
    // It has left (retired, still running); a new node takes its name.
    leader.retire_member(old.id()).await.unwrap();
    let (peer, token) = join_request(&old.0.peer.name);
    // It no longer answers the leader: the removal's ping waits for its deadline.
    leader.0.links.get(old.id()).unwrap().lost[0].store(1000, std::sync::atomic::Ordering::Relaxed);
    // The majority goes while that ping waits.
    let gone: Vec<Node> = followers
        .iter()
        .filter(|n| voters.contains(&n.id()))
        .cloned()
        .collect();
    let stopping = tokio::spawn(async move {
        sleep(Duration::from_secs(1)).await;
        for n in &gone {
            n.stop().await.unwrap();
        }
    });
    let limit = Duration::from_millis(2 * ELECTION_MAX_MS + 1500);
    let answer = timeout(
        limit,
        leader.admit(peer, token, test_grant(crate::auth::now() + 3600)),
    )
    .await
    .expect("admission hangs");
    let Err(error) = answer else {
        panic!("admitted without a majority")
    };
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    stopping.await.unwrap();
    for n in [old, &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_lost_while_another_is_drained_stops_its_removal() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b"]).await;
    let voters = voter_set(&leader);
    assert!(followers.iter().all(|n| voters.contains(&n.id())));
    let (gone, drained) = (&followers[0], &followers[1]);
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    // Everything holds when remove starts; its drain waits for the store, held here until the other voter is
    // gone. Nothing is to be handed over, so the drain does not need that voter.
    let (release, holder) = hold_store(drained).await;
    let removal = {
        let l = leader.clone();
        tokio::spawn(async move { l.remove("b").await })
    };
    timeout(Duration::from_secs(20), async {
        while !drained.leaving() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("not retired");
    gone.stop().await.unwrap();
    release.send(()).unwrap();
    holder.join().unwrap();
    let removed = timeout(Duration::from_secs(40), removal)
        .await
        .expect("remove hangs")
        .unwrap();
    let error = removed.expect_err("removed b with a gone");
    assert!(
        error.to_string().contains("first bring back or remove a"),
        "{error}"
    );
    // The leader and b are still a majority of the voters.
    timeout(
        Duration::from_secs(15),
        leader.execute_synced("INSERT INTO t VALUES(1)", &[]),
    )
    .await
    .expect("no synced write any more")
    .unwrap();
    for n in [drained, &leader] {
        n.stop().await.unwrap();
    }
}

#[test]
fn a_write_whose_entry_was_discarded_is_not_run_again() {
    use openraft::errors::{ClientWriteError, ForwardToLeader};
    // Refused before it entered the log: the write is tried again (with the next leader).
    let before = write_refused(ClientWriteError::ForwardToLeader(ForwardToLeader::empty()));
    assert_eq!(before.kind(), std::io::ErrorKind::WouldBlock);
    // In the log and then discarded: another leader may have committed it.
    let after = write_refused(ClientWriteError::LogEntryDiscarded(ForwardToLeader::empty()));
    assert_eq!(after.kind(), std::io::ErrorKind::TimedOut, "{after}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_whose_answer_was_lost_is_answered_again_with_its_authorization() {
    let (dir, leader, followers) = wan_cluster().await;
    let (peer, request, link) = raw_join(dir.path(), "joiner", &leader);
    // The first answer is lost; the joiner, which never started, asks again with the same request.
    for attempt in 0..2 {
        let answer: Result<(Roster, u64)> = link.call("join", &request).await;
        let (roster, _) = answer.unwrap_or_else(|e| panic!("attempt {attempt}: {e}"));
        assert!(roster.peers.contains_key(&peer.id));
    }
    // Again after its authorization expired, and through a member that does not lead: the same answer. The key is a
    // member by now, so the handshake takes it.
    let identity = crate::auth::Identity::create(&dir.path().join("late.key")).unwrap();
    let late = crate::Peer {
        id: crate::auth::node_id(&identity.key()),
        name: "late".into(),
        zone: String::new(),
        addr: "127.0.0.1:2".parse().unwrap(),
        key: identity.key(),
        role: Default::default(),
        markers: Vec::new(),
    };
    let expiring = grant(&late.key, "late", &leader, crate::auth::now() + 3);
    let request = (
        late.clone(),
        identity.public_key().to_vec(),
        identity.sign(&late).unwrap(),
        expiring.clone(),
    );
    let shown = identity.with_authorization(&expiring).unwrap();
    let (roster, _) = Link::new(&leader.0.peer, &shown)
        .unwrap()
        .call::<_, (Roster, u64)>("join", &request)
        .await
        .unwrap();
    assert!(roster.peers.contains_key(&late.id));
    sleep(Duration::from_secs(4)).await;
    let follower = &followers[0];
    timeout(Duration::from_secs(10), async {
        while !follower.0.links.store.roster().peers.contains_key(&late.id) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let again = Link::new(&follower.0.peer, &shown)
        .unwrap()
        .call::<_, (Roster, u64)>("join", &request)
        .await;
    let (roster, _) = again.unwrap_or_else(|e| panic!("a retry after expiry was refused: {e}"));
    assert!(roster.peers.contains_key(&late.id));
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_on_a_leader_without_a_majority_gives_up_in_time() {
    let (dir, leader, followers) = wan_cluster().await;
    for f in &followers {
        f.stop().await.unwrap();
    }
    let mut cfg = leader.0.cfg.clone();
    cfg.node.listen = crate::test_listen();
    cfg.node.id = "joiner".into();
    cfg.node.data_dir = dir.path().join("joiner");
    let token = authorize(&cfg, &leader);
    // Every try ends with TimedOut after the leader's 4 s: not one budget per try, one for the join.
    let started = Instant::now();
    let joined = timeout(Duration::from_secs(120), Node::join(cfg, &token))
        .await
        .expect("join keeps trying for minutes");
    let error = joined.err().expect("joined without a majority");
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(75),
        "{:?}",
        started.elapsed()
    );
    leader.stop().await.unwrap();
}

// Requests and replies from one node to another that never arrive (per mille).
#[cfg(test)]
fn cut(from: &Node, to: &Node, rate: u64) {
    let link = from.0.links.get(to.id()).unwrap();
    link.lost[0].store(rate, std::sync::atomic::Ordering::Relaxed);
    link.lost[1].store(rate, std::sync::atomic::Ordering::Relaxed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_passes_the_read_barrier_only_after_it_applied_what_was_confirmed() {
    let (_dir, leader, followers) = wan_cluster().await;
    let behind = &followers[0];
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    behind.read_barrier().await.unwrap();
    // Held on a thread of its own, so that no lock is held across an await here.
    let hold = {
        let store = behind.0.links.store.clone();
        let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        std::thread::spawn(move || {
            let _apply = store.hold_apply();
            held.0.send(()).unwrap();
            let _ = release.1.recv();
        });
        held.1.recv().unwrap();
        release.0
    };
    leader
        .execute_synced("INSERT INTO t VALUES(1)", &[])
        .await
        .unwrap();
    let barrier = behind.read_barrier();
    tokio::pin!(barrier);
    assert!(
        timeout(Duration::from_secs(1), &mut barrier).await.is_err(),
        "passed the barrier before it applied a confirmed write"
    );
    drop(hold);
    timeout(Duration::from_secs(5), barrier)
        .await
        .expect("barrier hangs")
        .unwrap();
    let rows: i64 = behind
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_off_leader_cannot_pass_the_read_barrier() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    leader.read_barrier().await.unwrap();
    for f in &followers {
        cut(&leader, f, 1000);
        cut(f, &leader, 1000);
    }
    // The others elect a leader and confirm a write the old one cannot see.
    let other = timeout(Duration::from_secs(15), async {
        loop {
            for f in &followers {
                if f.leader() == Some(f.id())
                    && f.execute_synced("INSERT INTO t VALUES(1)", &[])
                        .await
                        .is_ok()
                {
                    return f;
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("no new leader");
    assert!(other.id() != leader.id());
    let started = Instant::now();
    let passed = leader.read_barrier().await;
    let error = passed.expect_err("a cut-off leader passed the barrier on its old copy");
    assert!(
        matches!(
            error.kind(),
            std::io::ErrorKind::TimedOut | std::io::ErrorKind::NotConnected
        ),
        "{error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "{:?}",
        started.elapsed()
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_barrier_asks_nothing_of_a_leader_the_detector_holds_unreachable() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let voters: Vec<u64> = leader
        .0
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    let asking = followers
        .iter()
        .find(|f| !voters.contains(&f.id()))
        .unwrap();
    asking.read_barrier().await.unwrap();
    for f in &followers {
        cut(&leader, f, 1000);
        cut(f, &leader, 1000);
    }
    timeout(Duration::from_secs(10), async {
        while !asking.suspects().contains(&leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the detector never held the cut-off leader unreachable");
    assert_eq!(
        asking.leader(),
        Some(leader.id()),
        "elected before the test began"
    );
    let link = asking.0.links.get(leader.id()).unwrap();
    let before = link.read_asks.load(std::sync::atomic::Ordering::Relaxed);
    let _ = timeout(Duration::from_secs(8), asking.read_barrier()).await;
    assert_eq!(
        link.read_asks.load(std::sync::atomic::Ordering::Relaxed),
        before,
        "asked a leader the detector holds unreachable"
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_barriers_recover_from_a_slow_spell_under_steady_load() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    let (i, _, _) = learner_of(&leader, &followers);
    let far = followers[i].clone();
    timeout(Duration::from_secs(20), async {
        while far.read_barrier().await.is_err() {}
    })
    .await
    .expect("no read point before the test began");
    let link = far.0.links.get(leader.id()).unwrap();
    // A slow spell: each read index takes longer than a caller waits (as through an election).
    link.read_delay_ms
        .store(6000, std::sync::atomic::Ordering::Relaxed);
    let began = Instant::now();
    let results = Arc::new(Mutex::new(Vec::new()));
    // Steady load, as a hub's posts: a barrier every 10 ms.
    let mut callers = Vec::new();
    while began.elapsed() < Duration::from_secs(16) {
        if began.elapsed() >= Duration::from_secs(4) {
            // Then a far but working leader: 300 ms for each read index.
            link.read_delay_ms
                .store(300, std::sync::atomic::Ordering::Relaxed);
        }
        let (far, results) = (far.clone(), results.clone());
        callers.push(tokio::spawn(async move {
            let started = began.elapsed();
            let passed = far.read_barrier().await.is_ok();
            results.lock().unwrap().push((started, passed));
        }));
        sleep(Duration::from_millis(10)).await;
    }
    for c in callers {
        c.await.unwrap();
    }
    let late: Vec<bool> = results
        .lock()
        .unwrap()
        .iter()
        .filter(|(started, _)| *started >= Duration::from_secs(10))
        .map(|(_, passed)| *passed)
        .collect();
    let passed = late.iter().filter(|p| **p).count();
    assert!(
        passed * 10 >= late.len() * 9,
        "{passed} of {} barriers passed 6 s after the slow spell ended",
        late.len()
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_barriers_follow_the_new_leader_within_a_moment() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    for f in &followers {
        f.read_barrier().await.unwrap();
    }
    for f in &followers {
        cut(&leader, f, 1000);
        cut(f, &leader, 1000);
    }
    let old = leader.id();
    // Every follower, voter or not, asks for barriers one after another from the cut on, as a hub does.
    let lags = timeout(
        Duration::from_secs(40),
        join_all(followers.iter().map(|f| async move {
            let changed = async {
                while f.leader().is_none_or(|l| l == old) {
                    sleep(Duration::from_millis(10)).await;
                }
                Instant::now()
            };
            let passed = async {
                while f.read_barrier().await.is_err() {
                    sleep(Duration::from_millis(10)).await;
                }
                Instant::now()
            };
            let (changed, passed) = tokio::join!(changed, passed);
            passed.saturating_duration_since(changed)
        })),
    )
    .await
    .expect("no barrier passed with the new leader");
    for lag in lags {
        assert!(
            lag < Duration::from_millis(1500),
            "a barrier passed {lag:?} after this node knew the new leader"
        );
    }
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_is_not_sent_to_a_leader_the_detector_holds_unreachable() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    // A member that is no voter: it does not take over itself.
    let voters: Vec<u64> = leader
        .0
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    let asking = followers
        .iter()
        .find(|f| !voters.contains(&f.id()))
        .unwrap();
    asking.read_barrier().await.unwrap();
    for f in &followers {
        cut(&leader, f, 1000);
        cut(f, &leader, 1000);
    }
    timeout(Duration::from_secs(10), async {
        while !asking.suspects().contains(&leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the detector never held the cut-off leader unreachable");
    assert_eq!(
        asking.leader(),
        Some(leader.id()),
        "elected before the test began"
    );
    let started = Instant::now();
    let written = asking.execute_synced("INSERT INTO t VALUES(1)", &[]).await;
    let took = started.elapsed();
    // Sent to the next leader, or never sent at all: never the unknown outcome of a write to a silent leader.
    if let Err(e) = &written {
        assert_eq!(e.kind(), std::io::ErrorKind::NotConnected, "{e}");
    }
    assert!(took < Duration::from_secs(6), "{took:?}");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_cut_off_from_its_leader_fails_the_read_barrier_in_time() {
    let (_dir, leader, followers) = wan_cluster().await;
    let away = &followers[0];
    away.read_barrier().await.unwrap();
    cut(away, &leader, 1000);
    cut(&leader, away, 1000);
    let started = Instant::now();
    let error = away
        .read_barrier()
        .await
        .expect_err("passed without its leader");
    assert!(
        matches!(
            error.kind(),
            std::io::ErrorKind::TimedOut | std::io::ErrorKind::NotConnected
        ),
        "{error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "{:?}",
        started.elapsed()
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_that_arrive_together_share_one_read_round() {
    use std::sync::atomic::Ordering::SeqCst;
    let (_dir, leader, followers) = wan_cluster().await;
    for node in [&followers[0], &leader] {
        node.read_barrier().await.unwrap();
        let before = node.0.read_started.load(SeqCst);
        let all = join_all((0..20).map(|_| node.read_barrier())).await;
        assert!(all.iter().all(Result::is_ok), "{all:?}");
        let rounds = node.0.read_started.load(SeqCst) - before;
        // The first caller's round, and the one that all others share.
        assert!(rounds <= 2, "{rounds} rounds for 20 callers");
    }
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_whose_leader_is_gone_gets_its_read_point_from_the_next_leader() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let asking = &followers[0];
    asking.read_barrier().await.unwrap();
    leader.stop().await.unwrap();
    // Its leader is still the one that is gone: the barrier waits for the next one (for its 5 s) instead of failing
    // at once.
    assert_eq!(asking.leader(), Some(leader.id()));
    let started = Instant::now();
    let first = asking.read_barrier().await;
    let took = started.elapsed();
    assert!(
        first.is_ok() || took >= Duration::from_millis(4500),
        "failed after {took:?} without waiting for the next leader: {first:?}"
    );
    assert!(took < Duration::from_secs(6), "{took:?}");
    // An election of two can take longer; the next leader gives it in the end.
    timeout(Duration::from_secs(20), async {
        while asking.read_barrier().await.is_err() {}
    })
    .await
    .expect("no read point from the next leader");
    assert_ne!(asking.leader(), Some(leader.id()));
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_barrier_callers_cut_off_from_the_leader_fail_within_their_own_five_seconds() {
    let (_dir, leader, followers) = wan_cluster().await;
    let away = &followers[0];
    away.read_barrier().await.unwrap();
    cut(away, &leader, 1000);
    cut(&leader, away, 1000);
    let timed = |delay: u64| async move {
        sleep(Duration::from_millis(delay)).await;
        let started = Instant::now();
        let result = away.read_barrier().await;
        (result, started.elapsed())
    };
    // The second caller comes while the first one's round is out, and must not wait for that round and then its own.
    let ((first, first_took), (second, second_took)) = tokio::join!(timed(0), timed(2000));
    for (result, took) in [(first, first_took), (second, second_took)] {
        let error = result.expect_err("passed without its leader");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::NotConnected,
            "no leader reachable is NotConnected: {error}"
        );
        assert!(took < Duration::from_millis(5600), "{took:?}");
    }
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// A joiner's member record and config, next to a mesh made by wan_cluster.
#[cfg(test)]
fn joiner_config(dir: &tempfile::TempDir, like: &Node) -> Config {
    let mut cfg = like.0.cfg.clone();
    cfg.node.id = "joiner".into();
    cfg.node.data_dir = dir.path().join("joiner");
    cfg.node.listen = crate::test_listen();
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_leader_whose_removal_answer_is_lost_is_not_said_to_be_unsent() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    // Whoever takes over removes the old leader, then the connection breaks before its answer leaves.
    for f in &followers {
        rpc::HOLD_REMOVE_ANSWERS
            .lock()
            .unwrap()
            .insert(f.id(), false);
    }
    let asking = followers.last().unwrap().clone();
    let name = leader.0.peer.name.clone();
    let removal = tokio::spawn(async move { asking.remove(&name).await });
    timeout(Duration::from_secs(40), async {
        while !rpc::HOLD_REMOVE_ANSWERS
            .lock()
            .unwrap()
            .values()
            .any(|held| *held)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("nobody took over the remove");
    rpc::HOLD_REMOVE_ANSWERS.lock().unwrap().clear();
    let error = timeout(Duration::from_secs(30), removal)
        .await
        .expect("remove hangs")
        .unwrap()
        .expect_err("answered without an answer");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a remove that ran is said to be safe to send again: {error}"
    );
    // It did run.
    let old = leader.id();
    timeout(Duration::from_secs(20), async {
        while followers[0].0.links.store.roster().peers.contains_key(&old) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the old leader was not removed after all");
    let _ = leader.stop().await;
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

// A member that is no voter, its config to come back with its data dir, and its admission as members() reports it.
#[cfg(test)]
fn learner_of(leader: &Node, followers: &[Node]) -> (usize, Config, u64) {
    let voters: Vec<u64> = leader
        .0
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    let i = followers
        .iter()
        .position(|f| !voters.contains(&f.id()))
        .unwrap();
    let mut cfg = followers[i].0.cfg.clone();
    cfg.node.listen = followers[i].0.peer.addr;
    let generation = leader
        .members()
        .into_iter()
        .find(|m| m.id == followers[i].id())
        .unwrap()
        .generation;
    (i, cfg, generation)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_key_never_joins_again_even_with_a_fresh_authorization() {
    let (dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    let (i, cfg, generation) = learner_of(&leader, &followers);
    let z = followers[i].id();
    followers[i].stop().await.unwrap();
    leader.remove_id(z, generation).await.unwrap();
    // With its data dir: refused before it asks anyone.
    let refused = Node::join(cfg.clone(), &authorize(&cfg, &leader))
        .await
        .map(|_| ())
        .expect_err("a removed data dir joined again");
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    // Its key in an empty data dir, with a fresh authorization the operator signed for it: the members refuse it.
    let mut fresh = cfg.clone();
    fresh.node.data_dir = dir.path().join("z-again");
    std::fs::create_dir_all(&fresh.node.data_dir).unwrap();
    std::fs::copy(
        cfg.node.data_dir.join(&cfg.node.key),
        fresh.node.data_dir.join(&fresh.node.key),
    )
    .unwrap();
    fresh.node.listen = crate::test_listen();
    let refused = timeout(
        Duration::from_secs(20),
        Node::join(fresh.clone(), &authorize(&fresh, &leader)),
    )
    .await
    .expect("join hangs")
    .map(|_| ())
    .expect_err("a removed key joined again");
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    // Nor through the leader directly (as a member that took the TLS handshake would ask it).
    let (mut peer, _) = join_request("z");
    peer.key = followers[i].0.peer.key.clone();
    peer.id = z;
    let refused = leader
        .admit(
            peer,
            b"fresh".to_vec(),
            test_grant(crate::auth::now() + 3600),
        )
        .await
        .map(|_| ())
        .expect_err("the leader admitted a removed key");
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    assert!(refused.to_string().contains("was a member"), "{refused}");
    assert!(!leader.0.links.store.roster().peers.contains_key(&z));
    // A repeated remove finds nothing to remove.
    let repeated = leader.remove_id(z, generation).await;
    let error = repeated.expect_err("removed twice");
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    for (j, n) in followers.iter().enumerate() {
        if j != i {
            n.stop().await.unwrap();
        }
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_drain_answer_after_retirement_is_not_said_to_be_unsent() {
    let (_dir, leader, followers) = wan_cluster_with(&["a", "b", "c", "d"]).await;
    let (i, _, generation) = learner_of(&leader, &followers);
    let z = followers[i].id();
    rpc::HELD_DRAIN.store(false, std::sync::atomic::Ordering::SeqCst);
    rpc::HOLD_DRAIN_ANSWERS.lock().unwrap().insert(z);
    let removal = tokio::spawn({
        let leader = leader.clone();
        async move { leader.remove_id(z, generation).await }
    });
    timeout(Duration::from_secs(30), async {
        while !rpc::HELD_DRAIN.load(std::sync::atomic::Ordering::SeqCst) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the member was never drained");
    rpc::HOLD_DRAIN_ANSWERS.lock().unwrap().remove(&z);
    let error = timeout(Duration::from_secs(20), removal)
        .await
        .expect("remove hangs")
        .unwrap()
        .expect_err("answered without an answer");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a remove that retired the member is said to be safe to send again: {error}"
    );
    assert!(leader.0.links.store.roster().is_retired(z));
    for n in followers.iter().chain([&leader]) {
        let _ = n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_show_a_member_whose_leave_has_not_ended() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (other, left) = (&followers[0], &followers[1]);
    assert!(leader.members().iter().all(|m| !m.retired));
    // Retired, as a leave or a remove does first, and not removed: as after a leave that failed.
    leader.retire_member(left.id()).await.unwrap();
    let retired = |n: &Node| {
        n.members()
            .into_iter()
            .filter(|m| m.retired)
            .map(|m| m.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(retired(&leader), [left.id()]);
    other.read_barrier().await.unwrap();
    assert_eq!(retired(other), [left.id()]);
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_upgrade_check_names_what_keeps_the_mesh_from_an_update() {
    // A mesh of one, that nobody joined: nothing.
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("alone");
    let alone = Node::found(cfg).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while alone.leader() != Some(alone.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        alone.upgrade_blockers().await.unwrap(),
        Vec::<String>::new()
    );
    alone.stop().await.unwrap();
    let (_dir, leader, followers) = wan_cluster().await;
    let has = |why: &[String], what: &str| why.iter().any(|w| w.contains(what));
    // Just joined.
    let why = leader.upgrade_blockers().await.unwrap();
    assert!(has(&why, "joined less than 5 minutes ago"), "{why:?}");
    assert!(!has(&why, "retired") && !has(&why, "removed"), "{why:?}");
    // A leave that has not ended.
    let x = &followers[1];
    leader.retire_member(x.id()).await.unwrap();
    let why = followers[0].upgrade_blockers().await.unwrap();
    assert!(
        has(&why, &format!("(id {}, generation 0) is retired", x.id())),
        "{why:?}"
    );
    // Removed: it may still hand over.
    leader.remove_id(x.id(), 0).await.unwrap();
    let why = leader.upgrade_blockers().await.unwrap();
    assert!(!has(&why, "retired"), "{why:?}");
    assert!(
        has(&why, &format!("node {} was removed 0 h ago", x.id())),
        "{why:?}"
    );
    for n in [&followers[0], &leader] {
        n.stop().await.unwrap();
    }
    let _ = x.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_cut_off_alone_does_not_depose_the_leader_when_it_returns() {
    use std::sync::atomic::Ordering::Relaxed;
    let (_dir, leader, followers) = wan_cluster().await;
    let lone = &followers[1];
    let term = |n: &Node| n.0.raft.metrics().borrow_watched().current_term;
    let before = term(&leader);
    // Nothing reaches it and nothing leaves it.
    let cut = |rate| {
        for n in [&leader, &followers[0]] {
            n.0.links.get(lone.id()).unwrap().lost[0].store(rate, Relaxed);
            lone.0.links.get(n.id()).unwrap().lost[0].store(rate, Relaxed);
        }
    };
    cut(1000);
    // Several of its election timeouts.
    sleep(Duration::from_millis(3 * ELECTION_MAX_MS)).await;
    let raised = term(lone);
    cut(0);
    timeout(Duration::from_secs(15), async {
        while lone.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the returning voter does not follow the leader");
    assert_eq!(raised, before, "the lone voter counted up terms");
    assert_eq!(
        (leader.leader(), term(&leader)),
        (Some(leader.id()), before),
        "the leader stepped down for the returning voter"
    );
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_idempotent_write_of_the_spec_runs_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("only");
    let node = Node::found(cfg).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while node.leader() != Some(node.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for sql in [
        "CREATE TABLE ops(id TEXT PRIMARY KEY NOT NULL)",
        // What the example said before: a TEXT PRIMARY KEY of an ordinary table takes NULL, every one distinct.
        "CREATE TABLE nullable(id TEXT PRIMARY KEY)",
        // A column that would skip a duplicate on its own: INSERT OR ABORT overrides it.
        "CREATE TABLE skips(id TEXT PRIMARY KEY ON CONFLICT IGNORE)",
        "CREATE TABLE acct(n INTEGER)",
        "INSERT INTO acct VALUES(0)",
    ] {
        node.execute_synced(sql, &[]).await.unwrap();
    }
    let balance = || -> i64 {
        node.connection()
            .unwrap()
            .query_row("SELECT n FROM synchronized.acct", [], |r| r.get(0))
            .unwrap()
    };
    let run = |first: &str| {
        node.transaction_synced(vec![
            (first.to_owned(), Vec::new()),
            ("UPDATE acct SET n = n + 1".to_owned(), Vec::new()),
        ])
    };
    // SPEC: the id first, with INSERT OR ABORT; the second run fails on it and changes nothing.
    run("INSERT OR ABORT INTO ops(id) VALUES('op-1')")
        .await
        .unwrap();
    let Err(again) = run("INSERT OR ABORT INTO ops(id) VALUES('op-1')").await else {
        panic!("the same write ran twice");
    };
    assert!(again.to_string().contains("UNIQUE"), "{again}");
    assert_eq!(balance(), 1);
    // A receipt without an id is refused, and the write changes nothing.
    let Err(null) = run("INSERT OR ABORT INTO ops(id) VALUES(NULL)").await else {
        panic!("a receipt without an id was taken");
    };
    assert!(null.to_string().contains("NOT NULL"), "{null}");
    assert_eq!(balance(), 1);
    // Also on a column declared ON CONFLICT IGNORE.
    for _ in 0..2 {
        let _ = run("INSERT OR ABORT INTO skips(id) VALUES('op-3')").await;
    }
    assert_eq!(balance(), 2);
    // Without OR ABORT that column skips the duplicate, and the increment runs again.
    for _ in 0..2 {
        run("INSERT INTO skips(id) VALUES('op-4')").await.unwrap();
    }
    assert_eq!(balance(), 4);
    // What the SPEC said before: with ON CONFLICT DO NOTHING the second run increments again.
    for _ in 0..2 {
        run("INSERT INTO ops(id) VALUES('op-2') ON CONFLICT DO NOTHING")
            .await
            .unwrap();
    }
    assert_eq!(balance(), 6);
    // Without NOT NULL both runs with a NULL id are taken, and the increment runs twice.
    for _ in 0..2 {
        run("INSERT OR ABORT INTO nullable(id) VALUES(NULL)")
            .await
            .unwrap();
    }
    assert_eq!(balance(), 8);
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_is_taken_through_a_member_that_does_not_lead() {
    let (dir, leader, followers) = wan_cluster().await;
    let token = authorize(&joiner_config(&dir, &leader), &leader);
    // Another voter leads now; the member the authorization names follows.
    let next = &followers[0];
    leader
        .0
        .raft
        .trigger()
        .transfer_leader(next.id())
        .await
        .unwrap();
    timeout(Duration::from_secs(15), async {
        while next.leader() != Some(next.id()) || leader.leader() != Some(next.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("leadership did not move");
    let joined = timeout(
        Duration::from_secs(20),
        Node::join(joiner_config(&dir, &leader), &token),
    )
    .await
    .expect("no join was taken while the member it went through does not lead")
    .unwrap();
    assert!(next.0.links.store.roster().peers.contains_key(&joined.id()));
    // The authorization admits no other node: another key, even under the same name, is refused.
    let mut other = joiner_config(&dir, &leader);
    other.node.data_dir = dir.path().join("other");
    crate::auth::Identity::create(&other.node.data_dir.join(&other.node.key)).unwrap();
    let refused = timeout(Duration::from_secs(20), Node::join(other, &token))
        .await
        .expect("hangs")
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    for n in followers.iter().chain([&leader, &joined]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_without_a_valid_authorization_is_refused_for_good() {
    let (dir, leader, followers) = wan_cluster().await;
    let cfg = joiner_config(&dir, &leader);
    let key = crate::auth::Identity::open_or_create(&cfg.node.data_dir.join(&cfg.node.key))
        .unwrap()
        .key();
    let other = crate::auth::OperatorKey::from_seed(&[9; crate::auth::SEED_LEN]).unwrap();
    let mut unpinned = grant(&key, "joiner", &leader, crate::auth::now() + 3600);
    unpinned = other
        .authorize(&crate::codec::from_slice(&unpinned.grant).unwrap())
        .unwrap();
    for (what, authorization) in [
        // Expired by the members' clocks (an hour ago).
        (
            "expired",
            grant(&key, "joiner", &leader, crate::auth::now() - 3600),
        ),
        (
            "for another key",
            grant(&[9; 32], "joiner", &leader, crate::auth::now() + 3600),
        ),
        (
            "for another name",
            grant(&key, "other", &leader, crate::auth::now() + 3600),
        ),
        ("by an operator key no node pins", unpinned),
    ] {
        let refused = timeout(
            Duration::from_secs(20),
            Node::join(cfg.clone(), &authorization),
        )
        .await
        .expect("hangs")
        .map(|_| ())
        .unwrap_err();
        assert_eq!(
            refused.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{what}: no retry can change this: {refused}"
        );
    }
    // As `join` does: a refusal whose alert was lost because the member closed first is asked again. Whether that
    // shows as a reset or as a request canceled on a closed connection is a race.
    let refused = |shown: crate::auth::Identity, request: JoinRequest| {
        let member = leader.0.peer.clone();
        async move {
            for _ in 0..20 {
                let answer = Link::new(&member, &shown)
                    .unwrap()
                    .call_as_guest::<_, (Roster, u64)>("join", &request)
                    .await;
                match answer {
                    Err(e) if join_retryable(&e) => sleep(Duration::from_millis(100)).await,
                    other => return other.map(|_| ()).unwrap_err(),
                }
            }
            panic!("every try was cut off before an answer")
        }
    };
    // Without an authorization in its certificate: refused in the TLS handshake.
    let (_, request, _) = raw_join(dir.path(), "bare", &leader);
    let bare = crate::auth::Identity::open(&dir.path().join("bare.key")).unwrap();
    let error = refused(bare, request.clone()).await;
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    // Another key's authorization in its certificate, and the request of that key: refused in the handshake too.
    let thief = crate::auth::Identity::create(&dir.path().join("thief.key")).unwrap();
    let error = refused(
        thief.with_authorization(&request.3).unwrap(),
        request.clone(),
    )
    .await;
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    // Refusals the joiner does not make itself, from a request sent past its own checks: the authorization is for
    // another name (the handshake takes it, the key matches), or the record was changed after it was signed.
    let (_, request, _) = raw_join(dir.path(), "named", &leader);
    let named = crate::auth::Identity::open(&dir.path().join("named.key")).unwrap();
    let other_name = grant(
        &request.0.key,
        "someone-else",
        &leader,
        crate::auth::now() + 3600,
    );
    let mut wrong_name = request.clone();
    wrong_name.3 = other_name.clone();
    let error = refused(named.with_authorization(&other_name).unwrap(), wrong_name).await;
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(error.to_string().contains("for name"), "{error}");
    let mut tampered = request.clone();
    tampered.0.addr = "127.0.0.1:3".parse().unwrap();
    let error = refused(named.with_authorization(&request.3).unwrap(), tampered).await;
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(error.to_string().contains("identity mismatch"), "{error}");
    assert!(
        !leader
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .any(|p| p.name == "bare" || p.name == "named")
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// A voter whose disk is gone asks again within the 5 minutes with the authorization that admitted it, at a leader
// elected since, which never heard it run: it must not get its old Raft identity back without its log and vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wiped_voter_retrying_its_join_at_a_new_leader_is_refused() {
    let (dir, leader, followers) = wan_cluster().await;
    let a = &followers[0];
    // A voter's seat comes free: the joiner takes it.
    followers[1].stop().await.unwrap();
    timeout(Duration::from_secs(30), async {
        while leader.remove("slow").await.is_err() {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("slow not removed");
    let mut cfg = joiner_config(&dir, &leader);
    cfg.node.listen = crate::test_listen();
    let key = crate::auth::Identity::open_or_create(&cfg.node.data_dir.join(&cfg.node.key))
        .unwrap()
        .key();
    let authorization = crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: cfg.cluster.mesh.clone(),
            node: key,
            name: cfg.node.id.clone(),
            expires: crate::auth::now() + 3600,
            via: vec![leader.contact(), a.contact()],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap();
    let joiner = Node::join(cfg.clone(), &authorization).await.unwrap();
    let j = joiner.id();
    // It becomes the third voter.
    timeout(Duration::from_secs(20), async {
        while !voter_set(&leader).contains(&j) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the joiner never became a voter");
    cfg.node.listen = joiner.0.peer.addr;
    joiner.stop().await.unwrap();
    // Its disk is gone; its key is left.
    let key = std::fs::read(cfg.node.data_dir.join(&cfg.node.key)).unwrap();
    std::fs::remove_dir_all(&cfg.node.data_dir).unwrap();
    std::fs::create_dir_all(&cfg.node.data_dir).unwrap();
    std::fs::write(cfg.node.data_dir.join(&cfg.node.key), &key).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(
        cfg.node.data_dir.join(&cfg.node.key),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    // Another voter leads now, and has not heard the node run.
    leader
        .0
        .raft
        .trigger()
        .transfer_leader(a.id())
        .await
        .unwrap();
    timeout(Duration::from_secs(15), async {
        while a.leader() != Some(a.id()) || leader.leader() != Some(a.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("leadership did not move");
    for n in [&leader, a] {
        n.0.links.store.marks.lock().unwrap().forget(j);
    }
    let retried = timeout(Duration::from_secs(40), Node::join(cfg, &authorization))
        .await
        .expect("join hangs");
    let error = match retried {
        Ok(back) => {
            back.stop().await.unwrap();
            panic!("a wiped voter took its old identity back at the new leader")
        }
        Err(e) => e,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(error.to_string().contains("was a member"), "{error}");
    for n in [a, &leader] {
        n.stop().await.unwrap();
    }
}

// One member the authorization names refuses it (its config does not pin the operator key yet, as in the middle
// of a rotation): the join goes on to the next member it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_refused_by_one_member_it_names_tries_the_next() {
    let (dir, leader, followers) = wan_cluster().await;
    let fast = &followers[0];
    let mut unpinned = fast.0.cfg.clone();
    unpinned.node.listen = fast.0.peer.addr;
    unpinned.cluster.operator_keys = vec![
        crate::auth::OperatorKey::from_seed(&[9; crate::auth::SEED_LEN])
            .unwrap()
            .pin(),
    ];
    fast.stop().await.unwrap();
    let fast = Node::start(unpinned).await.unwrap();
    let cfg = joiner_config(&dir, &leader);
    let key = crate::auth::Identity::open_or_create(&cfg.node.data_dir.join(&cfg.node.key))
        .unwrap()
        .key();
    let grant = |via: Vec<crate::auth::Contact>| {
        crate::auth::testing::operator()
            .authorize(&crate::auth::Grant {
                mesh: cfg.cluster.mesh.clone(),
                node: key.clone(),
                name: cfg.node.id.clone(),
                expires: crate::auth::now() + 3600,
                via,
                role: Default::default(),
                markers: Vec::new(),
                issued: 0,
            })
            .unwrap()
    };
    // Through that member alone: refused for good.
    let refused = timeout(
        Duration::from_secs(30),
        Node::join(cfg.clone(), &grant(vec![fast.contact()])),
    )
    .await
    .expect("join hangs")
    .map(|_| ())
    .unwrap_err();
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    // Naming it first and the leader second: joined.
    let joined = timeout(
        Duration::from_secs(30),
        Node::join(cfg.clone(), &grant(vec![fast.contact(), leader.contact()])),
    )
    .await
    .expect("join hangs")
    .unwrap_or_else(|e| panic!("stopped at the member that refused: {e}"));
    for n in [&joined, &fast, &followers[1], &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_that_meets_no_majority_is_not_refused_for_good() {
    let (dir, leader, followers) = wan_cluster().await;
    let (_, request, _) = raw_join(dir.path(), "joiner", &leader);
    let shown = crate::auth::Identity::open(&dir.path().join("joiner.key"))
        .unwrap()
        .with_authorization(&request.3)
        .unwrap();
    for f in &followers {
        f.stop().await.unwrap();
    }
    // While it waits for a majority, and after it stepped down: every answer may pass, none is for good.
    let mut kinds = BTreeSet::new();
    let until = Instant::now() + Duration::from_secs(15);
    while Instant::now() < until {
        let link = Link::new(&leader.0.peer, &shown).unwrap();
        let answer: Result<(Roster, u64)> = link.call("join", &request).await;
        let error = answer.err().expect("admitted without a majority");
        assert_ne!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied,
            "{error}"
        );
        kinds.insert(format!("{:?}", error.kind()));
        // A new connection each time, but not thousands of them.
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        kinds.contains("WouldBlock"),
        "the leader never stepped down: {kinds:?}"
    );
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_finds_it_is_an_older_copy_says_why_it_stopped() {
    let (_dir, leader, followers) = wan_cluster().await;
    let old = &followers[0];
    assert!(old.fault().is_none());
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("seen", "abc-99".parse().unwrap());
    old.0.links.store.note(leader.id(), &later);
    timeout(Duration::from_secs(10), async {
        while old.fault().is_none() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("stopped without saying why");
    let fault = old.fault().unwrap();
    assert_eq!(
        (fault.kind(), fault.to_string()),
        (std::io::ErrorKind::PermissionDenied, OLD_COPY.into())
    );
    // Stopped by its owner: no fault.
    followers[1].stop().await.unwrap();
    assert!(followers[1].fault().is_none());
    old.stop().await.unwrap();
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_behind_on_a_removal_does_not_let_the_removed_node_start() {
    let (_dir, leader, followers) = wan_cluster_configured(
        &["fast", "slow"],
        "[tables.mail]\ntype='stray'\nparity.nodes=1",
    )
    .await;
    let (behind, z) = (&followers[0], &followers[1]);
    // A row only it holds: start must say that it was not handed over.
    z.put_stray("mail", test_row("only"), &["slow"])
        .await
        .unwrap();
    let mut cfg = z.0.cfg.clone();
    cfg.node.listen = z.0.peer.addr;
    let listed = (*leader.0.links.store.roster()).clone();
    z.stop().await.unwrap();
    leader.remove(&cfg.node.id).await.unwrap();
    // One member has not applied the removal yet, and still lists the node.
    for task in behind.0.tasks.lock().unwrap().drain(2..3) {
        task.abort();
    }
    behind.0.links.store.seed(listed, None).unwrap();
    let started = Instant::now();
    // The members that applied the removal outweigh the one that has not: it starts only to hand over its row.
    let back = Node::start(cfg)
        .await
        .unwrap_or_else(|e| panic!("a removed node with a row no member has did not start: {e}"));
    assert!(back.leaving(), "a removed node started as a member");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    back.stop().await.unwrap();
    behind.stop().await.unwrap();
    leader.stop().await.unwrap();
}

// A lost or retired operator key: its pin goes out of every node's config, a new one comes in, the nodes restart.
// Then only the new key's authorizations admit; the members carry on as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_key_is_replaced_by_the_pins_in_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let old = crate::auth::testing::operator();
    let new = crate::auth::OperatorKey::from_seed(&[8; crate::auth::SEED_LEN]).unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.cluster.voters = 1;
    cfg.node.data_dir = dir.path().join("leader");
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let signed = |by: &crate::auth::OperatorKey, c: &Config, via: &Node| {
        let key = crate::auth::Identity::open_or_create(&c.node.data_dir.join(&c.node.key))
            .unwrap()
            .key();
        by.authorize(&crate::auth::Grant {
            mesh: c.cluster.mesh.clone(),
            node: key,
            name: c.node.id.clone(),
            expires: crate::auth::now() + 3600,
            via: vec![via.contact()],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap()
    };
    let member_cfg = |name: &str| {
        let mut c = cfg.clone();
        c.node.id = name.into();
        c.node.data_dir = dir.path().join(name);
        c
    };
    let a_cfg = member_cfg("a");
    let a = Node::join(a_cfg.clone(), &signed(old, &a_cfg, &leader))
        .await
        .unwrap();
    // The new key is not pinned yet.
    let b_cfg = member_cfg("b");
    let early = Node::join(b_cfg.clone(), &signed(&new, &b_cfg, &leader))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        early.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{early}"
    );
    // Rotated: every node's config pins the new key only, and each node starts again with it.
    let pins = vec![new.pin()];
    let mut restarted = Vec::new();
    for n in [&leader, &a] {
        let mut c = n.0.cfg.clone();
        c.node.listen = n.0.peer.addr;
        c.cluster.operator_keys = pins.clone();
        n.stop().await.unwrap();
        restarted.push(c);
    }
    let leader = Node::start(restarted[0].clone()).await.unwrap();
    let a = Node::start(restarted[1].clone()).await.unwrap();
    let mut b_cfg = member_cfg("b");
    b_cfg.cluster.operator_keys = pins.clone();
    let c_cfg = {
        let mut c = member_cfg("c");
        c.cluster.operator_keys = pins.clone();
        c
    };
    let refused = Node::join(c_cfg.clone(), &signed(old, &c_cfg, &leader))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    // The joiner pins the old key, the members do not: refused by them, in the TLS handshake.
    let mut stale = member_cfg("d");
    stale.cluster.operator_keys = vec![old.pin()];
    let refused = Node::join(stale.clone(), &signed(old, &stale, &leader))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{refused}"
    );
    let b = Node::join(b_cfg.clone(), &signed(&new, &b_cfg, &a))
        .await
        .unwrap_or_else(|e| panic!("the new operator key's authorization was refused: {e}"));
    leader
        .execute_synced("CREATE TABLE after_rotation(id)", &[])
        .await
        .unwrap();
    for n in [&b, &a, &leader] {
        n.stop().await.unwrap();
    }
}

// What a join request and an admission in the log weigh, and a member list of 100 members: the key id keeps member
// records at 32 bytes per key; only a join and an admission carry full keys and signatures.
#[test]
fn what_a_join_and_an_admission_weigh() {
    let joiner = crate::auth::Identity::from_seed(&[3; crate::auth::SEED_LEN]).unwrap();
    let leader = crate::auth::Identity::from_seed(&[4; crate::auth::SEED_LEN]).unwrap();
    let peer = |i: u64, key: Vec<u8>| crate::Peer {
        zone: "eu".into(),
        id: crate::auth::node_id(&key),
        name: format!("hub-{i:03}"),
        addr: format!("10.0.{}.{}:7400", i / 250, i % 250)
            .parse()
            .unwrap(),
        key,
        role: Default::default(),
        markers: Vec::new(),
    };
    let me = peer(1, joiner.key());
    let authorization = crate::auth::testing::operator()
        .authorize(&crate::auth::Grant {
            mesh: "example".into(),
            node: joiner.key(),
            name: me.name.clone(),
            expires: crate::auth::now() + 3600,
            via: vec![crate::auth::Contact {
                addr: "fra-1.example.net:7400".into(),
                key: leader.key(),
            }],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap();
    let request: JoinRequest = (
        me.clone(),
        joiner.public_key().to_vec(),
        joiner.sign(&me).unwrap(),
        authorization.clone(),
    );
    let request = crate::codec::to_vec(&request).unwrap().len();
    let admission = crate::codec::to_vec(&Command::Admitted {
        token: authorization.token().unwrap(),
        admitted: crate::auth::now(),
        signature: leader.sign(&me).unwrap(),
        signer_key: leader.public_key().to_vec(),
        peer: me.clone(),
        signer: 1,
        issued: 0,
    })
    .unwrap()
    .len();
    let mut roster = Roster::default();
    for i in 0..100u64 {
        roster.register(peer(i, crate::auth::hash(&i.to_le_bytes())));
        roster
            .removed
            .insert(crate::auth::hash(&(i + 1000).to_le_bytes()));
    }
    let members = crate::codec::to_vec(&roster).unwrap().len();
    let text = authorization.to_text().unwrap().len();
    eprintln!(
        "sizes: join request {request} B, admission entry {admission} B, authorization file {text} B, \
         member list of 100 members and 100 removed keys {members} B"
    );
    assert!(request < 16 * 1024, "{request}");
    assert!(admission < 8 * 1024, "{admission}");
    assert!(members < 32 * 1024, "{members}");
}

#[tokio::test]
async fn start_and_found_say_when_the_data_dir_can_never_do_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("empty");
    let error = Node::start(cfg.clone()).await.map(|_| ()).unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
    let founded = Node::found(cfg.clone()).await.unwrap();
    founded.stop().await.unwrap();
    let error = Node::found(cfg).await.map(|_| ()).unwrap_err();
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_that_arrives_after_the_node_learned_it_is_an_older_copy_is_not_installed() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.cluster.voters = 1;
    cfg.node.data_dir = dir.path().join("leader");
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    leader
        .execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    leader
        .execute_synced("INSERT INTO account VALUES(7)", &[])
        .await
        .unwrap();
    // The new member can only catch up from a snapshot.
    let raft = &leader.0.raft;
    raft.trigger().snapshot().await.unwrap();
    let id = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = raft.metrics().borrow_watched().snapshot {
                break id;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    raft.trigger().purge_log(id.index).await.unwrap();
    let mut joiner = cfg.clone();
    joiner.node.id = "joiner".into();
    joiner.node.data_dir = dir.path().join("joiner");
    let token = authorize(&joiner, &leader);
    // Its snapshot arrives in full, then waits before it is installed.
    rpc::HOLD_SNAPSHOTS_FROM
        .lock()
        .unwrap()
        .insert(leader.id(), false);
    let joiner = Node::join(joiner, &token).await.unwrap();
    for task in joiner.0.tasks.lock().unwrap().drain(2..3) {
        task.abort();
    }
    timeout(Duration::from_secs(20), async {
        while rpc::HOLD_SNAPSHOTS_FROM.lock().unwrap().get(&leader.id()) != Some(&true) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no snapshot was sent");
    // Meanwhile it learns that it is an older copy of itself.
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("seen", "abc-99".parse().unwrap());
    joiner.0.links.store.note(leader.id(), &later);
    assert!(joiner.0.links.store.stale());
    rpc::HOLD_SNAPSHOTS_FROM
        .lock()
        .unwrap()
        .remove(&leader.id());
    sleep(Duration::from_secs(5)).await;
    let rows = joiner
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM account", [], |r| r.get::<_, i64>(0));
    assert!(
        rows.is_err(),
        "an older copy installed a snapshot: {rows:?}"
    );
    assert_eq!(joiner.0.raft.metrics().borrow_watched().snapshot, None);
    joiner.stop().await.unwrap();
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_already_handed_to_raft_is_not_installed_once_the_node_learns_it_is_an_older_copy()
 {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.cluster.voters = 1;
    cfg.node.data_dir = dir.path().join("leader");
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    leader
        .execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    leader
        .execute_synced("INSERT INTO account VALUES(7)", &[])
        .await
        .unwrap();
    // The new member can only catch up from a snapshot.
    let raft = &leader.0.raft;
    raft.trigger().snapshot().await.unwrap();
    let id = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = raft.metrics().borrow_watched().snapshot {
                break id;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    raft.trigger().purge_log(id.index).await.unwrap();
    let mut joiner = cfg.clone();
    joiner.node.id = "joiner".into();
    joiner.node.data_dir = dir.path().join("joiner");
    let token = authorize(&joiner, &leader);
    // Its snapshot arrives in full, passes every check of the transfer, and waits in the store before it is
    // installed.
    let app = joiner.node.data_dir.join("app.db");
    crate::synchronized::HOLD_INSTALLS
        .lock()
        .unwrap()
        .insert(app.clone(), false);
    let joiner = Node::join(joiner, &token).await.unwrap();
    for task in joiner.0.tasks.lock().unwrap().drain(2..3) {
        task.abort();
    }
    timeout(Duration::from_secs(20), async {
        while crate::synchronized::HOLD_INSTALLS.lock().unwrap().get(&app) != Some(&true) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no snapshot was sent");
    // Meanwhile it learns that it is an older copy of itself.
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("seen", "abc-99".parse().unwrap());
    joiner.0.links.store.note(leader.id(), &later);
    assert!(joiner.0.links.store.stale());
    crate::synchronized::HOLD_INSTALLS
        .lock()
        .unwrap()
        .remove(&app);
    sleep(Duration::from_secs(5)).await;
    let rows = joiner
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM account", [], |r| r.get::<_, i64>(0));
    assert!(
        rows.is_err(),
        "an older copy installed a snapshot: {rows:?}"
    );
    assert_eq!(joiner.0.raft.metrics().borrow_watched().snapshot, None);
    // Its Raft stopped on the refused installation.
    let _ = joiner.stop().await;
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_copy_acknowledges_nothing_on_a_stream_that_is_already_open() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (gone, old) = (&followers[0], &followers[1]);
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    // It must not wait for its maintenance to stop it: keep that from ever running.
    for task in old.0.tasks.lock().unwrap().drain(2..3) {
        task.abort();
    }
    gone.stop().await.unwrap();
    // The leader's stream to it is open and carries the write above.
    leader
        .execute_synced("INSERT INTO t VALUES(1)", &[])
        .await
        .unwrap();
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("seen", "abc-99".parse().unwrap());
    old.0.links.store.note(leader.id(), &later);
    assert!(old.0.links.store.stale());
    let write = timeout(
        Duration::from_secs(15),
        leader.execute_synced("INSERT INTO t VALUES(2)", &[]),
    )
    .await
    .expect("write hangs");
    assert!(
        write.is_err(),
        "confirmed with the acknowledgement of a node that knows it is an older copy"
    );
    old.stop().await.unwrap();
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leave_given_up_does_not_keep_the_node_from_counting() {
    let (_dir, leader, followers) = wan_cluster().await;
    let node = &followers[0];
    {
        let leave = node.leave();
        tokio::pin!(leave);
        // Started, then given up by its caller (a timeout, a dropped request).
        assert!(futures_util::poll!(&mut leave).is_pending());
    }
    let staying: bool = leader
        .0
        .links
        .get(node.id())
        .unwrap()
        .call("staying", &())
        .await
        .unwrap();
    assert!(staying, "a leave that was given up still counts");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_leader_does_not_count_on_itself() {
    let (_dir, leader, followers) = wan_cluster().await;
    // The leader's own leave is under way (it is handing over leadership) when a follower asks to leave.
    leader
        .0
        .departing
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let refused = followers[0].leave().await;
    assert!(refused.is_err(), "two leaving voters counted on each other");
    assert!(!*followers[0].0.stop.borrow());
    leader
        .0
        .departing
        .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    followers[0].leave().await.unwrap();
    for n in [&followers[1], &leader] {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_voters_leaving_at_once_do_not_both_go() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id INTEGER)", &[])
        .await
        .unwrap();
    let (a, b) = tokio::join!(followers[0].leave(), followers[1].leave());
    assert!(a.is_err() || b.is_err(), "both voters left");
    timeout(
        Duration::from_secs(10),
        leader.execute_synced("INSERT INTO t VALUES(1)", &[]),
    )
    .await
    .expect("no majority left")
    .unwrap();
    for n in followers.iter().chain([&leader]) {
        if !*n.0.stop.borrow() {
            n.stop().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_write_whose_leader_broke_off_after_taking_it_has_an_unknown_outcome() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (asking, other) = (&followers[0], &followers[1]);
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    asking.read_barrier().await.unwrap();
    rpc::HELD_WRITE.store(false, std::sync::atomic::Ordering::SeqCst);
    rpc::HOLD_WRITE_ANSWERS.lock().unwrap().insert(leader.id());
    let write = asking.execute_synced("INSERT INTO t VALUES(1)", &[]);
    tokio::pin!(write);
    // The leader has taken it; then it is gone before it answers.
    let taken = timeout(Duration::from_secs(10), async {
        loop {
            tokio::select! {
                done = &mut write => panic!("answered while held: {done:?}"),
                _ = sleep(Duration::from_millis(20)) => {}
            }
            if rpc::HELD_WRITE.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
        }
    })
    .await;
    taken.expect("the leader never took the write");
    rpc::HOLD_WRITE_ANSWERS.lock().unwrap().remove(&leader.id());
    let error = timeout(Duration::from_secs(5), write)
        .await
        .expect("write hangs")
        .expect_err("confirmed without an answer");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a write that may have run is said to be safe to send again: {error}"
    );
    // And it did run: sending it again would have run it twice.
    timeout(Duration::from_secs(20), async {
        loop {
            if other.read_barrier().await.is_ok() {
                let rows: i64 = other
                    .connection()
                    .unwrap()
                    .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
                    .unwrap();
                if rows == 1 {
                    break;
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the write was not committed after all");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_write_that_never_left_may_be_sent_again() {
    let (_dir, leader, followers) = wan_cluster().await;
    let asking = &followers[0];
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    asking.read_barrier().await.unwrap();
    leader.stop().await.unwrap();
    // A new connection to where the leader was: refused before anything is sent.
    asking.0.links.reset_channel(leader.id());
    assert_eq!(asking.leader(), Some(leader.id()));
    let error = asking
        .execute_synced("INSERT INTO t VALUES(1)", &[])
        .await
        .expect_err("written without a leader");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::NotConnected,
        "a write that never left is said to have an unknown outcome: {error}"
    );
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

// Held on a thread of its own: this node applies nothing until the sender is dropped.
#[cfg(test)]
fn hold_apply_of(node: &Node) -> std::sync::mpsc::Sender<()> {
    let store = node.0.links.store.clone();
    let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    std::thread::spawn(move || {
        let _apply = store.hold_apply();
        held.0.send(()).unwrap();
        let _ = release.1.recv();
    });
    held.1.recv().unwrap();
    release.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_cannot_apply_a_confirmed_write_in_time_does_not_call_it_unsent() {
    let (_dir, leader, followers) = wan_cluster().await;
    let behind = &followers[0];
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    behind.read_barrier().await.unwrap();
    let hold = hold_apply_of(behind);
    let error = timeout(
        Duration::from_secs(15),
        behind.execute_synced("INSERT INTO t VALUES(1)", &[]),
    )
    .await
    .expect("write hangs")
    .expect_err("returned before this node applied it");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a write the leader confirmed is said to be safe to send again: {error}"
    );
    drop(hold);
    // It ran: sending it again would have run it twice.
    leader.read_barrier().await.unwrap();
    let rows: i64 = leader
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_written_by_the_member_asked_keeps_its_kind() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let statements: crate::value::Statements = vec![("INSERT INTO t VALUES(1)".into(), Vec::new())];
    // A member that does not lead refuses the write before anything is appended: its own answer, marked so.
    let refused = followers[0]
        .0
        .links
        .get(followers[1].id())
        .unwrap()
        .call_once::<_, (crate::value::Results, u64)>("write", &statements)
        .await
        .err()
        .expect("a follower took a write");
    assert_eq!(refused.kind(), std::io::ErrorKind::WouldBlock, "{refused}");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_of_a_group_is_not_failed_by_an_earlier_write_that_did_not_commit() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE u(id TEXT PRIMARY KEY)", &[])
        .await
        .unwrap();
    let before = leader.0.raft.metrics().borrow_watched().last_log_index;
    for f in &followers {
        cut(&leader, f, 1000);
        cut(f, &leader, 1000);
    }
    // Both in one group: the second is prepared on top of the first and fails UNIQUE on it.
    let queue = leader.0.sql_queue.lock().await;
    let first = tokio::spawn({
        let n = leader.clone();
        async move { n.execute_synced("INSERT INTO u VALUES('x')", &[]).await }
    });
    sleep(Duration::from_millis(100)).await;
    let second = tokio::spawn({
        let n = leader.clone();
        async move { n.execute_synced("INSERT INTO u VALUES('x')", &[]).await }
    });
    sleep(Duration::from_millis(100)).await;
    drop(queue);
    timeout(Duration::from_secs(3), async {
        while leader.0.raft.metrics().borrow_watched().last_log_index < before.map(|i| i + 1) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first write was not proposed");
    // The first never commits: Raft stops under it.
    leader.0.raft.shutdown().await.unwrap();
    let first = first
        .await
        .unwrap()
        .expect_err("committed without a majority");
    assert_eq!(first.kind(), std::io::ErrorKind::TimedOut, "{first}");
    let second = second
        .await
        .unwrap()
        .expect_err("committed without a majority");
    assert!(
        !second.to_string().contains("UNIQUE"),
        "failed on a write that never committed: {second}"
    );
    assert_eq!(second.kind(), std::io::ErrorKind::NotConnected, "{second}");
    let _ = leader.stop().await;
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

// A write and an admission on a leader that no follower hears, until both are in its log.
#[cfg(test)]
async fn proposed_on_a_cut_off_leader(
    leader: &Node,
    followers: &[Node],
) -> (
    tokio::task::JoinHandle<Result<crate::WriteResult>>,
    tokio::task::JoinHandle<Result<()>>,
) {
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let before = leader.0.raft.metrics().borrow_watched().last_log_index;
    for f in followers {
        cut(leader, f, 1000);
        cut(f, leader, 1000);
    }
    let writer = leader.clone();
    let write =
        tokio::spawn(async move { writer.execute_synced("INSERT INTO t VALUES(1)", &[]).await });
    // An admission: a log entry of its own, not queued behind the write.
    let admitter = leader.clone();
    let (peer, token) = join_request("late");
    let second = tokio::spawn(async move {
        admitter
            .admit(peer, token, test_grant(crate::auth::now() + 3600))
            .await
            .map(|_| ())
    });
    timeout(Duration::from_secs(3), async {
        while leader.0.raft.metrics().borrow_watched().last_log_index < before.map(|i| i + 2) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the leader did not take both entries");
    (write, second)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_stops_while_committing_says_the_outcome_is_unknown() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (write, second) = proposed_on_a_cut_off_leader(&leader, &followers).await;
    leader.stop().await.unwrap();
    let write = write
        .await
        .unwrap()
        .expect_err("confirmed without a majority");
    assert_eq!(
        write.kind(),
        std::io::ErrorKind::TimedOut,
        "a write that is in the log is said to be safe to send again: {write}"
    );
    let second = second
        .await
        .unwrap()
        .expect_err("confirmed without a majority");
    assert_eq!(second.kind(), std::io::ErrorKind::TimedOut, "{second}");
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_raft_stops_while_committing_says_the_outcome_is_unknown() {
    let (_dir, leader, followers) = wan_cluster().await;
    let (write, second) = proposed_on_a_cut_off_leader(&leader, &followers).await;
    // Raft alone stops (as on a storage error), the node does not.
    leader.0.raft.shutdown().await.unwrap();
    let write = write
        .await
        .unwrap()
        .expect_err("confirmed without a majority");
    assert_eq!(
        write.kind(),
        std::io::ErrorKind::TimedOut,
        "a write that is in the log is said to be safe to send again: {write}"
    );
    let second = second
        .await
        .unwrap()
        .expect_err("confirmed without a majority");
    assert_eq!(second.kind(), std::io::ErrorKind::TimedOut, "{second}");
    let _ = leader.stop().await;
    for n in followers.iter() {
        n.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applying_sql_survives_a_brief_competing_wal_writer() {
    apply_after_competing_writer(Duration::from_millis(350)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applying_sql_recovers_after_a_long_competing_wal_writer() {
    apply_after_competing_writer(Duration::from_millis(5600)).await;
}

#[cfg(test)]
async fn apply_after_competing_writer(hold: Duration) {
    let (dir, leader, followers) = wan_cluster().await;
    let home = &followers[1];
    home.execute_synced("CREATE TABLE contended(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    let writer = Connection::open(dir.path().join("slow/app.db")).unwrap();
    // A RESTART checkpoint likewise holds the writer slot while waiting for readers.
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (_, index) = leader
        .write_sql(vec![("INSERT INTO contended VALUES(42)".into(), vec![])])
        .await
        .unwrap();
    sleep(hold).await;
    assert!(home.0.links.store.applied_index() < index);
    assert_eq!(
        writer
            .query_row("SELECT count(*) FROM contended", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    writer.execute_batch("ROLLBACK").unwrap();
    let applied = home
        .0
        .links
        .store
        .wait_applied(index, Duration::from_secs(2), &mut home.0.stop.subscribe())
        .await;
    assert!(
        applied.is_ok(),
        "apply={applied:?}, raft={:?}",
        home.0.raft.metrics().borrow_watched().running_state
    );
    assert_eq!(
        home.connection()
            .unwrap()
            .query_row("SELECT id FROM synchronized.contended", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        42
    );
    home.execute_synced("INSERT INTO contended VALUES(43)", &[])
        .await
        .unwrap();
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalesced_peer_return_and_roster_removal_wake_a_parked_copy() {
    let (_dir, leader, followers) = wan_cluster().await;
    let far = &followers[1];
    let mut events = far.subscribe("news");
    leader
        .put_stray(
            "news",
            Row {
                id: "park".into(),
                value: "payload".into(),
                blob: None,
            },
            &[],
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    let db = leader.connection().unwrap();
    timeout(Duration::from_secs(5), async {
        while db
            .query_row("SELECT count(*) FROM stray.spread", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            != 0
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    far.with_target(|t| t.discard("news\0park", None, false))
        .await
        .unwrap();
    db.execute("INSERT INTO stray.spread(slot,lane,known_holders) SELECT slot,2,'[]' FROM stray.records WHERE id=?",["news\0park"]).unwrap();
    let current = leader.0.links.store.roster();
    let mut old = (*current).clone();
    old.register(crate::Peer {
        id: 42,
        name: "offline".into(),
        ..leader.0.peer.clone()
    });
    let live = leader.live_members();
    // The removed peer was offline in both views. The returning peer's
    // down/up transition occurred entirely between maintenance ticks.
    leader
        .parity_write(|t| t.start_sweep(b"test"))
        .await
        .unwrap();
    leader
        .queue_repairs(
            vec![None],
            Some((Arc::new(old), live.clone())),
            (current, live),
            Arc::new(BTreeSet::from([far.id()])),
            Default::default(),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(2), events.recv())
        .await
        .unwrap()
        .unwrap();
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_synced_writes_append_once_and_apply_on_lagging_far_follower() {
    let (_dir, leader, followers) = wan_cluster().await;
    let far = &followers[1];
    for (a, b) in [(&leader, far), (far, &leader)] {
        a.0.links
            .get(b.id())
            .unwrap()
            .append_delay_ms
            .store(180, std::sync::atomic::Ordering::Relaxed);
    }
    far.execute_synced(
        "CREATE TABLE updates(id INTEGER PRIMARY KEY,data BLOB)",
        &[],
    )
    .await
    .unwrap();
    let applied = |n: &Node| {
        n.0.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .unwrap()
            .index
    };
    let start = applied(&leader);
    let writers = (0..40).map(|id| {
        let n = if id % 2 == 0 { &leader } else { &followers[0] };
        async move {
            n.execute_synced(
                "INSERT INTO updates VALUES(?,zeroblob(51200))",
                &[crate::Value::Integer(id)],
            )
            .await
            .unwrap()
        }
    });
    let far_write = async {
        timeout(Duration::from_secs(5), async {
            while applied(&leader) <= applied(far) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        far.execute_synced("INSERT INTO updates VALUES(40,zeroblob(51200))", &[])
            .await
            .unwrap();
        assert_eq!(
            far.connection()
                .unwrap()
                .query_row(
                    "SELECT length(data) FROM synchronized.updates WHERE id=40",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            51200
        );
    };
    tokio::join!(join_all(writers), far_write);
    assert_eq!(
        applied(&leader) - start,
        41,
        "extra Raft proposals under contention"
    );
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_home_refuses_new_work_until_its_confirmed_write_applies() {
    let (_dir, leader, followers) = wan_cluster().await;
    let home = &followers[1];
    home.execute_synced("CREATE TABLE lagged(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    let link = leader.0.links.get(home.id()).unwrap();
    link.append_delay_ms
        .store(2600, std::sync::atomic::Ordering::Relaxed);
    let first = tokio::spawn({
        let home = home.clone();
        async move {
            home.execute_synced("INSERT INTO lagged VALUES(1)", &[])
                .await
        }
    });
    timeout(Duration::from_secs(3), async {
        while !leader
            .connection()
            .unwrap()
            .prepare("SELECT 1 FROM synchronized.lagged WHERE id=1")
            .unwrap()
            .exists([])
            .unwrap()
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(1250)).await;
    let error = timeout(
        Duration::from_millis(350),
        home.execute_synced("INSERT INTO lagged VALUES(2)", &[]),
    )
    .await
    .expect("lagging home forwarded another write")
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotConnected);
    assert!(
        !leader
            .connection()
            .unwrap()
            .prepare("SELECT 1 FROM synchronized.lagged WHERE id=2")
            .unwrap()
            .exists([])
            .unwrap()
    );
    link.append_delay_ms
        .store(0, std::sync::atomic::Ordering::Relaxed);
    first.await.unwrap().unwrap();
    home.execute_synced("INSERT INTO lagged VALUES(2)", &[])
        .await
        .unwrap();
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_sql_queue_refuses_excess_writes_before_proposing_them() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE busy(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    for follower in &followers {
        leader
            .0
            .links
            .get(follower.id())
            .unwrap()
            .append_delay_ms
            .store(180, std::sync::atomic::Ordering::Relaxed);
    }
    let writes = (0..256).map(|id| {
        let leader = &leader;
        async move {
            let result = leader
                .execute_synced("INSERT INTO busy VALUES(?)", &[crate::Value::Integer(id)])
                .await;
            (id, result)
        }
    });
    let mut rejected = Vec::new();
    for (id, result) in join_all(writes).await {
        if let Err(e) = result {
            assert_eq!(e.kind(), std::io::ErrorKind::NotConnected);
            assert!(e.to_string().contains("write queue full"));
            rejected.push(id);
        }
    }
    assert!(
        !rejected.is_empty(),
        "all 256 writes entered the unbounded queue"
    );
    let db = leader.connection().unwrap();
    for id in rejected {
        assert!(
            !db.prepare_cached("SELECT 1 FROM synchronized.busy WHERE id=?")
                .unwrap()
                .exists([id])
                .unwrap()
        );
    }
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_registrations_at_wan_rtt_confirm_and_read_locally() {
    let names: Vec<_> = (1..16).map(|i| format!("home-{i}")).collect();
    let names: Vec<_> = names.iter().map(String::as_str).collect();
    let (_dir, leader, followers) = wan_cluster_with(&names).await;
    leader
        .execute_synced(
            "CREATE TABLE registrations(name TEXT PRIMARY KEY,device BLOB NOT NULL); CREATE TABLE prekeys(name TEXT, kind INTEGER, n INTEGER, data BLOB, PRIMARY KEY(name,kind,n))",
            &[],
        )
        .await
        .unwrap();
    for n in &followers {
        leader
            .0
            .links
            .get(n.id())
            .unwrap()
            .append_delay_ms
            .store(180, std::sync::atomic::Ordering::Relaxed);
    }
    let start = Instant::now();
    let applied = || {
        leader
            .0
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .unwrap()
            .index
    };
    let before = applied();
    let registrations = (0..64).map(|i| {
        let n = &followers[i % followers.len()];
        async move {
            let name = format!("name-{i}");
            let mut registration = vec![(
                "INSERT INTO registrations VALUES(?,randomblob(32)) RETURNING name".to_owned(),
                vec![crate::Value::Text(name.clone())],
            )];
            // The closed-loop client registers 32 classical and 32 post-quantum prekeys.
            for (kind, size) in [(0, 32), (1, 1632)] {
                for key in 0..32 {
                    registration.push((
                        "INSERT INTO prekeys VALUES(?,?,?,?)".into(),
                        vec![
                            crate::Value::Text(name.clone()),
                            crate::Value::Integer(kind),
                            crate::Value::Integer(key),
                            crate::Value::Blob(vec![key as u8; size]),
                        ],
                    ));
                }
            }
            let result = n.transaction_synced(registration).await?;
            assert_eq!(result[0].rows[0][0], crate::Value::Text(name.clone()));
            assert!(
                n.connection()?
                    .prepare("SELECT 1 FROM synchronized.registrations WHERE name=?")
                    .unwrap()
                    .exists([name])
                    .unwrap()
            );
            Ok::<_, std::io::Error>(start.elapsed())
        }
    });
    let mut elapsed = join_all(registrations)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    elapsed.sort_unstable();
    let entries = applied() - before;
    println!(
        "64 follower registrations p99 {:?}, {entries} Raft entries",
        elapsed[63]
    );
    assert!(entries <= 66, "{entries} entries for 64 registrations");
    assert!(
        elapsed[63] < Duration::from_secs(2),
        "p99 {:?}",
        elapsed[63]
    );
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_reads_a_byte_limited_prefix_including_an_oversized_entry() {
    use openraft::storage::RaftLogReader;
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE pages(id INTEGER PRIMARY KEY,data BLOB)", &[])
        .await
        .unwrap();
    let mut indices = vec![];
    for _ in 0..4 {
        let (_, index) = leader
            .write_sql(vec![(
                "INSERT INTO pages(data) VALUES(zeroblob(57000))".to_owned(),
                vec![],
            )])
            .await
            .unwrap();
        indices.push(index);
    }
    let mut store = leader.0.links.store.clone();
    let registrations = store
        .limited_get_log_entries(indices[0], indices[3] + 1)
        .await
        .unwrap();
    assert_eq!(
        registrations.len(),
        4,
        "registration catch-up issued one durable append per account"
    );
    indices.clear();
    for size in [700000, 700000, 1500000] {
        let (_, index) = leader
            .write_sql(vec![(
                format!("INSERT INTO pages(data) VALUES(zeroblob({size}))"),
                vec![],
            )])
            .await
            .unwrap();
        indices.push(index);
    }
    let end = indices.last().unwrap() + 1;
    for index in indices {
        assert_eq!(
            store
                .limited_get_log_entries(index, end)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_append_times_out_while_ping_still_answers() {
    use std::sync::atomic::Ordering::Relaxed;
    let (_dir, leader, followers) = wan_cluster().await;
    let far = &followers[1];
    far.execute_synced("CREATE TABLE stalled(data BLOB)", &[])
        .await
        .unwrap();
    let link = leader.0.links.get(far.id()).unwrap();
    far.0
        .links
        .get(leader.id())
        .unwrap()
        .append_delay_ms
        .store(60_000, Relaxed);
    leader
        .execute_synced("INSERT INTO stalled VALUES(zeroblob(300000))", &[])
        .await
        .unwrap();
    timeout(Duration::from_secs(14), async {
        while link.append_timeouts.load(Relaxed) == 0 {
            link.call::<_, ()>("ping", &()).await.unwrap();
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("HTTP/2 stayed up but the stalled append did not time out");
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_single_append_makes_progress_without_an_election_or_eviction() {
    let (_dir, leader, followers) = wan_cluster().await;
    let far = &followers[1];
    far.execute_synced("CREATE TABLE slow_entry(value BLOB)", &[])
        .await
        .unwrap();
    far.0
        .links
        .get(leader.id())
        .unwrap()
        .append_delay_ms
        .store(180, std::sync::atomic::Ordering::Relaxed);
    let vote = leader.0.raft.metrics().borrow_watched().vote;
    leader
        .execute_synced("INSERT INTO slow_entry VALUES(zeroblob(4194304))", &[])
        .await
        .unwrap();
    let db = far.connection().unwrap();
    timeout(Duration::from_secs(35), async {
        while db
            .query_row(
                "SELECT count(*) FROM synchronized.slow_entry WHERE length(value)=4194304",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            == 0
        {
            assert_eq!(leader.0.raft.metrics().borrow_watched().vote, vote);
            assert_eq!(far.leader(), Some(leader.id()));
            assert!(leader.live_members().contains(&far.id()));
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("slow oversized entry never reached follower");
    assert_eq!(leader.0.raft.metrics().borrow_watched().vote, vote);
    assert_eq!(
        leader
            .0
            .links
            .get(far.id())
            .unwrap()
            .append_timeouts
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    for n in followers {
        n.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn far_follower_reads_its_writes_while_a_large_append_is_in_transit() {
    let (_dir, leader, followers) = wan_cluster().await;
    let far = &followers[1];
    for (from, to) in [(&leader, far), (far, &leader)] {
        from.0
            .links
            .get(to.id())
            .unwrap()
            .append_delay_ms
            .store(180, std::sync::atomic::Ordering::Relaxed);
    }
    far.execute_synced(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, keys BLOB)",
        &[],
    )
    .await
    .unwrap();
    // This changeset takes over two seconds at one 64 KiB window per RTT.
    leader
        .execute_synced("INSERT INTO accounts VALUES(0, zeroblob(786432))", &[])
        .await
        .unwrap();
    let reads = far.connection().unwrap();
    for id in 1..=12 {
        far.execute_synced(
            "INSERT INTO accounts VALUES(?, NULL)",
            &[crate::Value::Integer(id)],
        )
        .await
        .unwrap();
        assert!(
            reads
                .prepare_cached("SELECT 1 FROM synchronized.accounts WHERE id=?")
                .unwrap()
                .exists([id])
                .unwrap()
        );
    }
    for node in followers {
        node.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sparse_commits_coalesce_per_wan_peer_under_sustained_load() {
    exercise_wan_dispatch(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sparse_repair_commits_coalesce_on_a_wan_peer() {
    exercise_wan_dispatch(true).await;
}
#[cfg(test)]
async fn exercise_wan_dispatch(repair: bool) {
    use std::sync::atomic::Ordering::Relaxed;
    let tables = "[tables.probe]\ntype='stray'\nparity.nodes=2\nschema='CREATE TABLE IF NOT EXISTS probe(id TEXT PRIMARY KEY,sent INTEGER)'";
    let (_dir, source, peers) = wan_cluster_configured(&["far", "other", "blocked"], tables).await;
    let links: Vec<_> = peers
        .iter()
        .map(|p| source.0.links.get(p.id()).unwrap())
        .collect();
    for link in &links {
        link.copy_delay_ms.store(200, Relaxed);
    }
    for node in &peers {
        node.0
            .links
            .get(source.id())
            .unwrap()
            .copy_delay_ms
            .store(200, Relaxed);
    }
    let db = source.connection().unwrap();
    let pending = || {
        db.query_row("SELECT count(*) FROM stray.spread", [], |r| {
            r.get::<_, u32>(0).map(|n| n as usize)
        })
        .unwrap()
    };
    let phases: &[(&str, usize, usize, bool)] = if repair {
        // Model a sequence of individual repair enqueues, not an hourly bulk sweep.
        db.execute_batch("CREATE TRIGGER stray.repair_fixture AFTER INSERT ON spread BEGIN UPDATE spread SET lane=0,known_holders='[]' WHERE slot=NEW.slot;END;").unwrap();
        &[("repair", 520, 31, false)]
    } else {
        &[
            ("sustained", 520, 31, false),
            ("sparse", 65, 7, false),
            ("mixed", 520, 31, true),
        ]
    };
    for &(phase, rate, seconds, mixed) in phases {
        let lock = peers[2].connection().unwrap();
        if mixed {
            lock.execute_batch("BEGIN;UPDATE stray.probe SET sent=sent WHERE 0")
                .unwrap();
        }
        let mut peak = 0;
        let start = Instant::now();
        // Read committed rows from independent connections. Polling adds up to
        // one polling interval to the observed latency; no disk writes for instrumentation.
        let readers: Vec<_> = peers
            .iter()
            .take(if mixed { 2 } else { 1 })
            .map(|p| {
                let db = p.connection().unwrap();
                let mut cursor: i64 = db
                    .query_row("SELECT coalesce(max(rowid),0) FROM stray.probe", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                let (stop, rx) = std::sync::mpsc::channel::<()>();
                let reader = std::thread::spawn(move || {
                    let mut times = Vec::new();
                    let mut stmt = db
                        .prepare("SELECT rowid,sent FROM stray.probe WHERE rowid>? ORDER BY rowid")
                        .unwrap();
                    loop {
                        let stopped = !matches!(
                            rx.recv_timeout(Duration::from_millis(8)),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        );
                        let mut rows = stmt.query([cursor]).unwrap();
                        while let Some(r) = rows.next().unwrap() {
                            cursor = r.get(0).unwrap();
                            let sent: i64 = r.get(1).unwrap();
                            times.push(start.elapsed().as_micros() as i64 - sent);
                        }
                        if stopped {
                            return times;
                        }
                    }
                });
                (stop, reader)
            })
            .collect();
        let first = links[0].copy_pages.load(Relaxed);
        let total = rate * seconds;
        for i in 0..total {
            tokio::time::sleep_until(
                (start + Duration::from_secs_f64(i as f64 / rate as f64)).into(),
            )
            .await;
            let sent = start.elapsed().as_micros();
            let homes: &[&str] = if mixed && i % 32 == 0 {
                &["fra-1", "far", "other", "blocked"]
            } else if mixed {
                &["fra-1", "far", "other"]
            } else {
                &["fra-1", "far"]
            };
            source
                .put_stray(
                    "probe",
                    crate::Row {
                        id: format!("{phase}-{i}"),
                        value: format!("{{\"sent\":{sent}}}"),
                        blob: None,
                    },
                    homes,
                )
                .await
                .unwrap();
            if repair {
                source.0.parity_work.notify_one();
            }
            if i % 128 == 0 {
                peak = peak.max(pending());
            }
        }
        let produce = start.elapsed();
        if mixed {
            lock.execute_batch("COMMIT").unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while pending() != 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(20)).await;
        }
        let left = pending();
        let drain = start.elapsed() - produce;
        let calls = links[0].copy_pages.load(Relaxed) - first;
        for (stop, reader) in readers {
            stop.send(()).unwrap();
            let mut times = reader.join().unwrap();
            times.sort_unstable();
            let p99 = times
                .get(times.len() * 99 / 100)
                .map(|us| *us as f64 / 1000.);
            println!(
                "{phase} {total} writes in {produce:?}, {} receipts p99={p99:?}ms, peak pending {peak}, {left} left after {drain:?}, {calls} primary RPCs",
                times.len()
            );
            assert_eq!(times.len(), total);
            assert!(p99.unwrap() < 1000.);
        }
        if mixed {
            assert_eq!(
                peers[2]
                    .connection()
                    .unwrap()
                    .query_row(
                        "SELECT count(*) FROM stray.probe WHERE id LIKE 'mixed-%'",
                        [],
                        |r| r.get::<_, u32>(0)
                    )
                    .unwrap() as usize,
                total.div_ceil(32)
            );
        }
        assert_eq!(left, 0);
        assert!(peak < rate * 2 + if mixed { total.div_ceil(32) } else { 0 });
        if rate >= 500 {
            assert!(total as f64 / produce.as_secs_f64() >= 500.);
        }
    }
    for peer in peers {
        peer.stop().await.unwrap();
    }
    source.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_ping_passes_a_throttled_and_stalled_bulk_connection() {
    use base64::Engine;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (_dir, source, peers) = wan_cluster_configured(
        &["a", "b"],
        "[tables.inboxme]\ntype='stray'\nparity.nodes=2",
    )
    .await;
    let receiver = &peers[0];
    let mut peer = receiver.0.peer.clone();
    let real = peer.addr;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    peer.addr = listener.local_addr().unwrap();
    let link = Link::new(&peer, &source.0.links.identity).unwrap();

    // Prime the bulk connection through a transparent TCP relay. Once armed,
    // pace its uplink at 1 KiB per 29 ms and pause the first chunk for 700 ms.
    // Other connections still have to complete the real mutual TLS handshake.
    let armed = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(tokio::sync::Notify::new());
    let uplink_bytes = Arc::new(AtomicUsize::new(0));
    let proxy = tokio::spawn({
        let uplink_bytes = uplink_bytes.clone();
        let armed = armed.clone();
        let stalled = stalled.clone();
        async move {
            let mut first = true;
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut server = tokio::net::TcpStream::connect(real).await.unwrap();
                let slow = first;
                first = false;
                let armed = armed.clone();
                let stalled = stalled.clone();
                let uplink_bytes = uplink_bytes.clone();
                connections.spawn(async move {
                    let (mut from_client, mut to_client) = client.split();
                    let (mut from_server, mut to_server) = server.split();
                    let uplink = async {
                        let mut buf = [0u8; 1024];
                        let mut paused = false;
                        loop {
                            let n = from_client.read(&mut buf).await?;
                            if n == 0 {
                                break;
                            }
                            if slow && armed.load(Relaxed) {
                                uplink_bytes.fetch_add(n, Relaxed);
                                if !paused {
                                    stalled.notify_one();
                                    sleep(Duration::from_millis(700)).await;
                                    paused = true;
                                }
                                sleep(Duration::from_millis(29)).await;
                            }
                            to_server.write_all(&buf[..n]).await?;
                        }
                        to_server.shutdown().await
                    };
                    let _ =
                        tokio::try_join!(uplink, tokio::io::copy(&mut from_server, &mut to_client));
                });
            }
        }
    });
    let missing: Option<CopyAck> = link
        .call("copy_status", &("mail\0warm", None::<i64>))
        .await
        .unwrap();
    assert!(missing.is_none());
    let rows = (0..48)
        .map(|i| {
            // Yo's smallest sealed envelope is 1 KiB of opaque bytes, stored as
            // unpadded URL-safe base64 in the message row's JSON value.
            let mut envelope = [0u8; 1024];
            aws_lc_rs::rand::fill(&mut envelope).unwrap();
            let id = format!("inboxme\0{}", 9_298_307_401_998_341u64 + i);
            let homes = (
                format!("inboxme\0\0{}", source.id()),
                vec![format!("inboxme\0\0{}", receiver.id())],
            );
            let mut r = Record::tomb(homes, id);
            r.has_nodes = true;
            r.written = crate::stray::write_time();
            r.deleted = None;
            r.row.value = serde_json::json!({
                "from_node": "hub-5",
                "to_node": "hub-11",
                "device": "01".repeat(16),
                "received_at": 1_796_064_041_000u64,
                "envelope": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(envelope)
            })
            .to_string();
            r
        })
        .collect::<Vec<_>>();
    let json_bytes = rows[0].row.value.len();
    let body_bytes = crate::codec::to_vec(&rows).unwrap().len();
    armed.store(true, Relaxed);
    let send = tokio::spawn({
        let link = link.clone();
        async move {
            link.call::<_, Vec<std::result::Result<CopyAck, String>>>("merge_batch", &rows)
                .await
        }
    });
    timeout(Duration::from_secs(2), stalled.notified())
        .await
        .unwrap();
    let start = Instant::now();
    timeout(Duration::from_millis(500), link.call::<_, ()>("ping", &()))
        .await
        .expect("control ping waited for bulk TCP")
        .unwrap();
    let ping = start.elapsed();
    assert!(!send.is_finished());
    let acks = send.await.unwrap().unwrap();
    assert_eq!(acks.len(), 48);
    assert!(acks.iter().all(|a| matches!(a, Ok(CopyAck::Stored))));
    assert_eq!(
        receiver
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM stray.inboxme", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        48
    );
    eprintln!(
        "proxy: ping {ping:?}, 48 durable rows after {:?}, JSON {json_bytes} B/row, postcard {body_bytes} B/page, TLS uplink {} B/page",
        start.elapsed(),
        uplink_bytes.load(Relaxed)
    );
    proxy.abort();
    for peer in peers {
        peer.stop().await.unwrap();
    }
    source.stop().await.unwrap();
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_new_followers_stream_a_purged_database() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("");
    cfg.node.listen = crate::test_listen();
    cfg.cluster.voters = 1;
    cfg.node.data_dir = dir.path().join("leader");
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    leader
        .execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY, b BLOB)", &[])
        .await
        .unwrap();
    for _ in 0..24 {
        leader
            .execute_synced("INSERT INTO account(b) VALUES(randomblob(262144))", &[])
            .await
            .unwrap();
    }
    let mut joining = Vec::new();
    for i in 0..3 {
        let mut cfg = cfg.clone();
        cfg.node.id = format!("follower-{i}");
        cfg.node.data_dir = dir.path().join(&cfg.node.id);
        let token = authorize(&cfg, &leader);
        joining.push((cfg, token));
    }
    let raft = &leader.0.raft;
    raft.trigger().snapshot().await.unwrap();
    let id = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = raft.metrics().borrow_watched().snapshot {
                break id;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    raft.trigger().purge_log(id.index).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while raft.metrics().borrow_watched().purged.is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let followers = join_all(
        joining
            .into_iter()
            .map(|(cfg, token)| async move { Node::join(cfg, &token).await.unwrap() }),
    )
    .await;
    for follower in followers {
        timeout(Duration::from_secs(20), async {
            loop {
                let total = follower.connection().unwrap().query_row(
                    "SELECT sum(length(b)) FROM account",
                    [],
                    |row| row.get::<_, i64>(0),
                );
                if total.is_ok_and(|n| n == 24 * 262144) {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a new follower needs the purged snapshot");
        follower.stop().await.unwrap();
    }
    leader.stop().await.unwrap();
}

// A stopped peer refuses every connection at once: the leader must not try it in a loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_tries_a_stopped_peer_with_pauses_and_takes_it_back_at_once() {
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let gone = &followers[1];
    let mut cfg = gone.0.cfg.clone();
    cfg.node.listen = gone.0.peer.addr;
    gone.stop().await.unwrap();
    sleep(Duration::from_secs(1)).await;
    let id = gone.id();
    let opens = || {
        leader
            .0
            .links
            .stream_opens
            .lock()
            .unwrap()
            .get(&id)
            .copied()
            .unwrap_or(0)
    };
    let before = opens();
    // New entries keep the leader wanting to reach it.
    for i in 0..10 {
        leader
            .execute_synced(&format!("INSERT INTO t VALUES({i})"), &[])
            .await
            .unwrap();
        sleep(Duration::from_millis(500)).await;
    }
    let tries = opens() - before;
    eprintln!("{tries} append streams tried in 5 s towards a stopped peer");
    // Heartbeats and entries both; with pauses of up to a second.
    assert!(
        tries <= 20,
        "{tries} append streams tried in 5 s towards a stopped peer"
    );
    assert!(tries >= 3, "the stopped peer is not tried any more");
    let back = Node::start(cfg).await.unwrap();
    leader
        .execute_synced("INSERT INTO t VALUES(10)", &[])
        .await
        .unwrap();
    let started = Instant::now();
    let count = |n: &Node| {
        n.connection()
            .unwrap()
            .query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))
            .unwrap_or(0)
    };
    timeout(Duration::from_secs(3), async {
        while count(&back) != 11 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restarted peer did not catch up within 3 s");
    eprintln!("caught up {:?} after the last write", started.elapsed());
    for n in [&leader, &followers[0], &back] {
        n.stop().await.unwrap();
    }
}

// A follower that the leader cannot send to looks caught up by its own commit index: the leader's word tells.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_receives_no_entries_says_how_far_behind_it_is() {
    use std::sync::atomic::Ordering::Relaxed;
    let (_dir, leader, followers) = wan_cluster().await;
    leader
        .execute_synced("CREATE TABLE t(id)", &[])
        .await
        .unwrap();
    let slow = &followers[1];
    timeout(Duration::from_secs(3), async {
        while slow.sync_progress().behind != 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("not caught up at the start");
    // Entries to it stall on the way; heartbeats, which carry the leader's commit index, still arrive.
    leader
        .0
        .links
        .get(slow.id())
        .unwrap()
        .entry_delay_ms
        .store(60_000, Relaxed);
    for i in 0..5 {
        leader
            .execute_synced(&format!("INSERT INTO t VALUES({i})"), &[])
            .await
            .unwrap();
    }
    let behind = timeout(Duration::from_secs(5), async {
        loop {
            let p = slow.sync_progress();
            if p.behind >= 5 {
                return p;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the follower does not say it is behind");
    assert!(
        behind
            .leader_heard
            .is_some_and(|d| d < Duration::from_secs(2)),
        "{behind:?}"
    );
    // What the hub showed as lag: this node's own commit index minus what it applied. Nothing to apply, so 0.
    let own = {
        let metrics = slow.0.raft.metrics();
        let m = metrics.borrow_watched();
        let index = |id: Option<u64>| id.unwrap_or(0);
        index(m.local_committed.as_ref().map(|id| id.index))
            .saturating_sub(index(m.last_applied.as_ref().map(|id| id.index)))
    };
    assert_eq!(own, 0, "the follower's own commit index already showed it");
    let leader_view = leader.sync_progress();
    assert_eq!(leader_view.behind, 0, "{leader_view:?}");
    assert_eq!(
        behind.leader_committed, leader_view.leader_committed,
        "{behind:?}"
    );
    leader
        .0
        .links
        .get(slow.id())
        .unwrap()
        .entry_delay_ms
        .store(0, Relaxed);
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// A table's parity changed in the config and rolled out node by node (each node restarted with the new config, as
// an operator does). Writes go on throughout, and every row keeps at least one copy. A node that still runs the old
// parity is no holder of a row's new copy and lets go of one it receives, so rows reach the new parity at the full
// sweep after the rollout: hourly, here every 20 s. Lowered, the extra copies go the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_parity_change_rolled_out_node_by_node_reaches_every_row_at_the_next_full_sweep() {
    const EVERY: Duration = Duration::from_secs(20);
    let schema = "CREATE TABLE IF NOT EXISTS mail(id TEXT PRIMARY KEY, body TEXT)";
    let lean = |n: usize| {
        let example = include_str!("../murmur.example.toml");
        let mut c = Config::from_toml(&format!(
            "{}\n[tables]\nmail = {{ type = \"stray\", parity = {{ nodes = {n} }} }}",
            &example[..example.find("[tables.").unwrap()]
        ))
        .unwrap();
        c.stray_schema("mail", schema).unwrap();
        c
    };
    let mut cfg = test_config("");
    cfg.tables = lean(2).tables;
    cfg.stray_schema("mail", schema).unwrap();
    cfg.full_repair_every = Some(EVERY);
    let (_dir, leader, followers) = wan_cluster_of(&["b", "c", "d"], cfg).await;
    let mut nodes: Vec<Node> = std::iter::once(leader).chain(followers).collect();
    let write = |node: Node, from: usize, to: usize| async move {
        for i in from..to {
            node.put_stray(
                "mail",
                crate::Row {
                    id: format!("m{i}"),
                    value: "{\"body\":\"x\"}".into(),
                    blob: None,
                },
                &[],
            )
            .await
            .unwrap();
        }
    };
    // Copies of each row over all nodes.
    let each = |nodes: &[Node], rows: usize| {
        let mut count = vec![0; rows];
        for n in nodes {
            let db = n.connection().unwrap();
            let mut stmt = db
                .prepare("SELECT CAST(substr(id, 2) AS INTEGER) FROM stray.mail")
                .unwrap();
            for i in stmt.query_map([], |r| r.get::<_, i64>(0)).unwrap() {
                count[i.unwrap() as usize] += 1;
            }
        }
        count
    };
    // (fewest, most) copies of rows `from..to`.
    let span = |count: &[usize], from: usize, to: usize| {
        let rows = &count[from..to];
        (*rows.iter().min().unwrap(), *rows.iter().max().unwrap())
    };
    let copies = |nodes: &[Node], rows: usize| span(&each(nodes, rows), 0, rows);
    let settle = |nodes: Vec<Node>,
                  rows: usize,
                  want: usize,
                  within: Duration,
                  what: &'static str| async move {
        let started = Instant::now();
        let mut last = (0, 0);
        let reached = timeout(within, async {
            loop {
                last = copies(&nodes, rows);
                if last == (want, want) {
                    return;
                }
                sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        eprintln!("{what}: copies {last:?} after {:?}", started.elapsed());
        assert!(reached.is_ok(), "{what}: copies {last:?}, not {want} each");
        nodes
    };
    let mut written = 40;
    write(nodes[1].clone(), 0, written).await;
    nodes = settle(nodes, written, 2, Duration::from_secs(30), "parity 2").await;
    for (n, old, what) in [(3, 2, "raised to 3"), (2, 3, "lowered to 2")] {
        let before = written;
        let mut fewest = usize::MAX;
        for i in 0..nodes.len() {
            let node = nodes[i].clone();
            let mut c = node.0.cfg.clone();
            c.node.listen = node.0.peer.addr;
            c.tables = lean(n).tables;
            node.stop().await.unwrap();
            nodes[i] = Node::start(c).await.unwrap();
            // Mid-rollout: written on a node with the new parity and on one with the old.
            let other = nodes[(i + 1) % nodes.len()].clone();
            write(nodes[i].clone(), written, written + 5).await;
            write(other, written + 5, written + 10).await;
            written += 10;
            fewest = fewest.min(span(&each(&nodes, written), 0, before).0);
        }
        // The rows from before keep what the old parity gave them throughout.
        eprintln!("{what}: rows from before, fewest copies during the rollout {fewest}");
        assert!(
            fewest >= old.min(n),
            "{what}: a row from before fell to {fewest} copies"
        );
        // The rows written during the rollout, a few seconds after its end.
        sleep(Duration::from_secs(3)).await;
        let during = span(&each(&nodes, written), before, written);
        eprintln!("{what}: rows written during the rollout, 3 s after: copies {during:?}");
        assert!(during.0 >= 1);
        nodes = settle(nodes, written, n, 3 * EVERY + Duration::from_secs(30), what).await;
    }
    for n in &nodes {
        n.stop().await.unwrap();
    }
}

// A removed member whose rows the remaining members hold already (every row on every member): its handover
// takes them as handed over at once, and it ends; none waits for a member that "keeps" what it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_member_whose_rows_are_held_already_hands_over_at_once() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=3").await;
    let (a, z) = (&followers[0], &followers[1]);
    let ids: Vec<String> = (0..40).map(|i| format!("held-{i}")).collect();
    for id in &ids {
        z.put_stray("mail", test_row(id), &["z"]).await.unwrap();
    }
    z.put_stray_reader("mail", test_row("held-file"), &[7u8; 10_000][..], &["z"])
        .await
        .unwrap();
    let all = || {
        ids.iter()
            .chain([&"held-file".to_string()])
            .all(|id| live_copies(&leader, id) == 1 && live_copies(a, id) == 1)
    };
    timeout(Duration::from_secs(20), async {
        while !all() {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the others hold every row before the removal");
    remove_unheard(&leader, z, &leader).await;
    let started = Instant::now();
    let done = timeout(Duration::from_secs(20), async {
        loop {
            if z.with_target(|t| t.not_handed_over()).await.unwrap() == 0 && z.fault().is_some() {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let left = z.with_target(|t| t.not_handed_over()).await.unwrap();
    eprintln!(
        "handover: {left} left after {:?}, fault {:?}",
        started.elapsed(),
        z.fault()
    );
    assert!(done.is_ok(), "{left} rows not handed over: {:?}", z.fault());
    assert!(all());
    for n in [z, a, &leader] {
        n.stop().await.unwrap();
    }
}

// A member that leaves while the others hold every row it has already (a table with columns, a file too): its
// handover counts each as kept and ends; the leave completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_whose_rows_are_held_already_leaves_at_once() {
    let mut cfg = test_config("[tables]\nnote = { type = \"stray\", parity = { nodes = 3 } }");
    cfg.stray_schema(
        "note",
        "CREATE TABLE IF NOT EXISTS note(id TEXT PRIMARY KEY, body TEXT, at INTEGER)",
    )
    .unwrap();
    let (_dir, leader, followers) = wan_cluster_of(&["a", "z"], cfg).await;
    let (a, z) = (&followers[0], &followers[1]);
    let row = |id: &str| Row {
        id: id.into(),
        value: format!("{{\"body\":\"{id}\",\"at\":7}}"),
        blob: None,
    };
    let ids: Vec<String> = (0..40).map(|i| format!("held-{i}")).collect();
    for id in &ids {
        z.put_stray("note", row(id), &["z"]).await.unwrap();
    }
    z.put_stray_reader("note", row("held-file"), &[7u8; 10_000][..], &["z"])
        .await
        .unwrap();
    let copies = |n: &Node, id: &str| -> i64 {
        n.connection()
            .unwrap()
            .query_row("SELECT count(*) FROM stray.note WHERE id=?1", [id], |r| {
                r.get(0)
            })
            .unwrap()
    };
    let all = || {
        ids.iter()
            .map(String::as_str)
            .chain(["held-file"])
            .all(|id| copies(&leader, id) == 1 && copies(a, id) == 1)
    };
    timeout(Duration::from_secs(20), async {
        while !all() {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the others hold every row before the leave");
    let started = Instant::now();
    let left = timeout(Duration::from_secs(20), z.leave()).await;
    eprintln!("leave: {left:?} after {:?}", started.elapsed());
    assert!(matches!(left, Ok(Ok(()))), "{left:?}");
    assert!(all());
    for n in [a, &leader] {
        n.stop().await.unwrap();
    }
}

// As the dev mesh of 5 Dec: two members in two zones, a table of two copies in two zones whose rows name both nodes,
// some deleted, a file; every row on both. The remove of the live member hands over at once (the one left keeps
// what it holds already) and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_one_of_two_members_that_hold_the_same_rows_completes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg =
        test_config("[tables]\nnote = { type = \"stray\", parity = { nodes = 2, zones = 2 } }");
    cfg.stray_schema(
        "note",
        "CREATE TABLE IF NOT EXISTS note(id TEXT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("one");
    cfg.node.zone = "fsn".into();
    cfg.cluster.voters = 3;
    let one = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while one.leader() != Some(one.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    cfg.node.id = "two".into();
    cfg.node.zone = "fra".into();
    cfg.node.data_dir = dir.path().join("two");
    let two = Node::join(cfg.clone(), &authorize(&cfg, &one))
        .await
        .unwrap();
    timeout(Duration::from_secs(15), async {
        while one
            .0
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .membership()
            .voter_ids()
            .count()
            != 2
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let row = |id: &str| Row {
        id: id.into(),
        value: format!("{{\"body\":\"{id}\"}}"),
        blob: None,
    };
    let names = [one.0.peer.name.clone(), "two".to_string()];
    let hints: Vec<&str> = names.iter().map(String::as_str).collect();
    let ids: Vec<String> = (0..30).map(|i| format!("n-{i}")).collect();
    for id in &ids {
        two.put_stray("note", row(id), &hints).await.unwrap();
    }
    two.put_stray_reader("note", row("n-file"), &[7u8; 10_000][..], &hints)
        .await
        .unwrap();
    let held = |n: &Node| -> i64 {
        n.connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM stray.records WHERE id GLOB 'note*'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    timeout(Duration::from_secs(20), async {
        while held(&one) < 31 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("both hold every row");
    for id in &ids[..5] {
        two.delete_stray_on("note", id, &[one.id(), two.id()])
            .await
            .unwrap();
    }
    let tombs = |n: &Node| -> i64 {
        n.connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM stray.records WHERE id GLOB 'note*' AND deleted IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    timeout(Duration::from_secs(20), async {
        while tombs(&one) < 5 || tombs(&two) < 5 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("both hold the tombstones");
    let started = Instant::now();
    let generation = one
        .members()
        .into_iter()
        .find(|m| m.id == two.id())
        .unwrap()
        .generation;
    let removed = timeout(Duration::from_secs(60), one.remove_id(two.id(), generation)).await;
    eprintln!(
        "remove: {removed:?} after {:?}; two: {} not handed over, fault {:?}",
        started.elapsed(),
        two.with_target(|t| t.not_handed_over())
            .await
            .unwrap_or(u64::MAX),
        two.fault()
    );
    assert!(matches!(removed, Ok(Ok(_))), "{removed:?}");
    assert_eq!(held(&one), 31);
    for n in [&two, &one] {
        let _ = n.stop().await;
    }
}

// As the dev mesh of 5 Dec: two members, every row on both; the one that stays let its copies go on purpose
// (forget_local, as an application's prune of expired rows does), and the one removed lets them go too while it
// hands over (its prune: noted, the copies kept until handed). The remove completes: every member let those rows go,
// none failed to take them. Before, the drain stopped at the first row ("no member keeps") and the leaving node's
// own release was refused while it handed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_member_whose_rows_the_other_released_completes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg =
        test_config("[tables]\nnote = { type = \"stray\", parity = { nodes = 2, zones = 2 } }");
    cfg.stray_schema(
        "note",
        "CREATE TABLE IF NOT EXISTS note(id TEXT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    cfg.node.listen = crate::test_listen();
    cfg.node.data_dir = dir.path().join("one");
    cfg.node.zone = "fsn".into();
    cfg.cluster.voters = 3;
    let one = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while one.leader() != Some(one.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    cfg.node.id = "two".into();
    cfg.node.zone = "fra".into();
    cfg.node.data_dir = dir.path().join("two");
    let two = Node::join(cfg.clone(), &authorize(&cfg, &one))
        .await
        .unwrap();
    timeout(Duration::from_secs(15), async {
        while one
            .0
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .membership()
            .voter_ids()
            .count()
            != 2
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let row = |id: &str| Row {
        id: id.into(),
        value: format!("{{\"body\":\"{id}\"}}"),
        blob: None,
    };
    let hints = [one.0.peer.name.clone(), "two".to_string()];
    let hints: Vec<&str> = hints.iter().map(String::as_str).collect();
    let ids: Vec<String> = (0..30).map(|i| format!("n-{i}")).collect();
    for id in &ids {
        two.put_stray("note", row(id), &hints).await.unwrap();
    }
    let live = |n: &Node| -> i64 {
        n.connection()
            .unwrap()
            .query_row("SELECT count(*) FROM stray.note", [], |r| r.get(0))
            .unwrap()
    };
    timeout(Duration::from_secs(20), async {
        while live(&one) < 30 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("both hold every row");
    // The one that stays lets them go, once every copy is delivered.
    timeout(Duration::from_secs(20), async {
        for id in &ids {
            while one.forget_local("note", id).is_err() {
                sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("released");
    assert_eq!(live(&one), 0);
    let started = Instant::now();
    let generation = one
        .members()
        .into_iter()
        .find(|m| m.id == two.id())
        .unwrap()
        .generation;
    let removal = tokio::spawn({
        let (one, id) = (one.clone(), two.id());
        async move { one.remove_id(id, generation).await }
    });
    // Retired: its drain stops at the first row, none keeps it. Its own prune lets the rows go: noted.
    timeout(Duration::from_secs(20), async {
        while !two.0.links.store.roster().is_retired(two.id()) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("retired");
    sleep(Duration::from_millis(500)).await;
    assert!(
        !removal.is_finished(),
        "removed though no member keeps its rows"
    );
    for id in &ids {
        let e = two.forget_local("note", id).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock, "{e}");
    }
    let removed = timeout(Duration::from_secs(60), removal)
        .await
        .map(|r| r.unwrap());
    eprintln!("remove: {removed:?} after {:?}", started.elapsed());
    assert!(matches!(removed, Ok(Ok(_))), "{removed:?}");
    assert!(!one.members().iter().any(|m| m.id == two.id()));
    for n in [&two, &one] {
        let _ = n.stop().await;
    }
}

// A remove whose member has much to hand over (here slowed to well past the 10 s a call waits): it waits while the
// rows go, and completes; before, the remove's call timed out ("outcome unknown") while the drain went on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_waits_for_a_long_drain_and_completes() {
    let (_dir, leader, followers) =
        wan_cluster_configured(&["a", "z"], "[tables.mail]\ntype='stray'\nparity.nodes=1").await;
    let (a, z) = (&followers[0], &followers[1]);
    let ids: Vec<String> = (0..40).map(|i| format!("slow-{i}")).collect();
    for id in &ids {
        z.put_stray("mail", test_row(id), &["z"]).await.unwrap();
    }
    // Each row the drain hands over is taken 350 ms late; z's own copies to its new holders (its repair, once it is
    // retired) do not get through meanwhile: the drain moves them all.
    for n in [&leader, a] {
        rpc::HANDOFF_DELAY_MS.lock().unwrap().insert(n.id(), 350);
        z.0.links
            .get(n.id())
            .unwrap()
            .copy_delay_ms
            .store(120_000, std::sync::atomic::Ordering::Relaxed);
    }
    let on = |n: &Node| ids.iter().filter(|id| live_copies(n, id) == 1).count();
    eprintln!(
        "before: rows on the leader {}, a {}, z {}",
        on(&leader),
        on(a),
        on(z)
    );
    let started = Instant::now();
    let generation = leader
        .members()
        .into_iter()
        .find(|m| m.id == z.id())
        .unwrap()
        .generation;
    let removed = timeout(
        Duration::from_secs(90),
        leader.remove_id(z.id(), generation),
    )
    .await;
    let took = started.elapsed();
    for n in [&leader, a] {
        rpc::HANDOFF_DELAY_MS.lock().unwrap().remove(&n.id());
    }
    eprintln!(
        "remove: {removed:?} after {took:?}; rows on the leader {}, a {}, z {}",
        on(&leader),
        on(a),
        on(z)
    );
    assert!(matches!(removed, Ok(Ok(_))), "{removed:?}");
    assert!(
        took > Duration::from_secs(10),
        "{took:?}: not the long drain this test is for"
    );
    assert!(
        ids.iter()
            .all(|id| live_copies(&leader, id) + live_copies(a, id) >= 1)
    );
    for n in [z, a, &leader] {
        let _ = n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_of_concurrent_first_copies_groups_into_few_transactions() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = crate::test_listen();
    let node = Node::found(cfg).await.unwrap();
    stop_maintenance(&node).await;

    let commits = Arc::new(AtomicUsize::new(0));
    let count = commits.clone();
    node.0.target.lock().unwrap().set_commit_hook(Some(move || {
        count.fetch_add(1, Ordering::SeqCst);
        false
    }));

    const N: usize = 64;
    let barrier = Arc::new(tokio::sync::Barrier::new(N));
    let mut tasks = Vec::with_capacity(N);
    for i in 0..N {
        let node = node.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            node.put_stray("mail", test_row(&format!("burst-{i}")), &[])
                .await
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let burst_commits = commits.load(Ordering::SeqCst);
    assert!(
        (1..N / 2).contains(&burst_commits),
        "expected {N} concurrent puts to group into few transactions, got {burst_commits}"
    );

    let stored: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, N as i64);

    node.0.target.lock().unwrap().clear_commit_hook();
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_copy_callers_resolve_only_after_commit() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = crate::test_listen();
    let node = Node::found(cfg).await.unwrap();
    stop_maintenance(&node).await;

    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gated = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicBool::new(false));
    {
        let gated = gated.clone();
        let committed = committed.clone();
        node.0.target.lock().unwrap().set_commit_hook(Some(move || {
            if !gated.swap(true, Ordering::SeqCst) {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                committed.store(true, Ordering::SeqCst);
            }
            false
        }));
    }

    let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let blocker = tokio::spawn({
        let node = node.clone();
        async move {
            node.parity_write(move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
            .await
        }
    });
    tokio::task::spawn_blocking(move || held_rx.recv().unwrap())
        .await
        .unwrap();

    const N: usize = 4;
    let mut tasks = Vec::with_capacity(N);
    for i in 0..N {
        let node = node.clone();
        tasks.push(tokio::spawn(async move {
            node.put_stray("mail", test_row(&format!("wait-{i}")), &[])
                .await
        }));
    }
    timeout(Duration::from_secs(5), async {
        while node.0.writes.capacity() > node.0.writes.max_capacity() - N {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    go_tx.send(()).unwrap();
    blocker.await.unwrap().unwrap();

    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(5)).unwrap())
        .await
        .unwrap();
    sleep(Duration::from_millis(30)).await;
    assert!(!committed.load(Ordering::SeqCst));
    assert!(
        tasks.iter().all(|t| !t.is_finished()),
        "a caller resolved before SQLite committed"
    );
    let visible: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
        .unwrap();
    assert_eq!(visible, 0);

    release_tx.send(()).unwrap();
    for task in tasks {
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert!(committed.load(Ordering::SeqCst));
    let visible: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
        .unwrap();
    assert_eq!(visible, N as i64);

    node.0.target.lock().unwrap().clear_commit_hook();
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_group_commit_fails_all_callers_of_that_batch() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = crate::test_listen();
    let node = Node::found(cfg).await.unwrap();
    stop_maintenance(&node).await;

    let failed_commits = Arc::new(AtomicUsize::new(0));
    let count = failed_commits.clone();
    node.0.target.lock().unwrap().set_commit_hook(Some(move || {
        count.fetch_add(1, Ordering::SeqCst);
        true
    }));

    let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let blocker = tokio::spawn({
        let node = node.clone();
        async move {
            node.parity_write(move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
            .await
        }
    });
    tokio::task::spawn_blocking(move || held_rx.recv().unwrap())
        .await
        .unwrap();

    const N: usize = 8;
    let mut tasks = Vec::with_capacity(N);
    for i in 0..N {
        let node = node.clone();
        tasks.push(tokio::spawn(async move {
            node.put_stray("mail", test_row(&format!("fail-{i}")), &[])
                .await
        }));
    }
    timeout(Duration::from_secs(5), async {
        while node.0.writes.capacity() > node.0.writes.max_capacity() - N {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    go_tx.send(()).unwrap();
    blocker.await.unwrap().unwrap();

    for task in tasks {
        assert!(task.await.unwrap().is_err());
    }
    assert_eq!(failed_commits.load(Ordering::SeqCst), 1);

    let stored: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM stray.mail", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, 0);

    node.0.target.lock().unwrap().clear_commit_hook();
    node.put_stray("mail", test_row("after-clear"), &[])
        .await
        .unwrap();
    node.stop().await.unwrap();
}

// ---- A member that lies (key review H8): what it can no longer do. ----

// Two nodes joined to a founder, every node's `[cluster] verify` as given.
#[cfg(test)]
async fn verifying_cluster(verify: crate::config::Verify) -> (tempfile::TempDir, Node, Vec<Node>) {
    // As the operator's rollout: every node on `warn` first; the founder (which joined nobody) is given an
    // authorization of its own (`apply_grant` on itself); then every node starts again with `verify` as given.
    let (dir, leader, followers) = wan_cluster_of(&["fast", "slow"], test_config("")).await;
    let mut own = test_grant(crate::auth::now() + 3600);
    (own.mesh, own.node, own.name) = (
        leader.0.cfg.cluster.mesh.clone(),
        leader.0.peer.key.clone(),
        leader.0.peer.name.clone(),
    );
    own.issued = crate::auth::now();
    leader
        .apply_grant(&crate::auth::testing::operator().authorize(&own).unwrap())
        .await
        .unwrap();
    let mut configs = Vec::new();
    for n in [&leader].into_iter().chain(followers.iter()) {
        let mut c = n.0.cfg.clone();
        c.node.listen = n.0.peer.addr;
        c.cluster.verify = verify;
        n.stop().await.unwrap();
        configs.push(c);
    }
    // All at once: a node that starts confirms with the leader that it is a member.
    let mut started: Vec<Node> = join_all(configs.into_iter().map(Node::start))
        .await
        .into_iter()
        .map(|n| n.unwrap())
        .collect();
    let leader = started.remove(0);
    timeout(Duration::from_secs(20), async {
        while leader.leader().is_none() || started.iter().any(|f| f.leader() != leader.leader()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a leader again");
    // The tests take the one that leads as `leader`.
    let mut all: Vec<Node> = std::iter::once(leader).chain(started).collect();
    let lead = all.iter().position(|n| Some(n.id()) == n.leader()).unwrap();
    let leader = all.remove(lead);
    all_in_raft(&leader, &all).await;
    (dir, leader, all)
}

// A node key in `dir` and its member record as `name`, at an address nobody listens on.
#[cfg(test)]
fn rogue_member(dir: &std::path::Path, name: &str) -> (crate::auth::Identity, crate::Peer) {
    let identity = crate::auth::Identity::create(&dir.join(format!("{name}.key"))).unwrap();
    let peer = crate::Peer {
        zone: String::new(),
        id: crate::auth::node_id(&identity.key()),
        name: name.into(),
        addr: "127.0.0.1:9".parse().unwrap(),
        key: identity.key(),
        role: Default::default(),
        markers: Vec::new(),
    };
    (identity, peer)
}

// Whether a member takes a call from `identity` at all (the TLS handshake and its member check).
#[cfg(test)]
async fn takes_call_from(member: &Node, identity: &crate::auth::Identity) -> bool {
    let link = Link::new(&member.0.peer, identity).unwrap();
    timeout(Duration::from_secs(5), link.call::<_, ()>("ping", &()))
        .await
        .is_ok_and(|answer| answer.is_ok())
}

/// The leader logs the admission of a key no operator authorized (a leader that lies, or a member that got the lead):
/// the other members list it, but take no call from it, with no authorization, a forged one, or one for another name.
/// A node the operator authorized is taken by every member, also one that did not know it before it joined.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_no_operator_authorized_is_not_taken_though_the_leader_logged_it() {
    let (dir, leader, followers) = verifying_cluster(crate::config::Verify::Enforce).await;
    all_in_raft(&leader, &followers).await;
    let (rogue, peer) = rogue_member(dir.path(), "rogue");
    leader
        .admit(
            peer.clone(),
            b"no authorization".to_vec(),
            test_grant(crate::auth::now() + 3600),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(10), async {
        while followers
            .iter()
            .any(|f| !f.0.links.store.roster().peers.contains_key(&peer.id))
        {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the admission reaches every member");
    let mesh = leader.0.cfg.cluster.mesh.clone();
    let signed_by = |operator: &crate::auth::OperatorKey, name: &str| {
        let mut grant = test_grant(crate::auth::now() + 3600);
        (grant.mesh, grant.node, grant.name) = (mesh.clone(), peer.key.clone(), name.into());
        rogue
            .with_authorization(&operator.authorize(&grant).unwrap())
            .unwrap()
    };
    let other_operator = crate::auth::OperatorKey::from_seed(&[9; crate::auth::SEED_LEN]).unwrap();
    for member in followers.iter().chain([&leader]) {
        assert!(
            !takes_call_from(member, &rogue).await,
            "taken without an authorization"
        );
        assert!(
            !takes_call_from(member, &signed_by(&other_operator, "rogue")).await,
            "taken by another operator's"
        );
        assert!(
            !takes_call_from(
                member,
                &signed_by(crate::auth::testing::operator(), "someone")
            )
            .await,
            "taken by an authorization for another name"
        );
    }
    // A node that joins now: it lists the rogue too (the leader's list), but takes it no more than the others do.
    let mut cfg = leader.0.cfg.clone();
    cfg.node.id = "late".into();
    cfg.node.data_dir = dir.path().join("late");
    cfg.node.listen = crate::test_listen();
    let late = Node::join(cfg.clone(), &authorize(&cfg, &followers[0]))
        .await
        .unwrap();
    timeout(Duration::from_secs(10), async {
        while !late.0.links.store.roster().peers.contains_key(&peer.id) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the joiner lists the rogue");
    assert!(
        !takes_call_from(&late, &rogue).await,
        "taken by a node that joined after"
    );
    assert!(
        takes_call_from(&late, &leader.0.links.identity).await,
        "the founder, with its own authorization"
    );
    late.stop().await.unwrap();
    // Shown an authorization of the pinned operator for its key and name, it would be: what an operator let in.
    assert!(
        takes_call_from(
            &followers[0],
            &signed_by(crate::auth::testing::operator(), "rogue")
        )
        .await
    );
    assert!(takes_call_from(&followers[0], &followers[1].0.links.identity).await);
    // Every refusal counted too, as the admin shows it.
    for n in followers.iter().chain([&leader]) {
        assert!(
            n.verify_enforced() && n.verify_warnings() > 0,
            "{}: refusals not counted",
            n.0.peer.name
        );
    }
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

/// A member sends Raft messages in another member's name: an append or a hand-over of the lead in the leader's name,
/// a vote for the leader as candidate. Refused, and nothing changes: only the author of a Raft message sends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_messages_in_another_members_name_are_refused() {
    use openraft::type_config::alias::VoteOf;
    type C = crate::synchronized::C;
    let (_dir, leader, followers) = verifying_cluster(crate::config::Verify::Enforce).await;
    all_in_raft(&leader, &followers).await;
    let (target, liar) = (&followers[0], &followers[1]);
    let before = target.0.raft.metrics().borrow_watched().clone();
    let term = before.current_term;
    let link = liar.0.links.get(target.id()).unwrap();
    let append = openraft::raft::AppendEntriesRequest::<C> {
        vote: VoteOf::<C>::new_committed(term + 1, leader.id()),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let appended = link
        .call::<_, openraft::raft::StreamAppendResult<C>>("append", &append)
        .await;
    assert_eq!(
        appended.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    let vote = openraft::raft::VoteRequest::<C> {
        vote: VoteOf::<C>::new(term + 1, leader.id()),
        last_log_id: None,
        leadership_transfer_from: None,
    };
    for method in ["vote", "prevote"] {
        let voted = link
            .call::<_, openraft::raft::VoteResponse<C>>(method, &vote)
            .await;
        assert_eq!(
            voted.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied,
            "{method}"
        );
    }
    let transfer = openraft::raft::TransferLeaderRequest::<C>::new(
        VoteOf::<C>::new_committed(term, leader.id()),
        liar.id(),
        None,
    );
    let transferred = link.call::<_, ()>("transfer", &transfer).await;
    assert_eq!(
        transferred.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    let after = target.0.raft.metrics().borrow_watched().clone();
    assert_eq!(
        (after.current_term, after.current_leader),
        (term, Some(leader.id())),
        "nothing changed"
    );
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

/// `[cluster] verify = "warn"` (the default, for a rollout): every check runs, and what does not check is taken as
/// before, logged and counted. A key no operator authorized, logged by the leader, is taken; each time counts. In a
/// mesh where every member shows its authorization and nobody lies, nothing counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_verify_warn_what_does_not_check_is_taken_and_counted() {
    let (dir, leader, followers) = verifying_cluster(crate::config::Verify::Warn).await;
    all_in_raft(&leader, &followers).await;
    // Every member with its authorization now (the founder's given it, as the operator's step): nothing counts.
    let counted = |nodes: &[&Node]| {
        nodes
            .iter()
            .map(|n| n.verify_warnings())
            .collect::<Vec<_>>()
    };
    let all: Vec<&Node> = followers.iter().chain([&leader]).collect();
    let calm = counted(&all);
    leader
        .execute_synced("CREATE TABLE calm(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    for n in &followers {
        n.execute_synced("INSERT INTO calm DEFAULT VALUES", &[])
            .await
            .unwrap();
    }
    assert_eq!(counted(&all), calm, "counted in a mesh where nobody lies");
    let (rogue, peer) = rogue_member(dir.path(), "rogue");
    leader
        .admit(
            peer.clone(),
            b"no authorization".to_vec(),
            test_grant(crate::auth::now() + 3600),
        )
        .await
        .unwrap();
    let member = &followers[0];
    timeout(Duration::from_secs(10), async {
        while !member.0.links.store.roster().peers.contains_key(&peer.id) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let before = member.verify_warnings();
    assert!(
        takes_call_from(member, &rogue).await,
        "refused although verify = \"warn\""
    );
    assert!(member.verify_warnings() > before, "not counted");
    for n in followers.iter().chain([&leader]) {
        n.stop().await.unwrap();
    }
}

// Members replaced one after the other: each time a member leaves, its rows go to one that stands in for nobody
// yet, not to the first by name every time, which then held a copy of every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_removed_one_after_the_other_leave_their_rows_to_different_heirs() {
    let cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
    let (_dir, leader, nodes) = wan_cluster_of(&["a", "b", "y", "z"], cfg).await;
    let heirs = |gone: &[&Node]| {
        let roster = leader.0.links.store.roster();
        gone.iter()
            .map(|n| roster.resolve_id(n.id()).unwrap())
            .collect::<Vec<_>>()
    };
    leader.remove("z").await.unwrap();
    assert_eq!(heirs(&[&nodes[3]]), [nodes[0].id()]);
    leader.remove("y").await.unwrap();
    assert_eq!(
        heirs(&[&nodes[3], &nodes[2]]),
        [nodes[0].id(), nodes[1].id()]
    );
    // An heir that is removed hands on what it inherited, as one.
    leader.remove("a").await.unwrap();
    let left = heirs(&[&nodes[3], &nodes[2], &nodes[0]]);
    assert_eq!(left, [leader.id(), nodes[1].id(), leader.id()]);
    assert_eq!(leader.0.links.store.roster().inherited(leader.id()), 2);
    for node in nodes.iter().chain([&leader]) {
        let _ = node.stop().await;
    }
}

#[cfg(test)]
async fn limited_cluster(queries: u8) -> (tempfile::TempDir, Node, Vec<Node>) {
    let mut cfg = test_config("[tables.mail]\ntype = \"stray\"\nparity.nodes = 1");
    cfg.node.queries = std::num::NonZeroU8::new(queries);
    let (dir, leader, others) = wan_cluster_of(&["two", "three"], cfg).await;
    for n in [&leader, &others[0], &others[1]] {
        let name = &n.0.peer.name;
        for i in 0..5 {
            n.put_stray("mail", test_row(&format!("{name}-{i}")), &[name])
                .await
                .unwrap();
        }
    }
    // A node that has just joined does not know every member as reachable yet, and says so.
    timeout(Duration::from_secs(15), async {
        for n in [&leader, &others[0], &others[1]] {
            while !matches!(n.query_stray("mail", "", &[], "id", 100, &[]).await, Ok(page) if page.complete)
            {
                sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .unwrap();
    (dir, leader, others)
}

// Three nodes on one runtime with 24 blocking threads, and far more queries at once. A query that kept a thread
// while it waits for the others would leave none for their answers: nobody would get on, and no write either.
#[test]
fn many_queries_at_once_do_not_take_the_threads_that_answer_them() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(24)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (_dir, leader, others) = limited_cluster(4).await;
        let mut queries = tokio::task::JoinSet::new();
        for i in 0..600 {
            let node = [&leader, &others[0], &others[1]][i % 3].clone();
            queries.spawn(async move { node.query_stray("mail", "", &[], "id", 100, &[]).await });
        }
        let write = async {
            leader
                .execute_synced("CREATE TABLE meanwhile(id INTEGER)", &[])
                .await
                .unwrap();
            let row = test_row("meanwhile");
            leader.put_stray("mail", row, &[]).await.unwrap();
        };
        timeout(Duration::from_secs(20), write)
            .await
            .expect("a write waits for the queries");
        timeout(Duration::from_secs(60), async {
            while let Some(answer) = queries.join_next().await {
                let answer = answer.unwrap().unwrap();
                assert!(answer.complete, "{} rows", answer.rows.len());
                // The row written meanwhile may be among them.
                assert!((15..=16).contains(&answer.rows.len()), "{answer:?}");
            }
        })
        .await
        .expect("the queries wait for each other");
        for n in [&leader, &others[0], &others[1]] {
            assert_eq!(
                (n.0.asking.free(), n.0.query_readers.answering.free()),
                (4, 4)
            );
        }
    });
    // Queries stuck for good would hold up the runtime's end too.
    runtime.shutdown_background();
}

// One slot each, and answers of more pages than fit on the way: whoever waits for the other side holds none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_answers_pass_through_a_single_slot() {
    let (_dir, leader, others) = limited_cluster(1).await;
    let nodes = [&leader, &others[0], &others[1]];
    for n in nodes {
        for i in 0..8 {
            let mut row = test_row(&format!("long-{}-{i}", n.0.peer.name));
            row.value = "x".repeat(950 * 1024);
            n.put_stray("mail", row, &[&n.0.peer.name]).await.unwrap();
        }
    }
    let answers = (0..6).map(|i| nodes[i % 3].query_stray("mail", "", &[], "id", 100, &[]));
    for answer in timeout(Duration::from_secs(60), join_all(answers))
        .await
        .expect("the nodes wait for each other")
    {
        let answer = answer.unwrap();
        assert_eq!((answer.complete, answer.rows.len()), (true, 39));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_go_on_while_queries_have_every_slot() {
    let (_dir, leader, others) = limited_cluster(2).await;
    let mut held = Vec::new();
    for n in [&leader, &others[0], &others[1]] {
        for limit in [&n.0.asking, &n.0.query_readers.answering] {
            held.push(limit.slot().await);
            held.push(limit.slot().await);
        }
    }
    let query = || leader.query_stray("mail", "", &[], "id", 100, &[]);
    assert!(timeout(Duration::from_millis(300), query()).await.is_err());
    // A row only another node holds: the delete looks it up there first.
    let delete = leader.delete_stray("mail", "two-0");
    timeout(Duration::from_secs(5), delete)
        .await
        .expect("a delete waits for a query's slot")
        .unwrap();
    timeout(Duration::from_secs(10), async {
        for n in [&leader, &others[0], &others[1]] {
            let id = format!("while-{}", n.0.peer.name);
            n.put_stray("mail", test_row(&id), &[]).await.unwrap();
            n.execute_synced(&format!("CREATE TABLE \"{id}\"(id INTEGER)"), &[])
                .await
                .unwrap();
            n.read_barrier().await.unwrap();
        }
    })
    .await
    .expect("a write waits for a query's slot");
    // The queries given up have left the queue.
    held.clear();
    let page = timeout(Duration::from_secs(10), query()).await.unwrap();
    assert_eq!(page.unwrap().rows.len(), 17);
    assert_eq!(
        (
            leader.0.asking.free(),
            leader.0.query_readers.answering.free()
        ),
        (2, 2)
    );
}

// Two nodes ask each other for answers of many pages, and nobody takes them: more queries than there are blocking
// threads. Writes, deletes and Raft go on at all nodes meanwhile, and the answers are whole once they are taken.
#[test]
fn slow_receivers_of_long_answers_hold_up_nobody() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(24)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (_dir, leader, others) = limited_cluster(4).await;
        let nodes = [&leader, &others[0], &others[1]];
        for n in &others {
            for i in 0..12 {
                let mut row = test_row(&format!("long-{}-{i:02}", n.0.peer.name));
                row.value = "x".repeat(950 * 1024);
                n.put_stray("mail", row, &[&n.0.peer.name]).await.unwrap();
            }
        }
        let query = crate::query::Query {
            table: "mail".into(),
            predicate: "id LIKE 'long-%'".into(),
            params: vec![],
            order: "id".into(),
            take: 100,
            collected: false,
        };
        let (open, gate) = watch::channel(false);
        let mut answers = tokio::task::JoinSet::new();
        for i in 0..120 {
            // In both directions, and each its own rows too.
            let (node, peer) = (others[i % 2].clone(), others[i / 2 % 2].id());
            let (query, gate) = (query.clone(), gate.clone());
            answers.spawn(async move {
                let ids = Mutex::new(Vec::new());
                node.visit_peer(peer, &query, |rows| {
                    ids.lock().unwrap().extend(rows.into_iter().map(|r| r.id));
                    let mut gate = gate.clone();
                    async move { gate.wait_for(|open| *open).await.map(|_| ()).map_err(err) }
                })
                .await
                .map(|()| ids.into_inner().unwrap())
            });
        }
        sleep(Duration::from_secs(2)).await;
        timeout(Duration::from_secs(20), async {
            for n in nodes {
                let name = &n.0.peer.name;
                n.put_stray("mail", test_row(&format!("new-{name}")), &[name])
                    .await
                    .unwrap();
                n.execute_synced(&format!("CREATE TABLE \"new-{name}\"(id INTEGER)"), &[])
                    .await
                    .unwrap();
                n.read_barrier().await.unwrap();
            }
            for id in ["two-0", "three-0", "fra-1-0"] {
                leader.delete_stray("mail", id).await.unwrap();
            }
        })
        .await
        .expect("slow receivers hold up a write");
        for n in &others {
            let readers = &n.0.query_readers;
            assert_eq!((readers.answering.free(), readers.long.free()), (4, 0));
        }
        open.send(true).unwrap();
        timeout(Duration::from_secs(60), async {
            while let Some(answer) = answers.join_next().await {
                let ids = answer.unwrap().unwrap();
                assert_eq!(ids.len(), 12);
                assert!(ids.is_sorted());
            }
        })
        .await
        .expect("the nodes wait for each other");
        for n in &others {
            let readers = &n.0.query_readers;
            assert_eq!((readers.answering.free(), readers.long.free()), (4, 4));
        }
    });
    runtime.shutdown_background();
}
