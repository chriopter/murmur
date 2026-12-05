use crate::{Result, err, not_connected, status_err, synchronized::C};
use futures_util::{Stream, StreamExt};
use openraft::{
    BasicNode, OptionalSend,
    base::{BoxFuture, BoxStream},
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::*,
    type_config::alias::*,
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tonic::transport::{Channel, Endpoint};

pub(crate) mod wire {
    tonic::include_proto!("murmur");
}
use wire::{Packet, mesh_client::MeshClient};

pub(crate) type SeenMap = Arc<Mutex<Contacts>>;
#[derive(Default)]
pub(crate) struct Contacts {
    pub peers: BTreeMap<u64, Contact>,
    pub changed: std::collections::BTreeSet<u64>,
    /// The last reply from each peer; unlike `peers`, its own requests do not count.
    pub answered: BTreeMap<u64, Instant>,
    pub suspicion: crate::node::Suspicion,
}
impl Contacts {
    pub fn touch(&mut self, id: u64) {
        if self.peers.get(&id).is_some_and(|c| c.leaving()) {
            return;
        }
        if !matches!(
            self.peers.insert(id, Contact::Seen(Instant::now())),
            Some(Contact::Seen(_))
        ) {
            self.changed.insert(id);
        }
    }
    pub fn leave(&mut self, id: u64) {
        self.peers.insert(id, Contact::Leaving(Instant::now()));
        self.changed.insert(id);
    }
    fn evict(&mut self, id: u64) {
        if matches!(self.peers.get(&id), Some(Contact::Seen(_))) {
            self.peers.remove(&id);
            self.changed.insert(id);
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Contact {
    Seen(Instant),
    Leaving(Instant),
}
impl Contact {
    pub fn recent(self, ttl: Duration) -> bool {
        matches!(self,Self::Seen(last) if last.elapsed()<ttl)
    }
    pub fn recent_at(self, now: Instant, ttl: Duration) -> bool {
        matches!(self, Self::Seen(last) if now.saturating_duration_since(last) < ttl)
    }
    fn leaving(self) -> bool {
        matches!(self,Self::Leaving(at) if at.elapsed()<Duration::from_secs(3))
    }
}
#[derive(Clone)]
pub(crate) struct Links {
    pub store: crate::synchronized::Store,
    pub identity: Arc<crate::auth::Identity>,
    pub cache: Arc<Mutex<BTreeMap<u64, Link>>>,
    pub seen: SeenMap,
    pub rpc_count: Arc<AtomicU64>,
    // Raft append streams (entries and heartbeats) this node tried to open, per peer.
    #[cfg(test)]
    pub stream_opens: Arc<Mutex<BTreeMap<u64, u64>>>,
}

impl Links {
    pub fn get(&self, id: u64) -> Result<Link> {
        let roster = self.store.roster();
        let p = roster
            .peers
            .get(&id)
            .ok_or_else(|| not_connected("unknown peer"))?;
        self.get_peer(p)
    }
    /// A link to a peer that may not be in this node's member list (a removed node handing over to the members
    /// of now).
    pub fn get_peer(&self, p: &crate::Peer) -> Result<Link> {
        let id = p.id;
        let mut cache = self.cache.lock().unwrap();
        if let Some(link) = cache.get(&id) {
            return Ok(link.clone());
        }
        let link = Link {
            seen: self.seen.clone(),
            rpc_count: self.rpc_count.clone(),
            store: Some(self.store.clone()),
            #[cfg(test)]
            stream_opens: self.stream_opens.clone(),
            ..Link::new(p, &self.identity)?
        };
        cache.insert(id, link.clone());
        Ok(link)
    }

    pub fn evict(&self, id: u64) {
        self.seen.lock().unwrap().evict(id);
    }

    pub fn reset_channel(&self, id: u64) {
        self.cache.lock().unwrap().remove(&id);
    }

    pub fn rpc_count(&self) -> u64 {
        self.rpc_count.load(Ordering::Relaxed)
    }
}

pub(crate) fn configure_tcp(tcp: &tokio::net::TcpStream) -> Result<()> {
    tcp.set_nodelay(true)?;
    #[cfg(target_os = "linux")]
    if let Err(error) = socket2::SockRef::from(tcp).set_tcp_congestion(b"bbr") {
        static NOTICE: std::sync::Once = std::sync::Once::new();
        NOTICE.call_once(|| tracing::info!(%error, "TCP BBR unavailable; using socket's default congestion control"));
    }
    Ok(())
}

#[derive(Clone, Default)]
pub(crate) struct Link {
    #[cfg(test)]
    pub append_timeouts: Arc<AtomicU64>,
    #[cfg(test)]
    pub append_delay_ms: Arc<AtomicU64>,
    #[cfg(test)]
    pub copy_delay_ms: Arc<AtomicU64>,
    #[cfg(test)]
    pub copy_pages: Arc<AtomicU64>,
    // Read index requests sent on this link.
    #[cfg(test)]
    pub read_asks: Arc<AtomicU64>,
    // Delay before each read index request on this link.
    #[cfg(test)]
    pub read_delay_ms: Arc<AtomicU64>,
    // Per mille of requests (and of replies) that never arrive.
    #[cfg(test)]
    pub lost: Arc<[AtomicU64; 2]>,
    #[cfg(test)]
    pub stream_opens: Arc<Mutex<BTreeMap<u64, u64>>>,
    // Milliseconds by which each append frame that carries entries is held back (heartbeats are not).
    #[cfg(test)]
    pub entry_delay_ms: Arc<AtomicU64>,
    // When the next append stream may be tried, after streams failed to open; shared by all clones.
    retry: Arc<Mutex<Retry>>,
    // A peer that answers again ends the wait at once.
    wake: Arc<tokio::sync::Notify>,
    control: Option<Channel>,
    bulk: Option<Channel>,
    id: u64,
    pub seen: SeenMap,
    rpc_count: Arc<AtomicU64>,
    pub(crate) store: Option<crate::synchronized::Store>,
}
/// Append streams to a peer that cannot be reached are tried again after a growing pause, not at once:
/// openraft starts the next stream as soon as one fails to open, and waits only between requests of
/// an open stream.
#[derive(Default)]
struct Retry {
    failures: u32,
    until: Option<Instant>,
}
const RETRY_FIRST: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(1);
impl Retry {
    /// How long to wait before trying; `None`: try now, and the next one waits a pause.
    fn turn(&mut self, now: Instant) -> Option<Duration> {
        if let Some(wait) = self
            .until
            .and_then(|until| until.checked_duration_since(now))
        {
            return Some(wait);
        }
        if self.failures > 0 {
            self.until = Some(now + self.pause());
        }
        None
    }
    // Doubling up to RETRY_MAX; half of it, plus a random part of the other half, so that streams that failed
    // together do not retry together.
    fn pause(&self) -> Duration {
        let full = (RETRY_FIRST * 2u32.pow(self.failures.clamp(1, 8) - 1)).min(RETRY_MAX);
        let mut dice = [0; 8];
        aws_lc_rs::rand::fill(&mut dice).expect("system randomness");
        let half = full.as_micros() as u64 / 2;
        Duration::from_micros(half + u64::from_ne_bytes(dice) % (half + 1))
    }
    fn failed(&mut self, peer: u64, error: &dyn std::fmt::Display, now: Instant) {
        self.failures = self.failures.saturating_add(1);
        self.until = Some(now + self.pause());
        if self.failures == 1 {
            tracing::warn!(peer, %error, "Raft stream cannot be opened; trying again with a pause of up to {RETRY_MAX:?}");
        }
    }
    fn opened(&mut self, peer: u64) {
        if self.failures > 0 {
            tracing::info!(peer, tries = self.failures, "Raft stream open again");
        }
        *self = Self::default();
    }
}
/// A connection that failed while it was set up: no request went out on it.
#[derive(Debug)]
struct NotSent(String);
impl std::fmt::Display for NotSent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for NotSent {}
// The peer refused this side's certificate. TLS 1.3 sends that alert after the client finished its handshake, so it
// comes with the first exchange, as an I/O error whose text is rustls' own (the error itself does not survive).
fn handshake_refused(status: &tonic::Status) -> bool {
    use rustls::AlertDescription::*;
    let refusals: Vec<String> = [
        AccessDenied,
        BadCertificate,
        CertificateUnknown,
        UnknownCA,
        CertificateRevoked,
        CertificateExpired,
        UnsupportedCertificate,
        CertificateRequired,
    ]
    .into_iter()
    .map(|alert| rustls::Error::AlertReceived(alert).to_string())
    .collect();
    let mut cause: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(status);
    while let Some(e) = cause {
        if let Some(io) = e.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::InvalidData
            && refusals.contains(&io.to_string())
        {
            return true;
        }
        if let Some(rustls::Error::AlertReceived(alert)) = e.downcast_ref::<rustls::Error>()
            && refusals.contains(&rustls::Error::AlertReceived(*alert).to_string())
        {
            return true;
        }
        cause = e.source();
    }
    false
}
/// Set by a Murmur server on every error its handler returns (`Mesh::call`), and on nothing else: an error status that
/// carries it is the handler's own answer, not a transport failure.
pub(crate) const ANSWERED: &str = "answered";
/// Every request and answer names the version of what nodes say to each other. A node takes neither from a node
/// that names another or none (Murmur 0.1 named none): records whose layout changed would be read wrong, not refused.
/// A mesh switches versions all at once (all its nodes stopped, then started on the new one).
pub(crate) const WIRE: &str = "murmur-wire";
/// The version of what nodes say to each other. Nodes of the same wire version run together in one mesh (a mesh
/// takes a new Murmur node by node); another wire version is refused by every node (a mesh changes it all at once).
pub const WIRE_VERSION: &str = "2";
pub(crate) fn same_wire(headers: &tonic::metadata::MetadataMap) -> bool {
    headers
        .get(WIRE)
        .is_some_and(|v| v.as_bytes() == WIRE_VERSION.as_bytes())
}
pub(crate) fn other_wire() -> String {
    format!(
        "the other node runs another Murmur version (wire {WIRE_VERSION} here); a mesh changes versions all at once"
    )
}
/// On a refusal: which one, where the caller acts on it (`too-late`: a removed node's return window is over).
pub(crate) const REFUSAL: &str = "refusal";
// The connection broke as soon as it was used (broken pipe, reset), before any answer.
fn closed_at_once(status: &tonic::Status) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(status);
    while let Some(e) = cause {
        if let Some(io) = e.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            )
        {
            return true;
        }
        cause = e.source();
    }
    false
}
fn never_sent(status: &tonic::Status) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(status);
    while let Some(e) = cause {
        if e.is::<NotSent>()
            || e.downcast_ref::<std::io::Error>()
                .and_then(|io| io.get_ref())
                .is_some_and(|inner| inner.is::<NotSent>())
        {
            return true;
        }
        cause = e.source();
    }
    false
}
impl Link {
    pub fn new(p: &crate::Peer, identity: &crate::auth::Identity) -> Result<Self> {
        let addr = p.addr;
        let tls = tokio_rustls::TlsConnector::from(identity.client(&p.key)?);
        let connector = tower::service_fn(move |_| {
            let tls = tls.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    let tcp = tokio::net::TcpStream::connect(addr).await?;
                    configure_tcp(&tcp)?;
                    let io = tls.connect("murmur".try_into().unwrap(), tcp).await?;
                    Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(io))
                })
                .await
                .map_err(crate::timed_out)
                .flatten()
                // Nothing went out on a connection that was never set up.
                .map_err(|e| std::io::Error::new(e.kind(), NotSent(e.to_string())))
            }
        });
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .map_err(err)?
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_timeout(Duration::from_secs(5))
            .keep_alive_while_idle(true)
            .tcp_nodelay(true)
            .initial_connection_window_size(Some(4 * 1024 * 1024))
            .initial_stream_window_size(Some(1024 * 1024));
        Ok(Self {
            control: Some(
                endpoint
                    .clone()
                    .connect_with_connector_lazy(connector.clone()),
            ),
            bulk: Some(endpoint.connect_with_connector_lazy(connector)),
            id: p.id,
            ..Self::default()
        })
    }

    // Test only: whether this message is lost (per mille of `lost[way]`).
    #[cfg(test)]
    fn dropped(lost: &Arc<[AtomicU64; 2]>, way: usize) -> bool {
        let rate = lost[way].load(Ordering::Relaxed);
        let mut dice = [0; 8];
        aws_lc_rs::rand::fill(&mut dice).unwrap();
        u64::from_ne_bytes(dice) % 1000 < rate
    }
    #[cfg(test)]
    async fn wire(lost: Arc<[AtomicU64; 2]>, way: usize) {
        let rate = lost[way].load(Ordering::Relaxed);
        let mut dice = [0; 8];
        aws_lc_rs::rand::fill(&mut dice).unwrap();
        if u64::from_ne_bytes(dice) % 1000 < rate {
            std::future::pending::<()>().await;
        }
    }
    /// Test only: `lost` for the streamed calls that do not pass through `send`.
    #[cfg(test)]
    pub(crate) async fn lose_request(&self) {
        Self::wire(self.lost.clone(), 0).await;
    }
    pub(crate) fn note_rpc_start(&self) {
        self.rpc_count.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn note_success(&self) {
        {
            let mut seen = self.seen.lock().unwrap();
            seen.touch(self.id);
            seen.answered.insert(self.id, Instant::now());
        }
        // It answers: a stream waiting to be tried again is tried now.
        let waiting = self.retry.lock().unwrap().until.take().is_some();
        if waiting {
            self.wake.notify_waiters();
        }
    }
    // Also after an answer: one that shows this node to be an old copy must not be counted.
    fn require_current(&self) -> Result<()> {
        if self.store.as_ref().is_some_and(|s| s.stale()) {
            return Err(crate::refused(crate::node::OLD_COPY));
        }
        Ok(())
    }
    pub(crate) fn request<T>(&self, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request.metadata_mut().insert(
            WIRE,
            tonic::metadata::MetadataValue::from_static(WIRE_VERSION),
        );
        if let Some(store) = &self.store {
            store.stamp(self.id, request.metadata_mut().as_mut());
        }
        request
    }
    fn note(&self, headers: &tonic::metadata::MetadataMap) {
        if let Some(store) = &self.store {
            store.note(self.id, headers.as_ref());
        }
    }
    pub(crate) fn answer<T>(&self, response: tonic::Response<T>) -> Result<T> {
        if !same_wire(response.metadata()) {
            // It may have run the request (a node of before reads it): the outcome is unknown.
            return Err(crate::timed_out(other_wire()));
        }
        self.note(response.metadata());
        Ok(response.into_inner())
    }
    pub(crate) fn handle_status(&self, status: tonic::Status) -> std::io::Error {
        self.note(status.metadata());
        if status
            .metadata()
            .get(REFUSAL)
            .is_some_and(|v| v.as_bytes() == b"too-late")
        {
            return crate::node::too_late();
        }
        let error = status_err(status);
        if crate::is_transport_error(&error) {
            self.seen.lock().unwrap().evict(self.id);
        }
        error
    }
    fn client(channel: &Option<Channel>) -> Result<MeshClient<Channel>> {
        let ch = channel
            .clone()
            .ok_or_else(|| not_connected("peer removed"))?;
        Ok(MeshClient::new(ch).max_decoding_message_size(u32::MAX as usize))
    }

    pub(crate) fn bulk_client(&self) -> Result<MeshClient<Channel>> {
        Self::client(&self.bulk)
    }

    pub async fn copy_record<R: DeserializeOwned>(
        &self,
        method: &str,
        r: &crate::stray::Record,
    ) -> Result<R> {
        use futures_util::StreamExt;
        let Some(path) = &r.path else {
            return self.call(method, r).await;
        };
        let reader = tokio::fs::File::open(path).await?;
        let len = reader.metadata().await?.len();
        let header = Packet {
            method: method.into(),
            data: crate::codec::to_vec(&(r, len))?,
        };
        // A short stream is rejected by the receiver against the header length.
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(header).await.map_err(err)?;
        tokio::spawn(async move {
            let mut chunks = file_chunks(reader);
            while let Some(Ok(packet)) = chunks.next().await {
                if tx.send(packet).await.is_err() {
                    break;
                }
            }
        });
        self.require_current()?;
        let mut client = self.bulk_client()?;
        self.note_rpc_start();
        let progress = tokio::sync::Notify::new();
        let progress = Arc::new(progress);
        let sent = progress.clone();
        let stream =
            tokio_stream::wrappers::ReceiverStream::new(rx).inspect(move |_| sent.notify_one());
        let upload = client.upload(self.request(stream));
        tokio::pin!(upload);
        let reply = loop {
            tokio::select! {
                result = &mut upload => break self.answer(result.map_err(|s| self.handle_status(s))?)?,
                _ = progress.notified() => (),
                _ = tokio::time::sleep(Duration::from_secs(10)) => return Err(crate::timed_out("file upload stalled")),
            }
        };
        self.require_current()?;
        self.note_success();
        crate::codec::from_slice(&reply.data)
    }

    pub async fn call<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let reply = self.send(m, v).await?;
        let reply = reply.map_err(|s| self.handle_status(s))?;
        self.note_success();
        crate::codec::from_slice(&reply.data)
    }
    /// For a request that must not run twice. A failure is `NotConnected` (safe to send again) only when the request
    /// provably did not leave: no connection could be set up, or the peer itself answered so. Any other failure may
    /// come after the peer took it, and is `TimedOut`: the outcome is unknown.
    pub async fn call_once<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let reply = self.exchange(m, v).await?;
        // Sent: from here on nothing this side finds out makes the request unsent.
        let unknown = |e: std::io::Error| {
            crate::timed_out(format!("{e}; the request was sent: its outcome is unknown"))
        };
        self.require_current().map_err(unknown)?;
        let reply = reply.map_err(|status| self.once_failure(status))?;
        self.note_success();
        crate::codec::from_slice(&reply.data).map_err(unknown)
    }
    /// What a failed `call_once` says. Only an error the peer's handler wrote itself (marked `answered`) keeps its
    /// kind. Response headers say nothing: tonic copies them onto an error of the body that follows (a stream reset
    /// after the reply headers comes back as Cancelled with them), when the request has run.
    pub(crate) fn once_failure(&self, status: tonic::Status) -> std::io::Error {
        let answered = status.metadata().contains_key(ANSWERED);
        let unsent = never_sent(&status);
        let error = self.handle_status(status);
        if answered || unsent || error.kind() == std::io::ErrorKind::TimedOut {
            error
        } else {
            crate::timed_out(format!(
                "{error}; the request may have reached the peer: its outcome is unknown"
            ))
        }
    }
    /// For a node that is no member (a joiner showing its operator authorization): a member that refuses it in the
    /// TLS handshake does not take the authorization (expired, for another key or mesh, signed by an operator key it
    /// does not pin) or knows the key as removed, and no retry changes that.
    pub async fn call_as_guest<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let reply = self.send(m, v).await?;
        let reply = reply.map_err(|status| {
            if handshake_refused(&status) {
                crate::refused(format!(
                    "the member refused this join: the authorization has expired, is for another key or mesh, or is \
                     signed by an operator key the member does not pin, or this key was removed ({status})"
                ))
            } else if closed_at_once(&status) {
                // A refusal can lose its alert when the member closes before this side reads it: tried again.
                std::io::Error::new(std::io::ErrorKind::ConnectionReset, status.to_string())
            } else {
                self.handle_status(status)
            }
        })?;
        self.note_success();
        crate::codec::from_slice(&reply.data)
    }
    /// A call whose failure says nothing about liveness: no eviction, so no earlier repair.
    pub async fn call_quietly<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let reply = self.send(m, v).await?.map_err(status_err)?;
        self.note_success();
        crate::codec::from_slice(&reply.data)
    }
    async fn send<T: Serialize + Sync>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<std::result::Result<Packet, tonic::Status>> {
        let reply = self.exchange(m, v).await?;
        self.require_current()?;
        Ok(reply)
    }
    // An error of its own (Err) comes only before the request is sent.
    async fn exchange<T: Serialize + Sync>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<std::result::Result<Packet, tonic::Status>> {
        #[cfg(test)]
        if m == "read_index" {
            self.read_asks.fetch_add(1, Ordering::Relaxed);
            // A far or slow leader: each read index takes this long.
            let ms = self.read_delay_ms.load(Ordering::Relaxed);
            if ms > 0 {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
        }
        #[cfg(test)]
        if matches!(m, "merge_batch" | "offer" | "send_missing") {
            if matches!(m, "merge_batch" | "offer") {
                self.copy_pages.fetch_add(1, Ordering::Relaxed);
            }
            let ms = self.copy_delay_ms.load(Ordering::Relaxed);
            if ms > 0 {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
        }
        let packet = Packet {
            method: m.into(),
            data: crate::codec::to_vec(v)?,
        };
        // Keep application bodies, file and snapshot transfers off the Raft/ping socket.
        // Cloning a cached Link shares both channels; each connects only on first use.
        let mut client = match m {
            "ping" | "probe" | "append" | "vote" | "prevote" | "transfer" | "membership"
            | "confirm_member" | "join" | "admit" | "remove" | "leaving" | "drain" | "retire"
            | "grant" => Self::client(&self.control)?,
            _ => self.bulk_client()?,
        };
        let mut req = self.request(packet);
        let deadline = match m {
            "append" => Duration::from_secs(2),
            "offer" => Duration::from_secs(30),
            "send_missing" => Duration::from_secs(20),
            // A remove waits for its member's drain, which reports progress or stops short on its own.
            "remove" | "drain" => Duration::from_secs(1800),
            _ => CALL_DEADLINE,
        };
        req.set_timeout(deadline);
        self.require_current()?;
        self.note_rpc_start();
        let exchange = async {
            #[cfg(test)]
            Self::wire(self.lost.clone(), 0).await;
            let reply = client.call(req).await;
            #[cfg(test)]
            Self::wire(self.lost.clone(), 1).await;
            reply
        };
        let reply = tokio::time::timeout(deadline, exchange)
            .await
            .unwrap_or_else(|_| Err(tonic::Status::deadline_exceeded("peer did not reply")));
        // Answers and refusals both name the sender's member list and what it knows of this node.
        let reply = match reply {
            Ok(response) => self
                .answer(response)
                .map_err(|e| tonic::Status::deadline_exceeded(e.to_string())),
            Err(status) => {
                self.note(status.metadata());
                Err(status)
            }
        };
        Ok(reply)
    }

    async fn raft<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> std::result::Result<R, RPCError<C>> {
        self.call(m, v)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

impl RaftNetworkFactory<C> for Links {
    type Network = Link;
    async fn new_client(&mut self, id: u64, _: &BasicNode) -> Link {
        self.get(id).unwrap_or_default()
    }
}

impl RaftNetworkV2<C> for Link {
    type SnapshotData = crate::synchronized::SnapshotImage;
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<AppendResult<C>, RPCError<C>> {
        #[cfg(test)]
        if let ms @ 1.. = self.append_delay_ms.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        let r: StreamAppendResult<C> = self.raft("append", &r).await?;
        Ok(r.map_err(Into::into))
    }
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<
        's,
        std::result::Result<
            BoxStream<'s, std::result::Result<AppendResult<C>, RPCError<C>>>,
            RPCError<C>,
        >,
    >
    where
        S: Stream<Item = AppendEntriesRequest<C>> + OptionalSend + Unpin + 'static,
    {
        Box::pin(async move {
            let unreachable = |e: std::io::Error| RPCError::Unreachable(Unreachable::new(&e));
            self.require_current().map_err(unreachable)?;
            // Entry and heartbeat streams share the pause; whoever comes first takes the turn, the others wait the
            // next pause.
            loop {
                let woken = self.wake.notified();
                let pause = self.retry.lock().unwrap().turn(Instant::now());
                let Some(pause) = pause else { break };
                tokio::select! {
                    _ = tokio::time::sleep(pause) => {}
                    _ = woken => {}
                }
            }
            #[cfg(test)]
            {
                *self
                    .stream_opens
                    .lock()
                    .unwrap()
                    .entry(self.id)
                    .or_default() += 1;
            }
            let mut client = Self::client(&self.control).map_err(unreachable)?;
            let (sent, sent_count) = tokio::sync::watch::channel(0u64);
            let seen = self.seen.clone();
            // Once this node knows it is an older copy, an open stream ends: no further entry leaves it.
            let current = self.store.clone();
            let input = input.take_while(move |_| {
                std::future::ready(current.as_ref().is_none_or(|s| !s.stale()))
            });
            #[cfg(test)]
            let input = {
                let delay = self.entry_delay_ms.clone();
                input.then(move |r| {
                    let ms = delay.load(Ordering::Relaxed);
                    async move {
                        if ms > 0 && !r.entries.is_empty() {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                        r
                    }
                })
            };
            let packets = input.map(move |r| {
                let word = seen.lock().unwrap().word();
                Packet {
                    method: String::new(),
                    data: crate::codec::to_vec(&(word, r)).expect("serializable Raft entry"),
                }
            });
            #[cfg(test)]
            let packets = {
                let delay = self.append_delay_ms.clone();
                packets
                    .map(move |packet| {
                        let ms = delay.load(Ordering::Relaxed);
                        async move {
                            if ms > 0 {
                                tokio::time::sleep(Duration::from_millis(ms)).await;
                            }
                            packet
                        }
                    })
                    .buffered(64)
            };
            self.note_rpc_start();
            let packets = fenced_frames(packets, self.store.clone())
                .inspect(move |_| sent.send_modify(|n| *n += 1));
            // Test only: a lost request is sent (counted) and never arrives, as on a network; the watchdog then ends
            // the call as it would there.
            #[cfg(test)]
            let packets = {
                let lost = self.lost.clone();
                packets.filter(move |_| std::future::ready(!Link::dropped(&lost, 0)))
            };
            let setup = option.soft_ttl().max(Duration::from_secs(3));
            let opened = tokio::time::timeout(setup, client.append(self.request(packets)))
                .await
                .map_err(crate::timed_out)
                .and_then(|r| r.map_err(|s| self.handle_status(s)));
            let response = match opened {
                Ok(response) => {
                    self.retry.lock().unwrap().opened(self.id);
                    response
                }
                Err(e) => {
                    self.retry
                        .lock()
                        .unwrap()
                        .failed(self.id, &e, Instant::now());
                    return Err(unreachable(e));
                }
            };
            let response = self.answer(response).map_err(unreachable)?;
            self.require_current().map_err(unreachable)?;
            let link = &*self;
            let replies = futures_util::stream::try_unfold(
                (response, sent_count, 0),
                move |(mut stream, mut sent_count, received)| async move {
                    // Loops only in tests, past a lost reply.
                    #[cfg_attr(not(test), allow(clippy::never_loop))]
                    let packet = loop {
                        let Some(packet) = next_append_reply(
                            &mut stream,
                            &mut sent_count,
                            received,
                            Duration::from_secs(10),
                        )
                        .await
                        .map_err(|e| {
                            #[cfg(test)]
                            link.append_timeouts.fetch_add(1, Ordering::Relaxed);
                            unreachable(e)
                        })?
                        else {
                            return Ok(None);
                        };
                        // Test only: a lost reply does not come; it is still owed, and the watchdog ends the call.
                        #[cfg(test)]
                        if Self::dropped(&link.lost, 1) {
                            continue;
                        }
                        break packet;
                    };
                    let packet = packet.map_err(|s| unreachable(link.handle_status(s)))?;
                    // Nor is an acknowledgement counted any more.
                    link.require_current().map_err(unreachable)?;
                    link.note_success();
                    let result = if packet.method == "progress" {
                        None
                    } else {
                        let ack: StreamAppendResult<C> =
                            crate::codec::from_slice(&packet.data).map_err(unreachable)?;
                        Some(ack.map_err(Into::into))
                    };
                    Ok(Some((result, (stream, sent_count, received + 1))))
                },
            );
            let replies = replies.filter_map(|reply| std::future::ready(reply.transpose()));
            Ok(Box::pin(replies) as BoxStream<'s, _>)
        })
    }
    async fn vote(
        &mut self,
        r: VoteRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<VoteResponse<C>, RPCError<C>> {
        self.raft("vote", &r).await
    }
    async fn pre_vote(
        &mut self,
        r: VoteRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<VoteResponse<C>, RPCError<C>> {
        self.raft("prevote", &r).await
    }
    async fn transfer_leader(
        &mut self,
        r: TransferLeaderRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.raft("transfer", &r).await
    }
    async fn full_snapshot(
        &mut self,
        v: VoteOf<C>,
        s: SnapshotOf<C, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> std::result::Result<SnapshotResponse<C>, StreamingError<C>> {
        let send = async {
            self.require_current()?;
            let source = s.snapshot.clone();
            let image = tokio::task::spawn_blocking(move || source.file())
                .await
                .map_err(err)??;
            let file = tokio::fs::File::open(&*image.path).await?;
            let total = image.prefix.len() as u64 + file.metadata().await?.len();
            let header = Packet {
                method: "snapshot".into(),
                data: crate::codec::to_vec(&(v, s.meta, total))?,
            };
            use tokio::io::AsyncReadExt;
            let body = std::io::Cursor::new(image.prefix).chain(file);
            // A read error ends the stream short: the receiver will reject it.
            let stream = futures_util::stream::once(async { header }).chain(
                file_chunks(body)
                    .take_while(|r| std::future::ready(r.is_ok()))
                    .map(Result::unwrap),
            );
            let mut client = self.bulk_client()?;
            self.note_rpc_start();
            let reply = client.upload(self.request(stream)).await;
            let reply = self.answer(reply.map_err(|st| self.handle_status(st))?)?;
            self.require_current()?;
            self.note_success();
            drop(s.snapshot);
            crate::codec::from_slice::<SnapshotResponse<C>>(&reply.data)
        };
        tokio::select! {
            r = send => r.map_err(|e| StreamingError::Unreachable(Unreachable::new(&e))),
            c = cancel => Err(StreamingError::Closed(c)),
        }
    }
}

pub(crate) const APPEND_FRAME: usize = 256 << 10;

// Every frame, also the rest of an entry that is on its way in parts: none leaves once this node knows it is an
// older copy (the receiver drops a part-sent entry).
fn fenced_frames(
    packets: impl Stream<Item = Packet>,
    store: Option<crate::synchronized::Store>,
) -> impl Stream<Item = Packet> {
    packets
        .flat_map(append_frames)
        .take_while(move |_| std::future::ready(store.as_ref().is_none_or(|s| !s.stale())))
}
fn append_frames(packet: Packet) -> impl Stream<Item = Packet> {
    futures_util::stream::unfold((packet.data, 0), |(data, offset)| async move {
        if offset == data.len() {
            return None;
        }
        let end = (offset + APPEND_FRAME).min(data.len());
        if offset == 0 && end == data.len() {
            return Some((
                Packet {
                    method: String::new(),
                    data,
                },
                (Vec::new(), 0),
            ));
        }
        let method = if end < data.len() { "part" } else { "" };
        let frame = Packet {
            method: method.into(),
            data: data[offset..end].to_vec(),
        };
        Some((frame, (data, end)))
    })
}

async fn next_append_reply<S: Stream + Unpin>(
    replies: &mut S,
    sent: &mut tokio::sync::watch::Receiver<u64>,
    received: u64,
    timeout: Duration,
) -> Result<Option<S::Item>> {
    loop {
        if *sent.borrow_and_update() > received {
            return tokio::time::timeout(timeout, replies.next())
                .await
                .map_err(|_| crate::timed_out("append reply stalled"));
        }
        tokio::select! {
            packet = replies.next() => return Ok(packet),
            // The input ended (replication stopped): the other node ends its answer once it has read the rest. Bounded
            // as an answer owed, so that the call ends also when it never does (openraft 0.10.2 polls a stopped
            // replication's call until its stream ends).
            changed = sent.changed() => if changed.is_err() {
                return tokio::time::timeout(timeout, replies.next())
                    .await
                    .map_err(|_| crate::timed_out("append reply stalled after the last request"));
            },
        }
    }
}

#[tokio::test]
async fn append_watchdog_allows_idle_and_progress_but_bounds_unanswered_work() {
    let (tx, mut count) = tokio::sync::watch::channel(0);
    let (reply, rx) = tokio::sync::mpsc::channel(1);
    let mut stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let budget = Duration::from_millis(100);
    let sender = tokio::spawn(async move {
        tokio::time::sleep(2 * budget).await;
        tx.send_replace(5);
        for n in 0..4 {
            tokio::time::sleep(budget / 2).await;
            reply.send(n).await.unwrap();
        }
        std::future::pending::<()>().await
    });
    for i in 0..4 {
        assert_eq!(
            next_append_reply(&mut stream, &mut count, i, budget)
                .await
                .unwrap(),
            Some(i)
        );
    }
    assert_eq!(
        next_append_reply(&mut stream, &mut count, 4, budget)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::TimedOut
    );
    sender.abort();
}

#[tokio::test]
async fn append_watchdog_bounds_a_stream_that_never_ends_after_the_last_request() {
    let (tx, mut count) = tokio::sync::watch::channel(0);
    let mut silent = futures_util::stream::pending::<u64>();
    let budget = Duration::from_millis(100);
    tx.send_replace(2);
    drop(tx);
    let waited = tokio::time::timeout(
        20 * budget,
        next_append_reply(&mut silent, &mut count, 2, budget),
    )
    .await;
    let error = waited.expect("the watchdog ends the call").unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
}

/// How long a call waits for a peer that does not answer (appends, offers and missing-row transfers have their own).
pub(crate) const CALL_DEADLINE: Duration = Duration::from_secs(10);

pub(crate) fn file_chunks(
    reader: impl tokio::io::AsyncRead,
) -> impl futures_util::Stream<Item = Result<Packet>> {
    use futures_util::StreamExt;
    tokio_util::io::ReaderStream::with_capacity(reader, 256 * 1024).map(|r| {
        r.map(|bytes| Packet {
            method: String::new(),
            data: bytes.to_vec(),
        })
    })
}

#[test]
fn rpc_status_updates_liveness() {
    let seen = SeenMap::default();
    let link = Link {
        id: 42,
        seen: seen.clone(),
        ..Default::default()
    };
    link.note_success();
    link.handle_status(tonic::Status::invalid_argument("bad args"));
    assert!(seen.lock().unwrap().peers.contains_key(&42));
    link.handle_status(tonic::Status::unavailable("offline"));
    assert!(seen.lock().unwrap().peers.is_empty());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn mesh_tcp_keeps_working_with_or_without_permission_for_bbr() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (dial, accept) = tokio::join!(
        tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let probe = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    let allowed = probe.set_tcp_congestion(b"bbr").is_ok();
    for tcp in [dial.unwrap(), accept.unwrap().0] {
        let sock = socket2::SockRef::from(&tcp);
        // Where possible, start with a non-BBR socket even on a BBR-default host.
        let _ = sock.set_tcp_congestion(b"cubic");
        let before = sock.tcp_congestion().unwrap();
        configure_tcp(&tcp).unwrap();
        let selected = sock.tcp_congestion().unwrap();
        let name = selected.split(|b| *b == 0).next().unwrap();
        if allowed {
            assert_eq!(name, b"bbr");
        } else {
            assert_eq!(selected, before);
        }
        assert!(tcp.nodelay().unwrap());
    }
}

#[tokio::test]
async fn an_older_copy_sends_not_even_the_rest_of_an_entry_on_its_way() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let store = crate::synchronized::Store::init_at(
        path.clone(),
        rusqlite::Connection::open(dir.path().join("meta.db")).unwrap(),
        rusqlite::Connection::open(&path).unwrap(),
    )
    .unwrap();
    let entry = Packet {
        method: String::new(),
        data: vec![7; 3 * APPEND_FRAME],
    };
    let mut frames = Box::pin(fenced_frames(
        futures_util::stream::iter([entry]),
        Some(store.clone()),
    ));
    assert_eq!(frames.next().await.unwrap().method, "part");
    // Another member names a later run of this node: from now on it is an older copy.
    let mut later = tonic::codegen::http::HeaderMap::new();
    later.insert("seen", "abc-99".parse().unwrap());
    store.note(1, &later);
    assert!(store.stale());
    assert!(
        frames.next().await.is_none(),
        "the rest of an entry left a node that knows it is an older copy"
    );
}

// Codex's check (third review): the leader ran the write and sent its reply headers, stamped with its member list;
// then the reply's body is reset (HTTP/2 CANCEL). tonic gives Cancelled, with the headers.
#[tokio::test]
async fn a_reply_whose_body_fails_after_its_headers_has_an_unknown_outcome() {
    use tonic::codegen::{Bytes, http};
    let service = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        let frame = Err::<http_body::Frame<Bytes>, _>(h2::Error::from(h2::Reason::CANCEL));
        let body = http_body_util::StreamBody::new(futures_util::stream::iter([frame]));
        Ok::<_, std::convert::Infallible>(
            http::Response::builder()
                .status(200)
                .header("content-type", "application/grpc")
                .header("roster", "17")
                .body(body)
                .unwrap(),
        )
    });
    let mut client = tonic::client::Grpc::new(service);
    client.ready().await.unwrap();
    let reply: std::result::Result<tonic::Response<()>, _> = client
        .unary(
            tonic::Request::new(()),
            http::uri::PathAndQuery::from_static("/mesh.Mesh/Call"),
            tonic_prost::ProstCodec::new(),
        )
        .await;
    let status = reply.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Cancelled);
    assert!(status.metadata().contains_key("roster"));
    let error = Link::default().once_failure(status);
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a write that ran is said to be safe to send again: {error}"
    );
    // The handler's own refusal keeps its kind.
    let mut refusal = tonic::Status::unavailable("node stopped");
    refusal.metadata_mut().insert(
        ANSWERED,
        tonic::metadata::MetadataValue::from_static("1"),
    );
    assert_eq!(
        Link::default().once_failure(refusal).kind(),
        std::io::ErrorKind::NotConnected
    );
}
