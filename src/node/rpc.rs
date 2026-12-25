use super::*;
use tonic::{Request, Response, Status};

type PacketStream =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = std::result::Result<Packet, Status>> + Send>>;
fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn failed(e: impl std::fmt::Display) -> Status {
    Status::failed_precondition(e.to_string())
}
/// Every answer, refusals included, carries what its receiver must know about this node's members.
#[derive(Clone)]
pub(super) struct Stamped<S> {
    pub store: Store,
    pub service: S,
}
impl<S, B, A> tower::Service<tonic::codegen::http::Request<B>> for Stamped<S>
where
    S: tower::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<A>,
        >,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<S::Response, S::Error>> + Send>>;
    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), S::Error>> {
        self.service.poll_ready(cx)
    }
    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let store = self.store.clone();
        let peer = certified_key(request.extensions()).map(|key| crate::auth::node_id(&key));
        let answer = self.service.call(request);
        Box::pin(async move {
            let mut answer = answer.await?;
            answer.headers_mut().insert(
                crate::mesh::WIRE,
                tonic::codegen::http::HeaderValue::from_static(crate::mesh::WIRE_VERSION),
            );
            if let Ok(peer) = peer {
                store.stamp(peer, answer.headers_mut());
            }
            Ok(answer)
        })
    }
}
// A request of another version (or of Murmur 0.1, which names none) is not read.
fn same_wire<T>(req: &Request<T>) -> std::result::Result<(), Status> {
    if crate::mesh::same_wire(req.metadata()) {
        Ok(())
    } else {
        Err(Status::failed_precondition(crate::mesh::other_wire()))
    }
}
fn peer_key<T>(req: &Request<T>) -> std::result::Result<Vec<u8>, Status> {
    certified_key(req.extensions())
}
fn certified_key(
    extensions: &tonic::codegen::http::Extensions,
) -> std::result::Result<Vec<u8>, Status> {
    use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
    let certs = extensions
        .get::<TlsConnectInfo<TcpConnectInfo>>()
        .and_then(|i| i.peer_certs())
        .ok_or_else(|| Status::unauthenticated("missing certificate"))?;
    crate::auth::public(
        certs
            .first()
            .ok_or_else(|| Status::unauthenticated("missing certificate"))?,
    )
    .map_err(|e| Status::unauthenticated(e.to_string()))
}
/// A Raft message names its author: the leader of an append, a snapshot or a hand-over of the lead, the candidate of a
/// vote. Only that member itself may send it, on a connection of its own key: never another member in its name, so a
/// member cannot pass for a leader the mesh did not elect.
pub(super) fn authored(store: &Store, author: u64, sender: u64) -> Result<()> {
    if author == sender
        || !store.verify.refuses(format_args!(
            "a Raft message in the name of member {} sent by member {}",
            store.member_label(author),
            store.member_label(sender)
        ))
    {
        return Ok(());
    }
    Err(crate::refused(format!(
        "a Raft message of member {author:x} sent by member {sender:x}: only its author sends it"
    )))
}
/// Leaders that take a forwarded write but never answer it; HELD_WRITE once one is held.
#[cfg(test)]
pub(super) static HOLD_WRITE_ANSWERS: std::sync::Mutex<BTreeSet<u64>> =
    std::sync::Mutex::new(BTreeSet::new());
#[cfg(test)]
pub(super) static HELD_WRITE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// Leaders that answer a remove only once it is taken out of here, then break the connection; `true` once held.
#[cfg(test)]
pub(super) static HOLD_REMOVE_ANSWERS: std::sync::Mutex<BTreeMap<u64, bool>> =
    std::sync::Mutex::new(BTreeMap::new());
/// Members that take each handed-over row this many milliseconds late (a slow disk, a far member).
#[cfg(test)]
pub(super) static HANDOFF_DELAY_MS: std::sync::Mutex<BTreeMap<u64, u64>> =
    std::sync::Mutex::new(BTreeMap::new());
/// Members that answer a drain only once taken out of here, then break the connection; HELD_DRAIN once one is held.
#[cfg(test)]
pub(super) static HOLD_DRAIN_ANSWERS: std::sync::Mutex<BTreeSet<u64>> =
    std::sync::Mutex::new(BTreeSet::new());
#[cfg(test)]
pub(super) static HELD_DRAIN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// These nodes do not stop when they learn that they are an older copy: what they refuse until then can be asked.
#[cfg(test)]
pub(super) static STAYS_UP: std::sync::Mutex<BTreeSet<u64>> =
    std::sync::Mutex::new(BTreeSet::new());
/// Snapshots from these senders wait at the receiver until they are taken out again; `true` once one waits.
#[cfg(test)]
pub(super) static HOLD_SNAPSHOTS_FROM: std::sync::Mutex<BTreeMap<u64, bool>> =
    std::sync::Mutex::new(BTreeMap::new());
impl Node {
    // Checked again before a long request takes effect and before it is answered.
    fn still_member(&self, sender: u64) -> std::result::Result<(), Status> {
        if *self.0.stop.borrow() {
            return Err(Status::unavailable("node stopped"));
        }
        if self.0.links.store.stale() {
            return Err(Status::unavailable(super::OLD_COPY));
        }
        if !self.0.links.store.roster().peers.contains_key(&sender) {
            return Err(Status::permission_denied("inactive member"));
        }
        Ok(())
    }
    fn require_member<T>(&self, req: &Request<T>) -> std::result::Result<u64, Status> {
        let key = peer_key(req)?;
        let roster = self.0.links.store.roster();
        if !roster.peers.values().any(|p| p.key == key) {
            return Err(Status::permission_denied("unknown member"));
        }
        if *self.0.stop.borrow() {
            return Err(Status::unavailable("node stopped"));
        }
        let sender = crate::auth::node_id(&key);
        self.0.links.store.note(sender, req.metadata().as_ref());
        if self.0.links.store.stale() {
            return Err(Status::unavailable(super::OLD_COPY));
        }
        Ok(sender)
    }
}
#[tonic::async_trait]
impl Mesh for Node {
    type AppendStream = PacketStream;
    async fn append(
        &self,
        req: Request<tonic::Streaming<Packet>>,
    ) -> std::result::Result<Response<PacketStream>, Status> {
        same_wire(&req)?;
        let sender = self.require_member(&req)?;
        let node = self.clone();
        // Frames arrive in log order. The leader can send the next batch while its
        // predecessor's durable acknowledgement is still crossing the network.
        let replies = futures_util::stream::try_unfold(
            (req.into_inner(), Vec::new()),
            move |(mut input, mut bytes)| {
                let node = node.clone();
                async move {
                    let Some(packet) = input.message().await? else {
                        return if bytes.is_empty() {
                            Ok(None)
                        } else {
                            Err(invalid("truncated append"))
                        };
                    };
                    if *node.0.stop.borrow() {
                        return Err(Status::unavailable("node stopped"));
                    }
                    // An open stream as well: from the moment this node knows it is an older copy, it takes no
                    // entry and acknowledges none.
                    if node.0.links.store.stale() {
                        return Err(Status::unavailable(super::OLD_COPY));
                    }
                    if !node.0.links.store.roster().peers.contains_key(&sender) {
                        return Err(Status::permission_denied("inactive member"));
                    }
                    node.note_inbound_peer(sender);
                    #[cfg(test)]
                    node.append_transfer_delay(sender, packet.data.len()).await;
                    // Framing must not bypass the original gRPC message-size limit.
                    if bytes.len().saturating_add(packet.data.len()) > u32::MAX as usize {
                        return Err(Status::resource_exhausted("append exceeds message limit"));
                    }
                    if packet.method == "part" {
                        bytes.extend_from_slice(&packet.data);
                        return Ok(Some((
                            Packet {
                                method: "progress".into(),
                                data: Vec::new(),
                            },
                            (input, bytes),
                        )));
                    }
                    if !packet.method.is_empty() {
                        return Err(invalid("unknown append frame"));
                    }
                    let data = if bytes.is_empty() {
                        packet.data
                    } else {
                        bytes.extend_from_slice(&packet.data);
                        bytes
                    };
                    let (word, req): (
                        Option<super::detector::Word>,
                        openraft::raft::AppendEntriesRequest<C>,
                    ) = crate::codec::from_slice(&data).map_err(invalid)?;
                    let (term, author) = (req.vote.leader_id.term, req.vote.leader_id.node_id);
                    authored(&node.0.links.store, author, sender).map_err(io_to_status)?;
                    let ack: StreamAppendResult<C> = node
                        .0
                        .raft
                        .append_entries(req)
                        .await
                        .map_err(failed)?
                        .map_err(Into::into);
                    if node.0.links.store.stale() {
                        return Err(Status::unavailable(super::OLD_COPY));
                    }
                    let refused =
                        matches!(ack, Err(openraft::raft::StreamAppendError::HigherVote(_)));
                    if let Some(word) = word
                        && author == sender
                        && !refused
                    {
                        let mut seen = node.0.links.seen.lock().unwrap();
                        seen.hear(term, word, Instant::now());
                    }
                    Ok(Some((
                        Packet {
                            method: String::new(),
                            data: crate::codec::to_vec(&ack).map_err(failed)?,
                        },
                        (input, Vec::new()),
                    )))
                }
            },
        );
        Ok(Response::new(Box::pin(replies)))
    }
    async fn upload(
        &self,
        req: Request<tonic::Streaming<Packet>>,
    ) -> std::result::Result<Response<Packet>, Status> {
        same_wire(&req)?;
        let (sender, member) = match self.require_member(&req) {
            Ok(sender) => (sender, true),
            Err(_) if self.removed_member(&peer_key(&req)?) && !self.0.links.store.stale() => {
                (crate::auth::node_id(&peer_key(&req)?), false)
            }
            Err(e) => return Err(e),
        };
        let key = peer_key(&req)?;
        let mut stream = req.into_inner();
        let header = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing header"))?;
        if member == (header.method == "salvage") {
            return Err(Status::permission_denied("unknown member"));
        }
        if !member {
            self.require_serving()?;
            self.require_may_return(sender).await?;
        }
        if header.method == "handoff" {
            self.0.links.seen.lock().unwrap().leave(sender);
        } else if member {
            self.note_inbound_peer(sender)
        }
        if header.method == "snapshot" {
            let (v, meta, expected): (VoteOf<C>, SnapshotMetaOf<C>, u64) =
                crate::codec::from_slice(&header.data).map_err(invalid)?;
            if !member {
                return Err(Status::permission_denied("unknown member"));
            }
            authored(&self.0.links.store, v.leader_id.node_id, sender).map_err(io_to_status)?;
            use crate::synchronized::SnapshotImage;
            use tokio::io::AsyncWriteExt;
            let (path, mut file) = self.incoming_file().await.map_err(failed)?;
            let mut prefix = Vec::new();
            let mut parsed = false;
            let mut remaining = expected;
            while let Some(chunk) = stream.message().await? {
                remaining = remaining
                    .checked_sub(chunk.data.len() as u64)
                    .ok_or_else(|| invalid("snapshot length exceeded"))?;
                if parsed {
                    file.write_all(&chunk.data).await.map_err(failed)?;
                } else {
                    prefix.extend_from_slice(&chunk.data);
                    if let Some((offset, len)) =
                        SnapshotImage::prefix_len(&prefix).map_err(invalid)?
                    {
                        if expected.checked_sub(offset as u64) != Some(len) {
                            return Err(invalid("invalid snapshot length"));
                        }
                        file.write_all(&prefix[offset..]).await.map_err(failed)?;
                        prefix.truncate(offset);
                        parsed = true;
                    } else if prefix.len() >= 4 << 20 {
                        return Err(invalid("snapshot metadata exceeds RPC limit"));
                    }
                }
            }
            if remaining != 0 || !parsed {
                return Err(invalid("incomplete snapshot"));
            }
            file.flush().await.map_err(failed)?;
            // Report delayed allocation/writeback failures to the sender
            // before passing a supposedly complete image to the Raft worker.
            file.sync_all().await.map_err(failed)?;
            drop(file);
            #[cfg(test)]
            loop {
                let held = HOLD_SNAPSHOTS_FROM
                    .lock()
                    .unwrap()
                    .get_mut(&sender)
                    .map(|h| *h = true);
                if held.is_none() {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
            // The transfer took its time: what held when it began need not hold now.
            self.still_member(sender)?;
            let snapshot = SnapshotImage::received(prefix, path);
            let resp = self
                .0
                .raft
                .install_full_snapshot(v, Snapshot { meta, snapshot })
                .await
                .map_err(failed)?;
            self.still_member(sender)?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&resp).map_err(failed)?,
            }));
        }
        let (mut record, expected): (Record, u64) =
            crate::codec::from_slice(&header.data).map_err(invalid)?;
        if header.method == "merge" && record.deleted.is_none() {
            let id = record.row.id.clone();
            if self
                .with_target(move |t| t.released(&id))
                .await
                .map_err(io_to_status)?
            {
                return Ok(Response::new(Packet {
                    method: String::new(),
                    data: crate::codec::to_vec(&CopyAck::Released).map_err(failed)?,
                }));
            }
        }
        let (tmp, mut out) = self.incoming_file().await.map_err(failed)?;
        use tokio::io::AsyncWriteExt;
        let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        let mut received = 0;
        while let Some(chunk) = stream.message().await? {
            received += chunk.data.len() as u64;
            if received > expected {
                return Err(invalid("file length exceeded"));
            }
            digest.update(&chunk.data);
            out.write_all(&chunk.data).await.map_err(failed)?;
        }
        if received != expected {
            return Err(invalid("incomplete file"));
        }
        out.flush().await.map_err(failed)?;
        // The transfer took its time: a node that stopped or learned it is an older copy meanwhile takes nothing.
        self.require_serving()?;
        record.digest = Some(digest.finish().as_ref().to_vec());
        record.path = Some(tmp.to_path_buf());
        let data = match header.method.as_str() {
            "merge" => crate::codec::to_vec(&self.merge(record).await.map_err(io_to_status)?),
            "first_copy" => {
                crate::codec::to_vec(&self.first_copy(record).await.map_err(io_to_status)?)
            }
            "handoff" => {
                crate::codec::to_vec(&self.handoff_copy(record).await.map_err(io_to_status)?)
            }
            "salvage" => {
                let taken = self
                    .salvage(&key, vec![record])
                    .await
                    .map_err(salvage_status)?;
                crate::codec::to_vec(&taken[0])
            }
            _ => return Err(invalid("unknown upload")),
        }
        .map_err(failed)?;
        self.answer_current(&header.method)?;
        Ok(Response::new(Packet {
            method: String::new(),
            data,
        }))
    }
    type QueryStream = PacketStream;
    async fn query(
        &self,
        req: Request<Packet>,
    ) -> std::result::Result<Response<PacketStream>, Status> {
        same_wire(&req)?;
        let sender = self.require_member(&req)?;
        self.note_inbound_peer(sender);
        let mut query: crate::query::Query =
            crate::codec::from_slice(&req.get_ref().data).map_err(invalid)?;
        query.collected = self.collects(&query.table);
        let readers = self.0.query_readers.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            let packet = |batch: Vec<Row>| {
                Ok(Packet {
                    method: String::new(),
                    data: crate::codec::to_vec(&batch)?,
                })
            };
            let answer = readers.answer(query, packet, |packet| async {
                tx.send(Ok(packet)).await.map_err(err)
            });
            let failure = tokio::select! {
                answer = answer => answer.err(),
                // Nobody waits for it any more: its place, its snapshot and its turn go to the next.
                _ = tx.closed() => None,
            };
            if let Some(e) = failure {
                let _ = tx.send(Err(io_to_status(e))).await;
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
    type ReadFileStream = PacketStream;
    async fn read_file(
        &self,
        req: Request<Packet>,
    ) -> std::result::Result<Response<PacketStream>, Status> {
        same_wire(&req)?;
        let sender = self.require_member(&req)?;
        self.note_inbound_peer(sender);
        let packet = req.into_inner();
        let id: String = crate::codec::from_slice(&packet.data).map_err(invalid)?;
        let file = self
            .with_target(move |t| t.open_file(&id))
            .await
            .map_err(io_to_status)?;
        Ok(Response::new(Box::pin(
            crate::mesh::file_chunks(tokio::fs::File::from_std(file)).map(|r| r.map_err(failed)),
        )))
    }
    // Every error this handler returns says so (`ANSWERED`): only such an error tells the caller what became of its
    // request. A failure on the way (or of the reply's body after its headers) carries no mark.
    async fn call(&self, req: Request<Packet>) -> std::result::Result<Response<Packet>, Status> {
        self.answer_call(req).await.map_err(|mut status| {
            status.metadata_mut().insert(
                crate::mesh::ANSWERED,
                tonic::metadata::MetadataValue::from_static("1"),
            );
            status
        })
    }
}
impl Node {
    async fn answer_call(
        &self,
        req: Request<Packet>,
    ) -> std::result::Result<Response<Packet>, Status> {
        same_wire(&req)?;
        let key = peer_key(&req)?;
        if self.0.links.store.stale() {
            return Err(Status::unavailable(super::OLD_COPY));
        }
        let (headers, _, p) = req.into_parts();
        if p.method == "join" {
            let request: super::JoinRequest = crate::codec::from_slice(&p.data)
                .map_err(|_| Status::invalid_argument("invalid join"))?;
            // The key its certificate showed in the handshake, and no other.
            if request.0.key != key {
                return Err(Status::permission_denied("identity mismatch"));
            }
            self.check_join(&request).map_err(io_to_status)?;
            let peers = self
                .admit_at_leader(request)
                .await
                // Only a refusal is permission denied; every other failure (no majority, a leader change, a busy disk)
                // keeps its kind.
                .map_err(io_to_status)?;
            self.answer_current("join")?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&peers).map_err(failed)?,
            }));
        }
        if matches!(p.method.as_str(), "membership" | "confirm_member") {
            // A node that knows it was removed has no member list to tell anybody.
            if self.0.removed.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(Status::unavailable(super::REMOVED));
            }
            let store = &self.0.links.store;
            let roster = store.roster();
            let id = crate::auth::node_id(&key);
            let member = roster.peers.get(&id).is_some_and(|p| p.key == key);
            if !member && !roster.removed.contains(&key) {
                return Err(Status::permission_denied("unknown member"));
            }
            let data = if p.method == "membership" {
                let state = if member {
                    self.0.links.store.note(id, headers.as_ref());
                    // What it just said may be what makes this node an older copy: then it answers nothing more.
                    if store.stale() {
                        return Err(Status::unavailable(super::OLD_COPY));
                    }
                    self.note_inbound_peer(id);
                    Some(
                        store
                            .admission_async()
                            .await
                            .map_err(|e| Status::unavailable(e.to_string()))?,
                    )
                } else {
                    None
                };
                crate::codec::to_vec(&state)
            } else {
                crate::codec::to_vec(
                    &self
                        .confirm_member(id)
                        .await
                        .map_err(|e| Status::unavailable(e.to_string()))?,
                )
            }
            .map_err(|e| Status::internal(e.to_string()))?;
            self.answer_current(&p.method)?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data,
            }));
        }
        let roster = self.0.links.store.roster();
        // A removed node that hands over learns the members of now: those it may offer its rows to.
        // Only within its return window.
        if p.method == "removal_roster" && self.removed_member(&key) {
            self.require_serving()?;
            self.require_may_return(crate::auth::node_id(&key)).await?;
            // The members' addresses and keys and the list's version: nothing that could pass for a member list.
            let roster = self.0.links.store.roster();
            let state: (u64, Vec<crate::Peer>) =
                (roster.version(), roster.peers.values().cloned().collect());
            self.require_serving()?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&state).map_err(failed)?,
            }));
        }
        if p.method == "salvage" && self.removed_member(&key) {
            self.require_serving()?;
            self.require_may_return(crate::auth::node_id(&key)).await?;
            let records: Vec<Record> = crate::codec::from_slice(&p.data).map_err(invalid)?;
            let taken = self.salvage(&key, records).await.map_err(salvage_status)?;
            self.answer_current("salvage")?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&taken).map_err(failed)?,
            }));
        }
        if !roster.peers.values().any(|p| p.key == key) {
            return Err(Status::permission_denied("unknown member"));
        }
        let sender = crate::auth::node_id(&key);
        self.0.links.store.note(sender, headers.as_ref());
        if self.0.links.store.stale() {
            return Err(Status::unavailable(super::OLD_COPY));
        }
        if p.method == "handoff" {
            self.0.links.seen.lock().unwrap().leave(sender);
        } else if p.method != "leaving" {
            self.note_inbound_peer(sender);
        }
        let data = self.dispatch(&p, sender).await.map_err(io_to_status)?;
        self.answer_current(&p.method)?;
        Ok(Response::new(Packet {
            method: String::new(),
            data,
        }))
    }
}
impl Node {
    // Model the transfer time of a large frame on a window-limited WAN link.
    #[cfg(test)]
    async fn append_transfer_delay(&self, sender: u64, bytes: usize) {
        let ms = self
            .0
            .links
            .get(sender)
            .unwrap()
            .append_delay_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        let windows = bytes / (64 * 1024);
        if ms > 0 && windows > 0 {
            sleep(Duration::from_millis(ms * windows as u64)).await;
        }
    }
    // A removed node may hand over what it holds; its copies count from here on like first copies of this node.
    fn removed_member(&self, key: &Vec<u8>) -> bool {
        let roster = self.0.links.store.roster();
        roster.removed.contains(key) && !roster.peers.values().any(|p| p.key == *key)
    }
    // Only the leader admits. A member asked by a joiner (one the authorization names, which need not lead) sends the
    // signed join on to the leader, which checks it again, with the operator keys it pins, against its member list.
    async fn admit_at_leader(
        &self,
        request: super::JoinRequest,
    ) -> Result<(crate::synchronized::Roster, u64)> {
        match self.leader() {
            Some(leader) if leader == self.id() => {
                let (token, grant) = self.check_join(&request)?;
                self.admit(request.0, token, grant).await
            }
            Some(leader) => {
                self.0
                    .links
                    .get(leader)?
                    // Sent on: a lost answer is an unknown outcome, not a refusal of this node.
                    .call_once("admit", &request)
                    .await
            }
            None => Err(super::retry_write("leader election in progress")),
        }
    }
    // Checked again after the work, before the answer leaves: what this node learned meanwhile (another member named a
    // later run of it) can make it an older copy, which answers nothing more. Work that may have written to the log
    // has an unknown outcome then; anything else may be asked again elsewhere.
    fn answer_current(&self, method: &str) -> std::result::Result<(), Status> {
        if !self.0.links.store.stale() {
            return Ok(());
        }
        Err(
            if matches!(
                method,
                "write" | "remove" | "retire" | "join" | "admit" | "grant"
            ) {
                Status::deadline_exceeded(format!(
                    "{}; the outcome is unknown, it may be committed",
                    super::OLD_COPY
                ))
            } else {
                Status::unavailable(super::OLD_COPY)
            },
        )
    }
    // What `require_member` checks of this node, for a sender that is no member.
    fn require_serving(&self) -> std::result::Result<(), Status> {
        if *self.0.stop.borrow() {
            return Err(Status::unavailable("node stopped"));
        }
        if self.0.links.store.stale() {
            return Err(Status::unavailable(super::OLD_COPY));
        }
        Ok(())
    }
    async fn require_may_return(&self, id: u64) -> std::result::Result<(), Status> {
        if self.return_open(id).await.map_err(io_to_status)? {
            Ok(())
        } else {
            Err(salvage_status(super::too_late()))
        }
    }
    // Whether this node may take custody of what `from` hands over, now: checked where custody is taken, after a
    // file has arrived, and not only when the request began.
    async fn may_take_from(&self, from: &Vec<u8>) -> Result<()> {
        if *self.0.stop.borrow() {
            return Err(not_connected("node stopped"));
        }
        if self.0.links.store.stale() {
            return Err(not_connected(super::OLD_COPY));
        }
        if !self.removed_member(from) {
            return Err(err("not a removed member"));
        }
        if !self.return_open(crate::auth::node_id(from)).await? {
            return Err(super::too_late());
        }
        Ok(())
    }
    pub(super) async fn salvage(
        &self,
        from: &Vec<u8>,
        records: Vec<Record>,
    ) -> Result<Vec<Salvaged>> {
        if records.len() > PARITY_PAGE {
            return Err(err("too many records to take over"));
        }
        self.may_take_from(from).await?;
        // A row deleted since its holders last saw this copy must not come back through it, however late it
        // arrives: what its current holders say decides, before it is taken in.
        let verdicts = self.deleted_at_holders(&records).await;
        // Asking took time: the removal may be too long ago by now, or this node an older copy.
        self.may_take_from(from).await?;
        // Released here on purpose, a busy or failing disk, a node handing off: nothing is saved here, and
        // another member may take it.
        let taken = join_all(
            records
                .into_iter()
                .zip(verdicts)
                .map(|(r, verdict)| async move {
                    match verdict {
                        Holders::NotDeleted => self
                            .handoff_copy(r)
                            .await
                            .unwrap_or_else(|e| Salvaged::Elsewhere(e.to_string())),
                        // The delete stands at its holders: nothing to take in.
                        Holders::Deleted => Salvaged::Taken,
                        Holders::Unknown(e) => Salvaged::Elsewhere(e),
                    }
                }),
        )
        .await;
        // A node that stopped or learned it is an older copy meanwhile may not pass these on: they go elsewhere.
        if *self.0.stop.borrow() {
            return Err(not_connected("node stopped"));
        }
        if self.0.links.store.stale() {
            return Err(not_connected(super::OLD_COPY));
        }
        Ok(taken)
    }
    /// For each live record: whether this node or one of the other current holders of its row holds a tombstone
    /// for it. A holder out of reach, or that does not answer within `HOLDER_ASK`, leaves only the rows it holds
    /// unknown: well within the removed node's own deadline for the whole request, so the other rows are taken in
    /// and answered. Tombstones handed over are judged by `first_copy` itself.
    async fn deleted_at_holders(&self, records: &[Record]) -> Vec<Holders> {
        let live = self.live_members();
        let mut verdicts: Vec<Holders> = records.iter().map(|_| Holders::NotDeleted).collect();
        let mut asked = BTreeMap::<u64, Vec<usize>>::new();
        let mut here = Vec::new();
        for (i, r) in records.iter().enumerate() {
            if r.deleted.is_some() {
                continue;
            }
            here.push(r.row.id.clone());
            for holder in self.ideal_holders(r) {
                if holder == self.id() {
                    continue;
                }
                if live.contains(&holder) {
                    asked.entry(holder).or_default().push(i);
                } else if !matches!(verdicts[i], Holders::Unknown(_)) {
                    verdicts[i] = Holders::Unknown(format!(
                        "holder {holder} is out of reach: whether the row was deleted is unknown"
                    ));
                }
            }
        }
        // Tombstones here: one read of all ids, beside the holders' answers and within the same time.
        let local = async {
            timeout(HOLDER_ASK, self.deleted_ids(here))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default()
        };
        let asks = join_all(asked.into_iter().map(|(holder, indices)| async move {
            let mut deleted = BTreeSet::new();
            for chunk in indices.chunks(crate::query::PAGE_LIMIT as usize) {
                let ids: Vec<String> = chunk.iter().map(|&i| records[i].row.id.clone()).collect();
                let reply: Result<Vec<String>> = timeout(HOLDER_ASK, async {
                    self.0.links.get(holder)?.call("deleted_ids", &ids).await
                })
                .await
                .unwrap_or_else(|_| Err(timed_out("no answer in time")));
                match reply {
                    Ok(ids) => deleted.extend(ids),
                    Err(e) => {
                        return (
                            indices,
                            Err(format!(
                                "cannot ask holder {holder} whether the row was deleted: {e}"
                            )),
                        );
                    }
                }
            }
            (indices, Ok(deleted))
        }));
        let (local, replies) = tokio::join!(local, asks);
        let local: BTreeSet<String> = local.into_iter().collect();
        for (i, r) in records.iter().enumerate() {
            if r.deleted.is_none() && local.contains(&r.row.id) {
                verdicts[i] = Holders::Deleted;
            }
        }
        for (indices, reply) in replies {
            for i in indices {
                let verdict = match &reply {
                    Ok(deleted) if deleted.contains(&records[i].row.id) => Holders::Deleted,
                    Ok(_) => continue,
                    Err(e) => Holders::Unknown(e.clone()),
                };
                // A tombstone anywhere decides; unknown only where none was found.
                if !matches!(verdicts[i], Holders::Deleted) {
                    verdicts[i] = verdict;
                }
            }
        }
        verdicts
    }
    pub(super) async fn confirm_member(&self, id: u64) -> Result<bool> {
        self.0
            .raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(not_connected)?;
        Ok(self.0.links.store.roster().peers.contains_key(&id))
    }
    async fn dispatch(&self, p: &Packet, sender: u64) -> Result<Vec<u8>> {
        if *self.0.stop.borrow() {
            return Err(not_connected("node stopped"));
        }
        macro_rules! arg {
            () => {
                crate::codec::from_slice(&p.data)?
            };
        }
        macro_rules! reply {
            ($e:expr) => {
                crate::codec::to_vec(&$e)
            };
        }
        let raft = &self.0.raft;
        match p.method.as_str() {
            "retire" => {
                self.require_majority_without(sender, false, true).await?;
                let _guard = self.0.membership_lock.lock().await;
                self.require_majority_without(sender, false, false).await?;
                reply!(self.retire_member(sender).await?)
            }
            "drain_left" => {
                let state = self.drain_left(arg!()).await?;
                // Done; then the connection breaks before the answer leaves, while the test holds it.
                #[cfg(test)]
                if state.0.is_none() && HOLD_DRAIN_ANSWERS.lock().unwrap().contains(&self.id()) {
                    HELD_DRAIN.store(true, std::sync::atomic::Ordering::SeqCst);
                    while HOLD_DRAIN_ANSWERS.lock().unwrap().contains(&self.id()) {
                        sleep(Duration::from_millis(20)).await;
                    }
                    panic!("the test breaks the connection here");
                }
                reply!(state)
            }
            "drain" => {
                self.wait_for_retirement(arg!()).await?;
                self.handoff().await?;
                // Done; then the connection breaks before the answer leaves, while the test holds it.
                #[cfg(test)]
                if HOLD_DRAIN_ANSWERS.lock().unwrap().contains(&self.id()) {
                    HELD_DRAIN.store(true, std::sync::atomic::Ordering::SeqCst);
                    while HOLD_DRAIN_ANSWERS.lock().unwrap().contains(&self.id()) {
                        sleep(Duration::from_millis(20)).await;
                    }
                    panic!("the test breaks the connection here");
                }
                reply!(())
            }
            "leaving" => {
                self.0.links.seen.lock().unwrap().leave(sender);
                reply!(())
            }
            "ping" => reply!(()),
            // Only the leader names a read point; a follower asked sends the caller on.
            "read_index" => {
                if self.leader() != Some(self.id()) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "forward to leader: not the leader",
                    ));
                }
                reply!(self.read_index_for_member().await?)
            }
            "staying" => reply!(self.staying()),
            "probe" => reply!(self.witness(arg!()).await?),
            "append" => {
                let request: openraft::raft::AppendEntriesRequest<C> = arg!();
                authored(&self.0.links.store, request.vote.leader_id.node_id, sender)?;
                let r: StreamAppendResult<C> = raft
                    .append_entries(request)
                    .await
                    .map_err(err)?
                    .map_err(Into::into);
                reply!(r)
            }
            "vote" | "prevote" => {
                let request: openraft::raft::VoteRequest<C> = arg!();
                authored(&self.0.links.store, request.vote.leader_id.node_id, sender)?;
                match p.method.as_str() {
                    "vote" => reply!(raft.vote(request).await.map_err(err)?),
                    _ => reply!(raft.pre_vote(request).await.map_err(err)?),
                }
            }
            "transfer" => {
                let request: openraft::raft::TransferLeaderRequest<C> = arg!();
                authored(
                    &self.0.links.store,
                    request.from_leader().leader_id.node_id,
                    sender,
                )?;
                reply!(raft.handle_transfer_leader(request).await.map_err(err)?)
            }
            // A join a member received and sends on: checked again here, admitted only by the leader.
            "admit" => {
                let request: super::JoinRequest = arg!();
                if self.leader() != Some(self.id()) {
                    return Err(super::retry_write("forward to leader: not the leader"));
                }
                let (token, grant) = self.check_join(&request)?;
                reply!(self.admit(request.0, token, grant).await?)
            }
            // A grant for a member (role, markers) a member received and sends on: checked again here, written only by
            // the leader.
            "grant" => {
                let authorization: crate::auth::Authorization = arg!();
                reply!(self.change_grant(&authorization).await?)
            }
            "first_copy" => reply!(self.first_copy(arg!()).await?),
            "handoff" => reply!(self.handoff_copy(arg!()).await?),
            "write" => {
                let written = self.write_sql(arg!()).await?;
                // Taken; held while the test holds it, then the connection breaks before the answer leaves.
                #[cfg(test)]
                if HOLD_WRITE_ANSWERS.lock().unwrap().contains(&self.id()) {
                    HELD_WRITE.store(true, std::sync::atomic::Ordering::SeqCst);
                    while HOLD_WRITE_ANSWERS.lock().unwrap().contains(&self.id()) {
                        sleep(Duration::from_millis(20)).await;
                    }
                    panic!("the test breaks the connection here");
                }
                reply!(written)
            }
            "copy_status" => {
                let (id, deleted): (String, Option<i64>) = arg!();
                reply!(
                    self.with_target(move |t| t.copy_status(&id, deleted))
                        .await?
                )
            }
            "remove" => {
                let target: super::RemoveTarget = arg!();
                let removed = self.remove_member(&target).await?;
                #[cfg(test)]
                if let Some(held) = HOLD_REMOVE_ANSWERS.lock().unwrap().get_mut(&self.id()) {
                    *held = true;
                }
                #[cfg(test)]
                if HOLD_REMOVE_ANSWERS.lock().unwrap().contains_key(&self.id()) {
                    while HOLD_REMOVE_ANSWERS.lock().unwrap().contains_key(&self.id()) {
                        sleep(Duration::from_millis(20)).await;
                    }
                    panic!("the test breaks the connection here");
                }
                reply!(removed)
            }
            "offer" => {
                let keys: Vec<(String, Option<i64>)> = arg!();
                if keys.len() > PARITY_PAGE {
                    return Err(err("too many repair offers"));
                }

                // Disjoint pages can fetch concurrently, including on a single WAN link.
                // An overlapping offer retries after the first has stored its rows.
                let guard = RepairOffer::claim(&self.0.repair_offers, &keys);
                let claimed = guard.ids.clone();
                // Read beside the writer: hundreds of lookups on a cold disk would hold up every write.
                let node = self.clone();
                let (mut acks, missing) = tokio::task::spawn_blocking(move || {
                    let t = node.0.repair_reader.lock().unwrap();
                    let mut acks = Vec::new();
                    let mut missing = Vec::new();
                    for (id, deleted) in keys {
                        let ack = t.copy_status(&id, deleted)?;
                        if ack.is_none() && claimed.contains(&id) {
                            missing.push((acks.len(), (id, deleted)));
                        }
                        acks.push(ack);
                    }
                    Ok::<_, std::io::Error>((acks, missing))
                })
                .await
                .map_err(err)??;
                if !missing.is_empty() {
                    let (indices, missing): (Vec<_>, Vec<_>) = missing.into_iter().unzip();
                    // The fetch response carries the missing payloads. Acknowledge
                    // the offer only after the receiver has committed them locally.
                    let rows: Vec<Record> = self
                        .0
                        .links
                        .get(sender)?
                        .call("send_missing", &missing)
                        .await?;
                    if rows.len() != missing.len()
                        || rows
                            .iter()
                            .zip(&missing)
                            .any(|(r, (id, deleted))| r.row.id != *id || r.deleted < *deleted)
                    {
                        return Err(err("incomplete repair"));
                    }
                    for (index, ack) in indices.into_iter().zip(self.merge_batch(rows).await?) {
                        acks[index] = ack.ok();
                    }
                }
                reply!(acks)
            }
            "send_missing" => {
                let ids: Vec<(String, Option<i64>)> = arg!();
                if ids.len() > PARITY_PAGE {
                    return Err(err("too many repair requests"));
                }
                let node = self.clone();
                let rows = tokio::task::spawn_blocking(move || {
                    node.0.repair_reader.lock().unwrap().missing_records(&ids)
                })
                .await
                .map_err(err)??;
                self.0
                    .copy_count
                    .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);
                reply!(rows)
            }
            "merge_batch" => {
                let replies: Vec<_> = self
                    .merge_batch(arg!())
                    .await?
                    .into_iter()
                    .map(|ack| ack.map_err(|e| e.to_string()))
                    .collect();
                reply!(replies)
            }
            "merge" => reply!(self.merge(arg!()).await?),
            "stray_node_addresses" => {
                let id: String = arg!();
                reply!(self.with_target(move |t| t.node_addresses(&id)).await?)
            }
            "deleted_ids" => {
                let ids: Vec<String> = arg!();
                reply!(self.deleted_ids(ids).await?)
            }
            "lookup" => {
                let id: String = arg!();
                // A delete at another member asks this too: not behind queries, and not in this node's own line.
                let target = self.0.target.clone();
                let read = move || target.lock().unwrap().lookup(&id);
                reply!(self.0.lookups.run(read).await?)
            }
            _ => Err(err("unknown method")),
        }
    }
}

// A failure of taking in a removed node's rows, as the removed node sees it: the end of its return window typed.
fn salvage_status(e: std::io::Error) -> Status {
    if super::is_too_late(&e) {
        let mut status = failed(super::TOO_LATE);
        status.metadata_mut().insert(
            crate::mesh::REFUSAL,
            tonic::metadata::MetadataValue::from_static("too-late"),
        );
        status
    } else {
        io_to_status(e)
    }
}
// How long a member taking in a removed node's rows waits for one holder's answer: well below the 10 s the
// removed node waits for the whole request.
const HOLDER_ASK: Duration = Duration::from_secs(3);
// What the current holders of a salvaged row say of it.
enum Holders {
    NotDeleted,
    Deleted,
    Unknown(String),
}

struct RepairOffer<'a> {
    active: &'a Mutex<BTreeSet<String>>,
    ids: BTreeSet<String>,
}
impl<'a> RepairOffer<'a> {
    fn claim(active: &'a Mutex<BTreeSet<String>>, keys: &[(String, Option<i64>)]) -> Self {
        let mut guard = active.lock().unwrap();
        let ids = keys
            .iter()
            .filter(|(id, _)| guard.insert(id.clone()))
            .map(|(id, _)| id.clone())
            .collect();
        Self { active, ids }
    }
}
impl Drop for RepairOffer<'_> {
    fn drop(&mut self) {
        let mut guard = self.active.lock().unwrap();
        for id in &self.ids {
            guard.remove(id);
        }
    }
}

#[test]
fn overlapping_repair_claim_leaves_disjoint_ids_available() {
    let active = Mutex::default();
    let first = RepairOffer::claim(&active, &[("a".into(), None)]);
    let second = RepairOffer::claim(&active, &[("a".into(), None), ("b".into(), None)]);
    assert_eq!(second.ids, BTreeSet::from(["b".into()]));
    drop(first);
    assert_eq!(*active.lock().unwrap(), BTreeSet::from(["b".into()]));
}
