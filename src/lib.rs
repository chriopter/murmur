//! Full-mesh SQLite nodes. See the README for durability and placement semantics.
#[doc(hidden)]
pub mod append;
mod auth;
mod checkpoint;
mod codec;
mod config;
mod events;
mod files;
mod limit;
mod relation;
pub use events::{RowEvent, RowEventKind, RowEvents};
pub use files::without_access_times;
mod marks;
mod mesh;
mod node;
mod query;
pub mod stray;
mod synchronized;
mod value;
pub use append::{AppendRows, AppendState};
pub use auth::{
    Authorization, Contact, Grant, OperatorKey, from_hex, key_id_hex, new_node_key,
    new_operator_key, node_key_id,
};
pub use config::{
    AppendStore, ClusterConfig, Config, NodeConfig, Parity, Peer, Role, SchemaSource, Table,
    TableDefault, check_markers,
};
pub use mesh::WIRE_VERSION;
pub use node::{
    HANDOFF_ON_STOP, Member, Node, SERVING_BEHIND, STALE_AFTER, SeatMap, Serving, StrayQueryResult,
    SyncProgress, TableReport,
};
pub use rusqlite::types::Value;
pub use stray::Row;
pub use value::WriteResult;
pub type Result<T> = std::io::Result<T>;
/// Whether the file `restored-from-backup` in this data dir is the mark of `Config::append_store`, not that of a real
/// backup: rows lie in `append.db`, and only a version that knows it may start here.
/// Also that of 0.7.7, whose file (`yo.db`) the start then refuses with what to do. False without the file.
pub fn append_store_holds(dir: &std::path::Path) -> bool {
    append::holds(dir)
}
/// Refuses (`PermissionDenied`) a data dir whose rows lie in the file of 0.7.7 (`yo.db`), which this version does not
/// read. `Node::start` and `Node::join` begin with it; an application that writes to the data dir before them asks
/// first.
pub fn check_append_store(dir: &std::path::Path) -> Result<()> {
    append::refuse_earlier(dir)
}
pub(crate) fn err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
/// Refused for good: trying again with the same data dir, key and token cannot succeed.
pub(crate) fn refused(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::PermissionDenied, e.to_string())
}
pub(crate) fn not_connected(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::NotConnected, e.to_string())
}
pub(crate) fn timed_out(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, e.to_string())
}
pub(crate) fn not_found(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::NotFound, e.to_string())
}
pub(crate) fn is_transport_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::BrokenPipe
    )
}
#[test]
fn a_broken_connection_is_a_transport_error_and_a_refusal_is_not() {
    let broken = std::io::Error::other("error reading a body from connection");
    let broken = tonic::Status::from_error(Box::new(broken));
    assert_eq!(broken.code(), tonic::Code::Unknown);
    assert!(is_transport_error(&status_err(broken)));
    for answered in [
        tonic::Status::unknown("its own error"),
        tonic::Status::internal("its own error"),
    ] {
        assert!(!is_transport_error(&status_err(answered)));
    }
}
pub(crate) fn status_err(status: tonic::Status) -> std::io::Error {
    use std::io::ErrorKind;
    use tonic::Code;
    let kind = match status.code() {
        Code::NotFound => ErrorKind::NotFound,
        Code::DeadlineExceeded => ErrorKind::TimedOut,
        Code::Unavailable | Code::Cancelled => ErrorKind::NotConnected,
        Code::Aborted => ErrorKind::WouldBlock,
        Code::ResourceExhausted => ErrorKind::ResourceBusy,
        Code::PermissionDenied => ErrorKind::PermissionDenied,
        // Made here from the connection, not received from the other node (which sends no source): the connection
        // broke while the call was out (a body that could not be read, a stream reset), as when the other node
        // dies. Its outcome is unknown, and the node does not answer: a transport error.
        Code::Unknown | Code::Internal if std::error::Error::source(&status).is_some() => {
            ErrorKind::TimedOut
        }
        _ => ErrorKind::Other,
    };
    std::io::Error::new(kind, status.to_string())
}
pub(crate) fn io_to_status(e: std::io::Error) -> tonic::Status {
    match e.kind() {
        std::io::ErrorKind::WouldBlock => tonic::Status::aborted(e.to_string()),
        std::io::ErrorKind::ResourceBusy => tonic::Status::resource_exhausted(e.to_string()),
        std::io::ErrorKind::NotFound => tonic::Status::not_found(e.to_string()),
        std::io::ErrorKind::TimedOut => tonic::Status::deadline_exceeded(e.to_string()),
        std::io::ErrorKind::PermissionDenied => tonic::Status::permission_denied(e.to_string()),
        std::io::ErrorKind::NotConnected
        | std::io::ErrorKind::ConnectionRefused
        | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::BrokenPipe => tonic::Status::unavailable(e.to_string()),
        _ => tonic::Status::failed_precondition(e.to_string()),
    }
}

/// Where a node of a test listens: an address of the loopback net that is this node's alone. A test that stops a node
/// and starts it again needs its port back, and on 127.0.0.1 the kernel may have given it to anyone in between: another
/// test, or any program that opened a connection.
#[cfg(test)]
pub(crate) fn test_listen() -> std::net::SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Relaxed);
    let process = 1 + (std::process::id() % 254) as u8;
    let ip = std::net::Ipv4Addr::new(127, process, (n / 254) as u8, 1 + (n % 254) as u8);
    (ip, 0).into()
}
