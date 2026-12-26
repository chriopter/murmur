//! The rows of `append.db` in a copy of `stray.db`, made by another process while the node runs.
use super::*;

/// `append.db` as it was when this was opened, for an archive that any version can read: its rows are written into a
/// copy of `stray.db`, where they look as if they had always been there.
///
/// The order matters. Rows go from `append.db` to `stray.db` only, never back. So `read` comes first, then `stray.db`
/// is copied, then `into_copy`: a row that moves in between is in both and counted once. The other way round it would
/// be in neither. Rows deleted in between are in the archive as they were at `read`; rows written after it may be
/// missing.
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// # let (data, copy) = (std::path::Path::new("data"), rusqlite::Connection::open("copy/stray.db").unwrap());
/// let rows = murmur::AppendRows::read(data)?;
/// // Now copy stray.db, and open the copy.
/// let written = rows.into_copy(&copy)?;
/// # Ok(()) }
/// ```
///
/// The rows stay in the file, in a read transaction, and are read one by one: they take no memory. Until this is dropped
/// the WAL of `append.db` cannot begin anew, so do not hold it longer than the copy takes. The archive needs
/// neither `append.db` nor its mark in the data dir (`append_store_holds`).
pub struct AppendRows(Option<Connection>);
impl AppendRows {
    /// The rows `append.db` in `data_dir` has now; none without that file, or if it holds nothing any more. Reads only.
    /// Refused beside a file of 0.7.7 (`yo.db`) that holds rows: the archive would lack them.
    pub fn read(data_dir: &Path) -> Result<Self> {
        refuse_earlier(data_dir)?;
        Ok(Self(reading(&data_dir.join("append.db"))?))
    }
    /// Writes every living row into `copy`, a copy of `stray.db` made since `read`, with its record and addresses, in one
    /// transaction. One whose id the copy has already, living or deleted, is left out. How many were written.
    pub fn into_copy(&self, copy: &Connection) -> Result<u64> {
        let Some(db) = &self.0 else { return Ok(0) };
        let all = |sql: &str| -> Result<Vec<i64>> {
            db.prepare(sql)
                .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
                .map_err(err)
        };
        let segments = all("SELECT n FROM segment ORDER BY n DESC")?;
        // Whatever ended a row, a deletion or a note that it went, has its `seq`.
        let mut ended = Ids::<()>::default();
        for n in &segments {
            ended.extend(
                all(&format!("SELECT seq FROM end_{n}"))?
                    .into_iter()
                    .map(|seq| (seq as u64, ())),
            );
        }
        let places: HashMap<i64, Place> = db
            .prepare("SELECT n,place FROM place")
            .and_then(|mut s| {
                s.query_map([], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?
            .into_iter()
            .map(|(n, place)| Ok((n, serde_json::from_str(&place).map_err(err)?)))
            .collect::<Result<_>>()?;
        let tx = copy.unchecked_transaction().map_err(err)?;
        let mut written = 0;
        // The last segment first: of a row that was just moved between two, that one counts.
        for n in &segments {
            let sql =
                format!("SELECT seq,id,device,place,received_at,written,envelope FROM row_{n}");
            let mut rows = db.prepare(&sql).map_err(err)?;
            let mut rows = rows.query([]).map_err(err)?;
            while let Some(r) = rows.next().map_err(err)? {
                let read = || -> rusqlite::Result<_> {
                    let device: [u8; 16] = r.get(2)?;
                    Ok((
                        r.get::<_, i64>(0)? as u64,
                        r.get::<_, i64>(1)? as u64,
                        device,
                        r.get::<_, i64>(3)?,
                        (r.get::<_, i64>(4)?, r.get::<_, i64>(5)?),
                        r.get_ref(6)?.as_blob()?.to_vec(),
                    ))
                };
                let (seq, id, device, place, (received_at, at), envelope) = read().map_err(err)?;
                if ended.contains_key(&seq) {
                    continue;
                }
                let place = places
                    .get(&place)
                    .ok_or_else(|| err(format!("append.db: no place {place}")))?;
                let row = Waiting {
                    id,
                    device,
                    place: place.clone(),
                    received_at,
                    written: at,
                    envelope,
                };
                written += u64::from(archive(&tx, &row)?);
            }
        }
        tx.commit().map_err(err)?;
        Ok(written)
    }
}
/// The store in this file, in a transaction that reads. None: no such file, or one that ended (`Store::end_for_good`).
pub(super) fn reading(path: &Path) -> Result<Option<Connection>> {
    if !path.exists() {
        return Ok(None);
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(err)?;
    // What the WAL holds is the node's to bring in, not that of whoever closes last.
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .and_then(|_| db.execute_batch("PRAGMA busy_timeout=5000; BEGIN"))
    .map_err(err)?;
    // The first read is what the transaction sees from then on.
    let known: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('segment','mark')",
            [],
            |r| r.get(0),
        )
        .map_err(err)?;
    let void = known < 2
        || db
            .prepare("SELECT 1 FROM mark WHERE name=?")
            .and_then(|mut s| s.exists([VOID]))
            .map_err(err)?;
    Ok((!void).then_some(db))
}
/// The row as `Target::merge` stores it. False: the copy has its id.
fn archive(tx: &Connection, row: &Waiting) -> Result<bool> {
    let r = crate::stray::record(row);
    let id = name(row.id);
    let known = tx
        .prepare_cached(
            "SELECT 1 FROM records WHERE id=?1 UNION ALL SELECT 1 FROM message WHERE id=?2",
        )
        .and_then(|mut s| s.exists([&r.row.id, &id]))
        .map_err(err)?;
    if known {
        return Ok(false);
    }
    tx.prepare_cached(
        "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES(?,?,'',0,NULL,?,NULL,?)",
    )
    .and_then(|mut s| s.execute(params![r.row.id, r.addr, r.written, r.has_nodes]))
    .map_err(err)?;
    let slot = tx.last_insert_rowid();
    for alias in &r.aliases {
        tx.prepare_cached("INSERT INTO aliases(slot,addr) VALUES(?,?)")
            .and_then(|mut s| s.execute(params![slot, alias]))
            .map_err(err)?;
    }
    tx.prepare_cached(
        "INSERT INTO message(id,from_node,to_node,device,received_at,envelope) VALUES(?,?,?,?,?,?)",
    )
    .and_then(|mut s| {
        s.execute(params![
            id,
            row.place.from,
            row.place.to,
            hex(&row.device),
            row.received_at,
            b64(&row.envelope)
        ])
    })
    .map_err(err)?;
    Ok(true)
}
