//! Test only: the mesh tests a second time, their table `mail(id, value)` in `append.db` (`MURM_TEST_APPEND`: `on` for
//! every node, `mixed` for every other one). Its ids are any text: each has a number in this process. A value is the
//! envelope, and a test's connection sees the records, lanes and debts of both stores in the tables of `stray.db`, but
//! cannot write there.
use super::*;
use rusqlite::types::Value;
use std::sync::LazyLock;

static MODE: LazyLock<Option<String>> = LazyLock::new(|| std::env::var("MURM_TEST_APPEND").ok());
type Names = (HashMap<String, u64>, Vec<String>);
static NAMES: LazyLock<Mutex<Names>> = LazyLock::new(Default::default);

pub fn on() -> bool {
    MODE.is_some()
}
/// The state for a node that names none, the same with each start.
pub fn state(cfg: &crate::Config) -> crate::AppendStore {
    let mail = cfg.effective_tables();
    let plain = matches!(
        mail.get(table_name()),
        Some(crate::Table::Stray { schema: None, .. })
    );
    let odd = cfg.node.id.bytes().map(u32::from).sum::<u32>() % 2 == 1;
    match MODE.as_deref() {
        Some("on") if plain => crate::AppendStore::On,
        Some("mixed") if plain && odd => crate::AppendStore::On,
        _ => cfg.append,
    }
}
pub fn number(text: &str) -> u64 {
    let (numbers, names) = &mut *NAMES.lock().unwrap();
    *numbers.entry(text.into()).or_insert_with(|| {
        names.push(text.into());
        names.len() as u64
    })
}
pub fn name(id: u64) -> String {
    NAMES.lock().unwrap().1[id as usize - 1].clone()
}

/// The tables of `stray.db` as `stray` of `db`, with what lies in `append.db`.
pub fn attach_all(db: &Connection, store: &Store, path: &Path) -> Result<()> {
    let own = Connection::open(path).map_err(err)?;
    let tables: Vec<String> = own
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
        .map_err(err)?;
    let aux = Some((store.clone(), path.to_owned()));
    let module = const { &rusqlite::vtab::Module::<Union>::read_only_module() };
    db.create_module("both_stores", module, aux).map_err(err)?;
    db.execute_batch("DETACH stray; ATTACH ':memory:' AS stray")
        .map_err(err)?;
    for t in tables {
        let sql = format!("CREATE VIRTUAL TABLE stray.\"{t}\" USING both_stores(\"{t}\")");
        db.execute_batch(&sql).map_err(err)?;
    }
    Ok(())
}
fn ours(store: &Store, table: &str) -> Result<Vec<Vec<Value>>> {
    let (reader, mut out) = (store.reader()?, Vec::new());
    let int = |n: i64| Value::Integer(n);
    for p in store.placements(0, i64::MAX, usize::MAX) {
        match table {
            "records" => {
                let r = p.record;
                out.push(vec![
                    int(p.slot),
                    Value::Text(r.row.id),
                    Value::Text(r.addr),
                    Value::Text(String::new()),
                    int(0),
                    r.deleted.map_or(Value::Null, int),
                    int(r.written),
                    Value::Null,
                    int(r.has_nodes.into()),
                ]);
            }
            "spread" => {
                let Some(stand) = store.stand(p.slot) else {
                    continue;
                };
                if let Some(lane) = stand.lane {
                    let known = stand.known.map(|k| serde_json::to_string(&k).unwrap());
                    let known = known.map_or(Value::Null, Value::Text);
                    out.push(vec![int(p.slot), known, int(lane.into())]);
                }
            }
            "__murm_home_due" => {
                out.extend(p.due.iter().map(|d| vec![int(*d as i64), int(p.slot)]))
            }
            _ => {}
        }
    }
    if table == table_name() {
        let mut after = 0;
        loop {
            let (rows, _) = reader.batch_page(after, 1000, None)?;
            let Some((last, _)) = rows.last() else { break };
            after = *last;
            let live = rows.into_iter().filter(|(_, r)| r.deleted.is_none());
            out.extend(
                live.map(|(_, r)| {
                    vec![Value::Text(r.id().into()), Value::Text(r.row.value.clone())]
                }),
            );
        }
    }
    Ok(out)
}

#[repr(C)]
struct Union {
    base: ffi::sqlite3_vtab,
    store: Store,
    path: PathBuf,
    table: String,
}
unsafe impl Send for Union {}
unsafe impl VTab for Union {
    type Aux = (Store, PathBuf);
    type Cursor<'a> = UnionCursor<'a>;
    fn connect(
        _: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _: &str,
        _: &str,
        _: &str,
        args: &[&str],
    ) -> rusqlite::Result<(Cow<'static, CStr>, Self)> {
        let (store, path) = aux.unwrap().clone();
        let table = args[0].trim_matches('"').to_owned();
        let db = Connection::open(&path)?;
        let columns: Vec<String> = db
            .prepare(&format!("SELECT * FROM \"{table}\" LIMIT 0"))?
            .column_names()
            .map(|c| format!("\"{c}\""))
            .collect();
        let sql = std::ffi::CString::new(format!("CREATE TABLE x({})", columns.join(","))).unwrap();
        let union = Self {
            base: Default::default(),
            store,
            path,
            table,
        };
        Ok((Cow::Owned(sql), union))
    }
    fn best_index(&self, info: &mut IndexInfo) -> rusqlite::Result<bool> {
        info.set_estimated_cost(1e6);
        Ok(true)
    }
    fn open<'a>(&'a self) -> rusqlite::Result<UnionCursor<'a>> {
        Ok(UnionCursor {
            base: Default::default(),
            table: self,
            rows: Vec::new(),
        })
    }
}
impl rusqlite::vtab::CreateVTab for Union {
    const KIND: rusqlite::vtab::VTabKind = rusqlite::vtab::VTabKind::Default;
}
#[repr(C)]
struct UnionCursor<'a> {
    base: ffi::sqlite3_vtab_cursor,
    table: &'a Union,
    rows: Vec<Vec<Value>>,
}
unsafe impl VTabCursor for UnionCursor<'_> {
    fn filter(&mut self, _: i32, _: Option<&CStr>, _: &Filters<'_>) -> rusqlite::Result<()> {
        let Union {
            store, path, table, ..
        } = self.table;
        // This way round: a row goes from `append.db` to `stray.db` only. One in both shows twice, for a moment.
        self.rows = ours(store, table)
            .map_err(|e| rusqlite::Error::UserFunctionError(e.to_string().into()))?;
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mut s = db.prepare(&format!("SELECT * FROM \"{table}\""))?;
        let n = s.column_count();
        let rows = s.query_map([], |r| (0..n).map(|i| r.get(i)).collect())?;
        self.rows
            .extend(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        self.rows.reverse();
        Ok(())
    }
    fn next(&mut self) -> rusqlite::Result<()> {
        self.rows.pop();
        Ok(())
    }
    fn eof(&self) -> bool {
        self.rows.is_empty()
    }
    fn column(&self, ctx: &mut Context, i: i32) -> rusqlite::Result<()> {
        ctx.set_result(&self.rows.last().unwrap()[i as usize])
    }
    fn rowid(&self) -> rusqlite::Result<i64> {
        Ok(self.rows.len() as i64)
    }
}
