// The replication envelope uses Row.value. Only the legacy id/value schema
// stores it verbatim. Declared application columns are ordinary SQLite values.
use crate::{Result, Value, err};
use rusqlite::{Connection, OptionalExtension};
pub(crate) fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
pub(crate) fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[derive(Clone, Copy)]
pub(crate) enum InsertMode<'a> {
    Ordinary,
    // The transaction has checked that records and released are both empty.
    New(i64),
    Checked { written: i64, qualified: &'a str },
}
use InsertMode::{Checked, New, Ordinary};

pub(crate) struct Columns {
    partial: Option<Vec<String>>,
    values: Vec<Value>,
}

#[derive(Clone)]
pub(crate) struct Relation {
    pub table: String,
    pub tomb: String,
    pub names: Vec<String>,
    pub compact: bool,
    pub compact_inserts: bool,
    /// Deleted rows are taken out of this table together, so long after the first (`Config::collect_deletes`).
    pub collected: Option<std::time::Duration>,
    point_sql: String,
    value_sql: String,
    tomb_value_sql: String,
    fields: Vec<String>,
    insert_sql: String,
    compact_sql: String,
    new_sql: String,
}

impl Relation {
    pub fn load(db: &Connection, table: &str) -> Result<Self> {
        let name = ident(table);
        let stmt = db
            .prepare_cached(&format!("SELECT * FROM {name} LIMIT 0"))
            .map_err(err)?;
        let names: Vec<String> = stmt.column_names().map(String::from).collect();
        if !names.iter().any(|s| s == "id") {
            return Err(err("stray table requires an id column"));
        }
        let mut fields: Vec<_> = names.iter().filter(|c| *c != "id").cloned().collect();
        fields.sort_unstable();
        let mut relation = Self {
            compact: false,
            compact_inserts: false,
            collected: None,
            point_sql: String::new(),
            value_sql: String::new(),
            tomb_value_sql: String::new(),
            insert_sql: String::new(),
            compact_sql: String::new(),
            new_sql: String::new(),
            fields,
            table: name,
            tomb: ident(&format!("__murm_deleted_{table}")),
            names,
        };
        let payload = relation.payload();
        relation.value_sql = format!("SELECT {payload} FROM {} WHERE id=?", relation.table);
        relation.tomb_value_sql = format!("SELECT {payload} FROM {} WHERE id=?", relation.tomb);
        relation.insert_sql =
            relation.insert_statement(&relation.table, &relation.fields, Ordinary);
        Ok(relation)
    }
    pub fn init(db: &Connection, table: &str, schema: Option<&str>) -> Result<Self> {
        if let Some(sql) = schema {
            db.execute_batch(sql).map_err(err)?;
        } else {
            db.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {}(id TEXT PRIMARY KEY,value TEXT NOT NULL)",
                ident(table)
            ))
            .map_err(err)?;
        }
        let r = Self::load(db, table)?;
        let columns = Self::column_definitions(db, table)?;
        db.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {}({columns})", r.tomb))
            .map_err(err)?;
        Ok(r)
    }
    pub fn configure_storage(
        &mut self,
        db: &Connection,
        table: &str,
        no_parity: bool,
        collected: Option<std::time::Duration>,
    ) -> Result<()> {
        // Keep user-visible columns and INSERT ... VALUES arity intact. A rowid
        // table with a text key can carry its write timestamp in the SQLite rowid.
        let (ty, coll, ..) = db.column_metadata(None, table, "id").map_err(err)?;
        let binary_text = ty.is_some_and(|t| t.to_bytes().eq_ignore_ascii_case(b"TEXT"))
            && coll.is_some_and(|c| c.to_bytes().eq_ignore_ascii_case(b"BINARY"));
        let eligible = binary_text && !self.names.iter().any(|c| c.eq_ignore_ascii_case("_rowid_"))
            && db.prepare_cached("SELECT wr=0 AND type='table' FROM pragma_table_list WHERE schema='main' AND name=? COLLATE NOCASE").map_err(err)?
                .query_row([table], |r| r.get::<_, bool>(0)).map_err(err)?;
        // An old application may have chosen negative rowids itself. Only
        // claim the range on a database where no existing row uses it.
        self.compact = eligible
            && db
                .prepare_cached("SELECT 1 FROM __murm_rowid_tables WHERE name=?")
                .map_err(err)?
                .exists([table])
                .map_err(err)?;
        if eligible && no_parity && !self.compact {
            let used = db
                .prepare_cached(&format!(
                    "SELECT 1 FROM {} WHERE _rowid_ < ? LIMIT 1",
                    self.table
                ))
                .map_err(err)?
                .exists([i64::MIN / 2])
                .map_err(err)?;
            if !used {
                db.prepare_cached("INSERT INTO __murm_rowid_tables(name) VALUES(?)")
                    .map_err(err)?
                    .execute([table])
                    .map_err(err)?;
                self.compact = true;
            }
        }
        self.compact_inserts = self.compact && no_parity;
        // A committed deletion removes the application row in the same
        // transaction. Binary text keys have exactly the API's ID semantics.
        // Other affinities/collations also need to match the original wire ID.
        if collected.is_some() && !binary_text {
            return Err(err(format!(
                "deletes of {table} cannot be collected: its id is not plain TEXT"
            )));
        }
        self.collected = collected;
        self.point_sql = if collected.is_some() {
            format!(
                "SELECT {} FROM {} WHERE id=?1 AND {}",
                self.payload(),
                self.table,
                self.live(table)
            )
        } else if binary_text {
            self.value_sql.clone()
        } else {
            format!(
                "SELECT {} FROM {} WHERE id=?1 AND EXISTS(
                SELECT 1 FROM records WHERE id={}||char(0)||?1 AND deleted IS NULL)",
                self.payload(),
                self.table,
                literal(table)
            )
        };
        if self.compact {
            self.compact_sql = self.insert_statement(
                &self.table,
                &self.fields,
                Checked {
                    written: 0,
                    qualified: "",
                },
            );
            self.new_sql = self.insert_statement(&self.table, &self.fields, New(0));
        }
        Ok(())
    }
    /// SQL: no delete holds for this row of the table; it does not only wait to be taken out (`collected`).
    pub fn live(&self, table: &str) -> String {
        format!(
            "NOT EXISTS(SELECT 1 FROM records WHERE records.id={}||char(0)||{}.id AND records.deleted IS NOT NULL)",
            literal(table),
            self.table
        )
    }
    /// At start: takes out what a node that ended before `Target::collect` left, whatever this one is set to. Read by
    /// the rows of the table, usually far fewer than a day's tombstones. And the triggers for the way back to a version
    /// without `collect`: started right after a crash of this one, it would read such a row as live, and a delete of
    /// it there would find its tombstone and leave the row. With them the row goes with that delete, and at the latest
    /// with its tombstone, after which nothing would say any more that it is deleted.
    pub fn take_out_deleted(&self, db: &Connection, table: &str) -> Result<()> {
        db.execute(
            &format!("DELETE FROM {} WHERE NOT {}", self.table, self.live(table)),
            [],
        )
        .map_err(err)?;
        // Text functions stop at the NUL between table and id: as bytes.
        let prefix: String = table.bytes().map(|b| format!("{b:02x}")).collect();
        for (name, event) in [
            (
                "again",
                "UPDATE OF deleted ON records WHEN NEW.deleted > OLD.deleted",
            ),
            ("expired", "DELETE ON records WHEN OLD.deleted IS NOT NULL"),
        ] {
            let trigger = ident(&format!("__murm_collected_{name}_{table}"));
            let sql = if self.collected.is_some() {
                format!(
                    "CREATE TRIGGER IF NOT EXISTS {trigger} AFTER {event}
                     AND substr(CAST(OLD.id AS BLOB),1,{}) = x'{prefix}00'
                     BEGIN DELETE FROM {} WHERE id=CAST(substr(CAST(OLD.id AS BLOB),{}) AS TEXT); END",
                    table.len() + 1,
                    self.table,
                    table.len() + 2
                )
            } else {
                format!("DROP TRIGGER IF EXISTS {trigger}")
            };
            db.execute_batch(&sql).map_err(err)?;
        }
        Ok(())
    }
    // Preserve application indexes on tomb columns, including tables no longer configured.
    pub fn scrub_legacy_tombs(db: &Connection) -> Result<()> {
        let mut tables = db.prepare_cached("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB '__murm_deleted_*'").map_err(err)?;
        let names = tables
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?;
        for name in names {
            let table = ident(&name.map_err(err)?);
            let set = db
                .prepare_cached(&format!("SELECT * FROM {table} LIMIT 0"))
                .map_err(err)?
                .column_names()
                .filter(|&c| c != "id")
                .map(|c| format!("{}=NULL", ident(c)))
                .collect::<Vec<_>>()
                .join(",");
            if !set.is_empty() {
                db.execute(&format!("UPDATE {table} SET {set}"), [])
                    .map_err(err)?;
            }
        }
        Ok(())
    }
    /// Empties every tomb table: their rows are not kept any more (a deletion lives in records.deleted).
    pub fn empty_tombs(db: &Connection) -> Result<()> {
        let names = db
            .prepare_cached("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB '__murm_deleted_*'")
            .map_err(err)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for name in names {
            db.execute(&format!("DELETE FROM {}", ident(&name)), [])
                .map_err(err)?;
        }
        Ok(())
    }
    // Preserve affinity, defaults and collation when matching tombstones or
    // merging pages. Only id is unique across independent holders.
    pub fn column_definitions(db: &Connection, table: &str) -> Result<String> {
        let mut stmt = db
            .prepare_cached("SELECT name,type,dflt_value,pk FROM pragma_table_info(?) ORDER BY cid")
            .map_err(err)?;
        let mut rows = stmt.query([table]).map_err(err)?;
        let mut columns = Vec::new();
        let mut has_key = false;
        while let Some(row) = rows.next().map_err(err)? {
            let name: String = row.get(0).map_err(err)?;
            let ty: String = row.get(1).map_err(err)?;
            let default: Option<String> = row.get(2).map_err(err)?;
            let pk: i64 = row.get(3).map_err(err)?;
            let (_, collation, _, _, _) = db
                .column_metadata(None, table, name.as_str())
                .map_err(err)?;
            let coll = collation
                .map(|s| ident(&s.to_string_lossy()))
                .unwrap_or_else(|| "BINARY".into());
            let key = if name == "id" {
                has_key = pk == 1;
                " PRIMARY KEY"
            } else if pk != 0 {
                return Err(err("stray table requires id as its sole primary key"));
            } else {
                ""
            };
            let default = default
                .map(|d| format!(" DEFAULT ({d})"))
                .unwrap_or_default();
            columns.push(format!(
                "{} {} COLLATE {coll}{default}{key}",
                ident(&name),
                ident(&ty)
            ));
        }
        if !has_key {
            return Err(err("stray table requires id as its primary key"));
        }
        Ok(columns.join(","))
    }

    fn raw(&self) -> bool {
        self.names.len() == 2 && self.names.iter().any(|c| c == "value")
    }
    pub fn payload(&self) -> String {
        if self.raw() {
            return ident("value");
        }
        let pairs = self
            .names
            .iter()
            .filter(|c| *c != "id")
            .map(|c| format!("{},{}", literal(c), ident(c)))
            .collect::<Vec<_>>()
            .join(",");
        format!("json_object({pairs})")
    }
    pub fn point(&self, db: &Connection, id: &str) -> Result<Option<String>> {
        db.prepare_cached(&self.point_sql)
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .optional()
            .map_err(err)
    }
    pub fn value(&self, db: &Connection, id: &str, deleted: bool) -> Result<String> {
        let sql = if deleted {
            &self.tomb_value_sql
        } else {
            &self.value_sql
        };
        db.prepare_cached(sql)
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .map_err(err)
    }
    pub fn matches(&self, db: &Connection, id: &str, payload: &str) -> Result<bool> {
        let stored = self.value(db, id, false)?;
        if stored == payload {
            return Ok(true);
        }
        if self.raw() {
            return Ok(false);
        }
        // Normalize an API retry through the same SQLite affinities and defaults.
        self.insert(db, id, payload, true)?;
        let equal = self.value(db, id, true)? == stored;
        self.remove(db, id, true)?;
        Ok(equal)
    }
    pub fn insert(&self, db: &Connection, id: &str, payload: &str, deleted: bool) -> Result<()> {
        self.insert_row(db, id, payload, deleted, Ordinary)
            .map(|_| ())
    }
    fn insert_statement(&self, table: &str, fields: &[String], mode: InsertMode) -> String {
        let mut columns = vec![ident("id")];
        columns.extend(fields.iter().map(|f| ident(f)));
        let mut values = (1..=columns.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>();
        if let Checked { .. } = mode {
            let stamp = columns.len() + 1;
            let key = stamp + 1;
            columns.push("_rowid_".into());
            values.push(format!("?{stamp}"));
            return format!(
                "INSERT INTO {table}({}) SELECT {} WHERE
                NOT EXISTS(SELECT 1 FROM records WHERE id=?{key})
                AND NOT EXISTS(SELECT 1 FROM __murm_released WHERE id=?{key})
                ON CONFLICT(id) DO NOTHING",
                columns.join(","),
                values.join(",")
            );
        }
        if let New(_) = mode {
            values.push(format!("?{}", columns.len() + 1));
            columns.push("_rowid_".into());
            // A retry needs to roll back its BEFORE triggers before going
            // through the normal immutable-ID comparison.
            return format!(
                "INSERT INTO {table}({}) VALUES({}) ON CONFLICT(id) DO NOTHING",
                columns.join(","),
                values.join(",")
            );
        }
        format!(
            "INSERT INTO {table}({}) VALUES({})",
            columns.join(","),
            values.join(",")
        )
    }

    pub fn decode(&self, payload: &str) -> Result<Columns> {
        let mut partial = None;
        let mut values = Vec::with_capacity(self.fields.len());
        if self.raw() {
            values.push(Value::Text(payload.into()));
        } else {
            let fields: serde_json::Map<String, serde_json::Value> = if payload.is_empty() {
                Default::default()
            } else {
                serde_json::from_str(payload).map_err(err)?
            };
            if !fields.keys().eq(&self.fields) {
                let mut names = Vec::with_capacity(fields.len());
                for name in fields.keys() {
                    if self.fields.binary_search(name).is_err() {
                        return Err(err(format!("unexpected stray column {name}")));
                    }
                    names.push(name.clone());
                }
                partial = Some(names);
            }
            for value in fields.into_values() {
                values.push(match value {
                    serde_json::Value::Null => Value::Null,
                    serde_json::Value::Bool(b) => Value::Integer(b.into()),
                    serde_json::Value::Number(n) => n
                        .as_i64()
                        .map(Value::Integer)
                        .unwrap_or_else(|| Value::Real(n.as_f64().unwrap())),
                    serde_json::Value::String(s) => Value::Text(s),
                    _ => return Err(err("expected a scalar stray column")),
                });
            }
        }
        Ok(Columns { partial, values })
    }

    pub fn insert_row(
        &self,
        db: &Connection,
        id: &str,
        payload: &str,
        deleted: bool,
        mode: InsertMode,
    ) -> Result<usize> {
        self.insert_columns(db, id, &self.decode(payload)?, deleted, mode)
    }
    pub fn insert_columns(
        &self,
        db: &Connection,
        id: &str,
        columns: &Columns,
        deleted: bool,
        mode: InsertMode,
    ) -> Result<usize> {
        let table = if deleted { &self.tomb } else { &self.table };
        let partial = &columns.partial;
        let dynamic;
        let sql = if deleted || partial.is_some() {
            dynamic = self.insert_statement(table, partial.as_ref().unwrap_or(&self.fields), mode);
            &dynamic
        } else {
            match mode {
                Ordinary => &self.insert_sql,
                Checked { .. } => &self.compact_sql,
                New(_) => &self.new_sql,
            }
        };
        let mut stmt = db.prepare_cached(sql).map_err(err)?;
        stmt.raw_bind_parameter(1, id).map_err(err)?;
        for (i, value) in columns.values.iter().enumerate() {
            stmt.raw_bind_parameter(i + 2, value).map_err(err)?;
        }
        let next = columns.values.len() + 2;
        match mode {
            New(rowid) => stmt.raw_bind_parameter(next, rowid).map_err(err)?,
            Checked { written, qualified } => {
                stmt.raw_bind_parameter(next, i64::MIN + written)
                    .map_err(err)?;
                stmt.raw_bind_parameter(next + 1, qualified).map_err(err)?;
            }
            Ordinary => (),
        }
        stmt.raw_execute().map_err(err)
    }
    pub fn remove(&self, db: &Connection, id: &str, deleted: bool) -> Result<()> {
        let table = if deleted { &self.tomb } else { &self.table };
        db.prepare_cached(&format!("DELETE FROM {table} WHERE id=?"))
            .map_err(err)?
            .execute([id])
            .map_err(err)?;
        Ok(())
    }
    pub fn columns(&self, db: &Connection, id: &str) -> Result<Vec<(String, Value)>> {
        db.prepare_cached(&format!("SELECT * FROM {} WHERE id=?", self.table))
            .map_err(err)?
            .query_row([id], |r| {
                self.names
                    .iter()
                    .enumerate()
                    .map(|(i, k)| Ok((k.clone(), r.get(i)?)))
                    .collect()
            })
            .map_err(err)
    }
}
