use crate::{Result, err};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Peer {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub name: String,
    pub addr: SocketAddr,
    pub key: Vec<u8>,
    /// Whether it may hold a vote, as the operator authorized it (`Grant::role`); a later authorization changes it.
    #[serde(default)]
    pub role: Role,
    /// Labels the operator signed for it (`Grant::markers`), for the application to read; Murmur keeps them only.
    #[serde(default)]
    pub markers: Vec<String>,
}
/// Markers: at most 16, each 1 to 32 of `a-z`, `0-9` and `-`, sorted, none twice; `murmur authorize` sorts them.
pub fn check_markers(markers: &[String]) -> Result<()> {
    let label = |m: &String| {
        (1..=32).contains(&m.len())
            && m.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    if markers.len() > 16 || !markers.iter().all(label) || !markers.windows(2).all(|w| w[0] < w[1])
    {
        return Err(crate::refused(
            "markers are at most 16 labels of 1 to 32 characters a-z, 0-9 and -, sorted, none twice",
        ));
    }
    Ok(())
}
/// A member record as Murmur 0.1 (58fccc4) wrote it into the log: no role, no markers. Read from a data dir of that
/// version (a whole mesh switched to this one in place); never written.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Peer01 {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub name: String,
    pub addr: SocketAddr,
    pub key: Vec<u8>,
}
impl From<Peer01> for Peer {
    fn from(p: Peer01) -> Self {
        Self {
            zone: p.zone,
            id: p.id,
            name: p.name,
            addr: p.addr,
            key: p.key,
            role: Role::Auto,
            markers: Vec::new(),
        }
    }
}
impl Peer {
    /// The record as Murmur 0.1 encoded it, for a role and markers that version could have meant: `auto`, none.
    pub(crate) fn as_01(&self) -> Option<Peer01> {
        (self.role == Role::Auto && self.markers.is_empty()).then(|| Peer01 {
            zone: self.zone.clone(),
            id: self.id,
            name: self.name.clone(),
            addr: self.addr,
            key: self.key.clone(),
        })
    }
}
/// Whether a member may become a voter. The operator sets it in the authorization (`Grant::role`), so a node cannot
/// give itself a vote; the member record carries it, and a later authorization for the same key changes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// A voter when a seat is free (`cluster.voters` of the leader), as every member was before roles.
    #[default]
    Auto,
    /// Takes a free seat before any `auto` member. It does not push a voter out: seats are never taken away from a
    /// member that holds one, down or not.
    Voter,
    /// Never a voter: it follows the log, serves reads and sends writes on to the leader, and no majority waits for
    /// it. It is not given a free seat, not when a voter is removed or leaves, and not among the first members.
    Learner,
}
impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Voter => "voter",
            Self::Learner => "learner",
        })
    }
}
impl std::str::FromStr for Role {
    type Err = std::io::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "auto" => Ok(Self::Auto),
            "voter" => Ok(Self::Voter),
            "learner" => Ok(Self::Learner),
            _ => Err(err(format!("a role is auto, voter or learner, not {s:?}"))),
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    #[serde(default)]
    pub zone: String,
    pub id: String,
    pub listen: SocketAddr,
    pub data_dir: PathBuf,
    pub key: PathBuf,
    /// How many queries over stray rows work on this node's databases at once: its own and those it answers for
    /// other members are counted apart, each up to this number. More wait, without a thread. Not set: twice the
    /// cores the process may use (a CPU quota counts), at least 8. At most 128. Writes and Raft have no part in it.
    #[serde(default)]
    pub queries: Option<std::num::NonZeroU8>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// The name of this mesh; a join authorization names it, and is valid for it only.
    pub mesh: String,
    /// SHA-256 of each operator public key (hex) whose join authorizations this node trusts
    /// (`murmur operator-key public`). Changed by editing the config and restarting the node.
    #[serde(default)]
    pub operator_keys: Vec<String>,
    /// How many failures the mesh is set up for, as one number N (default 3 when `voters` is not set either):
    /// `voters` = N, and every stray table without `parity` keeps copies on ⌊(N-1)/2⌋+1 members in as many zones,
    /// so that its rows survive what the voters survive. `voters` and a table's `parity` stay as overrides; one
    /// that survives less than N promises is refused.
    #[serde(default)]
    pub redundancy: Option<usize>,
    /// The voter seats. Not set (0): `redundancy`'s. An override: at least `redundancy` when both are set.
    #[serde(default)]
    pub voters: usize,
    pub seeds: Vec<String>,
    #[serde(default = "default_repair_grace")]
    pub repair_grace_secs: u32,
    /// What a node does when a member's word does not check (Trust): `warn` (the default) logs one line and counts it
    /// (`Node::verify_warnings`), and takes the word as before; `enforce` refuses it. Changed by editing the config
    /// and restarting the node.
    #[serde(default)]
    pub verify: Verify,
}
/// `ClusterConfig::verify`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verify {
    #[default]
    Warn,
    Enforce,
}
fn default_repair_grace() -> u32 {
    60
}
/// Where a stray table's schema comes from (`Config::schema_source`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaSource {
    /// Registered by the application (`Config::stray_schema`).
    Application,
    /// The config's `schema` (deprecated).
    Config,
    /// None: the table is `id, value`.
    None,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Parity {
    pub nodes: Option<std::num::NonZeroUsize>,
    pub zones: Option<std::num::NonZeroUsize>,
    pub share: Option<f64>,
}
impl Parity {
    pub fn required_copies(&self, members: usize, preferences: usize) -> usize {
        let minimum = self.nodes.map_or(preferences.max(1), |n| n.get());
        minimum.max((self.share.unwrap_or_default() * members as f64).ceil() as usize)
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Table {
    Local {},
    Synced {},
    Stray {
        parity: Option<Parity>,
        /// Deprecated: register the schema from the application instead (`Config::stray_schema`). Idempotent CREATE
        /// TABLE / CREATE INDEX / CREATE TRIGGER statements executed locally at startup; an id TEXT PRIMARY KEY and
        /// scalar application columns. A schema the application registers for the table replaces this one.
        schema: Option<String>,
    },
}
/// What a table that `[tables]` does not list is: `[tables] default = "synced"` or `"local"`. Not set: as before
/// (a table not listed is no stray table; synced and local are where the application writes it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableDefault {
    Synced,
    Local,
}
/// Where the rows of a stray table lie on this node (`Config::append_store`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AppendStore {
    /// In `stray.db`, as those of every other table.
    #[default]
    Off,
    /// New rows go to `append.db`; those in `stray.db` stay there until they end.
    On,
    /// New rows go to `stray.db`, and those in `append.db` go back there, a few at a time.
    Back,
}
/// The longest `Config::collect_deletes`: what a delete leaves lying stays a matter of seconds.
const MOST_COLLECTED: std::time::Duration = std::time::Duration::from_secs(60);
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "RawConfig")]
pub struct Config {
    pub node: NodeConfig,
    pub cluster: ClusterConfig,
    pub tables: BTreeMap<String, Table>,
    /// `[tables] default`: what the tables not listed are.
    pub table_default: Option<TableDefault>,
    /// Stray schemas the application registered (`stray_schema`), by table.
    registered: BTreeMap<String, String>,
    /// How long deleted rows of a stray table are collected (`collect_deletes`), by table.
    pub(crate) collected: BTreeMap<String, std::time::Duration>,
    /// The state of the one table that may lie in `append.db` (`append_store`).
    pub(crate) append: AppendStore,
    /// Test only: the full repair sweep this often instead of hourly.
    #[cfg(test)]
    pub(crate) full_repair_every: Option<std::time::Duration>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    node: NodeConfig,
    cluster: ClusterConfig,
    #[serde(default)]
    tables: BTreeMap<String, toml::Value>,
}
impl TryFrom<RawConfig> for Config {
    type Error = std::io::Error;
    // `[tables]`: `default = "synced"` (or "local") and one entry per table, as a section (`[tables.x]`) or inline
    // (`x = { type = "stray" }`). A table named `default` is still a table: only a string there is the default.
    fn try_from(raw: RawConfig) -> Result<Self> {
        let (tables, table_default) = parse_tables(raw.tables)?;
        Ok(Self {
            node: raw.node,
            cluster: raw.cluster,
            tables,
            table_default,
            registered: BTreeMap::new(),
            collected: BTreeMap::new(),
            append: AppendStore::Off,
            #[cfg(test)]
            full_repair_every: None,
        })
    }
}
type Tables = (BTreeMap<String, Table>, Option<TableDefault>);
fn parse_tables(raw: BTreeMap<String, toml::Value>) -> Result<Tables> {
    {
        let mut tables = BTreeMap::new();
        let mut table_default = None;
        for (name, value) in raw {
            if name == "default"
                && let toml::Value::String(kind) = &value
            {
                table_default = Some(match kind.as_str() {
                    "synced" => TableDefault::Synced,
                    "local" => TableDefault::Local,
                    _ => {
                        return Err(err(format!(
                            "tables.default is \"synced\" or \"local\", not {kind:?}: a stray table is listed with its \
                             own entry"
                        )));
                    }
                });
                continue;
            }
            let table = Table::deserialize(value).map_err(|e: toml::de::Error| {
                for (old, new) in [("min_nodes", "nodes"), ("min_zones", "zones")] {
                    if e.message().starts_with(&format!("unknown field `{old}`")) {
                        return err(format!(
                            "tables.{name}: {e}\nrename parity.{old} to parity.{new}"
                        ));
                    }
                }
                err(format!("tables.{name}: {}", e.message()))
            })?;
            tables.insert(name, table);
        }
        Ok((tables, table_default))
    }
}
/// The application's part of a config (`Config::from_parts`): its tables, and the redundancy it recommends. Nothing
/// of a node or a mesh.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppPart {
    #[serde(default)]
    redundancy: Option<usize>,
    #[serde(default)]
    tables: BTreeMap<String, toml::Value>,
}
/// An operator's entry for one of the application's tables (`Config::from_parts`): its parity; a type only as the
/// application's (a node's config of before lists every table).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Override {
    #[serde(rename = "type")]
    kind: Option<String>,
    parity: Option<Parity>,
    schema: Option<String>,
}
fn kind_name(t: &Table) -> &'static str {
    match t {
        Table::Synced {} => "synced",
        Table::Stray { .. } => "stray",
        Table::Local {} => "local",
    }
}
impl Config {
    /// A config from two parts: the application's tables (`app`: `[tables]`, `default` and the exceptions, and the
    /// `redundancy` it recommends), which ship with it, and the operator's node and mesh (`node`: `[node]`,
    /// `[cluster]`, and in `[tables]` only the parity of the application's stray tables, `name = { parity = { ... }
    /// }`). The operator's `redundancy` or `voters` win over the application's redundancy. Refused: an entry for a
    /// table the application does not list as stray that sets parity (or a schema), one that gives a table another
    /// type than the application's, and another `default`. An entry that names a table with the type it has is
    /// taken as it is (a node's config of before lists every table).
    pub fn from_parts(app: &str, node: &str) -> Result<Self> {
        let app: AppPart =
            toml::from_str(app).map_err(|e| err(format!("the application's tables: {e}")))?;
        let (mut tables, table_default) = parse_tables(app.tables)?;
        let raw: RawConfig = toml::from_str(node).map_err(err)?;
        let mut cluster = raw.cluster;
        if cluster.redundancy.is_none() && cluster.voters == 0 {
            cluster.redundancy = app.redundancy;
        }
        // What an override of one field starts from where the application gives no parity: the one redundancy
        // derives (as `resolve` would), so that a node count set keeps the zones.
        let derived = (cluster.voters == 0
            || cluster.redundancy.is_some()
            || table_default.is_some())
        .then(|| {
            let n = cluster.redundancy.unwrap_or(if cluster.voters == 0 {
                3
            } else {
                cluster.voters
            });
            Self::copies(n.max(1))
        });
        for (name, value) in raw.tables {
            if name == "default"
                && let toml::Value::String(kind) = &value
            {
                let app_default = table_default.map(|d| match d {
                    TableDefault::Synced => "synced",
                    TableDefault::Local => "local",
                });
                if app_default != Some(kind.as_str()) {
                    return Err(err(format!(
                        "tables.default = {kind:?}: what a table not listed is, is the application's ({})",
                        app_default.unwrap_or("not set")
                    )));
                }
                continue;
            }
            let o = Override::deserialize(value)
                .map_err(|e: toml::de::Error| err(format!("tables.{name}: {}", e.message())))?;
            let current = tables
                .get(&name)
                .map(kind_name)
                .or(table_default.map(|d| match d {
                    TableDefault::Synced => "synced",
                    TableDefault::Local => "local",
                }));
            if let Some(kind) = &o.kind
                && Some(kind.as_str()) != current
            {
                return Err(err(format!(
                    "tables.{name} = {{ type = {kind:?} }}: {}; a table's type is the application's",
                    match current {
                        Some(c) => format!("the application's is {c}"),
                        None => "the application has no such table".into(),
                    }
                )));
            }
            if o.parity.is_none() && o.schema.is_none() {
                continue;
            }
            let Some(Table::Stray { parity, schema }) = tables.get_mut(&name) else {
                return Err(err(format!(
                    "tables.{name}: parity is set for the application's stray tables only, and {name} is {}",
                    match current {
                        Some(c) => format!("{c} there"),
                        None => "not one of its tables".into(),
                    }
                )));
            };
            if let Some(p) = o.parity {
                let base = parity.get_or_insert(Parity {
                    nodes: derived,
                    zones: derived,
                    share: None,
                });
                base.nodes = p.nodes.or(base.nodes);
                base.zones = p.zones.or(base.zones);
                base.share = p.share.or(base.share);
            }
            if o.schema.is_some() {
                *schema = o.schema;
            }
        }
        let mut cfg = Self {
            node: raw.node,
            cluster,
            tables,
            table_default,
            registered: BTreeMap::new(),
            collected: BTreeMap::new(),
            append: AppendStore::Off,
            #[cfg(test)]
            full_repair_every: None,
        };
        cfg.resolve()?;
        Ok(cfg)
    }
    pub fn from_toml(input: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(input).map_err(|e: toml::de::Error| {
            for (old, new) in [("min_nodes", "nodes"), ("min_zones", "zones")] {
                if e.message().contains(&format!("unknown field `{old}`"))
                    && !e.message().contains("\nrename")
                {
                    return err(format!("{e}\nrename parity.{old} to parity.{new}"));
                }
            }
            err(e)
        })?;
        let mut cfg = cfg;
        cfg.resolve()?;
        Ok(cfg)
    }
    /// The schema of the stray table `table`, from the application (as it creates its synced tables): idempotent
    /// CREATE TABLE / CREATE INDEX / CREATE TRIGGER statements, run on this node's stray database at start, before
    /// any copy arrives. Call it before `Node::start` / `Node::join`. The table stays declared in the config
    /// (`type = "stray"` and its parity): the config says what a table is, the application what it looks like.
    /// Every node holds copies, so every node's application registers the same schema; a node without it keeps the
    /// table as `id, value` (the default of a stray table without a schema). Replaces the table's `schema` in the
    /// config, which is deprecated.
    pub fn stray_schema(&mut self, table: &str, sql: impl Into<String>) -> Result<()> {
        if !matches!(self.tables.get(table), Some(Table::Stray { .. })) {
            return Err(err(format!(
                "{table} is not a stray table here: declare it in the config ([tables] {table} = {{ type = \"stray\" }}) \
                 and register only its schema"
            )));
        }
        self.registered.insert(table.to_owned(), sql.into());
        Ok(())
    }
    /// Rows of the stray table `table` that a delete removes leave its SQL table together, up to `wait` after the
    /// first of them, in one commit: each page of the table and its indexes is written once for all of them, not once
    /// per delete. The first few within `wait` still go in the commit of their delete: for one here and there a second
    /// commit costs more than it saves. Zero, or never called: all do. Call it before `Node::start` /
    /// `Node::join`; a node's own choice, the others need not know it.
    ///
    /// A delete counts from its own commit either way (its tombstone; every read of Murmur). Until the row is out it
    /// still lies in the table, payload included, so SQL of the application on `stray.<table>` has to leave it out:
    /// `NOT EXISTS (SELECT 1 FROM stray.records r WHERE r.id = '<table>' || char(0) || <table>.id AND r.deleted IS
    /// NOT NULL)`. A trigger on DELETE of the table fires when it is taken out. The table's id is `TEXT` with the
    /// usual collation. A node that ended without it takes these rows out at its next start.
    pub fn collect_deletes(&mut self, table: &str, wait: std::time::Duration) -> Result<()> {
        if !matches!(self.tables.get(table), Some(Table::Stray { .. })) {
            return Err(err(format!("{table} is not a stray table here")));
        }
        if wait > MOST_COLLECTED {
            return Err(err(format!(
                "deletes are collected for at most {} s",
                MOST_COLLECTED.as_secs()
            )));
        }
        if wait.is_zero() {
            self.collected.remove(table);
        } else {
            self.collected.insert(table.to_owned(), wait);
        }
        Ok(())
    }
    /// Where new rows of the stray table `table` lie on this node: in `stray.db` (`Off`, the default) or in
    /// `append.db`, a store that only appends (`On`), and with `Back` the way from there to `stray.db` again. Only for
    /// `message`, with the columns `id, from_node, to_node, device, received_at, envelope`; a row that does not have
    /// them as that store keeps them (a decimal id, a device of 32 hex digits, an envelope in base64) lies in
    /// `stray.db` as before. A node's own choice, the others need not know it. Call it before `Node::start` /
    /// `Node::join`.
    ///
    /// `On` counts from a start on; back while the node runs is `Node::append_store_back`. `Back` without `append.db`
    /// is the same as `Off` and creates nothing. Murmur does not keep the choice: set it before each start.
    ///
    /// While `append.db` holds rows, the data dir has the file `restored-from-backup`, as a restored backup has
    /// it: an application that refuses that one does not start there with a version that lacks `append.db`, and lets this
    /// one through (`append_store_holds`). SQL of the application reads the table as `message`, without `stray.` before it.
    pub fn append_store(&mut self, table: &str, state: AppendStore) -> Result<()> {
        if !matches!(self.tables.get(table), Some(Table::Stray { .. })) {
            return Err(err(format!("{table} is not a stray table here")));
        }
        if table != crate::append::TABLE_NAME {
            return Err(err(format!(
                "only {} can lie in append.db, not {table}",
                crate::append::TABLE_NAME
            )));
        }
        self.append = state;
        Ok(())
    }
    /// Where the schema of a stray table comes from: the application's (`stray_schema`), the config's (deprecated),
    /// or none (`id, value`).
    pub fn schema_source(&self, table: &str) -> Option<SchemaSource> {
        match self.tables.get(table) {
            Some(Table::Stray { schema, .. }) => Some(if self.registered.contains_key(table) {
                SchemaSource::Application
            } else if schema.is_some() {
                SchemaSource::Config
            } else {
                SchemaSource::None
            }),
            _ => None,
        }
    }
    /// The stray tables as a node opens them: the application's schema where it registered one. Says (in the log)
    /// where a schema in the config is still used, and where the application's replaces a different one.
    pub(crate) fn effective_tables(&self) -> BTreeMap<String, Table> {
        let mut tables = self.tables.clone();
        for (name, table) in &mut tables {
            let Table::Stray { schema, .. } = table else {
                continue;
            };
            let words = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
            match (self.registered.get(name), schema.as_deref()) {
                (Some(app), Some(old)) if words(app) != words(old) => tracing::warn!(
                    table = %name,
                    "tables.{name}.schema in the config differs from the schema the application registers: the \
                     application's is used; remove the config's"
                ),
                (None, Some(_)) => tracing::warn!(
                    table = %name,
                    "tables.{name}.schema in the config is deprecated: the application registers it \
                     (Config::stray_schema)"
                ),
                _ => {}
            }
            if let Some(app) = self.registered.get(name) {
                *schema = Some(app.clone());
            }
        }
        tables
    }
    /// The settings `redundancy` derives (`voters`, the parity of stray tables without one), checked against the
    /// overrides; then `validate`. Without `redundancy`, a config that sets `voters` reads as before.
    pub(crate) fn resolve(&mut self) -> Result<()> {
        if self
            .node
            .queries
            .is_some_and(|n| usize::from(n.get()) > crate::limit::MOST)
        {
            return Err(err(format!(
                "node.queries is at most {}",
                crate::limit::MOST
            )));
        }
        let c = &mut self.cluster;
        if c.redundancy == Some(0) {
            return Err(err("cluster.redundancy is at least 1"));
        }
        // Redundancy promised (set, or the default without voters): parity below it is refused.
        let derived = c.voters == 0 || c.redundancy.is_some();
        // A config that lists only its exceptions (`[tables] default`) is of this version: its stray tables without
        // parity always take the derived one (from `voters` when `redundancy` is not set), never every node by
        // accident. Without `default`, `voters` alone reads as before.
        let fill = derived || self.table_default.is_some();
        let n = c
            .redundancy
            .unwrap_or(if c.voters == 0 { 3 } else { c.voters });
        if c.voters == 0 {
            c.voters = n;
        } else if let Some(r) = c.redundancy
            && c.voters < r
        {
            return Err(err(format!(
                "cluster.voters = {} survives fewer failures than cluster.redundancy = {r} promises: set voters to at \
                 least {r}, or leave it out",
                c.voters
            )));
        }
        if fill {
            let copies = Self::copies(n);
            for (name, table) in &mut self.tables {
                if let Table::Stray { parity, .. } = table {
                    match parity {
                        None => {
                            *parity = Some(Parity {
                                nodes: Some(copies),
                                zones: Some(copies),
                                share: None,
                            })
                        }
                        Some(p)
                            if derived
                                && (p.nodes.is_some_and(|x| x < copies)
                                    || p.zones.is_some_and(|z| z < copies)) =>
                        {
                            return Err(err(format!(
                                "tables.{name}.parity keeps fewer copies or zones than cluster.redundancy = {n} needs \
                                 (at least {copies} of each): raise it, or leave parity out to take that"
                            )));
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        self.validate()
    }
    /// The copies (and zones) of a stray row that survive what `n` voters survive: ⌊(n-1)/2⌋ failures.
    pub fn copies(n: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(n.saturating_sub(1) / 2 + 1).expect("at least one")
    }
    /// What `name` is: as listed, else `[tables] default`, else local (no stray table).
    pub fn table(&self, name: &str) -> &Table {
        self.tables.get(name).unwrap_or(match self.table_default {
            Some(TableDefault::Synced) => &Table::Synced {},
            _ => &Table::Local {},
        })
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if self.node.id.trim().is_empty()
            || self.node.key.as_os_str().is_empty()
            || self.node.data_dir.as_os_str().is_empty()
            || self.cluster.voters == 0
        {
            return Err(err("missing node identity, data path or voters"));
        }
        if self.cluster.mesh.trim().is_empty() {
            return Err(err("missing cluster.mesh, the name of the mesh"));
        }
        for pin in &self.cluster.operator_keys {
            if crate::auth::from_hex(pin).map_or(true, |k| k.len() != 32) {
                return Err(err(
                    "cluster.operator_keys holds the SHA-256 of each operator public key in hex (murmur operator-key public)",
                ));
            }
        }
        for seed in &self.cluster.seeds {
            let authority = seed
                .parse::<tonic::codegen::http::uri::Authority>()
                .map_err(err)?;
            if authority.host().is_empty() || authority.port_u16().is_none() {
                return Err(err("invalid seed address"));
            }
        }
        for (name, rule) in &self.tables {
            if name.trim().is_empty() {
                return Err(err("empty table name"));
            }
            if let Table::Stray {
                parity: Some(p), ..
            } = rule
                && p.share.is_some_and(|s| !(s > 0.0 && s <= 1.0))
            {
                return Err(err("share must be greater than zero and at most one"));
            }
        }
        Ok(())
    }
}
#[test]
fn loads_example() {
    let c = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    assert_eq!(c.node.zone, "eu");
    let Table::Stray {
        parity: Some(p), ..
    } = c.table("message")
    else {
        panic!()
    };
    assert_eq!(p.required_copies(10, 2), 3);
}

#[test]
fn share_alone_rounds_up_on_ten_members() {
    let rule: Parity = toml::from_str("share = 0.31").unwrap();
    assert_eq!(rule.required_copies(10, 0), 4);
}
#[test]
fn rejects_invalid_parity() {
    let example = include_str!("../murmur.example.toml");
    for field in [
        "nodes=0",
        "zones=-1",
        "share=0.0",
        "share=1.01",
        "share=nan",
        "eventually_all='all'",
        "unknown=1",
    ] {
        assert!(
            Config::from_toml(&format!(
                "{example}\n[tables.invalid]\ntype='stray'\n[tables.invalid.parity]\n{field}"
            ))
            .is_err(),
            "{field}"
        );
    }
}

#[test]
fn rejects_obsolete_parity_keys() {
    for (field, message) in [
        ("min_nodes=2", "rename parity.min_nodes to parity.nodes"),
        ("min_zones=2", "rename parity.min_zones to parity.zones"),
        (
            "preferred_nodes=['peer-1']",
            "unknown field `preferred_nodes`",
        ),
    ] {
        let example = include_str!("../murmur.example.toml");
        let error = Config::from_toml(&format!(
            "{example}\n[tables.old]\ntype='stray'\nparity.{field}"
        ))
        .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
fn rejects_obsolete_table_options() {
    let example = include_str!("../murmur.example.toml");
    for rule in [
        "type='roaming'",
        "type='synchronized'",
        "type='synced'\n[tables.old.parity]",
        "type='stray'\nstore_on='id'",
    ] {
        assert!(
            Config::from_toml(&format!("{example}\n[tables.old]\n{rule}")).is_err(),
            "{rule}"
        );
    }
}

#[test]
fn repair_grace_defaults_to_sixty_and_accepts_only_unsigned_seconds() {
    let example = include_str!("../murmur.example.toml");
    assert_eq!(
        Config::from_toml(example)
            .unwrap()
            .cluster
            .repair_grace_secs,
        60
    );
    let parse = |value: &str| {
        Config::from_toml(&example.replace(
            "[cluster]",
            &format!("[cluster]\nrepair_grace_secs={value}"),
        ))
    };
    assert_eq!(parse("0").unwrap().cluster.repair_grace_secs, 0);
    for invalid in ["-1", "2.5", "4294967296"] {
        assert!(parse(invalid).is_err());
    }
}

#[test]
fn redundancy_derives_voters_and_parity_and_refuses_what_contradicts_it() {
    let example = include_str!("../murmur.example.toml");
    // The example's cluster without its voters, and without its tables.
    let base = example[..example.find("[tables.").unwrap()].replace("voters = 5", "");
    let with = |cluster: &str, tables: &str| {
        Config::from_toml(&format!(
            "{}\n{tables}",
            base.replace("[cluster]", &format!("[cluster]\n{cluster}"))
        ))
    };
    let stray = "[tables.mail]\ntype='stray'\n";
    let parity = |c: &Config| match c.table("mail") {
        Table::Stray {
            parity: Some(p), ..
        } => (p.nodes.map(|n| n.get()), p.zones.map(|n| n.get())),
        _ => (None, None),
    };
    // Nothing set: redundancy 3, voters 3, two copies in two zones.
    let c = with("", stray).unwrap();
    assert_eq!((c.cluster.voters, parity(&c)), (3, (Some(2), Some(2))));
    for (n, copies) in [(1, 1), (3, 2), (5, 3), (7, 4)] {
        let c = with(&format!("redundancy = {n}"), stray).unwrap();
        assert_eq!(
            (c.cluster.voters, parity(&c)),
            (n, (Some(copies), Some(copies))),
            "redundancy {n}"
        );
    }
    // Overrides that keep the promise; and the voters of before, which read as before (no parity derived).
    let c = with("redundancy = 3\nvoters = 5", stray).unwrap();
    assert_eq!(c.cluster.voters, 5);
    let c = with(
        "redundancy = 3",
        "[tables.mail]\ntype='stray'\nparity.nodes=3\nparity.zones=2",
    )
    .unwrap();
    assert_eq!(parity(&c), (Some(3), Some(2)));
    let c = with("voters = 3", stray).unwrap();
    assert_eq!((c.cluster.voters, parity(&c)), (3, (None, None)));
    // Contradictions, refused with what to do.
    for (cluster, tables, says) in [
        (
            "redundancy = 3\nvoters = 1",
            stray,
            "voters = 1 survives fewer failures",
        ),
        (
            "redundancy = 5",
            "[tables.mail]\ntype='stray'\nparity.nodes=2",
            "tables.mail.parity keeps fewer",
        ),
        (
            "redundancy = 3",
            "[tables.mail]\ntype='stray'\nparity.zones=1",
            "tables.mail.parity keeps fewer",
        ),
        ("redundancy = 0", stray, "at least 1"),
    ] {
        let e = with(cluster, tables).unwrap_err();
        assert!(e.to_string().contains(says), "{cluster} {tables}: {e}");
    }
}

#[test]
fn a_lean_config_lists_only_what_is_not_synced() {
    let example = include_str!("../murmur.example.toml");
    let base = &example[..example.find("[tables.").unwrap()];
    let lean = |tables: &str| Config::from_toml(&format!("{base}\n[tables]\n{tables}"));
    let c = lean(
        "default = \"synced\"\nmail = { type = \"stray\", parity = { nodes = 2, zones = 2 } }\nclock = { type = \"local\" }",
    )
    .unwrap();
    assert_eq!(c.table_default, Some(TableDefault::Synced));
    assert!(matches!(c.table("account"), Table::Synced {}));
    assert!(matches!(c.table("clock"), Table::Local {}));
    let Table::Stray {
        parity: Some(p), ..
    } = c.table("mail")
    else {
        panic!("mail is stray")
    };
    assert_eq!(
        (p.nodes.map(|n| n.get()), p.zones.map(|n| n.get())),
        (Some(2), Some(2))
    );
    // Inline or as a section: the same table.
    let s = Config::from_toml(&format!(
        "{base}\n[tables.mail]\ntype = \"stray\"\nparity.nodes = 2\nparity.zones = 2"
    ))
    .unwrap();
    assert_eq!(
        format!("{:?}", s.table("mail")),
        format!("{:?}", c.table("mail"))
    );
    // Without a default, a table not listed is what it was: no stray table, local to `table`.
    assert_eq!(s.table_default, None);
    assert!(matches!(s.table("account"), Table::Local {}));
    assert!(matches!(
        lean("default = \"local\"").unwrap().table("x"),
        Table::Local {}
    ));
    // A table named default is a table; only a string there is the default.
    // With a default, a stray table without parity takes redundancy's (here from voters = 5: 3 in 3), also
    // where the config sets voters and no redundancy.
    let Table::Stray {
        parity: Some(p), ..
    } = lean("default = \"synced\"\nmail = { type = \"stray\" }")
        .unwrap()
        .table("mail")
        .clone()
    else {
        panic!("derived")
    };
    assert_eq!(
        (p.nodes.map(|n| n.get()), p.zones.map(|n| n.get())),
        (Some(3), Some(3))
    );
    let d = lean("default = { type = \"stray\" }").unwrap();
    assert!(matches!(d.table("default"), Table::Stray { .. }));
    assert_eq!(d.table_default, None);
    for (tables, says) in [
        (
            "default = \"stray\"",
            "tables.default is \"synced\" or \"local\"",
        ),
        (
            "default = \"syncd\"",
            "tables.default is \"synced\" or \"local\"",
        ),
        (
            "mail = { type = \"stray\", store = 1 }",
            "tables.mail: unknown field `store`",
        ),
        (
            "mail = { type = \"roaming\" }",
            "tables.mail: unknown variant `roaming`",
        ),
        (
            "mail = { type = \"stray\", parity = { min_nodes = 2 } }",
            "rename parity.min_nodes to parity.nodes",
        ),
    ] {
        let e = lean(tables).unwrap_err().to_string();
        assert!(e.contains(says), "{tables}: {e}");
    }
}

#[test]
fn the_application_registers_a_stray_schema_and_it_replaces_the_configs() {
    let example = include_str!("../murmur.example.toml");
    let mut c = Config::from_toml(example).unwrap();
    // The example lists message (stray, with a schema), news (stray, none), account (synced), stat (local).
    assert_eq!(c.schema_source("message"), Some(SchemaSource::Config));
    assert_eq!(c.schema_source("news"), Some(SchemaSource::None));
    assert_eq!(c.schema_source("account"), None);
    let sql = "CREATE TABLE IF NOT EXISTS news(id TEXT PRIMARY KEY, title TEXT)";
    c.stray_schema("news", sql).unwrap();
    c.stray_schema(
        "message",
        "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, body TEXT, at INTEGER)",
    )
    .unwrap();
    assert_eq!(c.schema_source("news"), Some(SchemaSource::Application));
    assert_eq!(c.schema_source("message"), Some(SchemaSource::Application));
    let effective = c.effective_tables();
    let schema = |t: &str| match &effective[t] {
        Table::Stray { schema, .. } => schema.clone(),
        _ => None,
    };
    assert_eq!(schema("news").as_deref(), Some(sql));
    assert!(schema("message").unwrap().contains("at INTEGER"));
    // Only a table the config declares stray: the config says what a table is.
    for table in ["account", "stat", "unlisted"] {
        let e = c.stray_schema(table, sql).unwrap_err().to_string();
        assert!(e.contains("is not a stray table here"), "{table}: {e}");
    }
}

#[test]
fn the_applications_tables_and_the_operators_node_make_one_config() {
    let app = "redundancy = 3\n[tables]\ndefault = \"synced\"\nmail = { type = \"stray\" }\nfile = { type = \"stray\" }\nclock = { type = \"local\" }\n";
    let example = include_str!("../murmur.example.toml");
    // The operator's node and mesh, without voters: the application's redundancy (3) holds.
    let node = example[..example.find("[tables.").unwrap()].replace("voters = 5", "");
    let parity = |c: &Config, t: &str| match c.table(t) {
        Table::Stray {
            parity: Some(p), ..
        } => (p.nodes.map(|n| n.get()), p.zones.map(|n| n.get())),
        _ => (None, None),
    };
    let c = Config::from_parts(app, &node).unwrap();
    assert_eq!(c.cluster.voters, 3);
    assert_eq!(
        (parity(&c, "mail"), parity(&c, "file")),
        ((Some(2), Some(2)), (Some(2), Some(2)))
    );
    assert!(
        matches!(c.table("account"), Table::Synced {})
            && matches!(c.table("clock"), Table::Local {})
    );
    // The operator's redundancy and one table's parity over the application's.
    let c = Config::from_parts(
        app,
        &format!(
            "{}\n[tables]\nfile = {{ parity = {{ nodes = 4 }} }}",
            node.replace("[cluster]", "[cluster]\nredundancy = 5")
        ),
    )
    .unwrap();
    assert_eq!(c.cluster.voters, 5);
    assert_eq!(
        (parity(&c, "mail"), parity(&c, "file")),
        ((Some(3), Some(3)), (Some(4), Some(3)))
    );
    // A node's config of before: voters, every table listed with the type it has, the stray ones' parity.
    let before = format!(
        "{}\n[tables.account]\ntype = \"synced\"\n[tables.mail]\ntype = \"stray\"\nparity.nodes = 2\nparity.zones = 2\n[tables.clock]\ntype = \"local\"\n",
        node.replace("[cluster]", "[cluster]\nvoters = 3")
    );
    let b = Config::from_parts(app, &before).unwrap();
    assert_eq!(
        (b.cluster.voters, parity(&b, "mail"), parity(&b, "file")),
        (3, (Some(2), Some(2)), (Some(2), Some(2)))
    );
    // Refused: a type changed, parity for a table that is no stray one (or unknown), another default.
    for (tables, says) in [
        (
            "mail = { type = \"local\" }",
            "the application's is stray; a table's type is the application's",
        ),
        (
            "account = { type = \"local\" }",
            "the application's is synced",
        ),
        ("clock = { parity = { nodes = 2 } }", "is local there"),
        ("account = { parity = { nodes = 2 } }", "is synced there"),
        ("default = \"local\"", "is the application's (synced)"),
        (
            "mail = { parity = { nodes = 1 } }",
            "keeps fewer copies or zones than cluster.redundancy = 3",
        ),
        (
            "mail = { kind = \"stray\" }",
            "tables.mail: unknown field `kind`",
        ),
    ] {
        let e = Config::from_parts(app, &format!("{node}\n[tables]\n{tables}"))
            .unwrap_err()
            .to_string();
        assert!(e.contains(says), "{tables}: {e}");
    }
    let no_default = "[tables]\nmail = { type = \"stray\" }\n";
    let e = Config::from_parts(
        no_default,
        &format!("{node}\n[tables]\nnope = {{ parity = {{ nodes = 2 }} }}"),
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("not one of its tables"), "{e}");
    // Nothing of a node in the application's part.
    assert!(Config::from_parts(&format!("{app}\n[cluster]\nvoters = 3"), &node).is_err());
}

#[test]
fn the_number_of_queries_at_once_is_a_setting() {
    let text = include_str!("../murmur.example.toml");
    let queries = |line: &str| {
        let text = text.replace("# queries = 8 ", &format!("{line} "));
        Config::from_toml(&text).map(|c| c.node.queries.map(|n| n.get()))
    };
    assert_eq!(queries("# queries = 8").unwrap(), None);
    assert_eq!(queries("queries = 3").unwrap(), Some(3));
    assert!(queries("queries = 0").is_err());
    assert_eq!(queries("queries = 128").unwrap(), Some(128));
    assert!(queries("queries = 129").is_err());
    assert!(queries("queries = 1000").is_err());
}
