<h1 align="center">Murmur</h1>

<p align="center"><img src="dev/img/logo-5.svg?v=4988592a" width="192" alt="Murmur: a starling seen from above, drawn by meshed nodes"></p>

<p align="center">
<b>Murmur is SQLite meshed across servers worldwide.<br>Each table picks its behaviour: synced by all nodes, or written locally and spread by parity rules. Automatic failover.</b><br><br>
<i>A murmuration is a flock of starlings moving as one.</i>
</p>

<p align="center">Used by <a href="https://github.com/chriopter/Oy">Oy</a> and <a href="https://github.com/YoAgain/yo">Yo</a></p>

## Why?

I needed a distributed SQLite for the messenger [Yo](https://github.com/YoAgain/yo). Messages should go straight through an edge node in the region of sender and recipient. A database that agrees on every write first would add a round trip across the mesh to each message, and every node would store everything. Murmur agrees only where it must, on unique names, and keeps each message on a few nodes set by parity, so every new node adds capacity.

## Modes per table

<p align="center"><img src="dev/img/modes.svg?v=6c5b4b29" width="770" alt="synced: the writing node sends to the leader, the leader to all nodes. stray: the writing node keeps it, parity copies it to some nodes, files included; its rows lie in stray.db, or in append.db, which is optional. local: stays on the writing node."></p>

- 👑 **Synced:** Raft-agreed by all nodes. Unique, slower; scales reads. E.g. user names.
- 🕊️ **Stray:** write-once, instant local write, background copies; scales with parity (measured below), reads without. E.g. messages.
  - ⚖️ **Parity:** `parity.nodes` / `parity.share` (0.3 = 30 %), higher wins; round robin; default all nodes
  - 📍 **Placement:** `parity.zones` (eu, us); the app names nodes per write, e.g. the recipient's
  - 🔎 **Reads:** Murmur finds any record in one hop, wherever it is placed
  - 📥 **Variant `append.db`** (optional): for rows that wait a short time, a file that is only appended to, with a fraction of the disk writes; so far for one table with six fixed columns ([guide](#a-variant-of-stray-appenddb))
- 🏠 **Local:** node-only; scales linearly. E.g. statistics.

## Example

A messenger in three locations, sender on Frankfurt:

<p align="center"><img src="dev/img/example-18.svg?v=c71354fe" width="878" alt="A messenger on three nodes; the sender is on Frankfurt. account, synced: all nodes agree. message with a file, stray, parity.nodes 2, the app names tok-1: written in Frankfurt, copied to Tokyo. news, stray: every node. stat, local: Frankfurt only."></p>

## Features

- 📎 **Files:** any size on stray records, e.g. attachments; stored where the record is
- 🔐 **Sync service:** one port, mutual TLS 1.3 with ML-KEM-1024 only, ML-DSA-87 key per node, no CA
- ➕ **Nodes:** `authorize` / `join`, `leave` / `remove`; joins signed by an operator key, with a role (`learner`: never a voter)
- 🩹 **Self-healing:** new leader in seconds, copies rebuilt, nodes catch up
- ⚙️ **One TOML config:** [murmur.example.toml](murmur.example.toml)
- 🛡️ **Redundancy:** one number, `redundancy = 3`: three voters spread over zones, and stray tables without their own
  parity keep 2 copies in 2 zones; `murmur status` says whether the seats survive the loss of any one zone
- 🚦 **Serving:** `Node::serving()` tells health checks whether a node should take clients (a leader is heard, the node
  has caught up), so a node cut off from its leader drops out of rotation and comes back on its own

📖 **Docs:** [guide](#guide) (run a mesh, use it from Rust, pick a mode) · [SPEC.md](SPEC.md) (guarantees)

## How it works

Each server runs one node inside your app. The app talks plain SQL to its node; Murmur stores each table in its own SQLite file and the sync service carries changes to the other nodes over one mutual-TLS port.

<img src="dev/img/overview-5.svg?v=63acbc43" width="946" alt="One node: your app on top of Murmur, which routes each table; the sync service with one mutual-TLS port to the other nodes; SQLite files app.db, stray.db with the optional append.db beside it, and local.db.">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synced writes. If it stops or is updated, the others elect a new one.
- **Parity:** the rule for where a stray row is copied: how many nodes, how many zones, which nodes first.
- **Zone:** where a node stands, e.g. `eu`; set per node.

</details>

### Performance

<img src="dev/img/performance.svg?v=7e050f3e" width="878" alt="stray with parity (2 copies, 2 zones): rows per second grow with nodes, 6.5k on 4 to 22.7k on 16 (Hetzner, sublinear). stray on one node without parity against plain SQLite: read by id 92 %, writes one by one 86 %, 64 at once 73 %. synced: agreed via the leader, more nodes do not make these writes faster.">

Plain SQLite uses the same rows, WAL and `synchronous=NORMAL`. Data and generators: [dev/bench](dev/bench).

**10 million messages** on 16 Hetzner nodes, with three `kill -9` (one of them the leader): **0 lost**, 0 received twice, 0 to the wrong recipient. Scaling is **not linear**: 3.5 times the rows on 4 times the nodes.

<details>
<summary><b>The 10-million run in detail</b></summary>

**10 million messages** on 16 Hetzner nodes (2 vCPU, six places, Murmur 6699dd1), 3,533 per second for 50 minutes, with three `kill -9`, one of them the leader:

| | |
|---|---:|
| accepted and received | 10,545,843 |
| **lost** / received twice / wrong recipient | **0** / 0 / 0 |
| failed sends, all to the killed nodes | 54,174 (0.5 %) |
| worst p99 of a route, same node | 0.8 s |
| worst p99 of a route, across continents | 3.7 s |
| most copies owed by one node, a minute after a restart; 43 s later gone | 261,868 |

A run of one million with a lossy link (5 to 8 % lost between Hillsboro and Singapore) also lost nothing, but its worst p99 was 6.7 s. Scaling is **not linear**: 3.5 times the rows on 4 times the nodes. Not tested here: network splits, lost disks and removing nodes under load.

</details>


## Setup

Murmur is a Rust library; your app runs the node in its own process.

1. **Add:** `murmur = { git = "https://github.com/chriopter/murmur" }` in `Cargo.toml`
2. **Configure:** one `murmur.toml` per server; only `[node]` differs ([example](murmur.example.toml)). `redundancy = 3` survives the loss of one node or zone
3. **Start:** `murmur::Node::found(cfg)` on the first server (`murmur start --new-mesh`), `Node::start(cfg)` to restart one
4. **Grow:** `murmur node-key new` on the new server, `murmur authorize` with the operator key, `murmur join <file>`

<details>
<summary><b>murmur.toml: every option</b></summary>

Every option, with the four tables from the example:

```toml
# one per server; only [node] differs

[node]
id       = "fra-1"                  # unique name in the mesh
zone     = "eu"                     # where it stands; parity spreads over zones
listen   = "0.0.0.0:7400"           # the one sync port, mutual TLS
data_dir = "/var/lib/murmur"        # app.db, stray.db (optional: append.db), local.db, Raft log
key      = "node.key"               # own key (murmur node-key new), never copied
# queries = 8                       # stray queries working at once, own and answered ones apart; default: twice the cores, at least 8

[cluster]
mesh   = "example"                  # the mesh's name; join authorizations name it
# SHA-256 of each operator public key whose join authorizations count (murmur operator-key public)
operator_keys = ["0000000000000000000000000000000000000000000000000000000000000000"]
voters = 5                          # the closest nodes elect the leader
# redundancy = 3                    # instead of voters: voters = 3, and stray tables without parity keep
#                                   # 2 copies in 2 zones (what survives the loss of one node or zone)
seeds  = ["fra-1.example.net:7400"] # nodes to contact at start

[tables.account]                    # synced: agreed by all nodes via the leader
type = "synced"

[tables.message]                    # stray: instant local write, copies follow
type   = "stray"
schema = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, body TEXT)"  # deprecated: the app registers it
parity.nodes = 3                    # at least 3 copies
parity.share = 0.3                  # or 30 % of all nodes; the higher wins
parity.zones = 2                    # in at least 2 zones
# a table of short-lived rows can lie in append.db: the app says so (Config::append_store)

[tables.news]                       # stray without parity: every node holds every record
type = "stray"

[tables.stat]                       # local: stays on this node (the default)
type = "local"
```

Or in two files: the app's tables, shipped with it (one line each for what is not synced; the stray schemas from the app, `Config::stray_schema`), and the operator's node and mesh with only the parity it changes; `Config::from_parts(tables, node)` (`murmur`: `MURMUR_TABLES=tables.toml`). In one file:

```toml
[cluster]
# ...
redundancy = 3                      # voters 3; stray tables without parity: 2 copies in 2 zones

[tables]
default = "synced"                  # a table not listed is synced
message = { type = "stray" }        # 2 copies in 2 zones, from redundancy
upload  = { type = "stray", parity = { nodes = 3, zones = 3 } }
news    = { type = "stray", parity = { share = 1.0 } }
stat    = { type = "local" }
```

</details>


<details>
<summary><b>Use it from Rust</b></summary>

```rust
let mut cfg = murmur::Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
cfg.stray_schema("message", "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, body TEXT)")?;
let node = murmur::Node::found(cfg).await?; // First node of a new mesh

node.execute_synced("INSERT INTO account(name) VALUES (?1)", &[murmur::Value::Text("alice".into())]).await?;
node.put_stray("message", murmur::Row {
    id: "m1".into(),
    value: r#"{"body":"Yo"}"#.into(),
    blob: None,
}, &["tok-1"]).await?;   // one copy on tok-1, the rest round robin
```

</details>


<details>
<summary><b>The murmur binary</b></summary>

```sh
cargo install --git https://github.com/chriopter/murmur
murmur operator-key new op.key   # on the operator's machine: prints the pin for operator_keys
murmur node-key new    # on a new server: its key, prints the key id
murmur authorize --operator-key op.key --node-pub <key id> --name fra-2 --via fra-1.example.net:7400=<key id of fra-1> --out fra-2.auth
murmur join fra-2.auth # on the new server, with an empty data dir
murmur leave           # leaving the mesh for good: hands over leadership and its copies (not for a restart)
murmur leader-handoff  # this node, if it leads, hands leadership to the nearest caught-up voter (also on SIGTERM, within 3 s)
murmur members         # id, generation, name, zone, live, retired, role, voter, markers of every member
murmur grant fra-9.auth # a member's role and markers, from an authorization without --via (murmur authorize ... --role learner)
murmur remove <id> <generation>  # retire a dead node: that admission of it only
murmur status          # members, this node, the leader, serving: yes/no (why), the seats and whether they survive the loss of any one zone, every table (what it is, why, where it lives, what does not fit), and "safe to upgrade: yes/no" with the reasons
```

</details>


<details>
<summary><b>Upgrading from an earlier version</b></summary>

**Breaking:** this version uses ML-DSA-87 keys and operator authorizations instead of Ed25519 keys and invites. It reads no data dir, key or invite of an earlier version: set up an existing mesh anew, every node with an empty data dir and a new key. Roles and markers (`--role`, `--marker`, 0.2) changed the authorization, the member list and the log again; 0.2 reads a data dir of 0.1 as it is, so a mesh of 0.1 is updated in place: stop every node, start every node on 0.2 (Operations, One wire version).

</details>


## Guide

How to run a mesh and use it from Rust. What each call guarantees is in [SPEC.md](SPEC.md).

<details>
<summary><b>1. Run a mesh</b></summary>

#### Install

```sh
cargo install --git https://github.com/chriopter/murmur
```

This installs the `murmur` binary. For the library, add it to your app:

```toml
[dependencies]
murmur = { git = "https://github.com/chriopter/murmur" }
```

#### Configure

One `murmur.toml` per node; only `[node]` differs between nodes. The binary reads `murmur.toml` from the working directory, or the file named in `MURMUR_CONFIG`. Full example: [murmur.example.toml](murmur.example.toml). Every option: [murmur.toml](#setup) above.

#### Start, grow, shrink

| Step | Where | Command |
|---|---|---|
| Operator key | operator's machine, once | `murmur operator-key new op.key` prints the pin for `operator_keys`; keep the file's seed in a password manager, not on a node |
| First node | new server | `murmur start --new-mesh` (becomes leader; makes its key) |
| Node key | new server | `murmur node-key new` prints the key id (`murmur node-key public` again later) |
| Authorize | operator's machine | `murmur authorize --operator-key op.key --node-pub <key id> --name <name> --via <host:port>=<key id of a member> [--via ...] [--role auto\|voter\|learner] [--marker <label> ...] [--valid 1h] --out <file>` |
| Change a role or markers | operator's machine, then any node | `murmur authorize ... --role learner [--marker backup] --out <file>` without `--via`, then `murmur grant <file>` |
| Join | new server | `murmur join <file>` with an empty `data_dir`; it catches up on its own |
| Restart a node | that node | stop the process (the service manager), then `murmur start`; not `murmur leave`, which retires the node for good |
| Update Murmur | every node | same wire version (`murmur --version`): node by node, the leader last; another wire version: all nodes together. Before every stop `murmur status` must say `safe to upgrade: yes` |
| List the members | any node | `murmur members`: id, generation, name, zone, live, retired, role, voter, markers |
| Retire a dead node | any node | `murmur remove <id> <generation>`, both from `murmur members` |
| Replace a lost or restored disk | any node, then that server | `murmur remove <id> <generation>`, then a new key, a new authorization and `murmur join <file>` with an empty `data_dir` |
| Replace the operator key | every node | new `murmur operator-key new`, its pin into `operator_keys` of every node, the old pin out, restart each node: stop the process, `murmur start` (no `leave`) |

`members`, `status`, `leave`, `remove` and `grant` talk to the running node over `admin.sock` in `data_dir`; `operator-key` and `authorize` need no node and no config (`authorize` takes `--mesh`, or reads it from the config if there is one). A `remove` that times out prints the command to repeat once `murmur members` still lists the member.

`remove` and `leave` of a voter are refused when the voters that answer, without that node, would be no majority; the error names the numbers and the voters that do not answer. A removed node may hand over what it holds for 23 hours; its key never joins again: keep it running until it has handed over, then stop it and join the server anew with a new key, an empty data dir and a new authorization. Tombstones stay 48 hours after a removal. See SPEC, Pilot operating rules.

#### Network

- Open one TCP port per node, the `listen` port, between all nodes.
- Every node links to every other node, so all nodes must reach each other.
- No certificates to manage: each node has its own ML-DSA-87 key; the leader signs new keys into the member list after it checked the operator's authorization.
- TLS 1.3 with ML-KEM-1024 only: a peer that offers no ML-KEM-1024 (X25519 only, or a hybrid only) gets no handshake.

#### Files on disk

| File in `data_dir` | Holds |
|---|---|
| `app.db` | synced tables |
| `stray.db` | stray rows and their bookkeeping |
| `append.db` | optional, beside `stray.db` (`Config::append_store`): rows of the stray table `message` |
| `restored-from-backup` | only while `append.db` holds rows: a mark for applications whose Murmur does not know `append.db` |
| `local.db` | local tables |
| Raft log | the synced write log |
| `node.key` | the node's ML-DSA-87 seed (32 bytes, mode 0600); it belongs to this machine and this data dir, never copy it |

Do not restore a data dir from a backup or snapshot: once the members have heard of a later state of the node, the old copy is refused ("older copy"). Remove the member and join with an empty data dir and a new key. The same holds for a lost disk: the old key without its data dir is refused, except to repeat its own join within 5 minutes. Above all, never start a copy of the first node taken before others joined: it knows no other member, so nothing can refuse it, and it runs a second mesh of its own with its own writes, which cannot be merged back.

All SQLite files run in WAL mode. They can be opened read-only with `sqlite3` for debugging.

</details>


<details>
<summary><b>2. Use it from Rust</b></summary>

#### Start a node

```rust
use murmur::{Config, Node, Row, Value};

let cfg = Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
let node = Node::found(cfg).await?;        // First node of a new mesh
```

Use `Node::join(cfg, &authorization)` to add a server (`murmur::Authorization::from_text` reads the file `murmur authorize` wrote; `murmur::OperatorKey::authorize` makes one in code, `Node::contact()` gives a member to name in its `via`; its `Grant` sets `role`, `markers` and `issued`, the Unix seconds of signing) and `Node::start(cfg)` to restart a node with its saved roster. `murmur::new_node_key(path)` makes a node key.

All calls return `std::io::Result`. Errors that may pass on retry keep their `io::ErrorKind`: `NotConnected`, `TimedOut`, `WouldBlock` (for example during a leader election); a missing row is `NotFound`. A synced write that failed with `NotConnected` or `WouldBlock` did not run and can be sent again; one that failed with `TimedOut` may have run, or may still run later: a read that does not show it proves nothing. Send it again only if running it twice does no harm: keep receipts in a table such as `CREATE TABLE ops(id TEXT PRIMARY KEY NOT NULL)` (without `NOT NULL` a NULL id is taken every time), and make the first statement of the transaction `INSERT OR ABORT INTO ops(id) VALUES(?)` with an id chosen by the client before the first try, so that a second run fails on it and, all or nothing, changes nothing. Write `OR ABORT`: a column declared `ON CONFLICT IGNORE` or `REPLACE` would otherwise skip the duplicate and let the rest run again. That includes a write the leader confirmed but this follower could not apply within 5 s, and a write whose leader stopped while committing it. `start` and `join` refuse with `PermissionDenied` when no retry can help (no node key, an older copy of the data dir, a removed node, a key that was a member, a data dir that already has a member list, an authorization that is expired, for another key, name or mesh, or signed by an operator key that is not pinned): a service manager should not restart then, but tell the operator. A running node that stops on its own says why in `node.fault()`.

#### Synced: unique and ordered

Plain SQL through the leader. Create tables the same way.

```rust
node.execute_synced("CREATE TABLE IF NOT EXISTS account(name TEXT UNIQUE, key BLOB)", &[]).await?;

let r = node
    .execute_synced("INSERT INTO account(name, key) VALUES (?1, ?2) RETURNING rowid",
                    &[Value::Text("alice".into()), Value::Blob(key)])
    .await?;
// r.changes == 1, r.rows holds the RETURNING rows
```

Several statements in one atomic step:

```rust
node.transaction_synced(vec![
    ("UPDATE prekey SET taken = 1 WHERE id = ?1".into(), vec![Value::Integer(7)]),
    ("INSERT INTO lookup_log(user) VALUES (?1)".into(), vec![Value::Text("bob".into())]),
]).await?;
```

A `UNIQUE` conflict fails the write on every node the same way, so the name goes to exactly one caller.

#### Stray: fast, placed by parity

A stray row has an `id`, its columns as a JSON object in `value`, and optionally a file. With a schema, the columns land in a real SQL table you can query. The app registers it before the node starts, on every node (each holds copies), as it creates its synced tables; the config only says the table is stray and its parity:

```rust
let mut cfg = Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
cfg.stray_schema("message", "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, to_user TEXT, body TEXT);
                             CREATE INDEX IF NOT EXISTS message_to ON message(to_user)")?;
let node = Node::start(cfg).await?;
```

`schema = "..."` in the config still works and is deprecated; a schema the app registers replaces it.

```rust
node.put_stray("message", Row {
    id: "m-01J9…".into(),
    value: r#"{"to_user":"bob","body":"Yo"}"#.into(),
    blob: None,
}, &["tok-1"]).await?;                     // returns once the first copy is committed
```

**Where a row goes is decided per write.** The last argument names nodes, e.g. the recipient's home node: the row above lands on `tok-1` (the writing node keeps the first copy). Pass `&[]` for hash placement only. Names resolve to node ids at write time, so a row stays findable when its node is removed (its heir takes over) or its name is reused by a new node.

If the rule needs more copies than the write names (say `parity.nodes = 3` with one named node), the extra holders come from a hash of the row id: spread evenly over all nodes, like round robin, but without a counter, so every node can work out on its own where any row lives.

Large files are streamed:

```rust
node.put_stray_reader("attachment", row, tokio::fs::File::open(path).await?, &["tok-1"]).await?;
let mut file = node.open_stray_file_from("attachment", &id, None).await?;
```

Reads:

```rust
// one row by id; hint the nodes likely to hold it (names or ids), e.g. the recipient's node
let row = node.get_stray_from("message", &id, &["tok-1"]).await?;

// a query over the stray SQL table; hints ask those nodes (and their heirs), &[] asks every member
let page = node
    .query_stray("message", "to_user = ?1", &[Value::Text("bob".into())], "id", 100, &["tok-1"])
    .await?;
if !page.complete { /* some holder was unreachable; retry or show what you have */ }
```

The order must be the same each time it is evaluated: with `random()`, an answer of more than 4,096 rows from one member misses some of them.

Deletes:

```rust
node.delete_stray_on("message", &id, &[tok_id]).await?;   // removes every copy, leaves a tombstone
for result in node.delete_stray_many("message", &["id-1", "id-2"], &[tok_id]).await {
    result?; // one result per ID, in request order
}
node.forget_local("message", &id)?;                       // drops only this node's copy
```

#### A variant of stray: append.db

A stray table can keep its rows in `append.db` instead of `stray.db`. That file is only appended to, and whole parts of it are dropped once their rows are gone, so a row that waits a short time and is deleted costs a fraction of the writes. The table stays a stray table: the same calls, parity and guarantees. It is each node's own choice; the others need not know it.

**So far it takes one table only:** it is named `message` and has exactly the columns `id, from_node, to_node, device, received_at, envelope`. A row it cannot keep as it is (the id a decimal number, the device 32 hex digits, the envelope base64), and every row with a file, lies in `stray.db` as before.

```rust
cfg.append_store("message", AppendStore::On)?;  // before the start: new rows go to append.db, those in stray.db stay until they end
let node = Node::start(cfg).await?;

node.append_state();                       // Some(AppendState { on, rows, deletions, bytes }), None: nothing in append.db
node.deleted_here("message", &ids)?;       // those of these ids this node knows to be deleted, in either file
node.append_store_back()?;                 // while it runs: new rows go to stray.db again, the others are carried back
```

- **States:** `Off` is the default and creates nothing. `On` counts from a start on, never while the node runs. `Back` does at a start what `append_store_back` does while it runs; without `append.db` it is the same as `Off`, and `Off` with rows left in `append.db` is the same as `Back`. Murmur does not keep the choice: the application sets it before each start.
- **On the way back** `append_state` counts down. No deletion of the table expires before the last row is in `stray.db`. Then `append_state` is `None`, the mark `restored-from-backup` is gone, and the next start removes the file.
- **The mark** `restored-from-backup` in the data dir is the one a restored backup has too. An application that refuses to start on a data dir with it is so kept from going back to a Murmur without `append.db`, which would not look at the file and start without its rows. The application has to check: an older Murmur does not always look (0.7.7 only with its own store on or in use, those before it never). `murmur::append_store_holds(data_dir)` says whether the mark is that of `append.db`; the application lets this one through.
- **From 0.7.7,** where the file was `yo.db`: turn the store off there, wait until none is left, then update. A `yo.db` that still holds rows is refused at the start, before anything in the data dir is opened; one that ended is removed. An application that writes to the data dir before the start calls `murmur::check_append_store(data_dir)` first.
- **The application's SQL** names the table `message`, without `stray.` before it: on `node.connection()` that is one table over both files. `stray.message` and `stray.records` show only what lies in `stray.db`.
- **A copy of the data dir** takes the rows along with `AppendRows`, from another process too, while the node writes. The order matters, since rows move from `append.db` to `stray.db` and never the other way:

```rust
let rows = murmur::AppendRows::read(data_dir)?;  // 1. append.db as it is now
// 2. copy stray.db and open the copy
rows.into_copy(&copy)?;                          // 3. the rows, as if they had always been in stray.db
```

The copy then reads like that of a node without `append.db`, by any version, and needs neither `append.db` nor the mark. Copy neither.

#### Local: this node only

Use the plain SQLite connection; synced tables are attached read-only.

```rust
let db = node.connection()?;
db.execute("CREATE TABLE IF NOT EXISTS local.stat(day TEXT, n INTEGER)", [])?;
let n: i64 = db.query_row("SELECT count(*) FROM synchronized.account", [], |r| r.get(0))?;
```

Schemas: `synchronized` (read-only), `stray`, `local`.

#### Events

```rust
let mut events = node.subscribe("message");
while let Ok(e) = events.recv().await {
    // e.kind: Inserted or Deleted, e.id, e.columns
}
```

Use it to wake long polls when a row arrives on this node.

#### Reads that must see everything

A local read sees what this node has applied, which may be behind. When it must see every synced write confirmed anywhere, call `read_barrier()` first. It writes nothing to the log and fails like a write: `TimedOut` when the leader has no majority, `NotConnected` when no leader answers within 5 s of the call.

```rust
node.read_barrier().await?;
let n: i64 = node.connection()?.query_row("SELECT count(*) FROM synchronized.account", [], |r| r.get(0))?;
```

#### Mesh state

```rust
node.id();            // this node
node.leader();        // current leader, if any
node.read_barrier().await?; // every synced write confirmed before is visible to local reads now
node.members();       // every node: id, name, zone, live, generation, retired (a leave or remove not ended), role, voter, markers
node.apply_grant(&authorization).await?; // a member's role and markers, from an operator authorization issued later
node.tables()?;       // every table: synced, stray or local, as listed, by default or as found; where it lives; what does not fit
node.hand_off_leadership(murmur::HANDOFF_ON_STOP).await?; // before a planned stop: Some(new leader), None if not the leader
node.leave().await?;  // hand over and stop
node.fault();         // Some(PermissionDenied) once it stopped on its own: an older copy, or removed and handed over
murmur::WIRE_VERSION; // what nodes say to each other: builds of the same wire version run together, node by node
```

</details>


<details>
<summary><b>3. Choosing a mode</b></summary>

| Data | Mode | Why |
|---|---|---|
| user names, accounts, keys taken once | synced | must be unique, changes rarely |
| messages, uploads, events with their own id | stray with parity | written once, many, should be near sender and recipient |
| small things every node should have, e.g. announcements | stray without parity | instant write, copied everywhere |
| counters, rate limits, caches | local | only this node cares |

Rule of thumb: if a row changes after it is written, it is synced. If it is written once and there are many, it is stray.

</details>


## Under the hood

<details>
<summary><b>Security</b></summary>

#### Who may connect

- **Own key per node:** ML-DSA-87, made on its machine (`murmur node-key new`); the file holds only the 32-byte seed, owner-readable, and is never copied. There is no certificate authority. The member list names a node by the SHA-256 of its public key.
- **Mutual TLS only:** TLS 1.3 with ML-KEM-1024 as the only key exchange (no X25519, no hybrid, nothing to downgrade to) and ML-DSA-87 certificates. A node accepts a connection only from a key in the member list, a removed key (to hand over), or a joiner whose certificate carries an operator authorization for exactly its key. With `[cluster] verify = "enforce"` a member, too, must show the operator authorization for its key and name in its certificate (the one it joined with, or one the operator gave it later with `murmur grant`); `warn`, the default, logs and counts one that shows none (`murmur status`: "mesh verify warnings").
- **Operator key:** ML-DSA-87, kept in the operator's password manager. Every node's config pins its SHA-256 (`operator_keys`). It signs join authorizations; nodes never hold it.

#### Membership

- **Add:** `murmur node-key new` on the new server, `murmur authorize` on the operator's machine (key, name, members to join through, valid 1 hour by default), then `murmur join <file>` on the new server. The leader checks the operator's signature and that the key was never a member, then signs the new key into the member list. A key that was a member never joins again.
- **Remove:** `murmur members`, note the member's id and generation, then `murmur remove <id> <generation>`. Refused when the voters that answer would no longer be a majority. If it times out, it prints the exact command to repeat.
- **Roles:** `murmur authorize ... --role learner` admits a node that is never a voter: it follows, serves reads and sends writes on, and no write waits for it (a far-away server, a cheap read replica). `voter` takes a free seat before `auto` (the default). To change a role later, sign a new authorization for the member's key and name, without `--via`, and run `murmur grant <file>` on any member; a voter made a learner leaves the voters at once if the rest keep a majority. An authorization older than the one that set the role changes nothing. `--marker <label>` (repeatable) signs labels into the member record for the application, for example `backup` for the node that runs backups; a later grant replaces role and markers together.
- **Restart:** stop the process and `murmur start` it; it catches up on its own, and a voter's absence costs at most an election. Not `murmur leave`: that retires the node for good, and its key never joins again.

#### What is not protected

- **Every member is fully trusted:** the majority vote protects against failures, not against a taken-over node. Such a node can change and delete synced data, delete stray rows, and remove nodes. Operator authorizations are checked by the members a joiner reaches and by the leader, not when the admission is applied (the log entry carries only the leader's signature): a taken-over node that becomes leader can log the admission of any key that was never a member; with `verify = "enforce"` the others do not talk to that key. It can also cut one node off or stop it by telling it a false member list. Raft messages are taken only from their author, and DDL from the log only under the leader's own rules. Encrypt and sign what must survive that in your app.

</details>

<details>
<summary><b>Sync service</b></summary>

What travels between the nodes, all of it over the one mutual-TLS port.

#### Synced tables: to every node, through the leader

| Field | What it is |
|---|---|
| log position | leader term and index: the one order every node applies |
| SQL base | the SQL index a write was prepared on; if another write came first, it is prepared again |
| schema change | the SQL text of `CREATE`, `ALTER`, `DROP` |
| row change | a SQLite changeset. Insert and delete: all columns. Update: the primary key and, for each changed column, its old and new value |

A node that is too far behind gets a snapshot instead: the whole `app.db`, its SQL index and the member list.

#### Stray tables: only to the nodes that hold the row

| Field | What it is |
|---|---|
| id | table and row id, never reused |
| value | the row's columns as JSON |
| file | the row's file, streamed after the row (only if it has one) |
| nodes | the node ids the app named, or none: then the holders follow from a hash of the row id |
| written | time of the write |
| deleted | time of the delete. The value and the file are removed, the rest stays as a tombstone |

A repair sends only id and deleted first; the other node asks for what it does not have.

#### Member list: to every node, through the leader

| Field | What it is |
|---|---|
| member | id, name, zone, address, key id (SHA-256 of the public key) |
| removed keys | key ids of removed nodes and when they were removed; they never join again |
| admissions | for 5 minutes, which authorization admitted a member: a join repeated after a lost answer gets the same answer |
| heirs and names | which node took over a removed node's rows, and which node a name means |

#### Not synced

Local tables (`local.db`), each node's private key, the operator key and the config file (with the operator pins). A node also keeps its own notes on which copies it still owes.

</details>

<details>
<summary><b>Limits</b></summary>

- **Size:** built for up to about 100 nodes; every node keeps a link to every other node.
- **Queries at once:** a node works on `[node] queries` stray queries of its own and as many for other members at a time (default: twice its cores, at least 8, at most 128); more wait their turn. A long answer (over about 3.6 MB from one member) fails when it is not taken for 30 s, or takes over 5 minutes. Under a CPU quota on a machine with many cores, whole cores (a cpuset) are still the better choice.
- **Synced writes:** all pass through one leader; keep synced tables for rare, small writes.
- **Stray rows are never changed:** a row that changes belongs in a synced table.
- **Power loss:** SQLite runs in WAL mode with `synchronous=NORMAL`; a crashed process loses nothing, but a power cut can drop a node's last commits. Synced data survives as long as a majority of voters kept it.
- **Stray parity follows the write:** if a node dies in the moment before its new rows are copied, those rows are lost. Use synced where that is not acceptable.
- **Placement is the app's call:** Murmur places rows where the app says; moving them when users move is up to the app. Reads by id still find rows on other nodes; a lookup without a hint asks at most 8 nodes and otherwise reports it as incomplete.

Operational rules:

- **One wire version:** builds of the same wire version (`murmur --version`, `murmur::WIRE_VERSION`) run together in one mesh, and a new one goes on node by node: only when `murmur status` says `safe to upgrade: yes`, the leader last, each node serving again before the next is stopped; join no node while the versions are mixed. Nodes of different wire versions refuse each other: such an update goes on all nodes together, and only when no node joined in the last 5 minutes. From 0.1 to 0.2 (another wire version): stop every node, start every node on 0.2 with its data dir as it is (measured on three voters under load: about 2 s without a leader, nothing lost); nodes of the two versions refuse each other, so a majority must be on 0.2 to serve. Back: stop all, delete `__murm_repair_view` and `__murm_sweep` in each stray.db and the `format` row of `raft_meta` in each synchronized.db, start on 0.1 (only if nobody joined and no grant was applied meanwhile).
- **Lost disk or backup:** a node that lost its data dir, or whose data dir was restored from a backup or VM snapshot, cannot come back as itself. Run `murmur members`, note its id and generation, run `murmur remove <id> <generation>`, then join it with a new key and an empty data dir. Its key alone is of no use.
- **Founder backup:** a copy of the first node, taken while it was the only member, cannot be detected. Started, it runs a second mesh of its own. Never start one.
- **Unknown outcome:** a synced write that fails with `TimedOut` may have run (also one the leader confirmed that this follower could not apply in time). It may also still run later, so a read that does not show it proves nothing. Send it again only if it is idempotent: the first statement of the transaction `INSERT OR ABORT INTO ops(id) VALUES(?)` with a client-chosen id, `ops` declared `CREATE TABLE ops(id TEXT PRIMARY KEY NOT NULL)` (without `NOT NULL` a NULL id is taken every time), so a second run fails and changes nothing (`OR ABORT` also holds if the column says `ON CONFLICT IGNORE`; `ON CONFLICT DO NOTHING` does not). `NotConnected` and `WouldBlock` mean it did not run.
- **Local reads can lag:** a read sees what this node has applied. Call `read_barrier()` first when it must see every write confirmed anywhere.
- **Refused for good:** `start` and `join` return `PermissionDenied` when no retry can help (no node key, older copy, removed node, a key that was a member, an authorization that is expired, for another key, name or mesh, or signed by an operator key nobody pins). Do not restart in a loop; tell the operator. `Node::fault()` says why a running node stopped on its own.
- **Removed nodes:** tombstones stay 48 hours after a removal. A removed key never joins again. Keep a removed node running until it has handed over (`handover_pending()` is `None`, `fault()` set), then stop it for good, and join the server anew with a new key and an empty data dir.
- **Majority first:** `remove` and `leave` of a voter are refused when the voters that answer would be no majority.
- **Failure detection:** every node suspected a dead member after 2.6–3.3 s, measured in one process on one machine with 20 and 40 members; not yet measured in the cloud. Suspicion only changes the order in which reads and copies try members, never membership or copies.

</details>

<details>
<summary><b>Pilot operating rules</b></summary>

The full list, with the reasons, is in SPEC (Pilot operating rules).

- Join: `murmur node-key new` on the new server, `murmur authorize` (valid no longer than needed, two or more `--via` members), `murmur join <file>` with an empty data dir.
- The operator key lives in the password manager, never on a node; every node's config pins its SHA-256. Lost: make a new one, put its pin into every node's config over SSH, remove the old one, restart the nodes one at a time (stop the process, `murmur start`; never `murmur leave` for it).
- A removed or lost node rejoins only as a new node: new key, empty data dir, new authorization; never with an old data dir (backup, VM snapshot, removed node). A removed node that still runs stays running until `handover_pending()` is `None` and `fault()` is set; then stop it, and never start it again.
- Remove dead members promptly. Stop a removed node that still hands over 23 hours after its removal.
- One membership change at a time. Note id and generation (`murmur members`) before a remove. After `TimedOut`: `read_barrier()`, then `members()`; a member still listed proves nothing yet; repeat only `remove_id(id, generation)` (the CLI prints the command).
- Finish a failed leave (a member shown `retired`) before any other membership change; no `forget_local` on a retired node.
- No name reuse during recovery.
- Keep clocks on NTP. A correction of minutes or more: set every clock right, stop removed nodes that still hand over, and remove nothing and call no `forget_local` for 48 hours.
- Update only when `murmur status` says `safe to upgrade: yes`: node by node, the leader last, when the wire version stays the same; by stopping all nodes when it changes.
- Receipt ids are chosen before the first try, stable, and `NOT NULL`.
- During an election (about 6 s) local reads keep working, synced writes fail with a retryable error, and `read_barrier` fails after 5 s.
- Limits (SPEC): up to about 100 nodes, clock skew well under 25 h, and lost or restored disks never return.

</details>


## Development

<details>
<summary><b>Lines of code</b></summary>

<!-- loc -->
![Lines of code: per commit and by part](dev/loc-chart.png)
<!-- /loc -->

Redraw: `python3 -I dev/loc-chart.py`

</details>

<details>
<summary><b>Checks and updates</b></summary>

**Checks and updates:** CI (`.github/workflows/test.yml`) runs clippy with `-D warnings` and the tests on every push
and pull request. Dependabot (`.github/dependabot.yml`) opens update PRs weekly: one for the minor and patch releases
of the crates, one for the GitHub Actions, and one per major release. Merge them with **Squash and merge** (main
requires signed commits and a linear history; GitHub signs the squash).

**Releases:** a signed tag `vX.Y.Z` on main, the version in `Cargo.toml` the same, is a release:
`.github/workflows/release.yml` builds the `murmur` command (static musl, x86_64 and aarch64), the source tarball,
`VERSION` and `SHA256SUMS`, and publishes them with notes (the commits since the tag before). Use a release with
`tag = "vX.Y.Z"` in Cargo.toml; Oy follows the newest tag by its own workflow, a pull request that merges itself once
its tests pass. `murmur --version` names the version and the wire version.

| Pin | Where | Watched by |
|---|---|---|
| crates.io crates | `Cargo.toml`, `Cargo.lock` | Dependabot `cargo` |
| GitHub Actions (major tags; by commit in `release.yml`) | `.github/workflows/` | Dependabot `github-actions` |

Not pinned: Rust (the runner's stable) and protoc (apt on the runner).

</details>


**Later:**
- 👑 **Preferred leader:** `preferred_leader = "fra-1"`; leadership returns to that node while it is live, so one fast server takes the synced writes

## License

MIT, see [LICENSE](LICENSE).
