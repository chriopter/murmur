use murmur::{Authorization, Config, Contact, Grant, Node, OperatorKey, Result};
use std::{env, os::unix::fs::PermissionsExt};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    // Commands of the operator's machine: no node config needed.
    match args.first().map(String::as_str) {
        Some("--version" | "version") => {
            println!(
                "murmur {} wire {}",
                env!("CARGO_PKG_VERSION"),
                murmur::WIRE_VERSION
            );
            return Ok(());
        }
        Some("operator-key") => return operator_key(&args[1..]),
        Some("authorize") => return authorize(&args[1..]).await,
        _ => {}
    }
    let cfg = config().await?;
    let path = cfg.node.data_dir.join("admin.sock");
    match args.first().map(String::as_str) {
        Some("node-key") => {
            let key = cfg.node.data_dir.join(&cfg.node.key);
            match args.get(1).map(String::as_str) {
                Some("new") if args.len() == 2 => println!("{}", murmur::new_node_key(&key)?),
                Some("public") if args.len() == 2 => println!("{}", murmur::node_key_id(&key)?),
                _ => return Err(std::io::Error::other("expected node-key new | public")),
            }
        }
        Some("leave" | "remove" | "members" | "status" | "grant" | "leader-handoff") => {
            // A grant sends the authorization itself, not the name of its file: the node's working directory is not
            // this one's.
            let args = match args.as_slice() {
                [s, file] if s == "grant" => vec![
                    s.clone(),
                    fs::read_to_string(file).await?.trim().to_string(),
                ],
                [s, ..] if s == "grant" => {
                    return Err(std::io::Error::other("expected grant <authorization file>"));
                }
                _ => args,
            };
            let answer = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let mut socket = UnixStream::connect(path).await?;
                socket.write_all(&serde_json::to_vec(&args)?).await?;
                socket.shutdown().await?;
                let mut reply = String::new();
                BufReader::new(socket).read_line(&mut reply).await?;
                let result: std::result::Result<String, String> = serde_json::from_str(&reply)?;
                println!("{}", result.map_err(std::io::Error::other)?);
                Ok::<_, std::io::Error>(())
            })
            .await;
            match (answer, remove_command(&args)) {
                (Ok(done), _) => done?,
                (Err(_), Some(repeat)) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("no answer in time; {}", unknown_outcome(&repeat)),
                    ));
                }
                (Err(e), None) => return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, e)),
            }
        }
        Some("start" | "join") => {
            fs::create_dir_all(&cfg.node.data_dir).await?;
            if fs::try_exists(&path).await? {
                if UnixStream::connect(&path).await.is_ok() {
                    return Err(std::io::Error::other("node already running"));
                }
                fs::remove_file(&path).await?
            }
            let listener = UnixListener::bind(&path)?;
            fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await?;
            let node = match args.as_slice() {
                [s] if s == "start" => Node::start(cfg).await?,
                [s, flag] if s == "start" && flag == "--new-mesh" => Node::found(cfg).await?,
                [s, file] if s == "join" => {
                    let authorization = Authorization::from_text(&fs::read_to_string(file).await?)?;
                    Node::join(cfg, &authorization).await?
                }
                _ => {
                    return Err(std::io::Error::other(
                        "expected start [--new-mesh] or join <authorization file>",
                    ));
                }
            };
            let uid = std::os::unix::fs::MetadataExt::uid(&fs::metadata(&path).await?);
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            loop {
                let accepted = tokio::select! {
                    accepted = listener.accept() => accepted,
                    // Stopped on purpose (systemctl stop or restart): a leader hands over first, within a bound,
                    // so that the mesh writes on without an election.
                    _ = term.recv() => break stop_on_purpose(&node).await,
                    _ = tokio::signal::ctrl_c() => break stop_on_purpose(&node).await,
                };
                let socket = match accepted {
                    Ok((socket, _)) => socket,
                    Err(e) => {
                        tracing::warn!(%e,"admin accept failed");
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        continue;
                    }
                };
                if socket.peer_cred().is_ok_and(|cred| cred.uid() == uid) {
                    match admin(socket, &node).await {
                        Ok(true) => break,
                        Ok(false) => (),
                        Err(e) => tracing::debug!(%e,"admin request failed"),
                    }
                }
            }
            fs::remove_file(path).await?;
        }
        _ => {
            return Err(std::io::Error::other(
                "expected start [--new-mesh], join <authorization file>, members, status, remove <id> <generation>, \
                 grant <authorization file>, leave, node-key new|public, operator-key new|public <file>, or authorize",
            ));
        }
    }
    Ok(())
}

// A stop on a signal: a leader hands leadership to another voter first (at most `HANDOFF_ON_STOP`), then the node
// stops. A handoff that does not come about leaves the stop as before: the others elect.
async fn stop_on_purpose(node: &Node) {
    match node.hand_off_leadership(murmur::HANDOFF_ON_STOP).await {
        Ok(Some(to)) => tracing::info!(to, "leadership handed over before the stop"),
        Ok(None) => {}
        Err(e) => tracing::warn!(%e, "stopping as the leader: the others elect"),
    }
    if let Err(e) = node.stop().await {
        tracing::warn!(%e, "stop");
    }
}

async fn admin(mut socket: UnixStream, node: &Node) -> Result<bool> {
    use tokio::time::{Duration, timeout};
    let budget = Duration::from_secs(3);
    let mut line = String::new();
    // An authorization (role) is about 10 KB as text.
    timeout(
        budget,
        BufReader::new((&mut socket).take(65537)).read_line(&mut line),
    )
    .await??;
    if line.len() > 65536 {
        return Err(std::io::Error::other("admin command too long"));
    }
    let cmd: Vec<String> = serde_json::from_str(&line)?;
    let result = timeout(Duration::from_secs(25), async {
        match cmd.as_slice() {
            [s] if s == "members" => Ok(members(node).await),
            [s] if s == "status" => Ok(status(node).await),
            [s, id, generation] if s == "remove" => node
                .remove_id(number(id)?, number(generation)?)
                .await
                .map(|_| "ok".into()),
            [s, _] if s == "remove" => Err(std::io::Error::other(
                "remove takes the id and the generation of the member: murmur remove <id> <generation>, as murmur members lists them",
            )),
            [s] if s == "leave" => node.leave().await.map(|_| "ok".into()),
            [s] if s == "leader-handoff" => node
                .hand_off_leadership(murmur::HANDOFF_ON_STOP)
                .await
                .map(|to| match to {
                    Some(to) => format!("leader now {to:x}"),
                    None => "not the leader: nothing to hand over".into(),
                }),
            [s, text] if s == "grant" => node
                .apply_grant(&Authorization::from_text(text)?)
                .await
                .map(|_| "ok".into()),
            _ => Err(std::io::Error::other("invalid admin command")),
        }
    })
    .await
    .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()));
    // A remove whose outcome is unknown may still take effect: say what to check, and the command to repeat.
    let result = match (result, remove_command(&cmd)) {
        (Err(e), Some(repeat)) if e.kind() == std::io::ErrorKind::TimedOut => Err(
            std::io::Error::new(e.kind(), format!("{e}; {}", unknown_outcome(&repeat))),
        ),
        (result, _) => result,
    };
    let quit = result.is_ok() && cmd.first().is_some_and(|s| s == "leave");
    let reply = serde_json::to_vec(&result.map_err(|e| e.to_string()))?;
    let _ = timeout(budget, socket.write_all(&reply)).await;
    Ok(quit)
}

fn number(s: &str) -> Result<u64> {
    s.parse()
        .map_err(|_| std::io::Error::other(format!("not a number: {s}")))
}

// The command that repeats a remove by id and generation.
fn remove_command(args: &[String]) -> Option<String> {
    match args {
        [s, id, generation] if s == "remove" => Some(format!("murmur remove {id} {generation}")),
        _ => None,
    }
}

fn unknown_outcome(repeat: &str) -> String {
    format!(
        "the outcome is unknown, the remove may still take effect: run `murmur members`; if the member is still listed with that id and generation, repeat exactly: {repeat}"
    )
}

// The members as the leader has them, after a read barrier; this node's own view, marked so, if it fails.
async fn members(node: &Node) -> String {
    let mut out = match node.read_barrier().await {
        Ok(()) => String::new(),
        Err(e) => format!("# this node's own view, not confirmed with the leader: {e}\n"),
    };
    out.push_str("id\tgeneration\tname\tzone\tlive\tretired\trole\tvoter\tmarkers");
    for m in node.members() {
        let markers = if m.markers.is_empty() {
            "-".to_string()
        } else {
            m.markers.join(",")
        };
        out.push_str(&format!(
            "\n{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{markers}",
            m.id, m.generation, m.name, m.zone, m.live, m.retired, m.role, m.voter
        ));
    }
    out
}

// The members, this node, and whether the mesh may be stopped for an update now.
async fn status(node: &Node) -> String {
    let mut out = members(node).await;
    out.push_str(&format!(
        "\nthis node: {}, leaving: {}",
        node.id(),
        node.leaving()
    ));
    match node.leader() {
        None => out.push_str("\nleader: none"),
        Some(id) => {
            let members = node.members();
            let name = members.iter().find(|m| m.id == id).map(|m| &*m.name);
            out.push_str(&format!("\nleader: {} ({id})", name.unwrap_or("?")));
        }
    }
    let mode = if node.verify_enforced() {
        "enforce"
    } else {
        "warn"
    };
    out.push_str(&format!(
        "\nmesh verify warnings: {} (verify = {mode})",
        node.verify_warnings()
    ));
    let serving = node.serving();
    match serving.stale_reason {
        None => out.push_str("\nserving: yes"),
        Some(why) => out.push_str(&format!("\nserving: no ({why})")),
    }
    let seats = node.seat_map();
    let held: Vec<String> = seats
        .members
        .iter()
        .filter(|m| m.voter)
        .map(|m| {
            format!(
                "{} ({})",
                m.name,
                if m.zone.is_empty() { "-" } else { &m.zone }
            )
        })
        .collect();
    out.push_str(&format!("\nseats: {}", held.join(", ")));
    if seats.survives_zone_loss() {
        out.push_str("\nsurvives the loss of any one zone: yes");
    } else {
        out.push_str(&format!(
            "\nsurvives the loss of any one zone: no (the loss of {} takes the majority)",
            seats.weak_zones.join(" or ")
        ));
    }
    match node.tables() {
        Ok(tables) => {
            out.push_str("\ntables:");
            for t in tables {
                out.push_str(&format!("\n  {}", t.line()));
            }
        }
        Err(e) => out.push_str(&format!("\ntables: not read ({e})")),
    }
    if let Some(n) = node.handover_pending().await {
        out.push_str(&format!("\nremoved; rows still to hand over: {n}"));
    }
    if let Some(fault) = node.fault() {
        out.push_str(&format!("\nfault: {fault}"));
    }
    match node.upgrade_blockers().await {
        Ok(why) if why.is_empty() => out.push_str("\nsafe to upgrade: yes"),
        Ok(why) => {
            out.push_str("\nsafe to upgrade: no");
            for w in why {
                out.push_str(&format!("\n- {w}"));
            }
        }
        Err(e) => out.push_str(&format!("\nsafe to upgrade: unknown ({e})")),
    }
    out
}

#[test]
fn a_remove_whose_outcome_is_unknown_names_the_command_to_repeat() {
    let args: Vec<String> = ["remove", "17", "5"].map(String::from).to_vec();
    let repeat = remove_command(&args).unwrap();
    assert_eq!(repeat, "murmur remove 17 5");
    assert!(unknown_outcome(&repeat).ends_with("repeat exactly: murmur remove 17 5"));
    assert_eq!(remove_command(&["remove".into(), "peer".into()]), None);
    assert_eq!(remove_command(&["leave".into()]), None);
}

// The node's config (MURMUR_CONFIG, else murmur.toml); with MURMUR_TABLES, the application's tables from that file and
// the node and mesh from this one (Config::from_parts).
async fn config() -> Result<Config> {
    let node =
        fs::read_to_string(env::var("MURMUR_CONFIG").unwrap_or_else(|_| "murmur.toml".into()))
            .await?;
    match env::var("MURMUR_TABLES") {
        Ok(tables) => Config::from_parts(&fs::read_to_string(tables).await?, &node),
        Err(_) => Config::from_toml(&node),
    }
}

// murmur operator-key new FILE | public FILE
fn operator_key(args: &[String]) -> Result<()> {
    match args {
        [cmd, file] if cmd == "new" => {
            let pin = murmur::new_operator_key(std::path::Path::new(file))?;
            eprintln!(
                "operator key written to {file}: keep it in a password manager and delete the file. \
                 Pin it in each node's config: cluster.operator_keys = [\"{pin}\"]"
            );
            println!("{pin}");
        }
        [cmd, file] if cmd == "public" => {
            println!(
                "{}",
                OperatorKey::from_text(&std::fs::read_to_string(file)?)?.pin()
            );
        }
        _ => {
            return Err(std::io::Error::other(
                "expected operator-key new <file> | public <file>",
            ));
        }
    }
    Ok(())
}

// Seconds of "90s", "30m", "1h", "2d".
fn duration(text: &str) -> Result<u64> {
    let wrong = || std::io::Error::other("expected a duration like 1h, 30m or 90s");
    let (n, unit) = text.split_at(text.len().saturating_sub(1));
    let n: u64 = n.parse().map_err(|_| wrong())?;
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return Err(wrong()),
    };
    Ok(n * unit)
}

// A key id: 64 hex digits, or a file that holds them.
fn key_id(text: &str) -> Result<Vec<u8>> {
    let hex = if text.len() == 64 {
        text.to_string()
    } else {
        std::fs::read_to_string(text)?
    };
    let key = murmur::from_hex(&hex)?;
    if key.len() != 32 {
        return Err(std::io::Error::other(
            "a node key id is 64 hex digits (murmur node-key public)",
        ));
    }
    Ok(key)
}

// murmur authorize --operator-key FILE --node-pub HEX|FILE --name N --via HOST:PORT=KEYID... [--role R]
//                  [--marker M...] [--mesh M] [--valid 1h] [--out FILE]
// Without --via: an authorization that only sets the role and markers of a member (murmur grant FILE).
async fn authorize(args: &[String]) -> Result<()> {
    let usage = || {
        std::io::Error::other(
            "expected authorize --operator-key FILE --node-pub HEX|FILE --name NAME [--via HOST:PORT=KEYID ...] \
             [--role auto|voter|learner] [--marker LABEL ...] [--mesh MESH] [--valid 1h] [--out FILE] (without \
             --via it only sets the role and markers of a member: murmur grant FILE)",
        )
    };
    let (mut operator, mut node, mut name, mut mesh, mut out) = (None, None, None, None, None);
    let (mut valid, mut via, mut role, mut markers) =
        (3600, Vec::new(), murmur::Role::Auto, Vec::new());
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(usage)?;
        match flag.as_str() {
            "--operator-key" => {
                operator = Some(OperatorKey::from_text(&std::fs::read_to_string(value)?)?)
            }
            "--node-pub" => node = Some(key_id(value)?),
            "--name" => name = Some(value.clone()),
            "--mesh" => mesh = Some(value.clone()),
            "--valid" => valid = duration(value)?,
            "--out" => out = Some(value.clone()),
            "--role" => role = value.parse()?,
            "--marker" => markers.push(value.clone()),
            "--via" => {
                let (addr, key) = value.rsplit_once('=').ok_or_else(usage)?;
                via.push(Contact {
                    addr: addr.to_string(),
                    key: key_id(key)?,
                });
            }
            _ => return Err(usage()),
        }
    }
    let mesh = match mesh {
        Some(mesh) => mesh,
        None => config()
            .await
            .map(|c| c.cluster.mesh)
            .map_err(|_| usage())?,
    };
    let (Some(operator), Some(node), Some(name)) = (operator, node, name) else {
        return Err(usage());
    };
    if via.is_empty() {
        eprintln!(
            "no --via: this authorization joins no node, it only sets the role and markers of a member (murmur grant)"
        );
    }
    markers.sort();
    markers.dedup();
    murmur::check_markers(&markers)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(std::io::Error::other)?
        .as_secs();
    let text = operator
        .authorize(&Grant {
            mesh,
            node,
            name,
            expires: now + valid,
            via,
            role,
            markers,
            issued: now,
        })?
        .to_text()?;
    match out {
        Some(file) => fs::write(file, format!("{text}\n")).await?,
        None => println!("{text}"),
    }
    Ok(())
}
