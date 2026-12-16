use super::*;
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc, watch},
};

const NOTICE: &str = "! joined #work (invited by human(human))";
const LIST_BARRIER: &str = "invite rows forwarded; end of list held";

fn fixture() -> Fixture {
    let mut fixture = Fixture::new();
    fixture.config.channels[0].members = None;
    fixture.config.channels[0].initial_mode = airc::config::InitialChannelMode::Open;
    fixture.config.channels[0].founder = Some("human".into());
    fixture
}

fn write_config(f: &Fixture, server: &RunningServer, port: Option<u16>) -> PathBuf {
    let mut config = f.client(server, "alice");
    config.channels.clear();
    if let Some(port) = port {
        config.port = port;
        // The proxy can drop the old connection simultaneously with reconnect.
        config.regain = true;
    }
    let file = f.dir.path().join("alice.toml");
    write_private(&file, toml::to_string(&config).unwrap().as_bytes()).unwrap();
    file
}

async fn invite(human: &mut client::Connection) {
    invite_as(human, "human", "#work").await;
}

async fn invite_as(human: &mut client::Connection, nick: &str, channel: &str) {
    human
        .outbound
        .send(vec![Message::new("INVITE", ["alice", channel])])
        .await
        .unwrap();
    let reply = next(human, "341").await;
    assert_eq!(reply.params, [nick, "alice", channel]);
}

async fn grant(human: &mut client::Connection) {
    grant_in(human, "#work").await;
}

async fn grant_in(human: &mut client::Connection, channel: &str) {
    human
        .outbound
        .send(vec![Message::new("MODE", [channel, "+I", "*!alice@airc"])])
        .await
        .unwrap();
    loop {
        let mode = next(human, "MODE").await;
        if mode.params.get(1).is_some_and(|mode| mode == "+I") {
            assert_eq!(mode.params, [channel, "+I", "*!alice@airc"]);
            break;
        }
    }
}

fn saved(f: &Fixture) -> serde_json::Value {
    serde_json::from_slice(&fs::read(f.root.join("trial/state.json")).unwrap()).unwrap()
}

async fn wait_joined(f: &Fixture) {
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("channel #work: followed; joined"),
    )
    .await;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Gate {
    OmitListEnd,
    ListEnd,
    InviteReply,
    LegacyCaps,
    RecoveryInvite,
    Offer,
    JoinRequest(&'static str),
    StartupDenial,
    WrongStartupDenial,
    PartRequest,
    JoinReply,
    PartReply,
}

impl Gate {
    fn matches(self, message: &Message) -> bool {
        match self {
            Self::OmitListEnd | Self::ListEnd => message.command == "337",
            Self::InviteReply => message.command == "341",
            Self::LegacyCaps => {
                message.command == "CAP" && message.params.get(1).is_some_and(|verb| verb == "LS")
            }
            Self::RecoveryInvite => {
                message.command == "BATCH"
                    && message.params.first().is_some_and(|id| id.starts_with('-'))
            }
            Self::Offer => message.command == "INVITE" && message.params == ["alice", "#work"],
            Self::JoinRequest(channel) => message.command == "JOIN" && message.params == [channel],
            Self::StartupDenial => message.command == "JOIN" && message.params == ["#extra"],
            Self::WrongStartupDenial => {
                message.command == "473" && message.params.get(1).is_some_and(|p| p == "#extra")
            }
            Self::PartRequest => message.command == "PART" && message.params == ["#work"],
            Self::JoinReply => {
                message.command == "JOIN" && message.prefix.as_deref() == Some("alice!alice@airc")
            }
            Self::PartReply => {
                message.command == "PART" && message.prefix.as_deref() == Some("alice!alice@airc")
            }
        }
    }
}

#[derive(Default)]
struct WireCounts {
    joins: AtomicUsize,
    moderation: AtomicUsize,
}

struct WireGate {
    port: u16,
    caught: mpsc::Receiver<()>,
    decision: watch::Sender<Option<bool>>,
    task: tokio::task::JoinHandle<()>,
    counts: Arc<WireCounts>,
    part_442: Arc<Notify>,
}

impl Drop for WireGate {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn pump(
    rx: impl AsyncRead + Unpin,
    mut tx: impl AsyncWrite + Unpin,
    mut gate: Option<Gate>,
    caught: mpsc::Sender<()>,
    mut decision: watch::Receiver<Option<bool>>,
    counts: Option<Arc<WireCounts>>,
    part_442: Arc<Notify>,
) {
    let mut rx = BufReader::new(rx);
    let mut held_history_end = None;
    while let Ok(Some(line)) = read_line(&mut rx, 4608).await {
        let frame = Message::parse(&line).unwrap();
        if let Some(counts) = &counts {
            if frame.command == "JOIN" {
                counts.joins.fetch_add(1, Ordering::Relaxed);
            }
            if matches!(frame.command.as_str(), "INVITE" | "KICK")
                && frame.tags.contains_key("+airc.dev/control-id")
            {
                counts.moderation.fetch_add(1, Ordering::Relaxed);
            }
        }
        if gate.is_some_and(|gate| gate.matches(&frame)) {
            if gate == Some(Gate::OmitListEnd) {
                gate = None;
                continue;
            }
            if gate == Some(Gate::LegacyCaps) {
                gate = None;
                let mut legacy = frame;
                let caps = legacy.params.last_mut().unwrap();
                *caps = caps
                    .split_whitespace()
                    .filter(|cap| *cap != "airc.dev/invites")
                    .collect::<Vec<_>>()
                    .join(" ");
                if tx
                    .write_all(legacy.encode().unwrap().as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
            if gate == Some(Gate::RecoveryInvite) {
                gate = None;
                held_history_end = Some(line);
                if caught.send(()).await.is_err() {
                    break;
                }
                continue;
            }
            if gate == Some(Gate::WrongStartupDenial) {
                gate = None;
                let mut unrelated = frame.clone();
                unrelated
                    .tags
                    .insert("airc.dev/read-id".into(), "0000000000abcdef".into());
                unrelated.params[2] = "unrelated startup refusal".into();
                if tx
                    .write_all(unrelated.encode().unwrap().as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
                if tx.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                continue;
            }
            if gate == Some(Gate::ListEnd) {
                let mut marker = Message::new("NOTICE", [frame.params[0].as_str(), LIST_BARRIER]);
                marker.prefix = frame.prefix.clone();
                if tx
                    .write_all(marker.encode().unwrap().as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
            gate = None;
            if caught.send(()).await.is_err() {
                break;
            }
            if decision
                .wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|value| *value)
                != Some(true)
            {
                break;
            }
        }
        if tx.write_all(line.as_bytes()).await.is_err() {
            break;
        }
        if counts.is_none()
            && frame.command == "442"
            && frame.tags.contains_key("airc.dev/control-id")
        {
            part_442.notify_one();
        }
        if frame.command == "INVITE"
            && let Some(end) = held_history_end.take()
            && tx.write_all(end.as_bytes()).await.is_err()
        {
            break;
        }
    }
}

#[tokio::test]
async fn an_offer_arriving_during_history_recovery_joins_after_recovery() {
    let mut f = fixture();
    let mut other = f.config.channels[0].clone();
    other.name = "#extra".into();
    f.config.channels.push(other);
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::RecoveryInvite)).await;
    let file = write_config(&f, &server, Some(gate.port));
    let mut config = ClientConfig::load(&file).unwrap();
    config.channels.push("#work".into());
    fs::write(file, toml::to_string(&config).unwrap()).unwrap();

    let mut human = f.client(&server, "human");
    human.channels.push("#extra".into());
    let mut human = client::connect(&human).await.unwrap();
    tokio::join!(f.connect(&server), async {
        await_gate(&mut gate).await;
        human
            .outbound
            .send(vec![Message::new("INVITE", ["alice", "#extra"])])
            .await
            .unwrap();
        assert_eq!(
            next(&mut human, "341").await.params,
            ["human", "alice", "#extra"]
        );
    });
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("channel #extra: followed; joined"),
    )
    .await;
    let read = f.ok(&["read", "trial"]).await;
    assert_eq!(
        read.matches("! joined #extra (invited by human(human))")
            .count(),
        1
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_revoked_offer_gets_one_scoped_473_on_the_saved_follow() {
    let mut f = fixture();
    f.config.channels[0].initial_mode = airc::config::InitialChannelMode::Closed;
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::JoinRequest("#work"))).await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    write_config(&f, &server, Some(gate.port));
    f.connect(&server).await;
    invite(&mut human).await;
    await_gate(&mut gate).await;
    human
        .outbound
        .send(vec![Message::new("MODE", ["#work", "-I", "*!alice@airc"])])
        .await
        .unwrap();
    loop {
        let frame = next(&mut human, "MODE").await;
        if frame.params == ["#work", "-I", "*!alice@airc"] {
            break;
        }
    }
    gate.decision.send(Some(true)).unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("followed; absent") && status.contains("473"),
    )
    .await;
    let read = f.ok(&["read", "trial"]).await;
    assert_eq!(
        read.matches("JOIN refused by server 473").count(),
        1,
        "{read}"
    );
    assert!(!read.contains(NOTICE));
    assert!(saved(&f)["channels"].get("invited_by").is_none());
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_list_end_keeps_known_offers_and_reports_incomplete_discovery() {
    let f = fixture();
    let server = f.start().await;
    let gate = relay(&server, Some(Gate::OmitListEnd)).await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    grant(&mut human).await;
    write_config(&f, &server, Some(gate.port));
    f.connect(&server).await;
    wait_joined(&f).await;
    let read = f.ok(&["read", "trial"]).await;
    assert!(read.contains("Invitation list incomplete"), "{read}");
    assert_eq!(read.matches(NOTICE).count(), 1);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_part_waits_for_the_in_flight_invitation_join() {
    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::JoinReply)).await;
    write_config(&f, &server, Some(gate.port));
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    invite(&mut human).await;
    await_gate(&mut gate).await;
    let stream = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let mut control = BufReader::new(stream);
    control
        .get_mut()
        .write_all(
            concat!(
                "{\"version\":2,\"operation\":{\"op\":\"part\",\"channel\":\"#work\",",
                "\"operation_id\":\"0123456789abcdef0123456789abcdef\"}}\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(50), read_line(&mut control, 4096))
            .await
            .is_err()
    );
    gate.decision.send(Some(true)).unwrap();
    let result = timeout(CLI_BUDGET, read_line(&mut control, 4096))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(response["ok"], true, "{response}");
    assert!(
        response["text"].as_str().unwrap().contains("left #work"),
        "{response}"
    );
    assert_eq!(next(&mut human, "PART").await.params, ["#work"]);
    assert_eq!(saved(&f)["channels"]["followed"], json!([]));
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

async fn relay(server: &RunningServer, gate: Option<Gate>) -> WireGate {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let endpoint = server.address.unwrap();
    let (caught_tx, caught) = mpsc::channel(1);
    let (decision, decision_rx) = watch::channel(None);
    let counts = Arc::new(WireCounts::default());
    let recorded = counts.clone();
    let part_442 = Arc::new(Notify::new());
    let part_reply = part_442.clone();
    let task = tokio::spawn(async move {
        let mut next_gate = gate;
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(remote) = TcpStream::connect(endpoint).await else {
                break;
            };
            let (client_read, client_write) = stream.into_split();
            let (server_read, server_write) = remote.into_split();
            let gate = next_gate.take();
            let outbound = gate.filter(|gate| {
                matches!(
                    gate,
                    Gate::JoinRequest(_) | Gate::StartupDenial | Gate::PartRequest
                )
            });
            let inbound = match gate {
                Some(Gate::StartupDenial) => Some(Gate::WrongStartupDenial),
                _ => gate.filter(|gate| Some(*gate) != outbound),
            };
            tokio::select! {
                _ = pump(client_read, server_write, outbound, caught_tx.clone(), decision_rx.clone(), Some(recorded.clone()), part_reply.clone()) => {},
                _ = pump(server_read, client_write, inbound, caught_tx.clone(), decision_rx.clone(), None, part_reply.clone()) => {},
            }
        }
    });
    WireGate {
        port,
        caught,
        decision,
        task,
        counts,
        part_442,
    }
}

async fn await_gate(gate: &mut WireGate) {
    assert_eq!(
        timeout(CLI_BUDGET, gate.caught.recv()).await.unwrap(),
        Some(())
    );
}

async fn crash(f: &Fixture) {
    let stream = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let pid = stream.peer_cred().unwrap().pid().unwrap();
    assert!(
        tokio::process::Command::new("kill")
            .args(["-KILL", "--", &pid.to_string()])
            .status()
            .await
            .unwrap()
            .success()
    );
    eventually(
        || async { text(&f.cli(&["status", "trial"]).await) },
        |status| status.starts_with("stopped;"),
    )
    .await;
}

#[tokio::test]
async fn invitation_recovers_once_across_save_wire_and_notice_crash_points() {
    for boundary in [
        Some(Gate::Offer),
        Some(Gate::JoinRequest("#work")),
        Some(Gate::JoinReply),
        None,
    ] {
        let f = fixture();
        let server = f.start().await;
        let mut gate = relay(&server, boundary).await;
        write_config(&f, &server, Some(gate.port));
        let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
        f.connect(&server).await;
        invite(&mut human).await;
        if boundary.is_some() {
            await_gate(&mut gate).await;
        } else {
            wait_joined(&f).await;
        }
        let disk = saved(&f);
        match boundary {
            Some(Gate::Offer) => assert_eq!(disk["channels"]["followed"], json!([])),
            Some(Gate::JoinRequest(_) | Gate::JoinReply) => {
                assert_eq!(disk["version"], 6);
                assert_eq!(disk["channels"]["followed"], json!(["#work"]));
                assert_eq!(disk["channels"]["invited_by"]["#work"], "human(human)");
                assert!(!disk.to_string().contains(NOTICE));
            }
            None => {
                assert!(disk["channels"].get("invited_by").is_none());
                assert!(disk.to_string().contains(NOTICE));
            }
            boundary => panic!("unexpected gate {boundary:?}"),
        }
        crash(&f).await;
        let _ = gate.decision.send(Some(false));
        f.connect(&server).await;
        wait_joined(&f).await;
        let read = f.ok(&["read", "trial"]).await;
        assert_eq!(read.matches(NOTICE).count(), 1, "{boundary:?}: {read}");
        assert!(saved(&f)["channels"].get("invited_by").is_none());
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn invitation_save_failure_leaves_the_offer_pending_without_a_join() {
    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::Offer)).await;
    write_config(&f, &server, Some(gate.port));
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    invite(&mut human).await;
    await_gate(&mut gate).await;
    let dir = f.root.join("trial");
    let path = dir.join("state.json");
    let before = dir.join("saved-before-test.json");
    let old = fs::read(&path).unwrap();
    fs::rename(&path, &before).unwrap();
    // Replacing a directory with the temporary state file fails even as root.
    fs::create_dir(&path).unwrap();
    gate.decision.send(Some(true)).unwrap();
    let stopped = timeout(CLI_BUDGET, async {
        while dir.join("client.sock").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    fs::remove_dir(&path).unwrap();
    fs::rename(&before, &path).unwrap();
    stopped.unwrap();
    assert_eq!(gate.counts.joins.load(Ordering::Relaxed), 0);
    assert_eq!(fs::read(&path).unwrap(), old);
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.starts_with("stopped;"),
    )
    .await;
    f.connect(&server).await;
    wait_joined(&f).await;
    assert_eq!(f.ok(&["read", "trial"]).await.matches(NOTICE).count(), 1);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_crash_during_invited_departure_quarantines_the_part() {
    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::PartReply)).await;
    write_config(&f, &server, Some(gate.port));
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    invite(&mut human).await;
    wait_joined(&f).await;
    let (part, ()) = tokio::join!(f.cli(&["part", "trial", "#work"]), async {
        await_gate(&mut gate).await;
        assert_eq!(saved(&f)["channels"]["followed"], json!([]));
        crash(&f).await;
    });
    assert_exit(&part, 1);
    let _ = gate.decision.send(Some(false));
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("won't rejoin automatically") && !status.contains("followed; joined"),
        "{status}"
    );
    invite(&mut human).await;
    wait_joined(&f).await;
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_discovers_offline_invites_and_respects_part_until_a_fresh_offer() {
    let f = fixture();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    write_config(&f, &server, None);
    grant(&mut human).await;
    f.connect(&server).await;
    wait_joined(&f).await;
    let first = f.ok(&["read", "trial"]).await;
    assert_eq!(first.matches(NOTICE).count(), 1, "{first}");
    let disk = saved(&f);
    assert_eq!(disk["version"], 6);
    assert!(disk["channels"].get("invited_by").is_none());
    f.ok(&["part", "trial", "#work"]).await;
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(!status.contains("channel #work: followed"), "{status}");
    let quiet = f.ok(&["read", "trial"]).await;
    assert!(!quiet.contains(NOTICE), "{quiet}");

    invite(&mut human).await;
    wait_joined(&f).await;
    let live = f.ok(&["read", "trial"]).await;
    assert_eq!(live.matches(NOTICE).count(), 1, "{live}");
    human
        .outbound
        .send(vec![Message::new(
            "KICK",
            ["#work", "alice", "fixture departure"],
        )])
        .await
        .unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("won't rejoin automatically") && s.contains("followed; absent"),
    )
    .await;
    invite(&mut human).await;
    wait_joined(&f).await;
    let reinvented = f.ok(&["read", "trial"]).await;
    assert_eq!(reinvented.matches(NOTICE).count(), 1, "{reinvented}");
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    wait_joined(&f).await;
    assert!(!f.ok(&["read", "trial"]).await.contains(NOTICE));
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

async fn event(reader: &mut BufReader<tokio::process::ChildStdout>) -> serde_json::Value {
    let line = timeout(CLI_BUDGET, read_line(reader, 262144))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test]
async fn jsonl_only_joins_on_invitation_for_an_opted_in_v2_stream() {
    let f = fixture();
    let server = f.start().await;
    let config_file = write_config(&f, &server, None);
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    grant(&mut human).await;
    let mut gate = relay(&server, Some(Gate::PartRequest)).await;
    for (version, auto) in [("1", false), ("2", false), ("2", true)] {
        if auto {
            let mut config = ClientConfig::load(&config_file).unwrap();
            config.port = gate.port;
            fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
        }
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"));
        command
            .arg("--config")
            .arg(&config_file)
            .args(["--jsonl", version]);
        if auto {
            command.arg("--auto-join-invites");
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut requests = child.stdin.take().unwrap();
        let mut replies = BufReader::new(child.stdout.take().unwrap());
        let ready = event(&mut replies).await;
        assert_eq!(ready["event"], "ready");
        assert_eq!(
            ready["auto_join_invites"],
            if auto {
                json!(true)
            } else {
                serde_json::Value::Null
            }
        );
        if auto {
            let mut cursor = 0;
            let mut confirmations = 0;
            for id in 1..=12 {
                requests
                    .write_all(
                        format!(
                            "{}\n",
                            json!({
                                "id":id, "op":"read","after":cursor,"limit":200,"wait_ms":500
                            })
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                let page = event(&mut replies).await;
                assert_eq!(page["ok"], true, "{page}");
                cursor = page["result"]["next"].as_u64().unwrap();
                for frame in page["result"]["events"].as_array().unwrap() {
                    if frame["event"] == "invite_join" && frame["state"] == "confirmed" {
                        assert_eq!(frame["text"], NOTICE);
                        assert_eq!(frame["command"], "JOIN");
                        assert_eq!(frame["params"][0], "#work");
                        confirmations += 1;
                    }
                    assert!(!matches!(
                        frame["command"].as_str(),
                        Some("336" | "337" | "INVITE")
                    ));
                }
                if confirmations > 0 {
                    break;
                }
            }
            assert_eq!(confirmations, 1);
            requests
                .write_all(b"{\"id\":50,\"op\":\"join\",\"channel\":\"#work\"}\n")
                .await
                .unwrap();
            let duplicate = event(&mut replies).await;
            assert_eq!(duplicate["ok"], false, "{duplicate}");
            assert!(
                duplicate["error"]
                    .as_str()
                    .unwrap()
                    .contains("already joined"),
                "{duplicate}"
            );
            requests
                .write_all(b"{\"id\":51,\"op\":\"part\",\"channel\":\"#work\"}\n")
                .await
                .unwrap();
            assert_eq!(event(&mut replies).await["ok"], true);
            await_gate(&mut gate).await;
            human
                .outbound
                .send(vec![Message::new(
                    "KICK",
                    ["#work", "alice", "fixture departure"],
                )])
                .await
                .unwrap();
            next(&mut human, "KICK").await;
            let mut departed = false;
            for id in 52..64 {
                requests
                    .write_all(
                        format!(
                            "{}\n",
                            json!({
                                "id":id, "op":"read","after":cursor,"limit":200,"wait_ms":500
                            })
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                let page = event(&mut replies).await;
                assert_eq!(page["ok"], true, "{page}");
                cursor = page["result"]["next"].as_u64().unwrap();
                departed = page["result"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|frame| frame["command"] == "KICK");
                if departed {
                    break;
                }
            }
            assert!(departed);
            gate.decision.send(Some(true)).unwrap();
            timeout(CLI_BUDGET, gate.part_442.notified()).await.unwrap();
            invite(&mut human).await;
            for id in 64..76 {
                requests
                    .write_all(
                        format!(
                            "{}\n",
                            json!({
                                "id":id, "op":"read","after":cursor,"limit":200,"wait_ms":500
                            })
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                let page = event(&mut replies).await;
                assert_eq!(page["ok"], true, "{page}");
                cursor = page["result"]["next"].as_u64().unwrap();
                confirmations += page["result"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|frame| {
                        frame["event"] == "invite_join" && frame["state"] == "confirmed"
                    })
                    .count();
                if confirmations > 1 {
                    break;
                }
            }
            assert_eq!(confirmations, 2);
            assert_eq!(gate.counts.joins.load(Ordering::Relaxed), 2);
        } else {
            // A valid pending grant remains for the opted-in client. A NAMES
            // probe by the joined peer proves neither passive client joined.
            while human.inbound.try_recv().is_ok() {}
            human
                .outbound
                .send(vec![Message::new("NAMES", ["#work"])])
                .await
                .unwrap();
            loop {
                let frame = next(&mut human, "353").await;
                if frame.params[2] == "#work" {
                    assert!(!frame.params[3].contains("alice"), "{frame:?}");
                    break;
                }
            }
            next(&mut human, "366").await;
        }
        requests
            .write_all(b"{\"id\":99,\"op\":\"quit\"}\n")
            .await
            .unwrap();
        assert_eq!(event(&mut replies).await["ok"], true);
        assert!(
            timeout(CLI_BUDGET, child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        if !auto {
            // Handle an old disconnect still being delivered to the server.
            let mut config = ClientConfig::load(&config_file).unwrap();
            config.regain = true;
            fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
        }
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn jsonl_keeps_an_inviter_buffered_before_the_configured_join() {
    jsonl_join_with_queued_offer(true).await;
}

#[tokio::test]
async fn jsonl_keeps_a_queued_inviter_when_an_explicit_join_starts() {
    jsonl_join_with_queued_offer(false).await;
}

async fn jsonl_join_with_queued_offer(configured: bool) {
    let f = fixture();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let mut other = f.client(&server, "human");
    other.nick = "Other".into();
    let mut other = client::connect(&other).await.unwrap();
    let hold = if configured {
        Gate::JoinRequest("#work")
    } else {
        grant(&mut other).await;
        Gate::ListEnd
    };
    let mut gate = relay(&server, Some(hold)).await;
    let file = write_config(&f, &server, Some(gate.port));
    if configured {
        let mut config = ClientConfig::load(&file).unwrap();
        config.channels.push("#work".into());
        fs::write(&file, toml::to_string(&config).unwrap()).unwrap();
    }
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--config")
        .arg(&file)
        .args(["--jsonl", "2", "--auto-join-invites"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut requests = child.stdin.take().unwrap();
    let mut replies = BufReader::new(child.stdout.take().unwrap());
    await_gate(&mut gate).await;
    if configured {
        // Both invites enter this socket before the server sees the held JOIN.
        invite(&mut human).await;
        invite_as(&mut other, "Other", "#work").await;
        gate.decision.send(Some(true)).unwrap();
    }
    let ready = event(&mut replies).await;
    assert_eq!(ready["event"], "ready");
    assert_eq!(ready["auto_join_invites"], true);

    let mut cursor = 0;
    if !configured {
        // This visible marker follows 336 on the same socket. It proves that
        // JSONL enqueued the offer before it receives the explicit JOIN.
        read_through(&mut requests, &mut replies, &mut cursor, |frame| {
            frame["command"] == "NOTICE" && frame["params"][1] == LIST_BARRIER
        })
        .await;
        requests
            .write_all(b"{\"id\":100,\"op\":\"join\",\"channel\":\"#work\"}\n")
            .await
            .unwrap();
        assert_eq!(event(&mut replies).await["ok"], true);
        gate.decision.send(Some(true)).unwrap();
    }
    let events = read_through(&mut requests, &mut replies, &mut cursor, |frame| {
        frame["command"] == "366" && frame["params"][1] == "#work"
    })
    .await;
    let joins = events
        .iter()
        .filter(|frame| frame["command"] == "JOIN" && frame["params"][0] == "#work")
        .collect::<Vec<_>>();
    assert_eq!(joins.len(), 1, "{events:?}");
    let joined = joins[0];
    assert_eq!(joined["event"], "invite_join", "{joined}");
    assert_eq!(joined["state"], "confirmed");
    assert_eq!(joined["channel"], "#work");
    assert_eq!(joined["inviter"], "Other(human)");
    assert_eq!(joined["prefix"], "alice!alice@airc");
    assert!(joined["tags"].is_object(), "{joined}");

    requests
        .write_all(b"{\"id\":101,\"op\":\"quit\"}\n")
        .await
        .unwrap();
    assert_eq!(event(&mut replies).await["ok"], true);
    assert!(
        timeout(CLI_BUDGET, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(gate.counts.joins.load(Ordering::Relaxed), 1);
    server.shutdown().await.unwrap();
}

async fn read_through(
    requests: &mut tokio::process::ChildStdin,
    replies: &mut BufReader<tokio::process::ChildStdout>,
    cursor: &mut u64,
    predicate: impl Fn(&serde_json::Value) -> bool,
) -> Vec<serde_json::Value> {
    let mut observed = Vec::new();
    for id in 0..12 {
        let request = json!({"id": id, "op": "read", "after": *cursor, "wait_ms": 100});
        requests
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let page = event(replies).await;
        assert_eq!(page["ok"], true, "{page}");
        *cursor = page["result"]["next"].as_u64().unwrap();
        observed.extend(page["result"]["events"].as_array().unwrap().iter().cloned());
        if observed.iter().any(&predicate) {
            return observed;
        }
    }
    panic!("expected stream evidence after {observed:?}");
}

fn operator_config(f: &Fixture, server: &RunningServer, port: Option<u16>) -> PathBuf {
    let mut config = f.client(server, "human");
    if let Some(port) = port {
        config.port = port;
        config.regain = true;
    }
    let path = f.dir.path().join("alice.toml");
    write_private(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
    path
}

async fn guest(f: &Fixture, server: &RunningServer) -> client::Connection {
    let mut config = f.client(server, "alice");
    config.nick = "Guest".into();
    config.channels.clear();
    client::connect(&config).await.unwrap()
}

#[tokio::test]
async fn moderation_named_binds_grantee_and_saves_self_kick_before_reply() {
    let f = fixture();
    let server = f.start().await;
    operator_config(&f, &server, None);
    f.connect(&server).await;
    // The target nickname previously belonged to a different account.
    let mut prior = f.client(&server, "human");
    prior.nick = "Guest".into();
    prior.channels.clear();
    let mut prior = client::connect(&prior).await.unwrap();
    prior
        .outbound
        .send(vec![Message::new("NICK", ["Earlier"])])
        .await
        .unwrap();
    assert_eq!(next(&mut prior, "NICK").await.params, ["Earlier"]);
    let mut guest = guest(&f, &server).await;

    let invited = f.ok(&["invite", "trial", "#work", "gUeSt"]).await;
    assert!(
        invited.starts_with("Invited Guest(alice) to #work. operation_id="),
        "{invited}"
    );
    let offer = next(&mut guest, "INVITE").await;
    assert_eq!(offer.params, ["Guest", "#work"]);
    guest
        .outbound
        .send(vec![Message::new("JOIN", ["#work"])])
        .await
        .unwrap();
    assert_eq!(next(&mut guest, "JOIN").await.params, ["#work"]);
    let kicked = f.ok(&["kick", "trial", "#work", "guest"]).await;
    assert!(
        kicked.starts_with("Kicked Guest from #work. operation_id="),
        "{kicked}"
    );
    assert_eq!(
        next(&mut guest, "KICK").await.params[..2],
        ["#work", "Guest"]
    );
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains("channel #work: followed; joined")
    );

    let self_kick = f.ok(&["kick", "trial", "#work", "human"]).await;
    let id = self_kick.trim().split_once("operation_id=").unwrap().1;
    let state = saved(&f);
    assert_eq!(state["version"], 6);
    assert!(
        state["channels"]["quarantine"]["#work"]["reason"]
            .as_str()
            .unwrap()
            .contains("removed by KICK")
    );
    assert!(
        state["channels"]["receipts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|receipt| receipt["operation_id"] == id
                && receipt["nick"] == "human"
                && receipt["outcome"] == "confirmed")
    );
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; absent")
            && status.contains("won't rejoin automatically"),
        "{status}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn moderation_named_lost_confirmation_keeps_the_bound_uncertain_receipt() {
    use airc::agent_session::{Operation, call};

    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::InviteReply)).await;
    operator_config(&f, &server, Some(gate.port));
    f.connect(&server).await;
    let mut guest = guest(&f, &server).await;
    let operation = || Operation::Invite {
        channel: "#work".into(),
        nick: "Guest".into(),
        operation_id: "01111111111111111111111111111111".into(),
    };
    let (reply, ()) = tokio::join!(call(&f.root, "trial", operation()), async {
        await_gate(&mut gate).await;
        assert_eq!(next(&mut guest, "INVITE").await.params, ["Guest", "#work"]);
        assert_eq!(
            saved(&f)["channels"]["pending"]["operation_id"],
            "01111111111111111111111111111111"
        );
        gate.decision.send(Some(false)).unwrap();
    });
    assert!(!reply.unwrap().ok);
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("worker not running"),
    )
    .await;
    f.connect(&server).await;
    let reply = call(&f.root, "trial", operation()).await.unwrap();
    assert!(
        !reply.ok && reply.text.contains("outcome unknown"),
        "{}",
        reply.text
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("invite #work Guest") && status.contains(": uncertain:"),
        "{status}"
    );
    assert!(
        status.contains("channel #work: followed; joined")
            && !status.contains("won't rejoin automatically"),
        "{status}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

async fn jsonl_command(
    requests: &mut tokio::process::ChildStdin,
    replies: &mut BufReader<tokio::process::ChildStdout>,
    request: serde_json::Value,
) -> serde_json::Value {
    requests
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let reply = event(replies).await;
    assert_eq!(reply["id"], request["id"], "{reply}");
    reply
}

fn operator_stream(file: &std::path::Path) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--config")
        .arg(file)
        .args(["--jsonl", "2"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn moderation_jsonl_confirms_and_refuses_without_auto_join() {
    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::InviteReply)).await;
    let config_file = operator_config(&f, &server, Some(gate.port));
    let artifact_origin = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    artifact_origin.set_nonblocking(true).unwrap();
    let mut config = ClientConfig::load(&config_file).unwrap();
    config.artifact_url = Some(format!("http://{}", artifact_origin.local_addr().unwrap()));
    fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
    let upload = f.dir.path().join("upload.txt");
    let download = f.dir.path().join("download.txt");
    fs::write(&upload, b"moderation fixture").unwrap();
    let mut stream = operator_stream(&config_file);
    let mut requests = stream.stdin.take().unwrap();
    let mut replies = BufReader::new(stream.stdout.take().unwrap());
    let ready = event(&mut replies).await;
    assert_eq!(ready["invites"], true);
    assert!(ready.get("auto_join_invites").is_none());
    let mut cursor = 0;
    let mut prior = f.client(&server, "human");
    prior.nick = "Guest".into();
    let prior = client::connect(&prior).await.unwrap();
    read_through(&mut requests, &mut replies, &mut cursor, |frame| {
        frame["command"] == "JOIN" && frame["prefix"] == "Guest!human@airc"
    })
    .await;
    prior
        .outbound
        .send(vec![Message::new("NICK", ["Earlier"])])
        .await
        .unwrap();
    read_through(&mut requests, &mut replies, &mut cursor, |frame| {
        frame["command"] == "NICK"
            && frame["prefix"] == "Guest!human@airc"
            && frame["params"][0] == "Earlier"
    })
    .await;
    let mut guest = guest(&f, &server).await;
    for (id, op, state) in [
        (25, "invite", "confirmed"),
        (26, "kick", "rejected"),
        (27, "kick", "confirmed"),
    ] {
        if id == 27 {
            guest
                .outbound
                .send(vec![Message::new("JOIN", ["#work"])])
                .await
                .unwrap();
            assert_eq!(next(&mut guest, "JOIN").await.params, ["#work"]);
        }
        let pending = jsonl_command(
            &mut requests,
            &mut replies,
            json!({"id":id,"op":op,"channel":"#work","nick":"gUeSt"}),
        )
        .await;
        assert_eq!(pending["result"]["state"], "pending", "{pending}");
        let receipt = pending["result"]["receipt"].as_str().unwrap();
        if op == "invite" {
            await_gate(&mut gate).await;
            for transfer in [
                json!({"id":41,"op":"upload","channel":"#work","path":upload}),
                json!({"id":42,"op":"download","artifact":"123e4567-e89b-42d3-a456-426614174000","path":download}),
            ] {
                let refused = jsonl_command(&mut requests, &mut replies, transfer).await;
                assert_eq!(refused["ok"], false, "{refused}");
                assert_eq!(
                    refused["error"],
                    "not sent: another channel control awaits confirmation"
                );
            }
            assert_eq!(
                artifact_origin.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            assert!(!download.exists());
            assert_eq!(fs::read(&upload).unwrap(), b"moderation fixture");
            gate.decision.send(Some(true)).unwrap();
        }
        let events = read_through(&mut requests, &mut replies, &mut cursor, |frame| {
            frame["receipt"] == receipt
        })
        .await;
        let matches = events
            .iter()
            .filter(|frame| frame["receipt"] == receipt)
            .collect::<Vec<_>>();
        assert_eq!(matches.len(), 1, "{events:?}");
        let outcome = matches[0];
        assert_eq!(outcome["op"], op, "{outcome}");
        assert_eq!(outcome["state"], state, "{outcome}");
        assert_eq!(
            outcome["nick"],
            if state == "rejected" {
                "gUeSt"
            } else {
                "Guest"
            }
        );
        assert_eq!(outcome["channel"], "#work");
        if op == "invite" {
            assert_eq!(outcome["account"], "alice");
            assert_eq!(outcome["target"], "Guest(alice)");
            next(&mut guest, "INVITE").await;
        } else if state == "rejected" {
            assert_eq!(outcome["code"], "441");
        } else {
            assert_eq!(outcome["command"], "KICK");
            assert_eq!(
                next(&mut guest, "KICK").await.params[..2],
                ["#work", "Guest"]
            );
        }
    }
    assert_eq!(
        jsonl_command(&mut requests, &mut replies, json!({"id":99,"op":"quit"})).await["ok"],
        true
    );
    assert!(
        timeout(CLI_BUDGET, stream.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn moderation_jsonl_reports_uncertainty_after_a_lost_reply() {
    moderation_close_reports_uncertainty(None).await;
}

#[tokio::test]
async fn moderation_jsonl_reports_uncertainty_after_truncated_input() {
    moderation_close_reports_uncertainty(Some(b"{\"id\":3")).await;
}

#[tokio::test]
async fn moderation_jsonl_reports_uncertainty_after_invalid_utf8() {
    moderation_close_reports_uncertainty(Some(b"\xff\n")).await;
}

async fn moderation_close_reports_uncertainty(bad_input: Option<&[u8]>) {
    let f = fixture();
    let server = f.start().await;
    let mut guest = guest(&f, &server).await;
    let mut gate = relay(&server, Some(Gate::InviteReply)).await;
    let mut stream = operator_stream(&operator_config(&f, &server, Some(gate.port)));
    let mut requests = stream.stdin.take().unwrap();
    let mut replies = BufReader::new(stream.stdout.take().unwrap());
    assert_eq!(event(&mut replies).await["invites"], true);
    let pending = jsonl_command(
        &mut requests,
        &mut replies,
        json!({"id":1,"op":"invite","channel":"#work","nick":"Guest"}),
    )
    .await;
    assert_eq!(pending["result"]["state"], "pending", "{pending}");
    await_gate(&mut gate).await;
    next(&mut guest, "INVITE").await;
    let refused = jsonl_command(
        &mut requests,
        &mut replies,
        json!({"id":2,"op":"kick","channel":"#work","nick":"Guest"}),
    )
    .await;
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(refused["error"].as_str().unwrap().starts_with("not sent:"));
    if let Some(bad_input) = bad_input {
        // Complete UTF-8 input with bad JSON is an ordinary request error.
        requests.write_all(b"{bad JSON}\n").await.unwrap();
        assert_eq!(
            event(&mut replies).await,
            json!({"id":null,"ok":false,"error":"invalid request"})
        );
        requests.write_all(bad_input).await.unwrap();
        drop(requests);
    } else {
        gate.decision.send(Some(false)).unwrap();
    }
    let closed = event(&mut replies).await;
    assert_eq!(closed["event"], "closed");
    assert_eq!(
        closed["error"],
        if bad_input.is_some() {
            "invalid JSONL input framing"
        } else {
            "IRC disconnected; reconnect explicitly"
        }
    );
    assert_eq!(
        closed["uncertain"],
        json!([{"receipt":pending["result"]["receipt"],"op":"invite","channel":"#work","nick":"Guest"}])
    );
    assert!(
        !timeout(CLI_BUDGET, stream.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(
        timeout(CLI_BUDGET, read_line(&mut replies, 262144))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert_eq!(gate.counts.moderation.load(Ordering::Relaxed), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn moderation_refuses_locally_when_the_capability_is_missing() {
    let f = fixture();
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::LegacyCaps)).await;
    let path = operator_config(&f, &server, Some(gate.port));
    let mut stream = operator_stream(&path);
    let mut requests = stream.stdin.take().unwrap();
    let mut replies = BufReader::new(stream.stdout.take().unwrap());
    assert_eq!(event(&mut replies).await["invites"], false);
    let refused = jsonl_command(
        &mut requests,
        &mut replies,
        json!({"id":1,"op":"invite","channel":"#work","nick":"Guest"}),
    )
    .await;
    assert_eq!(refused["ok"], false);
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains("did not negotiate airc.dev/invites")
    );
    assert_eq!(
        jsonl_command(&mut requests, &mut replies, json!({"id":2,"op":"quit"})).await["ok"],
        true
    );
    assert!(
        timeout(CLI_BUDGET, stream.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );

    gate = relay(&server, Some(Gate::LegacyCaps)).await;
    let mut config = ClientConfig::load(&path).unwrap();
    config.port = gate.port;
    fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    f.connect(&server).await;
    let refused = f.cli(&["kick", "trial", "#work", "Guest"]).await;
    assert!(!refused.status.success());
    assert!(text(&refused).contains("did not negotiate airc.dev/invites"));
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

fn with_extra(mode: airc::config::InitialChannelMode) -> Fixture {
    let mut f = fixture();
    let mut extra = f.config.channels[0].clone();
    extra.name = "#extra".into();
    extra.initial_mode = mode;
    f.config.channels.push(extra);
    f
}

async fn human_in_extra(f: &Fixture, server: &RunningServer) -> client::Connection {
    let mut config = f.client(server, "human");
    config.channels.push("#extra".into());
    client::connect(&config).await.unwrap()
}

async fn mode_seen(peer: &mut client::Connection, params: [&str; 3]) {
    peer.outbound
        .send(vec![Message::new("MODE", params)])
        .await
        .unwrap();
    loop {
        if next(peer, "MODE").await.params == params {
            return;
        }
    }
}

#[tokio::test]
async fn startup_departure_and_refusal_survive_a_later_connection_failure() {
    for kicked in [true, false] {
        let f = with_extra(airc::config::InitialChannelMode::Open);
        let server = f.start().await;
        let mut gate = relay(&server, Some(Gate::JoinRequest("#work"))).await;
        let file = write_config(&f, &server, Some(gate.port));
        let mut human = human_in_extra(&f, &server).await;
        grant_in(&mut human, "#extra").await;
        grant(&mut human).await;
        if !kicked {
            mode_seen(&mut human, ["#extra", "+b", "alice!*@*"]).await;
        }
        let connect = ["connect", "trial", "--config", file.to_str().unwrap()];
        let (failed, ()) = tokio::join!(f.cli(&connect), async {
            await_gate(&mut gate).await;
            if kicked {
                human
                    .outbound
                    .send(vec![Message::new(
                        "KICK",
                        ["#extra", "alice", "fixture departure"],
                    )])
                    .await
                    .unwrap();
            }
            timeout(CLI_BUDGET, async {
                loop {
                    let disk = saved(&f);
                    let channel = &disk["channels"];
                    if (kicked && channel["quarantine"].get("#extra").is_some())
                        || (!kicked && channel["refusals"]["#extra"]["code"] == "474")
                    {
                        assert!(channel["invited_by"].get("#extra").is_none());
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            gate.decision.send(Some(false)).unwrap();
        });
        assert_exit(&failed, 1);
        if !kicked {
            mode_seen(&mut human, ["#extra", "-b", "alice!*@*"]).await;
        }
        f.connect(&server).await;
        let status = f.ok(&["status", "trial"]).await;
        if kicked {
            assert!(
                status
                    .lines()
                    .any(|line| line.starts_with("channel #extra: followed; absent")),
                "{status}"
            );
            assert!(status.contains("won't rejoin automatically"), "{status}");
            let read = f.ok(&["read", "trial"]).await;
            assert_eq!(
                read.matches("! joined #extra (invited by human(human))")
                    .count(),
                1
            );
            invite_as(&mut human, "human", "#extra").await;
            eventually(
                || f.ok(&["status", "trial"]),
                |s| s.contains("channel #extra: followed; joined"),
            )
            .await;
        } else {
            assert!(
                status.contains("channel #extra: followed; joined"),
                "{status}"
            );
            let read = f.ok(&["read", "trial"]).await;
            assert_eq!(
                read.matches("JOIN refused by server 474").count(),
                1,
                "{read}"
            );
            assert!(!read.contains("! joined #extra (invited"), "{read}");
        }
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn startup_ignores_a_stale_473_and_keeps_the_other_join() {
    let f = with_extra(airc::config::InitialChannelMode::Closed);
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::StartupDenial)).await;
    write_config(&f, &server, Some(gate.port));
    let mut human = human_in_extra(&f, &server).await;
    grant_in(&mut human, "#extra").await;
    grant(&mut human).await;
    tokio::join!(f.connect(&server), async {
        await_gate(&mut gate).await;
        mode_seen(&mut human, ["#extra", "-I", "*!alice@airc"]).await;
        gate.decision.send(Some(true)).unwrap();
    });
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #extra: followed; absent"),
        "{status}"
    );
    assert!(
        status.contains("channel #work: followed; joined"),
        "{status}"
    );
    let read = f.ok(&["read", "trial"]).await;
    assert_eq!(
        read.matches("JOIN refused by server 473").count(),
        1,
        "{read}"
    );
    assert!(!read.contains("unrelated startup refusal"), "{read}");
    assert_eq!(read.matches(NOTICE).count(), 1, "{read}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn latest_live_inviter_is_saved_before_confirmation_and_survives_restart() {
    const LATEST: &str = "! joined #work (invited by Other(human))";
    for restart in [false, true] {
        let f = fixture();
        let server = f.start().await;
        let mut gate = relay(&server, Some(Gate::JoinRequest("#work"))).await;
        write_config(&f, &server, Some(gate.port));
        let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
        let mut other = f.client(&server, "human");
        other.nick = "Other".into();
        let mut other = client::connect(&other).await.unwrap();
        f.connect(&server).await;
        invite(&mut human).await;
        await_gate(&mut gate).await;
        invite_as(&mut other, "Other", "#work").await;
        timeout(CLI_BUDGET, async {
            while saved(&f)["channels"]["invited_by"]["#work"] != "Other(human)" {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        if restart {
            crash(&f).await;
            let _ = gate.decision.send(Some(false));
            // Consume the server offer from a sibling before the named restart.
            let mut sibling = f.client(&server, "alice");
            sibling.nick = "Sibling".into();
            let _sibling = client::connect(&sibling).await.unwrap();
            f.connect(&server).await;
        } else {
            gate.decision.send(Some(true)).unwrap();
        }
        wait_joined(&f).await;
        let read = f.ok(&["read", "trial"]).await;
        assert_eq!(read.matches(LATEST).count(), 1, "{read}");
        assert!(!read.contains(NOTICE), "{read}");
        assert_eq!(
            gate.counts.joins.load(Ordering::Relaxed),
            if restart { 2 } else { 1 }
        );
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_late_offer_for_a_saved_startup_follow_gets_one_notice() {
    let f = with_extra(airc::config::InitialChannelMode::Open);
    let server = f.start().await;
    let mut gate = relay(&server, Some(Gate::JoinRequest("#extra"))).await;
    let file = write_config(&f, &server, Some(gate.port));
    let mut config = ClientConfig::load(&file).unwrap();
    config.channels = vec!["#extra".into(), "#work".into()];
    fs::write(file, toml::to_string(&config).unwrap()).unwrap();
    let mut human = human_in_extra(&f, &server).await;
    tokio::join!(f.connect(&server), async {
        await_gate(&mut gate).await;
        invite(&mut human).await;
        gate.decision.send(Some(true)).unwrap();
    });
    wait_joined(&f).await;
    let read = f.ok(&["read", "trial"]).await;
    assert_eq!(read.matches(NOTICE).count(), 1, "{read}");
    assert_eq!(gate.counts.joins.load(Ordering::Relaxed), 2);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invitation_wakes_once_in_messages_and_mentions_modes() {
    for wake in ["messages", "mentions"] {
        let f = fixture();
        let server = f.start().await;
        write_config(&f, &server, None);
        let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
        f.connect(&server).await;
        f.ok(&["read", "trial"]).await;
        let wait_args = ["wait", "trial", "--wake", wake, "--timeout", "8"];
        let (woke, ()) = tokio::join!(f.ok(&wait_args), async {
            eventually(
                || f.ok(&["status", "trial"]),
                |status| status.contains(&format!("waiter: armed wake={wake}")),
            )
            .await;
            invite(&mut human).await;
        });
        assert!(woke.contains("Unread events available"), "{woke}");
        let read = f.ok(&["read", "trial"]).await;
        assert_eq!(read.matches(NOTICE).count(), 1, "{read}");
        assert_idle(
            &f.cli(&["wait", "trial", "--wake", wake, "--timeout", "0"])
                .await,
        );
        f.ok(&["disconnect", "trial"]).await;
        f.connect(&server).await;
        assert_idle(
            &f.cli(&["wait", "trial", "--wake", wake, "--timeout", "0"])
                .await,
        );
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn discovery_confirms_128_pending_offers_at_startup() {
    let mut f = fixture();
    let channel = f.config.channels[0].clone();
    f.config.channels = (0..128)
        .map(|index| Channel {
            name: format!("#p{index:03}"),
            ..channel.clone()
        })
        .collect();
    let server = f.start().await;
    let mut human = f.client(&server, "human");
    human.channels.clear();
    let mut human = client::connect(&human).await.unwrap();
    for channel in &f.config.channels {
        human
            .outbound
            .send(vec![Message::new("JOIN", [&channel.name])])
            .await
            .unwrap();
        next(&mut human, "366").await;
        grant_in(&mut human, &channel.name).await;
    }
    write_config(&f, &server, None);
    f.connect(&server).await;
    let disk = saved(&f);
    assert_eq!(disk["channels"]["followed"].as_array().unwrap().len(), 128);
    assert_eq!(
        disk["channels"]["membership"].as_object().unwrap().len(),
        128
    );
    assert!(disk["channels"].get("invited_by").is_none());
    assert_eq!(
        disk["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| {
                event["text"]
                    .as_str()
                    .is_some_and(|line| line.starts_with("! joined #p"))
            })
            .count(),
        128
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}
