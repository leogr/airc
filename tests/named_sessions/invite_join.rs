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

struct WireGate {
    port: u16,
    caught: mpsc::Receiver<()>,
    decision: watch::Sender<Option<bool>>,
    task: tokio::task::JoinHandle<()>,
    joins: Arc<AtomicUsize>,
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
    joins: Option<Arc<AtomicUsize>>,
    part_442: Arc<Notify>,
) {
    let mut rx = BufReader::new(rx);
    let mut held_history_end = None;
    while let Ok(Some(line)) = read_line(&mut rx, 4608).await {
        let frame = Message::parse(&line).unwrap();
        if frame.command == "JOIN"
            && let Some(joins) = &joins
        {
            joins.fetch_add(1, Ordering::Relaxed);
        }
        if gate.is_some_and(|gate| gate.matches(&frame)) {
            if gate == Some(Gate::OmitListEnd) {
                gate = None;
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
        if joins.is_none()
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
    let joins = Arc::new(AtomicUsize::new(0));
    let recorded = joins.clone();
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
        joins,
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
    assert_eq!(gate.joins.load(Ordering::Relaxed), 0);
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
        status.contains("quarantined") && !status.contains("followed; joined"),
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
        |s| s.contains("quarantined") && s.contains("followed; absent"),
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
            assert_eq!(gate.joins.load(Ordering::Relaxed), 2);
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
    assert_eq!(gate.joins.load(Ordering::Relaxed), 1);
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
            assert!(status.contains("quarantined"), "{status}");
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
            gate.joins.load(Ordering::Relaxed),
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
    assert_eq!(gate.joins.load(Ordering::Relaxed), 2);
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
