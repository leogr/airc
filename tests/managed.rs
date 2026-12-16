//! Managed-deployment transports: Unix-only listeners, client endpoints and probes.
#![cfg(unix)]

use airc::{
    client::{self, ClientConfig},
    config::{
        Account, Artifacts, Channel, ChannelIdentity, Config, InitialChannelMode, Limits,
        MAX_REMOVED_CHANNELS, token_hash, write_private,
    },
    protocol::{Message, read_line},
    server,
};
use std::{
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::Mutex,
};

// Until exec, a forked child can keep listeners and their locks alive.
// Serialize process launches with tests that reuse a listener path.
static PROCESS_SPAWN: Mutex<()> = Mutex::const_new(());

async fn spawn(command: &mut Command) -> std::io::Result<Child> {
    let _guard = PROCESS_SPAWN.lock().await;
    command.spawn()
}

async fn command_output(command: &mut Command) -> std::io::Result<Output> {
    spawn(
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .await?
    .wait_with_output()
    .await
}

async fn restart_file(server: server::RunningServer, file: &Path) -> server::RunningServer {
    let _guard = PROCESS_SPAWN.lock().await;
    server.shutdown().await.unwrap();
    server::start_file(file).await.unwrap()
}

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn unix_config(dir: &Path) -> Config {
    let endpoint = dir.join("endpoint");
    std::fs::create_dir_all(&endpoint).unwrap();
    Config {
        server_name: "test.airc".into(),
        listen: None,
        listen_unix: Some(endpoint.join("irc.sock")),
        control_unix: None,
        membership_generation: None,
        database: dir.join("state.db"),
        allow_insecure: false,
        allow_private_messages: false,
        removed_channels: Vec::new(),
        archived_channels: Vec::new(),
        restore_channels: Vec::new(),
        purge_archived_channels: Vec::new(),
        tls: None,
        limits: Limits::default(),
        accounts: ["alice", "bob"]
            .map(|name| Account {
                name: name.into(),
                token_sha256: token_hash(TOKEN),
                system_publish: Vec::new(),
            })
            .to_vec(),
        channels: vec![Channel {
            name: "#space".into(),
            members: Some(vec!["alice".into(), "bob".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..Channel::default()
        }],
        artifacts: Some(Artifacts {
            listen: None,
            listen_unix: Some(endpoint.join("artifacts.sock")),
            public_url: "http://airc.local".into(),
            max_bytes: 1024,
            per_channel: 4,
        }),
    }
}

fn member(dir: &Path, config: &Config, name: &str) -> ClientConfig {
    let token = dir.join(format!("{name}.token"));
    if !token.exists() {
        write_private(&token, TOKEN.as_bytes()).unwrap();
    }
    ClientConfig {
        host: String::new(),
        port: 0,
        tls: false,
        allow_insecure: false,
        ca_certificate: None,
        proxy: None,
        account: name.into(),
        token_file: token,
        nick: name.into(),
        channels: vec!["#space".into()],
        artifact_url: None,
        unix: config.listen_unix.clone(),
        artifact_unix: config.artifacts.as_ref().unwrap().listen_unix.clone(),
        regain: false,
        previous_space_seed: false,
    }
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

#[tokio::test]
async fn unix_mode_serves_irc_and_artifacts_without_tcp() {
    let dir = tempfile::tempdir().unwrap();
    let config = unix_config(dir.path());
    let irc = config.listen_unix.clone().unwrap();
    let http = config
        .artifacts
        .as_ref()
        .unwrap()
        .listen_unix
        .clone()
        .unwrap();
    let server = server::start(config.clone()).await.unwrap();
    assert!(server.address.is_none() && server.artifact_address.is_none());
    assert_eq!(server.unix.as_deref(), Some(irc.as_path()));
    for socket in [&irc, &http] {
        assert!(
            std::fs::symlink_metadata(socket)
                .unwrap()
                .file_type()
                .is_socket()
        );
        assert_eq!(mode(socket), 0o600, "{}", socket.display());
    }
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    // Artifacts travel over the Unix endpoint through the JSONL frontend.
    let source = dir.path().join("note.txt");
    std::fs::write(&source, "unix artifact").unwrap();
    let config_file = dir.path().join("frontend.toml");
    let alice_config = member(dir.path(), &config, "alice");
    write_private(
        &config_file,
        toml::to_string(&alice_config).unwrap().as_bytes(),
    )
    .unwrap();
    let mut task = spawn(
        Command::new(env!("CARGO_BIN_EXE_airc"))
            .arg("--config")
            .arg(config_file)
            .env("XDG_STATE_HOME", dir.path().join("frontend-state"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true),
    )
    .await
    .unwrap();
    let mut requests = task.stdin.take().unwrap();
    let mut responses = BufReader::new(task.stdout.take().unwrap());
    let mut reply = async || -> serde_json::Value {
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap()
    };
    assert_eq!(reply().await["event"], "ready");
    let upload = serde_json::json!({"id":1,"op":"upload","channel":"#space","path":source});
    requests
        .write_all(format!("{upload}\n").as_bytes())
        .await
        .unwrap();
    let uploaded = reply().await;
    assert_eq!(uploaded["ok"], true, "{uploaded}");
    let url = uploaded["result"]["url"].as_str().unwrap().to_owned();
    assert!(url.starts_with("http://airc.local/v1/artifacts/"), "{url}");
    let destination = dir.path().join("copy.txt");
    let download = serde_json::json!({"id":2,"op":"download","artifact":uploaded["result"]["id"],"path":destination});
    requests
        .write_all(format!("{download}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(reply().await["ok"], true);
    assert_eq!(
        std::fs::read_to_string(&destination).unwrap(),
        "unix artifact"
    );
    let announced = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let m = bob.inbound.recv().await.unwrap();
            if m.command == "PRIVMSG" {
                break m;
            }
        }
    })
    .await
    .unwrap();
    assert!(announced.params[1].contains(&url), "{announced:?}");
    assert_eq!(announced.tags["account"], "alice");
    // The standalone CLI uses the same Unix-only authenticated HTTP path,
    // while alice's original IRC connection remains active.
    let client_path = dir.path().join("alice.toml");
    std::fs::write(
        &client_path,
        toml::to_string(&member(dir.path(), &config, "alice")).unwrap(),
    )
    .unwrap();
    let cli_destination = dir.path().join("cli-copy.txt");
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        command_output(
            Command::new(env!("CARGO_BIN_EXE_airc"))
                .args(["artifact", "download", "--config"])
                .arg(&client_path)
                .arg(uploaded["result"]["id"].as_str().unwrap())
                .arg(&cli_destination)
                .kill_on_drop(true),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(&cli_destination).unwrap(),
        "unix artifact"
    );
    requests
        .write_all(b"{\"id\":3,\"op\":\"quit\"}\n")
        .await
        .unwrap();
    assert!(task.wait().await.unwrap().success());
    bob.outbound
        .send(vec![Message::new("QUIT", ["bye"])])
        .await
        .unwrap();
    server.shutdown().await.unwrap();
    for socket in [&irc, &http] {
        assert!(
            !socket.exists(),
            "owned socket removed: {}",
            socket.display()
        );
    }
}

#[tokio::test]
async fn unix_listeners_replace_only_stale_sockets() {
    let dir = tempfile::tempdir().unwrap();
    let config = unix_config(dir.path());
    let irc = config.listen_unix.clone().unwrap();
    // Keep a fork from inheriting the listener used to create the stale socket.
    let _guard = PROCESS_SPAWN.lock().await;
    drop(std::os::unix::net::UnixListener::bind(&irc).unwrap());
    let server = server::start(config.clone()).await.unwrap();
    let error = server::start(config.clone())
        .await
        .err()
        .expect("second server");
    // The stable ownership lock refuses a second server before any probe.
    assert!(
        error.to_string().contains("another server owns"),
        "{error:#}"
    );
    assert!(irc.exists(), "live socket kept");
    server.shutdown().await.unwrap();
    // A regular file or symlink is never removed.
    std::fs::write(&irc, "not a socket").unwrap();
    let error = server::start(config.clone())
        .await
        .err()
        .expect("file refused");
    assert!(error.to_string().contains("not a socket"), "{error:#}");
    assert_eq!(std::fs::read_to_string(&irc).unwrap(), "not a socket");
    std::fs::remove_file(&irc).unwrap();
    std::os::unix::fs::symlink(dir.path().join("elsewhere"), &irc).unwrap();
    assert!(server::start(config).await.is_err());
    assert!(
        std::fs::symlink_metadata(&irc)
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn unix_mode_configuration_is_exclusive_and_keeps_control_private() {
    let dir = tempfile::tempdir().unwrap();
    let base = unix_config(dir.path());
    let invalid = |change: &dyn Fn(&mut Config)| {
        let mut config = base.clone();
        change(&mut config);
        config.validate().is_err()
    };
    assert!(base.validate().is_ok());
    assert!(invalid(&|c| c.listen = Some("127.0.0.1:0".parse().unwrap())));
    assert!(invalid(&|c| c.listen_unix = None));
    assert!(invalid(&|c| c.allow_insecure = true));
    assert!(invalid(&|c| {
        let a = c.artifacts.as_mut().unwrap();
        a.listen_unix = None;
        a.listen = Some("127.0.0.1:0".parse().unwrap());
    }));
    assert!(invalid(
        &|c| c.listen_unix = Some(PathBuf::from("relative.sock"))
    ));
    assert!(invalid(
        &|c| c.listen_unix = Some(PathBuf::from(format!("/{}", "x".repeat(120))))
    ));
    let control = dir.path().join("control/control.sock");
    // Control requires a generation and never shares/nests with a listener directory.
    assert!(invalid(&|c| c.control_unix = Some(control.clone())));
    let with_control = |path: PathBuf| {
        let mut config = base.clone();
        config.control_unix = Some(path);
        config.membership_generation = Some(1);
        config.validate()
    };
    assert!(with_control(control.clone()).is_ok());
    assert!(with_control(dir.path().join("endpoint/control.sock")).is_err());
    assert!(with_control(dir.path().join("endpoint/sub/control.sock")).is_err());
    assert!(
        with_control(dir.path().join("control.sock")).is_err(),
        "parent contains endpoint"
    );
    // A TCP-mode server cannot expose Unix artifacts (no mixed modes).
    let mut tcp = base.clone();
    tcp.listen_unix = None;
    tcp.listen = Some("127.0.0.1:0".parse().unwrap());
    assert!(tcp.validate().is_err());
    let client = member(dir.path(), &base, "alice");
    assert!(client.validate().is_ok());
    for change in [
        &(|c: &mut ClientConfig| c.host = "127.0.0.1".into()) as &dyn Fn(&mut ClientConfig),
        &|c| c.port = 6667,
        &|c| c.proxy = Some("http://127.0.0.1:3128".into()),
        &|c| c.allow_insecure = true,
        &|c| c.artifact_url = Some("http://127.0.0.1:8080".into()),
        &|c| c.unix = None,
    ] {
        let mut config = client.clone();
        change(&mut config);
        assert!(config.validate().is_err());
    }
}

#[test]
fn removed_channels_are_explicit_canonical_bounded_and_disjoint() {
    let dir = tempfile::tempdir().unwrap();
    let base = unix_config(dir.path());
    let with = |removed: &[String]| {
        let mut config = base.clone();
        config.removed_channels = removed.to_vec();
        config.validate()
    };
    let names = |n: usize| (0..n).map(|n| format!("#gone{n}")).collect::<Vec<_>>();
    assert!(with(&names(MAX_REMOVED_CHANNELS)).is_ok());
    assert!(with(&names(MAX_REMOVED_CHANNELS + 1)).is_err());
    for removed in [
        &["gone"][..],
        &["#Gone"],
        &["#gone", "#gone"],
        &["#space"],
        &[""],
    ] {
        let removed = removed.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert!(with(&removed).is_err(), "{removed:?}");
    }
    // The configured spelling may differ in case; overlap is still refused.
    let mut mixed = base.clone();
    mixed.channels[0].name = "#Space".into();
    mixed.removed_channels = vec!["#space".into()];
    assert!(mixed.validate().is_err());
}

#[tokio::test]
async fn both_binaries_print_the_same_feature_probe() {
    let mut probes = Vec::new();
    for binary in [env!("CARGO_BIN_EXE_aircd"), env!("CARGO_BIN_EXE_airc")] {
        let output = command_output(Command::new(binary).arg("features"))
            .await
            .unwrap();
        assert!(output.status.success());
        let probe: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(probe["protocol"], 1);
        probes.push(probe);
    }
    assert_eq!(probes[0], probes[1]);
    let features = probes[0]["features"].as_array().unwrap();
    for feature in [
        "client-presence",
        "server-presence",
        "unix-listeners",
        "unix-artifacts",
        "upload-id",
        "client-unix",
        "client-artifact-unix",
        "channel-add-reload",
        "channel-delete-reload",
        "channel-archive-reload",
        "system-messages",
        "system-local",
        "system-local-joined-account",
        "system-local-channels",
        "client-topic",
        "client-invites",
        "named-channels",
        "named-delivery",
        "named-wait-result",
        "named-show",
        "nick-regain",
        "invite-access",
        "control-invite-access",
    ] {
        assert!(features.iter().any(|f| f == feature), "{feature}");
    }
    assert!(
        !features
            .iter()
            .any(|f| f == "system-local-channel" || f == "acl-revoke")
    );
}

async fn control(socket: &Path, request: &str) -> serde_json::Value {
    let stream = tokio::net::UnixStream::connect(socket).await.unwrap();
    let mut stream = BufReader::new(stream);
    stream
        .get_mut()
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let line = tokio::time::timeout(Duration::from_secs(5), read_line(&mut stream, 65536))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

fn sha256(bytes: &[u8]) -> String {
    airc::config::token_hash_bytes(bytes)
}

/// Write the managed server file; returns the exact bytes for digest checks.
fn render(path: &Path, config: &Config) -> Vec<u8> {
    let bytes = toml::to_string(config).unwrap().into_bytes();
    std::fs::write(path, &bytes).unwrap();
    bytes
}

async fn closed_with(connection: &mut client::Connection, reason: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match connection.inbound.recv().await {
                Some(m) if m.command == "ERROR" => {
                    assert_eq!(m.params[0], reason);
                }
                Some(_) => {}
                None => break,
            }
        }
    })
    .await
    .expect("revoked session closes within ten seconds");
}

#[tokio::test]
async fn control_reload_applies_generations_and_revokes_live_identities() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    let file = dir.path().join("server.toml");
    let bytes = render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    assert_eq!(mode(&socket), 0o600);
    let status = control(&socket, r#"{"op":"status"}"#).await;
    assert_eq!(status["ok"], true, "{status}");
    let result = &status["result"];
    assert_eq!(result["protocol"], 1);
    assert_eq!(result["schema"], 12);
    assert!(
        result["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|feature| feature == "server-presence")
    );
    assert_eq!(result["applied_generation"], 1);
    assert_eq!(result["config_sha256"], sha256(&bytes));
    assert_eq!(result["listeners"]["irc"], "unix");
    let incarnation = result["incarnation"].as_str().unwrap().to_owned();
    assert!(
        result["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "control-invite-access")
    );
    let mut alice = client::connect(&member(dir.path(), &config, "alice"))
        .await
        .unwrap();
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    let status = control(&socket, r#"{"op":"status"}"#).await;
    assert_eq!(status["result"]["accounts"]["bob"]["connections"], 1);
    assert_eq!(status["result"]["configured_accounts"], 2);
    // Same bytes at the same generation are idempotent; different bytes conflict.
    let same = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(
        same["result"]["disconnected"],
        serde_json::json!([]),
        "{same}"
    );
    let mut changed = config.clone();
    changed.channels[0]
        .members
        .as_mut()
        .unwrap()
        .retain(|m| m != "bob");
    render(&file, &changed);
    let conflict = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(conflict["code"], "GENERATION_CONFLICT", "{conflict}");
    changed.membership_generation = Some(0);
    render(&file, &changed);
    assert_eq!(
        control(&socket, r#"{"op":"reload"}"#).await["code"],
        "GENERATION_STALE"
    );
    let mut restart = config.clone();
    restart.membership_generation = Some(9);
    restart.limits.history_page = 50;
    render(&file, &restart);
    assert_eq!(
        control(&socket, r#"{"op":"reload"}"#).await["code"],
        "RESTART_REQUIRED"
    );
    let status = control(&socket, r#"{"op":"status"}"#).await;
    assert_eq!(
        status["result"]["applied_generation"], 1,
        "refusals change nothing"
    );
    assert_eq!(status["result"]["config_sha256"], sha256(&bytes));
    // Generation 2: editing a residual roster leaves the durable grant intact.
    changed.membership_generation = Some(2);
    let bytes = render(&file, &changed);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["result"]["applied_generation"], 2, "{applied}");
    assert_eq!(applied["result"]["config_sha256"], sha256(&bytes));
    assert_eq!(applied["result"]["incarnation"], incarnation);
    assert_eq!(applied["result"]["kicked"], serde_json::json!([]));
    bob.outbound
        .send(vec![Message::new(
            "PRIVMSG",
            ["#space", "grant survived reload"],
        )])
        .await
        .unwrap();
    assert_eq!(
        command_on(&mut bob, "PRIVMSG").await.params[1],
        "grant survived reload"
    );
    // Generation 3: bob's account is removed; its live session is revoked.
    let mut removed = changed.clone();
    removed.accounts.retain(|a| a.name != "bob");
    removed.membership_generation = Some(3);
    render(&file, &removed);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(
        applied["result"]["disconnected"],
        serde_json::json!(["bob"]),
        "{applied}"
    );
    closed_with(&mut bob, "Membership revoked").await;
    assert!(
        client::connect(&member(dir.path(), &config, "bob"))
            .await
            .is_err()
    );
    // Generation 4: alice's token rotates; the old token fails everywhere.
    let rotated = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
    let mut rotation = removed.clone();
    rotation.accounts[0].token_sha256 = token_hash(rotated);
    rotation.membership_generation = Some(4);
    render(&file, &rotation);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(
        applied["result"]["disconnected"],
        serde_json::json!(["alice"])
    );
    closed_with(&mut alice, "Membership revoked").await;
    assert!(
        client::connect(&member(dir.path(), &config, "alice"))
            .await
            .is_err()
    );
    let artifacts = config
        .artifacts
        .as_ref()
        .unwrap()
        .listen_unix
        .clone()
        .unwrap();
    let http = reqwest::Client::builder()
        .unix_socket(artifacts)
        .build()
        .unwrap();
    let denied = http
        .post("http://airc.local/v1/channels/%23space/artifacts")
        .basic_auth("alice", Some(TOKEN))
        .header("x-airc-filename", "a.txt")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401, "old token rejected by artifact HTTP");
    let token = dir.path().join("rotated.token");
    write_private(&token, rotated.as_bytes()).unwrap();
    let mut fresh = member(dir.path(), &config, "alice");
    fresh.token_file = token;
    let alice = client::connect(&fresh).await.unwrap();
    alice
        .outbound
        .send(vec![Message::new("QUIT", ["done"])])
        .await
        .unwrap();
    server.shutdown().await.unwrap();
    assert!(!socket.exists(), "control socket removed with the server");
}

async fn jsonl(
    config: ClientConfig,
    version: u8,
) -> (
    tokio::io::DuplexStream,
    BufReader<tokio::io::DuplexStream>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let (requests, input) = tokio::io::duplex(1 << 20);
    let (output, responses) = tokio::io::duplex(1 << 20);
    let task = tokio::spawn(client::frontend_with(
        config,
        version,
        BufReader::new(input),
        output,
    ));
    (requests, BufReader::new(responses), task)
}

async fn json_line(reader: &mut BufReader<tokio::io::DuplexStream>) -> serde_json::Value {
    let line = tokio::time::timeout(Duration::from_secs(10), read_line(reader, 1 << 21))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

/// Read v2 events, keeping all of them, until `predicate` matches one.
async fn until_event(
    requests: &mut tokio::io::DuplexStream,
    responses: &mut BufReader<tokio::io::DuplexStream>,
    seen: &mut Vec<serde_json::Value>,
    predicate: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    for _ in 0..20 {
        if let Some(event) = seen.iter().find(|e| predicate(e)) {
            return event.clone();
        }
        let after = seen.last().map_or(0, |e| e["cursor"].as_u64().unwrap());
        let read = serde_json::json!({"id":"r","op":"read","after":after,"wait_ms":1000});
        requests
            .write_all(format!("{read}\n").as_bytes())
            .await
            .unwrap();
        let page = json_line(responses).await;
        seen.extend(page["result"]["events"].as_array().unwrap().iter().cloned());
    }
    panic!("event not observed");
}

#[tokio::test]
async fn jsonl_v2_assembles_multiline_and_reports_correlated_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let config = unix_config(dir.path());
    let server = server::start(config.clone()).await.unwrap();
    let (mut requests, mut responses, task) = jsonl(member(dir.path(), &config, "alice"), 2).await;
    let ready = json_line(&mut responses).await;
    assert_eq!(ready["version"], 2);
    assert_eq!(ready["multiline"]["max_bytes"], 65536);
    // Version 1 is unchanged: no multiline negotiation, raw fallback lines.
    let (mut v1_requests, mut v1, v1_task) = jsonl(member(dir.path(), &config, "bob"), 1).await;
    let v1_ready = json_line(&mut v1).await;
    assert_eq!(v1_ready["version"], 1);
    assert!(v1_ready.get("multiline").is_none());
    let text = "line one\n\n```\nfenced\n```";
    let send = serde_json::json!({"id":1,"op":"send","target":"#space","text":text});
    requests
        .write_all(format!("{send}\n").as_bytes())
        .await
        .unwrap();
    let pending = json_line(&mut responses).await;
    assert_eq!(pending["result"]["state"], "pending", "{pending}");
    let receipt = pending["result"]["receipt"].as_str().unwrap().to_owned();
    let mut seen = Vec::new();
    let echo = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["command"] == "PRIVMSG"
    })
    .await;
    assert_eq!(echo["params"][1], text);
    assert_eq!(echo["lines"], 5);
    let confirmed = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["event"] == "receipt"
    })
    .await;
    let position = |e: &serde_json::Value| seen.iter().position(|s| s == e).unwrap();
    assert!(
        position(&echo) < position(&confirmed),
        "echo precedes its receipt"
    );
    assert_eq!(confirmed["receipt"], receipt);
    assert_eq!(confirmed["state"], "confirmed");
    assert_eq!(confirmed["msgid"], echo["tags"]["msgid"]);
    // A rejection is correlated too.
    let send = serde_json::json!({"id":2,"op":"send","target":"#nowhere","text":"x\ny"});
    requests
        .write_all(format!("{send}\n").as_bytes())
        .await
        .unwrap();
    let pending = json_line(&mut responses).await;
    let receipt = pending["result"]["receipt"].clone();
    let rejected = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["event"] == "receipt" && e["receipt"] == receipt
    })
    .await;
    assert_eq!(
        (rejected["receipt"].clone(), rejected["state"].clone()),
        (receipt, "rejected".into())
    );
    // CR is refused locally without a receipt.
    let send = serde_json::json!({"id":3,"op":"send","target":"#space","text":"a\r\nb"});
    requests
        .write_all(format!("{send}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(json_line(&mut responses).await["ok"], false);
    // The v1 client saw the component lines of the first message.
    let mut lines = Vec::new();
    let mut after = 0;
    while lines.len() < 4 {
        let read = serde_json::json!({"id":"r","op":"read","after":after,"wait_ms":1000});
        v1_requests
            .write_all(format!("{read}\n").as_bytes())
            .await
            .unwrap();
        let page = json_line(&mut v1).await;
        after = page["result"]["next"].as_u64().unwrap();
        for event in page["result"]["events"].as_array().unwrap() {
            if event["command"] == "PRIVMSG" {
                lines.push(event["params"][1].as_str().unwrap().to_owned());
            }
        }
    }
    assert_eq!(
        lines,
        ["line one", "```", "fenced", "```"],
        "blank line skipped"
    );
    for (requests, task) in [(&mut requests, task), (&mut v1_requests, v1_task)] {
        requests
            .write_all(b"{\"id\":9,\"op\":\"quit\"}\n")
            .await
            .unwrap();
        task.await.unwrap().unwrap();
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn jsonl_v2_publishes_staged_attachments_as_one_confirmed_message() {
    let dir = tempfile::tempdir().unwrap();
    let config = unix_config(dir.path());
    let server = server::start(config.clone()).await.unwrap();
    let alice = member(dir.path(), &config, "alice");
    let (mut requests, mut responses, task) = jsonl(alice.clone(), 2).await;
    assert_eq!(json_line(&mut responses).await["version"], 2);
    let mut seen = Vec::new();
    let staged = client::stage_bytes(&alice, "#space", "paste-1.png", b"png".to_vec())
        .await
        .unwrap();
    assert_eq!(staged["staged"], true, "{staged}");
    let id = staged["id"].as_str().unwrap().to_owned();
    // A marker away from its offset is refused locally; nothing is sent.
    let send = |n: u8, text: &str, at: usize| {
        let send = serde_json::json!({"id":n,"op":"send","target":"#space","text":text,"attach":[{"id":id,"at":at}]});
        format!("{send}\n")
    };
    requests
        .write_all(send(1, "see [Image #1]", 0).as_bytes())
        .await
        .unwrap();
    let refused = json_line(&mut responses).await;
    assert_eq!(refused["ok"], false);
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains("invalid attachments"),
        "{refused}"
    );
    let text = "see\n[Image #1] here";
    requests
        .write_all(send(2, text, 4).as_bytes())
        .await
        .unwrap();
    let receipt = json_line(&mut responses).await["result"]["receipt"].clone();
    let echo = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["command"] == "PRIVMSG" && e["params"][1] == text
    })
    .await;
    assert_eq!(
        echo["tags"]["airc-artifacts"],
        format!(
            "{id}/3/{}/4/paste-1.png",
            staged["sha256"].as_str().unwrap()
        )
    );
    assert!(echo["tags"].get("+airc-attach").is_none());
    let confirmed = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["event"] == "receipt" && e["receipt"] == receipt
    })
    .await;
    assert_eq!(confirmed["state"], "confirmed");
    assert_eq!(confirmed["msgid"], echo["tags"]["msgid"]);
    // Resending the same submission is a correlated, definite rejection that
    // names the message which already published it.
    requests
        .write_all(send(3, text, 4).as_bytes())
        .await
        .unwrap();
    let receipt = json_line(&mut responses).await["result"]["receipt"].clone();
    let rejected = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["event"] == "receipt" && e["receipt"] == receipt
    })
    .await;
    assert_eq!(rejected["state"], "rejected");
    let consumed = format!(
        "attachments: consumed k=1 msgid={}",
        echo["tags"]["msgid"].as_str().unwrap()
    );
    assert!(
        rejected["reason"].as_str().unwrap().ends_with(&consumed),
        "{rejected}"
    );
    requests
        .write_all(b"{\"id\":9,\"op\":\"quit\"}\n")
        .await
        .unwrap();
    task.await.unwrap().unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn jsonl_v2_replays_a_multiline_attachment_message_from_history() {
    let dir = tempfile::tempdir().unwrap();
    let config = unix_config(dir.path());
    let server = server::start(config.clone()).await.unwrap();
    let alice = member(dir.path(), &config, "alice");
    let (mut requests, mut responses, task) = jsonl(alice.clone(), 2).await;
    assert_eq!(json_line(&mut responses).await["version"], 2);
    let mut ids = Vec::new();
    for name in ["paste-1.png", "paste-2.png"] {
        let staged = client::stage_bytes(&alice, "#space", name, b"png".to_vec())
            .await
            .unwrap();
        ids.push(staged["id"].as_str().unwrap().to_owned());
    }
    let text = "first [Image #1]\nsecond [Image #2]";
    let second = text.find("[Image #2]").unwrap();
    let send = serde_json::json!({"id":1,"op":"send","target":"#space","text":text,
        "attach":[{"id":ids[0],"at":6},{"id":ids[1],"at":second}]});
    requests
        .write_all(format!("{send}\n").as_bytes())
        .await
        .unwrap();
    let receipt = json_line(&mut responses).await["result"]["receipt"].clone();
    let mut seen = Vec::new();
    let confirmed = until_event(&mut requests, &mut responses, &mut seen, |e| {
        e["event"] == "receipt" && e["receipt"] == receipt
    })
    .await;
    assert_eq!(confirmed["state"], "confirmed", "{confirmed}");
    // A fresh client replays it from history as one assembled message whose
    // offsets still hold their markers.
    let (mut bob_requests, mut bob, bob_task) = jsonl(member(dir.path(), &config, "bob"), 2).await;
    json_line(&mut bob).await;
    let history = serde_json::json!({"id":"h","op":"history","channel":"#space","direction":"LATEST","reference":"*","limit":10});
    bob_requests
        .write_all(format!("{history}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(json_line(&mut bob).await["ok"], true);
    let mut replayed = Vec::new();
    let replay = until_event(&mut bob_requests, &mut bob, &mut replayed, |e| {
        e["command"] == "PRIVMSG" && e["params"][1] == text
    })
    .await;
    assert!(replay["tags"].get("batch").is_some(), "{replay}");
    let offsets: Vec<usize> = replay["tags"]["airc-artifacts"]
        .as_str()
        .unwrap()
        .split(',')
        .map(|item| item.split('/').nth(3).unwrap().parse().unwrap())
        .collect();
    assert_eq!(offsets, [6, second]);
    for (requests, task) in [(&mut requests, task), (&mut bob_requests, bob_task)] {
        requests
            .write_all(b"{\"id\":9,\"op\":\"quit\"}\n")
            .await
            .unwrap();
        task.await.unwrap().unwrap();
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn relative_configuration_names_resolve_unix_endpoints_from_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let room = dir.path().join("room");
    std::fs::create_dir_all(room.join("endpoint")).unwrap();
    let mut config = unix_config(&room);
    config.listen_unix = Some("endpoint/irc.sock".into());
    config.artifacts.as_mut().unwrap().listen_unix = Some("endpoint/artifacts.sock".into());
    config.database = "state.db".into();
    std::fs::write(room.join("server.toml"), toml::to_string(&config).unwrap()).unwrap();
    // Run from a different working directory with a relative file name.
    let output = command_output(
        Command::new(env!("CARGO_BIN_EXE_aircd"))
            .args(["check", "--config", "room/server.toml"])
            .current_dir(dir.path()),
    )
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let server = server::start_file(&room.join("server.toml")).await.unwrap();
    write_private(&room.join("alice.token"), TOKEN.as_bytes()).unwrap();
    let client = "unix = \"endpoint/irc.sock\"\nartifact_unix = \"endpoint/artifacts.sock\"\naccount = \"alice\"\nnick = \"alice\"\ntoken_file = \"alice.token\"\n";
    std::fs::write(room.join("client.toml"), client).unwrap();
    let mut child = spawn(
        Command::new(env!("CARGO_BIN_EXE_airc"))
            .args(["--config", "room/client.toml", "--jsonl", "2"])
            .current_dir(dir.path())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true),
    )
    .await
    .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let ready = tokio::time::timeout(Duration::from_secs(10), read_line(&mut stdout, 65536))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ready.contains("\"ready\""), "{ready}");
    child.kill().await.unwrap();
    server.shutdown().await.unwrap();
}

async fn command_on(connection: &mut client::Connection, command: &str) -> Message {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let m = connection.inbound.recv().await.unwrap();
            if m.command == command {
                break m;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {command}"))
}

#[tokio::test]
async fn reload_adds_a_roster_free_channel_and_ignores_a_stale_roster() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let incarnation = control(&socket, r#"{"op":"status"}"#).await["result"]["incarnation"].clone();
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    // Generation 2 adds #ops; the applied #space catalog stays.
    let mut added = config.clone();
    added.channels.push(Channel {
        name: "#ops".into(),
        initial_mode: InitialChannelMode::Open,
        founder: Some("alice".into()),
        operators: vec!["alice".into()],
        moderated: false,
        ..Channel::default()
    });
    added.membership_generation = Some(2);
    let bytes = render(&file, &added);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["result"]["applied_generation"], 2, "{applied}");
    assert_eq!(applied["result"]["config_sha256"], sha256(&bytes));
    assert_eq!(applied["result"]["incarnation"], incarnation);
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    // The startup JOIN #space may still be queued ahead of it.
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    // A later residual list does not close #ops or revoke Bob's access.
    let mut stale = added.clone();
    stale.channels[1].members = Some(vec!["alice".into()]);
    stale.membership_generation = Some(3);
    render(&file, &stale);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(
        applied["result"]["disconnected"],
        serde_json::json!([]),
        "{applied}"
    );
    assert_eq!(applied["result"]["kicked"], serde_json::json!([]));
    for (command, channel, body) in [
        ("PRIVMSG", "#space", "still here"),
        ("PRIVMSG", "#ops", "still open"),
    ] {
        bob.outbound
            .send(vec![Message::new(command, [channel, body])])
            .await
            .unwrap();
        assert_eq!(command_on(&mut bob, command).await.params[1], body);
    }
    bob.outbound
        .send(vec![
            Message::new("PART", ["#ops"]),
            Message::new("JOIN", ["#ops"]),
        ])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "JOIN").await.params[0], "#ops");
    // A -> A+B -> A+C: removing the applied #ops is refused; nothing changes.
    let mut replaced = stale.clone();
    replaced.channels[1].name = "#other".into();
    replaced.membership_generation = Some(4);
    render(&file, &replaced);
    let refused = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(refused["code"], "RESTART_REQUIRED", "{refused}");
    let status = control(&socket, r#"{"op":"status"}"#).await;
    assert_eq!(status["result"]["applied_generation"], 3);
    assert_eq!(status["result"]["accounts"]["bob"]["connections"], 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn read_ids_use_current_channel_access_after_reload() {
    async fn until(peer: &mut BufReader<tokio::net::UnixStream>, command: &str) -> Message {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = read_line(peer, 4608).await.unwrap().unwrap();
                let message = Message::parse(&frame).unwrap();
                if message.command == command {
                    return message;
                }
            }
        })
        .await
        .expect("read reply")
    }

    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let control_path = control_dir.join("control.sock");
    config.control_unix = Some(control_path.clone());
    config.membership_generation = Some(1);
    let server_path = dir.path().join("server.toml");
    render(&server_path, &config);
    let server = server::start_file(&server_path).await.unwrap();
    let stream = tokio::net::UnixStream::connect(config.listen_unix.as_ref().unwrap())
        .await
        .unwrap();
    let mut peer = BufReader::new(stream);
    peer.get_mut().write_all(
        format!("CAP REQ :message-tags batch draft/chathistory airc.dev/read-id\r\nPASS bob:{TOKEN}\r\nNICK bob\r\nUSER bob 0 * :Test\r\nCAP END\r\n").as_bytes()
    ).await.unwrap();
    assert_eq!(until(&mut peer, "CAP").await.params[1], "ACK");
    until(&mut peer, "001").await;
    peer.get_mut()
        .write_all(b"@+airc.dev/read-id=0000000000000001 JOIN #space\r\n")
        .await
        .unwrap();
    assert_eq!(
        until(&mut peer, "366").await.tags["airc.dev/read-id"],
        "0000000000000001"
    );
    peer.get_mut()
        .write_all(b"@+airc.dev/read-id=0000000000000002 CHATHISTORY LATEST #space * 1\r\n")
        .await
        .unwrap();
    assert_eq!(
        until(&mut peer, "BATCH").await.tags["airc.dev/read-id"],
        "0000000000000002"
    );
    until(&mut peer, "BATCH").await;

    config.channels[0]
        .members
        .as_mut()
        .unwrap()
        .retain(|account| account != "bob");
    config.membership_generation = Some(2);
    render(&server_path, &config);
    let reloaded = control(&control_path, r#"{"op":"reload"}"#).await;
    assert_eq!(reloaded["result"]["applied_generation"], 2, "{reloaded}");
    assert_eq!(reloaded["result"]["kicked"], serde_json::json!([]));
    peer.get_mut()
        .write_all(b"@+airc.dev/read-id=0000000000000003 CHATHISTORY LATEST #space * 1\r\n")
        .await
        .unwrap();
    assert_eq!(
        until(&mut peer, "BATCH").await.tags["airc.dev/read-id"],
        "0000000000000003"
    );
    until(&mut peer, "BATCH").await;
    peer.get_mut().write_all(b"PART #space\r\n").await.unwrap();
    until(&mut peer, "PART").await;
    peer.get_mut()
        .write_all(b"@+airc.dev/read-id=0000000000000004 CHATHISTORY LATEST #space * 1\r\n")
        .await
        .unwrap();
    let denied = until(&mut peer, "FAIL").await;
    assert_eq!(denied.tags["airc.dev/read-id"], "0000000000000004");
    assert_eq!(
        denied.params[..3],
        ["CHATHISTORY", "INVALID_TARGET", "#space"]
    );
    peer.get_mut()
        .write_all(b"@+airc.dev/read-id=0000000000000005 JOIN #space\r\n")
        .await
        .unwrap();
    assert_eq!(
        until(&mut peer, "366").await.tags["airc.dev/read-id"],
        "0000000000000005"
    );
    server.shutdown().await.unwrap();
}

/// Collect every message up to the end of one CHATHISTORY batch.
async fn history_page(connection: &mut client::Connection, channel: &str) -> Vec<Message> {
    tokio::time::timeout(Duration::from_secs(10), async {
        connection
            .outbound
            .send(vec![Message::new(
                "CHATHISTORY",
                ["LATEST", channel, "*", "10"],
            )])
            .await
            .unwrap();
        let mut page = Vec::new();
        loop {
            let m = connection.inbound.recv().await.unwrap();
            if m.command == "BATCH" && m.params[0].starts_with('-') {
                break page;
            }
            // Live traffic of other channels may interleave with the page.
            if m.command == "PRIVMSG" && m.params[0] == channel {
                page.push(m);
            }
        }
    })
    .await
    .expect("history page ends")
}

#[tokio::test]
async fn reload_deletes_a_listed_channel_that_stays_deleted_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    let ops = Channel {
        name: "#ops".into(),
        members: Some(vec!["alice".into(), "bob".into()]),
        operators: vec!["bob".into()],
        moderated: false,
        ..Channel::default()
    };
    config.channels.push(ops.clone());
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let status = control(&socket, r#"{"op":"status"}"#).await;
    let features = status["result"]["features"].as_array().unwrap().clone();
    assert!(
        features.iter().any(|f| f == "channel-delete-reload"),
        "{status}"
    );
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    bob.outbound
        .send(vec![Message::new("CAP", ["REQ", "airc.dev/channel-pins"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "CAP").await.params[1], "ACK");
    let mut pin_ids = Vec::new();
    for (channel, text) in [
        ("#ops", "deleted with #ops"),
        ("#ops", "also deleted with #ops"),
        ("#space", "kept in #space"),
    ] {
        bob.outbound
            .send(vec![Message::new("PRIVMSG", [channel, text])])
            .await
            .unwrap();
        let message = command_on(&mut bob, "PRIVMSG").await;
        assert_eq!(message.params[1], text);
        if channel == "#ops" {
            let msgid = &message.tags["msgid"];
            bob.outbound
                .send(vec![Message::new("PINS", ["ADD", channel, msgid])])
                .await
                .unwrap();
            assert_eq!(
                &command_on(&mut bob, "PINS").await.params[..4],
                &["ACK", channel, "ADD", msgid]
            );
            assert_eq!(command_on(&mut bob, "PINS").await.params[0], "UPDATE");
            pin_ids.push(msgid.clone());
        }
    }
    bob.outbound
        .send(vec![Message::new("PINS", ["LIST", "#ops", "*", "1"])])
        .await
        .unwrap();
    let cursor = command_on(&mut bob, "BATCH").await.params[4].clone();
    assert_ne!(cursor, "*");
    assert_eq!(command_on(&mut bob, "PINS").await.params[2], pin_ids[1]);
    assert!(command_on(&mut bob, "BATCH").await.params[0].starts_with('-'));

    // Omitting #ops without listing it is refused; nothing changes.
    let mut omitted = config.clone();
    omitted.channels.retain(|c| c.name != "#ops");
    omitted.membership_generation = Some(2);
    render(&file, &omitted);
    let refused = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(refused["code"], "RESTART_REQUIRED", "{refused}");
    // Listed and absent: deleted, with its joined session told by KICK.
    let mut deleted = omitted.clone();
    deleted.removed_channels = vec!["#ops".into()];
    let bytes = render(&file, &deleted);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["result"]["applied_generation"], 2, "{applied}");
    assert_eq!(applied["result"]["config_sha256"], sha256(&bytes));
    assert_eq!(applied["result"]["deleted"], serde_json::json!(["#ops"]));
    assert_eq!(applied["result"]["disconnected"], serde_json::json!([]));
    let kick = command_on(&mut bob, "KICK").await;
    assert_eq!(kick.params, ["#ops", "bob", "Channel deleted"]);
    let mut request = Message::new("PINS", ["REMOVE", "#ops", &pin_ids[0]]);
    request.tags.insert(
        "+airc.dev/pins-request".into(),
        "0123456789abcdef0123456789abcdef".into(),
    );
    bob.outbound.send(vec![request]).await.unwrap();
    let refused = command_on(&mut bob, "FAIL").await;
    assert_eq!(
        &refused.params[..4],
        &["PINS", "INVALID_TARGET", "REMOVE", "#ops"]
    );
    assert_eq!(
        refused.tags["airc.dev/pins-request"],
        "0123456789abcdef0123456789abcdef"
    );
    // The connection and its other channel stay usable.
    bob.outbound
        .send(vec![Message::new("PRIVMSG", ["#space", "still here"])])
        .await
        .unwrap();
    assert_eq!(
        command_on(&mut bob, "PRIVMSG").await.params[1],
        "still here"
    );
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "403").await.params[1], "#ops");
    drop(bob);
    // A fresh server on the same database keeps the deletion.
    let server = restart_file(server, &file).await;
    let status = control(&socket, r#"{"op":"status"}"#).await;
    assert_eq!(status["result"]["applied_generation"], 2, "{status}");
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "403").await.params[1], "#ops");
    let kept = history_page(&mut bob, "#space").await;
    assert!(kept.iter().any(|m| m.params[1] == "kept in #space"));
    // Recreating the name, now unlisted, starts with no history or topic.
    let mut recreated = deleted.clone();
    recreated.removed_channels.clear();
    recreated.channels.push(Channel {
        members: None,
        founder: Some("bob".into()),
        ..ops
    });
    recreated.membership_generation = Some(3);
    render(&file, &recreated);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["result"]["applied_generation"], 3, "{applied}");
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    assert_eq!(command_on(&mut bob, "331").await.params[1], "#ops");
    assert!(history_page(&mut bob, "#ops").await.is_empty());
    bob.outbound
        .send(vec![
            Message::new("CAP", ["REQ", "airc.dev/channel-pins"]),
            Message::new("PINS", ["LIST", "#ops", &cursor, "1"]),
            Message::new("PINS", ["LIST", "#ops", "*", "1"]),
        ])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "CAP").await.params[1], "ACK");
    assert_eq!(command_on(&mut bob, "FAIL").await.params[1], "STALE_CURSOR");
    let open = command_on(&mut bob, "BATCH").await;
    assert_eq!(&open.params[1..], &["airc.dev/pins-list", "#ops", "0", "*"]);
    let next = tokio::time::timeout(Duration::from_secs(2), bob.inbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.command, "BATCH");
    assert!(next.params[0].starts_with('-'));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_archive_restores_the_original_history_and_purges_by_identity() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    config.limits.history_per_channel = 3;
    config.artifacts.as_mut().unwrap().per_channel = 1;
    config.channels.push(Channel {
        name: "#ops".into(),
        members: Some(vec!["alice".into(), "bob".into()]),
        operators: vec!["bob".into()],
        moderated: false,
        ..Channel::default()
    });
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let load_status = r##"{"op":"channel_status","channel":"#ops"}"##;
    let reload = r#"{"op":"reload"}"#;
    let server = server::start_file(&file).await.unwrap();
    let status = control(&socket, load_status).await;
    assert_eq!(status["result"]["state"], "active", "{status}");
    let id = status["result"]["id"].as_str().unwrap().to_owned();
    assert!(uuid::Uuid::parse_str(&id).is_ok());
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    bob.outbound
        .send(vec![Message::new("CAP", ["REQ", "airc.dev/channel-pins"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "CAP").await.params[1], "ACK");
    bob.outbound
        .send(vec![Message::new("PRIVMSG", ["#ops", "sealed history"])])
        .await
        .unwrap();
    let original = command_on(&mut bob, "PRIVMSG").await;
    let msgid = &original.tags["msgid"];
    let mut reply = Message::new("PRIVMSG", ["#ops", "sealed reply"]);
    reply.tags.insert("+reply".into(), msgid.clone());
    bob.outbound
        .send(vec![
            reply,
            Message::new("PINS", ["ADD", "#ops", msgid]),
            Message::new("TOPIC", ["#ops", "sealed topic"]),
        ])
        .await
        .unwrap();
    let original_reply = command_on(&mut bob, "PRIVMSG").await;
    assert_eq!(command_on(&mut bob, "PINS").await.params[0], "ACK");
    assert_eq!(command_on(&mut bob, "PINS").await.params[0], "UPDATE");
    assert_eq!(
        command_on(&mut bob, "TOPIC").await.params[1],
        "sealed topic"
    );
    let bob_config = member(dir.path(), &config, "bob");
    let uploaded =
        upload_for_test(dir.path(), &bob_config, "#ops", "kept.txt", b"sealed bytes").await;
    let artifact_id = uploaded["id"].as_str().unwrap();
    let announcement = command_on(&mut bob, "PRIVMSG").await;
    assert!(announcement.params[1].contains(uploaded["url"].as_str().unwrap()));
    let mut archive = config.clone();
    archive.membership_generation = Some(2);
    archive.channels.retain(|channel| channel.name != "#ops");
    let identity = ChannelIdentity {
        name: "#ops".into(),
        id: id.clone(),
    };
    archive.archived_channels = vec![identity.clone()];
    let archive_bytes = render(&file, &archive);
    let result = control(&socket, reload).await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(
        command_on(&mut bob, "KICK").await.params,
        ["#ops", "bob", "Channel archived"]
    );
    let archived = control(&socket, load_status).await;
    assert_eq!(archived["result"]["state"], "archived", "{archived}");
    assert_eq!(archived["result"]["id"], id);
    assert_eq!(archived["result"]["applied_generation"], 2);
    assert_eq!(archived["result"]["config_sha256"], sha256(&archive_bytes));
    assert!(
        client::download(&bob_config, artifact_id, &dir.path().join("closed.txt"))
            .await
            .is_err()
    );
    drop(bob);
    let server = {
        // Keep forks serialized until the same socket paths are rebound.
        let _guard = PROCESS_SPAWN.lock().await;
        server.shutdown().await.unwrap();
        let db = rusqlite::Connection::open(&config.database).unwrap();
        // Simulate 60 elapsed days at the retention predicates without changing
        // the machine clock or rewriting the original wire frames in storage.
        let aged = (chrono::Utc::now() - chrono::Duration::days(60))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        db.execute("UPDATE messages SET time=?1 WHERE channel='#ops'", [&aged])
            .unwrap();
        db.execute("UPDATE artifacts SET time=?1 WHERE channel='#ops'", [&aged])
            .unwrap();
        drop(db);

        server::start_file(&file).await.unwrap()
    };
    let archived = control(&socket, load_status).await;
    assert_eq!(archived["result"]["state"], "archived");
    assert_eq!(archived["result"]["id"], id);
    let mut restore = config.clone();
    let ops = restore.channels.last_mut().unwrap();
    ops.members = None;
    ops.operators = vec!["alice".into()];
    ops.founder = Some("alice".into());
    restore.membership_generation = Some(3);
    restore.restore_channels = vec![identity.clone()];
    render(&file, &restore);
    let result = control(&socket, reload).await;
    assert_eq!(result["ok"], true, "{result}");
    let alice_config = member(dir.path(), &config, "alice");
    let mut alice = client::connect(&alice_config).await.unwrap();
    alice
        .outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut alice, "JOIN").await.params[0] != "#ops" {}
    assert_eq!(
        command_on(&mut alice, "332").await.params[2],
        "sealed topic"
    );
    alice
        .outbound
        .send(vec![Message::new("CAP", ["REQ", "airc.dev/channel-pins"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut alice, "CAP").await.params[1], "ACK");
    let rows = history_page(&mut alice, "#ops").await;
    assert_eq!(rows.len(), 3);
    for (row, original) in rows.iter().zip([original, original_reply, announcement]) {
        assert_eq!(row.tags["msgid"], original.tags["msgid"]);
        assert_eq!(row.tags["time"], original.tags["time"]);
        assert_eq!(row.params, original.params);
    }
    assert_eq!(&rows[1].tags["+reply"], &rows[0].tags["msgid"]);
    assert!(rows[0].tags["airc.dev/pin"].ends_with(":1"));
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    assert_eq!(command_on(&mut bob, "473").await.params[1], "#ops");
    assert!(
        client::download(&bob_config, artifact_id, &dir.path().join("revoked.txt"))
            .await
            .is_err()
    );
    // Four live messages and two new artifacts cross both count limits.
    for text in ["new one", "new two"] {
        alice
            .outbound
            .send(vec![Message::new("PRIVMSG", ["#ops", text])])
            .await
            .unwrap();
        assert_eq!(command_on(&mut alice, "PRIVMSG").await.params[1], text);
    }
    for name in ["new-one.txt", "new-two.txt"] {
        upload_for_test(dir.path(), &alice_config, "#ops", name, name.as_bytes()).await;
        assert!(command_on(&mut alice, "PRIVMSG").await.params[1].contains(name));
    }
    let replayed = history_page(&mut alice, "#ops").await;
    assert_eq!(replayed.len(), 6);
    assert_eq!(replayed[0].tags["msgid"], rows[0].tags["msgid"]);
    assert!(replayed[0].tags["airc.dev/pin"].ends_with(":1"));
    assert_eq!(replayed[3].params[1], "new two");
    let destination = dir.path().join("restored.txt");
    client::download(&alice_config, artifact_id, &destination)
        .await
        .unwrap();
    assert_eq!(std::fs::read(destination).unwrap(), b"sealed bytes");

    let artifacts = config
        .artifacts
        .as_ref()
        .unwrap()
        .listen_unix
        .as_ref()
        .unwrap();
    let held = held_upload(artifacts, "artifacts", "#ops", "alice").await;
    archive.membership_generation = Some(4);
    render(&file, &archive);
    assert_eq!(control(&socket, reload).await["ok"], true);
    assert_eq!(
        command_on(&mut alice, "KICK").await.params[2],
        "Channel archived"
    );
    restore.membership_generation = Some(5);
    render(&file, &restore);
    assert_eq!(control(&socket, reload).await["ok"], true);
    alice
        .outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut alice, "JOIN").await.params[0] != "#ops" {}
    // Restore keeps the channel ID. Archive closed the old upload reservation.
    let (status, refusal, body) = finish_upload(held).await;
    assert_eq!((status, refusal.as_deref()), (409, Some("closed-upload")));
    assert_eq!(body, "Upload reservation is closed");
    assert_eq!(history_page(&mut alice, "#ops").await.len(), 6);

    archive.membership_generation = Some(6);
    render(&file, &archive);
    assert_eq!(control(&socket, reload).await["ok"], true);
    archive.membership_generation = Some(7);
    archive.archived_channels.clear();
    archive.purge_archived_channels = vec![ChannelIdentity {
        name: "#ops".into(),
        id: uuid::Uuid::new_v4().to_string(),
    }];
    render(&file, &archive);
    assert_eq!(control(&socket, reload).await["ok"], false);
    assert_eq!(
        control(&socket, load_status).await["result"]["state"],
        "archived"
    );
    archive.purge_archived_channels = vec![identity];
    render(&file, &archive);
    assert_eq!(control(&socket, reload).await["ok"], true);
    let purged = control(&socket, load_status).await;
    assert_eq!(purged["result"]["state"], "purged");
    assert_eq!(purged["result"]["id"], id);
    drop(alice);
    drop(bob);
    let server = restart_file(server, &file).await;
    assert_eq!(
        control(&socket, load_status).await["result"]["state"],
        "purged"
    );
    config.membership_generation = Some(8);
    let ops = &mut config.channels[1];
    ops.members = None;
    ops.founder = Some("bob".into());
    render(&file, &config);
    assert_eq!(control(&socket, reload).await["ok"], true);
    let recreated = control(&socket, load_status).await;
    assert_eq!(recreated["result"]["state"], "active");
    assert_ne!(recreated["result"]["id"], id);
    server.shutdown().await.unwrap();
}

async fn upload_for_test(
    dir: &Path,
    config: &ClientConfig,
    channel: &str,
    name: &str,
    data: &[u8],
) -> serde_json::Value {
    use std::io::Write;
    let mut config_file = tempfile::NamedTempFile::new_in(dir).unwrap();
    config_file
        .write_all(toml::to_string(config).unwrap().as_bytes())
        .unwrap();
    let mut child = spawn(
        Command::new(env!("CARGO_BIN_EXE_airc"))
            .args(["artifact", "upload", "--config"])
            .arg(config_file.path())
            .args(["--channel", channel, "--name", name, "--stdin"])
            .env("XDG_STATE_HOME", dir.join("upload-state"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true),
    )
    .await
    .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(data).await.unwrap();
    drop(stdin);
    let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Open one artifact request with `Expect: 100-continue` and wait for the
/// server's `100 Continue`: hyper sends it only once the handler starts
/// reading the body, after authentication, admission and the upload permit.
async fn held_upload(
    socket: &Path,
    route: &str,
    channel: &str,
    account: &str,
) -> tokio::net::UnixStream {
    use tokio::io::AsyncReadExt;
    let channel = channel.replace('#', "%23");
    let upload = uuid::Uuid::new_v4().to_string();
    let client = reqwest::Client::builder()
        .unix_socket(socket)
        .build()
        .unwrap();
    let begin = client
        .post(format!(
            "http://airc.local/v2/channels/{channel}/{route}/begin"
        ))
        .basic_auth(account, Some(TOKEN))
        .json(&serde_json::json!({
            "upload": upload,
            "filename": "late.png",
            "bytes": 8,
            "sha256": airc::config::token_hash_bytes(b"held-upl")
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(begin.status(), 201);
    let begin: serde_json::Value = begin.json().await.unwrap();
    let key = &begin["reservation"];
    let artifact = key["artifact"].as_str().unwrap();
    let store = key["store"].as_str().unwrap();
    let incarnation = key["incarnation"].as_str().unwrap();
    let mut http = tokio::net::UnixStream::connect(socket).await.unwrap();
    let head = format!(
        "PUT /v2/channels/{channel}/{route}/{upload}/{artifact} HTTP/1.1\r\nHost: airc.local\r\nAuthorization: Bearer {account}:{TOKEN}\r\nX-AIRC-Upload-Store: {store}\r\nX-AIRC-Upload-Channel: {incarnation}\r\nContent-Length: 8\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n"
    );
    http.write_all(head.as_bytes()).await.unwrap();
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !seen.ends_with(b"\r\n\r\n") {
            seen.push(http.read_u8().await.unwrap());
        }
    })
    .await
    .expect("upload admitted");
    assert!(
        seen.starts_with(b"HTTP/1.1 100 "),
        "{}",
        String::from_utf8_lossy(&seen)
    );
    http
}

/// Finish a held upload; returns its status, refusal marker and body.
async fn finish_upload(mut http: tokio::net::UnixStream) -> (u16, Option<String>, String) {
    use tokio::io::AsyncReadExt;
    http.write_all(b"held-upl").await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), http.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&response);
    let status = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    let refusal = text
        .lines()
        .find_map(|l| l.strip_prefix("x-airc-refusal: "))
        .map(str::to_owned);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_owned();
    (status, refusal, body)
}

#[tokio::test]
async fn an_upload_admitted_before_deletion_never_lands_in_a_recreated_channel() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    let ops = Channel {
        name: "#ops".into(),
        members: Some(vec!["alice".into(), "bob".into()]),
        operators: vec!["alice".into()],
        moderated: false,
        ..Channel::default()
    };
    config.channels.push(ops.clone());
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let artifacts = config
        .artifacts
        .as_ref()
        .unwrap()
        .listen_unix
        .clone()
        .unwrap();
    let mut bob = client::connect(&member(dir.path(), &config, "bob"))
        .await
        .unwrap();
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    // Staged and published uploads to #ops, and one to the unrelated #space,
    // are each admitted at generation 1 and wait for their bodies.
    let staged = held_upload(&artifacts, "staged", "#ops", "bob").await;
    let published = held_upload(&artifacts, "artifacts", "#ops", "bob").await;
    let unrelated = held_upload(&artifacts, "artifacts", "#space", "bob").await;
    // Delete #ops, recreate the name, and rejoin it.
    let mut deleted = config.clone();
    deleted.channels.retain(|c| c.name != "#ops");
    deleted.removed_channels = vec!["#ops".into()];
    deleted.membership_generation = Some(2);
    render(&file, &deleted);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(
        applied["result"]["deleted"],
        serde_json::json!(["#ops"]),
        "{applied}"
    );
    let mut recreated = config.clone();
    let ops = &mut recreated.channels[1];
    ops.members = None;
    ops.initial_mode = InitialChannelMode::Open;
    ops.operators = vec!["alice".into()];
    ops.founder = Some("alice".into());
    recreated.membership_generation = Some(3);
    render(&file, &recreated);
    assert_eq!(control(&socket, r#"{"op":"reload"}"#).await["ok"], true);
    bob.outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut bob, "JOIN").await.params[0] != "#ops" {}
    // The old requests are definite refusals by the actor, with the same
    // code as admission; the unrelated one and a fresh upload succeed.
    for held in [staged, published] {
        let (status, refusal, body) = finish_upload(held).await;
        assert_eq!((status, refusal.as_deref()), (404, Some("not-found")));
        assert!(body.contains("deleted or replaced"), "{body}");
    }
    assert_eq!(finish_upload(unrelated).await.0, 201);
    let fresh = held_upload(&artifacts, "staged", "#ops", "bob").await;
    assert_eq!(finish_upload(fresh).await.0, 201);
    assert!(history_page(&mut bob, "#ops").await.is_empty());
    server.shutdown().await.unwrap();
}

const LOCAL_POST: &str = r#"{"op":"system_publish","version":1,"source":"yoloctl","kind":"yoloctl.activity","severity":"info","text":"box start carol done","to":{"accounts":["carol"]}}"#;

#[tokio::test]
async fn local_system_targets_use_grants_and_open_channels_after_reload() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    config.accounts.push(Account {
        name: "carol".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let status = control(&socket, r#"{"op":"status"}"#).await;
    let features = status["result"]["features"].as_array().unwrap();
    assert_eq!(status["result"]["protocol"], 1, "{status}");
    assert!(features.iter().any(|f| f == "system-local-joined-account"));
    assert_eq!(
        features,
        airc::feature_probe()["features"].as_array().unwrap()
    );
    let refused = control(&socket, LOCAL_POST).await;
    assert_eq!(refused["code"], "INVALID_TARGET", "{refused}");
    let mut joined = config.clone();
    joined.membership_generation = Some(2);
    joined.channels[0]
        .members
        .as_mut()
        .unwrap()
        .push("carol".into());
    joined.channels.push(Channel {
        name: "#open".into(),
        initial_mode: InitialChannelMode::Open,
        founder: Some("alice".into()),
        operators: vec!["alice".into()],
        ..Channel::default()
    });
    render(&file, &joined);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["ok"], true, "{applied}");
    let posted = control(&socket, LOCAL_POST).await;
    assert_eq!(posted["ok"], true, "{posted}");
    assert_eq!(posted["result"]["records"][0]["channel"], "#open");
    assert_eq!(posted["result"]["records"].as_array().unwrap().len(), 1);
    let joined_account =
        LOCAL_POST.replace(r#"{"accounts":["carol"]}"#, r#"{"joined_account":"carol"}"#);
    let empty = control(&socket, &joined_account).await;
    assert_eq!(empty["code"], "NO_JOINED_CHANNELS", "{empty}");
    config = joined;
    config.accounts.retain(|account| account.name != "carol");
    config.membership_generation = Some(3);
    render(&file, &config);
    let applied = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(applied["ok"], true, "{applied}");
    let refused = control(&socket, &joined_account).await;
    assert_eq!(refused["code"], "INVALID_TARGET", "{refused}");
    assert_eq!(refused["error"], "unknown account", "{refused}");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn running_aircd_delivers_local_posts_to_opted_in_sessions_only() {
    use tokio::io::{AsyncBufReadExt, DuplexStream};

    async fn json_from(reader: &mut BufReader<DuplexStream>) -> serde_json::Value {
        let line = tokio::time::timeout(Duration::from_secs(5), read_line(reader, 65_536))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    /// One JSONL v2 session; returns its input, output and task.
    async fn session(
        config: ClientConfig,
        want_system: bool,
    ) -> (
        DuplexStream,
        BufReader<DuplexStream>,
        tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        let (input, requests) = tokio::io::duplex(65_536);
        let (responses, output) = tokio::io::duplex(65_536);
        let mut output = BufReader::new(output);
        let task = tokio::spawn(client::frontend_with_system(
            config,
            2,
            want_system,
            BufReader::new(requests),
            responses,
        ));
        let ready = json_from(&mut output).await;
        assert_eq!(ready["system_messages"] == true, want_system, "{ready}");
        (input, output, task)
    }

    /// The typed SYSTEM events visible to one session within a few reads.
    async fn system_events(
        input: &mut DuplexStream,
        output: &mut BufReader<DuplexStream>,
        wanted: usize,
    ) -> Vec<serde_json::Value> {
        let (mut cursor, mut seen) = (0, Vec::new());
        for id in 0..6 {
            let read =
                serde_json::json!({"id":id,"op":"read","after":cursor,"limit":100,"wait_ms":300});
            input
                .write_all(format!("{read}\n").as_bytes())
                .await
                .unwrap();
            let page = json_from(output).await;
            cursor = page["result"]["next"].as_u64().unwrap();
            seen.extend(
                page["result"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|event| event["event"] == "system")
                    .cloned(),
            );
            if wanted != 0 && seen.len() >= wanted {
                break;
            }
        }
        seen
    }

    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    config.accounts.push(Account {
        name: "carol".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    config.channels[0]
        .members
        .as_mut()
        .unwrap()
        .push("carol".into());
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let mut child = spawn(
        Command::new(env!("CARGO_BIN_EXE_aircd"))
            .args(["serve", "--config"])
            .arg(&file)
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true),
    )
    .await
    .unwrap();
    let mut stderr = tokio::io::BufReader::new(child.stderr.take().unwrap()).lines();
    let listening = tokio::time::timeout(Duration::from_secs(10), stderr.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(listening.contains("listening on unix:"), "{listening}");
    let (mut alice_in, mut alice_out, alice) =
        session(member(dir.path(), &config, "alice"), true).await;
    let (mut carol_in, mut carol_out, carol) =
        session(member(dir.path(), &config, "carol"), true).await;
    let (mut bob_in, mut bob_out, bob) = session(member(dir.path(), &config, "bob"), false).await;
    let everyone = LOCAL_POST.replace(r#"{"accounts":["carol"]}"#, r#"{"all":true}"#);
    let mut posted = Vec::new();
    for request in [everyone.as_str(), LOCAL_POST] {
        let reply = control(&socket, request).await;
        assert_eq!(reply["ok"], true, "{reply}");
        posted.push(reply["result"]["records"][0]["msgid"].clone());
    }
    for (input, output) in [
        (&mut alice_in, &mut alice_out),
        (&mut carol_in, &mut carol_out),
    ] {
        let seen = system_events(input, output, 2).await;
        let ids = seen.iter().map(|e| e["msgid"].clone()).collect::<Vec<_>>();
        assert_eq!(ids, posted, "{seen:?}");
        assert!(
            seen.iter()
                .all(|e| e["origin"] == "local" && e["publisher"] == "yoloctl")
        );
    }
    assert!(system_events(&mut bob_in, &mut bob_out, 0).await.is_empty());
    for (mut input, task) in [(alice_in, alice), (carol_in, carol), (bob_in, bob)] {
        input
            .write_all(b"{\"id\":\"stop\",\"op\":\"quit\"}\n")
            .await
            .unwrap();
        drop(input);
        task.await.unwrap().unwrap();
    }
    child.kill().await.unwrap();
}

async fn expect_irc(peer: &mut BufReader<tokio::net::UnixStream>, command: &str) -> Message {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let message = Message::parse(&read_line(peer, 4608).await.unwrap().unwrap()).unwrap();
            if message.command == command {
                break message;
            }
            if command == "PONG" {
                assert_ne!(message.command, "SYSTEM", "{message:?}");
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn local_system_channel_targets_follow_the_applied_catalog_and_acl() {
    use tokio::net::UnixStream;

    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    config.channels.push(Channel {
        name: "#work".into(),
        members: Some(vec!["alice".into()]),
        operators: vec!["alice".into()],
        founder: Some("alice".into()),
        moderated: false,
        ..Channel::default()
    });
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let status = r##"{"op":"channel_status","channel":"#work"}"##;
    let reload = r#"{"op":"reload"}"#;
    let request = LOCAL_POST.replace(
        r#"{"accounts":["carol"]}"#,
        r##"{"channels":["#space","#work"]}"##,
    );
    let joined_request =
        LOCAL_POST.replace(r#"{"accounts":["carol"]}"#, r#"{"joined_account":"alice"}"#);
    let id = control(&socket, status).await["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let identity = ChannelIdentity {
        name: "#work".into(),
        id: id.clone(),
    };
    let unavailable =
        serde_json::json!({"ok":false,"code":"INVALID_TARGET","error":"SYSTEM target unavailable"});
    let mut alice = BufReader::new(
        UnixStream::connect(server.unix.as_ref().unwrap())
            .await
            .unwrap(),
    );
    alice.get_mut().write_all(format!(
        "CAP LS 302\r\nCAP REQ :message-tags server-time batch airc.dev/system-messages airc.dev/system-channels\r\nPASS alice:{TOKEN}\r\nNICK alice\r\nUSER alice 0 * :Alice\r\nCAP END\r\nJOIN #space\r\nJOIN #work\r\n"
    ).as_bytes()).await.unwrap();
    expect_irc(&mut alice, "001").await;
    expect_irc(&mut alice, "366").await;
    assert_eq!(expect_irc(&mut alice, "366").await.params[1], "#work");

    let mut archive = config.clone();
    archive.channels.retain(|channel| channel.name != "#work");
    archive.archived_channels = vec![identity.clone()];
    render(&file, &archive);
    let refused = control(&socket, reload).await;
    assert_eq!(refused["code"], "GENERATION_CONFLICT", "{refused}");
    let posted = control(&socket, &request).await;
    assert_eq!(posted["ok"], true, "{posted}");
    assert_eq!(
        expect_irc(&mut alice, "SYSTEM").await.tags["airc.dev/system-channels"],
        "#space,#work"
    );

    archive.membership_generation = Some(2);
    render(&file, &archive);
    let applied = control(&socket, reload).await;
    assert_eq!(applied["ok"], true, "{applied}");
    assert_eq!(expect_irc(&mut alice, "KICK").await.params[0], "#work");
    assert_eq!(control(&socket, &request).await, unavailable);
    alice.get_mut().write_all(b"PING :quiet\r\n").await.unwrap();
    expect_irc(&mut alice, "PONG").await;

    for to in [r#"{"all":true}"#, r#"{"accounts":["alice"]}"#] {
        let request = LOCAL_POST.replace(r#"{"accounts":["carol"]}"#, to);
        let reply = control(&socket, &request).await;
        let records = reply["result"]["records"].as_array().unwrap();
        assert_eq!(records.len(), 1, "{reply}");
        assert_eq!(records[0]["channel"], "#space");
        assert_eq!(expect_irc(&mut alice, "SYSTEM").await.params[0], "#space");
    }

    let mut restored = config.clone();
    restored.membership_generation = Some(3);
    restored.restore_channels = vec![identity.clone()];
    render(&file, &restored);
    assert_eq!(control(&socket, reload).await["ok"], true);
    assert_eq!(control(&socket, status).await["result"]["id"], id);
    alice.get_mut().write_all(b"JOIN #work\r\n").await.unwrap();
    assert_eq!(expect_irc(&mut alice, "366").await.params[1], "#work");
    let posted = control(&socket, &request).await;
    assert_eq!(posted["ok"], true, "{posted}");
    assert_eq!(
        expect_irc(&mut alice, "SYSTEM").await.tags["airc.dev/system-channels"],
        "#space,#work"
    );

    let mut stale = config.clone();
    stale.membership_generation = Some(4);
    stale.channels[1].members = Some(vec!["bob".into()]);
    render(&file, &stale);
    assert_eq!(control(&socket, reload).await["ok"], true);
    let posted = control(&socket, &request).await;
    assert_eq!(posted["result"]["records"].as_array().unwrap().len(), 2);
    assert_eq!(
        expect_irc(&mut alice, "SYSTEM").await.tags["airc.dev/system-channels"],
        "#space,#work"
    );
    alice.get_mut().write_all(b"PART #work\r\n").await.unwrap();
    expect_irc(&mut alice, "PART").await;
    let posted = control(&socket, &joined_request).await;
    let records = posted["result"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 1, "{posted}");
    assert_eq!(records[0]["channel"], "#space");
    assert_eq!(expect_irc(&mut alice, "SYSTEM").await.params[0], "#space");

    archive.membership_generation = Some(5);
    render(&file, &archive);
    assert_eq!(control(&socket, reload).await["ok"], true);
    let mut purged = archive;
    purged.membership_generation = Some(6);
    purged.archived_channels.clear();
    purged.purge_archived_channels = vec![identity];
    render(&file, &purged);
    assert_eq!(control(&socket, reload).await["ok"], true);
    assert_eq!(control(&socket, status).await["result"]["state"], "purged");
    assert_eq!(control(&socket, &request).await, unavailable);

    config.membership_generation = Some(7);
    config.channels[1].members = None;
    render(&file, &config);
    assert_eq!(control(&socket, reload).await["ok"], true);
    assert_ne!(control(&socket, status).await["result"]["id"], id);
    let posted = control(&socket, &request).await;
    assert_eq!(posted["ok"], true, "{posted}");
    assert_eq!(posted["result"]["records"][1]["channel"], "#work");
    assert_eq!(expect_irc(&mut alice, "SYSTEM").await.params[0], "#space");
    let posted = control(&socket, &joined_request).await;
    let records = posted["result"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 1, "{posted}");
    assert_eq!(records[0]["channel"], "#space");
    assert_eq!(expect_irc(&mut alice, "SYSTEM").await.params[0], "#space");
    alice.get_mut().write_all(b"JOIN #work\r\n").await.unwrap();
    assert_eq!(expect_irc(&mut alice, "366").await.params[1], "#work");
    let posted = control(&socket, &joined_request).await;
    let records = posted["result"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 2, "{posted}");
    assert_eq!(records[1]["channel"], "#work");
    assert_eq!(
        expect_irc(&mut alice, "SYSTEM").await.tags["airc.dev/system-channels"],
        "#space,#work"
    );

    config.channels.pop();
    config.removed_channels = vec!["#work".into()];
    config.membership_generation = Some(8);
    render(&file, &config);
    assert_eq!(control(&socket, reload).await["ok"], true);
    assert_eq!(control(&socket, &request).await, unavailable);
    config.accounts.push(Account {
        name: "yoloctl".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    config.membership_generation = Some(9);
    render(&file, &config);
    assert_eq!(control(&socket, reload).await["ok"], true);
    let refused = control(&socket, &request).await;
    assert_eq!(refused["code"], "INVALID_REQUEST", "{refused}");
    alice.get_mut().write_all(b"PING :quiet\r\n").await.unwrap();
    expect_irc(&mut alice, "PONG").await;
    server.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(&config.database).unwrap();
    let count = |channel: &str| {
        db.query_row(
            "SELECT COUNT(*) FROM messages WHERE channel=?1",
            [channel],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!([count("#space"), count("#work")], [9, 0]);
}

#[tokio::test]
async fn wire_grant_removal_refuses_held_puts_and_keeps_other_system_routes() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = unix_config(dir.path());
    let control_dir = dir.path().join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    config.channels[0].founder = Some("alice".into());
    let mut ops = config.channels[0].clone();
    ops.name = "#ops".into();
    config.channels.push(ops);
    let server = server::start(config.clone()).await.unwrap();
    let artifacts = server.artifact_unix.as_ref().unwrap();
    let mut alice = client::connect(&member(dir.path(), &config, "alice"))
        .await
        .unwrap();
    alice
        .outbound
        .send(vec![Message::new("JOIN", ["#ops"])])
        .await
        .unwrap();
    while command_on(&mut alice, "366").await.params[1] != "#ops" {}
    let mut bob = BufReader::new(
        tokio::net::UnixStream::connect(server.unix.as_ref().unwrap())
            .await
            .unwrap(),
    );
    bob.get_mut().write_all(format!(
        "CAP LS 302\r\nCAP REQ :message-tags server-time batch airc.dev/system-messages airc.dev/system-channels\r\nPASS bob:{TOKEN}\r\nNICK bob\r\nUSER bob 0 * :Bob\r\nCAP END\r\nJOIN #space\r\nJOIN #ops\r\n"
    ).as_bytes()).await.unwrap();
    expect_irc(&mut bob, "001").await;
    assert_eq!(expect_irc(&mut bob, "366").await.params[1], "#space");
    assert_eq!(expect_irc(&mut bob, "366").await.params[1], "#ops");
    let before = LOCAL_POST.replace("carol", "bob");
    let posted = control(&socket, &before).await;
    assert_eq!(posted["ok"], true, "{posted}");
    assert_eq!(posted["result"]["records"].as_array().unwrap().len(), 2);

    assert_eq!(
        expect_irc(&mut bob, "SYSTEM").await.tags["airc.dev/system-channels"],
        "#ops,#space"
    );

    let held_artifact = held_upload(artifacts, "artifacts", "#ops", "bob").await;
    let held_stage = held_upload(artifacts, "staged", "#ops", "bob").await;
    let unaffected = held_upload(artifacts, "artifacts", "#space", "bob").await;
    alice
        .outbound
        .send(vec![Message::new("MODE", ["#ops", "-I", "*!alice@airc"])])
        .await
        .unwrap();
    assert!(command_on(&mut alice, "696").await.params[4].contains("founder"));
    alice
        .outbound
        .send(vec![Message::new("MODE", ["#ops", "-I", "*!bob@airc"])])
        .await
        .unwrap();
    assert_eq!(
        command_on(&mut alice, "MODE").await.params,
        ["#ops", "-I", "*!bob@airc"]
    );
    assert_eq!(
        expect_irc(&mut bob, "KICK").await.params,
        ["#ops", "bob", "Membership revoked"]
    );
    for held in [held_artifact, held_stage] {
        let (status, refusal, _) = finish_upload(held).await;
        assert_eq!((status, refusal.as_deref()), (404, Some("not-found")));
    }
    assert_eq!(finish_upload(unaffected).await.0, 201);
    for request in [
        before,
        LOCAL_POST.replace(r#"{"accounts":["carol"]}"#, r#"{"joined_account":"bob"}"#),
    ] {
        let posted = control(&socket, &request).await;
        assert_eq!(posted["ok"], true, "{posted}");
        let records = posted["result"]["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["channel"], "#space");
        let live = expect_irc(&mut bob, "SYSTEM").await;
        assert_eq!(live.params[0], "#space");
        assert_eq!(live.tags["msgid"], records[0]["msgid"].as_str().unwrap());
    }
    server.shutdown().await.unwrap();
}

#[path = "managed/channel_control.rs"]
mod channel_control;
