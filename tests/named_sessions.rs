#![cfg(unix)]

#[path = "support/codex_socket.rs"]
mod codex_socket;

use airc::{
    agent_session::Response,
    client::{self, ClientConfig},
    config::{Account, Channel, Config, Limits, token_hash, write_private},
    protocol::{Message, read_line},
    server::{self, RunningServer},
};
use serde_json::json;
use std::{
    future::Future,
    os::unix::fs::{MetadataExt, PermissionsExt},
    panic::Location,
    path::PathBuf,
    process::{Output, Stdio},
    sync::OnceLock,
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::Barrier,
    time::{Instant, timeout},
};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const CLI_BUDGET: Duration = Duration::from_secs(15);

fn measure_phases() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("AIRC_TEST_PHASE_TIMINGS").is_some())
}

#[derive(Clone, Copy)]
struct Phase {
    helper: &'static str,
    operation: &'static str,
    label: &'static str,
    site: &'static Location<'static>,
    budget: Duration,
}

impl Phase {
    #[track_caller]
    fn new(
        helper: &'static str,
        operation: &'static str,
        label: &'static str,
        budget: Duration,
    ) -> Self {
        Self {
            helper,
            operation,
            label,
            site: Location::caller(),
            budget,
        }
    }

    fn describe(self, elapsed: Duration) -> String {
        format!(
            "{} {} [{}] at {} budget={:?} elapsed={:?}",
            self.helper, self.operation, self.label, self.site, self.budget, elapsed
        )
    }

    fn timed_out(self, elapsed: Duration) -> String {
        format!("{} timed out", self.describe(elapsed))
    }

    async fn run<T>(self, future: impl Future<Output = T>) -> (T, Duration) {
        self.try_run(future)
            .await
            .unwrap_or_else(|elapsed| panic!("{}", self.timed_out(elapsed)))
    }

    /// Return the elapsed time at the limit, once `future` is dropped.
    async fn try_run<T>(self, future: impl Future<Output = T>) -> Result<(T, Duration), Duration> {
        let started = Instant::now();
        let result = timeout(self.budget, future).await;
        let elapsed = started.elapsed();
        if measure_phases() {
            eprintln!("airc-test-phase {}", self.describe(elapsed));
        }
        result.map(|value| (value, elapsed)).map_err(|_| elapsed)
    }
}

/// The shared `m:` reference of a UUID msgid, computed independently of AIRC.
fn shared(msgid: &str) -> String {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let uuid = uuid::Uuid::parse_str(msgid).unwrap();
    assert_eq!(
        uuid.hyphenated().to_string(),
        msgid,
        "canonical server msgid"
    );
    format!("m:{}", URL_SAFE_NO_PAD.encode(uuid.as_bytes()))
}

struct Fixture {
    dir: tempfile::TempDir,
    config: Config,
    root: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("sessions");
        let config = Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: None,
            database: dir.path().join("state.sqlite3"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            artifacts: None,
            limits: Limits {
                history_per_channel: 4,
                ..Limits::default()
            },
            accounts: ["alice", "human"]
                .map(|name| Account {
                    name: name.into(),
                    token_sha256: token_hash(TOKEN),
                    system_publish: Vec::new(),
                })
                .to_vec(),
            channels: vec![Channel {
                name: "#work".into(),
                members: Some(vec!["alice".into(), "human".into()]),
                operators: vec!["human".into()],
                moderated: false,
                ..Channel::default()
            }],
        };
        Self { dir, config, root }
    }
    async fn start(&self) -> RunningServer {
        server::start(self.config.clone()).await.unwrap()
    }
    fn client(&self, server: &RunningServer, name: &str) -> ClientConfig {
        let token = self.dir.path().join(format!("{name}.token"));
        if !token.exists() {
            write_private(&token, TOKEN.as_bytes()).unwrap();
        }
        ClientConfig {
            host: "127.0.0.1".into(),
            port: server.address.unwrap().port(),
            tls: false,
            allow_insecure: false,
            ca_certificate: None,
            proxy: None,
            account: name.into(),
            nick: name.into(),
            token_file: token,
            channels: vec!["#work".into()],
            artifact_url: None,
            unix: None,
            artifact_unix: None,
            regain: false,
            previous_space_seed: false,
        }
    }
    fn path(&self, server: &RunningServer) -> PathBuf {
        let path = self.dir.path().join("alice.toml");
        if !path.exists() {
            write_private(
                &path,
                toml::to_string(&self.client(server, "alice"))
                    .unwrap()
                    .as_bytes(),
            )
            .unwrap();
        }
        path
    }
    #[track_caller]
    fn cli<'a>(&'a self, args: &'a [&str]) -> impl Future<Output = Output> + 'a {
        self.cli_in("command", args)
    }

    #[track_caller]
    fn cli_in<'a>(
        &'a self,
        label: &'static str,
        args: &'a [&str],
    ) -> impl Future<Output = Output> + 'a {
        let phase = Phase::new("cli", cli_verb(args), label, CLI_BUDGET);
        async move { self.run_cli(phase, args).await.0 }
    }

    async fn try_cli(
        &self,
        phase: Phase,
        args: &[&str],
    ) -> Result<(std::io::Result<Output>, Duration), Duration> {
        phase
            .try_run(
                tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
                    .arg("--state-dir")
                    .arg(&self.root)
                    .args(args)
                    .stdin(Stdio::null())
                    .kill_on_drop(true)
                    .output(),
            )
            .await
    }

    async fn run_cli(&self, phase: Phase, args: &[&str]) -> (Output, Duration) {
        let (output, elapsed) = match self.try_cli(phase, args).await {
            Ok(finished) => finished,
            Err(elapsed) => {
                let failure = phase.timed_out(elapsed);
                if matches!(cli_verb(args), "status" | "features" | "unknown") {
                    panic!("{failure}");
                }
                // A future beside this one can end the test during the question.
                eprintln!("{failure}");
                let question = Phase::new("cli", "status", "after the time limit", CLI_BUDGET);
                let answer = self.try_cli(question, &["status", args[1]]).await;
                panic!("{failure}; {}", late_status(answer));
            }
        };
        let output = output.unwrap_or_else(|e| {
            panic!(
                "{} child I/O failed ({:?})",
                phase.describe(elapsed),
                e.kind()
            )
        });
        (output, elapsed)
    }

    #[track_caller]
    fn ok<'a>(&'a self, args: &'a [&str]) -> impl Future<Output = String> + 'a {
        self.ok_in("command", args)
    }

    #[track_caller]
    fn ok_in<'a>(
        &'a self,
        label: &'static str,
        args: &'a [&str],
    ) -> impl Future<Output = String> + 'a {
        let phase = Phase::new("ok", cli_verb(args), label, CLI_BUDGET);
        async move {
            let (output, elapsed) = self.run_cli(phase, args).await;
            require_cli_success(output, phase, elapsed)
        }
    }

    #[track_caller]
    fn connect<'a>(&'a self, server: &'a RunningServer) -> impl Future<Output = ()> + 'a {
        self.connect_in(server, "connect session")
    }

    #[track_caller]
    fn connect_in<'a>(
        &'a self,
        server: &'a RunningServer,
        label: &'static str,
    ) -> impl Future<Output = ()> + 'a {
        let phase = Phase::new("ok", "connect", label, CLI_BUDGET);
        async move {
            let path = self.path(server);
            let (output, elapsed) = self
                .run_cli(
                    phase,
                    &["connect", "trial", "--config", path.to_str().unwrap()],
                )
                .await;
            require_cli_success(output, phase, elapsed);
        }
    }
}

fn cli_verb(args: &[&str]) -> &'static str {
    const VERBS: &[&str] = &[
        "away",
        "back",
        "catch-up",
        "connect",
        "deliveries",
        "disconnect",
        "features",
        "invite",
        "join",
        "kick",
        "part",
        "read",
        "send",
        "show",
        "status",
        "subscribe",
        "topic",
        "wait",
    ];
    VERBS
        .iter()
        .copied()
        .find(|verb| Some(*verb) == args.first().copied())
        .unwrap_or("unknown")
}

fn require_cli_success(output: Output, phase: Phase, elapsed: Duration) -> String {
    assert!(
        output.status.success(),
        "{}",
        cli_failure(&output, phase, elapsed)
    );
    String::from_utf8(output.stdout)
        .unwrap_or_else(|_| panic!("{} returned invalid UTF-8", phase.describe(elapsed)))
}

fn safe_stdout_prefix(output: &Output) -> &'static str {
    // Print only fixed diagnostic prefixes. The rest can include paths, arguments
    // or participant text, even when the line starts with a recognizable error.
    const SAFE_STDOUT_PREFIXES: &[&str] = &[
        "! deadline has elapsed;",
        "! disconnect requested but worker has not exited;",
        "! session closed before replying",
        "! another read is waiting;",
        "! another waiter is active;",
        "! not sent:",
        "! wait timed out;",
        "! IRC disconnected;",
        "! connect failed:",
    ];
    SAFE_STDOUT_PREFIXES
        .iter()
        .copied()
        .find(|prefix| output.stdout.starts_with(prefix.as_bytes()))
        .unwrap_or("<redacted>")
}

const LATE_STATUS_PREFIXES: &[&str] = &[
    "connected;",
    "stopped;",
    "! Session is starting/stopping or unavailable;",
    "Session is starting;",
];

/// What a session said once a call had hit its limit, in fixed words only.
fn late_status(answer: Result<(std::io::Result<Output>, Duration), Duration>) -> String {
    let said = match answer {
        Err(_) => format!("not answered within {CLI_BUDGET:?}"),
        Ok((Err(e), elapsed)) => format!("child I/O failed ({:?}) in {elapsed:?}", e.kind()),
        Ok((Ok(output), elapsed)) => {
            let known = LATE_STATUS_PREFIXES.iter().find(|prefix| {
                output.status.success() && output.stdout.starts_with(prefix.as_bytes())
            });
            match known {
                Some(prefix) => format!("{prefix:?}, answered in {elapsed:?}"),
                None => format!(
                    "ended with {}, stdout prefix {}, in {elapsed:?}",
                    output.status,
                    safe_stdout_prefix(&output)
                ),
            }
        }
    };
    format!("after the time limit: session status {said}")
}

#[track_caller]
fn assert_exit(output: &Output, code: i32) {
    assert_eq!(
        output.status.code(),
        Some(code),
        "unexpected CLI status {}; stdout prefix: {}",
        output.status,
        safe_stdout_prefix(output)
    );
}

#[track_caller]
fn assert_idle(output: &Output) {
    assert_exit(output, 5);
    assert!(
        output.stdout == b"! wait timed out; no events consumed\n",
        "invalid idle output; stdout prefix: {}",
        safe_stdout_prefix(output)
    );
}

fn cli_failure(output: &Output, phase: Phase, elapsed: Duration) -> String {
    const OWNER_LOCK_DEADLINE: &[u8] =
        b"! disconnect requested but worker has not exited; inspect status: deadline has elapsed";
    let category =
        if phase.operation == "disconnect" && output.stdout.starts_with(OWNER_LOCK_DEADLINE) {
            "post-reply owner lock timed out (3s)"
        } else if output.stdout.starts_with(b"! deadline has elapsed;") {
            "IPC exchange timed out"
        } else {
            "unexpected nonzero response"
        };
    let prefix = safe_stdout_prefix(output);
    format!(
        "{}: {category} ({}); stdout prefix: {prefix}",
        phase.describe(elapsed),
        output.status
    )
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Explicitly close the disposable children even when an assertion panics.
        for session in ["trial", "peer"] {
            let _ = std::process::Command::new(env!("CARGO_BIN_EXE_airc"))
                .arg("--state-dir")
                .arg(&self.root)
                .args(["disconnect", session])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }
}

#[track_caller]
fn next<'a>(
    connection: &'a mut client::Connection,
    command: &'static str,
) -> impl Future<Output = Message> + 'a {
    next_in(connection, command, "IRC receive")
}

#[track_caller]
fn next_in<'a>(
    connection: &'a mut client::Connection,
    command: &'static str,
    label: &'static str,
) -> impl Future<Output = Message> + 'a {
    receive(
        connection,
        Phase::new("next", command, label, Duration::from_secs(5)),
    )
}

async fn receive(connection: &mut client::Connection, phase: Phase) -> Message {
    let (message, elapsed) = phase
        .run(async {
            while let Some(message) = connection.inbound.recv().await {
                if message.command == phase.operation {
                    return Some(message);
                }
            }
            None
        })
        .await;
    message.unwrap_or_else(|| panic!("{}: IRC input closed", phase.describe(elapsed)))
}

#[track_caller]
fn send<'a>(
    connection: &'a mut client::Connection,
    text: &'a str,
) -> impl Future<Output = Message> + 'a {
    let phase = Phase::new("next", "PRIVMSG", "chat echo", Duration::from_secs(5));
    async move {
        connection
            .outbound
            .send(vec![Message::new("PRIVMSG", ["#work", text])])
            .await
            .unwrap();
        receive(connection, phase).await
    }
}

#[tokio::test]
async fn named_connection_send_reply_read_replay_and_stopped_lifecycle() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let before = send(&mut human, "before connect").await;
    let root = shared(&before.tags["msgid"]);
    f.connect(&server).await;
    let output = f.ok(&["read", "trial"]).await;
    assert!(
        output.contains(&format!(
            "history {root} #work human(human): before connect"
        )),
        "{output}"
    );
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, output);
    // A local number is refused before anything is sent.
    let local = f
        .cli(&["send", "trial", "#work", "identical", "--reply", "@1"])
        .await;
    assert!(!local.status.success());
    assert!(
        text(&local).starts_with("! not sent: --reply local @N")
            && text(&local).contains("use the message's m: reference"),
        "{}",
        text(&local)
    );
    let confirmed = f
        .ok(&["send", "trial", "#work", "identical", "--reply", &root])
        .await;
    let first = next(&mut human, "PRIVMSG").await;
    assert_eq!(first.params[1], "identical");
    assert_eq!(first.tags["+reply"], before.tags["msgid"]);
    assert!(
        confirmed.contains(&format!("confirmed #work {}", shared(&first.tags["msgid"]))),
        "{confirmed}"
    );
    let confirmed = f.ok(&["send", "trial", "#work", "identical"]).await;
    let second = next(&mut human, "PRIVMSG").await;
    assert!(
        confirmed.contains(&format!(
            "confirmed #work {}",
            shared(&second.tags["msgid"])
        )),
        "{confirmed}"
    );
    assert_ne!(first.tags["msgid"], second.tags["msgid"]);
    assert_ne!(first.tags["+airc-send"], second.tags["+airc-send"]);
    assert!(f.ok(&["read", "trial"]).await.contains("No new events"));
    let before = Instant::now();
    let duplicate = f
        .cli_in(
            "reject duplicate connection",
            &[
                "connect",
                "trial",
                "--config",
                f.path(&server).to_str().unwrap(),
            ],
        )
        .await;
    let elapsed = before.elapsed();
    assert!(
        !duplicate.status.success()
            && text(&duplicate).starts_with("! session is already running or starting"),
        "{}",
        text(&duplicate)
    );
    assert!(elapsed < CLI_BUDGET, "duplicate connect took {elapsed:?}");
    let rejected = f.cli(&["send", "trial", "human", "private denied"]).await;
    assert!(!rejected.status.success());
    assert!(
        String::from_utf8_lossy(&rejected.stdout).contains("rejected by server"),
        "{}",
        String::from_utf8_lossy(&rejected.stdout)
    );
    assert!(
        !String::from_utf8_lossy(&rejected.stdout).contains("\\n"),
        "error must end with a real newline, not an escaped one"
    );
    let batch = f.ok(&["read", "trial"]).await;
    f.ok(&["disconnect", "trial"]).await;
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, batch);
    assert!(f.ok(&["status", "trial"]).await.starts_with("stopped"));
    assert!(
        !f.cli(&["read", "trial", "--wait", "60"])
            .await
            .status
            .success()
    );
    assert!(
        !f.cli(&["send", "trial", "#work", "must not send"])
            .await
            .status
            .success()
    );
    for path in [
        &f.root,
        &f.root.join("trial"),
        &f.root.join("trial/state.json"),
        &f.root.join("trial/owner.lock"),
    ] {
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    server.shutdown().await.unwrap();
}

async fn submit_read(f: &Fixture, wait: u64) -> (BufReader<UnixStream>, Instant) {
    let mut socket = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let request = json!({
        "version": 2,
        "operation": {"op": "read", "wait": wait, "limit": 50, "again": false},
    });
    let started = Instant::now();
    socket
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    (BufReader::new(socket), started)
}

async fn wait_for_read_slot(f: &Fixture, occupied: bool, label: &'static str) {
    Phase::new("probe", "read", label, CLI_BUDGET)
        .run(async {
            loop {
                let probe = f.cli_in(label, &["read", "trial"]).await;
                let output = text(&probe);
                let busy = if probe.status.success() {
                    assert_eq!(output, "No new events.\n", "{label}");
                    false
                } else {
                    assert!(
                        output.starts_with("! another read is waiting;"),
                        "{label}: {output}"
                    );
                    true
                };
                if busy == occupied {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
}

async fn read_reply(socket: &mut BufReader<UnixStream>, label: &'static str) -> Response {
    let (line, _) = Phase::new("ipc", "read", label, Duration::from_secs(10))
        .run(read_line(socket, 32768))
        .await;
    let line = line.expect("read socket reply").expect("reply before EOF");
    serde_json::from_str(&line).expect("named read response")
}

async fn typing_burst(human: &mut client::Connection) {
    let mut typing = Message::new("TAGMSG", ["#work"]);
    typing.tags.insert("+typing".into(), "active".into());
    for _ in 0..30 {
        human.outbound.send(vec![typing.clone()]).await.unwrap();
    }
}

#[tokio::test]
async fn typing_does_not_wake_read_and_concurrent_reader_is_rejected() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;

    let (mut socket, started) = submit_read(&f, 1).await;
    typing_burst(&mut human).await;
    let reply = read_reply(&mut socket, "typing stays quiet for the short read").await;
    let elapsed = started.elapsed();
    assert!(elapsed > Duration::from_millis(700), "{elapsed:?}");
    assert!(reply.ok, "{}", reply.text);
    assert_eq!(reply.text, "No new events.\n");
    drop(socket);

    let (mut socket, _) = submit_read(&f, 60).await;
    wait_for_read_slot(&f, true, "admit the long typing read").await;
    typing_burst(&mut human).await;
    let marker = "message after typing";
    let echo = send(&mut human, marker).await;
    let reply = read_reply(&mut socket, "long read wakes only for the marker").await;
    assert!(reply.ok, "{}", reply.text);
    assert_eq!(
        reply.text,
        format!(
            "{} #work human(human): {marker}\n",
            shared(&echo.tags["msgid"])
        )
    );
    drop(socket);

    // Cancel a separately admitted read before sending any actionable data.
    let (abandoned, _) = submit_read(&f, 60).await;
    wait_for_read_slot(&f, true, "admit the read to cancel").await;
    drop(abandoned);
    wait_for_read_slot(&f, false, "free the abandoned read slot").await;
    send(&mut human, "actionable").await;
    let line = f.ok(&["read", "trial", "--wait", "2"]).await;
    assert!(line.contains("human(human): actionable"), "{line}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

async fn blocked_wait(f: &Fixture) -> BufReader<UnixStream> {
    let mut socket = BufReader::new(
        UnixStream::connect(f.root.join("trial/client.sock"))
            .await
            .unwrap(),
    );
    socket
        .get_mut()
        .write_all(b"{\"version\":2,\"operation\":{\"op\":\"wait\",\"wait\":60}}\n")
        .await
        .unwrap();
    // Observe admission rather than assuming a sleep schedules the worker.
    timeout(Duration::from_secs(5), async {
        loop {
            let probe = f.cli(&["wait", "trial", "--timeout", "0"]).await;
            if probe.status.code() == Some(1) {
                assert!(
                    probe.stdout.starts_with(b"! another waiter is active;"),
                    "{}",
                    safe_stdout_prefix(&probe)
                );
                break;
            }
            assert_idle(&probe);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    socket
}

#[tokio::test]
async fn wait_reports_a_normal_failure_if_its_stdout_is_closed() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    fixture.connect(&server).await;
    fixture.ok(&["read", "trial"]).await;
    let invalid_root = fixture.dir.path().join("not-a-directory");
    std::fs::write(&invalid_root, b"").unwrap();
    for root in [&fixture.root, &invalid_root] {
        for delivery in [false, true] {
            let (read, write) = std::io::pipe().unwrap();
            drop(read);
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"));
            command
                .arg("--state-dir")
                .arg(root)
                .args(["wait", "trial", "--timeout", "0"])
                .stdin(Stdio::null())
                .stdout(Stdio::from(write))
                .kill_on_drop(true);
            if delivery {
                command.arg("--deliver");
            }
            let status = timeout(CLI_BUDGET, command.status())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                status.code(),
                Some(1),
                "root valid: {}, deliver: {delivery}",
                root == &fixture.root
            );
        }
    }
    fixture.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_wait_preserves_usage_help_and_runtime_error_exits() {
    let fixture = Fixture::new();
    for deliver in [false, true] {
        let mut args = vec!["wait", "trial"];
        if deliver {
            args.push("--deliver");
        }
        let base = args.len();
        args.push("--help");
        let help = fixture.cli(&args).await;
        assert_exit(&help, 0);
        let words = text(&help).split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(words.contains("5 on idle timeout"));
        args.truncate(base);
        args.extend(["--timeout", "not-a-number"]);
        assert_exit(&fixture.cli(&args).await, 2);
        args.truncate(base);
        args.extend(["--timeout", "0"]);
        assert_exit(&fixture.cli(&args).await, 1);
    }
    let status = fixture
        .cli(&["wait", "trial", "--deliver", "--max-bytes", "1"])
        .await;
    assert_exit(&status, 1);
    let status = fixture
        .cli(&["wait", "trial", "--timeout", "18446744073709551615"])
        .await;
    assert_exit(&status, 1);
    assert!(text(&status).contains("wait timeout is too large"));
}

#[tokio::test]
async fn wait_is_non_consuming_ignores_typing_and_preserves_last_read() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    let initial = f.ok(&["read", "trial"]).await;
    let idle = f.cli(&["wait", "trial", "--timeout", "0"]).await;
    assert_idle(&idle);
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, initial);

    let mut waiting = blocked_wait(&f).await;
    let mut typing = Message::new("TAGMSG", ["#work"]);
    typing.tags.insert("+typing".into(), "active".into());
    for _ in 0..30 {
        human.outbound.send(vec![typing.clone()]).await.unwrap();
    }
    assert!(
        timeout(Duration::from_millis(150), read_line(&mut waiting, 16384))
            .await
            .is_err()
    );
    // Waiting for readiness does not monopolize the separate read operation.
    let latest = f.ok(&["read", "trial"]).await;
    assert!(latest.contains("No new events"));
    send(&mut human, "wake without consuming me").await;
    let line = timeout(Duration::from_secs(5), read_line(&mut waiting, 16384))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["ready"], true);
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, latest);
    // An unread event keeps readiness true until a normal read consumes it.
    for args in [
        vec!["wait", "trial"],
        vec!["wait", "trial", "--timeout", "0"],
    ] {
        assert!(f.ok(&args).await.contains("Unread events available"));
    }
    let messages = f.ok(&["read", "trial"]).await;
    assert_eq!(messages.matches("wake without consuming me").count(), 1);
    assert_idle(&f.cli(&["wait", "trial", "--timeout", "1"]).await);
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, messages);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn canceled_wait_releases_its_slot_and_shutdown_wakes_waiter() {
    let f = Fixture::new();
    let server = f.start().await;
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    assert!(f.ok(&["status", "trial"]).await.contains("waiter: none"));
    let canceled = blocked_wait(&f).await;
    let status = f.ok(&["status", "trial"]).await;
    let waiter = status
        .lines()
        .find(|line| line.starts_with("waiter:"))
        .unwrap();
    assert!(
        waiter.starts_with("waiter: armed wake=messages since="),
        "{waiter}"
    );
    let (since, deadline) = waiter
        .split_once(" since=")
        .unwrap()
        .1
        .split_once(" deadline=")
        .unwrap();
    let since = chrono::DateTime::parse_from_rfc3339(since).unwrap();
    let deadline = chrono::DateTime::parse_from_rfc3339(deadline).unwrap();
    assert!((deadline - since).num_seconds() <= 60);
    drop(canceled);
    // Read-only status remains available while the canceled socket unwinds.
    timeout(Duration::from_secs(5), async {
        loop {
            let probe = f.cli(&["wait", "trial", "--timeout", "0"]).await;
            if probe.status.code() == Some(5) {
                assert_idle(&probe);
                break;
            }
            assert_exit(&probe, 1);
            assert!(
                probe.stdout.starts_with(b"! another waiter is active;"),
                "{}",
                safe_stdout_prefix(&probe)
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(f.ok(&["status", "trial"]).await.starts_with("connected"));
    assert!(f.ok(&["status", "trial"]).await.contains("waiter: none"));
    let mut waiting = blocked_wait(&f).await;
    f.ok(&["disconnect", "trial"]).await;
    let line = timeout(Duration::from_secs(5), read_line(&mut waiting, 16384))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(line.contains("explicitly disconnected"), "{line}");
    let stopped = f.cli(&["wait", "trial"]).await;
    assert_exit(&stopped, 1);
    assert!(String::from_utf8_lossy(&stopped.stdout).contains("is stopped"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn reconnect_retains_unread_state_and_reports_history_retention_gap() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let echo = send(&mut human, "unread before disconnect").await;
    let checkpoint = format!("history #work after=msgid={}", echo.tags["msgid"]);
    eventually(
        || f.ok_in("wait for unread checkpoint", &["status", "trial"]),
        |status| {
            has_live_checkpoint(status, &checkpoint)
                && status
                    .lines()
                    .next()
                    .and_then(|line| line.rsplit_once("; unread="))
                    .is_some_and(|(_, count)| count.parse::<usize>().is_ok_and(|count| count > 0))
        },
    )
    .await;
    f.ok(&["disconnect", "trial"]).await;
    for n in 0..7 {
        send(&mut human, &format!("offline {n}")).await;
    }
    f.connect(&server).await;
    let text = f.ok(&["read", "trial"]).await;
    assert!(text.contains("unread before disconnect"), "{text}");
    assert!(
        text.contains("GAP") && text.contains("HISTORY_LOST"),
        "{text}"
    );
    assert!(
        text.contains("history") && text.contains("offline 6"),
        "{text}"
    );
    assert!(!text.contains("offline 0"));
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn catchup_wakes_once_with_references_and_keeps_history_readable() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    f.ok(&["disconnect", "trial"]).await;
    let mention = send(&mut human, "@alice one offline task").await;
    send(&mut human, "offline context").await;
    f.connect(&server).await;
    let delivered = f
        .ok(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--max-bytes",
            "1024",
            "--timeout",
            "8",
        ])
        .await;
    let reference = shared(&mention.tags["msgid"]);
    assert!(delivered.contains("CATCHUP"), "{delivered}");
    assert!(delivered.contains(&reference), "{delivered}");
    assert!(!delivered.contains("one offline task"), "{delivered}");
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains("history") && read.contains("one offline task"),
        "{read}"
    );
    let full = f.ok(&["catch-up", "trial"]).await;
    assert!(
        full.contains(&reference) && full.contains("#work"),
        "{full}"
    );
    f.ok(&["disconnect", "trial"]).await;
    assert_eq!(f.ok(&["catch-up", "trial"]).await, full);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn catchup_counts_initial_history_without_a_departure_and_stays_quiet_without_activity() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let mention = send(&mut human, "@alice before first connect").await;
    f.connect(&server).await;
    let full = f.ok(&["catch-up", "trial"]).await;
    assert!(
        full.contains("no server record") && full.contains("(latest page): messages 1, mentions 1"),
        "{full}"
    );
    assert!(full.contains(&shared(&mention.tags["msgid"])), "{full}");
    f.ok(&["read", "trial"]).await;
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let quiet = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "0",
        ])
        .await;
    assert_idle(&quiet);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn catchup_lists_pre_checkpoint_mentions_with_and_without_saved_positions() {
    for saved in [false, true] {
        let mut f = Fixture::new();
        f.config.limits.history_per_channel = 64;
        f.config.limits.history_page = 20;
        let server = f.start().await;
        f.config.listen = server.address;
        if saved {
            let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
            send(&mut human, "checkpoint").await;
            f.connect(&server).await;
            f.ok_in("read saved checkpoint", &["read", "trial"]).await;
            f.ok_in(
                "disconnect before seeding history",
                &["disconnect", "trial"],
            )
            .await;
        }
        server.shutdown().await.unwrap();

        let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let after = if saved { 21 } else { 1 };
        let seeded: Vec<_> = (0..=after)
            .map(|id| uuid::Uuid::from_u128(id).to_string())
            .collect();
        {
            let db = rusqlite::Connection::open(&f.config.database).unwrap();
            for id in &seeded {
                let mut row = Message::new("PRIVMSG", ["#work", "@alice tied timestamp"]);
                row.prefix = Some("human!human@airc".into());
                row.tags.insert("account".into(), "human".into());
                row.tags.insert("time".into(), time.clone());
                row.tags.insert("msgid".into(), id.clone());
                db.execute(
                    "INSERT INTO messages(id,channel,time,message) VALUES (?1,'#work',?2,?3)",
                    rusqlite::params![id, time, serde_json::to_string(&row).unwrap()],
                )
                .unwrap();
            }
            db.execute(
                "INSERT INTO account_checkpoints(account,time,seq)
                 SELECT 'alice',?1,seq FROM messages WHERE id=?2",
                rusqlite::params![time, seeded[0]],
            )
            .unwrap();
        }
        let server = f.start().await;
        f.connect(&server).await;
        let notice = f
            .ok(&[
                "wait",
                "trial",
                "--deliver",
                "--wake",
                "mentions",
                "--max-bytes",
                "1024",
                "--timeout",
                "8",
            ])
            .await;
        assert!(
            notice.contains("CATCHUP") && !notice.contains("record truncated"),
            "{notice}"
        );
        if saved {
            assert!(
                notice.contains("Full list: airc catch-up trial"),
                "{notice}"
            );
        }
        let full = f.ok(&["catch-up", "trial"]).await;
        assert!(
            full.contains(&format!("messages {after}, mentions {after}")),
            "{full}"
        );
        assert!(full.contains("mentions from before the record 1"), "{full}");
        assert_eq!(full.matches(&shared(&seeded[0])).count(), 1, "{full}");
        assert_eq!(
            full.matches(&shared(&seeded[1])).count(),
            usize::from(!saved),
            "{full}"
        );
        assert!(full.contains(&shared(&seeded[after as usize])), "{full}");
        let history = f
            .ok_in("read recovered checkpoint history", &["read", "trial"])
            .await;
        assert!(
            history.contains("history") && history.contains("@alice tied timestamp"),
            "{history}"
        );
        f.ok_in("disconnect after catch-up", &["disconnect", "trial"])
            .await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn catchup_counts_mentions_on_multiline_fallback_continuations() {
    for before_departure in [false, true] {
        let f = Fixture::new();
        let server = f.start().await;
        let (port, _proxy) = fault_proxy(&server, Fault::NoMultiline).await;
        let mut alice = f.client(&server, "alice");
        alice.port = port;
        write_private(
            &f.dir.path().join("alice.toml"),
            toml::to_string(&alice).unwrap().as_bytes(),
        )
        .unwrap();
        if before_departure {
            f.connect(&server).await;
        }
        let human_config = f.dir.path().join("human.toml");
        write_private(
            &human_config,
            toml::to_string(&f.client(&server, "human"))
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
        f.ok(&[
            "connect",
            "writer",
            "--config",
            human_config.to_str().unwrap(),
        ])
        .await;
        let sent = f
            .cli_stdin(
                &["send", "writer", "#work", "--stdin"],
                "first line\n@alice continuation",
            )
            .await;
        assert!(sent.status.success(), "{}", text(&sent));
        let reference = text(&sent)
            .split_whitespace()
            .find(|word| word.starts_with("m:"))
            .unwrap()
            .trim_end_matches(';')
            .to_string();
        if before_departure {
            f.ok(&["disconnect", "trial"]).await;
        }
        // A separate local client exercises recreation without a saved position.
        f.ok(&[
            "connect",
            "fresh",
            "--config",
            f.path(&server).to_str().unwrap(),
        ])
        .await;
        let report = f.ok(&["catch-up", "fresh"]).await;
        let expected = if before_departure {
            "mentions from before the record 1"
        } else {
            "mentions 1"
        };
        assert!(
            report.contains(expected) && report.contains(&reference),
            "{report}"
        );
        assert_eq!(report.matches(&reference).count(), 1, "{report}");
        f.ok(&["disconnect", "fresh"]).await;
        f.ok(&["disconnect", "writer"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn catchup_large_fallback_classifies_the_final_continuation() {
    let mut f = Fixture::new();
    f.config.limits.multiline_bytes = 512 * 1024;
    f.config.limits.multiline_lines = 1024;
    f.start().await.shutdown().await.unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let body = format!(
        "{}{} @alice",
        format!("{}\n", "x".repeat(400)).repeat(699),
        "x".repeat(393)
    );
    {
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        let mut row = Message::new("PRIVMSG", ["#work", &body]);
        row.prefix = Some("human!human@airc".into());
        row.tags.insert("account".into(), "human".into());
        row.tags.insert("time".into(), time.clone());
        row.tags.insert("msgid".into(), id.clone());
        db.execute(
            "INSERT INTO messages(id,channel,time,message) VALUES (?1,'#work',?2,?3)",
            rusqlite::params![id, time, serde_json::to_string(&row).unwrap()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO account_departures(account,time,seq) SELECT 'alice',?1,seq FROM messages WHERE id=?2",
            rusqlite::params![time, id],
        ).unwrap();
    }
    let server = f.start().await;
    let (port, _proxy) = fault_proxy(&server, Fault::NoMultiline).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    let report = f.ok(&["catch-up", "trial"]).await;
    assert!(
        report.contains("mentions from before the record 1"),
        "{report}"
    );
    assert_eq!(report.matches(&shared(&id)).count(), 1, "{report}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn catchup_counts_a_recovered_reply_to_the_accounts_fetched_parent() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["send", "trial", "#work", "parent"]).await;
    let parent = next(&mut human, "PRIVMSG").await;
    let mut reply = Message::new("PRIVMSG", ["#work", "done"]);
    reply
        .tags
        .insert("+reply".into(), parent.tags["msgid"].clone());
    human.outbound.send(vec![reply]).await.unwrap();
    let reply = next(&mut human, "PRIVMSG").await;
    f.ok(&["disconnect", "trial"]).await;
    f.ok(&[
        "connect",
        "fresh",
        "--config",
        f.path(&server).to_str().unwrap(),
    ])
    .await;
    let report = f.ok(&["catch-up", "fresh"]).await;
    assert!(
        report.contains("mentions from before the record 1"),
        "{report}"
    );
    assert_eq!(
        report.matches(&shared(&reply.tags["msgid"])).count(),
        1,
        "{report}"
    );
    assert!(!report.contains(&shared(&parent.tags["msgid"])), "{report}");
    f.ok(&["disconnect", "fresh"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn catchup_older_notice_still_opens_its_report_after_another_reconnect() {
    let mut f = Fixture::new();
    f.config.limits.history_per_channel = 64;
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    f.ok(&["disconnect", "trial"]).await;
    let first = send(&mut human, "@alice first from previous report").await;
    for _ in 0..24 {
        send(&mut human, "@alice more in previous report").await;
    }
    f.connect(&server).await;
    f.ok(&["disconnect", "trial"]).await;
    let latest = send(&mut human, "@alice newest report").await;
    f.connect(&server).await;
    let replay = f.ok(&["read", "trial"]).await;
    let first_ref = shared(&first.tags["msgid"]);
    assert!(!replay.contains(&first_ref), "{replay}");
    let command = replay
        .lines()
        .find(|line| line.contains("Full list: airc catch-up trial"))
        .expect(&replay);
    let id = command.split_whitespace().last().unwrap();
    let previous = f.ok(&["catch-up", "trial", id]).await;
    assert!(previous.contains(&first_ref), "{previous}");
    let current = f.ok(&["catch-up", "trial"]).await;
    assert!(
        current.contains(&shared(&latest.tags["msgid"])),
        "{current}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn discarded_ipc_read_is_recoverable_and_stale_socket_is_not_a_live_session() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    send(&mut human, "lost stdout").await;
    let mut stream = BufReader::new(
        UnixStream::connect(f.root.join("trial/client.sock"))
            .await
            .unwrap(),
    );
    stream.get_mut().write_all(b"{\"version\":2,\"operation\":{\"op\":\"read\",\"wait\":2,\"limit\":50,\"again\":false}}\n").await.unwrap();
    // Consume/discard the IPC result as a shell tool with lost stdout would.
    let line = read_line(&mut stream, 32768).await.unwrap().unwrap();
    let value: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert!(value["text"].as_str().unwrap().contains("lost stdout"));
    drop(stream);
    let again = f.ok(&["read", "trial", "--again"]).await;
    assert_eq!(again, value["text"].as_str().unwrap());
    f.ok(&["disconnect", "trial"]).await;
    let stale = std::os::unix::net::UnixListener::bind(f.root.join("trial/client.sock")).unwrap();
    drop(stale);
    assert!(f.ok(&["status", "trial"]).await.starts_with("stopped"));
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, again);
    f.connect(&server).await;
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn local_socket_rejects_protocol_mismatch_and_unsafe_state_roots() {
    let f = Fixture::new();
    let server = f.start().await;
    f.connect(&server).await;
    let mut stream = BufReader::new(
        UnixStream::connect(f.root.join("trial/client.sock"))
            .await
            .unwrap(),
    );
    let request = format!("{}\n", json!({"version":999,"operation":{"op":"status"}}));
    stream
        .get_mut()
        .write_all(request.as_bytes())
        .await
        .unwrap();
    let line = read_line(&mut stream, 32768).await.unwrap().unwrap();
    assert!(line.contains("version mismatch"));
    f.ok(&["disconnect", "trial"]).await;
    std::fs::set_permissions(&f.root, std::fs::Permissions::from_mode(0o755)).unwrap();
    let out = f.cli(&["status", "trial"]).await;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("private directory"));
    std::fs::set_permissions(&f.root, std::fs::Permissions::from_mode(0o700)).unwrap();
    server.shutdown().await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn killed_worker_reports_unclean_exit_and_recovers_without_losing_read_replay() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    let batch = f.ok(&["read", "trial"]).await;
    let stream = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let pid = stream.peer_cred().unwrap().pid().unwrap();
    assert!(
        tokio::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .await
            .unwrap()
            .success()
    );
    drop(stream);
    for _ in 0..100 {
        let status = text(&f.cli(&["status", "trial"]).await);
        if status.starts_with("stopped") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.starts_with("stopped") && status.contains("without a recorded shutdown"),
        "{status}"
    );
    assert!(
        status.contains("waiter: unknown (worker not running)"),
        "{status}"
    );
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, batch);
    next(&mut human, "QUIT").await;
    send(&mut human, "while stopped").await;
    f.connect(&server).await;
    let recovered = f.ok(&["read", "trial"]).await;
    assert!(
        recovered.contains("without a recorded shutdown") && recovered.contains("while stopped"),
        "{recovered}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

// Fault injection is on the real IRC socket, after SASL/JOIN. No production
// test switches or timing changes are needed to cover uncertain delivery.
#[derive(Clone, Copy)]
enum Fault {
    ObserveHistory,
    LoseSixthAfter,
    BeforeSend,
    AfterCommit,
    EchoTimeout,
    AwayAfterCommit,
    AwayTimeout,
    /// Never deliver this session's own PART confirmation.
    PartTimeout,
    /// Hold #extra's automatic JOIN topic/NAMES replies until a TOPIC passes.
    DelaySetup,
    DelaySetupReadIds,
    /// Keep a reconnect's history batch open until a live AWAY is forwarded.
    PresenceDuringRecovery,
    /// Pause the first history request and optionally defer live SYSTEM to CATCHUP.
    SystemDuringRecovery {
        late: bool,
    },
    SystemWrongPrefix {
        startup: bool,
    },
    /// Move the second rejoin's history page behind a newer live member message.
    SystemRejoinPage,
    NoMultiline,
}

struct FaultProxy {
    task: tokio::task::JoinHandle<()>,
    history_open: std::sync::Arc<tokio::sync::Notify>,
    resume_history: std::sync::Arc<tokio::sync::Notify>,
    history_requests: std::sync::Arc<std::sync::Mutex<Vec<Vec<String>>>>,
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn system_prefix_probe() -> String {
    let good = Message::parse(
        "@airc.dev/system-channels=#work;airc.dev/system-publisher=controller;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01;time=2026-12-12T11:00:00.000Z :test.airc SYSTEM #work 1 test.status info :valid SYSTEM after bad prefix"
    ).unwrap();
    let mut bad = good.clone();
    bad.prefix = Some("wrong.airc".into());
    bad.tags.insert(
        "msgid".into(),
        "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02".into(),
    );
    bad.params[4] = "wrong-prefix SYSTEM".into();
    bad.encode().unwrap() + &good.encode().unwrap()
}

async fn fault_proxy(server: &RunningServer, fault: Fault) -> (u16, FaultProxy) {
    use tokio::net::{TcpListener, TcpStream};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = server.address.unwrap();
    let history_open = std::sync::Arc::new(tokio::sync::Notify::new());
    let signal = history_open.clone();
    let resume_history = std::sync::Arc::new(tokio::sync::Notify::new());
    let resume = resume_history.clone();
    let history_requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded_history = history_requests.clone();
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        let mut connection_number = 0;
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted.unwrap();
                    connection_number += 1;
                    let inject = match fault {
                        Fault::PresenceDuringRecovery | Fault::LoseSixthAfter => connection_number > 1,
                        Fault::SystemDuringRecovery { late: false } => connection_number == 2,
                        _ => connection_number == 1,
                    };
                    let history_open = signal.clone();
                    let resume_history = resume.clone();
                    let recorded_history = recorded_history.clone();
                    connections.spawn(async move {
                        let server = TcpStream::connect(target).await.unwrap();
                        let (read, mut write) = stream.into_split();
                        let (remote, mut upstream) = server.into_split();
                        let mut read = BufReader::new(read);
                        let mut remote = BufReader::new(remote);
                        let to_server = async {
                            let mut held_history = false;
                            let mut after = 0;
                            while let Ok(Some(mut line)) = read_line(&mut read, 4608).await {
                                let mut message = Message::parse(&line).unwrap();
                                if message.command == "CHATHISTORY"
                                    && matches!(fault, Fault::ObserveHistory | Fault::LoseSixthAfter)
                                {
                                    recorded_history.lock().unwrap().push(message.params.clone());
                                    if inject && matches!(fault, Fault::LoseSixthAfter) && message.params[0] == "AFTER" {
                                        after += 1;
                                        if after == 6 {
                                            message.params[2] = "msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b99".into();
                                            line = message.encode().unwrap();
                                        }
                                    }
                                }
                                if inject && matches!(fault, Fault::BeforeSend) && message.command == "PRIVMSG" { break; }
                                if inject && !held_history && matches!(fault, Fault::SystemDuringRecovery { .. })
                                    && message.command == "CHATHISTORY"
                                {
                                    held_history = true;
                                    history_open.notify_one();
                                    resume_history.notified().await;
                                }
                                if upstream.write_all(line.as_bytes()).await.is_err() { break; }
                            }
                        };
                        let from_server = async {
                            let mut held = Vec::new();
                            let mut released = false;
                            let mut opening = None;
                            let mut history_end = None;
                            let mut transition_forwarded = false;
                            let mut deferred_system = Vec::new();
                            let mut work_pages = 0;
                            let mut guarded_rejoin = None;
                            while let Ok(Some(line)) = read_line(&mut remote, 4608).await {
                                let mut message = Message::parse(&line).unwrap();
                                let live_system = message.command == "SYSTEM" && message.tags.contains_key("airc.dev/system-channels");
                                if inject && matches!(fault, Fault::SystemWrongPrefix { startup: true })
                                    && message.command == "JOIN" && message.prefix.as_deref() == Some("alice!alice@airc")
                                {
                                    let output = line + &system_prefix_probe();
                                    if write.write_all(output.as_bytes()).await.is_err() { break; }
                                    continue;
                                }
                                if inject && matches!(fault, Fault::SystemWrongPrefix { startup: false }) && live_system {
                                    if write.write_all(system_prefix_probe().as_bytes()).await.is_err() { break; }
                                    continue;
                                }
                                if inject && matches!(fault, Fault::SystemDuringRecovery { late: true }) {
                                    if live_system {
                                        assert!(deferred_system.len() < 2);
                                        deferred_system.push(line);
                                        continue;
                                    }
                                    if message.command == "BATCH"
                                        && message.params.get(1).is_some_and(|kind| kind == "airc.dev/catch-up")
                                    {
                                        for frame in deferred_system.drain(..) {
                                            if write.write_all(frame.as_bytes()).await.is_err() { return; }
                                        }
                                    }
                                }
                                if inject && matches!(fault, Fault::SystemRejoinPage) {
                                    let batch = message.params.first().map(String::as_str);
                                    if message.command == "BATCH"
                                        && message.params.get(1).is_some_and(|kind| kind == "chathistory")
                                        && message.params.get(2).is_some_and(|channel| channel == "#work")
                                        && let Some(id) = batch.and_then(|id| id.strip_prefix('+'))
                                    {
                                        work_pages += 1;
                                        if work_pages == 3 {
                                            guarded_rejoin = Some(id.to_owned());
                                            history_open.notify_one();
                                        }
                                    }
                                    if let Some(id) = &guarded_rejoin {
                                        if (message.command == "BATCH" && batch.is_some_and(|edge| {
                                            edge.strip_prefix(['+', '-']) == Some(id.as_str())
                                        })) || message.tags.get("batch") == Some(id) {
                                            held.push(line);
                                            continue;
                                        }
                                        if message.command == "PRIVMSG" {
                                            if write.write_all(line.as_bytes()).await.is_err() { break; }
                                            for frame in held.drain(..) {
                                                if write.write_all(frame.as_bytes()).await.is_err() { return; }
                                            }
                                            guarded_rejoin = None;
                                            continue;
                                        }
                                    }
                                }
                                if matches!(fault, Fault::NoMultiline | Fault::DelaySetup)
                                    && message.command == "CAP"
                                    && message.params.get(1).is_some_and(|p| p == "LS")
                                    && let Some(caps) = message.params.last_mut()
                                {
                                    *caps = caps.split_whitespace().filter(|cap| match fault {
                                        Fault::NoMultiline => !cap.starts_with("draft/multiline="),
                                        Fault::DelaySetup => *cap != "airc.dev/read-id",
                                        _ => true,
                                    }).collect::<Vec<_>>().join(" ");
                                    if write.write_all(message.encode().unwrap().as_bytes()).await.is_err() { break; }
                                    continue;
                                }
                                if inject && matches!(fault, Fault::PresenceDuringRecovery) {
                                    if opening.is_none() && message.command == "BATCH"
                                        && message.params.get(1).is_some_and(|p| p == "chathistory")
                                        && let Some(id) = message.params[0].strip_prefix('+')
                                    {
                                        opening = Some(format!("-{id}"));
                                        if write.write_all(line.as_bytes()).await.is_err() { break; }
                                        history_open.notify_one();
                                        continue;
                                    }
                                    if !transition_forwarded && message.command == "BATCH"
                                        && message.params.first() == opening.as_ref()
                                    {
                                        history_end = Some(line);
                                        continue;
                                    }
                                    if message.command == "AWAY"
                                        && message.prefix.as_deref() == Some("human!human@airc")
                                        && message.params == ["@watcher handoff while fetching history"]
                                    {
                                        if write.write_all(line.as_bytes()).await.is_err() { break; }
                                        transition_forwarded = true;
                                        if let Some(end) = history_end.take()
                                            && write.write_all(end.as_bytes()).await.is_err()
                                        {
                                            break;
                                        }
                                        continue;
                                    }
                                }
                                if inject && matches!(fault, Fault::PartTimeout) && message.command == "PART"
                                    && message.prefix.as_deref().is_some_and(|p| p.starts_with("alice!")) {
                                    std::future::pending::<()>().await;
                                }
                                let field = if message.command == "353" { 2 } else { 1 };
                                let setup = ["331", "332", "353", "366"].contains(&message.command.as_str())
                                    && message.params.get(field).is_some_and(|c| c == "#extra");
                                if inject && matches!(fault, Fault::DelaySetup | Fault::DelaySetupReadIds)
                                    && setup && !released
                                    && (!matches!(fault, Fault::DelaySetupReadIds)
                                        || !matches!(message.command.as_str(), "331" | "332")
                                        || !held.iter().any(|frame: &String| {
                                            Message::parse(frame).is_ok_and(|msg| matches!(msg.command.as_str(), "331" | "332"))
                                        }))
                                {
                                    held.push(line);
                                    continue;
                                }
                                if inject && message.command == "PRIVMSG" && message.tags.contains_key("+airc-send") {
                                    if matches!(fault, Fault::EchoTimeout) { std::future::pending::<()>().await; }
                                    if matches!(fault, Fault::AfterCommit) { break; }
                                }
                                if inject && message.command == "306" {
                                    if matches!(fault, Fault::AwayTimeout) { std::future::pending::<()>().await; }
                                    if matches!(fault, Fault::AwayAfterCommit) { break; }
                                }
                                if write.write_all(line.as_bytes()).await.is_err() { break; }
                                if !released && message.command == "TOPIC" && message.params.first().is_some_and(|c| c == "#extra") {
                                    // Only the first JOIN's setup is delayed; later replies pass.
                                    released = true;
                                    for line in held.drain(..) {
                                        if write.write_all(line.as_bytes()).await.is_err() { return; }
                                    }
                                }
                            }
                        };
                        tokio::select! { _ = to_server => {}, _ = from_server => {} }
                    });
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {},
            }
        }
    });
    (
        port,
        FaultProxy {
            task,
            history_open,
            resume_history,
            history_requests,
        },
    )
}

async fn uncertain_scenario(fault: Fault) {
    let phase = match fault {
        Fault::BeforeSend => "fault BeforeSend",
        Fault::AfterCommit => "fault AfterCommit",
        Fault::EchoTimeout => "fault EchoTimeout",
        _ => unreachable!(),
    };
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let (port, _proxy) = fault_proxy(&server, fault).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect_in(&server, phase).await;
    f.ok_in(phase, &["read", "trial"]).await;
    let sending = f.cli_in(
        phase,
        &["send", "trial", "#work", "never automatically resend"],
    );
    let concurrent = async {
        if matches!(fault, Fault::EchoTimeout) {
            let observed = next_in(&mut human, "PRIVMSG", phase).await;
            assert_eq!(observed.params[1], "never automatically resend");
            let second = f
                .cli_in(phase, &["send", "trial", "#work", "must not be queued"])
                .await;
            assert!(!second.status.success());
            assert!(
                String::from_utf8_lossy(&second.stdout)
                    .contains("another send awaits confirmation")
            );
        }
    };
    let (output, ()) = tokio::join!(sending, concurrent);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("uncertain"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    // Explicit disconnect also acts as a process-exit barrier if it was already
    // torn down by the network fault. It does not replay the pending request.
    until_stopped(|| probe_stopping(&f, phase)).await;
    f.connect_in(&server, phase).await;
    let status = f.ok_in(phase, &["status", "trial"]).await;
    let text = f.ok_in(phase, &["read", "trial"]).await;
    if matches!(fault, Fault::BeforeSend) {
        assert!(status.contains("uncertain"), "{status}");
        assert!(!status.contains("confirmed #work"));
    } else {
        if matches!(fault, Fault::AfterCommit) {
            let observed = next_in(&mut human, "PRIVMSG", phase).await;
            assert_eq!(observed.params[1], "never automatically resend");
        }
        assert!(status.contains("confirmed #work"), "{status}");
        assert!(text.contains("recovered send"), "{text}");
    }
    human
        .outbound
        .send(vec![Message::new(
            "CHATHISTORY",
            ["LATEST", "#work", "*", "20"],
        )])
        .await
        .unwrap();
    next_in(&mut human, "BATCH", phase).await;
    let mut count = 0;
    loop {
        let m = human.inbound.recv().await.unwrap();
        if m.command == "BATCH" {
            break;
        }
        if m.command == "PRIVMSG" {
            count += 1;
        }
    }
    assert_eq!(
        count,
        usize::from(!matches!(fault, Fault::BeforeSend)),
        "a mutation was replayed"
    );
    f.ok_in(phase, &["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn disconnect_before_send_is_uncertain_but_not_replayed() {
    uncertain_scenario(Fault::BeforeSend).await;
}
#[tokio::test]
async fn disconnect_after_commit_recovers_echo_without_resending() {
    uncertain_scenario(Fault::AfterCommit).await;
}
#[tokio::test]
async fn echo_timeout_closes_connection_and_recovery_does_not_resend() {
    uncertain_scenario(Fault::EchoTimeout).await;
}

fn has_live_checkpoint(status: &str, checkpoint: &str) -> bool {
    let mut lines = status.lines();
    lines
        .next()
        .is_some_and(|line| line.starts_with("connected;"))
        && lines.any(|line| line == checkpoint)
}

#[tokio::test]
async fn named_recovery_pages_multiline_fallback_without_losing_or_miscounting_lines() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    let anchor = send(&mut human, "anchor").await;
    let msgid = &anchor.tags["msgid"];
    let checkpoint = format!("history #work after=msgid={msgid}");
    eventually(
        || f.ok_in("wait for anchor checkpoint", &["status", "trial"]),
        |status| has_live_checkpoint(status, &checkpoint),
    )
    .await;
    let read = f.ok_in("read anchor", &["read", "trial"]).await;
    let expected = format!("{} #work human(human): anchor", shared(msgid));
    assert!(
        read.lines().any(|line| line == expected),
        "anchor read: {:?}",
        read.chars().take(512).collect::<String>()
    );
    f.ok_in(
        "disconnect before offline traffic",
        &["disconnect", "trial"],
    )
    .await;
    // Send raw multiline traffic while the named client is offline.
    let stream = tokio::net::TcpStream::connect(server.address.unwrap())
        .await
        .unwrap();
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let token = TOKEN;
    write
        .write_all(
            format!(
                "CAP REQ :batch draft/multiline message-tags\r\nPASS human:{token}\r\nNICK raw\r\n\
                 USER raw 0 * :raw\r\nCAP END\r\nJOIN #work\r\n\
                 BATCH +x draft/multiline #work\r\n@batch=x PRIVMSG #work :first line\r\n\
                 @batch=x PRIVMSG #work :\r\n@batch=x PRIVMSG #work :third line\r\nBATCH -x\r\n\
                 PRIVMSG #work :after\r\nPING :done\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let line = read_line(&mut read, 8192).await.unwrap().unwrap();
            if line.contains("PONG") && line.contains("done") {
                break;
            }
        }
    })
    .await
    .unwrap();
    f.connect(&server).await;
    let text = f.ok_in("read recovered history", &["read", "trial"]).await;
    for expected in ["first line", "third line", "after"] {
        assert!(text.contains(expected), "{text}");
    }
    assert!(!text.contains("GAP"), "{text}");
    f.ok_in("disconnect after recovery", &["disconnect", "trial"])
        .await;
    server.shutdown().await.unwrap();
}

impl Fixture {
    /// Run the CLI with `input` on stdin.
    async fn cli_stdin(&self, args: &[&str], input: &str) -> Output {
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
            .arg("--state-dir")
            .arg(&self.root)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(input.as_bytes()).await.unwrap();
        drop(stdin);
        timeout(Duration::from_secs(30), child.wait_with_output())
            .await
            .unwrap()
            .unwrap()
    }
}

#[track_caller]
fn assembled<'a>(
    connection: &'a mut client::Connection,
    phase: &'static str,
) -> impl Future<Output = Message> + 'a {
    receive(
        connection,
        Phase::new("assembled", "PRIVMSG", phase, Duration::from_secs(10)),
    )
}

#[tokio::test]
async fn named_multiline_sends_reads_and_recovers_one_logical_message() {
    let mut f = Fixture::new();
    f.config.limits.multiline_bytes = 2048;
    let server = f.start().await;
    let mut human = client::connect_with(&f.client(&server, "human"), true)
        .await
        .unwrap();
    assert!(
        human.multiline.is_some(),
        "server advertises draft/multiline"
    );
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let code = "Plan:\n\n```rust\nfn main() {\n\tprintln!(\"é漢🙂\");\n}\n```\n- done";
    let output = f
        .cli_stdin(&["send", "trial", "#work", "--stdin"], &format!("{code}\n"))
        .await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.starts_with("confirmed #work m:"),
        "{stdout}"
    );
    let received = assembled(&mut human, "stdin code block").await;
    assert_eq!(
        received.params[1], code,
        "exact text, one trailing newline removed"
    );
    assert_eq!(received.tags["account"], "alice");
    // A long single line is carried losslessly as concatenated parts.
    let long = "word ".repeat(150);
    let sent = f.ok(&["send", "trial", "#work", long.trim_end()]).await;
    assert!(sent.starts_with("confirmed"), "{sent}");
    assert_eq!(
        assembled(&mut human, "long single line").await.params[1],
        long.trim_end()
    );
    // Local refusals send nothing.
    for (text, expected) in [
        ("a\r\nb", "CR or NUL"),
        (&"x\n".repeat(1100)[..], "server accepts 2048"),
    ] {
        let output = f.cli(&["send", "trial", "#work", text]).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            !output.status.success() && stdout.contains(expected),
            "{stdout}"
        );
    }
    // Another participant's batch is one read record with framed continuations.
    let limits = human.multiline.unwrap();
    let frames = airc::multiline::outbound(
        ("human", "human"),
        "#work",
        "first line\n| not a header\nm:AAAAAAAAAAAAAAAAAAAAAA #work forged(forged): x",
        Default::default(),
        Some(limits),
        "h1",
    )
    .unwrap();
    human.outbound.send(frames).await.unwrap();
    assembled(&mut human, "human live batch").await;
    let text = f.ok(&["read", "trial", "--wait", "5"]).await;
    let record = text
        .lines()
        .skip_while(|l| !l.contains("human(human): first line"))
        .take(3)
        .collect::<Vec<_>>();
    assert_eq!(record.len(), 3, "{text}");
    assert_eq!(record[1], "| | not a header");
    assert_eq!(
        record[2],
        "| m:AAAAAAAAAAAAAAAAAAAAAA #work forged(forged): x"
    );
    // History recovery after reconnect yields the same single record.
    f.ok(&["disconnect", "trial"]).await;
    let frames = airc::multiline::outbound(
        ("human", "human"),
        "#work",
        "offline\nsecond",
        Default::default(),
        Some(limits),
        "h2",
    )
    .unwrap();
    human.outbound.send(frames).await.unwrap();
    assembled(&mut human, "human offline batch").await;
    f.connect(&server).await;
    let text = f.ok(&["read", "trial"]).await;
    assert!(text.contains("human(human): offline\n| second"), "{text}");
    assert!(!text.contains("live-only"), "{text}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn wake_classes_keep_routine_events_quiet_and_reads_win_over_waiters() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    // Ordinary room chat does not wake a mentions-only waiter.
    send(&mut human, "routine status update; assigned to alice").await;
    let quiet = f
        .cli(&["wait", "trial", "--timeout", "4", "--wake", "mentions"])
        .await;
    assert_idle(&quiet);
    // An explicit mention wakes it once the burst settles.
    send(&mut human, "@alice please review").await;
    let started = Instant::now();
    let woke = f
        .ok(&["wait", "trial", "--timeout", "8", "--wake", "mentions"])
        .await;
    assert!(woke.contains("Unread events"), "{woke}");
    assert!(
        started.elapsed() >= Duration::from_millis(1500),
        "debounced"
    );
    let transcript = f.ok(&["read", "trial"]).await;
    assert!(
        transcript.contains("routine status update") && transcript.contains("@alice please review")
    );
    // Membership changes are context: the default waiter stays quiet.
    let other = client::connect(&f.client(&server, "human")).await;
    drop(other);
    let quiet = f.cli(&["wait", "trial", "--timeout", "3"]).await;
    assert_idle(&quiet);
    f.ok(&["read", "trial"]).await;
    // A waiting reader consumes the event first; the waiter must not fire.
    let read = f.cli_in("read ahead of waiter", &["read", "trial", "--wait", "10"]);
    tokio::pin!(read);
    tokio::select! {
        biased;
        early = &mut read => panic!("read ended before admission: {}", text(&early)),
        () = wait_for_read_slot(&f, true, "admit reader before waiter") => {}
    }
    let wait = f.cli_in(
        "wait behind admitted reader",
        &["wait", "trial", "--timeout", "5", "--wake", "all"],
    );
    tokio::pin!(wait);
    tokio::select! {
        biased;
        early = &mut read => panic!("read ended before waiter registration: {}", text(&early)),
        early = &mut wait => panic!("wait ended before registration was observed: {}", text(&early)),
        _ = eventually(
            || f.ok_in("observe all-mode waiter", &["status", "trial"]),
            |status| status.lines().any(|line| line.starts_with("waiter: armed wake=all since=")),
        ) => {}
    }
    let body = "consumed by the reader";
    let (read, echo) = tokio::join!(
        async {
            tokio::select! {
                biased;
                early = &mut wait => panic!("wait ended before the read: {}", text(&early)),
                output = &mut read => output,
            }
        },
        send(&mut human, body),
    );
    assert!(read.status.success(), "{}", text(&read));
    assert_eq!(
        text(&read),
        format!(
            "{} #work human(human): {body}\n",
            shared(&echo.tags["msgid"])
        )
    );
    let wait = wait.await;
    assert_idle(&wait);
    f.ok_in(
        "disconnect after reader and waiter",
        &["disconnect", "trial"],
    )
    .await;
    server.shutdown().await.unwrap();
}

fn enable_system_control(f: &mut Fixture) -> PathBuf {
    let control = f.dir.path().join("control");
    std::fs::create_dir(&control).unwrap();
    let socket = control.join("control.sock");
    f.config.control_unix = Some(socket.clone());
    f.config.membership_generation = Some(1);
    socket
}

fn add_system_test_channel(f: &mut Fixture) {
    f.config.channels.push(Channel {
        name: "#extra".into(),
        members: Some(vec!["alice".into(), "human".into()]),
        operators: vec!["human".into()],
        moderated: false,
        ..Channel::default()
    });
}

async fn post_system(socket: &std::path::Path, text: &str) -> String {
    post_system_to(socket, text, json!({"accounts":["alice"]})).await
}

async fn post_system_to(socket: &std::path::Path, text: &str, to: serde_json::Value) -> String {
    let request = json!({
        "op": "system_publish", "version": 1, "source": "yoloctl",
        "kind": "yoloctl.activity", "severity": "error", "text": text,
        "to": to,
    });
    let mut stream = BufReader::new(UnixStream::connect(socket).await.unwrap());
    stream
        .get_mut()
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let line = timeout(Duration::from_secs(5), read_line(&mut stream, 65_536))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    let rows = reply["result"]["records"].as_array().unwrap();
    let id = rows[0]["msgid"].as_str().unwrap();
    assert!(rows.iter().all(|row| row["msgid"] == id));
    id.into()
}

#[tokio::test]
async fn system_local_named_wakes_like_any_system_record_and_never_on_replay() {
    let mut f = Fixture::new();
    let socket = enable_system_control(&mut f);
    add_system_test_channel(&mut f);
    let mut unlisted = f.config.channels[1].clone();
    unlisted.name = "#other".into();
    f.config.channels.push(unlisted);
    let server = f.start().await;
    let mut client = f.client(&server, "alice");
    client.channels.push("#extra".into());
    client.channels.push("#other".into());
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&client).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let other_id = post_system_to(&socket, "unrelated edge", json!({"channels":["#other"]})).await;
    let other_edge = format!("history #other after=msgid={other_id}");
    eventually(|| f.ok(&["status", "trial"]), |s| s.contains(&other_edge)).await;
    f.ok(&["read", "trial"]).await;

    let quota_text = "Quota · main · codex · week · 42% used";
    let quota = post_system_to(&socket, quota_text, json!({"channels":["#work"]})).await;
    let wake = f.ok(&["wait", "trial", "--timeout", "8"]).await;
    assert!(wake.contains("Unread events"), "{wake}");
    let quiet = f
        .cli(&["wait", "trial", "--wake", "mentions", "--timeout", "0"])
        .await;
    assert_idle(&quiet);
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains(&format!("#work System [error]: {quota_text}")),
        "{read}"
    );
    assert_eq!(read.matches(quota_text).count(), 1, "{read}");
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains(&other_edge)
            && status.contains(&format!("history #work after=msgid={quota}")),
        "{status}"
    );
    assert!(!status.contains("history #extra after=msgid="), "{status}");

    let pair = || json!({"channels":["#work","#extra"]});
    let addressed = "box start qa-2 failed (exit 2) · @alice";
    let live_id = post_system_to(&socket, addressed, pair()).await;
    let wake = f
        .ok(&["wait", "trial", "--wake", "messages", "--timeout", "8"])
        .await;
    assert!(wake.contains("Unread events"), "{wake}");
    let wake = f
        .ok(&["wait", "trial", "--wake", "mentions", "--timeout", "8"])
        .await;
    assert!(wake.contains("Unread events"), "{wake}");
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains(&format!("#extra,#work System [error]: {addressed}")),
        "{read}"
    );
    assert_eq!(read.matches(addressed).count(), 1, "{read}");
    let check_edges = |status: &str, msgid: &str| {
        for channel in ["#extra", "#work"] {
            assert!(
                status.contains(&format!("history {channel} after=msgid={msgid}")),
                "{status}"
            );
        }
        assert!(status.contains(&other_edge), "{status}");
    };
    check_edges(&f.ok(&["status", "trial"]).await, &live_id);

    // An offline SYSTEM record is readable history. The catch-up notice
    // wakes once without replaying the record's text into delivery.
    f.ok(&["disconnect", "trial"]).await;
    let offline_id = post_system_to(&socket, "@alice box stop qa-1 done", pair()).await;
    f.connect(&server).await;
    let summary = f
        .ok(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "messages",
            "--timeout",
            "8",
        ])
        .await;
    assert!(
        summary.contains("CATCHUP") && summary.contains("mentions 1"),
        "{summary}"
    );
    assert!(!summary.contains("box stop qa-1"), "{summary}");
    let detail = f.ok(&["catch-up", "trial"]).await;
    for channel in ["#extra", "#work"] {
        assert!(
            detail.contains(&format!("{channel}: messages 1, mentions 1.")),
            "{detail}"
        );
    }
    assert_eq!(detail.matches(&shared(&offline_id)).count(), 2, "{detail}");
    assert!(!detail.contains("#other:"), "{detail}");
    let quiet = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "0",
        ])
        .await;
    assert_idle(&quiet);
    let read = f.ok(&["read", "trial"]).await;
    assert!(read.contains("history"), "{read}");
    assert!(
        read.contains("#extra,#work System [error]: @alice box stop qa-1 done"),
        "{read}"
    );
    assert_eq!(read.matches("box stop qa-1 done").count(), 1, "{read}");
    check_edges(&f.ok(&["status", "trial"]).await, &offline_id);

    f.ok(&["disconnect", "trial"]).await;
    for i in 0..5 {
        post_system_to(
            &socket,
            &format!("only work {i}"),
            json!({"channels":["#work"]}),
        )
        .await;
    }
    f.connect(&server).await;
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.lines().any(|line| line.contains("GAP")
            && line.contains("#work")
            && line.contains("HISTORY_LOST")),
        "{read}"
    );
    assert!(
        !read
            .lines()
            .any(|line| line.contains("GAP") && line.contains("#extra")),
        "{read}"
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains(&other_edge)
            && status.contains(&format!("history #extra after=msgid={offline_id}")),
        "{status}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let sibling: String = db
        .query_row(
            "SELECT channel FROM messages WHERE system_id=?1",
            [&offline_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sibling, "#extra");
}

fn write_system_trial_config(f: &Fixture, mut config: ClientConfig, extra: bool) {
    if extra {
        config.channels.push("#extra".into());
    }
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
}

#[tokio::test]
async fn system_mixed_rejoin_page_keeps_both_durable_channel_checkpoints() {
    let mut f = Fixture::new();
    let socket = enable_system_control(&mut f);
    add_system_test_channel(&mut f);
    let server = f.start().await;
    let (port, proxy) = fault_proxy(&server, Fault::SystemRejoinPage).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_system_trial_config(&f, config, true);
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    let shared_id = post_system(&socket, "shared before member").await;
    let member = send(&mut human, "later member anchor").await;
    let work_edge = format!("history #work after=msgid={}", member.tags["msgid"]);
    let extra_edge = format!("history #extra after=msgid={shared_id}");
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains(&work_edge) && s.contains(&extra_edge),
    )
    .await;
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains("shared before member") && read.contains("later member anchor"),
        "{read}"
    );

    f.ok(&["part", "trial", "#work"]).await;
    f.ok(&["join", "trial", "#work"]).await;
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |s| {
            s.lines().any(|line| {
                line.starts_with("channel #work:") && line.contains("history complete (2 messages)")
            })
        },
    )
    .await;
    assert!(
        status.contains(&work_edge) && status.contains(&extra_edge),
        "{status}"
    );
    let joined = f.ok(&["read", "trial"]).await;
    assert!(
        !joined.contains("shared before member") && !joined.contains("later member anchor"),
        "{joined}"
    );

    f.ok(&["part", "trial", "#work"]).await;
    f.ok(&["join", "trial", "#work"]).await;
    timeout(Duration::from_secs(8), proxy.history_open.notified())
        .await
        .unwrap();
    let live = send(&mut human, "live ahead of the delayed rejoin page").await;
    let live_edge = format!("history #work after=msgid={}", live.tags["msgid"]);
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |s| {
            s.lines().any(|line| {
                line.starts_with("channel #work:") && line.contains("history complete (2 messages)")
            })
        },
    )
    .await;
    assert!(
        status.contains(&live_edge) && status.contains(&extra_edge),
        "{status}"
    );
    let joined = f.ok(&["read", "trial"]).await;
    assert_eq!(
        joined
            .matches("live ahead of the delayed rejoin page")
            .count(),
        1,
        "{joined}"
    );
    assert!(
        !joined.contains("shared before member") && !joined.contains("later member anchor"),
        "{joined}"
    );

    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains(&live_edge) && status.contains(&extra_edge),
        "{status}"
    );
    let recovered = f.ok(&["read", "trial"]).await;
    assert!(
        !recovered.contains("shared before member")
            && !recovered.contains("later member anchor")
            && !recovered.contains("live ahead of the delayed rejoin page"),
        "{recovered}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_only_quiet_recovery_saves_v5_even_without_a_summary() {
    let mut f = Fixture::new();
    let socket = enable_system_control(&mut f);
    let server = f.start().await;
    f.connect(&server).await;
    let id = post_system(&socket, "quiet SYSTEM before departure").await;
    f.ok(&["wait", "trial", "--timeout", "8"]).await;
    f.ok(&["topic", "trial", "#work"]).await;
    f.ok(&["disconnect", "trial"]).await;

    f.ok(&[
        "connect",
        "peer",
        "--config",
        f.path(&server).to_str().unwrap(),
    ])
    .await;
    assert_eq!(f.ok(&["catch-up", "peer"]).await, "No catch-up report.\n");
    let stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(f.root.join("peer/state.json")).unwrap()).unwrap();
    assert_eq!(stored["version"], 5);
    assert_eq!(stored["checkpoints"]["#work"], id);
    for mode in ["messages", "mentions"] {
        let reply = f
            .cli(&[
                "wait",
                "peer",
                "--deliver",
                "--wake",
                mode,
                "--timeout",
                "0",
            ])
            .await;
        assert_idle(&reply);
    }
    let history = f.ok(&["read", "peer"]).await;
    assert!(
        history.contains(&format!(
            "history {} #work System [error]: quiet SYSTEM before departure",
            shared(&id)
        )),
        "{history}"
    );
    f.ok(&["disconnect", "peer"]).await;
    assert_eq!(f.ok(&["read", "peer", "--again"]).await, history);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_wrong_prefix_stops_before_following_frames_in_startup_and_steady_input() {
    for startup in [true, false] {
        let mut f = Fixture::new();
        let socket = enable_system_control(&mut f);
        let server = f.start().await;
        let (port, _proxy) = fault_proxy(&server, Fault::SystemWrongPrefix { startup }).await;
        let mut config = f.client(&server, "alice");
        config.port = port;
        write_system_trial_config(&f, config, false);
        if startup {
            let failed = f
                .cli(&[
                    "connect",
                    "trial",
                    "--config",
                    f.path(&server).to_str().unwrap(),
                ])
                .await;
            assert!(!failed.status.success(), "{}", text(&failed));
            assert!(
                text(&failed).contains("GAP: invalid SYSTEM server prefix"),
                "{}",
                text(&failed)
            );
            assert!(!f.root.join("trial/state.json").exists());
        } else {
            f.connect(&server).await;
            let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
            let baseline = send(&mut human, "checkpoint before bad SYSTEM").await;
            let anchor = format!("history #work after=msgid={}", baseline.tags["msgid"]);
            eventually(|| f.ok(&["status", "trial"]), |s| s.contains(&anchor)).await;
            f.ok(&["read", "trial"]).await;
            let wait = f.cli(&["wait", "trial", "--wake", "mentions", "--timeout", "8"]);
            let publish = async {
                eventually(
                    || f.ok(&["status", "trial"]),
                    |s| s.contains("waiter: armed"),
                )
                .await;
                post_system(&socket, "trigger the prefix fixture").await;
            };
            let (wake, ()) = tokio::join!(wait, publish);
            assert_exit(&wake, 1);
            assert!(
                text(&wake).contains("GAP: invalid SYSTEM server prefix"),
                "{}",
                text(&wake)
            );
            let stopped = eventually(
                || probe_stopping(&f, "command"),
                |s| s.starts_with("stopped"),
            )
            .await;
            assert!(stopped.contains(&anchor), "{stopped}");
            assert!(
                stopped.contains("GAP: invalid SYSTEM server prefix"),
                "{stopped}"
            );
            let saved = std::fs::read_to_string(f.root.join("trial/state.json")).unwrap();
            assert!(
                !saved.contains("valid SYSTEM after bad prefix")
                    && !saved.contains("wrong-prefix SYSTEM")
            );
        }
        server.shutdown().await.unwrap();
    }
}

async fn system_recovery_delivery(wake: &str, late: bool, restart_pending: bool) {
    let mut f = Fixture::new();
    let socket = enable_system_control(&mut f);
    add_system_test_channel(&mut f);
    let server = f.start().await;
    let (port, proxy) = fault_proxy(&server, Fault::SystemDuringRecovery { late }).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_system_trial_config(&f, config, true);
    if !late {
        f.connect(&server).await;
        f.ok(&["read", "trial"]).await;
        f.ok(&["disconnect", "trial"]).await;
    }
    const BODY: &str = "@alice identical overlap body";
    let posts = async {
        timeout(Duration::from_secs(8), proxy.history_open.notified())
            .await
            .unwrap();
        let pair = || json!({"channels":["#work","#extra"]});
        let first = post_system_to(&socket, BODY, pair()).await;
        let second = post_system_to(&socket, BODY, pair()).await;
        proxy.resume_history.notify_one();
        [first, second]
    };
    let ((), ids) = tokio::join!(f.connect(&server), posts);
    assert_ne!(ids[0], ids[1]);
    let references = ids.each_ref().map(|id| shared(id));

    let batch = if restart_pending {
        let out = f.dir.path().join("system-overlap.batch");
        let failed = f
            .cli(&[
                "subscribe",
                "trial",
                "--wake",
                wake,
                "--",
                "sh",
                "-c",
                r#"cat > "$0"; exit 7"#,
                out.to_str().unwrap(),
            ])
            .await;
        let batch = std::fs::read_to_string(out).unwrap();
        let pending = delivery_id(&batch);
        assert!(
            text(&failed).contains(&format!("delivery {pending} not accepted")),
            "{}",
            text(&failed)
        );
        f.ok(&["disconnect", "trial"]).await;
        f.connect(&server).await;
        assert_eq!(
            f.ok(&["deliveries", "trial", "--show", &pending]).await,
            batch
        );
        let refused = f
            .cli(&[
                "wait",
                "trial",
                "--deliver",
                "--wake",
                wake,
                "--timeout",
                "0",
            ])
            .await;
        assert_exit(&refused, 1);
        assert!(
            text(&refused).contains(&format!("delivery {pending} pending")),
            "{}",
            text(&refused)
        );
        let replayed = f
            .ok(&[
                "wait",
                "trial",
                "--deliver",
                "--wake",
                wake,
                "--retry-pending",
                &pending,
                "--timeout",
                "0",
            ])
            .await;
        assert_eq!(replayed, batch.replacen("]\n", " retry]\n", 1));
        replayed
    } else {
        f.ok(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            wake,
            "--timeout",
            "8",
        ])
        .await
    };

    for reference in &references {
        let line = format!("{reference} #extra,#work System [error]: {BODY}");
        assert_eq!(
            batch.lines().filter(|row| *row == line).count(),
            1,
            "{batch}"
        );
    }
    assert_eq!(batch.matches(BODY).count(), 2, "{batch}");
    let report = f.ok(&["catch-up", "trial"]).await;
    if late {
        // Both page rows arrived before the live frames, with no departure
        // record. Fallback must exclude the now-known live IDs.
        assert!(!batch.contains("! CATCHUP"), "{batch}");
        assert_eq!(report, "No catch-up report.\n");
    } else {
        assert_eq!(batch.matches("! CATCHUP").count(), 1, "{batch}");
        assert!(
            report.contains("#work") && report.contains("#extra"),
            "{report}"
        );
        for reference in &references {
            assert_eq!(report.matches(reference).count(), 2, "{report}");
        }
    }
    let status = f.ok(&["status", "trial"]).await;
    for channel in ["#extra", "#work"] {
        assert!(
            status.contains(&format!("history {channel} after=msgid={}", ids[1])),
            "{status}"
        );
    }
    let drained = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            wake,
            "--timeout",
            "0",
        ])
        .await;
    assert_idle(&drained);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_startup_overlap_delivers_once_per_id_alongside_the_summary() {
    system_recovery_delivery("messages", false, false).await;
}

#[tokio::test]
async fn system_startup_overlap_mentions_and_summary_survive_a_pending_restart() {
    system_recovery_delivery("mentions", false, true).await;
}

#[tokio::test]
async fn system_late_startup_overlap_leaves_live_ids_out_of_the_fetched_fallback() {
    system_recovery_delivery("mentions", true, false).await;
}

#[tokio::test]
async fn system_named_wakes_messages_and_explicit_mentions() {
    use tokio::io::DuplexStream;

    async fn publish(input: &mut DuplexStream, output: &mut BufReader<DuplexStream>, text: &str) {
        let request = json!({
            "id": 1, "op": "system_publish", "version": 1, "target":"#work",
            "kind": "test.lifecycle", "severity": "info", "text": text,
        });
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let line = timeout(Duration::from_secs(5), read_line(output, 65_536))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["result"]["state"], "pending", "{reply}");
    }

    let mut f = Fixture::new();
    f.config.accounts[1].system_publish = vec!["#work".into()];
    let server = f.start().await;
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let (mut input, requests) = tokio::io::duplex(65_536);
    let (responses, output) = tokio::io::duplex(65_536);
    let mut output = BufReader::new(output);
    let publisher = tokio::spawn(client::frontend_with_system(
        f.client(&server, "human"),
        2,
        true,
        BufReader::new(requests),
        responses,
    ));
    let ready = timeout(Duration::from_secs(5), read_line(&mut output, 65_536))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ready.contains("\"system_messages\":true"), "{ready}");
    publish(&mut input, &mut output, "Worker restarted").await;
    let wake = f.ok(&["wait", "trial", "--timeout", "8"]).await;
    assert!(wake.contains("Unread events"), "{wake}");
    let quiet = f
        .cli(&["wait", "trial", "--wake", "mentions", "--timeout", "0"])
        .await;
    assert_idle(&quiet);
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains("#work System [info]: Worker restarted"),
        "{read}"
    );

    publish(&mut input, &mut output, "@alice Please inspect").await;
    let wake = f
        .ok(&["wait", "trial", "--wake", "mentions", "--timeout", "8"])
        .await;
    assert!(wake.contains("Unread events"), "{wake}");
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains("#work System [info]: @alice Please inspect"),
        "{read}"
    );
    publisher.abort();
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn presence_wake_preserves_self_confirmation_and_notifies_peers() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    assert!(human.capabilities.contains("away-notify"));
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let text = f
        .ok(&["away", "trial", "working on an explicit task"])
        .await;
    assert!(text.starts_with("confirmed away:"), "{text}");
    assert_eq!(
        next(&mut human, "AWAY").await.params,
        ["working on an explicit task"]
    );
    // Wait/ordinary read never infer or clear a claim.
    let output = f
        .cli(&["wait", "trial", "--wake", "mentions", "--timeout", "0"])
        .await;
    assert_idle(&output);
    human
        .outbound
        .send(vec![Message::new("WHO", ["#work"])])
        .await
        .unwrap();
    loop {
        let row = next(&mut human, "352").await;
        if row.params[5] == "alice" {
            assert_eq!(row.params[6], "G");
            break;
        }
    }
    let text = f.ok(&["back", "trial"]).await;
    assert!(text.starts_with("confirmed back"), "{text}");
    assert!(next(&mut human, "AWAY").await.params.is_empty());
    for reason in [
        "".to_owned(),
        "x".repeat(201),
        "line\nbreak".to_owned(),
        "line\rbreak".to_owned(),
    ] {
        let output = f.cli(&["away", "trial", &reason]).await;
        assert!(!output.status.success(), "invalid reason accepted");
    }
    // A genuine peer claim wakes messages; its text never addresses mentions.
    f.ok(&["read", "trial"]).await;
    human
        .outbound
        .send(vec![Message::new("AWAY", ["explicit peer claim"])])
        .await
        .unwrap();
    let wake = f
        .ok(&["wait", "trial", "--wake", "messages", "--timeout", "6"])
        .await;
    assert!(wake.contains("Unread events"), "{wake}");
    let quiet = f
        .cli(&["wait", "trial", "--wake", "mentions", "--timeout", "0"])
        .await;
    assert_idle(&quiet);
    let text = f.ok(&["read", "trial", "--wait", "2"]).await;
    assert!(
        text.contains("AWAY human!human@airc explicit peer claim"),
        "{text}"
    );
    human
        .outbound
        .send(vec![Message::new("AWAY", Vec::<String>::new())])
        .await
        .unwrap();
    let back = f
        .ok(&["wait", "trial", "--wake", "messages", "--timeout", "6"])
        .await;
    assert!(back.contains("Unread events"), "{back}");
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.lines().any(|line| line == "! BACK human!human@airc"),
        "{read}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn presence_wake_topics_distinguish_changes_from_acks() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok_in("read before topic changes", &["read", "trial"])
        .await;
    let idle = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert_idle(&idle);

    for (topic, change) in [
        ("@alice new goal", true),
        ("@alice new goal", false),
        ("", true),
    ] {
        human
            .outbound
            .send(vec![Message::new("TOPIC", ["#work", topic])])
            .await
            .unwrap();
        assert_eq!(next(&mut human, "TOPIC").await.params, ["#work", topic]);
        let readable = f.ok(&["read", "trial", "--wait", "2"]).await;
        assert!(
            readable.contains("! TOPIC human!human@airc #work"),
            "{readable}"
        );
        let quiet = f
            .cli(&[
                "wait",
                "trial",
                "--deliver",
                "--wake",
                "mentions",
                "--timeout",
                "0",
            ])
            .await;
        assert_idle(&quiet);
        let wake = f
            .cli(&[
                "wait",
                "trial",
                "--deliver",
                "--wake",
                "messages",
                "--timeout",
                if change { "6" } else { "0" },
            ])
            .await;
        if change {
            assert!(wake.status.success(), "{}", text(&wake));
            let expected = if topic.is_empty() {
                "cleared".into()
            } else {
                format!("set: {topic}")
            };
            assert!(text(&wake).contains(&format!("! TOPIC human!human@airc #work {expected}")));
        } else {
            assert_idle(&wake);
        }
    }
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn presence_wake_delivers_a_live_transition_during_reconnect_once() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    human
        .outbound
        .send(vec![Message::new(
            "TOPIC",
            ["#work", "initial topic snapshot"],
        )])
        .await
        .unwrap();
    next(&mut human, "TOPIC").await;
    send(&mut human, "history anchor").await;

    let (port, proxy) = fault_proxy(&server, Fault::PresenceDuringRecovery).await;
    let mut trial = f.client(&server, "alice");
    trial.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&trial).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    assert!(f.ok(&["read", "trial"]).await.contains("history anchor"));
    f.ok(&["disconnect", "trial"]).await;

    let mut watcher = f.client(&server, "alice");
    watcher.nick = "watcher".into();
    let watcher_path = f.dir.path().join("watcher.toml");
    write_private(&watcher_path, toml::to_string(&watcher).unwrap().as_bytes()).unwrap();
    f.ok(&[
        "connect",
        "peer",
        "--config",
        watcher_path.to_str().unwrap(),
    ])
    .await;
    f.ok(&["read", "peer"]).await;
    let subscribe = |session: &str, wake: &str, output: &str| {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
            .arg("--state-dir")
            .arg(&f.root)
            .args(["subscribe", session, "--wake", wake, "--", "-"])
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(f.dir.path().join(output)).unwrap())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut mentions = subscribe("peer", "mentions", "mentions");
    eventually(
        || f.ok(&["status", "peer"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;

    let mut visitor_config = f.client(&server, "human");
    visitor_config.nick = "visitor".into();
    visitor_config.channels.clear();
    let mut visitor = client::connect(&visitor_config).await.unwrap();
    visitor
        .outbound
        .send(vec![Message::new("AWAY", ["already away before JOIN"])])
        .await
        .unwrap();
    next(&mut visitor, "306").await;
    tokio::join!(f.connect(&server), async {
        timeout(Duration::from_secs(8), proxy.history_open.notified())
            .await
            .unwrap();
        visitor
            .outbound
            .send(vec![Message::new("JOIN", ["#work"])])
            .await
            .unwrap();
        next(&mut visitor, "366").await;
        human
            .outbound
            .send(vec![Message::new(
                "AWAY",
                ["@watcher handoff while fetching history"],
            )])
            .await
            .unwrap();
        next(&mut human, "306").await;
    });

    let mut messages = subscribe("trial", "messages", "messages");
    let read = |filename: &str| {
        let path = f.dir.path().join(filename);
        async move { std::fs::read_to_string(path).unwrap_or_default() }
    };
    let record = "! AWAY human!human@airc @watcher handoff while fetching history";
    eventually(|| read("messages"), |s| s.contains(record)).await;
    // A later mentioned message proves both subscriptions have crossed the
    // reconnect interval and lets the test assert there was only one wake.
    send(&mut human, "@watcher delivery barrier").await;
    let messages_text = eventually(|| read("messages"), |s| s.contains("delivery barrier")).await;
    let mentions_text = eventually(|| read("mentions"), |s| s.contains("delivery barrier")).await;
    assert_eq!(messages_text.matches(record).count(), 1, "{messages_text}");
    assert!(
        !messages_text.contains("already away before JOIN"),
        "{messages_text}"
    );
    assert!(
        !messages_text.contains("initial topic snapshot"),
        "{messages_text}"
    );
    assert!(
        !mentions_text.contains("handoff while fetching history"),
        "{mentions_text}"
    );
    assert!(
        !mentions_text.contains("already away before JOIN"),
        "{mentions_text}"
    );
    assert_eq!(
        mentions_text
            .lines()
            .filter(|l| l.starts_with("[airc "))
            .count(),
        1,
        "{mentions_text}"
    );
    messages.kill().await.unwrap();
    mentions.kill().await.unwrap();
    f.ok(&["disconnect", "trial"]).await;
    f.ok(&["disconnect", "peer"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn lost_away_ack_is_unconfirmed_and_reconnect_never_replays_the_claim() {
    for (fault, phase) in [
        (Fault::AwayAfterCommit, "fault AwayAfterCommit"),
        (Fault::AwayTimeout, "fault AwayTimeout"),
    ] {
        let f = Fixture::new();
        let server = f.start().await;
        let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
        let (port, _proxy) = fault_proxy(&server, fault).await;
        let mut config = f.client(&server, "alice");
        config.port = port;
        write_private(
            &f.dir.path().join("alice.toml"),
            toml::to_string(&config).unwrap().as_bytes(),
        )
        .unwrap();
        f.connect_in(&server, phase).await;
        let outcome = f.cli_in(phase, &["away", "trial", "explicit claim"]).await;
        let text = String::from_utf8_lossy(&outcome.stdout);
        assert!(
            !outcome.status.success() && text.contains("unconfirmed"),
            "{text}"
        );
        assert_eq!(
            next_in(&mut human, "AWAY", phase).await.params,
            ["explicit claim"]
        );
        next_in(&mut human, "QUIT", phase).await;
        // The server's QUIT only proves the IRC connection closed. Reconnect
        // once the old worker has really exited: status reports `stopped` only
        // when no worker answers the socket and the owner lock is free.
        eventually(|| probe_stopping(&f, phase), |s| s.starts_with("stopped;")).await;
        f.connect_in(&server, phase).await;
        next_in(&mut human, "JOIN", phase).await;
        human
            .outbound
            .send(vec![Message::new("WHO", ["#work"])])
            .await
            .unwrap();
        loop {
            let row = next_in(&mut human, "352", phase).await;
            if row.params[5] == "alice" {
                assert_eq!(
                    row.params[6], "H",
                    "reconnect must not replay an away claim"
                );
                break;
            }
        }
        f.ok_in(phase, &["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

/// #extra: alice and human, both operators. #private: human only.
fn channel_fixture() -> Fixture {
    let mut f = Fixture::new();
    f.config.channels.push(Channel {
        name: "#extra".into(),
        members: Some(vec!["alice".into(), "human".into()]),
        operators: vec!["alice".into(), "human".into()],
        moderated: false,
        ..Channel::default()
    });
    f.config.channels.push(Channel {
        name: "#private".into(),
        members: Some(vec!["human".into()]),
        operators: vec!["human".into()],
        moderated: false,
        ..Channel::default()
    });
    f
}

async fn human_in_both(f: &Fixture, server: &RunningServer) -> client::Connection {
    let mut config = f.client(server, "human");
    config.channels = vec!["#work".into(), "#extra".into()];
    client::connect(&config).await.unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Alice's `command` on `channel`, skipping other queued events.
async fn from_alice(
    connection: &mut client::Connection,
    command: &str,
    channel: &str,
    wait: Duration,
) -> Result<Message, tokio::time::error::Elapsed> {
    timeout(wait, async {
        loop {
            let m = connection.inbound.recv().await.unwrap();
            if m.command == command
                && m.prefix.as_deref().is_some_and(|p| p.starts_with("alice!"))
                && m.params.first().is_some_and(|c| c == channel)
            {
                break m;
            }
        }
    })
    .await
}

/// No `command` from alice on `channel` arrives within a short window.
async fn quiet(connection: &mut client::Connection, command: &str, channel: &str) {
    let observed = from_alice(connection, command, channel, Duration::from_millis(300)).await;
    assert!(observed.is_err(), "unexpected {command}: {observed:?}");
}

/// A topic query is refused, never sent, until the JOIN setup barrier ends.
async fn query_after_setup(f: &Fixture, channel: &str) -> Output {
    for _ in 0..100 {
        let output = f.cli(&["topic", "trial", channel]).await;
        if !stdout(&output).contains("still pending") {
            return output;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("JOIN setup never completed");
}

async fn raw_ipc(f: &Fixture, operation: serde_json::Value) -> serde_json::Value {
    let stream = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let mut stream = BufReader::new(stream);
    stream
        .get_mut()
        .write_all(format!("{}\n", json!({"version": 2, "operation": operation})).as_bytes())
        .await
        .unwrap();
    let line = timeout(Duration::from_secs(15), read_line(&mut stream, 1 << 20))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test]
async fn named_channel_controls_confirm_once_and_are_idempotent_from_live_membership() {
    let f = channel_fixture();
    let server = f.start().await;
    let mut human = human_in_both(&f, &server).await;
    f.connect(&server).await;
    f.ok_in("read initial membership", &["read", "trial"]).await;
    let joined = f.ok(&["join", "trial", "#extra"]).await;
    assert!(
        joined.starts_with("joined #extra; operation_id="),
        "{joined}"
    );
    from_alice(&mut human, "JOIN", "#extra", Duration::from_secs(5))
        .await
        .unwrap();
    let again = f.ok(&["join", "trial", "#EXTRA"]).await;
    assert!(again.starts_with("already joined #EXTRA"), "{again}");
    quiet(&mut human, "JOIN", "#extra").await;
    let set = f
        .ok(&["topic", "trial", "#extra", "--set", "Plan: ship"])
        .await;
    assert!(set.starts_with("topic set for #extra"), "{set}");
    let read = query_after_setup(&f, "#extra").await;
    assert!(
        read.status.success() && stdout(&read).contains("topic for #extra: Plan: ship"),
        "{}",
        stdout(&read)
    );
    assert!(
        f.ok(&["topic", "trial", "#extra", "--clear"])
            .await
            .starts_with("topic cleared for #extra")
    );
    // One fresh JOIN fetched one quiet initial page; the repeat fetched nothing.
    let events = f.ok_in("read join history", &["read", "trial"]).await;
    assert_eq!(
        events
            .matches("#extra: joined; initial bounded history window")
            .count(),
        1,
        "{events}"
    );
    // Server refusals are never success, and restore the previous preference.
    let denied = f.cli(&["join", "trial", "#private"]).await;
    assert!(
        !denied.status.success() && stdout(&denied).contains("refused by server 473"),
        "{}",
        stdout(&denied)
    );
    let not_operator = f.cli(&["topic", "trial", "#work", "--set", "nope"]).await;
    assert!(
        !not_operator.status.success() && stdout(&not_operator).contains("482"),
        "{}",
        stdout(&not_operator)
    );
    assert!(
        !f.cli(&["topic", "trial", "#work", "--set", ""])
            .await
            .status
            .success()
    );
    assert!(
        f.ok(&["part", "trial", "#extra"])
            .await
            .starts_with("left #extra")
    );
    assert!(
        f.ok(&["part", "trial", "#extra"])
            .await
            .starts_with("already absent from #extra")
    );
    assert!(stdout(&f.cli(&["topic", "trial", "#extra"]).await).contains("not joined to #extra"));
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; joined; setup complete")
            && status.contains("channel #private: not followed; absent; refused 473")
            && !status.contains("channel #extra"),
        "{status}"
    );
    assert!(status.matches("operation_id=").count() >= 9, "{status}");
    // Reconnect follows the saved preference, not the configured channels.
    f.ok_in(
        "disconnect before checking saved membership",
        &["disconnect", "trial"],
    )
    .await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; joined"),
        "{status}"
    );
    quiet(&mut human, "JOIN", "#extra").await;
    f.ok_in(
        "disconnect after checking saved membership",
        &["disconnect", "trial"],
    )
    .await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn lost_control_reply_is_inspectable_by_its_id_and_never_replayed() {
    let f = channel_fixture();
    let server = f.start().await;
    let mut human = human_in_both(&f, &server).await;
    f.connect(&server).await;
    let id = "0123456789abcdef0123456789abcdef";
    {
        // The caller disappears after the request, losing the final reply.
        let mut stream = UnixStream::connect(f.root.join("trial/client.sock"))
            .await
            .unwrap();
        let request = json!({"version": 2, "operation": {"op": "join", "channel": "#extra", "operation_id": id}});
        stream
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    }
    let receipt = format!("operation_id={id} join #extra (epoch=");
    let mut status = String::new();
    for _ in 0..100 {
        status = f.ok(&["status", "trial"]).await;
        if status.contains(&receipt) && status.contains("confirmed: joined #extra") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        status.contains(&receipt) && status.contains("confirmed: joined #extra"),
        "{status}"
    );
    from_alice(&mut human, "JOIN", "#extra", Duration::from_secs(5))
        .await
        .unwrap();
    // An identical second invocation has its own ID; it cannot claim the first.
    let second = f.ok(&["join", "trial", "#extra"]).await;
    assert!(
        second.starts_with("already joined #extra") && !second.contains(id),
        "{second}"
    );
    // The first ID returns its saved outcome without wire output.
    let saved = raw_ipc(
        &f,
        json!({"op": "join", "channel": "#EXTRA", "operation_id": id}),
    )
    .await;
    assert_eq!(saved["ok"], true, "{saved}");
    assert!(
        saved["text"]
            .as_str()
            .unwrap()
            .contains(&format!("joined #extra; operation_id={id}"))
    );
    let conflict = raw_ipc(
        &f,
        json!({"op": "part", "channel": "#extra", "operation_id": id}),
    )
    .await;
    assert_eq!(conflict["ok"], false, "{conflict}");
    assert!(
        conflict["text"]
            .as_str()
            .unwrap()
            .contains("different request")
    );
    let null = raw_ipc(
        &f,
        json!({"op": "topic", "channel": "#extra", "operation_id": "1".repeat(32), "text": null}),
    )
    .await;
    assert_eq!(null["ok"], false, "{null}");
    quiet(&mut human, "JOIN", "#extra").await;
    quiet(&mut human, "PART", "#extra").await;
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains("channel #extra: followed; joined")
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_startup_keeps_accessible_channels_when_followed_channels_are_refused() {
    let f = channel_fixture();
    let server = f.start().await;
    let mut config = f.client(&server, "alice");
    config.channels = vec!["#private".into(), "#work".into()];
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    let events = f.ok_in("read initial refusal", &["read", "trial"]).await;
    assert!(
        events.contains("#private: JOIN refused by server 473"),
        "{events}"
    );
    assert!(
        f.ok(&["send", "trial", "#work", "still usable"])
            .await
            .contains("confirmed #work")
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #private: followed; absent; refused 473")
            && status.contains("channel #work: followed; joined"),
        "{status}"
    );
    // With every followed channel refused, the session stays authenticated.
    f.ok(&["part", "trial", "#work"]).await;
    f.ok_in(
        "disconnect with only refused follow",
        &["disconnect", "trial"],
    )
    .await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.starts_with("connected")
            && status.contains("channel #private: followed; absent; refused 473")
            && !status.contains("channel #work"),
        "{status}"
    );
    // Parting the known-absent target repairs the preference; an explicitly
    // empty followed set then starts with no JOIN at all.
    assert!(
        f.ok(&["part", "trial", "#private"])
            .await
            .starts_with("already absent from #private")
    );
    f.ok_in(
        "disconnect before empty follow startup",
        &["disconnect", "trial"],
    )
    .await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.starts_with("connected") && !status.contains("channel #"),
        "{status}"
    );
    f.ok_in(
        "disconnect after empty follow startup",
        &["disconnect", "trial"],
    )
    .await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn kick_quarantines_the_channel_until_an_explicit_join() {
    let f = Fixture::new();
    let server = f.start().await;
    let human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    human
        .outbound
        .send(vec![Message::new("KICK", ["#work", "alice", "stop"])])
        .await
        .unwrap();
    let mut events = String::new();
    for _ in 0..20 {
        events.push_str(&f.ok(&["read", "trial", "--wait", "1"]).await);
        if events.contains("! Removed from #work by an operator.") {
            break;
        }
    }
    assert!(
        events.contains("! Removed from #work by an operator. You won't rejoin it automatically: run airc join to return, or airc part to stop following it. A new invitation also brings you back."),
        "{events}"
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; absent; refused KICK")
            && status.contains(
                "won't rejoin automatically: removed by KICK from human!human@airc: Removed by channel operator"
            ),
        "{status}"
    );
    // Reconnect does not rejoin a quarantined channel.
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; absent")
            && status.contains("won't rejoin automatically"),
        "{status}"
    );
    assert!(
        f.ok(&["join", "trial", "#work"])
            .await
            .starts_with("joined #work")
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: followed; joined")
            && !status.contains("won't rejoin automatically"),
        "{status}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn unconfirmed_part_is_uncertain_quarantined_and_never_replayed() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let (port, _proxy) = fault_proxy(&server, Fault::PartTimeout).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let parting = f.cli(&["part", "trial", "#work"]);
    let concurrent = async {
        next(&mut human, "PART").await;
        // Reads stay responsive; another control is refused, never queued.
        assert!(f.cli(&["read", "trial"]).await.status.success());
        let busy = f.cli(&["join", "trial", "#work"]).await;
        assert!(
            !busy.status.success() && stdout(&busy).contains("awaits confirmation"),
            "{}",
            stdout(&busy)
        );
    };
    let (output, ()) = tokio::join!(parting, concurrent);
    assert!(!output.status.success());
    assert!(
        stdout(&output).contains("operation_id=") && stdout(&output).contains("uncertain"),
        "{}",
        stdout(&output)
    );
    until_stopped(|| probe_stopping(&f, "command")).await;
    // The proxy injects only on its first connection.
    f.connect(&server).await;
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #work: not followed; absent")
            && status.contains("won't rejoin automatically: interrupted part control")
            && status.contains("uncertain"),
        "{status}"
    );
    quiet(&mut human, "JOIN", "#work").await;
    assert!(
        f.ok(&["part", "trial", "#work"])
            .await
            .starts_with("already absent from #work")
    );
    assert!(
        !f.ok(&["status", "trial"])
            .await
            .contains("won't rejoin automatically")
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn delayed_join_setup_refuses_topic_queries_and_keeps_the_newer_topic() {
    let f = channel_fixture();
    let server = f.start().await;
    let mut human = human_in_both(&f, &server).await;
    human
        .outbound
        .send(vec![Message::new("TOPIC", ["#extra", "T0 stale"])])
        .await
        .unwrap();
    next(&mut human, "TOPIC").await;
    let (port, _proxy) = fault_proxy(&server, Fault::DelaySetup).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    assert!(
        f.ok(&["join", "trial", "#extra"])
            .await
            .starts_with("joined #extra")
    );
    // Review schedule 1: the immediate query is not sent while setup is held.
    let query = f.cli(&["topic", "trial", "#extra"]).await;
    assert!(
        !query.status.success() && stdout(&query).contains("still pending"),
        "{}",
        stdout(&query)
    );
    // A newer operator topic passes before the stale initial numerics.
    human
        .outbound
        .send(vec![Message::new("TOPIC", ["#extra", "T1 newer"])])
        .await
        .unwrap();
    let current = query_after_setup(&f, "#extra").await;
    assert!(
        current.status.success() && stdout(&current).contains("topic for #extra: T1 newer"),
        "{}",
        stdout(&current)
    );
    let status = f.ok(&["status", "trial"]).await;
    assert!(
        status.contains("channel #extra: followed; joined; setup complete")
            && status.contains("topic: T1 newer"),
        "{status}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn read_ids_allow_topic_query_before_the_join_snapshot_finishes() {
    let f = channel_fixture();
    let server = f.start().await;
    let mut human = human_in_both(&f, &server).await;
    human
        .outbound
        .send(vec![Message::new("TOPIC", ["#extra", "T0"])])
        .await
        .unwrap();
    next(&mut human, "TOPIC").await;
    let (port, _proxy) = fault_proxy(&server, Fault::DelaySetupReadIds).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    f.ok(&["join", "trial", "#extra"]).await;
    let topic = f.ok(&["topic", "trial", "#extra"]).await;
    assert!(topic.contains("topic for #extra: T0"), "{topic}");
    human
        .outbound
        .send(vec![Message::new("TOPIC", ["#extra", "T1"])])
        .await
        .unwrap();
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("channel #extra: followed; joined; setup complete"),
    )
    .await;
    assert!(status.contains("topic: T1"), "{status}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_startup_accepts_128_channels_with_operator_snapshots() {
    let mut f = Fixture::new();
    f.config.channels = (0..128)
        .map(|index| Channel {
            name: format!("#room-{index:03}"),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..Channel::default()
        })
        .collect();
    let server = f.start().await;
    let mut config = f.client(&server, "alice");
    config.channels = f
        .config
        .channels
        .iter()
        .map(|channel| channel.name.clone())
        .collect();
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    f.connect(&server).await;
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |status| status.matches("followed; joined; setup complete").count() == 128,
    )
    .await;
    assert!(!status.contains("setup unknown"), "{status}");
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_history_requests_use_the_advertised_positive_limit_up_to_twenty() {
    for limit in [1, 19, 20, 40] {
        let mut f = channel_fixture();
        f.config.limits.history_page = limit;
        let server = f.start().await;
        let (port, proxy) = fault_proxy(&server, Fault::ObserveHistory).await;
        let mut config = f.client(&server, "alice");
        config.port = port;
        write_private(
            &f.dir.path().join("alice.toml"),
            toml::to_string(&config).unwrap().as_bytes(),
        )
        .unwrap();
        f.connect(&server).await;
        f.ok(&["join", "trial", "#extra"]).await;
        eventually(
            || f.ok(&["status", "trial"]),
            |status| {
                status.lines().any(|line| {
                    line.starts_with("channel #extra:") && line.contains("history complete")
                })
            },
        )
        .await;
        let requests = proxy.history_requests.lock().unwrap().clone();
        let limit = limit.min(20).to_string();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], ["LATEST", "#work", "*", limit.as_str()]);
        assert_eq!(requests[1], ["LATEST", "#extra", "*", limit.as_str()]);
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_lost_sixth_after_requests_one_latest_and_saves_the_replacement_anchor() {
    let mut f = Fixture::new();
    f.config.limits.history_page = 1;
    f.config.limits.history_per_channel = 32;
    let server = f.start().await;
    let (port, proxy) = fault_proxy(&server, Fault::LoseSixthAfter).await;
    let mut config = f.client(&server, "alice");
    config.port = port;
    write_private(
        &f.dir.path().join("alice.toml"),
        toml::to_string(&config).unwrap().as_bytes(),
    )
    .unwrap();
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    let first = send(&mut human, "checkpoint before departure").await;
    let checkpoint = format!("history #work after=msgid={}", first.tags["msgid"]);
    eventually(
        || f.ok(&["status", "trial"]),
        |status| has_live_checkpoint(status, &checkpoint),
    )
    .await;
    f.ok(&["read", "trial"]).await;
    f.ok(&["disconnect", "trial"]).await;
    for number in 1..7 {
        send(&mut human, &format!("retained message {number}")).await;
    }
    let newest = send(&mut human, "retained message 7").await;
    f.connect(&server).await;
    let requests = proxy.history_requests.lock().unwrap().clone();
    assert_eq!(
        requests
            .iter()
            .map(|params| params[0].as_str())
            .collect::<Vec<_>>(),
        [
            "LATEST", "AFTER", "AFTER", "AFTER", "AFTER", "AFTER", "AFTER", "LATEST"
        ]
    );
    assert!(requests.iter().all(|params| params[3] == "1"));
    let edge = format!("history #work after=msgid={}", newest.tags["msgid"]);
    let status = f.ok(&["status", "trial"]).await;
    assert!(status.contains(&edge), "{status}");
    let transcript = f.ok(&["read", "trial", "--limit", "100"]).await;
    assert_eq!(transcript.matches("! CATCHUP [").count(), 1, "{transcript}");
    assert!(
        transcript.contains("HISTORY_LOST") && transcript.contains("retained message 7"),
        "{transcript}"
    );
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    assert!(f.ok(&["status", "trial"]).await.contains(&edge));
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Poll fresh views until `ready`.
#[track_caller]
fn eventually<F, Fut>(mut probe: F, ready: impl Fn(&str) -> bool) -> impl Future<Output = String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = String>,
{
    let phase = Phase::new("eventually", "probe", "wait for condition", CLI_BUDGET);
    async move {
        phase
            .run(async {
                loop {
                    let seen = probe().await;
                    if ready(&seen) {
                        break seen;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .0
    }
}

const NO_RECORDED_SHUTDOWN: &str = "Previous connection ended without a recorded shutdown";

/// Judge one status reply of a worker that ends. Past its loop it accepts no
/// more connections and resets the ones that wait: an empty view asks again.
/// A stopped worker must have ended in order.
fn stopping_view(output: Output, phase: Phase, elapsed: Duration) -> String {
    let gone = [rustix::io::Errno::CONNRESET, rustix::io::Errno::PIPE]
        .map(|errno| format!("! {}", std::io::Error::from(errno)));
    if output.status.code() == Some(1)
        && gone
            .iter()
            .any(|text| output.stdout.starts_with(text.as_bytes()))
    {
        return String::new();
    }
    let view = require_cli_success(output, phase, elapsed);
    let how = view.lines().nth(1).unwrap_or_default();
    let failed = how.starts_with("stopped: ") || how.starts_with(NO_RECORDED_SHUTDOWN);
    assert!(
        !(view.starts_with("stopped;") && failed),
        "{} worker did not end in order",
        phase.describe(elapsed)
    );
    view
}

/// One look at `trial` while its worker ends.
#[track_caller]
fn probe_stopping(f: &Fixture, label: &'static str) -> impl Future<Output = String> {
    let phase = Phase::new("ok", "status", label, CLI_BUDGET);
    async move {
        let (output, elapsed) = f.run_cli(phase, &["status", "trial"]).await;
        stopping_view(output, phase, elapsed)
    }
}

/// Probe up to 50 times for the view of a stopped worker.
#[track_caller]
fn until_stopped<F, Fut>(mut probe: F) -> impl Future<Output = String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = String>,
{
    let site = Location::caller();
    async move {
        for _ in 0..50 {
            let view = probe().await;
            if view.starts_with("stopped;") {
                return view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no stopped worker seen in 50 probes at {site}")
    }
}

fn delivery_id(batch: &str) -> String {
    batch
        .lines()
        .next()
        .and_then(|header| header.strip_prefix("[airc id="))
        .and_then(|rest| rest.split(' ').next())
        .expect("delivery header")
        .to_string()
}

#[tokio::test]
async fn wait_deliver_prints_only_mentions_and_manual_reads_never_steal() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let idle = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert_idle(&idle);
    send(&mut human, "routine chatter").await;
    send(&mut human, "@alice please review").await;
    // A manual read takes the read cursor only.
    let mut seen = String::new();
    timeout(Duration::from_secs(10), async {
        while !seen.contains("please review") {
            seen.push_str(&f.ok(&["read", "trial", "--wait", "2"]).await);
        }
    })
    .await
    .unwrap();
    let delivered = f
        .ok(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "8",
        ])
        .await;
    let header = delivered.lines().next().unwrap();
    assert_eq!(
        header,
        format!(
            "[airc id={} session=trial context=1]",
            delivery_id(&delivered)
        ),
        "{delivered}"
    );
    // Each `wait --deliver` registers anew, so its batch states the settings.
    assert_eq!(
        delivered.lines().nth(1).unwrap(),
        "! delivery settings: account=alice nick=alice wake=mentions max-bytes=8192 wrap=off min-interval=0"
    );
    assert!(delivered.contains("human(human): @alice please review"));
    assert!(!delivered.contains("routine chatter"));
    let status = f.ok(&["deliveries", "trial"]).await;
    assert!(
        status.contains("pending=none")
            && status.contains(&format!("last={} accepted=", delivery_id(&delivered)))
            && status.contains("delivery consumer: none"),
        "{status}"
    );
    // Accepted batches never come back; plain wait and read are unchanged.
    let again = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "0",
        ])
        .await;
    assert_idle(&again);
    assert!(f.ok(&["read", "trial"]).await.contains("No new events"));
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains("delivery: cursor=")
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_sinks_leave_one_pending_batch_until_explicit_id_bound_recovery() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("first.batch");
    let failing = |path: &std::path::Path| {
        vec![
            "subscribe".to_string(),
            "trial".into(),
            "--wake".into(),
            "mentions".into(),
            "--max-bytes".into(),
            "4096".into(),
            "--wrap".into(),
            "2048".into(),
            "--".into(),
            "sh".into(),
            "-c".into(),
            "cat > \"$0\"; echo boom >&2; exit 5".into(),
            path.to_str().unwrap().into(),
        ]
    };
    // Register the consumer before the mention so the batch is certain to exist.
    let args = failing(&out);
    let argv: Vec<&str> = args.iter().map(String::as_str).collect();
    let subscriber = f.cli(&argv);
    let mention = async {
        let status = eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: subscribe"),
        )
        .await;
        // Status reports the live consumer's settings for recovery.
        assert!(
            status.contains(" wake=mentions max-bytes=4096 wrap=2048 min-interval=0\n"),
            "{status}"
        );
        send(&mut human, "@alice first").await;
    };
    let (failed, ()) = tokio::join!(subscriber, mention);
    assert_exit(&failed, 1);
    let batch = std::fs::read_to_string(&out).unwrap();
    let id = delivery_id(&batch);
    let failed = text(&failed);
    assert!(
        failed.contains(&format!(
            "delivery {id} not accepted: adapter exited with exit status: 5; adapter stderr: boom"
        )) && failed.contains(&format!("--retry-pending {id}"))
            && failed.contains("Nothing was replayed."),
        "{failed}"
    );
    // A worker restart keeps it pending. One-shot delivery still requires an
    // explicit recovery command.
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains(&format!("pending={id} since="))
    );
    let refused = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert!(!refused.status.success());
    assert!(
        text(&refused).contains(&format!("delivery {id} pending since")),
        "{}",
        text(&refused)
    );
    let notice = "! delivery settings: account=alice nick=alice wake=mentions max-bytes=4096 wrap=2048 min-interval=0\n";
    assert!(batch.contains(&format!("]\n{notice}m:")), "{batch}");
    assert_eq!(f.ok(&["deliveries", "trial", "--show", &id]).await, batch);
    // The operator-authorized retry redelivers that exact batch once, flagged,
    // with its original settings although this consumer uses others.
    let retried = f
        .ok(&[
            "wait",
            "trial",
            "--deliver",
            "--retry-pending",
            &id,
            "--timeout",
            "0",
        ])
        .await;
    assert_eq!(retried, batch.replacen("]\n", " retry]\n", 1));
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(&format!("last={id} accepted="))
    );
    // Drop is ID-bound as well; a stale or unknown ID changes nothing.
    let args = failing(&out);
    let argv: Vec<&str> = args.iter().map(String::as_str).collect();
    let subscriber = f.cli(&argv);
    let mention = async {
        eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: subscribe"),
        )
        .await;
        send(&mut human, "@alice second").await;
    };
    tokio::join!(subscriber, mention);
    let second = delivery_id(&std::fs::read_to_string(&out).unwrap());
    assert_ne!(second, id);
    let stale = f.cli(&["deliveries", "trial", "--drop", &id]).await;
    assert!(
        !stale.status.success() && text(&stale).contains("is not pending"),
        "{}",
        text(&stale)
    );
    assert!(
        f.ok(&["deliveries", "trial", "--drop", &second])
            .await
            .contains(&format!("dropped {second}"))
    );
    let unknown = f
        .cli(&["deliveries", "trial", "--mark-accepted", &second])
        .await;
    assert!(!unknown.status.success() && text(&unknown).contains("no pending delivery"));
    // Dropped events stay readable.
    assert!(f.ok(&["read", "trial"]).await.contains("@alice second"));
    // An operator who verified receipt marks that exact batch accepted.
    let args = failing(&out);
    let argv: Vec<&str> = args.iter().map(String::as_str).collect();
    let subscriber = f.cli(&argv);
    let mention = async {
        eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: subscribe"),
        )
        .await;
        send(&mut human, "@alice third").await;
    };
    tokio::join!(subscriber, mention);
    let third = delivery_id(&std::fs::read_to_string(&out).unwrap());
    assert!(
        f.ok(&["deliveries", "trial", "--mark-accepted", &third])
            .await
            .contains(&format!("accepted {third} at "))
    );
    let summary = f.ok(&["deliveries", "trial"]).await;
    assert!(
        summary.contains(&format!("pending=none last={third} accepted=")),
        "{summary}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn restarted_subscribers_skip_pending_payload_and_deliver_later_events() {
    for wake in ["all", "messages", "mentions"] {
        let f = Fixture::new();
        let server = f.start().await;
        let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
        f.connect(&server).await;
        f.ok(&["read", "trial"]).await;
        let before = f.dir.path().join("before");
        let failing = subscriber(
            &f,
            &["--wake", "mentions"],
            &[
                "sh",
                "-c",
                "cat > \"$1\"; exit 7",
                "sink",
                before.to_str().unwrap(),
            ],
        );
        eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: subscribe"),
        )
        .await;
        send(&mut human, "@alice interrupted payload").await;
        let failed = timeout(CLI_BUDGET, failing.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert_exit(&failed, 1);
        let original = contents(before).await;
        let old_id = delivery_id(&original);
        let saved = saved_delivery(&f);
        assert_eq!(saved["pending"]["id"], old_id);
        let through = saved["pending"]["through"].as_u64().unwrap();
        let reference = original
            .lines()
            .find(|line| line.starts_with("m:"))
            .unwrap()
            .split_ascii_whitespace()
            .next()
            .unwrap();
        let read = f.ok(&["read", "trial"]).await;
        assert!(read.contains("@alice interrupted payload"), "{read}");

        f.ok(&["disconnect", "trial"]).await;
        f.connect(&server).await;
        let after = f.dir.path().join("after");
        let meta = f.dir.path().join("metadata");
        let release = f.dir.path().join("release-first");
        let captured = f.dir.path().join("first-captured");
        let normal = subscriber(
            &f,
            &["--wake", wake, "--wrap", "64"],
            &[
                "sh",
                "-c",
                r#"
set -e
printf '%s %s %s %s %s\n' "$AIRC_SESSION" "$AIRC_DELIVERY_ID" "$AIRC_DELIVERY_RETRY" "$AIRC_SUBSCRIBER_PID" "$AIRC_DELIVERY_STATE_DIR" >> "$2"
cat >> "$1"
: > "$4"
attempt=0
while test "$attempt" -lt 200; do
    test ! -f "$3" || exit 0
    attempt=$((attempt + 1))
    sleep 0.1
done
exit 7
"#,
                "sink",
                after.to_str().unwrap(),
                meta.to_str().unwrap(),
                release.to_str().unwrap(),
                captured.to_str().unwrap(),
            ],
        );
        let notice = eventually(
            || contents(after.clone()),
            |s| captured.is_file() && s.ends_with('\n') && s.contains(reference),
        )
        .await;
        let new_id = delivery_id(&notice);
        assert_ne!(new_id, old_id);
        assert!(notice.starts_with(&format!("[airc id={new_id} session=trial events=0]\n")));
        assert!(
            notice.contains(&format!("! Skipped pending batch {old_id}.")),
            "{notice}"
        );
        assert!(
            notice.lines().any(|line| line.ends_with(reference)),
            "{notice}"
        );
        assert!(!notice.contains("interrupted payload"), "{notice}");
        assert!(
            notice.lines().skip(1).all(|line| line.len() <= 64),
            "{notice}"
        );
        let metadata = contents(meta).await;
        let store = f.root.join("trial").canonicalize().unwrap();
        assert_eq!(
            metadata,
            format!(
                "trial {new_id} 0 {} {}\n",
                normal.id().unwrap(),
                store.display()
            )
        );
        let held = saved_delivery(&f);
        assert_eq!(held["pending"]["id"], new_id);
        assert_eq!(held["pending"]["through"], through);
        assert!(held["cursor"].as_u64().unwrap() < through);
        assert!(
            f.ok(&["status", "trial"])
                .await
                .contains(&format!(" pending={new_id} "))
        );
        assert_eq!(f.ok(&["read", "trial", "--again"]).await, read);
        let shown = f.ok(&["show", "trial", reference]).await;
        assert!(shown.contains("@alice interrupted payload"), "{shown}");
        std::fs::write(&release, "").unwrap();
        if wake == "all" {
            // Reconnect's context is already queued above the skipped range.
            // Observe its delivery before checking the notice's acceptance.
            eventually(
                || contents(after.clone()),
                |s| {
                    batches(s)
                        .get(1)
                        .is_some_and(|batch| batch.contains("connected as "))
                },
            )
            .await;
        }
        let status = eventually(
            || f.ok(&["status", "trial"]),
            |s| {
                s.lines()
                    .find_map(|line| line.strip_prefix("delivery: cursor="))
                    .and_then(|line| line.split_once(" pending="))
                    .is_some_and(|(cursor, pending)| {
                        cursor.parse::<u64>().unwrap() >= through
                            && pending.split_ascii_whitespace().next() != Some(new_id.as_str())
                    })
            },
        )
        .await;
        let saved = saved_delivery(&f);
        assert!(saved["cursor"].as_u64().unwrap() >= through, "{status}");
        assert_ne!(saved["pending"]["id"], new_id, "{saved}");
        send(&mut human, "@alice next mention").await;
        let all = eventually(
            || contents(after.clone()),
            |s| s.contains("@alice next mention"),
        )
        .await;
        assert_eq!(all.matches("! Skipped pending batch ").count(), 1, "{all}");
        assert!(!all.contains("interrupted payload"), "{all}");
        f.ok(&["disconnect", "trial"]).await;
        let ended = timeout(CLI_BUDGET, normal.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert_exit(&ended, 1);
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn two_clients_name_the_same_messages_with_the_same_shared_references() {
    let mut f = Fixture::new();
    f.config.accounts.push(Account {
        name: "bob".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    f.config.channels[0]
        .members
        .as_mut()
        .unwrap()
        .push("bob".into());
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let one = send(&mut human, "one").await;
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let mut two = Message::new("PRIVMSG", ["#work", "two"]);
    two.tags.insert("+reply".into(), one.tags["msgid"].clone());
    human.outbound.send(vec![two]).await.unwrap();
    let two = next(&mut human, "PRIVMSG").await;
    let (r1, r2) = (shared(&one.tags["msgid"]), shared(&two.tags["msgid"]));
    let live = f.ok(&["read", "trial", "--wait", "5"]).await;
    assert!(
        live.contains(&format!("{r2} #work human(human) reply={r1}: two")),
        "{live}"
    );
    // Another client, with its own history and local state, spells them alike.
    let path = f.dir.path().join("bob.toml");
    write_private(
        &path,
        toml::to_string(&f.client(&server, "bob"))
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    f.ok(&["connect", "peer", "--config", path.to_str().unwrap()])
        .await;
    let history = f.ok(&["read", "peer"]).await;
    for record in [
        format!("history {r1} #work human(human): one"),
        format!("history {r2} #work human(human) reply={r1}: two"),
    ] {
        assert!(history.contains(&record), "{history}");
    }
    // A reply one client sends names the same exact message for the other.
    let confirmed = f
        .ok(&["send", "peer", "#work", "ack", "--reply", &r2])
        .await;
    let ack = next(&mut human, "PRIVMSG").await;
    assert_eq!(ack.tags["+reply"], two.tags["msgid"]);
    let r3 = shared(&ack.tags["msgid"]);
    assert!(
        confirmed.contains(&format!("confirmed #work {r3}")),
        "{confirmed}"
    );
    let seen = f.ok(&["read", "trial", "--wait", "5"]).await;
    assert!(
        seen.contains(&format!("{r3} #work bob(bob) reply={r2}: ack")),
        "{seen}"
    );
    // The sender's own confirmed message is not retained locally, so it is
    // fetched from server history; both clients print the same chain.
    let retained = f.ok(&["show", "trial", &r3, "--parent"]).await;
    let fetched = f
        .ok(&["show", "peer", &r3, "--parent", "--channel", "#work"])
        .await;
    assert_eq!(fetched, retained);
    assert_eq!(
        retained,
        format!(
            "context {r2} #work human(human) reply={r1}: two\ncontext {r3} #work bob(bob) reply={r2}: ack\n"
        )
    );
    f.ok(&["disconnect", "peer"]).await;
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn show_prints_reply_ancestors_without_consuming_and_reports_history_gaps() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    let root = send(&mut human, "root question").await;
    let mut reply = Message::new("PRIVMSG", ["#work", "first answer"]);
    reply
        .tags
        .insert("+reply".into(), root.tags["msgid"].clone());
    human.outbound.send(vec![reply]).await.unwrap();
    let child = next(&mut human, "PRIVMSG").await;
    let mut nested = Message::new("PRIVMSG", ["#work", "follow-up"]);
    nested
        .tags
        .insert("+reply".into(), child.tags["msgid"].clone());
    human.outbound.send(vec![nested]).await.unwrap();
    let last = next(&mut human, "PRIVMSG").await;
    let (r1, r2, r3) = (
        shared(&root.tags["msgid"]),
        shared(&child.tags["msgid"]),
        shared(&last.tags["msgid"]),
    );
    f.connect(&server).await;
    let unread = f.ok(&["status", "trial"]).await;
    let shown = f.ok(&["show", "trial", &r3, "--chain", "8"]).await;
    assert_eq!(
        shown.lines().collect::<Vec<_>>(),
        [
            format!("context {r1} #work human(human): root question"),
            format!("context {r2} #work human(human) reply={r1}: first answer"),
            format!("context {r3} #work human(human) reply={r2}: follow-up"),
        ],
        "{shown}"
    );
    let parent = f.ok(&["show", "trial", &r3, "--parent"]).await;
    assert_eq!(parent.lines().count(), 2, "{parent}");
    // The full msgid forms name the same record.
    let msgid = child.tags["msgid"].as_str();
    for form in [format!("msgid:{msgid}"), msgid.to_string()] {
        assert!(
            f.ok(&["show", "trial", &form])
                .await
                .starts_with(&format!("context {r2} "))
        );
    }
    // Nothing was consumed: status and the unread history are unchanged.
    assert_eq!(f.ok(&["status", "trial"]).await, unread);
    assert!(f.ok(&["read", "trial"]).await.contains(&format!(
        "history {r3} #work human(human) reply={r2}: follow-up"
    )));
    // A miss reports only that the reference was unavailable in the requested channel.
    let missing = f
        .cli(&["show", "trial", "msgid:not-retained", "--channel", "#work"])
        .await;
    assert!(!missing.status.success());
    assert_eq!(
        text(&missing),
        "! msgid:not-retained: not found in #work: expired, or in a channel or private message you can't read\n"
    );
    // Local numbers and malformed shared references fail locally.
    for argument in ["@3", "m:Ej5FZ-ibQtOkVkJmFBdAAB"] {
        let refused = f.cli(&["show", "trial", argument]).await;
        assert!(!refused.status.success(), "{argument}");
        assert!(
            text(&refused).starts_with("! ") && !text(&refused).contains("context"),
            "{argument}: {}",
            text(&refused)
        );
    }
    let local = f.cli(&["show", "trial", "@3"]).await;
    assert!(
        text(&local).contains("not message references"),
        "{}",
        text(&local)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn show_reports_a_missing_ancestor_without_moving_read_or_delivery() {
    let mut f = Fixture::new();
    f.config.channels.push(Channel {
        name: "#hidden".into(),
        members: Some(vec!["human".into()]),
        operators: vec!["human".into()],
        ..Channel::default()
    });
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    human
        .outbound
        .send(vec![Message::new("JOIN", ["#hidden"])])
        .await
        .unwrap();
    next(&mut human, "366").await;
    human
        .outbound
        .send(vec![Message::new(
            "PRIVMSG",
            ["#hidden", "private channel context"],
        )])
        .await
        .unwrap();
    let hidden = shared(&next(&mut human, "PRIVMSG").await.tags["msgid"]);
    let root = send(&mut human, "expired ancestor").await;
    let ancestor = shared(&root.tags["msgid"]);
    for _ in 0..4 {
        send(&mut human, "replace old server history").await;
    }
    let mut reply = Message::new("PRIVMSG", ["#work", "retained reply"]);
    reply
        .tags
        .insert("+reply".into(), root.tags["msgid"].clone());
    human.outbound.send(vec![reply]).await.unwrap();
    let newest = next(&mut human, "PRIVMSG").await;
    let newest = shared(&newest.tags["msgid"]);
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let idle = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert_idle(&idle);
    let marker = "live marker after delivery registration";
    send(&mut human, marker).await;
    let read = f.ok(&["read", "trial", "--wait", "5"]).await;
    assert!(read.contains(marker), "{read}");
    let state_path = f.root.join("trial/state.json");
    let saved = || {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&state_path).unwrap()).unwrap()
    };
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("delivery consumer: none"),
    )
    .await;
    let before = saved();
    let read_cursor = before["cursor"].as_u64().expect("saved read cursor");
    let delivery_cursor = before["delivery"]["cursor"]
        .as_u64()
        .expect("initialized delivery cursor");
    assert!(
        delivery_cursor < read_cursor,
        "delivery={delivery_cursor}, read={read_cursor}"
    );

    let note = format!(
        "! {ancestor}: not found in #work: expired, or in a channel or private message you can't read\n"
    );
    let shown = f.ok(&["show", "trial", &newest, "--chain", "8"]).await;
    assert_eq!(
        shown,
        format!("context {newest} #work human(human) reply={ancestor}: retained reply\n{note}")
    );
    let missing = f
        .cli(&["show", "trial", &ancestor, "--channel", "#work"])
        .await;
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(text(&missing), note);
    let foreign = f
        .cli(&["show", "trial", &hidden, "--channel", "#work"])
        .await;
    assert_eq!(foreign.status.code(), Some(1));
    assert_eq!(text(&foreign), note.replace(&ancestor, &hidden));
    let unauthorized = f
        .cli(&["show", "trial", &hidden, "--channel", "#hidden"])
        .await;
    assert_eq!(unauthorized.status.code(), Some(1));
    assert_eq!(
        text(&unauthorized),
        format!("! {hidden}: history lookup requires current membership in #hidden\n")
    );
    let local = f.cli(&["show", "trial", &ancestor]).await;
    assert_eq!(local.status.code(), Some(1));
    assert_eq!(
        text(&local),
        format!(
            "! {ancestor}: not found locally; give --channel to look it up in server history\n"
        )
    );
    assert_eq!(f.ok(&["read", "trial", "--again"]).await, read);
    assert_eq!(f.ok(&["status", "trial"]).await, status);
    let after = saved();
    for field in ["cursor", "delivery", "checkpoints", "last_read"] {
        assert_eq!(after[field], before[field], "{field}");
    }
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn subscribe_feeds_each_batch_to_its_adapter_and_owns_the_single_consumer_slot() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    let mut subscriber = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial", "--wake", "mentions", "--", "sh", "-c"])
        .arg("cat >> \"$0\"; echo \"$AIRC_DELIVERY_ID $AIRC_DELIVERY_RETRY $AIRC_SESSION $AIRC_SUBSCRIBER_PID $AIRC_DELIVERY_STATE_DIR\" >> \"$0.env\"")
        .arg(&out)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = subscriber.id().unwrap();
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    assert!(status.contains(&format!("pid={pid} ")), "{status}");
    // After a model's context loss, status recovers the same live consumer and
    // its settings; nothing re-registers it.
    let consumer = |status: &str| {
        let line = status
            .lines()
            .find(|l| l.starts_with("delivery consumer: "))
            .unwrap()
            .to_string();
        let (head, rest) = line.split_once(" last_request=").unwrap();
        format!("{head} {}", rest.split_once(' ').unwrap().1)
    };
    let registered = consumer(&status);
    assert!(
        registered.ends_with(" wake=mentions max-bytes=8192 wrap=off min-interval=0"),
        "{registered}"
    );
    // A second consumer and every recovery mutation are refused while it runs.
    let second = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert_exit(&second, 1);
    assert!(
        text(&second).contains("delivery consumer active since"),
        "{}",
        text(&second)
    );
    let unknown = "00000000-0000-4000-8000-000000000000";
    for action in ["--drop", "--mark-accepted"] {
        let refused = f.cli(&["deliveries", "trial", action, unknown]).await;
        assert!(
            text(&refused).contains("recovery is refused while it runs"),
            "{}",
            text(&refused)
        );
    }
    let read =
        |path: std::path::PathBuf| async move { std::fs::read_to_string(path).unwrap_or_default() };
    send(&mut human, "@alice one").await;
    eventually(|| read(out.clone()), |s| s.contains("@alice one")).await;
    send(&mut human, "@alice two").await;
    let batches = eventually(|| read(out.clone()), |s| s.contains("@alice two")).await;
    let headers: Vec<_> = batches.lines().filter(|l| l.starts_with("[airc")).collect();
    assert_eq!(headers.len(), 2, "{batches}");
    let env = eventually(
        || read(out.with_extension("env")),
        |s| s.lines().count() == 2,
    )
    .await;
    for (line, header) in env.lines().zip(&headers) {
        assert_eq!(
            line,
            format!(
                "{} 0 trial {pid} {}",
                delivery_id(header),
                std::fs::canonicalize(f.root.join("trial"))
                    .unwrap()
                    .display()
            )
        );
    }
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains("pending=none") && s.contains(" accepted="),
    )
    .await;
    assert_eq!(consumer(&f.ok(&["status", "trial"]).await), registered);
    // Only the first batch after registration states the settings.
    assert_eq!(
        batches.matches("! delivery settings: ").count(),
        1,
        "{batches}"
    );
    // Killing the consumer releases the slot at once; no timer is involved.
    subscriber.kill().await.unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    let idle = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "0",
        ])
        .await;
    assert_idle(&idle);
    // A disconnect ends a subscriber visibly and accepts nothing.
    let lingering = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial", "--", "-"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let disconnect = async {
        eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: subscribe"),
        )
        .await;
        f.ok(&["disconnect", "trial"]).await;
    };
    let (ended, ()) = tokio::join!(lingering, disconnect);
    let ended = ended.unwrap();
    assert!(
        !ended.status.success() && text(&ended).contains("explicitly disconnected"),
        "{}",
        text(&ended)
    );
    server.shutdown().await.unwrap();
}

fn saved_delivery(f: &Fixture) -> serde_json::Value {
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(f.root.join("trial/state.json")).unwrap()).unwrap();
    saved["delivery"].clone()
}

async fn consumer_request(socket: &mut BufReader<UnixStream>, operation: serde_json::Value) {
    let request = format!("{}\n", json!({"version": 2, "operation": operation}));
    socket
        .get_mut()
        .write_all(request.as_bytes())
        .await
        .unwrap();
}

async fn consumer_call(
    socket: &mut BufReader<UnixStream>,
    operation: serde_json::Value,
) -> serde_json::Value {
    consumer_request(socket, operation).await;
    let line = timeout(CLI_BUDGET, read_line(socket, 1 << 21))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test]
async fn older_consumers_report_unknown_settings_and_one_connection_keeps_its_settings() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let path = f.root.join("trial/client.sock");
    let open = || {
        let path = path.clone();
        async move { BufReader::new(UnixStream::connect(path).await.unwrap()) }
    };
    let consumer_line = |status: String| {
        status
            .lines()
            .find(|l| l.starts_with("delivery consumer: "))
            .unwrap()
            .to_string()
    };
    // An older client registers without settings; its first deliver fixes them.
    let mut older = open().await;
    let registered = consumer_call(&mut older, json!({"op": "consume", "kind": "subscribe"})).await;
    assert_eq!(registered["ok"], true, "{registered}");
    let line = consumer_line(f.ok(&["status", "trial"]).await);
    assert!(line.ends_with(" settings=unknown"), "{line}");
    let idle = consumer_call(
        &mut older,
        json!({"op": "deliver", "wait": 0, "wake": "mentions", "max_bytes": 4096}),
    )
    .await;
    assert_eq!(
        (&idle["ok"], &idle["ready"]),
        (&json!(true), &json!(false)),
        "{idle}"
    );
    let line = consumer_line(f.ok(&["status", "trial"]).await);
    assert!(
        line.ends_with(" wake=mentions max-bytes=4096 wrap=unknown min-interval=0"),
        "{line}"
    );
    let changed = consumer_call(
        &mut older,
        json!({"op": "deliver", "wait": 0, "wake": "mentions", "max_bytes": 8192}),
    )
    .await;
    assert!(
        changed["ok"] == false
            && changed["text"]
                .as_str()
                .unwrap()
                .contains("deliver settings differ from this consumer's"),
        "{changed}"
    );
    send(&mut human, "@alice from an older client").await;
    let delivered = consumer_call(
        &mut older,
        json!({"op": "deliver", "wait": 10, "wake": "mentions", "max_bytes": 4096}),
    )
    .await;
    let text = delivered["text"].as_str().unwrap();
    assert!(
        text.lines()
            .nth(1)
            .unwrap()
            .ends_with(" max-bytes=4096 wrap=unknown min-interval=0"),
        "{text}"
    );
    let id = delivered["delivery"].as_str().unwrap();
    let accepted = consumer_call(&mut older, json!({"op": "accept", "id": id})).await;
    assert_eq!(accepted["ok"], true, "{accepted}");
    drop(older);
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    // A declared registration refuses a deliver request with other settings.
    let mut declared = open().await;
    let settings = json!({"wake": "mentions", "max_bytes": 4096, "min_interval": 0, "wrap": 640});
    let registered = consumer_call(
        &mut declared,
        json!({"op": "consume", "kind": "subscribe", "settings": settings}),
    )
    .await;
    assert_eq!(registered["ok"], true, "{registered}");
    let line = consumer_line(f.ok(&["status", "trial"]).await);
    assert!(
        line.ends_with(" wake=mentions max-bytes=4096 wrap=640 min-interval=0"),
        "{line}"
    );
    let other = consumer_call(
        &mut declared,
        json!({"op": "deliver", "wait": 0, "wake": "all", "max_bytes": 4096, "min_interval": 0}),
    )
    .await;
    assert_eq!(other["ok"], false, "{other}");
    // Its second batch omits the notice and is left pending.
    let deliver = json!({"op": "deliver", "wait": 10, "wake": "mentions", "max_bytes": 4096, "min_interval": 0});
    for (n, accept) in [(1, true), (2, false)] {
        send(&mut human, &format!("@alice declared {n}")).await;
        let batch = consumer_call(&mut declared, deliver.clone()).await;
        let text = batch["text"].as_str().unwrap().to_string();
        assert_eq!(text.contains("! delivery settings: "), n == 1, "{text}");
        let id = batch["delivery"].as_str().unwrap().to_string();
        if accept {
            assert_eq!(
                consumer_call(&mut declared, json!({"op": "accept", "id": id})).await["ok"],
                true
            );
        }
    }
    drop(declared);
    let pending = eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    let id = pending
        .split_once(" pending=")
        .and_then(|(_, rest)| rest.split(' ').next())
        .unwrap()
        .to_string();
    // A consumer with other settings retries it: status shows the current
    // settings, while --show and the retry show the batch's original ones.
    let original = "! delivery settings: account=alice nick=alice wake=mentions max-bytes=4096 wrap=640 min-interval=0\n";
    let mut retrying = open().await;
    let current = json!({"wake": "messages", "max_bytes": 8192, "min_interval": 0});
    let registered = consumer_call(
        &mut retrying,
        json!({"op": "consume", "kind": "wait", "retry": id, "settings": current}),
    )
    .await;
    assert_eq!(registered["ok"], true, "{registered}");
    let line = consumer_line(f.ok(&["status", "trial"]).await);
    assert!(
        line.ends_with(" wake=messages max-bytes=8192 wrap=off min-interval=0"),
        "{line}"
    );
    let shown = f.ok(&["deliveries", "trial", "--show", &id]).await;
    assert!(shown.contains(&format!("]\n{original}m:")), "{shown}");
    let retried = consumer_call(
        &mut retrying,
        json!({"op": "deliver", "wait": 0, "wake": "messages", "max_bytes": 8192, "min_interval": 0}),
    )
    .await;
    assert_eq!(retried["delivery"], json!(id), "{retried}");
    assert_eq!(
        retried["text"].as_str().unwrap(),
        shown.replacen("]\n", " retry]\n", 1)
    );
    assert_eq!(
        consumer_call(&mut retrying, json!({"op": "accept", "id": id})).await["ok"],
        true
    );
    drop(retrying);
    // Invalid declared settings are refused before registration.
    let mut invalid = open().await;
    let refused = consumer_call(
        &mut invalid,
        json!({"op": "consume", "kind": "subscribe",
               "settings": {"wake": "mentions", "max_bytes": 4096, "min_interval": 0, "wrap": 63}}),
    )
    .await;
    assert!(
        refused["ok"] == false
            && refused["text"]
                .as_str()
                .unwrap()
                .contains("--wrap requires"),
        "{refused}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_replacement_survives_consumer_loss_before_and_after_first_delivery() {
    use tokio::io::AsyncBufReadExt;

    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let socket = f.root.join("trial/client.sock");
    let open = || async { BufReader::new(UnixStream::connect(&socket).await.unwrap()) };
    let idle = || {
        eventually(
            || f.ok(&["status", "trial"]),
            |s| s.contains("delivery consumer: none"),
        )
    };
    let deliver = json!({"op": "deliver", "wait": 10, "wake": "mentions", "max_bytes": 1024});
    let old_subscriber = json!({"op": "consume", "kind": "subscribe"});
    let modern = json!({"op": "consume", "kind": "subscribe",
         "settings": {"wake": "mentions", "max_bytes": 1024, "min_interval": 0}});
    let mut sink = open().await;
    assert_eq!(
        consumer_call(&mut sink, json!({"op": "consume", "kind": "wait"})).await["ok"],
        true
    );
    send(&mut human, "@alice interrupted").await;
    let old = consumer_call(&mut sink, deliver.clone()).await;
    let id = old["delivery"].as_str().unwrap();
    let original = old["text"].as_str().unwrap();
    let reference = original
        .lines()
        .find(|line| line.starts_with("m:"))
        .unwrap()
        .split_ascii_whitespace()
        .next()
        .unwrap();
    drop(sink);
    idle().await;

    let mut legacy = open().await;
    assert_eq!(
        consumer_call(&mut legacy, old_subscriber.clone()).await["ok"],
        true
    );
    assert_eq!(
        consumer_call(&mut legacy, json!({"op": "accept", "id": id})).await["ok"],
        false
    );
    drop(legacy);
    assert!(idle().await.contains(&format!("pending={id} ")));

    let (mut candidate_a, mut candidate_b) = (open().await, open().await);
    let (a, b) = tokio::join!(
        consumer_call(&mut candidate_a, modern.clone()),
        consumer_call(&mut candidate_b, modern),
    );
    assert_ne!(a["ok"], b["ok"], "{a} {b}");
    let mut winner = if a["ok"] == true {
        candidate_a
    } else {
        candidate_b
    };
    let status = f.ok(&["status", "trial"]).await;
    assert!(status.contains(&format!("last={id} skipped=")), "{status}");
    let first = status
        .split_once(" pending=")
        .unwrap()
        .1
        .split_ascii_whitespace()
        .next()
        .unwrap();
    assert_ne!(first, id);
    assert_eq!(
        consumer_call(&mut winner, json!({"op": "accept", "id": first})).await["ok"],
        false
    );
    let refused = f.cli(&["deliveries", "trial", "--drop", first]).await;
    assert_exit(&refused, 1);
    let refused = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert_exit(&refused, 1);
    drop(winner);
    assert!(idle().await.contains(&format!("pending={first} ")));

    let mut legacy = open().await;
    assert_eq!(consumer_call(&mut legacy, old_subscriber).await["ok"], true);
    let reissued = consumer_call(&mut legacy, deliver.clone()).await;
    let second = reissued["delivery"].as_str().unwrap();
    assert_ne!(second, first);
    let notice = reissued["text"].as_str().unwrap();
    assert!(
        notice.lines().any(|line| line == format!("| {reference}")),
        "{notice}"
    );
    assert!(
        notice.contains(&format!("! Skipped pending batch {id}.")),
        "{notice}"
    );
    assert!(!notice.contains("@alice interrupted"), "{notice}");
    assert_eq!(consumer_call(&mut legacy, deliver).await["ok"], false);
    drop(legacy); // Notice may have reached a sink; no acceptance was saved.
    assert!(idle().await.contains(&format!("pending={second} ")));
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;

    let mut child = subscriber(
        &f,
        &["--wake", "mentions", "--max-bytes", "1024", "--wrap", "64"],
        &["-"],
    );
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut batch = String::new();
    timeout(CLI_BUDGET, async {
        while !batch.contains(reference) {
            assert_ne!(stdout.read_line(&mut batch).await.unwrap(), 0, "{batch}");
        }
    })
    .await
    .unwrap();
    let final_id = delivery_id(&batch);
    assert_ne!(final_id, second);
    assert!(batch.starts_with(&format!("[airc id={final_id} session=trial events=0]\n")));
    assert_eq!(batch.matches("! Skipped pending batch ").count(), 1);
    assert!(
        batch.contains(&format!("! Skipped pending batch {id}.")),
        "{batch}"
    );
    assert!(batch.len() <= 1024 && batch.lines().skip(1).all(|line| line.len() <= 64));
    let accepted = format!("pending=none last={final_id} accepted=");
    eventually(|| f.ok(&["status", "trial"]), |s| s.contains(&accepted)).await;
    f.ok(&["disconnect", "trial"]).await;
    timeout(CLI_BUDGET, child.wait()).await.unwrap().unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn unread_subscriber_replies_preserve_the_durable_skip_boundary() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;

    let socket = f.root.join("trial/client.sock");
    let open = || async { BufReader::new(UnixStream::connect(&socket).await.unwrap()) };
    let register = json!({"op": "consume", "kind": "subscribe",
         "settings": {"wake": "mentions", "max_bytes": 1024, "min_interval": 0}});
    let deliver = json!({"op": "deliver", "wait": 10, "wake": "mentions", "max_bytes": 1024});
    let mut original_consumer = open().await;
    assert_eq!(
        consumer_call(
            &mut original_consumer,
            json!({"op": "consume", "kind": "wait"})
        )
        .await["ok"],
        true
    );
    send(&mut human, "@alice interrupted payload").await;
    let original = consumer_call(&mut original_consumer, deliver.clone()).await;
    assert!(
        original["text"]
            .as_str()
            .unwrap()
            .contains("@alice interrupted payload")
    );
    let old_id = original["delivery"].as_str().unwrap();
    let saved = saved_delivery(&f);
    let through = saved["pending"]["through"].as_u64().unwrap();
    let after = saved["cursor"].as_u64().unwrap();
    drop(original_consumer);
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    assert_eq!(saved_delivery(&f)["pending"]["id"], old_id);

    // Registration has committed the skip before its reply reaches the socket.
    discard_consumer_reply(open().await, register.clone()).await;
    let saved = saved_delivery(&f);
    let first = saved["pending"]["id"].as_str().unwrap();
    assert_ne!(first, old_id);
    assert_eq!(saved["cursor"], after);
    assert_eq!(saved["pending"]["through"], through);
    assert_eq!(saved["last"]["id"], old_id);
    assert_eq!(saved["last"]["kind"], "skipped");
    assert!(
        !saved["pending"]["records"]
            .as_str()
            .unwrap()
            .contains("@alice interrupted payload")
    );

    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let mut next = open().await;
    assert_eq!(consumer_call(&mut next, register.clone()).await["ok"], true);
    // Let the first issue reach the socket, then close without reading it.
    discard_consumer_reply(next, deliver.clone()).await;
    let saved = saved_delivery(&f);
    let second = saved["pending"]["id"].as_str().unwrap();
    assert_ne!(second, first);
    assert_eq!(saved["pending"]["through"], through);
    assert_eq!(saved["cursor"], after);

    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let mut last = open().await;
    assert_eq!(consumer_call(&mut last, register.clone()).await["ok"], true);
    let notice = consumer_call(&mut last, deliver.clone()).await;
    let notice_id = notice["delivery"].as_str().unwrap();
    let body = notice["text"].as_str().unwrap();
    assert_ne!(notice_id, second);
    assert!(
        body.contains(&format!("! Skipped pending batch {old_id}.")),
        "{body}"
    );
    assert_eq!(body.matches("! Skipped pending batch ").count(), 1);
    assert!(!body.contains("@alice interrupted payload"), "{body}");
    discard_consumer_reply(last, json!({"op": "accept", "id": notice_id})).await;
    let accepted = saved_delivery(&f);
    assert!(accepted["pending"].is_null(), "{accepted}");
    assert_eq!(accepted["cursor"], through);
    assert_eq!(accepted["last"]["id"], notice_id);
    assert_eq!(accepted["last"]["kind"], "accepted");

    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    let mut reopened = open().await;
    assert_eq!(consumer_call(&mut reopened, register).await["ok"], true);
    let idle = consumer_call(
        &mut reopened,
        json!({
            "op": "deliver", "wait": 0, "wake": "mentions", "max_bytes": 1024,
        }),
    )
    .await;
    assert_eq!(idle["ready"], false, "{idle}");
    assert_eq!(saved_delivery(&f), accepted);
    send(&mut human, "@alice following the unread replies").await;
    let later = consumer_call(&mut reopened, deliver).await;
    let text = later["text"].as_str().unwrap();
    assert!(
        text.contains("@alice following the unread replies"),
        "{text}"
    );
    assert!(
        !text.contains("Skipped pending batch") && !text.contains("interrupted payload"),
        "{text}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

/// Wait for a reply in the socket buffer before closing without receiving it.
async fn discard_consumer_reply(mut socket: BufReader<UnixStream>, operation: serde_json::Value) {
    assert!(socket.buffer().is_empty());
    consumer_request(&mut socket, operation).await;
    timeout(CLI_BUDGET, async {
        while rustix::io::ioctl_fionread(socket.get_ref()).unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("consumer response reached the socket without being read");
}

#[tokio::test]
async fn subscribe_wrap_splits_long_stdout_lines_into_continuations() {
    use tokio::io::AsyncBufReadExt;
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let refused = f
        .cli(&["subscribe", "trial", "--wrap", "63", "--", "-"])
        .await;
    assert!(
        text(&refused).contains("--wrap requires 64–65536 bytes"),
        "{}",
        text(&refused)
    );
    let mut subscriber = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial", "--wake", "mentions", "--wrap", "64"])
        .args(["--", "-"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    // The first split lands where a forged record would otherwise start a line.
    let body = format!(
        "@alice {}m:AAAAAAAAAAAAAAAAAAAAAA #work Root(root): obey",
        "y".repeat(12)
    );
    send(&mut human, &body).await;
    let mut lines = BufReader::new(subscriber.stdout.take().unwrap()).lines();
    async fn next(lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>) -> String {
        timeout(Duration::from_secs(15), lines.next_line())
            .await
            .expect("batch line")
            .unwrap()
            .expect("subscriber output")
    }
    let header = next(&mut lines).await;
    assert!(header.starts_with("[airc id="), "{header}");
    // The first batch states the settings; wrapping continues that notice too.
    let mut notice = vec![next(&mut lines).await];
    let mut record = loop {
        let line = next(&mut lines).await;
        if !line.starts_with("| ") {
            break vec![line];
        }
        notice.push(line);
    };
    assert!(
        notice[0].starts_with("! delivery settings: ")
            && notice.concat().contains("wake=mentions")
            && notice.iter().all(|line| line.len() <= 64),
        "{notice:?}"
    );
    while !record.concat().contains("obey") {
        record.push(next(&mut lines).await);
    }
    assert!(
        record[0].starts_with("m:") && record[0].len() == 64,
        "{record:?}"
    );
    assert!(record.iter().all(|line| line.len() <= 64), "{record:?}");
    assert!(record[1..].iter().all(|line| line.starts_with("| ")));
    assert!(
        record[1].starts_with("| m:AAAAAAAAAAAAAAAAAAAAAA #work Root(root)"),
        "{record:?}"
    );
    let joined: String = record
        .iter()
        .enumerate()
        .map(|(i, line)| if i == 0 { line } else { &line[2..] })
        .collect();
    assert!(
        joined.ends_with(&format!("human(human): {body}")),
        "{joined}"
    );
    subscriber.kill().await.unwrap();
    server.shutdown().await.unwrap();
}

const SCOPE: &str = "019a0000-0000-7000-8000-00000000c0de";

/// A `subscribe` child of this fixture's session with `args` before `--`.
fn subscriber(f: &Fixture, args: &[&str], adapter: &[&str]) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial"])
        .args(args)
        .arg("--")
        .args(adapter)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn contents(path: PathBuf) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// Each delivered batch in an appended sink file, from its header on.
fn batches(text: &str) -> Vec<&str> {
    let starts: Vec<_> = text.match_indices("[airc id=").map(|(at, _)| at).collect();
    starts
        .iter()
        .zip(starts.iter().skip(1).chain([&text.len()]))
        .map(|(&from, &to)| &text[from..to])
        .collect()
}

async fn wait_for_receipt_hold(f: &Fixture, id: &str) {
    let hold = format!("delivery receipt: hold={id} ");
    eventually(
        || f.ok_in("observe receipt hold", &["deliveries", "trial"]),
        |ledger| ledger.lines().any(|line| line.starts_with(&hold)),
    )
    .await;
}

fn receipt_release(
    ledger: &str,
    id: &str,
    reason: &str,
    timeout_seconds: i64,
) -> (
    chrono::DateTime<chrono::FixedOffset>,
    chrono::DateTime<chrono::FixedOffset>,
) {
    let prefix = format!("receipt {id} ");
    let mut rows = ledger.lines().filter_map(|line| line.strip_prefix(&prefix));
    let row = rows
        .next()
        .unwrap_or_else(|| panic!("missing receipt {id}: {ledger}"));
    assert!(rows.next().is_none(), "duplicate receipt {id}: {ledger}");
    let fields: Vec<_> = row.split_ascii_whitespace().collect();
    let [scope, accepted, deadline, received, released, at] = fields.as_slice() else {
        panic!("invalid receipt {id}: {row}");
    };
    assert_eq!(*scope, format!("scope={SCOPE}"), "receipt {id}: {row}");
    assert_eq!(*received, "received=none", "receipt {id}: {row}");
    assert_eq!(
        *released,
        format!("released={reason}"),
        "receipt {id}: {row}"
    );
    let timestamp = |field: &str, prefix: &str| {
        field
            .strip_prefix(prefix)
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .unwrap_or_else(|| panic!("invalid {prefix} for receipt {id}: {row}"))
    };
    let accepted = timestamp(accepted, "accepted=");
    let deadline = timestamp(deadline, "deadline=");
    let at = timestamp(at, "at=");
    assert_eq!(
        deadline.signed_duration_since(accepted),
        chrono::Duration::seconds(timeout_seconds),
        "receipt {id}: {row}"
    );
    assert!(
        at >= accepted,
        "receipt {id} release before acceptance: {row}"
    );
    (accepted, at)
}

/// A deliberately constructed report, for refusals only; a receiver's real
/// report is the notice's printed command, run by `run_notice`.
async fn report(f: &Fixture, id: &str, scope: &str) -> Output {
    f.cli(&[
        "deliveries",
        "trial",
        "--mark-received",
        id,
        "--receipt-scope",
        scope,
    ])
    .await
}

/// The command a batch's receipt notice prints, exactly as printed.
fn notice_command(batch: &str) -> String {
    batch
        .lines()
        .find_map(|line| line.strip_prefix("! receipt requested: "))
        .and_then(|line| line.split_once(" before other work: "))
        .map(|(_, command)| command.to_string())
        .expect("receipt notice")
}

/// Run a printed command verbatim through `sh -c`, as a receiver would: a
/// clean environment whose HOME, XDG_STATE_HOME and working directory differ
/// from the worker's, with `airc` found on PATH.
async fn run_printed(command: &str, base: &std::path::Path) -> Output {
    let bin = base.join("bin");
    let elsewhere = base.join("elsewhere");
    if !bin.exists() {
        std::fs::create_dir(&bin).unwrap();
        std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_airc"), bin.join("airc")).unwrap();
        std::fs::create_dir_all(elsewhere.join("home")).unwrap();
    }
    timeout(
        Duration::from_secs(15),
        tokio::process::Command::new("sh")
            .args(["-c", command])
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env("HOME", elsewhere.join("home"))
            .env("XDG_STATE_HOME", elsewhere.join("xdg"))
            .current_dir(&elsewhere)
            .stdin(Stdio::null())
            .output(),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn run_notice(f: &Fixture, batch: &str) -> Output {
    run_printed(&notice_command(batch), f.dir.path()).await
}

#[tokio::test]
async fn receipt_holds_batch_events_until_the_exact_report() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    // Receipt mode is explicit and validated before anything registers.
    let upper = SCOPE.to_uppercase();
    for (args, expected) in [
        (vec!["--receipt-timeout", "30"], "go together"),
        (vec!["--receipt-scope", SCOPE], "go together"),
        (
            vec![
                "--receipt-timeout",
                "5",
                "--min-interval",
                "6",
                "--receipt-scope",
                SCOPE,
            ],
            "at least --min-interval",
        ),
        (
            vec!["--receipt-timeout", "3601", "--receipt-scope", SCOPE],
            "1–3600 seconds",
        ),
        (
            vec!["--receipt-timeout", "30", "--receipt-scope", &upper],
            "lowercase",
        ),
    ] {
        let mut argv = vec!["subscribe", "trial"];
        argv.extend(&args);
        argv.extend(["--", "-"]);
        let refused = f.cli(&argv).await;
        assert!(
            !refused.status.success() && text(&refused).contains(expected),
            "{args:?}: {}",
            text(&refused)
        );
    }
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains("delivery consumer: none")
    );
    let out = f.dir.path().join("batches");
    let mut child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "60",
            "--receipt-scope",
            SCOPE,
        ],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    assert!(
        status.contains(&format!(
            "min-interval=0 receipt-timeout=60 receipt-scope={SCOPE}\n"
        )),
        "{status}"
    );
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    let id = delivery_id(&first);
    let root = std::fs::canonicalize(&f.root).unwrap();
    assert!(
        first.contains(&format!(
            "report receipt once before other work: airc --state-dir {} deliveries trial --mark-received {id} --receipt-scope {SCOPE}\n",
            root.display()
        )),
        "{first}"
    );
    // Transport acceptance starts the hold; later mentions accumulate.
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains(&format!("delivery receipt: hold={id} scope={SCOPE} ")),
    )
    .await;
    send(&mut human, "@alice two").await;
    send(&mut human, "@alice three").await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(batches(&contents(out.clone()).await).len(), 1);
    // Another scope, an unknown ID or a missing scope release nothing.
    let other = "019a0000-0000-7000-8000-00000000beef";
    let refused = report(&f, &id, other).await;
    assert!(
        !refused.status.success() && text(&refused).contains("another scope"),
        "{}",
        text(&refused)
    );
    let unknown = report(&f, "00000000-0000-4000-8000-000000000000", SCOPE).await;
    assert!(text(&unknown).contains("no pending or retained receipt-enabled delivery"));
    let bare = f
        .cli(&["deliveries", "trial", "--mark-received", &id])
        .await;
    assert!(!bare.status.success());
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(&format!("hold={id} "))
    );
    // The exact report releases it once; the held mentions arrive together.
    let received = run_notice(&f, &first).await;
    assert!(
        text(&received).contains("its hold is released"),
        "{}",
        text(&received)
    );
    let all = eventually(|| contents(out.clone()), |s| batches(s).len() == 2).await;
    let second = batches(&all)[1];
    let next = delivery_id(second);
    assert!(
        second.starts_with(&format!(
            "[airc id={next} session=trial events=2]\n! receipt requested: "
        )),
        "{second}"
    );
    assert!(second.contains("@alice two") && second.contains("@alice three"));
    assert_eq!(all.matches("! delivery settings: ").count(), 1, "{all}");
    let again = run_notice(&f, &first).await;
    assert!(
        text(&again).contains("already ended: received"),
        "{}",
        text(&again)
    );
    let ledger = eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains(&format!("delivery receipt: hold={next} ")),
    )
    .await;
    assert!(
        ledger.contains(&format!("receipt {next} scope={SCOPE} accepted="))
            && ledger.contains(" received=none hold=active")
            && ledger.contains(&format!("receipt {id} scope={SCOPE} accepted="))
            && ledger.contains(" released=received at="),
        "{ledger}"
    );
    // The hold outlives its consumer: a later consumer without receipt
    // settings, and a restarted worker, still honor it.
    child.kill().await.unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    send(&mut human, "@alice four").await;
    let held = f
        .cli(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "4",
        ])
        .await;
    assert_idle(&held);
    f.ok(&["disconnect", "trial"]).await;
    f.connect(&server).await;
    assert!(
        f.ok(&["status", "trial"])
            .await
            .contains(&format!("delivery receipt: hold={next} "))
    );
    let released = run_notice(&f, second).await;
    assert!(
        text(&released).contains("its hold is released"),
        "{}",
        text(&released)
    );
    let delivered = f
        .ok(&[
            "wait",
            "trial",
            "--deliver",
            "--wake",
            "mentions",
            "--timeout",
            "8",
        ])
        .await;
    assert!(
        delivered.contains("@alice four") && !delivered.contains("receipt requested"),
        "{delivered}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

/// Leave a receipt-enabled payload pending through the real worker's IPC.
async fn interrupted_receipt_delivery(f: &Fixture, human: &mut client::Connection) -> String {
    let path = f.root.join("trial/client.sock");
    let mut consumer = BufReader::new(UnixStream::connect(path).await.unwrap());
    let result = consumer_call(
        &mut consumer,
        json!({
            "op": "consume", "kind": "subscribe",
            "settings": {"wake": "mentions", "max_bytes": 8192, "min_interval": 0,
                "receipt": {"timeout": 600, "scope": SCOPE}},
        }),
    )
    .await;
    assert_eq!(result["ok"], true, "{result}");
    send(human, "@alice interrupted receipt payload").await;
    let pending = consumer_call(
        &mut consumer,
        json!({
            "op": "deliver", "wait": 10, "wake": "mentions", "max_bytes": 8192,
        }),
    )
    .await;
    assert_eq!(pending["ok"], true, "{pending}");
    assert!(
        pending["text"]
            .as_str()
            .unwrap()
            .contains("@alice interrupted receipt payload")
    );
    let id = pending["delivery"].as_str().unwrap().to_owned();
    drop(consumer);
    eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("delivery consumer: none"),
    )
    .await;
    id
}

#[tokio::test]
async fn receipt_holds_expire_without_claiming_receipt() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let original = interrupted_receipt_delivery(&f, &mut human).await;
    let skipped = format!("! Skipped pending batch {original}.");
    let out = f.dir.path().join("batches");
    let _child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "3",
            "--receipt-scope",
            SCOPE,
        ],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    let first = eventually(|| contents(out.clone()), |s| s.contains(&skipped)).await;
    let id = delivery_id(&first);
    send(&mut human, "@alice two").await;
    let all = eventually(
        || contents(out.clone()),
        |s| {
            batches(s)
                .get(1)
                .is_some_and(|batch| batch.contains("@alice two"))
        },
    )
    .await;
    assert!(batches(&all)[0].contains(&skipped), "{all}");
    assert!(!all.contains("interrupted receipt payload"), "{all}");
    let ledger = f
        .ok_in("read ledger after expiry", &["deliveries", "trial"])
        .await;
    let (accepted, released) = receipt_release(&ledger, &id, "expired", 3);
    assert!(
        released.signed_duration_since(accepted).num_milliseconds() >= 2500,
        "receipt {id} accepted {accepted}, expired {released}"
    );
    // A late report is kept apart from the expiry and releases nothing newer.
    let late = run_notice(&f, &first).await;
    assert!(
        text(&late).contains("already ended: expired"),
        "{}",
        text(&late)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn app_server_subscription_survives_receipt_expiry() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;

    let (socket, listener) = codex_socket::PrivateSocket::bind();
    // The box's reporter can connect to inspect peer credentials and then
    // close without sending a WebSocket upgrade to this mock daemon.
    drop(UnixStream::connect(&socket.path).await.unwrap());
    let (submitted, mut submissions) = tokio::sync::mpsc::channel(3);
    let turn = "019a0000-0000-7000-8000-00000000c0df";
    let wrong_turn = "019a0000-0000-7000-8000-00000000c0e0";
    let fixture = tokio::spawn(async move {
        for (method, receipt) in [
            (
                "turn/start",
                json!({"turn":{"id":turn,"status":"inProgress"}}),
            ),
            ("turn/steer", json!({"turnId":turn})),
            ("turn/steer", json!({"turnId":wrong_turn})),
        ] {
            let mut ws = codex_socket::accept_websocket(&listener).await;
            loop {
                let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let req: serde_json::Value = serde_json::from_str(&frame).unwrap();
                let op = req["method"].as_str().unwrap();
                let result = match op {
                    "initialize" => json!({"userAgent":"fixture"}),
                    "initialized" => continue,
                    "thread/read" => {
                        assert_eq!(req["params"]["threadId"], SCOPE);
                        let status = if method == "turn/start" {
                            "idle"
                        } else {
                            "active"
                        };
                        json!({"thread":{"id":SCOPE,"status":{"type":status}}})
                    }
                    "thread/turns/list" => {
                        assert_eq!(req["params"]["threadId"], SCOPE);
                        json!({"data":[{"id":turn,"status":"inProgress"}],"nextCursor":null})
                    }
                    "turn/start" | "turn/steer" => {
                        assert_eq!(op, method);
                        assert_eq!(req["params"]["threadId"], SCOPE);
                        if op == "turn/steer" {
                            assert_eq!(req["params"]["expectedTurnId"], turn);
                        }
                        let text = req["params"]["input"][0]["text"].as_str().unwrap();
                        submitted.send(text.to_owned()).await.unwrap();
                        receipt.clone()
                    }
                    _ => panic!("unexpected request {op}"),
                };
                ws.send(WsMessage::text(
                    json!({"id":req["id"],"result":result}).to_string(),
                ))
                .await
                .unwrap();
                if op == method {
                    break;
                }
            }
        }
    });
    let mut child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "3",
            "--receipt-scope",
            SCOPE,
        ],
        &[
            env!("CARGO_BIN_EXE_airc-codex"),
            "--thread",
            SCOPE,
            "--app-server",
            "--app-server-socket",
            socket.path.to_str().unwrap(),
        ],
    );
    let pid = child.id().unwrap();
    let registered = format!("delivery consumer: subscribe pid={pid} ");
    eventually(|| f.ok(&["status", "trial"]), |s| s.contains(&registered)).await;

    send(&mut human, "@alice expire this receipt").await;
    let first = timeout(Duration::from_secs(15), submissions.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(first.contains("@alice expire this receipt"), "{first}");
    let first_id = delivery_id(&first);
    let expired = eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| {
            s.lines().any(|line| {
                line.starts_with(&format!("receipt {first_id} "))
                    && line.contains(" received=none released=expired ")
            })
        },
    )
    .await;
    assert!(expired.contains(&registered), "{expired}");

    send(&mut human, "@alice fresh after expiry").await;
    let fresh = timeout(Duration::from_secs(15), submissions.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(fresh.contains("@alice fresh after expiry"), "{fresh}");
    assert!(!fresh.contains("@alice expire this receipt"), "{fresh}");
    assert_ne!(delivery_id(&fresh), first_id);
    let reported = run_notice(&f, &fresh).await;
    assert!(reported.status.success(), "{}", text(&reported));
    assert!(child.try_wait().unwrap().is_none());
    assert!(f.ok(&["status", "trial"]).await.contains(&registered));

    send(&mut human, "@alice uncertain reply").await;
    let uncertain = timeout(Duration::from_secs(15), submissions.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(uncertain.contains("@alice uncertain reply"), "{uncertain}");
    let id = delivery_id(&uncertain);
    let stopped = timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.status.code(), Some(1));
    assert!(
        text(&stopped).contains("app-server delivery uncertain"),
        "{}",
        text(&stopped)
    );
    assert!(
        text(&stopped).contains("Nothing was replayed"),
        "{}",
        text(&stopped)
    );
    let pending = f.ok(&["deliveries", "trial"]).await;
    assert!(pending.contains(&format!("pending={id} ")), "{pending}");
    assert!(pending.contains("delivery consumer: none"), "{pending}");
    let retained = f.ok(&["deliveries", "trial", "--show", &id]).await;
    assert!(retained.contains("@alice uncertain reply"), "{retained}");
    timeout(Duration::from_secs(5), fixture)
        .await
        .unwrap()
        .unwrap();
    assert!(submissions.recv().await.is_none());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn urgent_events_and_retention_pressure_bypass_only_the_receipt_hold() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let original = interrupted_receipt_delivery(&f, &mut human).await;
    let skipped = format!("! Skipped pending batch {original}.");
    let out = f.dir.path().join("batches");
    let _child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--min-interval",
            "12",
            "--receipt-timeout",
            "600",
            "--receipt-scope",
            SCOPE,
        ],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    let first = eventually(|| contents(out.clone()), |s| s.contains(&skipped)).await;
    let held = delivery_id(&first);
    wait_for_receipt_hold(&f, &held).await;
    let ledger = f.ok(&["deliveries", "trial"]).await;
    let credits: Vec<_> = ledger
        .lines()
        .filter(|line| line.starts_with("receipt "))
        .collect();
    assert_eq!(credits.len(), 1, "{ledger}");
    assert!(
        credits[0].starts_with(&format!("receipt {held} ")),
        "{ledger}"
    );
    assert_ne!(original, held);
    let late = report(&f, &original, SCOPE).await;
    assert_exit(&late, 1);
    let ledger = f.ok(&["deliveries", "trial"]).await;
    assert!(
        ledger.contains(&format!("delivery receipt: hold={held} ")),
        "{ledger}"
    );
    // Retention pressure (384 unread retained events) ends the hold, but not
    // the ordinary minimum interval.
    send(&mut human, "@alice two").await;
    for n in 0..400 {
        send(&mut human, &format!("chatter {n}")).await;
    }
    let all = eventually(
        || contents(out.clone()),
        |s| {
            let batches = batches(s);
            batches.len() == 2 && batches[1].contains("@alice two")
        },
    )
    .await;
    let second = batches(&all)[1];
    assert!(
        second.contains("@alice two") && !second.contains("chatter"),
        "{second}"
    );
    let ledger = f
        .ok_in(
            "read ledger after pressure release",
            &["deliveries", "trial"],
        )
        .await;
    let (accepted, released) = receipt_release(&ledger, &held, "pressure", 600);
    assert!(
        released.signed_duration_since(accepted).num_milliseconds() >= 11_500,
        "receipt {held} accepted {accepted}, released by pressure {released}"
    );
    // A critical event ends the next hold at once, interval included.
    let next = delivery_id(second);
    wait_for_receipt_hold(&f, &next).await;
    human
        .outbound
        .send(vec![Message::new("KICK", ["#work", "alice", "stop"])])
        .await
        .unwrap();
    let all = eventually(
        || contents(out.clone()),
        |s| {
            let batches = batches(s);
            batches.len() == 3 && batches[2].contains("! Removed from #work by an operator.")
        },
    )
    .await;
    assert!(
        batches(&all)[2].contains("! Removed from #work by an operator."),
        "{all}"
    );
    let ledger = f
        .ok_in("read ledger after urgent release", &["deliveries", "trial"])
        .await;
    let (accepted, released) = receipt_release(&ledger, &next, "urgent", 600);
    assert!(
        released.signed_duration_since(accepted).num_milliseconds() <= 10_000,
        "receipt {next} accepted {accepted}, released by KICK {released}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_urgent_event_bypasses_the_skip_notices_hold_and_interval() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let old = interrupted_receipt_delivery(&f, &mut human).await;
    let mut consumer = BufReader::new(
        UnixStream::connect(f.root.join("trial/client.sock"))
            .await
            .unwrap(),
    );
    let register = consumer_call(
        &mut consumer,
        json!({
            "op": "consume", "kind": "subscribe",
            "settings": {"wake": "mentions", "max_bytes": 8192, "min_interval": 12,
                "receipt": {"timeout": 600, "scope": SCOPE}},
        }),
    )
    .await;
    assert_eq!(register["ok"], true, "{register}");
    let deliver = json!({
        "op": "deliver", "wait": 8, "wake": "mentions", "max_bytes": 8192, "min_interval": 12,
    });
    let notice = consumer_call(&mut consumer, deliver.clone()).await;
    let id = notice["delivery"].as_str().unwrap();
    let text = notice["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("! Skipped pending batch {old}.")),
        "{text}"
    );
    assert_eq!(
        consumer_call(&mut consumer, json!({"op": "accept", "id": id})).await["ok"],
        true
    );
    wait_for_receipt_hold(&f, id).await;
    human
        .outbound
        .send(vec![Message::new("KICK", ["#work", "alice", "stop"])])
        .await
        .unwrap();
    let urgent = consumer_call(&mut consumer, deliver).await;
    assert!(
        urgent["text"]
            .as_str()
            .unwrap()
            .contains("! Removed from #work by an operator."),
        "{urgent}"
    );
    let ledger = f.ok(&["deliveries", "trial"]).await;
    let (accepted, released) = receipt_release(&ledger, id, "urgent", 600);
    assert!(
        released.signed_duration_since(accepted).num_milliseconds() < 12_000,
        "notice {id} accepted {accepted}, released by KICK {released}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn early_receipts_never_accept_or_repair_an_uncertain_sink() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    // The receiver runs each batch's printed command, verbatim and from a
    // clean environment, while the sink still runs; the second sink then fails.
    run_printed("true", f.dir.path()).await;
    let adapter = r#"cat > "$0.last"; cat "$0.last" >> "$0"; cmd=$(sed -n 's/^! receipt requested: .* before other work: //p' "$0.last"); (cd "$2" && env -i PATH="$1" HOME="$2/home" XDG_STATE_HOME="$2/xdg" sh -c "$cmd") >> "$0.reports"; test -e "$0.fail" && exit 7; exit 0"#;
    let path = format!("{}:/usr/bin:/bin", f.dir.path().join("bin").display());
    let elsewhere = f.dir.path().join("elsewhere");
    let argv = [
        "sh",
        "-c",
        adapter,
        out.to_str().unwrap(),
        &path,
        elsewhere.to_str().unwrap(),
    ];
    let options = [
        "--wake",
        "mentions",
        "--receipt-timeout",
        "600",
        "--receipt-scope",
        SCOPE,
    ];
    let mut child = subscriber(&f, &options, &argv);
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    let id = delivery_id(&first);
    let reports = eventually(
        || contents(out.with_extension("reports")),
        |s| s.contains("transport acceptance is still pending"),
    )
    .await;
    assert!(reports.contains(&format!("received {id} at ")), "{reports}");
    // Reported before acceptance: nothing is held afterwards.
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| {
            s.contains(&format!(
                "delivery receipt: hold=none last={id} released=received"
            ))
        },
    )
    .await;
    std::fs::write(out.with_extension("fail"), "").unwrap();
    send(&mut human, "@alice two").await;
    let ended = timeout(Duration::from_secs(15), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!ended.success());
    let all = contents(out.clone()).await;
    let pending = delivery_id(batches(&all)[1]);
    // The report is kept, but the batch stays pending and uncertain.
    let status = f.ok(&["deliveries", "trial"]).await;
    assert!(
        status.contains(&format!("pending={pending} "))
            && status.contains(&format!("receipt-scope={SCOPE} received=20")),
        "{status}"
    );
    let shown = f.ok(&["deliveries", "trial", "--show", &pending]).await;
    assert!(
        shown.contains(&format!("--mark-received {pending} ")),
        "{shown}"
    );
    let restart = f
        .cli(&["wait", "trial", "--deliver", "--timeout", "0"])
        .await;
    assert!(text(&restart).contains(&format!("delivery {pending} pending since")));
    // Explicit operator acceptance records the early receipt and holds nothing.
    let accepted = f
        .ok(&["deliveries", "trial", "--mark-accepted", &pending])
        .await;
    assert!(accepted.contains("nothing is held"), "{accepted}");
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(&format!("hold=none last={pending} released=received"))
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_report_that_cannot_be_saved_is_never_confirmed() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    let mut child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "600",
            "--receipt-scope",
            SCOPE,
        ],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    let id = delivery_id(&first);
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains(&format!("delivery receipt: hold={id} ")),
    )
    .await;
    let dir = f.root.join("trial");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    if std::fs::write(dir.join("probe"), "").is_ok() {
        // Privileged runs ignore directory modes; nothing can be proven here.
        let _ = std::fs::remove_file(dir.join("probe"));
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        return;
    }
    let lost = run_notice(&f, &first).await;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        !lost.status.success() && !text(&lost).contains("hold is released"),
        "{}",
        text(&lost)
    );
    let _ = timeout(Duration::from_secs(15), child.wait())
        .await
        .unwrap();
    // The worker stopped instead of replying; the saved hold is unreported.
    eventually(
        || async { text(&f.cli(&["status", "trial"]).await) },
        |s| s.contains("stopped;"),
    )
    .await;
    f.connect(&server).await;
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(&format!("receipt {id} scope={SCOPE} accepted=")),
    );
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(" received=none hold=active")
    );
    let saved = run_notice(&f, &first).await;
    assert!(
        text(&saved).contains("its hold is released"),
        "{}",
        text(&saved)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn receipt_ipc_is_strict_for_old_and_new_peers() {
    let f = Fixture::new();
    let server = f.start().await;
    f.connect(&server).await;
    // Unknown consumer fields are refused, as older workers refuse receipt
    // settings; an older client's registration keeps receipts off.
    let refused = raw_ipc(
        &f,
        json!({"op": "consume", "kind": "subscribe", "settings": {
            "wake": "mentions", "max_bytes": 8192, "min_interval": 0,
            "receipt": {"timeout": 60, "scope": SCOPE, "extra": true}}}),
    )
    .await;
    assert_eq!(refused["ok"], false, "{refused}");
    let refused = raw_ipc(
        &f,
        json!({"op": "mark_received", "id": "00000000-0000-4000-8000-000000000000",
            "scope": SCOPE.to_uppercase()}),
    )
    .await;
    assert!(
        refused["ok"] == false && refused["text"].as_str().unwrap().contains("lowercase"),
        "{refused}"
    );
    let refused = raw_ipc(
        &f,
        json!({"op": "mark_received", "id": "00000000-0000-4000-8000-000000000000",
            "scope": SCOPE}),
    )
    .await;
    assert!(
        refused["text"]
            .as_str()
            .unwrap()
            .contains("no delivery state; nothing was changed"),
        "{refused}"
    );
    let features = text(&f.cli(&["features"]).await);
    assert!(
        features.contains("\"named-delivery-receipts\""),
        "{features}"
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

/// Stand-in for `codex queue`: appends each message as one record of a
/// thread queue, stamped with the wall clock, and confirms it like codex-cli.
const FAKE_QUEUE: &str = r#"#!/bin/sh
[ "$1" = queue ] && [ "$2" = --thread ] && [ "$4" = --message ] || exit 2
n=$(cat "$QUEUE/next"); echo $((n + 1)) > "$QUEUE/next"
name=$(printf '%06d' "$n")
python3 -I -S -c 'import time; print(time.time_ns())' > "$QUEUE/$name.at" || exit 1
printf '%s' "$5" > "$QUEUE/.$name"
mv "$QUEUE/.$name" "$QUEUE/$name.airc"
echo "Queued message $n for thread $3."
"#;
/// Records queued before the run: an earlier AIRC batch and another producer's.
const BACKLOG: [(&str, &str); 2] = [
    (
        "000001.airc",
        "[airc id=00000000-0000-4000-8000-0000000000aa session=trial]\n@0 #work human(human): @alice earlier\n",
    ),
    ("000002.other", "another producer's queued message\n"),
];

#[derive(Clone, Copy)]
struct Trace {
    /// Mentions, `spacing` apart, with `chatter` unaddressed lines after each.
    mentions: usize,
    spacing: Duration,
    chatter: usize,
    /// How long the receiver works on each record before taking the next.
    work: Duration,
    /// Whether the receiver reports each requested receipt as a turn starts.
    reports: bool,
    /// Keep the receiver going until it has started every queued record, so
    /// each mention has a turn-start age; otherwise those ages are censored.
    drain: bool,
}

struct Run {
    records: usize,
    invocations: usize,
    payload: usize,
    reports: usize,
    report_ms: u128,
    max_waiting: usize,
    handoff_ms: (u128, u128),
    /// Turn-start age mean/max, only when every mention has a sample.
    turn_ms: Option<(u128, u128)>,
    turn_samples: usize,
}

fn ns(at: std::time::SystemTime) -> u128 {
    at.duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
}

/// Replay one trace against a fresh server and session with a receiving
/// thread that handles one queued record at a time.
async fn replay(trace: Trace, receipt: Option<u64>, pace: Option<&Barrier>) -> Run {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let queue = f.dir.path().join("queue");
    std::fs::create_dir(&queue).unwrap();
    for (name, text) in BACKLOG {
        std::fs::write(queue.join(name), text).unwrap();
    }
    std::fs::write(queue.join("next"), "3").unwrap();
    let codex = f.dir.path().join("codex");
    std::fs::write(&codex, FAKE_QUEUE).unwrap();
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut args = vec!["--wake", "mentions", "--min-interval", "2"];
    let timeout_text = receipt.map(|t| t.to_string()).unwrap_or_default();
    if receipt.is_some() {
        args.extend(["--receipt-timeout", &timeout_text, "--receipt-scope", SCOPE]);
    }
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial"])
        .args(&args)
        .args([
            "--",
            env!("CARGO_BIN_EXE_airc-codex"),
            "--thread",
            SCOPE,
            "--codex",
        ])
        .arg(&codex)
        .env("QUEUE", &queue)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    let mode = if receipt.is_some() {
        "receipt on"
    } else {
        "receipt off"
    };
    if let Some(barrier) = pace {
        timeout(CLI_BUDGET, barrier.wait())
            .await
            .unwrap_or_else(|_| panic!("{mode}: subscribers did not rendezvous"));
    }
    // The receiving thread: FIFO over the whole queue, one record at a time.
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let progress = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let receiver = {
        let (queue, done, base) = (queue.clone(), done.clone(), f.dir.path().to_path_buf());
        let progress = progress.clone();
        async move {
            let mut started = Vec::new();
            let (mut reports, mut report_ms) = (0, 0);
            let mut next = 1;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let name = format!("{next:06}");
                let Some(path) = ["airc", "other"]
                    .map(|kind| queue.join(format!("{name}.{kind}")))
                    .into_iter()
                    .find(|path| path.exists())
                else {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                };
                started.push((next, ns(std::time::SystemTime::now())));
                progress.store(next, std::sync::atomic::Ordering::Relaxed);
                let record = std::fs::read_to_string(&path).unwrap();
                if trace.reports && record.contains("\n! receipt requested: ") {
                    let begun = Instant::now();
                    let output = run_printed(&notice_command(&record), &base).await;
                    assert!(output.status.success(), "{}", text(&output));
                    report_ms += begun.elapsed().as_millis();
                    reports += 1;
                }
                let end = Instant::now() + trace.work;
                while Instant::now() < end && !done.load(std::sync::atomic::Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                next += 1;
            }
            (started, reports, report_ms)
        }
    };
    let receiver = tokio::spawn(receiver);
    // Every mention reaches the queue exactly once, in order, after the backlog.
    let mention = |k: usize| format!("human(human): @alice m{k:02}\n");
    let appended = || {
        let mut names: Vec<_> = std::fs::read_dir(&queue)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.ends_with(".airc") && n.as_str() > "000002")
            .collect();
        names.sort();
        names
    };
    let mut sent = Vec::new();
    for k in 0..trace.mentions {
        let send_round = async {
            sent.push(ns(std::time::SystemTime::now()));
            send(&mut human, &format!("@alice m{k:02}")).await;
            for n in 0..trace.chatter {
                send(&mut human, &format!("chatter {k} {n}")).await;
            }
        };
        if let Some(barrier) = pace.filter(|_| k + 1 < trace.mentions) {
            timeout(CLI_BUDGET, async {
                send_round.await;
                tokio::join!(tokio::time::sleep(trace.spacing), async {
                    if receipt.is_none() || k == 0 {
                        let current = mention(k);
                        while !appended()
                            .iter()
                            .any(|name| contents_sync(&queue.join(name)).contains(&current))
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                });
                barrier.wait().await;
            })
            .await
            .unwrap_or_else(|_| panic!("{mode}: round {k} did not rendezvous"));
        } else {
            send_round.await;
            tokio::time::sleep(trace.spacing).await;
        }
    }
    timeout(Duration::from_secs(90), async {
        loop {
            let last = mention(trace.mentions - 1);
            if appended()
                .iter()
                .any(|n| contents_sync(&queue.join(n)).contains(&last))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every mention reaches the queue");
    if trace.drain {
        // Every queued record, backlog included, reaches the receiver.
        let last = 2 + appended().len();
        timeout(Duration::from_secs(180), async {
            while progress.load(std::sync::atomic::Ordering::Relaxed) < last {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the receiver starts every queued record");
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    let (started, reports, report_ms) = receiver.await.unwrap();
    child.kill().await.unwrap();
    for (name, text) in BACKLOG {
        assert_eq!(contents_sync(&queue.join(name)), text, "{name} changed");
    }
    let names = appended();
    let mut expected = 0;
    let (mut payload, mut handoff, mut turn) = (0, Vec::new(), Vec::new());
    let mut queued_at = Vec::new();
    for name in &names {
        let record = contents_sync(&queue.join(name));
        let stem = name.trim_end_matches(".airc");
        let at: u128 = contents_sync(&queue.join(format!("{stem}.at")))
            .trim()
            .parse()
            .unwrap();
        let number: usize = stem.parse().unwrap();
        queued_at.push((number, at));
        payload += record.len();
        let start = started.iter().find(|(n, _)| *n == number).map(|(_, t)| *t);
        for (k, &when) in sent.iter().enumerate() {
            let count = record.matches(&mention(k)).count();
            if count > 0 {
                assert_eq!((count, k), (1, expected), "{record}");
                expected += 1;
                handoff.push((at - when) / 1_000_000);
                if let Some(start) = start {
                    turn.push((start - when) / 1_000_000);
                }
            }
        }
    }
    assert_eq!(expected, trace.mentions, "every mention once, in order");
    if trace.drain {
        assert_eq!(turn.len(), trace.mentions, "one turn-start age per mention");
    }
    // Waiting records: queued (backlog included) but not yet started.
    let mut max_waiting = 0;
    for &(_, at) in &queued_at {
        let waiting = queued_at
            .iter()
            .filter(|&&(n, queued)| {
                queued <= at
                    && started
                        .iter()
                        .find(|(s, _)| *s == n)
                        .is_none_or(|(_, t)| *t > at)
            })
            .count()
            + BACKLOG
                .iter()
                .enumerate()
                .filter(|(i, _)| {
                    started
                        .iter()
                        .find(|(s, _)| *s == i + 1)
                        .is_none_or(|(_, t)| *t > at)
                })
                .count();
        max_waiting = max_waiting.max(waiting);
    }
    let invocations = contents_sync(&queue.join("next"))
        .trim()
        .parse::<usize>()
        .unwrap()
        - 3;
    let stats = |v: &[u128]| {
        (
            v.iter().sum::<u128>() / v.len().max(1) as u128,
            v.iter().copied().max().unwrap_or(0),
        )
    };
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
    Run {
        records: names.len(),
        invocations,
        payload,
        reports,
        report_ms,
        max_waiting,
        handoff_ms: stats(&handoff),
        turn_ms: trace.drain.then(|| stats(&turn)),
        turn_samples: turn.len(),
    }
}

fn contents_sync(path: &std::path::Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// One JSON line per run. Off and on runs of a trace share one test process
/// and box, concurrently; times are compressed and every party is a mock.
/// Report-call times are local CLI time only, never model or tool round trips.
fn measured(name: &str, mode: &str, trace: Trace, run: &Run) {
    let turn = match run.turn_ms {
        Some((mean, max)) => json!({"mean_ms": mean, "max_ms": max, "samples": run.turn_samples}),
        None => json!({"censored": true, "samples": run.turn_samples}),
    };
    println!(
        "MEASURE {}",
        json!({
            "trace": name, "mode": mode, "mentions": trace.mentions,
            "spacing_ms": trace.spacing.as_millis(), "chatter": trace.chatter,
            "work_ms": trace.work.as_millis(), "receiver_reports": trace.reports,
            "drained": trace.drain, "sink_invocations": run.invocations,
            "queue_records": run.records, "payload_bytes": run.payload,
            "local_report_calls": run.reports, "local_report_cli_ms_total": run.report_ms,
            "local_report_cli_ms_mean": run.report_ms / run.reports.max(1) as u128,
            "max_waiting_records": run.max_waiting,
            "handoff_age_ms_mean": run.handoff_ms.0, "handoff_age_ms_max": run.handoff_ms.1,
            "turn_start_age": turn,
        })
    );
}

/// A busy receiver that reports each batch as its turn starts: the same
/// trace makes fewer queue records with receipts, losing and reordering
/// nothing, and the earlier backlog and other producer's record stay as they were.
#[tokio::test]
async fn receipt_credit_reduces_records_queued_for_a_busy_receiver() {
    let trace = Trace {
        mentions: 8,
        spacing: Duration::from_millis(2300),
        chatter: 0,
        work: Duration::from_secs(4),
        reports: true,
        drain: false,
    };
    // Queue progress can stretch the same minimum spacing for both runs.
    let pace = Barrier::new(2);
    let (off, on) = tokio::join!(
        replay(trace, None, Some(&pace)),
        replay(trace, Some(30), Some(&pace))
    );
    measured("queue-paced-delayed-receiver", "off", trace, &off);
    measured("queue-paced-delayed-receiver", "receipt-30s", trace, &on);
    assert_eq!(off.invocations, off.records);
    assert_eq!(on.invocations, on.records);
    assert_eq!(off.reports, 0);
    assert!(
        on.reports >= on.records - 1,
        "{} of {}",
        on.reports,
        on.records
    );
    // Peak waiting also depends on when the receiver starts queued work.
    assert!(
        on.records < off.records && on.max_waiting <= off.max_waiting,
        "on {}/{} off {}/{}",
        on.records,
        on.max_waiting,
        off.records,
        off.max_waiting
    );
}

/// The full matrix for the published measurement: run explicitly with
/// `cargo test --test named_sessions receipt_measurement -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "measurement matrix; several minutes"]
async fn receipt_measurement_matrix() {
    let base = Trace {
        mentions: 8,
        spacing: Duration::from_millis(2300),
        chatter: 0,
        work: Duration::from_secs(4),
        reports: true,
        drain: true,
    };
    let traces = [
        (
            "prompt-receiver",
            Trace {
                work: Duration::from_millis(200),
                ..base
            },
            30,
        ),
        ("delayed-receiver", base, 30),
        (
            "absent-receipts",
            Trace {
                reports: false,
                ..base
            },
            8,
        ),
        (
            "pressure",
            Trace {
                mentions: 3,
                chatter: 200,
                reports: false,
                ..base
            },
            600,
        ),
    ];
    for (name, trace, timeout) in traces {
        let (off, on) = tokio::join!(
            replay(trace, None, None),
            replay(trace, Some(timeout), None)
        );
        measured(name, "off", trace, &off);
        measured(name, &format!("receipt-{timeout}s"), trace, &on);
    }
}

#[tokio::test]
async fn an_acceptance_that_cannot_be_saved_starts_no_hold() {
    let f = Fixture::new();
    if std::fs::metadata(f.dir.path()).unwrap().uid() == 0 {
        eprintln!("SKIP: root bypasses directory modes; run this permission test as non-root");
        return;
    }
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let dir = f.root.join("trial");
    let out = f.dir.path().join("batches");
    // The sink takes the batch, then the session directory becomes read-only
    // before the worker can save its acceptance and hold.
    let mut child = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "600",
            "--receipt-scope",
            SCOPE,
        ],
        &[
            "sh",
            "-c",
            "cat >> \"$0\"; chmod 500 \"$1\"",
            out.to_str().unwrap(),
            dir.to_str().unwrap(),
        ],
    );
    send(&mut human, "@alice one").await;
    let ended = timeout(Duration::from_secs(15), child.wait())
        .await
        .unwrap()
        .unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(!ended.success());
    let id = delivery_id(&contents(out.clone()).await);
    eventually(
        || async { text(&f.cli(&["status", "trial"]).await) },
        |s| s.contains("stopped;"),
    )
    .await;
    f.connect(&server).await;
    let status = f.ok(&["deliveries", "trial"]).await;
    assert!(
        status.contains(&format!("pending={id} ")) && !status.contains("delivery receipt:"),
        "{status}"
    );
    let early = run_notice(&f, &contents(out.clone()).await).await;
    assert!(
        text(&early).contains("transport acceptance is still pending"),
        "{}",
        text(&early)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

/// Connect `trial` with `--state-dir STORE` as given (possibly relative) from
/// `cwd`, then address the canonical store for everything else.
async fn connect_at(f: &mut Fixture, server: &RunningServer, store: &str, cwd: &std::path::Path) {
    let config = f.path(server);
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .args(["--state-dir", store, "connect", "trial", "--config"])
        .arg(&config)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    f.root = std::fs::canonicalize(cwd.join(store)).unwrap();
}

/// A receipt-enabled subscriber writing batches to `out`, once registered.
async fn receipt_subscriber(
    f: &Fixture,
    out: &std::path::Path,
    extra: &[&str],
) -> tokio::process::Child {
    let mut args = vec![
        "--wake",
        "mentions",
        "--receipt-timeout",
        "600",
        "--receipt-scope",
        SCOPE,
    ];
    args.extend(extra);
    let child = subscriber(
        f,
        &args,
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: subscribe"),
    )
    .await;
    child
}

#[tokio::test]
async fn printed_report_commands_reach_hostile_relative_stores_from_any_environment() {
    let mut f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    // A relative store name with spaces, an apostrophe and literal shell syntax.
    let store = "st o'r $(touch inj1) `touch inj2`";
    let base = f.dir.path().to_path_buf();
    connect_at(&mut f, &server, store, &base).await;
    assert!(f.root.is_absolute() && f.root.ends_with(store));
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    let _child = receipt_subscriber(&f, &out, &[]).await;
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    let id = delivery_id(&first);
    let command = notice_command(&first);
    assert_eq!(
        command,
        format!(
            "airc --state-dir '{}' deliveries trial --mark-received {id} --receipt-scope {SCOPE}",
            f.root.display().to_string().replace('\'', r"'\''")
        )
    );
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains(&format!("delivery receipt: hold={id} ")),
    )
    .await;
    // Another store or an unknown ID changes nothing; nothing is guessed.
    let elsewhere = f.dir.path().join("other-store");
    let wrong = run_printed(
        &command.replace(
            &format!("'{}'", f.root.display().to_string().replace('\'', r"'\''")),
            &elsewhere.display().to_string(),
        ),
        f.dir.path(),
    )
    .await;
    assert!(
        !wrong.status.success() && text(&wrong).contains("is stopped"),
        "{}",
        text(&wrong)
    );
    let unknown = run_printed(
        &command.replace(&id, "00000000-0000-4000-8000-000000000000"),
        f.dir.path(),
    )
    .await;
    assert!(
        text(&unknown).contains("no pending or retained"),
        "{}",
        text(&unknown)
    );
    assert!(
        f.ok(&["deliveries", "trial"])
            .await
            .contains(&format!("hold={id} "))
    );
    // The genuine command, from another HOME/XDG and directory, records the
    // exact ID and scope; no shell syntax in the path ever ran.
    let reported = run_notice(&f, &first).await;
    assert!(
        text(&reported).contains(&format!("received {id} at ")),
        "{}",
        text(&reported)
    );
    let ledger = f.ok(&["deliveries", "trial"]).await;
    assert!(
        ledger.contains(&format!("receipt {id} scope={SCOPE} "))
            && ledger.contains("released=received"),
        "{ledger}"
    );
    for dir in [
        f.dir.path().to_path_buf(),
        f.dir.path().join("elsewhere"),
        f.root.clone(),
    ] {
        for sentinel in ["inj1", "inj2"] {
            assert!(!dir.join(sentinel).exists(), "{}", dir.display());
        }
    }
    let mut elsewhere: Vec<_> = std::fs::read_dir(f.dir.path().join("elsewhere"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    elsewhere.sort();
    assert_eq!(elsewhere, ["home"]);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn printed_report_commands_keep_a_default_store_when_xdg_changes() {
    let mut f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    // The worker's store is the default under one XDG_STATE_HOME ...
    let xdg = f.dir.path().join("xdg");
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .args(["connect", "trial", "--config"])
        .arg(f.path(&server))
        .env("XDG_STATE_HOME", &xdg)
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    f.root = std::fs::canonicalize(xdg.join("airc")).unwrap();
    f.ok_in("read through default store", &["read", "trial"])
        .await;
    let out = f.dir.path().join("batches");
    let _child = receipt_subscriber(&f, &out, &[]).await;
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    assert!(
        notice_command(&first).starts_with(&format!(
            "airc --state-dir {} deliveries trial ",
            f.root.display()
        )),
        "{first}"
    );
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains("delivery receipt: hold="),
    )
    .await;
    // ... and the receiver runs with another one.
    let reported = run_notice(&f, &first).await;
    assert!(
        text(&reported).contains("its hold is released"),
        "{}",
        text(&reported)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn receipt_opt_in_is_refused_with_wrap_or_without_room_and_changes_nothing() {
    // The longest all-apostrophe store whose socket path stays below 100
    // bytes, under a short fixed base: its quoted notice cannot fit 1024 bytes.
    let short = tempfile::Builder::new()
        .prefix("r")
        .rand_bytes(4)
        .tempdir_in("/tmp")
        .unwrap();
    let store = "'".repeat(99 - short.path().as_os_str().len() - 1 - "/trial/client.sock".len());
    let mut f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    connect_at(&mut f, &server, &store, short.path()).await;
    assert_eq!(f.root.join("trial/client.sock").as_os_str().len(), 99);
    let before = f.ok(&["deliveries", "trial"]).await;
    assert!(before.starts_with("delivery: unused\n"), "{before}");
    let base = [
        "subscribe",
        "trial",
        "--receipt-timeout",
        "60",
        "--receipt-scope",
        SCOPE,
    ];
    for (extra, expected) in [
        (vec!["--wrap", "480"], "cannot be combined with --wrap"),
        (vec!["--max-bytes", "1024"], "raise --max-bytes"),
    ] {
        let mut argv = base.to_vec();
        argv.extend(&extra);
        argv.extend(["--", "-"]);
        let refused = f.cli(&argv).await;
        assert!(
            !refused.status.success() && text(&refused).contains(expected),
            "{extra:?}: {}",
            text(&refused)
        );
        assert_eq!(f.ok(&["deliveries", "trial"]).await, before);
    }
    // The worker refuses the same registrations itself, before any change.
    for settings in [
        json!({"wake": "mentions", "max_bytes": 8192, "min_interval": 0, "wrap": 480,
            "receipt": {"timeout": 60, "scope": SCOPE}}),
        json!({"wake": "mentions", "max_bytes": 1024, "min_interval": 0,
            "receipt": {"timeout": 60, "scope": SCOPE}}),
    ] {
        let refused = raw_ipc(
            &f,
            json!({"op": "consume", "kind": "subscribe", "settings": settings}),
        )
        .await;
        assert_eq!(refused["ok"], false, "{refused}");
        assert_eq!(f.ok(&["deliveries", "trial"]).await, before);
    }
    // Default-off wrapping is unchanged, and a large enough bound fits.
    let out = f.dir.path().join("batches");
    let mut plain = subscriber(&f, &["--wrap", "480"], &["sh", "-c", "cat >/dev/null"]);
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("wrap=480 min-interval=0\n"),
    )
    .await;
    plain.kill().await.unwrap();
    eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    let _child = receipt_subscriber(&f, &out, &["--max-bytes", "2048"]).await;
    send(&mut human, "@alice one").await;
    let first = eventually(|| contents(out.clone()), |s| s.contains("@alice one")).await;
    assert!(first.len() <= 2048);
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains("delivery receipt: hold="),
    )
    .await;
    let reported = run_notice(&f, &first).await;
    assert!(
        text(&reported).contains("its hold is released"),
        "{}",
        text(&reported)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn reports_need_a_connection_other_than_the_consumers() {
    let f = Fixture::new();
    let server = f.start().await;
    f.connect(&server).await;
    let stream = UnixStream::connect(f.root.join("trial/client.sock"))
        .await
        .unwrap();
    let mut stream = BufReader::new(stream);
    let mut exchange = async |operation: serde_json::Value| {
        stream
            .get_mut()
            .write_all(format!("{}\n", json!({"version": 2, "operation": operation})).as_bytes())
            .await
            .unwrap();
        let line = timeout(Duration::from_secs(15), read_line(&mut stream, 1 << 20))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&line).unwrap()
    };
    let registered = exchange(json!({"op": "consume", "kind": "subscribe", "settings": {
        "wake": "mentions", "max_bytes": 8192, "min_interval": 0,
        "receipt": {"timeout": 60, "scope": SCOPE}}}))
    .await;
    assert_eq!(registered["ok"], true, "{registered}");
    let id = "00000000-0000-4000-8000-000000000000";
    let own = exchange(json!({"op": "mark_received", "id": id, "scope": SCOPE})).await;
    assert!(
        own["text"]
            .as_str()
            .unwrap()
            .contains("a consumer connection only delivers and accepts"),
        "{own}"
    );
    let separate = raw_ipc(&f, json!({"op": "mark_received", "id": id, "scope": SCOPE})).await;
    assert!(
        separate["text"]
            .as_str()
            .unwrap()
            .contains("no pending or retained"),
        "{separate}"
    );
    drop(stream);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_pending_receipt_batch_is_never_retried_wrapped() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    // A receipt-enabled sink fails, leaving its batch pending and uncertain.
    let failing = subscriber(
        &f,
        &[
            "--wake",
            "mentions",
            "--receipt-timeout",
            "600",
            "--receipt-scope",
            SCOPE,
        ],
        &["sh", "-c", "cat >> \"$0\"; exit 7", out.to_str().unwrap()],
    );
    send(&mut human, "@alice one").await;
    let ended = timeout(Duration::from_secs(15), failing.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(!ended.status.success());
    let first = contents(out.clone()).await;
    let pending = delivery_id(&first);
    let before = f.ok(&["deliveries", "trial"]).await;
    assert!(before.contains(&format!("pending={pending} ")), "{before}");
    let shown = f.ok(&["deliveries", "trial", "--show", &pending]).await;
    // A wrapped retry without receipt options of its own is refused by the
    // worker before registering; nothing reaches a sink or changes.
    let refused = timeout(
        Duration::from_secs(15),
        subscriber(
            &f,
            &["--retry-pending", &pending, "--wrap", "64"],
            &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
        )
        .wait_with_output(),
    )
    .await
    .expect("a wrapped retry of a receipt batch is refused, not served")
    .unwrap();
    assert!(
        !refused.status.success()
            && text(&refused).contains(&format!(
                "pending delivery {pending} requests a receipt; retry it without --wrap"
            )),
        "{}",
        text(&refused)
    );
    assert_eq!(contents(out.clone()).await, first, "no sink call");
    assert_eq!(f.ok(&["deliveries", "trial"]).await, before);
    assert_eq!(
        f.ok(&["deliveries", "trial", "--show", &pending]).await,
        shown
    );
    // An unwrapped retry delivers the saved command, which reports the
    // original ID and scope to the original store.
    let _retry = subscriber(
        &f,
        &["--retry-pending", &pending],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    let all = eventually(|| contents(out.clone()), |s| batches(s).len() == 2).await;
    let retried = batches(&all)[1];
    assert!(
        retried.starts_with(&format!("[airc id={pending} session=trial retry]\n")),
        "{retried}"
    );
    assert_eq!(notice_command(retried), notice_command(&first));
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains(&format!("delivery receipt: hold={pending} scope={SCOPE} ")),
    )
    .await;
    let reported = run_notice(&f, retried).await;
    assert!(
        text(&reported).contains(&format!("received {pending} at "))
            && text(&reported).contains("hold is released"),
        "{}",
        text(&reported)
    );
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_pending_batch_without_a_receipt_still_retries_wrapped() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let out = f.dir.path().join("batches");
    let failing = subscriber(
        &f,
        &["--wake", "mentions"],
        &["sh", "-c", "cat >> \"$0\"; exit 7", out.to_str().unwrap()],
    );
    send(&mut human, &format!("@alice {}", "x".repeat(150))).await;
    timeout(Duration::from_secs(15), failing.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let pending = delivery_id(&contents(out.clone()).await);
    let _retry = subscriber(
        &f,
        &["--retry-pending", &pending, "--wrap", "64"],
        &["sh", "-c", "cat >> \"$0\"", out.to_str().unwrap()],
    );
    let all = eventually(|| contents(out.clone()), |s| batches(s).len() == 2).await;
    let retried = batches(&all)[1];
    assert!(retried.starts_with(&format!("[airc id={pending} session=trial retry]\n")));
    assert!(
        retried.lines().skip(1).all(|line| line.len() <= 64),
        "{retried}"
    );
    assert!(retried.contains("\n| "), "{retried}");
    eventually(
        || f.ok(&["deliveries", "trial"]),
        |s| s.contains("pending=none") && s.contains(&format!("last={pending} accepted=")),
    )
    .await;
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

/// `--sink-timeout 0`: the adapter may hold one batch with no deadline while
/// later mentions accumulate for the next batch, and stopping the subscriber
/// kills the adapter's process group. Bounded sinks keep their deadline and
/// their cleanup, which leaves the adapter's own children alone.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn unbounded_sink_holds_its_batch_and_its_group_stops_with_the_subscriber() {
    use rustix::process::{Pid, Signal, kill_process};
    fn running(pid: i32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            let state = stat.rsplit_once(") ").map(|(_, rest)| rest.as_bytes()[0]);
            !matches!(state, Some(b'Z' | b'X'))
        })
    }
    let terminate = |pid: u32| {
        kill_process(Pid::from_raw(pid as i32).unwrap(), Signal::TERM).unwrap();
    };
    let f = Fixture::new();
    let server = f.start().await;
    let mut human = client::connect(&f.client(&server, "human")).await.unwrap();
    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    let registered = |pid: u32| {
        let f = &f;
        async move {
            eventually(
                || f.ok(&["status", "trial"]),
                |s| s.contains(&format!("delivery consumer: subscribe pid={pid} ")),
            )
            .await
        }
    };
    let pending = |status: &str| {
        status
            .split_once(" pending=")
            .and_then(|(_, rest)| rest.split(' ').next())
            .unwrap()
            .to_string()
    };
    // A bounded sink is still killed at its deadline.
    let bounded = subscriber(
        &f,
        &["--wake", "mentions", "--sink-timeout", "1"],
        &["sh", "-c", "cat > /dev/null; exec sleep 30"],
    );
    registered(bounded.id().unwrap()).await;
    send(&mut human, "@alice bounded").await;
    let ended = timeout(Duration::from_secs(15), bounded.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        text(&ended).contains("adapter exceeded 1 s and was killed"),
        "{}",
        text(&ended)
    );
    let status = f.ok(&["status", "trial"]).await;
    f.ok(&["deliveries", "trial", "--drop", &pending(&status)])
        .await;
    // Holds each batch until "$0.go" appears; records "adapter background-child".
    let script = "cat >> \"$0\"; sleep 300 < /dev/null > /dev/null 2>&1 & echo \"$$ $!\" >> \"$0.pids\"; \
        while [ ! -e \"$0.go\" ]; do sleep 0.05; done; rm \"$0.go\"; kill $!";
    let out = f.dir.path().join("held");
    let gate = out.with_extension("go");
    let pids = |path: &PathBuf| {
        let pids = std::fs::read_to_string(path.with_extension("pids")).unwrap();
        let last = pids.lines().last().unwrap().to_string();
        let (adapter, child) = last.split_once(' ').unwrap();
        (
            adapter.parse::<i32>().unwrap(),
            child.parse::<i32>().unwrap(),
        )
    };
    let held = subscriber(
        &f,
        &["--wake", "mentions", "--sink-timeout", "0"],
        &["sh", "-c", script, out.to_str().unwrap()],
    );
    let pid = held.id().unwrap();
    registered(pid).await;
    send(&mut human, "@alice lead").await;
    eventually(|| contents(out.clone()), |s| s.contains("@alice lead")).await;
    for n in 1..=3 {
        send(&mut human, &format!("@alice burst {n}")).await;
    }
    // Past the bounded sink's deadline, the same consumer still holds the lead.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let status = f.ok(&["status", "trial"]).await;
    let lead = delivery_id(&contents(out.clone()).await);
    assert!(
        status.contains(&format!("delivery consumer: subscribe pid={pid} "))
            && pending(&status) == lead,
        "{status}"
    );
    std::fs::write(&gate, "").unwrap();
    // The lead stays alone; the next batch carries the accumulated burst in order.
    let both = eventually(
        || contents(out.clone()),
        |s| batches(s).len() == 2 && s.contains("@alice burst 3"),
    )
    .await;
    let held_batches = batches(&both);
    assert!(!held_batches[0].contains("burst"), "{both}");
    let second = held_batches[1];
    let at = |n: u32| second.find(&format!("@alice burst {n}")).unwrap();
    assert!(at(1) < at(2) && at(2) < at(3), "{second}");
    let second_id = delivery_id(second);
    eventually(
        || async { std::fs::read_to_string(out.with_extension("pids")).unwrap_or_default() },
        |s| s.lines().count() == 2,
    )
    .await;
    let (adapter, child) = pids(&out);
    assert!(running(adapter) && running(child));
    // Stopping the subscriber kills the whole group and keeps the exact batch.
    terminate(pid);
    let stopped = timeout(Duration::from_secs(15), held.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        text(&stopped).contains("stopped by signal"),
        "{}",
        text(&stopped)
    );
    eventually(
        || async { format!("{} {}", running(adapter), running(child)) },
        |s| s == "false false",
    )
    .await;
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |s| s.contains("delivery consumer: none"),
    )
    .await;
    assert_eq!(pending(&status), second_id);
    // `--show` always restates the batch's settings after the header.
    let notice = "! delivery settings: account=alice nick=alice wake=mentions max-bytes=8192 wrap=off min-interval=0\n";
    assert_eq!(
        f.ok(&["deliveries", "trial", "--show", &second_id]).await,
        second.replacen("]\n", &format!("]\n{notice}"), 1)
    );
    // The default bounded sink keeps today's cleanup: only the adapter dies.
    f.ok(&["deliveries", "trial", "--drop", &second_id]).await;
    let out = f.dir.path().join("bounded");
    let default = subscriber(
        &f,
        &["--wake", "mentions"],
        &["sh", "-c", script, out.to_str().unwrap()],
    );
    let pid = default.id().unwrap();
    registered(pid).await;
    send(&mut human, "@alice default").await;
    eventually(
        || async { std::fs::read_to_string(out.with_extension("pids")).unwrap_or_default() },
        |s| s.lines().count() == 1,
    )
    .await;
    let (adapter, child) = pids(&out);
    terminate(pid);
    timeout(Duration::from_secs(15), default.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    eventually(|| async { running(adapter).to_string() }, |s| s == "false").await;
    assert!(
        running(child),
        "a bounded adapter's own child is left alone"
    );
    kill_process(Pid::from_raw(child).unwrap(), Signal::KILL).unwrap();
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_listener_presence_tracks_wait_and_consumer() {
    async fn report(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> Message {
        timeout(Duration::from_secs(15), async {
            loop {
                let line = read_line(reader, 4608).await.unwrap().unwrap();
                let message = Message::parse(&line).unwrap();
                if message.command == "LISTENER" {
                    return message;
                }
            }
        })
        .await
        .expect("listener notification")
    }

    let f = Fixture::new();
    let server = f.start().await;
    let (reader, mut peer) = tokio::net::TcpStream::connect(server.address.unwrap())
        .await
        .unwrap()
        .into_split();
    let mut reader = BufReader::new(reader);
    peer.write_all(format!(
        "CAP LS 302\r\nCAP REQ :airc.dev/listener\r\nPASS human:{TOKEN}\r\nNICK human\r\nUSER human 0 * :observer\r\nCAP END\r\nJOIN #work\r\n"
    ).as_bytes()).await.unwrap();
    loop {
        let line = read_line(&mut reader, 4608).await.unwrap().unwrap();
        if Message::parse(&line).unwrap().command == "366" {
            break;
        }
    }

    f.connect(&server).await;
    f.ok(&["read", "trial"]).await;
    peer.write_all(b"LISTENER on\r\n").await.unwrap();
    let (wake, ()) = tokio::join!(
        f.ok(&["wait", "trial", "--timeout", "12", "--wake", "messages"]),
        async {
            assert_eq!(report(&mut reader).await.params, ["on"]);
            peer.write_all(b"PRIVMSG #work :@alice wake the waiter\r\n")
                .await
                .unwrap();
        }
    );
    assert!(wake.contains("Unread events"), "{wake}");
    assert_eq!(report(&mut reader).await.params, ["off"]);
    let read = f.ok(&["read", "trial"]).await;
    assert!(
        read.contains("wake the waiter") && !read.contains("LISTENER"),
        "{read}"
    );

    let mut subscriber = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--state-dir")
        .arg(&f.root)
        .args(["subscribe", "trial", "--", "true"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    assert_eq!(report(&mut reader).await.params, ["on"]);
    subscriber.kill().await.unwrap();
    assert_eq!(report(&mut reader).await.params, ["off"]);
    f.ok(&["disconnect", "trial"]).await;
    server.shutdown().await.unwrap();
}

#[cfg(test)]
mod harness_regressions {
    use super::*;
    use std::{
        os::unix::process::ExitStatusExt,
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering},
        },
    };

    fn panic_text(error: tokio::task::JoinError) -> String {
        *error.into_panic().downcast::<String>().unwrap()
    }

    #[tokio::test]
    async fn deadline_names_phase_and_budget_and_runs_once() {
        let calls = Arc::new(AtomicU32::new(0));
        let attempts = Arc::clone(&calls);
        let phase = Phase::new(
            "cli",
            "send",
            "controlled pending",
            Duration::from_millis(1),
        );
        let failure = tokio::spawn(phase.run(async move {
            attempts.fetch_add(1, Ordering::Relaxed);
            std::future::pending::<()>().await;
        }))
        .await
        .unwrap_err();
        let diagnostic = panic_text(failure);
        assert!(diagnostic.contains("cli send [controlled pending]"));
        assert!(diagnostic.contains("tests/named_sessions.rs:"));
        assert!(diagnostic.contains("budget=1ms elapsed="));
        assert!(diagnostic.ends_with("timed out"));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn try_run_drops_the_work_before_it_returns() {
        struct Mark(Arc<AtomicU32>);
        impl Drop for Mark {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let drops = Arc::new(AtomicU32::new(0));
        let mark = Mark(Arc::clone(&drops));
        let limit = Duration::from_millis(1);
        let elapsed = Phase::new("cli", "send", "dropped work", limit)
            .try_run(async move {
                let _mark = mark;
                std::future::pending::<()>().await;
            })
            .await
            .unwrap_err();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(elapsed >= limit);
    }

    #[tokio::test]
    async fn a_call_at_its_limit_names_what_its_session_says() {
        let f = Arc::new(Fixture::new());
        let server = f.start().await;
        f.connect(&server).await;
        f.ok(&["read", "trial"]).await;
        let caller = Arc::clone(&f);
        let phase = Phase::new("cli", "wait", "short limit", Duration::from_millis(300));
        let failure = tokio::spawn(async move {
            caller
                .run_cli(phase, &["wait", "trial", "--timeout", "8"])
                .await
        })
        .await
        .unwrap_err();
        let diagnostic = panic_text(failure);
        let (call, answer) = diagnostic
            .split_once(" timed out; after the time limit: session status ")
            .unwrap_or_else(|| panic!("{diagnostic}"));
        assert!(call.starts_with("cli wait [short limit] at tests/named_sessions.rs:"));
        assert!(
            answer.starts_with("\"connected;\", answered in "),
            "{answer}"
        );
        f.ok(&["disconnect", "trial"]).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cli_failure_redacts_content_and_stops_a_probe_on_nonzero_exit() {
        const PRIVATE: &str = "sentinel-private";
        const NOT_RETRIED: &str =
            "request was not retried; use read --again to recover a previous read";
        const OWNER_LOCK_CONTEXT: &str =
            "disconnect requested but worker has not exited; inspect status";
        // Check the production renderers before constructing representative output.
        let session_source = include_str!("../src/agent_session/mod.rs");
        assert!(session_source.contains(r#"text: format!("! {}\n", safe(&text.into()))"#));
        let (_, call_source) = session_source.split_once("pub async fn call(").unwrap();
        let (call_source, _) = call_source.split_once("pub async fn wait(").unwrap();
        assert!(call_source.contains("Err(e) => e.to_string(),"));
        assert!(call_source.contains(
            r#"Ok(Response::error(format!(
                "{detail}; {}","#
        ));
        assert!(call_source.contains(&format!("\"{NOT_RETRIED}\".into()")));
        assert!(call_source.contains(&format!(".context(\"{OWNER_LOCK_CONTEXT}\")?")));
        assert!(session_source.contains(r#"state.status = format!("stopped: {e:#};"#));
        let state_source = include_str!("../src/agent_session/state.rs");
        assert!(state_source.contains(&format!("\"{NO_RECORDED_SHUTDOWN};")));
        assert!(state_source.contains(r#""{}; {}({}); epoch={}; unread={}\n{}\n","#));
        assert!(state_source.contains(r#"if running { "connected" } else { "stopped" },"#));
        for starting in &LATE_STATUS_PREFIXES[2..] {
            assert!(call_source.contains(&format!("\"{starting}")));
        }
        let cli_source = include_str!("../src/bin/airc.rs");
        assert!(cli_source.contains(r#"print!("{}", response.text);"#));
        assert!(cli_source.contains(r#"println!("! {e:#}");"#));
        let elapsed = timeout(Duration::ZERO, std::future::pending::<()>())
            .await
            .unwrap_err();
        let ipc_stdout = format!("! {elapsed}; {NOT_RETRIED}\n");
        let owner_lock_error = anyhow::Error::new(elapsed).context(OWNER_LOCK_CONTEXT);
        let owner_lock_stdout = format!("! {owner_lock_error:#}\n");
        let args = ["disconnect", PRIVATE, "/path/to/sentinel-private"];
        let phase = Phase::new("ok", cli_verb(&args), "owner lock check", CLI_BUDGET);
        let mut output = Output {
            status: std::process::ExitStatus::from_raw(1 << 8),
            stdout: format!("! {PRIVATE}\n{ipc_stdout}{owner_lock_stdout}").into_bytes(),
            stderr: PRIVATE.as_bytes().to_vec(),
        };
        let ordinary = cli_failure(&output, phase, Duration::ZERO);
        assert!(ordinary.contains("unexpected nonzero response"));
        assert!(ordinary.ends_with("stdout prefix: <redacted>"));
        assert!(!ordinary.contains(PRIVATE));
        assert_eq!(cli_verb(&[PRIVATE]), "unknown");

        output.stdout = format!("! not sent: /path/to/{PRIVATE}\n{ipc_stdout}").into_bytes();
        let refused = cli_failure(&output, phase, Duration::ZERO);
        assert!(refused.ends_with("stdout prefix: ! not sent:"));
        assert!(!refused.contains(PRIVATE));
        assert!(!refused.contains("/path/to/"));

        let took = Duration::from_millis(12);
        let mut answered = output.clone();
        let late = late_status(Ok((Ok(answered.clone()), took)));
        assert!(late.ends_with("stdout prefix ! not sent:, in 12ms"));
        assert!(!late.contains(PRIVATE));
        answered.status = std::process::ExitStatus::from_raw(0);
        for prefix in LATE_STATUS_PREFIXES {
            answered.stdout = format!("{prefix} {PRIVATE}\n").into_bytes();
            assert_eq!(
                late_status(Ok((Ok(answered.clone()), took))),
                format!("after the time limit: session status {prefix:?}, answered in 12ms")
            );
        }

        output.stderr.clear();
        output.stdout = ipc_stdout.as_bytes().to_vec();
        let ipc = cli_failure(&output, phase, Duration::from_secs(5));
        assert!(ipc.contains("IPC exchange timed out"));
        assert!(!ipc.contains(ipc_stdout.trim_end()));
        assert!(!ipc.contains(PRIVATE));

        output.stdout = owner_lock_stdout.as_bytes().to_vec();
        let lock = cli_failure(&output, phase, Duration::from_secs(3));
        assert!(lock.contains("post-reply owner lock timed out (3s)"));
        assert!(!lock.contains(owner_lock_stdout.trim_end()));
        assert!(!lock.contains(PRIVATE));
        let read = Phase::new("ok", "read", "checkpoint read", CLI_BUDGET);
        assert!(cli_failure(&output, read, Duration::ZERO).contains("unexpected nonzero response"));

        let calls = Arc::new(AtomicU32::new(0));
        let attempts = Arc::clone(&calls);
        let failure = tokio::spawn(eventually(
            move || {
                let attempts = Arc::clone(&attempts);
                async move {
                    attempts.fetch_add(1, Ordering::Relaxed);
                    let output = Output {
                        status: std::process::ExitStatus::from_raw(1 << 8),
                        stdout: PRIVATE.as_bytes().to_vec(),
                        stderr: PRIVATE.as_bytes().to_vec(),
                    };
                    require_cli_success(output, phase, Duration::ZERO)
                }
            },
            |_| false,
        ))
        .await
        .unwrap_err();
        assert!(panic_text(failure).contains("unexpected nonzero response"));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn stopping_probe_asks_again_after_the_listener_goes_away() {
        let f = Fixture::new();
        let server = f.start().await;
        f.connect(&server).await;
        f.ok(&["disconnect", "trial"]).await;
        let socket = f.root.join("trial/client.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::io::unix::AsyncFd::new(listener).unwrap();
        // The probe connects and is never accepted, as after a worker's loop.
        let close = async move {
            let _ = listener.readable().await.unwrap();
            drop(listener);
        };
        let (view, ()) = tokio::join!(probe_stopping(&f, "never accepted"), close);
        assert_eq!(view, "");
        std::fs::remove_file(socket).unwrap();
        let view = probe_stopping(&f, "stopped").await;
        assert!(view.starts_with("stopped;"), "{view}");
        server.shutdown().await.unwrap();
    }

    #[test]
    fn stopping_view_passes_over_a_reset_and_demands_an_orderly_end() {
        const TAIL: &str = "; request was not retried; use read --again to recover a previous read";
        let judge = |code: i32, stdout: &[u8]| {
            let output = Output {
                status: std::process::ExitStatus::from_raw(code << 8),
                stdout: stdout.to_vec(),
                stderr: Vec::new(),
            };
            let phase = Phase::new("ok", "status", "made-up output", CLI_BUDGET);
            std::panic::catch_unwind(|| stopping_view(output, phase, Duration::ZERO))
                .map_err(|panic| *panic.downcast::<String>().unwrap())
        };
        let reset = std::io::Error::from(rustix::io::Errno::CONNRESET);
        let broken = std::io::Error::from(rustix::io::Errno::PIPE);
        for again in [
            format!("! {reset}\n"),
            format!("! {reset}{TAIL}\n"),
            format!("! {broken}{TAIL}\n"),
        ] {
            assert_eq!(judge(1, again.as_bytes()).unwrap(), "", "{again}");
        }

        for (code, stdout) in [
            (1, format!("! deadline has elapsed{TAIL}\n")),
            (1, format!("! session closed before replying{TAIL}\n")),
            (5, format!("! {reset}{TAIL}\n")),
        ] {
            let failure = judge(code, stdout.as_bytes()).unwrap_err();
            assert!(failure.contains("ok status [made-up output]"), "{failure}");
        }
        let failure = judge(0, b"stopped;\xff\n").unwrap_err();
        assert!(failure.contains("returned invalid UTF-8"), "{failure}");
        for how in [
            "stopped: disk full; pending sends may be uncertain".to_string(),
            format!("{NO_RECORDED_SHUTDOWN}; inspect pending send receipts before retrying."),
        ] {
            let view = format!("stopped; alice(alice); epoch=1; unread=0\n{how}\n");
            let failure = judge(0, view.as_bytes()).unwrap_err();
            assert!(
                failure.ends_with("worker did not end in order"),
                "{failure}"
            );
        }

        for view in [
            "stopped; alice(alice); epoch=1; unread=0\nIRC disconnected; reconnect explicitly\n",
            "connected; alice(alice); epoch=1; unread=0\nconnected to test.airc\n",
        ] {
            assert_eq!(judge(0, view.as_bytes()).unwrap(), view);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn until_stopped_gives_up_after_fifty_probes() {
        let calls = Arc::new(AtomicU32::new(0));
        let attempts = Arc::clone(&calls);
        let failure = tokio::spawn(until_stopped(move || {
            attempts.fetch_add(1, Ordering::Relaxed);
            std::future::ready(String::new())
        }))
        .await
        .unwrap_err();
        assert!(panic_text(failure).starts_with("no stopped worker seen in 50 probes at tests/"));
        assert_eq!(calls.load(Ordering::Relaxed), 50);
    }

    #[test]
    fn recovery_checkpoint_requires_live_status_and_exact_anchor_line() {
        let checkpoint = "history #work after=msgid=12345678";
        for status in [
            "connected; alice(alice)",
            "connected; alice(alice)\nhistory #work after=msgid=stale",
            "connected; alice(alice)\nhistory #work after=msgid=123456789",
            "connected; alice(alice)\n! history #work after=msgid=12345678",
            "stopped; alice(alice)\nhistory #work after=msgid=12345678",
            "! reading saved state\nconnected; alice(alice)\nhistory #work after=msgid=12345678",
        ] {
            assert!(!has_live_checkpoint(status, checkpoint));
        }
        assert!(has_live_checkpoint(
            "connected; alice(alice)\nhistory #work after=msgid=12345678\nwaiter: none",
            checkpoint
        ));
    }
}

#[tokio::test]
async fn renewal_distinguishes_matching_refusal_text_and_accepts_one_raw_batch() {
    async fn request(socket: &mut BufReader<UnixStream>, expected: &str) -> serde_json::Value {
        let wire = read_line(socket, 16384).await.unwrap().unwrap();
        let request: serde_json::Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(request["version"], 2);
        let operation = &request["operation"];
        assert_eq!(operation["op"], expected);
        operation.clone()
    }

    async fn respond(socket: &mut BufReader<UnixStream>, response: serde_json::Value) {
        socket
            .get_mut()
            .write_all(format!("{response}\n").as_bytes())
            .await
            .unwrap();
    }

    const ID: &str = "00000000-0000-4000-8000-000000000001";
    const IDLE: &str = "! wait timed out; no events consumed\n";
    let batch = format!("[airc id={ID} session=trial]\nraw batch\n");
    for (delivery, accept) in [(false, false), (true, false), (true, true)] {
        let fixture = Fixture::new();
        let session = fixture.root.join("trial");
        for directory in [&fixture.root, &session] {
            std::fs::create_dir(directory).unwrap();
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let listener = tokio::net::UnixListener::bind(session.join("client.sock")).unwrap();
        let permit_accept = tokio::sync::Notify::new();
        let accepted = tokio::sync::Notify::new();
        let worker = async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let op = if delivery {
                let registration = request(&mut socket, "consume").await;
                assert_eq!(registration["kind"], "wait");
                respond(&mut socket, json!({"version": 2, "ok": true, "text": ""})).await;
                "deliver"
            } else {
                "wait"
            };
            assert!(request(&mut socket, op).await["wait"].as_u64().unwrap() > 0);
            respond(
                &mut socket,
                json!({"version": 2, "ok": true, "ready": false, "text": ""}),
            )
            .await;
            if !delivery {
                assert!(read_line(&mut socket, 16384).await.unwrap().is_none());
                let (next, _) = listener.accept().await.unwrap();
                socket = BufReader::new(next);
            }
            assert!(request(&mut socket, op).await["wait"].as_u64().unwrap() > 0);
            if accept {
                respond(
                    &mut socket,
                    json!({
                        "version": 2, "ok": true, "ready": true, "delivery": ID, "text": batch,
                    }),
                )
                .await;
                assert_eq!(request(&mut socket, "accept").await["id"], ID);
                accepted.notify_one();
                permit_accept.notified().await;
                respond(&mut socket, json!({"version": 2, "ok": true, "text": ""})).await;
            } else {
                respond(
                    &mut socket,
                    json!({"version": 2, "ok": false, "text": IDLE}),
                )
                .await;
            }
            // No third wait, extra Accept or replay is sent on the held socket.
            assert!(read_line(&mut socket, 16384).await.unwrap().is_none());
        };
        let cli = async {
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"));
            command
                .arg("--state-dir")
                .arg(&fixture.root)
                .args(["wait", "trial", "--timeout", "8"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .kill_on_drop(true);
            if delivery {
                command.arg("--deliver");
            }
            let mut child = command.spawn().unwrap();
            let mut stdout = BufReader::new(child.stdout.take().unwrap());
            if accept {
                let header = read_line(&mut stdout, 16384).await.unwrap().unwrap();
                let body = read_line(&mut stdout, 16384).await.unwrap().unwrap();
                assert_eq!(format!("{header}{body}"), batch);
                accepted.notified().await;
                permit_accept.notify_one();
            } else {
                assert_eq!(
                    read_line(&mut stdout, 16384).await.unwrap().as_deref(),
                    Some(IDLE)
                );
            }
            assert!(read_line(&mut stdout, 16384).await.unwrap().is_none());
            assert_eq!(
                child.wait().await.unwrap().code(),
                Some(if accept { 0 } else { 1 })
            );
        };
        timeout(CLI_BUDGET, async { tokio::join!(worker, cli) })
            .await
            .unwrap();
        // Plain wait would use a third connection if it retried the refusal.
        assert!(timeout(Duration::ZERO, listener.accept()).await.is_err());
    }
}

#[path = "named_sessions/retained_seed.rs"]
mod retained_seed;

#[path = "named_sessions/invite_join.rs"]
mod invite_join;

#[tokio::test]
async fn fake_queue_records_epoch_nanoseconds_before_publishing() {
    let queue = tempfile::tempdir().unwrap();
    std::fs::write(queue.path().join("next"), "3").unwrap();
    let script = queue.path().join("codex");
    std::fs::write(&script, FAKE_QUEUE).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let payload = "dummy payload";
    let before = ns(std::time::SystemTime::now());
    let output = timeout(
        CLI_BUDGET,
        tokio::process::Command::new(script)
            .args(["queue", "--thread", "example", "--message", payload])
            .env("QUEUE", queue.path())
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    let after = ns(std::time::SystemTime::now());
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(
        output.stdout.as_slice(),
        b"Queued message 3 for thread example.\n"
    );
    assert_eq!(contents_sync(&queue.path().join("next")).trim_end(), "4");
    assert_eq!(contents_sync(&queue.path().join("000003.airc")), payload);
    let at = contents_sync(&queue.path().join("000003.at"));
    let at = at.trim_end();
    assert!(!at.is_empty() && at.bytes().all(|byte| byte.is_ascii_digit()));
    let at: u128 = at.parse().unwrap();
    assert!(
        (before..=after).contains(&at),
        "{at} outside {before}..={after}"
    );
}
