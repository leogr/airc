use airc::{
    client::{self, ClientConfig},
    config::{Account, Artifacts, Channel, Config, Limits, token_hash, write_private},
    protocol::{Message, read_line},
    server::{self, RunningServer},
};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

// Only forwards to this test's two listeners. No Internet access or credentials
// in diagnostic output. Drop cancels the listener and every tunnel it owns.
struct Proxy(tokio::task::JoinHandle<()>);
impl Drop for Proxy {
    fn drop(&mut self) {
        self.0.abort();
    }
}
async fn proxy(server: &RunningServer) -> (String, Proxy) {
    proxy_ports(server.address.unwrap(), server.artifact_address.unwrap()).await
}

async fn proxy_ports(irc: std::net::SocketAddr, http: std::net::SocketAddr) -> (String, Proxy) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut tunnels = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (mut incoming, _) = accepted.unwrap();
                    tunnels.spawn(async move {
                        let mut header = Vec::new();
                        while !header.ends_with(b"\r\n\r\n") {
                            header.push(incoming.read_u8().await.unwrap());
                            assert!(header.len() < 8192);
                        }
                        let text = std::str::from_utf8(&header).unwrap();
                        let mut lines = text.splitn(2, "\r\n");
                        let request: Vec<_> = lines.next().unwrap().split_whitespace().collect();
                        let is_connect = request[0] == "CONNECT";
                        let url = reqwest::Url::parse(&if is_connect {
                            format!("http://{}", request[1])
                        } else {
                            request[1].to_owned()
                        }).unwrap();
                        let destination = if is_connect && url.port() == Some(irc.port()) { irc } else { http };
                        assert_eq!(url.port(), Some(destination.port()));
                        let mut outgoing = TcpStream::connect(destination).await.unwrap();
                        if is_connect {
                            incoming.write_all(b"HTTP/1.1 200 Connected\r\n\r\n").await.unwrap();
                        } else {
                            let path = url.path();
                            let rewritten = format!("{} {} HTTP/1.1\r\n{}", request[0], path, lines.next().unwrap());
                            outgoing.write_all(rewritten.as_bytes()).await.unwrap();
                        }
                        let _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing).await;
                    });
                }
                Some(result) = tunnels.join_next(), if !tunnels.is_empty() => { result.unwrap(); }
            }
        }
    });
    (url, Proxy(task))
}

struct Fixture {
    dir: tempfile::TempDir,
    config: Config,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: None,
            database: dir.path().join("state.db"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            limits: Limits {
                history_per_channel: 4,
                ..Limits::default()
            },
            accounts: ["human", "alice", "bob", "outsider"]
                .map(|name| Account {
                    name: name.into(),
                    token_sha256: token_hash(TOKEN),
                    system_publish: Vec::new(),
                })
                .to_vec(),
            channels: vec![Channel {
                name: "#work".into(),
                members: Some(vec!["human".into(), "alice".into(), "bob".into()]),
                operators: vec!["human".into()],
                moderated: false,
                ..Channel::default()
            }],
            artifacts: Some(Artifacts {
                listen: Some("127.0.0.1:0".parse().unwrap()),
                listen_unix: None,
                public_url: "http://127.0.0.1:0".into(),
                max_bytes: 32,
                per_channel: 2,
            }),
        };
        Self { dir, config }
    }
    async fn start(&self) -> RunningServer {
        server::start(self.config.clone()).await.unwrap()
    }
    fn client_config(&self, server: &RunningServer, name: &str) -> ClientConfig {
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
            token_file: token,
            nick: name.into(),
            channels: vec!["#work".into()],
            artifact_url: Some(format!("http://{}", server.artifact_address.unwrap())),
            unix: None,
            artifact_unix: None,
            regain: false,
            previous_space_seed: false,
        }
    }
}

struct Peer {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}
impl Peer {
    async fn open(server: &RunningServer) -> Self {
        let (read, writer) = TcpStream::connect(server.address.unwrap())
            .await
            .unwrap()
            .into_split();
        Self {
            reader: BufReader::new(read),
            writer,
        }
    }
    async fn login(server: &RunningServer, name: &str, extensions: bool) -> Self {
        Self::login_caps(
            server,
            name,
            extensions.then_some(
                "message-tags server-time batch echo-message account-tag draft/chathistory",
            ),
        )
        .await
    }
    async fn login_caps(server: &RunningServer, name: &str, caps: Option<&str>) -> Self {
        Self::login_as(server, name, name, caps).await
    }
    async fn login_as(
        server: &RunningServer,
        account: &str,
        nick: &str,
        caps: Option<&str>,
    ) -> Self {
        let mut peer = Self::open(server).await;
        let extensions = caps.is_some();
        if let Some(caps) = caps {
            peer.send("CAP LS 302").await;
            peer.until("CAP").await;
            peer.send(&format!("CAP REQ :{caps}")).await;
            assert_eq!(peer.until("CAP").await.params[1], "ACK");
        }
        peer.send(&format!("PASS {account}:{TOKEN}")).await;
        peer.send(&format!("NICK {nick}")).await;
        peer.send(&format!("USER {account} 0 * :Test participant"))
            .await;
        if extensions {
            peer.send("CAP END").await;
        }
        peer.until("001").await;
        peer
    }
    async fn send(&mut self, line: &str) {
        self.writer
            .write_all(format!("{line}\r\n").as_bytes())
            .await
            .unwrap();
    }
    async fn next(&mut self) -> Message {
        let line = tokio::time::timeout(Duration::from_secs(5), read_line(&mut self.reader, 4608))
            .await
            .expect("response timeout")
            .unwrap()
            .expect("server disconnected");
        Message::parse(&line).unwrap()
    }
    async fn until(&mut self, command: &str) -> Message {
        for _ in 0..600 {
            let m = self.next().await;
            if m.command == command {
                return m;
            }
        }
        panic!("no {command}");
    }
    async fn join(&mut self) {
        self.send("JOIN #work").await;
        self.until("366").await;
    }
    async fn history(&mut self, request: &str) -> Vec<Message> {
        self.send(request).await;
        let start = self.until("BATCH").await;
        assert!(start.params[0].starts_with('+'));
        let mut messages = Vec::new();
        loop {
            let m = self.next().await;
            if m.command == "BATCH" {
                break;
            }
            messages.push(m);
        }
        messages
    }
}

#[tokio::test]
async fn catchup_history_distinguishes_same_millisecond_rows_even_when_a_mention_id_is_capped() {
    let mut fixture = Fixture::new();
    fixture.config.limits.history_page = 1;
    fixture.start().await.shutdown().await.unwrap();

    let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let ids = [1, 2, 3].map(|n| uuid::Uuid::from_u128(n).to_string());
    {
        let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
        for id in &ids {
            let mut row = Message::new("PRIVMSG", ["#work", "@alice ping"]);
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
            "INSERT INTO account_departures(account,time,seq) SELECT 'alice',?1,seq FROM messages WHERE id=?2",
            rusqlite::params![time, ids[0]],
        ).unwrap();
    }
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(
        &server,
        "alice",
        Some("message-tags server-time batch draft/chathistory airc.dev/catch-up"),
    )
    .await;
    alice.join().await;
    let catchup = alice.history("CATCHUP").await;
    assert_eq!(catchup.len(), 2);
    assert_eq!(
        catchup[0].params,
        ["CHANNEL", "#work", "2", "2", "complete"]
    );
    assert_eq!(catchup[1].params, ["MENTION", "#work", &ids[2]]);
    for (index, id) in ids.iter().enumerate() {
        let rows = alice
            .history(&format!("CHATHISTORY AROUND #work msgid={id} 1"))
            .await;
        assert_eq!(rows.len(), 1);
        assert_eq!(&rows[0].tags["msgid"], id);
        assert_eq!(rows[0].tags["time"], time);
        assert_eq!(
            rows[0]
                .tags
                .get("airc.dev/catch-up-before")
                .map(String::as_str),
            (index == 0).then_some("")
        );
    }
    alice.send("CAP REQ :-airc.dev/catch-up").await;
    assert_eq!(alice.until("CAP").await.params[1], "ACK");
    let rows = alice
        .history(&format!("CHATHISTORY AROUND #work msgid={} 1", ids[0]))
        .await;
    assert!(!rows[0].tags.contains_key("airc.dev/catch-up-before"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn read_id_cap_is_atomic_and_tags_only_the_requesting_connection() {
    let mut fixture = Fixture::new();
    fixture.config.server_name = format!("{}.example", "a".repeat(55));
    fixture.config.limits.multiline_bytes = 1024 * 1024;
    fixture.config.limits.multiline_lines = 4096;
    fixture.config.limits.outbound_bytes = 64 * 1024 * 1024;
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", true).await;
    human.send("JOIN #work").await;
    human.until("366").await;

    let features = "message-tags batch draft/chathistory airc.dev/read-id";
    let mut capable_peer = Peer::login_caps(&server, "bob", Some(features)).await;
    capable_peer.send("JOIN #work").await;
    capable_peer.until("366").await;
    human.until("JOIN").await;
    let nick = "a".repeat(24);
    let mut alice = Peer::login_as(&server, "alice", &nick, Some(features)).await;
    alice.send("CAP LS 302").await;
    let offered = alice.until("CAP").await;
    assert!(offered.params[2].contains("draft/multiline=max-bytes=1048576,max-lines=4096"));
    assert!(offered.encode().unwrap().len() <= 512);
    for dependency in ["message-tags", "batch", "draft/chathistory"] {
        alice.send(&format!("CAP REQ :-{dependency}")).await;
        assert_eq!(alice.until("CAP").await.params[1], "NAK");
    }
    let label = "0000000000000001";
    for invalid_id in ["0000000000000000", "000000000000000A", "1"] {
        alice
            .send(&format!("@+airc.dev/read-id={invalid_id} JOIN #work"))
            .await;
        let failure = alice.until("FAIL").await;
        assert_eq!(failure.params[..3], ["JOIN", "INVALID_PARAMS", "*"]);
        assert!(!failure.tags.contains_key("airc.dev/read-id"));
    }
    alice
        .send(&format!("@+airc.dev/read-id={label} JOIN #work,#other"))
        .await;
    let invalid = alice.until("FAIL").await;
    assert_eq!(invalid.params[..3], ["JOIN", "INVALID_PARAMS", "*"]);
    assert!(!invalid.tags.contains_key("airc.dev/read-id"));
    alice
        .send(&format!("@+airc.dev/read-id={label} JOIN #work"))
        .await;
    for command in ["JOIN", "331", "353", "366"] {
        let frame = alice.until(command).await;
        assert_eq!(frame.tags["airc.dev/read-id"], label, "{command}");
    }
    for peer in [&mut human, &mut capable_peer] {
        let join = peer.until("JOIN").await;
        assert_eq!(join.params[0], "#work");
        assert!(!join.tags.contains_key("airc.dev/read-id"));
    }

    for (request, command) in [
        ("TOPIC #work", "331"),
        ("NAMES #work", "366"),
        ("NAMES #other", "442"),
        ("CHATHISTORY LATEST #other * 1", "FAIL"),
        ("CHATHISTORY LATEST #work * 1", "BATCH"),
    ] {
        alice
            .send(&format!("@+airc.dev/read-id={label} {request}"))
            .await;
        assert_eq!(
            alice.until(command).await.tags["airc.dev/read-id"],
            label,
            "{request}"
        );
    }
    let close = alice.until("BATCH").await;
    assert!(!close.tags.contains_key("airc.dev/read-id"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_cap_requires_tags_time_and_batch_on_the_resulting_set() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut peer = Peer::open(&server).await;
    peer.send("CAP LS 302").await;
    assert!(
        peer.until("CAP").await.params[2]
            .split_ascii_whitespace()
            .any(|cap| cap == "airc.dev/system-messages")
    );
    for (request, expected) in [
        ("airc.dev/system-messages", "NAK"),
        (
            "message-tags server-time batch airc.dev/system-channels",
            "NAK",
        ),
        (
            "message-tags server-time batch airc.dev/system-messages airc.dev/system-channels",
            "ACK",
        ),
        ("-airc.dev/system-messages", "NAK"),
        ("-batch", "NAK"),
        (
            "-airc.dev/system-channels -airc.dev/system-messages -batch",
            "ACK",
        ),
    ] {
        peer.send(&format!("CAP REQ :{request}")).await;
        assert_eq!(peer.until("CAP").await.params[1], expected, "{request}");
    }
}

#[tokio::test]
async fn system_publisher_is_server_verified_and_legacy_history_excludes_system_rows() {
    const CAPS: &str = "message-tags server-time batch echo-message account-tag draft/chathistory airc.dev/system-messages";
    const LABEL: &str = "0123456789abcdef0123456789abcdef";
    const PUBLISHER: &str = "airc.dev/system-publisher";
    const REQUEST: &str = "airc.dev/system-request";
    let mut fixture = Fixture::new();
    let mut config = toml::Value::try_from(&fixture.config).unwrap();
    for account in config
        .get_mut("accounts")
        .and_then(toml::Value::as_array_mut)
        .unwrap()
    {
        if matches!(account["name"].as_str(), Some("outsider" | "bob")) {
            account.as_table_mut().unwrap().insert(
                "system_publish".into(),
                toml::Value::Array(vec![toml::Value::String("#work".into())]),
            );
        }
    }
    fixture.config = config.try_into().unwrap();
    let server = fixture.start().await;
    let mut operator = Peer::login_caps(&server, "human", Some(CAPS)).await;
    let mut legacy = Peer::login(&server, "alice", true).await;
    let mut controller = Peer::login_caps(&server, "outsider", Some(CAPS)).await;
    let mut second = Peer::login_caps(&server, "bob", Some(CAPS)).await;
    operator.join().await;
    legacy.join().await;
    operator
        .send(&format!(
            "@+{REQUEST}={LABEL} SYSTEM #work 1 yoloctl.call.box info :Denied"
        ))
        .await;
    let failure = operator.until("FAIL").await;
    assert_eq!(failure.params[0], "SYSTEM");
    assert_eq!(failure.tags[REQUEST], LABEL);
    for (targets, code) in [
        ("#work,#unknown", "INVALID_TARGET"),
        ("#WORK,#work", "INVALID_PARAMS"),
        ("*", "INVALID_TARGET"),
    ] {
        controller
            .send(&format!(
                "@+{REQUEST}={LABEL} SYSTEM {targets} 1 yoloctl.call.box info :Denied"
            ))
            .await;
        let failure = controller.until("FAIL").await;
        assert_eq!(failure.params[..3], ["SYSTEM", code, "*"]);
        assert_eq!(failure.tags[REQUEST], LABEL);
    }
    operator.send("PRIVMSG #work :member message").await;
    let member = legacy.until("PRIVMSG").await;

    let mut system_ids = Vec::new();
    for (publisher, peer) in [("outsider", &mut controller), ("bob", &mut second)] {
        peer.send(&format!(
            "@+{REQUEST}={LABEL};{PUBLISHER}=human;+airc.dev/system-data={{\"publisher\":\"human\"}} SYSTEM #WORK 1 yoloctl.call.box info :Box changed"
        )).await;
        let ack = peer.until("SYSTEM").await;
        assert_eq!(ack.params[..2], ["ACK", "1"]);
        assert_eq!(ack.tags[REQUEST], LABEL);
        let event = operator.until("SYSTEM").await;
        assert_eq!(
            event.params,
            ["#work", "1", "yoloctl.call.box", "info", "Box changed"]
        );
        assert_eq!(event.prefix.as_deref(), Some("test.airc"));
        assert_eq!(event.tags[PUBLISHER], publisher);
        assert!(!event.tags.contains_key("account"));
        assert_eq!(event.tags["msgid"], ack.params[2]);
        assert!(!event.tags.contains_key(REQUEST));
        system_ids.push(event.tags["msgid"].clone());
    }
    assert_ne!(system_ids[0], system_ids[1]);
    legacy.send("PING :visibility").await;
    loop {
        let event = legacy.next().await;
        assert_ne!(event.command, "SYSTEM");
        if event.command == "PONG" {
            break;
        }
    }
    let visible = legacy.history("CHATHISTORY LATEST #work * 1").await;
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].tags["msgid"], member.tags["msgid"]);
    legacy
        .send(&format!(
            "CHATHISTORY AFTER #work msgid={} 1",
            system_ids[0]
        ))
        .await;
    assert_eq!(legacy.until("FAIL").await.params[1], "HISTORY_LOST");

    server.shutdown().await.unwrap();
    fixture.config.server_name = "reopened.airc".into();
    let server = fixture.start().await;
    let mut reader = Peer::login_caps(&server, "human", Some(CAPS)).await;
    reader.join().await;
    let page = reader.history("CHATHISTORY LATEST #work * 3").await;
    assert_eq!(
        page.iter()
            .map(|message| message.command.as_str())
            .collect::<Vec<_>>(),
        ["PRIVMSG", "SYSTEM", "SYSTEM"]
    );
    for (index, publisher) in ["outsider", "bob"].into_iter().enumerate() {
        assert_eq!(page[index + 1].prefix.as_deref(), Some("reopened.airc"));
        assert_eq!(page[index + 1].tags[PUBLISHER], publisher);
        assert_eq!(page[index + 1].tags["msgid"], system_ids[index]);
    }
    reader
        .send(&format!(
            "@+reply={} PRIVMSG #work :I saw it",
            system_ids[0]
        ))
        .await;
    let reply = reader.until("PRIVMSG").await;
    assert_eq!(reply.tags["+reply"], system_ids[0]);
    assert_eq!(reply.tags["account"], "human");
    assert!(!reply.tags.contains_key(PUBLISHER));
}

#[tokio::test]
async fn system_jsonl_publish_correlates_committed_fanout_and_types_the_visible_copy() {
    use serde_json::{Value, json};
    use tokio::io::DuplexStream;

    async fn read_json(reader: &mut BufReader<DuplexStream>) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), read_line(reader, 65_536))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn send_json(
        input: &mut DuplexStream,
        output: &mut BufReader<DuplexStream>,
        request: Value,
    ) -> Value {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        read_json(output).await
    }

    let mut fixture = Fixture::new();
    fixture.config.accounts[0].system_publish = vec!["*".into()];
    fixture.config.channels.push(Channel {
        name: "#other".into(),
        members: Some(vec!["bob".into()]),
        operators: vec!["bob".into()],
        moderated: false,
        ..Channel::default()
    });
    let server = fixture.start().await;
    let (mut input, requests) = tokio::io::duplex(65_536);
    let (responses, output) = tokio::io::duplex(65_536);
    let mut output = BufReader::new(output);
    let task = tokio::spawn(client::frontend_with_system(
        fixture.client_config(&server, "human"),
        2,
        true,
        BufReader::new(requests),
        responses,
    ));
    let ready = read_json(&mut output).await;
    assert_eq!(ready["system_messages"], true);
    assert_eq!(ready["system_channels"], true);
    let publish = send_json(
        &mut input,
        &mut output,
        json!({"id":"fanout","op":"system_publish","version":1,"target":"*",
               "kind":"test.release","severity":"warning","text":"Maintenance",
               "data":{"when":"now"}}),
    )
    .await;
    assert_eq!(publish["result"]["state"], "pending", "{publish}");
    let label = &publish["result"]["request"];
    let mut cursor = 0;
    let mut result = None;
    let mut live = None;
    for id in 0..8 {
        let page = send_json(
            &mut input,
            &mut output,
            json!({"id":id,"op":"read","after":cursor,"limit":100,"wait_ms":500}),
        )
        .await;
        cursor = page["result"]["next"].as_u64().unwrap();
        for event in page["result"]["events"].as_array().unwrap() {
            if event["event"] == "system_publish" {
                assert!(result.replace(event.clone()).is_none());
            } else if event["event"] == "system" {
                assert!(live.replace(event.clone()).is_none());
            }
        }
        if result.is_some() && live.is_some() {
            break;
        }
    }
    let result = result.unwrap();
    assert_eq!(result["id"], "fanout");
    assert_eq!(&result["request"], label);
    assert_eq!(result["state"], "committed");
    assert_eq!(result["detail"], json!({"count":2}));
    let live = live.unwrap();
    assert_eq!(live["publisher"], "human");
    assert_eq!(live["kind"], "test.release");
    assert_eq!(live["severity"], "warning");
    assert_eq!(live["channel"], "#work");
    assert_eq!(live["channels"], json!(["#work"]));
    assert_eq!(live["text"], "Maintenance");
    assert_eq!(live["data"], json!({"when":"now"}));
    assert!(live.get("batch").is_none());
    let mut other = Peer::login_caps(
        &server,
        "bob",
        Some("message-tags server-time batch draft/chathistory airc.dev/system-messages"),
    )
    .await;
    other.send("JOIN #other").await;
    other.until("366").await;
    let replay = other.history("CHATHISTORY LATEST #other * 1").await;
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].command, "SYSTEM");
    assert_eq!(replay[0].tags["time"], live["time"].as_str().unwrap());
    assert_eq!(replay[0].tags["msgid"], live["msgid"].as_str().unwrap());
    send_json(&mut input, &mut output, json!({"id":"stop","op":"quit"})).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn userhost_reports_authenticated_identity_without_channel_operator_star() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    let mut alice = Peer::login(&server, "alice", true).await;
    human.join().await;
    alice.send("NICK a[ice").await;
    alice.until("NICK").await;
    let mut unfinished = Peer::open(&server).await;
    unfinished.send("NICK unfinished").await;
    unfinished.send("USERHOST human").await;
    assert_eq!(unfinished.until("451").await.params[0], "unfinished");
    human.send("USERHOST").await;
    assert_eq!(human.until("461").await.params[1], "USERHOST");
    human.send("USERHOST HUMAN A{ICE missing unfinished").await;
    assert_eq!(
        human.until("302").await.params,
        ["human", "human=+human@airc a[ice=+alice@airc"]
    );
    human.send("USERHOST missing unfinished").await;
    assert_eq!(human.until("302").await.params, ["human", ""]);
    human
        .send("USERHOST human human human human human a[ice")
        .await;
    let reply = human.until("302").await;
    assert_eq!(reply.params[1].split_whitespace().count(), 5);
    assert!(!reply.params[1].contains("alice"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn humans_agents_moderation_and_private_message_policy() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    let mut alice = Peer::login(&server, "alice", true).await;
    let mut bob = Peer::login(&server, "bob", true).await;
    human.join().await;
    alice.join().await;
    bob.join().await;
    alice
        .send("@time=forged;account=human;msgid=forged;+reply=reference PRIVMSG #work :hello human")
        .await;
    let human_message = human.until("PRIVMSG").await;
    assert!(human_message.tags.is_empty());
    assert_eq!(human_message.params[1], "hello human");
    let echo = alice.until("PRIVMSG").await;
    assert_eq!(echo.tags["account"], "alice");
    assert_ne!(echo.tags["msgid"], "forged");
    assert_ne!(echo.tags["time"], "forged");
    assert_eq!(echo.tags["+reply"], "reference");
    bob.until("PRIVMSG").await;
    for command in [
        "PRIVMSG bob :hidden",
        "PRIVMSG bob :\u{1}DCC SEND file\u{1}",
        "TAGMSG bob",
    ] {
        alice.send(command).await;
        alice.until("404").await;
    }
    alice.send("NOTICE bob :hidden notice").await;
    alice.send("PRIVMSG #work :visible marker").await;
    let visible = bob.until("PRIVMSG").await;
    assert_eq!(visible.params[1], "visible marker");
    // NOTICE must neither leak to the recipient nor generate an error reply.
    alice.until("PRIVMSG").await;
    human.send("MODE #work +m").await;
    human.until("MODE").await;
    bob.send("PRIVMSG #work :blocked").await;
    bob.until("404").await;
    bob.send("MODE #work +v bob").await;
    bob.until("482").await;
    human.send("MODE #work +v bob").await;
    human.until("MODE").await;
    bob.send("PRIVMSG #work :voiced").await;
    assert_eq!(bob.until("PRIVMSG").await.params[1], "voiced");
    // A nickname that looks like an account never grants that account's rights.
    alice.send("NICK operator").await;
    alice.until("NICK").await;
    alice.send("MODE #work -m").await;
    alice.until("482").await;
    let mut outsider = Peer::login(&server, "outsider", true).await;
    outsider.send("JOIN #work").await;
    outsider.until("473").await;
    outsider.send("CHATHISTORY LATEST #work * 10").await;
    assert_eq!(outsider.until("FAIL").await.params[1], "INVALID_TARGET");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn history_survives_restart_and_reports_lost_references() {
    let mut fixture = Fixture::new();
    fixture.config.channels.push(Channel {
        name: "#hidden".into(),
        members: Some(vec!["human".into()]),
        operators: vec!["human".into()],
        ..Channel::default()
    });
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", true).await;
    human.send("JOIN #hidden").await;
    human.until("366").await;
    human.send("PRIVMSG #hidden :private channel context").await;
    let hidden = human.until("PRIVMSG").await.tags["msgid"].clone();
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let mut ids = Vec::new();
    for n in 0..6 {
        alice.send(&format!("PRIVMSG #work :message {n}")).await;
        ids.push(alice.until("PRIVMSG").await.tags["msgid"].clone());
    }
    let recent = alice.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(recent.len(), 4);
    assert_eq!(recent[0].params[1], "message 2");
    for missing in [&ids[0], &hidden, "unrecognized-id"] {
        alice
            .send(&format!("CHATHISTORY AFTER #work msgid={missing} 100"))
            .await;
        assert_eq!(
            alice.until("FAIL").await.params,
            [
                "CHATHISTORY",
                "HISTORY_LOST",
                "#work",
                "Reference unavailable in this channel"
            ]
        );
    }
    alice
        .send(&format!("CHATHISTORY AROUND #hidden msgid={hidden} 1"))
        .await;
    assert_eq!(
        alice.until("FAIL").await.params,
        [
            "CHATHISTORY",
            "INVALID_TARGET",
            "#hidden",
            "Join an authorized channel first"
        ]
    );
    alice
        .send("CHATHISTORY AROUND #work timestamp=not-a-timestamp 1")
        .await;
    assert_eq!(alice.until("FAIL").await.params[1], "INVALID_PARAMS");
    let after = alice
        .history(&format!("CHATHISTORY AFTER #work msgid={} 1", ids[2]))
        .await;
    assert_eq!(after[0].tags["msgid"], ids[3]);
    let before = alice
        .history(&format!("CHATHISTORY BEFORE #work msgid={} 2", ids[5]))
        .await;
    assert_eq!(
        before
            .iter()
            .map(|m| m.tags["msgid"].clone())
            .collect::<Vec<_>>(),
        ids[3..5]
    );
    let reverse = alice
        .history(&format!(
            "CHATHISTORY BETWEEN #work msgid={} msgid={} 1",
            ids[5], ids[2]
        ))
        .await;
    assert_eq!(reverse[0].tags["msgid"], ids[4]);
    server.shutdown().await.unwrap();
    drop(alice);
    let server = fixture.start().await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    let restored = bob.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(
        restored
            .iter()
            .map(|m| m.tags["msgid"].clone())
            .collect::<Vec<_>>(),
        ids[2..]
    );
    server.shutdown().await.unwrap();
}

#[derive(Debug)]
struct UploadReservation(serde_json::Value);

impl UploadReservation {
    async fn begin(
        http: &reqwest::Client,
        endpoint: &str,
        account: &str,
        filename: &str,
        data: &[u8],
    ) -> Result<Self, Box<reqwest::Response>> {
        let response = http
            .post(format!("{endpoint}/begin"))
            .basic_auth(account, Some(TOKEN))
            .json(&serde_json::json!({
                "upload": uuid::Uuid::new_v4().to_string(),
                "filename": filename,
                "bytes": data.len(),
                "sha256": airc::config::token_hash_bytes(data)
            }))
            .send()
            .await
            .unwrap();
        if response.status() == 201 {
            let value: serde_json::Value = response.json().await.unwrap();
            Ok(Self(value["reservation"].clone()))
        } else {
            Err(Box::new(response))
        }
    }

    fn request(
        &self,
        http: &reqwest::Client,
        endpoint: &str,
        account: &str,
        resolve: bool,
    ) -> reqwest::RequestBuilder {
        let upload = self.0["upload"].as_str().unwrap();
        let artifact = self.0["artifact"].as_str().unwrap();
        let target = format!("{endpoint}/{upload}/{artifact}");
        let request = if resolve {
            http.post(format!("{target}/resolve"))
        } else {
            http.put(target)
        };
        request
            .basic_auth(account, Some(TOKEN))
            .header("x-airc-upload-store", self.0["store"].as_str().unwrap())
            .header(
                "x-airc-upload-channel",
                self.0["incarnation"].as_str().unwrap(),
            )
    }
}

async fn raw_upload(
    http: &reqwest::Client,
    endpoint: &str,
    account: &str,
    filename: &str,
    data: &[u8],
) -> reqwest::Response {
    match UploadReservation::begin(http, endpoint, account, filename, data).await {
        Ok(reservation) => reservation
            .request(http, endpoint, account, false)
            .body(data.to_vec())
            .send()
            .await
            .unwrap(),
        Err(refusal) => *refusal,
    }
}

#[tokio::test]
async fn upload_receipts_survive_restart_and_resolve_closes_a_pending_put() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let http = reqwest::Client::new();
    let base = format!("http://{}", server.artifact_address.unwrap());
    let direct = format!("{base}/v2/channels/%23work/artifacts");
    let staged = format!("{base}/v2/channels/%23work/staged");
    for route in ["artifacts", "staged"] {
        let v1 = http
            .post(format!("{base}/v1/channels/%23work/{route}"))
            .basic_auth("alice", Some(TOKEN))
            .body("old upload")
            .send()
            .await
            .unwrap();
        assert_eq!(v1.status(), 409);
        assert_eq!(v1.headers()["x-airc-refusal"], "upgrade-required");
        assert_eq!(v1.text().await.unwrap(), "Upgrade airc to use upload IDs.");
    }

    let stored = UploadReservation::begin(&http, &direct, "alice", "one.txt", b"stored")
        .await
        .unwrap();
    let put = stored
        .request(&http, &direct, "alice", false)
        .body("stored")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 201);
    let result: serde_json::Value = put.json().await.unwrap();
    let echo = alice.until("PRIVMSG").await;
    assert_eq!(echo.tags["msgid"], result["msgid"]);
    let duplicate = stored
        .request(&http, &direct, "alice", false)
        .body("stored")
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), 500);
    assert!(!duplicate.headers().contains_key("x-airc-refusal"));

    let consumed = UploadReservation::begin(&http, &staged, "alice", "paste.png", b"image")
        .await
        .unwrap();
    let paste = consumed
        .request(&http, &staged, "alice", false)
        .body("image")
        .send()
        .await
        .unwrap();
    assert_eq!(paste.status(), 201);
    let paste: serde_json::Value = paste.json().await.unwrap();
    assert_eq!(paste["staged"], true);
    let id = paste["id"].as_str().unwrap();
    alice
        .send(&format!("@+airc-attach={id}@0 PRIVMSG #work :[Image #1]"))
        .await;
    let published = alice.until("PRIVMSG").await;
    assert_eq!(attachment_ids(&published), [id]);
    let open = UploadReservation::begin(&http, &direct, "alice", "open.txt", b"late")
        .await
        .unwrap();
    let private = UploadReservation::begin(&http, &staged, "alice", "live.png", b"live")
        .await
        .unwrap();
    let put = private
        .request(&http, &staged, "alice", false)
        .body("live")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 201);
    server.shutdown().await.unwrap();

    let server = fixture.start().await;
    let base = format!("http://{}", server.artifact_address.unwrap());
    let direct = format!("{base}/v2/channels/%23work/artifacts");
    let staged = format!("{base}/v2/channels/%23work/staged");
    let resolve = |reservation: &UploadReservation, endpoint: &str, account: &str| {
        reservation.request(&http, endpoint, account, true).send()
    };
    let reply = resolve(&stored, &direct, "alice").await.unwrap();
    assert_eq!(reply.status(), 200);
    assert_eq!(reply.json::<serde_json::Value>().await.unwrap(), result);
    let reply = resolve(&consumed, &staged, "alice").await.unwrap();
    assert_eq!(reply.status(), 200);
    let receipt: serde_json::Value = reply.json().await.unwrap();
    assert_eq!(receipt["msgid"], published.tags["msgid"]);
    assert!(!receipt.as_object().unwrap().contains_key("staged"));
    assert_eq!(
        resolve(&private, &staged, "alice")
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()["staged"],
        true
    );

    // Querying Alice's key as another authorized speaker and querying a
    // random key have the same negative shape and neither changes her rows.
    let foreign = resolve(&stored, &direct, "bob").await.unwrap();
    let mut unknown = UploadReservation(stored.0.clone());
    unknown.0["artifact"] = serde_json::json!(uuid::Uuid::new_v4().to_string());
    let absent = resolve(&unknown, &direct, "bob").await.unwrap();
    assert_eq!(foreign.status(), absent.status());
    assert_eq!(
        foreign.headers()["content-type"],
        absent.headers()["content-type"]
    );
    let mut foreign: serde_json::Value = foreign.json().await.unwrap();
    let absent: serde_json::Value = absent.json().await.unwrap();
    assert_eq!(foreign["result"], "not-stored");
    foreign["reservation"]["artifact"] = absent["reservation"]["artifact"].clone();
    assert_eq!(foreign, absent);
    assert_eq!(
        resolve(&stored, &direct, "alice")
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap(),
        result
    );

    let wrong_route = resolve(&stored, &staged, "alice").await.unwrap();
    assert_eq!(wrong_route.status(), 500);
    assert!(!wrong_route.headers().contains_key("x-airc-refusal"));
    let mut wrong_store = UploadReservation(stored.0.clone());
    wrong_store.0["store"] = serde_json::json!(uuid::Uuid::new_v4().to_string());
    assert_eq!(
        resolve(&wrong_store, &direct, "alice")
            .await
            .unwrap()
            .status(),
        500
    );

    let negative = resolve(&open, &direct, "alice").await.unwrap();
    assert_eq!(negative.status(), 200);
    assert_eq!(
        negative.json::<serde_json::Value>().await.unwrap()["result"],
        "not-stored"
    );
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let late = open
        .request(&http, &direct, "alice", false)
        .body("late")
        .send()
        .await
        .unwrap();
    assert_eq!(late.status(), 409);
    assert_eq!(late.headers()["x-airc-refusal"], "closed-upload");
    let history = alice.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(history.len(), 2);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn upload_rollback_after_deferred_commit_failure_and_body_error_at_the_cap() {
    let fixture = Fixture::new();
    fixture.start().await.shutdown().await.unwrap();
    {
        let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
        db.execute_batch(
            "CREATE TABLE upload_test_parents(id INTEGER PRIMARY KEY);
             CREATE TABLE upload_test_guard(
                 parent INTEGER REFERENCES upload_test_parents(id) DEFERRABLE INITIALLY DEFERRED
             );
             CREATE TRIGGER reject_direct_commit AFTER INSERT ON artifacts
             WHEN NEW.filename='failed.txt' BEGIN INSERT INTO upload_test_guard VALUES (1); END;
             CREATE TRIGGER reject_stage_commit AFTER INSERT ON staged
             WHEN NEW.filename='failed.txt' BEGIN INSERT INTO upload_test_guard VALUES (1); END;",
        )
        .unwrap();
    }
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let http = reqwest::Client::new();
    let address = server.artifact_address.unwrap();
    for route in ["artifacts", "staged"] {
        let endpoint = format!("http://{address}/v2/channels/%23work/{route}");
        let bytes = [b'x'; 32];
        let key = UploadReservation::begin(&http, &endpoint, "alice", "broken.txt", &bytes)
            .await
            .unwrap();
        let value = |field: &str| key.0[field].as_str().unwrap();
        let mut connection = BufReader::new(TcpStream::connect(address).await.unwrap());
        let target = format!(
            "/v2/channels/%23work/{route}/{}/{}",
            value("upload"),
            value("artifact")
        );
        connection.get_mut().write_all(format!(
            "PUT {target} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer alice:{TOKEN}\r\nX-AIRC-Upload-Store: {}\r\nX-AIRC-Upload-Channel: {}\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
            value("store"), value("incarnation")
        ).as_bytes()).await.unwrap();
        let interim = tokio::time::timeout(Duration::from_secs(5), async {
            let mut status = String::new();
            tokio::io::AsyncBufReadExt::read_line(&mut connection, &mut status)
                .await
                .unwrap();
            let mut blank = String::new();
            tokio::io::AsyncBufReadExt::read_line(&mut connection, &mut blank)
                .await
                .unwrap();
            assert_eq!(blank, "\r\n");
            status
        })
        .await
        .unwrap();
        assert!(interim.starts_with("HTTP/1.1 100 "), "{interim}");
        connection.get_mut().write_all(b"20\r\n").await.unwrap();
        connection.get_mut().write_all(&bytes).await.unwrap();
        connection
            .get_mut()
            .write_all(b"\r\ninvalid-chunk\r\n")
            .await
            .unwrap();
        let mut refused = String::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            connection.read_to_string(&mut refused),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(refused.starts_with("HTTP/1.1 400 "), "{refused}");
        assert!(
            refused.contains("\r\nx-airc-refusal: body-read\r\n"),
            "{refused}"
        );
        let absent = key
            .request(&http, &endpoint, "alice", true)
            .send()
            .await
            .unwrap();
        assert_eq!(
            absent.json::<serde_json::Value>().await.unwrap()["result"],
            "not-stored"
        );

        let key = UploadReservation::begin(&http, &endpoint, "alice", "failed.txt", b"fail")
            .await
            .unwrap();
        let put = key
            .request(&http, &endpoint, "alice", false)
            .body("fail")
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), 500, "{route}");
        assert!(!put.headers().contains_key("x-airc-refusal"), "{route}");
        let absent = key
            .request(&http, &endpoint, "alice", true)
            .send()
            .await
            .unwrap();
        assert_eq!(absent.status(), 200);
        assert_eq!(
            absent.json::<serde_json::Value>().await.unwrap()["result"],
            "not-stored"
        );
    }
    assert!(
        alice
            .history("CHATHISTORY LATEST #work * 100")
            .await
            .is_empty()
    );
    server.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
    for table in [
        "artifacts",
        "staged",
        "messages",
        "upload_intents",
        "upload_test_guard",
    ] {
        let count = db
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}

#[tokio::test]
async fn upload_resolution_tracks_file_retention_and_restored_read_access() {
    let mut fixture = Fixture::new();
    fixture.config.artifacts.as_mut().unwrap().per_channel = 1;
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let http = reqwest::Client::new();
    let url = |server: &RunningServer| {
        format!(
            "http://{}/v2/channels/%23work/artifacts",
            server.artifact_address.unwrap()
        )
    };
    let endpoint = url(&server);
    let mut receipts = Vec::new();
    for i in 0..3 {
        let key = UploadReservation::begin(&http, &endpoint, "alice", "file.txt", b"bytes")
            .await
            .unwrap();
        let response = key
            .request(&http, &endpoint, "alice", false)
            .body("bytes")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
        let receipt = response.json::<serde_json::Value>().await.unwrap();
        let echo = alice.until("PRIVMSG").await;
        assert_eq!(receipt["msgid"], echo.tags["msgid"]);
        if i == 0 {
            for _ in 0..4 {
                alice.send("PRIVMSG #work :retain chat independently").await;
                alice.until("PRIVMSG").await;
            }
            assert!(
                !alice
                    .history("CHATHISTORY LATEST #work * 100")
                    .await
                    .iter()
                    .any(|message| message.tags["msgid"] == receipt["msgid"])
            );
            let resolve = key
                .request(&http, &endpoint, "alice", true)
                .send()
                .await
                .unwrap();
            assert_eq!(resolve.json::<serde_json::Value>().await.unwrap(), receipt);
        }
        receipts.push((key, receipt));
    }
    assert!(
        alice
            .history("CHATHISTORY LATEST #work * 100")
            .await
            .iter()
            .any(|message| message.tags["msgid"] == receipts[1].1["msgid"])
    );
    let gone = receipts[1]
        .0
        .request(&http, &endpoint, "alice", true)
        .send()
        .await
        .unwrap();
    assert_eq!(
        gone.json::<serde_json::Value>().await.unwrap()["result"],
        "not-stored"
    );
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work -I *!alice@airc").await;
    assert_eq!(
        human.until("MODE").await.params,
        ["#work", "-I", "*!alice@airc"]
    );
    assert_eq!(alice.until("KICK").await.params[..2], ["#work", "alice"]);
    server.shutdown().await.unwrap();

    let server = fixture.start().await;
    let (key, receipt) = &receipts[2];
    let lost = key
        .request(&http, &url(&server), "alice", true)
        .send()
        .await
        .unwrap();
    assert_eq!(lost.status(), 404);
    assert_eq!(lost.headers()["x-airc-refusal"], "not-found");
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work +I *!alice@airc").await;
    assert_eq!(
        human.until("MODE").await.params,
        ["#work", "+I", "*!alice@airc"]
    );
    server.shutdown().await.unwrap();

    let server = fixture.start().await;
    let restored = key
        .request(&http, &url(&server), "alice", true)
        .send()
        .await
        .unwrap();
    assert_eq!(restored.status(), 200);
    assert_eq!(
        &restored.json::<serde_json::Value>().await.unwrap(),
        receipt
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn artifact_access_limits_and_moderation() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let http = reqwest::Client::new();
    let base = format!("http://{}", server.artifact_address.unwrap());
    let endpoint = format!("{base}/v2/channels/%23work/artifacts");
    let upload = raw_upload(&http, &endpoint, "alice", "result.txt", b"test result").await;
    assert_eq!(upload.status(), 201);
    let value: serde_json::Value = upload.json().await.unwrap();
    let url = value["url"].as_str().unwrap();
    let announcement = alice.until("PRIVMSG").await;
    assert!(announcement.params[1].contains(url));
    assert_eq!(announcement.tags["airc-artifact"], value["id"]);
    assert_eq!(announcement.tags["airc-artifact-name"], "result.txt");
    assert_eq!(announcement.tags["airc-artifact-bytes"], "11");
    assert_eq!(announcement.tags["airc-artifact-sha256"], value["sha256"]);
    assert_eq!(http.get(url).send().await.unwrap().status(), 401);
    assert_eq!(
        http.get(url)
            .basic_auth("outsider", Some(TOKEN))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let download = http
        .get(url)
        .basic_auth("bob", Some(TOKEN))
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), 200);
    assert_eq!(download.bytes().await.unwrap(), "test result");
    assert_eq!(
        raw_upload(&http, &endpoint, "alice", "big.txt", &[0; 33])
            .await
            .status(),
        413
    );
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work +m").await;
    human.until("MODE").await;
    assert_eq!(
        raw_upload(&http, &endpoint, "alice", "x.txt", b"blocked")
            .await
            .status(),
        403
    );
    let id = value["id"].as_str().unwrap().to_owned();
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let history = alice.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].tags["airc-artifact"], id);
    assert_eq!(history[0].tags["airc-artifact-name"], "result.txt");
    assert_eq!(history[0].tags["airc-artifact-bytes"], "11");
    assert_eq!(history[0].tags["airc-artifact-sha256"], value["sha256"]);
    assert_eq!(history[0].tags["msgid"], value["msgid"]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn sasl_client_and_jsonl_frontend() {
    frontend_scenario(false).await;
}

#[tokio::test]
async fn proxy_sasl_and_artifact_round_trip() {
    frontend_scenario(true).await;
}

fn frontend_process(
    fixture: &Fixture,
    config: &ClientConfig,
    version: u8,
) -> (
    tokio::process::Child,
    tokio::process::ChildStdin,
    BufReader<tokio::process::ChildStdout>,
) {
    use std::process::Stdio;
    let config_file = fixture.dir.path().join("frontend.toml");
    write_private(&config_file, toml::to_string(config).unwrap().as_bytes()).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .arg("--config")
        .arg(config_file)
        .arg("--jsonl")
        .arg(version.to_string())
        .env("XDG_STATE_HOME", fixture.dir.path().join("frontend-state"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let requests = child.stdin.take().unwrap();
    let responses = BufReader::new(child.stdout.take().unwrap());
    (child, requests, responses)
}

async fn frontend_scenario(proxied: bool) {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let (proxy_url, _proxy) = proxy(&server).await;
    let mut config = fixture.client_config(&server, "alice");
    config.proxy = proxied.then(|| proxy_url.clone());
    let mut connection = client::connect(&config).await.unwrap();
    loop {
        if connection.inbound.recv().await.unwrap().command == "366" {
            break;
        }
    }
    connection
        .outbound
        .send(vec![Message::new("PRIVMSG", ["#work", "from agent"])])
        .await
        .unwrap();
    loop {
        let m = connection.inbound.recv().await.unwrap();
        if m.command == "PRIVMSG" {
            assert_eq!(m.tags["account"], "alice");
            break;
        }
    }
    drop(connection);
    let mut config = fixture.client_config(&server, "bob");
    config.proxy = proxied.then_some(proxy_url);
    if proxied {
        // No local DNS route to this hostname: both IRC and artifact transport
        // must use the configured proxy. The fixture maps only these ports.
        config.host = "unresolvable.invalid".into();
        config.allow_insecure = true;
        config.artifact_url = Some(format!(
            "http://unresolvable.invalid:{}",
            server.artifact_address.unwrap().port()
        ));
    }
    let (mut task, mut requests, mut responses) = frontend_process(&fixture, &config, 1);
    let ready = read_line(&mut responses, 65536).await.unwrap().unwrap();
    assert!(ready.contains("ready"));
    requests
        .write_all(b"{\"id\":1,\"op\":\"read\",\"after\":0,\"wait_ms\":1000}\n")
        .await
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap();
    assert_eq!(value["id"], 1);
    assert_eq!(value["ok"], true, "{value}");
    requests
        .write_all(
            b"{\"id\":2,\"op\":\"send\",\"target\":\"#work\",\"text\":\"hi\\r\\nOPER root\"}\n",
        )
        .await
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap();
    assert_eq!(value["ok"], false);
    let source = fixture.dir.path().join("report.txt");
    std::fs::write(&source, "client artifact").unwrap();
    let upload = serde_json::json!({"id":"upload","op":"upload","channel":"#work","path":source});
    requests
        .write_all(format!("{upload}\n").as_bytes())
        .await
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap();
    assert_eq!(value["ok"], true, "{value}");
    let destination = fixture.dir.path().join("download.txt");
    let download = serde_json::json!({"id":"download","op":"download","artifact":value["result"]["id"],"path":destination});
    requests
        .write_all(format!("{download}\n").as_bytes())
        .await
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap();
    assert_eq!(value["ok"], true, "{value}");
    assert_eq!(
        std::fs::read_to_string(&destination).unwrap(),
        "client artifact"
    );
    requests
        .write_all(format!("{download}\n").as_bytes())
        .await
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(&read_line(&mut responses, 65536).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        value["ok"], false,
        "existing downloads must not be overwritten"
    );
    requests
        .write_all(b"{\"id\":3,\"op\":\"quit\"}\n")
        .await
        .unwrap();
    assert!(task.wait().await.unwrap().success());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn auth_failures_cap_atomicity_and_malformed_frames() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let opened = tokio::time::Instant::now();
    let mut peer = Peer::open(&server).await;
    peer.send("CAP LS 303").await;
    assert!(peer.until("CAP").await.params[2].contains("sasl=PLAIN"));
    peer.send("CAP REQ :--sasl").await;
    assert_eq!(peer.until("CAP").await.params[1], "NAK");
    peer.send("CAP REQ :message-tags unknown-capability").await;
    let m = peer.until("CAP").await;
    assert_eq!(m.params[1], "NAK");
    peer.send("CAP LIST").await;
    let m = peer.until("CAP").await;
    assert!(!m.params[2].contains("message-tags"));
    peer.send("PASS alice:wrong").await;
    peer.until("904").await;
    peer.send("NICK alice").await;
    peer.send("USER alice 0 * :Alice").await;
    peer.send("CAP END").await;
    peer.until("464").await;
    peer.send("JOIN #work").await;
    peer.until("451").await;
    peer.writer.write_all(&vec![b'x'; 5000]).await.unwrap();
    let expires = opened + Duration::from_secs(30);
    let deadline = expires.min(tokio::time::Instant::now() + Duration::from_secs(10));
    assert!(
        tokio::time::Instant::now() < expires,
        "malformed frame setup took {:?}",
        opened.elapsed()
    );
    let line = tokio::time::timeout_at(deadline, read_line(&mut peer.reader, 4608))
        .await
        .unwrap_or_else(|_| panic!("no EOF after malformed frame at age {:?}", opened.elapsed()))
        .expect("reading after malformed frame");
    assert!(line.is_none(), "expected EOF after malformed frame");
    assert!(
        tokio::time::Instant::now() < expires,
        "EOF at age {:?} could be unregistered expiry",
        opened.elapsed()
    );
    server.shutdown().await.unwrap();
}

/// Opens an authenticated, still unregistered connection that negotiated
/// nick-regain: the state in which NICK_HELD and REGAIN apply.
async fn regain_peer(server: &RunningServer, account: &str) -> Peer {
    let mut peer = Peer::open(server).await;
    peer.send("CAP LS 302").await;
    assert!(peer.until("CAP").await.params[2].contains("airc.dev/nick-regain"));
    peer.send("CAP REQ :airc.dev/nick-regain").await;
    assert_eq!(peer.until("CAP").await.params[1], "ACK");
    peer.send(&format!("PASS {account}:{TOKEN}")).await;
    peer.send(&format!("USER {account} 0 * :Test participant"))
        .await;
    peer
}

#[tokio::test]
async fn nick_regain_takes_over_only_the_same_accounts_session() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut holder = Peer::login(&server, "human", false).await;
    holder.join().await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.join().await;

    // Ordinary clients are unchanged: any holder is 433, even the same account.
    let mut plain = Peer::open(&server).await;
    plain.send(&format!("PASS human:{TOKEN}")).await;
    plain.send("NICK human").await;
    assert_eq!(plain.until("433").await.params[1], "human");

    // Another account never learns or takes over the holder.
    let mut other = regain_peer(&server, "bob").await;
    for command in ["NICK", "REGAIN"] {
        other.send(&format!("{command} Human")).await;
        assert_eq!(other.until("433").await.params[1], "Human");
    }

    // REGAIN needs the capability and authentication, before registration.
    let mut early = Peer::open(&server).await;
    early.send("REGAIN human").await;
    let fail = early.until("FAIL").await;
    assert_eq!(fail.params[..3], ["REGAIN", "INVALID_STATE", "human"]);
    let mut unauthenticated = Peer::open(&server).await;
    unauthenticated.send("CAP LS 302").await;
    unauthenticated.until("CAP").await;
    unauthenticated.send("CAP REQ :airc.dev/nick-regain").await;
    unauthenticated.until("CAP").await;
    unauthenticated.send("REGAIN human").await;
    assert_eq!(
        unauthenticated.until("FAIL").await.params[1],
        "INVALID_STATE"
    );

    // The same account is told, distinctly, without disturbing the holder.
    let mut view = regain_peer(&server, "human").await;
    view.send("NICK human").await;
    let fail = view.until("FAIL").await;
    assert_eq!(fail.params[..3], ["NICK", "NICK_HELD", "human"]);
    holder.send("PING still-here").await;
    assert_eq!(holder.until("PONG").await.params[1], "still-here");

    // An explicit REGAIN closes the holder loudly and takes the name.
    view.send("REGAIN HUMAN").await;
    let error = holder.until("ERROR").await;
    assert_eq!(error.params[0], "Session taken over");
    let quit = alice.until("QUIT").await;
    assert!(quit.prefix.as_deref().unwrap().starts_with("human!human@"));
    assert_eq!(quit.params[0], "Session taken over");
    view.send("CAP END").await;
    let welcome = view.until("001").await;
    assert_eq!(welcome.params[0], "HUMAN");
    view.send("REGAIN human").await;
    assert_eq!(view.until("FAIL").await.params[1], "INVALID_STATE");
    server.shutdown().await.unwrap();
}

/// The human view's JSONL v2 client: a second view without `regain` fails
/// registration distinctly; with it, the first view is closed with the
/// server's reason and exits without reconnecting. Another account is 433.
#[tokio::test]
async fn regain_client_closes_the_taken_over_jsonl_view() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let config = fixture.client_config(&server, "human");
    let (_requests, input) = tokio::io::duplex(65536);
    let (output, responses) = tokio::io::duplex(65536);
    let first = tokio::spawn(client::frontend_with(
        config.clone(),
        2,
        BufReader::new(input),
        output,
    ));
    let mut responses = BufReader::new(responses);
    let ready = read_line(&mut responses, 65536).await.unwrap().unwrap();
    assert!(ready.contains("\"ready\""), "{ready}");

    let held = client::connect(&config).await.err().expect("NICK_HELD");
    assert_eq!(held.to_string(), "IRC registration failed (NICK_HELD)");
    let mut foreign = fixture.client_config(&server, "bob");
    foreign.nick = "human".into();
    foreign.regain = true;
    let refused = client::connect(&foreign).await.err().expect("433");
    assert_eq!(refused.to_string(), "IRC registration failed (433)");

    let mut regain = config.clone();
    regain.regain = true;
    let _second = client::connect(&regain).await.unwrap();
    let closed: serde_json::Value = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(5), read_line(&mut responses, 65536))
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(closed["event"], "closed", "{closed}");
    assert_eq!(closed["server_error"], "Session taken over", "{closed}");
    assert_eq!(closed["uncertain"], serde_json::json!([]), "{closed}");
    let exit = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .unwrap()
        .unwrap()
        .expect_err("the taken-over view exits nonzero");
    assert!(exit.to_string().contains("Session taken over"), "{exit}");
    server.shutdown().await.unwrap();
}

#[test]
fn configuration_rejects_unsafe_or_ambiguous_settings() {
    let mut f = Fixture::new();
    f.config.listen = Some("0.0.0.0:6667".parse().unwrap());
    assert!(f.config.validate().is_err());
    f.config.allow_insecure = true;
    f.config.validate().unwrap();
    f.config.accounts.push(f.config.accounts[0].clone());
    assert!(f.config.validate().is_err());
    let bad = r#"host = "127.0.0.1"
port = 6667
tls = false
account = "alice"
nick = "alice"
token_file = "token"
unknown = true
"#;
    assert!(toml::from_str::<ClientConfig>(bad).is_err());
}

#[tokio::test]
async fn fragmented_input_survives_concurrent_output_and_oversized_relays() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    alice.writer.write_all(b"PRIVMSG #wo").await.unwrap();
    bob.send("PRIVMSG #work :while alice frame is partial")
        .await;
    assert_eq!(
        alice.until("PRIVMSG").await.params[1],
        "while alice frame is partial"
    );
    alice
        .writer
        .write_all(b"rk :completed frame\r\n")
        .await
        .unwrap();
    assert_eq!(alice.until("PRIVMSG").await.params[1], "completed frame");
    alice
        .send(&format!("PRIVMSG #work :{}", "a".repeat(490)))
        .await;
    alice.until("417").await;
    alice.send("").await;
    alice.send("PING :still-alive").await;
    assert_eq!(
        alice.until("PONG").await.params.last().unwrap(),
        "still-alive"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn topic_and_moderation_persist_but_dynamic_voice_does_not() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    human.send("MODE #work +mv alice").await;
    human.until("MODE").await;
    human.until("MODE").await;
    human.send("TOPIC #work :Shared objective").await;
    human.until("TOPIC").await;
    server.shutdown().await.unwrap();
    drop(human);
    drop(alice);
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.send("JOIN #work").await;
    assert_eq!(alice.until("332").await.params[2], "Shared objective");
    alice.send("MODE #work").await;
    assert_eq!(alice.until("324").await.params[2], "+imnt");
    alice.send("PRIVMSG #work :no voice after reconnect").await;
    alice.until("404").await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn optional_direct_messages_are_live_only() {
    let mut fixture = Fixture::new();
    fixture.config.allow_private_messages = true;
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    let mut bob = Peer::login(&server, "bob", true).await;
    alice.send("PRIVMSG bob :permitted direct message").await;
    assert_eq!(
        bob.until("PRIVMSG").await.params[1],
        "permitted direct message"
    );
    bob.send("CHATHISTORY LATEST alice * 10").await;
    assert_eq!(bob.until("FAIL").await.params[1], "INVALID_TARGET");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tls_requires_trust_and_checks_hostname() {
    tls_scenario(false).await;
}

#[tokio::test]
async fn proxy_tls_requires_trust_and_checks_hostname() {
    tls_scenario(true).await;
}

async fn tls_scenario(proxied: bool) {
    let mut fixture = Fixture::new();
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = fixture.dir.path().join("certificate.pem");
    let key_path = fixture.dir.path().join("private-key.pem");
    write_private(&cert_path, certificate.cert.pem().as_bytes()).unwrap();
    write_private(
        &key_path,
        certificate.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    fixture.config.tls = Some(airc::config::Tls {
        certificate: cert_path.clone(),
        private_key: key_path,
    });
    let server = fixture.start().await;
    let (proxy_url, _proxy) = proxy(&server).await;
    let mut config = fixture.client_config(&server, "alice");
    config.proxy = proxied.then_some(proxy_url);
    config.tls = true;
    config.host = "localhost".into();
    assert!(
        client::connect(&config).await.is_err(),
        "untrusted certificate was accepted"
    );
    config.ca_certificate = Some(cert_path);
    let connection = client::connect(&config).await.unwrap();
    drop(connection);
    config.host = "127.0.0.1".into();
    assert!(
        client::connect(&config).await.is_err(),
        "hostname mismatch was accepted"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn client_quit_exits_with_stdin_still_open() {
    use std::process::Stdio;
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let config = fixture.client_config(&server, "alice");
    let path = fixture.dir.path().join("client.toml");
    write_private(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"))
        .args(["--config", path.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    assert!(
        read_line(&mut output, 32768)
            .await
            .unwrap()
            .unwrap()
            .contains("ready")
    );
    let mut input = child.stdin.take().unwrap();
    input
        .write_all(b"{\"id\":1,\"op\":\"quit\"}\n")
        .await
        .unwrap();
    assert!(
        read_line(&mut output, 32768)
            .await
            .unwrap()
            .unwrap()
            .contains("true")
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    drop(input);
    server.shutdown().await.unwrap();
}

async fn ban_list(peer: &mut Peer, mode: &str) -> Vec<Message> {
    peer.send(&format!("MODE #work {mode}")).await;
    let mut entries = Vec::new();
    loop {
        let message = peer.next().await;
        match message.command.as_str() {
            "367" => entries.push(message),
            "368" => return entries,
            error if error.starts_with(['4', '5', '6']) => {
                panic!("ban query failed: {message:?}");
            }
            _ => {}
        }
        assert!(entries.len() <= 100);
    }
}

#[tokio::test]
async fn ban_lists_are_member_readable_operator_mutable_and_bounded() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    let support = human.until("005").await;
    assert!(support.params.contains(&"CHANMODES=bI,,,imnt".into()));
    assert!(support.params.contains(&"MAXLIST=b:100".into()));
    human.join().await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.send("MODE #work b").await;
    alice.until("442").await; // Even an authorized account must join first.
    alice.join().await;
    for mode in ["b", "+b", "-b"] {
        assert!(ban_list(&mut alice, mode).await.is_empty());
    }
    for mode in ["+b", "-b"] {
        alice.send(&format!("MODE #work {mode} *!bob@airc")).await;
        alice.until("482").await;
    }
    human.send("MODE #work +b BoB").await;
    assert_eq!(human.until("MODE").await.params, ["#work", "+b", "bob!*@*"]);
    let entries = ban_list(&mut alice, "b").await;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        &entries[0].params[1..4],
        ["#work", "bob!*@*", "human!human@airc"]
    );
    assert!(entries[0].params[4].parse::<i64>().unwrap() > 0);
    human.send("MODE #work +b BOB!*@*").await; // Duplicate, preserving setter/time.
    let unchanged = ban_list(&mut human, "b").await;
    assert_eq!(unchanged[0].params[1..], entries[0].params[1..]);
    human.send("MODE #work -b BOB").await;
    human.until("MODE").await;
    assert!(ban_list(&mut human, "b").await.is_empty());

    for mask in ["$a:alice".to_owned(), "a".repeat(201), "a!b!c".to_owned()] {
        human.send(&format!("MODE #work +b {mask}")).await;
        human.until("696").await;
    }
    for n in 0..100 {
        human.send(&format!("MODE #work +b absent{n}")).await;
        human.until("MODE").await;
    }
    human.send("MODE #work +b overflow").await;
    human.until("478").await;
    assert_eq!(ban_list(&mut human, "b").await.len(), 100);
    human.send("MODE #work -b absent0").await;
    human.until("MODE").await;
    human.send("MODE #work +b replacement").await;
    human.until("MODE").await;
    assert_eq!(ban_list(&mut human, "b").await.len(), 100);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn bans_enforce_join_speech_and_upload_without_revoking_account_reads() {
    let mut fixture = Fixture::new();
    fixture.config.channels[0].operators.push("alice".into());
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", true).await;
    human.join().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    human.send("MODE #work -o alice").await;
    while human.until("MODE").await.params[1] != "-o" {}
    while alice.until("MODE").await.params[1] != "-o" {}
    let http = reqwest::Client::new();
    let endpoint = format!(
        "http://{}/v2/channels/%23work/artifacts",
        server.artifact_address.unwrap()
    );
    let upload = || raw_upload(&http, &endpoint, "alice", "result.txt", b"test result");
    human.send("MODE #work +b *!alice@airc").await;
    human.until("MODE").await;
    alice.until("MODE").await;
    alice.send("NICK renamed").await;
    alice.until("NICK").await;
    for line in ["PRIVMSG #work :blocked", "@+typing=active TAGMSG #work"] {
        alice.send(line).await;
        alice.until("404").await;
    }
    alice.send("NOTICE #work :silent denial").await;
    alice.send("PING :notice barrier").await;
    assert_eq!(alice.next().await.command, "PONG");
    assert_eq!(upload().await.status(), 403);
    assert!(
        human
            .history("CHATHISTORY LATEST #work * 100")
            .await
            .is_empty()
    );

    // A list ban does not kick existing members. Voice/operator exemptions
    // follow IRC, and the same speaking decision gates HTTP announcements.
    human.send("MODE #work +v renamed").await;
    human.until("MODE").await;
    alice.until("MODE").await;
    alice.send("PRIVMSG #work :voiced").await;
    assert_eq!(alice.until("PRIVMSG").await.params[1], "voiced");
    let response = upload().await;
    assert_eq!(response.status(), 201);
    let value: serde_json::Value = response.json().await.unwrap();
    let url = value["url"].as_str().unwrap();
    human.send("MODE #work -v+o renamed renamed").await;
    human.until("MODE").await;
    human.until("MODE").await;
    alice.until("MODE").await;
    alice.until("MODE").await;
    alice.send("PRIVMSG #work :operator").await;
    loop {
        if alice.until("PRIVMSG").await.params[1] == "operator" {
            break;
        }
    }
    human.send("KICK #work renamed :leave").await;
    human.until("KICK").await;
    alice.until("KICK").await;
    alice.send("JOIN #work").await;
    alice.until("474").await;
    assert_eq!(upload().await.status(), 403);
    assert_eq!(
        http.get(url)
            .basic_auth("alice", Some(TOKEN))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    human.send("MODE #work -b *!ALICE@airc").await;
    human.until("MODE").await;
    alice.join().await;
    alice.send("PRIVMSG #work :allowed again").await;
    assert_eq!(alice.until("PRIVMSG").await.params[1], "allowed again");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ban_metadata_and_removal_survive_restart() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work +b *!alice@airc").await;
    human.until("MODE").await;
    let entries = ban_list(&mut human, "b").await;
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    assert_eq!(ban_list(&mut human, "b").await[0].params, entries[0].params);
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.send("JOIN #work").await;
    alice.until("474").await;
    human.send("MODE #work -b *!alice@airc").await;
    human.until("MODE").await;
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.join().await;
    assert!(ban_list(&mut alice, "b").await.is_empty());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn schema_one_migrates_without_losing_state_and_newer_versions_are_refused() {
    let fixture = Fixture::new();
    let database = &fixture.config.database;
    {
        // Original schema, before the ban table existed.
        let db = rusqlite::Connection::open(database).unwrap();
        db.execute_batch(
            "CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, channel TEXT NOT NULL, time TEXT NOT NULL, message TEXT NOT NULL);
             CREATE TABLE channels (name TEXT PRIMARY KEY, moderated INTEGER NOT NULL, topic TEXT NOT NULL DEFAULT '');
             CREATE TABLE artifacts (id TEXT PRIMARY KEY, channel TEXT NOT NULL, filename TEXT NOT NULL, data BLOB NOT NULL, time TEXT NOT NULL);
             INSERT INTO channels VALUES ('#work', 1, 'retained topic');
             PRAGMA user_version=1;"
        ).unwrap();
        let time = chrono::Utc::now().to_rfc3339();
        let mut message = Message::new("PRIVMSG", ["#work", "retained message"]);
        message.prefix = Some("alice!alice@airc".into());
        message.tags.insert("msgid".into(), "old-message".into());
        message.tags.insert("time".into(), time.clone());
        db.execute(
            "INSERT INTO messages(id,channel,time,message) VALUES ('old-message','#work',?1,?2)",
            rusqlite::params![time, serde_json::to_string(&message).unwrap()],
        )
        .unwrap();
        db.execute("INSERT INTO artifacts VALUES ('12345678-1234-4234-8234-123456789012','#work','old.txt',?1,?2)", rusqlite::params![b"retained bytes", time]).unwrap();
    }
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", true).await;
    human.send("JOIN #work").await;
    assert_eq!(human.until("332").await.params[2], "retained topic");
    human.until("366").await;
    human.send("MODE #work").await;
    assert_eq!(human.until("324").await.params[2], "+imnt");
    let messages = human.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(messages[0].params[1], "retained message");
    assert_eq!(messages[0].tags["msgid"], "old-message");
    let url = format!(
        "http://{}/v1/artifacts/12345678-1234-4234-8234-123456789012",
        server.artifact_address.unwrap()
    );
    let artifact = reqwest::Client::new()
        .get(url)
        .basic_auth("alice", Some(TOKEN))
        .send()
        .await
        .unwrap();
    assert_eq!(artifact.status(), 200);
    assert_eq!(artifact.bytes().await.unwrap(), "retained bytes");
    assert!(ban_list(&mut human, "b").await.is_empty());
    server.shutdown().await.unwrap();
    {
        let db = rusqlite::Connection::open(database).unwrap();
        assert_eq!(
            db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            12
        );
        db.execute_batch("PRAGMA user_version=13;").unwrap();
    }
    let error = server::start(fixture.config.clone())
        .await
        .err()
        .expect("newer schema was accepted");
    assert!(error.to_string().contains("schema is newer"), "{error:#}");
    let db = rusqlite::Connection::open(database).unwrap();
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        13
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

const MULTILINE_CAPS: &str =
    "message-tags server-time batch echo-message account-tag draft/chathistory draft/multiline";

/// Collect one draft/multiline batch after its opening BATCH, returning the
/// opener and the combined text with each line's concat flag.
async fn multiline_batch(peer: &mut Peer, open: Message) -> (Message, String, Vec<bool>) {
    assert_eq!(open.params[1], "draft/multiline", "{open:?}");
    let reference = open.params[0].strip_prefix('+').unwrap().to_owned();
    let mut text = String::new();
    let mut concat = Vec::new();
    loop {
        let m = peer.next().await;
        if m.command == "BATCH" {
            assert_eq!(m.params[0], format!("-{reference}"));
            return (open, text, concat);
        }
        assert_eq!(m.tags["batch"], reference);
        assert!(!m.tags.contains_key("msgid"), "lines carry no msgid");
        let joined = m.tags.contains_key("draft/multiline-concat");
        if !concat.is_empty() && !joined {
            text.push('\n');
        }
        text.push_str(&m.params[1]);
        concat.push(joined);
    }
}

async fn send_batch(peer: &mut Peer, reference: &str, lines: &[&str]) {
    peer.send(&format!(
        "@+reply=r1 BATCH +{reference} draft/multiline #work"
    ))
    .await;
    for line in lines {
        peer.send(line).await;
    }
    peer.send(&format!("BATCH -{reference}")).await;
}

#[tokio::test]
async fn multiline_batches_deliver_one_message_with_fallback_history_and_restart() {
    let mut fixture = Fixture::new();
    fixture.config.limits.multiline_lines = 8;
    let server = fixture.start().await;
    let mut alice = Peer::open(&server).await;
    alice.send("CAP LS 302").await;
    let offered = alice.until("CAP").await;
    assert!(
        offered.params[2]
            .split(' ')
            .any(|cap| cap == "draft/multiline=max-bytes=65536,max-lines=8"),
        "{offered:?}"
    );
    drop(alice);
    let mut alice = Peer::login_caps(&server, "alice", Some(MULTILINE_CAPS)).await;
    let mut bob = Peer::login(&server, "bob", true).await;
    alice.join().await;
    bob.join().await;
    send_batch(
        &mut alice,
        "a1",
        &[
            "@batch=a1 PRIVMSG #work :hello",
            "@batch=a1 PRIVMSG #work :",
            "@batch=a1 PRIVMSG #work :how is ",
            "@batch=a1;draft/multiline-concat PRIVMSG #work :everyone? ```code```",
        ],
    )
    .await;
    let expected = "hello\n\nhow is everyone? ```code```";
    let open = alice.until("BATCH").await;
    let (open, text, concat) = multiline_batch(&mut alice, open).await;
    assert_eq!(text, expected);
    assert_eq!(concat, [false, false, false, true]);
    assert_eq!(open.tags["account"], "alice");
    assert_eq!(open.tags["+reply"], "r1");
    assert_eq!(open.prefix.as_deref(), Some("alice!alice@airc"));
    let msgid = open.tags["msgid"].clone();
    // Fallback: component lines without blanks; only the first carries the msgid.
    let first = bob.until("PRIVMSG").await;
    assert_eq!(first.params[1], "hello");
    assert_eq!(first.tags["msgid"], msgid);
    assert_eq!(first.tags["+reply"], "r1");
    for part in ["how is ", "everyone? ```code```"] {
        let next = bob.next().await;
        assert_eq!(next.params[1], part);
        assert_eq!(next.tags["account"], "alice");
        assert!(!next.tags.contains_key("msgid") && !next.tags.contains_key("+reply"));
    }
    // History keeps one logical record: nested for multiline clients, lines otherwise.
    alice.send("CHATHISTORY LATEST #work * 10").await;
    let outer = alice.until("BATCH").await;
    assert_eq!(outer.params[1], "chathistory");
    let parent = outer.params[0].strip_prefix('+').unwrap().to_owned();
    let nested = alice.next().await;
    assert_eq!(nested.tags["batch"], parent);
    let (nested, text, _) = multiline_batch(&mut alice, nested).await;
    assert_eq!(
        (nested.tags["msgid"].as_str(), text.as_str()),
        (msgid.as_str(), expected)
    );
    assert_eq!(alice.next().await.params[0], format!("-{parent}"));
    // Stored history is re-split into relay-sized lines, not the live composition.
    let history = bob.history("CHATHISTORY LATEST #work * 10").await;
    assert_eq!(
        history
            .iter()
            .map(|m| m.params[1].as_str())
            .collect::<Vec<_>>(),
        ["hello", "how is everyone? ```code```"]
    );
    assert_eq!(history[0].tags["msgid"], msgid);
    assert!(!history[1].tags.contains_key("msgid"));
    server.shutdown().await.unwrap();
    drop((alice, bob));
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(&server, "alice", Some(MULTILINE_CAPS)).await;
    alice.join().await;
    alice.send("CHATHISTORY LATEST #work * 10").await;
    alice.until("BATCH").await;
    let nested = alice.next().await;
    let (_, text, _) = multiline_batch(&mut alice, nested).await;
    assert_eq!(text, expected, "restart keeps the logical message");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_interrupted_or_unauthorized_batches_are_never_delivered() {
    let mut fixture = Fixture::new();
    fixture.config.limits.multiline_lines = 3;
    fixture.config.limits.multiline_bytes = 1024;
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(&server, "alice", Some(MULTILINE_CAPS)).await;
    let mut bob = Peer::login(&server, "bob", true).await;
    let mut human = Peer::login(&server, "human", true).await;
    for peer in [&mut alice, &mut bob, &mut human] {
        peer.join().await;
    }
    let long = "x".repeat(400);
    let cases: Vec<(Vec<String>, &str)> = vec![
        (
            vec!["@batch=b PRIVMSG #other :x".into()],
            "MULTILINE_INVALID_TARGET #work #other",
        ),
        (
            vec![
                "@batch=b PRIVMSG #work :x".into(),
                "@batch=b NOTICE #work :y".into(),
            ],
            "MULTILINE_INVALID",
        ),
        (
            vec![
                "@batch=b PRIVMSG #work :x".into(),
                "@batch=b;draft/multiline-concat PRIVMSG #work :".into(),
            ],
            "MULTILINE_INVALID",
        ),
        (
            vec![
                "@batch=b PRIVMSG #work :".into(),
                "@batch=b PRIVMSG #work :".into(),
            ],
            "MULTILINE_INVALID",
        ),
        (
            vec!["@batch=b;+reply=x PRIVMSG #work :x".into()],
            "MULTILINE_INVALID",
        ),
        (
            (0..4)
                .map(|n| format!("@batch=b PRIVMSG #work :{n}"))
                .collect(),
            "MULTILINE_MAX_LINES 3",
        ),
        (
            (0..3)
                .map(|_| format!("@batch=b PRIVMSG #work :{long}"))
                .collect(),
            "MULTILINE_MAX_BYTES 1024",
        ),
        (
            vec!["@batch=b PRIVMSG #work :x".into(), "JOIN #work".into()],
            "MULTILINE_INVALID",
        ),
        (
            vec![
                "@batch=b PRIVMSG #work :x".into(),
                "BATCH +c draft/multiline #work".into(),
                "@batch=c PRIVMSG #work :y".into(),
                "BATCH -c".into(),
            ],
            "MULTILINE_INVALID",
        ),
    ];
    for (n, (lines, expected)) in cases.iter().enumerate() {
        alice.send("BATCH +b draft/multiline #work").await;
        for line in lines {
            alice.send(line).await;
        }
        alice.send("BATCH -b").await;
        alice.send(&format!("PING :case{n}")).await;
        let fail = alice.until("FAIL").await;
        assert_eq!(
            fail.params[1..fail.params.len() - 1].join(" "),
            *expected,
            "case {n}: {fail:?}"
        );
        let pong = alice.until("PONG").await;
        assert_eq!(
            pong.params[1],
            format!("case{n}"),
            "one FAIL per invalid batch"
        );
    }
    for (line, expected) in [
        ("@batch=zz PRIVMSG #work :orphan", "MULTILINE_INVALID"),
        ("BATCH +t vendor/other #work", "UNKNOWN_TYPE t vendor/other"),
        ("BATCH +bad_ref draft/multiline #work", "INVALID_REFTAG *"),
        (
            "@batch=p BATCH +n draft/multiline #work",
            "MULTILINE_INVALID",
        ),
    ] {
        alice.send(line).await;
        let fail = alice.until("FAIL").await;
        assert_eq!(fail.params[1..fail.params.len() - 1].join(" "), expected);
    }
    // Opener metadata over the relay budget is a batch error, even for NOTICE.
    let tags = "a".repeat(1100);
    for command in ["PRIVMSG", "NOTICE"] {
        alice
            .send(&format!("@+x={tags} BATCH +big draft/multiline #work"))
            .await;
        alice
            .send(&format!("@batch=big {command} #work :first"))
            .await;
        alice
            .send(&format!("@batch=big {command} #work :second"))
            .await;
        alice.send("BATCH -big").await;
        let fail = alice.until("FAIL").await;
        assert_eq!(
            fail.params[1..].join(" "),
            "MULTILINE_INVALID Tags too long",
            "{command}"
        );
    }
    // Lines of a rejected batch, including a non-negotiated sender's, stay silent.
    bob.send("BATCH +q draft/multiline #work").await;
    assert_eq!(bob.until("FAIL").await.params[1], "MULTILINE_INVALID");
    bob.send("@batch=q PRIVMSG #work :not delivered").await;
    bob.send("BATCH -q").await;
    bob.send("PING :quiet").await;
    assert_eq!(bob.until("PONG").await.params[1], "quiet");
    // Permission is checked when the batch closes; PING may interleave.
    alice.send("BATCH +m draft/multiline #work").await;
    alice.send("@batch=m PRIVMSG #work :line one").await;
    human.send("MODE #work +m").await;
    human.until("MODE").await;
    alice.until("MODE").await;
    alice.send("PING :kept").await;
    assert_eq!(alice.until("PONG").await.params[1], "kept");
    alice.send("@batch=m PRIVMSG #work :line two").await;
    alice.send("BATCH -m").await;
    let fail = alice.until("FAIL").await;
    assert_eq!(
        fail.params[1..].join(" "),
        "MULTILINE_INVALID Cannot send to channel",
        "close-time denial keeps batch context"
    );
    human.send("MODE #work -m").await;
    alice.until("MODE").await;
    send_batch(
        &mut alice,
        "ok",
        &[
            "@batch=ok PRIVMSG #work :first",
            "@batch=ok PRIVMSG #work :second",
        ],
    )
    .await;
    let open = alice.until("BATCH").await;
    assert_eq!(multiline_batch(&mut alice, open).await.1, "first\nsecond");
    // The observer saw only the mode changes and the one valid message.
    let mut seen = Vec::new();
    while seen.len() < 2 {
        let m = bob.next().await;
        if m.command == "PRIVMSG" {
            seen.push(m.params[1].clone());
        }
    }
    assert_eq!(seen, ["first", "second"]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn history_pages_are_byte_bounded_and_page_on_without_loss() {
    let mut fixture = Fixture::new();
    fixture.config.limits.multiline_lines = 200;
    fixture.config.limits.history_page_bytes = 64 * 1024;
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(&server, "alice", Some(MULTILINE_CAPS)).await;
    alice.join().await;
    let line = "y".repeat(300);
    let mut ids = Vec::new();
    for reference in ["l1", "l2", "l3"] {
        alice
            .send(&format!("BATCH +{reference} draft/multiline #work"))
            .await;
        for _ in 0..140 {
            alice
                .send(&format!("@batch={reference} PRIVMSG #work :{line}"))
                .await;
        }
        alice.send(&format!("BATCH -{reference}")).await;
        let open = alice.until("BATCH").await;
        let (open, text, _) = multiline_batch(&mut alice, open).await;
        assert_eq!(text.len(), 140 * 300 + 139);
        ids.push(open.tags["msgid"].clone());
    }
    // One 42 KB message fits a 64 KiB page: each page keeps the row nearest its
    // reference, including the AROUND anchor, so paging on never skips one.
    for (request, expected) in [
        ("CHATHISTORY LATEST #work * 10".to_string(), &ids[2]),
        (
            format!("CHATHISTORY BEFORE #work msgid={} 10", ids[2]),
            &ids[1],
        ),
        (
            format!("CHATHISTORY AFTER #work msgid={} 10", ids[0]),
            &ids[1],
        ),
        (
            format!("CHATHISTORY AROUND #work msgid={} 3", ids[1]),
            &ids[1],
        ),
        (
            format!(
                "CHATHISTORY BETWEEN #work msgid={} msgid={} 10",
                ids[0], ids[2]
            ),
            &ids[1],
        ),
        (
            format!(
                "CHATHISTORY BETWEEN #work msgid={} msgid={} 10",
                ids[2], ids[0]
            ),
            &ids[1],
        ),
    ] {
        alice.send(&request).await;
        alice.until("BATCH").await;
        let mut found = Vec::new();
        loop {
            let m = alice.next().await;
            if m.command == "BATCH" && m.params[0].starts_with('-') {
                break;
            }
            if m.command == "BATCH" && m.params[0].starts_with('+') {
                found.push(m.tags["msgid"].clone());
                multiline_batch(&mut alice, m).await;
            }
        }
        assert_eq!(
            found.as_slice(),
            std::slice::from_ref(expected),
            "{request}"
        );
    }
    server.shutdown().await.unwrap();
}

impl Peer {
    // An ordered protocol barrier, without timing-based absence assertions.
    async fn through_pong(&mut self, label: &str) -> Vec<Message> {
        self.send(&format!("PING :{label}")).await;
        let mut messages = Vec::new();
        loop {
            let message = self.next().await;
            if message.command == "PONG" && message.params.last().is_some_and(|text| text == label)
            {
                return messages;
            }
            messages.push(message);
        }
    }
}

#[tokio::test]
async fn explicit_away_notifies_shared_capable_peers_and_supplies_roster_facts() {
    let mut f = Fixture::new();
    f.config.allow_private_messages = true;
    f.config.channels.push(Channel {
        name: "#second".into(),
        members: Some(vec!["human".into(), "alice".into()]),
        operators: vec!["human".into()],
        moderated: false,
        ..Channel::default()
    });
    let server = f.start().await;
    let mut human = Peer::login_caps(&server, "human", Some("away-notify")).await;
    let mut alice = Peer::login_caps(&server, "alice", Some("away-notify")).await;
    let mut bob = Peer::login(&server, "bob", false).await;
    let mut outsider = Peer::login_caps(&server, "outsider", Some("away-notify")).await;
    human.join().await;
    bob.join().await;
    alice.send("AWAY :explicit before joining").await;
    alice.until("306").await;
    assert!(
        !human
            .through_pong("before-join")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    alice.join().await;
    let joined = human.through_pong("joined").await;
    let away = joined.iter().find(|m| m.command == "AWAY").unwrap();
    assert_eq!(away.params, ["explicit before joining"]);
    assert_eq!(away.prefix.as_deref(), Some("alice!alice@airc"));
    assert!(
        !alice
            .through_pong("not-self")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    assert!(
        !bob.through_pong("legacy")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    assert!(
        !outsider
            .through_pong("outsider")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    human.send("JOIN #second").await;
    human.until("366").await;
    alice.send("JOIN #second").await;
    alice.until("366").await;
    human.through_pong("drain-second").await;

    // Bound/truncate a UTF-8 reason without splitting a scalar; shared-channel
    // overlap delivers one change, not one per common channel.
    alice.send(&format!("AWAY :a{}", "é".repeat(100))).await;
    alice.until("306").await;
    let updates = human.through_pong("changed").await;
    let updates: Vec<_> = updates.iter().filter(|m| m.command == "AWAY").collect();
    assert_eq!(updates.len(), 1);
    let reason = format!("a{}", "é".repeat(99));
    assert_eq!(updates[0].params.as_slice(), std::slice::from_ref(&reason));
    alice.send(&format!("AWAY :{reason}")).await;
    alice.until("306").await;
    assert!(
        !human
            .through_pong("unchanged")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    human.send("MODE #work +v alice").await;
    human.until("MODE").await;
    human.send("WHO #work").await;
    let roster = human.through_pong("who").await;
    assert!(
        roster
            .iter()
            .any(|m| m.command == "352" && m.params[5] == "alice" && m.params[6] == "G+")
    );
    assert!(
        roster
            .iter()
            .any(|m| m.command == "352" && m.params[5] == "human" && m.params[6] == "H@")
    );
    outsider.send("WHO #work").await;
    assert!(
        !outsider
            .through_pong("hidden")
            .await
            .iter()
            .any(|m| m.command == "352")
    );
    human.send("WHOIS ALICE").await;
    assert_eq!(human.until("301").await.params, ["human", "alice", &reason]);
    human.until("318").await;
    human.send("USERHOST ALICE").await;
    assert_eq!(human.until("302").await.params[1], "alice=-alice@airc");
    human.send("PRIVMSG alice :still delivers while away").await;
    human.until("301").await;
    assert_eq!(
        alice.until("PRIVMSG").await.params[1],
        "still delivers while away"
    );
    human.send("NOTICE alice :quiet notice").await;
    assert_eq!(alice.until("NOTICE").await.params[1], "quiet notice");
    assert!(
        !human
            .through_pong("notice-silent")
            .await
            .iter()
            .any(|m| m.command == "301")
    );

    alice.send("AWAY").await;
    alice.until("305").await;
    assert!(human.until("AWAY").await.params.is_empty());
    human.send("WHO #work").await;
    assert!(
        human
            .through_pong("back-who")
            .await
            .iter()
            .any(|m| m.command == "352" && m.params[5] == "alice" && m.params[6] == "H+")
    );
    human.send("USERHOST alice").await;
    assert_eq!(human.until("302").await.params[1], "alice=+alice@airc");
    alice.send("AWAY :").await;
    alice.until("305").await;
    assert!(
        !human
            .through_pong("already-back")
            .await
            .iter()
            .any(|m| m.command == "AWAY")
    );
    // Reconnects are new sessions, never restoration of an account's claim.
    alice.send("AWAY :before disconnect").await;
    alice.until("306").await;
    alice.send("QUIT :done").await;
    human.until("QUIT").await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.join().await;
    human.send("WHOIS alice").await;
    assert!(
        !human
            .through_pong("new-session")
            .await
            .iter()
            .any(|m| m.command == "301")
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn away_keeps_registration_private_message_policy_and_notice_silence() {
    let f = Fixture::new();
    let server = f.start().await;
    let mut unauthenticated = Peer::open(&server).await;
    unauthenticated.send("AWAY :not registered").await;
    unauthenticated.until("451").await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.send("AWAY :explicit claim").await;
    alice.until("306").await;
    let mut human = Peer::login(&server, "human", false).await;
    human.send("PRIVMSG alice :denied").await;
    let denied = human.through_pong("private-denied").await;
    assert!(denied.iter().any(|m| m.command == "404"));
    assert!(!denied.iter().any(|m| m.command == "301"));
    human.send("NOTICE alice :also denied").await;
    assert!(
        !human
            .through_pong("denied")
            .await
            .iter()
            .any(|m| m.command == "301" || m.command == "404")
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn artifact_tags_cannot_be_forged_in_messages_or_multiline() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(&server, "alice", Some("message-tags server-time batch echo-message account-tag draft/chathistory draft/multiline")).await;
    alice.join().await;
    let id = "12345678-1234-4234-8234-123456789012";
    let tags = format!(
        "airc-artifact={id};airc-artifact-name=fake.png;airc-artifact-bytes=1;airc-artifact-sha256={};+airc-artifact={id}",
        "a".repeat(64)
    );
    let body = format!("Artifact fake.png (1 bytes): http://airc.local/v1/artifacts/{id}");
    for command in ["PRIVMSG", "NOTICE", "TAGMSG"] {
        let text = if command == "TAGMSG" {
            String::new()
        } else {
            format!(" :{body}")
        };
        alice.send(&format!("@{tags} {command} #work{text}")).await;
        let message = alice.until(command).await;
        assert!(
            message
                .tags
                .keys()
                .all(|key| !key.starts_with("airc-artifact"))
        );
        assert_eq!(message.tags["+airc-artifact"], id);
    }
    alice
        .send(&format!("@{tags} BATCH +forged draft/multiline #work"))
        .await;
    alice
        .send(&format!("@batch=forged PRIVMSG #work :{body}"))
        .await;
    alice.send("@batch=forged PRIVMSG #work :second line").await;
    alice.send("BATCH -forged").await;
    let opener = alice.until("BATCH").await;
    assert!(
        opener
            .tags
            .keys()
            .all(|key| !key.starts_with("airc-artifact"))
    );
    assert_eq!(opener.tags["+airc-artifact"], id);
    let part = alice.until("PRIVMSG").await;
    assert!(
        part.tags
            .keys()
            .all(|key| !key.starts_with("airc-artifact"))
    );
    alice.until("BATCH").await;
    // Forged tags on the data frames are invalid, and commit no message.
    alice.send("BATCH +bad draft/multiline #work").await;
    alice
        .send(&format!("@batch=bad;{tags} PRIVMSG #work :forged frame"))
        .await;
    alice.until("FAIL").await;
    alice.send("BATCH -bad").await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    let history = bob.history("CHATHISTORY LATEST #work * 100").await;
    assert!(
        history
            .iter()
            .any(|m| m.params.last().is_some_and(|text| text == "second line"))
    );
    assert!(
        history
            .iter()
            .all(|m| m.tags.keys().all(|key| !key.starts_with("airc-artifact")))
    );
    assert!(
        history
            .iter()
            .all(|m| m.params.last().is_none_or(|body| body != "forged frame"))
    );
    server.shutdown().await.unwrap();
}

async fn artifact_cli(args: &[&str], input: &[u8]) -> std::process::Output {
    let state = tempfile::tempdir().unwrap();
    artifact_cli_with_state(&state.path().join("airc-state"), args, input).await
}

async fn artifact_cli_with_state(
    state: &std::path::Path,
    args: &[&str],
    input: &[u8],
) -> std::process::Output {
    run_artifact(artifact_process(state, args), input).await
}

fn artifact_process(state: &std::path::Path, args: &[&str]) -> tokio::process::Command {
    use std::process::Stdio;
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_airc"));
    command
        .env("XDG_STATE_HOME", state)
        .env_remove("YOLOCTL_CHAT_CONFIG")
        .env_remove("AIRC_UPLOAD_BACKEND")
        .env_remove("AIRC_UPLOAD_SPACE")
        .env_remove("AIRC_UPLOAD_SERVER_STATE")
        .env_remove("AIRC_UPLOAD_SERVER_BOX")
        .args(["artifact"])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

async fn run_artifact(mut command: tokio::process::Command, input: &[u8]) -> std::process::Output {
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(input).await.unwrap();
    drop(stdin);
    tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn artifact_expectations_reject_size_and_digest_before_begin() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let fixture = Fixture::new();
    let token = fixture.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let observed = requests.clone();
    let service = tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/v2/channels/{channel}/artifacts/begin",
            axum::routing::post(move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }
            }),
        );
        axum::serve(socket, app).await.unwrap();
    });
    let config_file = fixture.dir.path().join("client.toml");
    std::fs::write(&config_file, format!(
        "host='127.0.0.1'\nport=1\ntls=false\naccount='alice'\nnick='alice'\ntoken_file='{}'\nartifact_url='http://{address}'\n",
        token.display()
    )).unwrap();
    let args = [
        "upload",
        "--config",
        config_file.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "input.txt",
        "--stdin",
        "--report-failure",
    ];
    let wrong = "0".repeat(64);
    for (flag, expected) in [("--expect-bytes", "5"), ("--expect-sha256", wrong.as_str())] {
        let mut command = args.to_vec();
        command.extend([flag, expected]);
        let result = artifact_cli(&command, b"test").await;
        assert!(!result.status.success());
        assert_eq!(
            result.stderr,
            b"Upload input does not match the expected size or SHA-256. No file was sent. Correct the input or the expected value.\n"
        );
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["phase"], "input");
        assert_eq!(requests.load(Ordering::SeqCst), 0);
    }
    let digest = airc::config::token_hash_bytes(b"test");
    let mut command = args.to_vec();
    command.extend(["--expect-bytes", "4", "--expect-sha256", &digest]);
    let result = artifact_cli(&command, b"test").await;
    assert!(!result.status.success());
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["phase"], "begin");
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    service.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn unattended_upload_diagnostics_use_the_opened_config_and_launcher_backend() {
    use std::{
        ffi::OsStr,
        os::unix::{ffi::OsStrExt, fs::symlink},
        path::Path,
    };

    struct Case<'a> {
        config: &'a Path,
        managed: Option<&'a Path>,
        backend: Option<&'a str>,
        space: Option<&'a OsStr>,
        stale_health: Option<&'a str>,
        advice: &'a str,
    }

    const NAMED: &str =
        "Ask the person on the host to run yoloctl chat ensure --restart --space dev.one.";
    const PLACEHOLDER: &str = "Ask the person on the host to run yoloctl chat ensure --restart --space SPACE for the affected space.";
    const STANDALONE: &str =
        "Ask the server operator to restart aircd with its existing server configuration.";

    let fixture = Fixture::new();
    let token = fixture.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    let managed_config = fixture.dir.path().join("managed.toml");
    let standalone_config = fixture.dir.path().join("standalone.toml");
    let alias = fixture.dir.path().join("alias.toml");
    let broken_alias = fixture.dir.path().join("broken.toml");
    let contents = format!(
        "unix='{}'\nartifact_unix='{}'\naccount='alice'\nnick='alice'\ntoken_file='{}'\n",
        fixture.dir.path().join("irc.sock").display(),
        fixture.dir.path().join("missing-http.sock").display(),
        token.display(),
    );
    for config in [&managed_config, &standalone_config] {
        write_private(config, contents.as_bytes()).unwrap();
    }
    symlink(&managed_config, &alias).unwrap();
    symlink("missing.toml", &broken_alias).unwrap();
    let longest = format!("Dev._-{}.", "A".repeat(56));
    let too_long = format!("{longest}a");
    assert_eq!(longest.len(), 63);
    let longest_advice = format!(
        "Ask the person on the host to run yoloctl chat ensure --restart --space {longest}."
    );
    let named = Case {
        config: &managed_config,
        managed: Some(&managed_config),
        backend: Some("vm-service"),
        space: Some(OsStr::new("dev.one")),
        stale_health: None,
        advice: NAMED,
    };
    let mut cases = vec![
        Case { ..named },
        Case {
            managed: Some(&alias),
            ..named
        },
        Case {
            space: Some(OsStr::new("1")),
            advice: "Ask the person on the host to run yoloctl chat ensure --restart --space 1.",
            ..named
        },
        Case {
            space: Some(OsStr::new(&longest)),
            advice: &longest_advice,
            ..named
        },
        Case {
            config: &standalone_config,
            advice: STANDALONE,
            ..named
        },
        Case {
            managed: None,
            advice: STANDALONE,
            ..named
        },
        Case {
            managed: Some(&broken_alias),
            advice: STANDALONE,
            ..named
        },
    ];
    cases.extend(
        [
            "stopped", "missing", "inactive", "failed", "active", "unknown",
        ]
        .map(|health| Case {
            stale_health: Some(health),
            ..named
        }),
    );
    cases.extend(
        [
            None,
            Some(OsStr::new("")),
            Some(OsStr::from_bytes(b"dev.\xff")),
            Some(OsStr::new(&too_long)),
            Some(OsStr::new("-dev")),
            Some(OsStr::new("dev/one")),
            Some(OsStr::new("dev\none")),
            Some(OsStr::new("dev$(one)")),
        ]
        .map(|space| Case {
            space,
            advice: PLACEHOLDER,
            ..named
        }),
    );
    cases.extend([None, Some("unknown"), Some("box")].map(|backend| Case {
        backend,
        stale_health: Some("stopped"),
        advice: PLACEHOLDER,
        ..named
    }));

    let state = fixture.dir.path().join("state");
    for case in cases {
        let mut command = artifact_process(
            &state,
            &[
                "upload",
                "--config",
                case.config.to_str().unwrap(),
                "--channel",
                "#work",
                "--name",
                "input.txt",
                "--stdin",
                "--report-failure",
            ],
        );
        if let Some(managed) = case.managed {
            command.env("YOLOCTL_CHAT_CONFIG", managed);
        }
        if let Some(backend) = case.backend {
            command.env("AIRC_UPLOAD_BACKEND", backend);
        }
        if let Some(space) = case.space {
            command.env("AIRC_UPLOAD_SPACE", space);
        }
        if let Some(health) = case.stale_health {
            command
                .env("AIRC_UPLOAD_SERVER_STATE", health)
                .env("AIRC_UPLOAD_SERVER_BOX", "chat");
        }
        let output = run_artifact(command, b"test").await;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            output.stderr,
            format!(
                "The chat server isn't responding. No file was sent.\n{}\n",
                case.advice
            )
            .as_bytes()
        );
        assert!(output.stdout.len() <= 1024 && output.stdout.ends_with(b"\n"));
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            report,
            serde_json::json!({"kind":"no_answer", "phase":"begin", "upload_id":null,
                "status":null, "code":null, "msgid":null})
        );
    }
}

#[tokio::test]
async fn artifact_cli_uses_http_only_and_exclusive_private_destination() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let config = fixture.client_config(&server, "alice");
    let path = fixture.dir.path().join("client.toml");
    write_private(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
    let upload = [
        "upload",
        "--config",
        path.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "input.png",
        "--stdin",
    ];
    let denied = artifact_cli(&upload, b"raw\x00bytes\n").await;
    assert!(!denied.status.success());
    assert!(denied.stdout.is_empty());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("403"));
    // Same config/nick as an existing connection: any second IRC registration
    // would collide. Artifact operations must leave it connected and joined.
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let output = artifact_cli(&upload, b"raw\x00bytes\n").await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["bytes"], 10);
    let announcement = alice.until("PRIVMSG").await;
    assert_eq!(announcement.tags["airc-artifact"], result["id"]);
    let destination = fixture.dir.path().join("download.png");
    let download = [
        "download",
        "--config",
        path.to_str().unwrap(),
        result["id"].as_str().unwrap(),
        destination.to_str().unwrap(),
    ];
    let output = artifact_cli(&download, b"").await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let downloaded: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(downloaded["filename"], "input.png");
    assert_eq!(downloaded["sha256"], result["sha256"]);
    assert_eq!(std::fs::read(&destination).unwrap(), b"raw\x00bytes\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let link = fixture.dir.path().join("link.png");
        std::os::unix::fs::symlink(&destination, &link).unwrap();
        let failure = artifact_cli(
            &[
                "download",
                "--config",
                path.to_str().unwrap(),
                result["id"].as_str().unwrap(),
                link.to_str().unwrap(),
            ],
            b"",
        )
        .await;
        assert!(!failure.status.success());
    }
    assert!(!artifact_cli(&download, b"").await.status.success());
    assert!(
        !artifact_cli(
            &[
                "download",
                "--config",
                path.to_str().unwrap(),
                "http://arbitrary.invalid/file",
                destination.to_str().unwrap()
            ],
            b""
        )
        .await
        .status
        .success()
    );
    assert!(!artifact_cli(&upload, &[0; 33]).await.status.success());
    // The client reads at most the local ceiling plus one sentinel byte.
    assert!(
        !artifact_cli(&upload, &vec![0; client::MAX_ARTIFACT_BYTES + 1])
            .await
            .status
            .success()
    );
    alice.send("PING :still-connected").await;
    alice.until("PONG").await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn upload_https_connect_verifies_tls_and_transfers_the_file_once() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let certificate_path = fixture.dir.path().join("certificate.pem");
    let key_path = fixture.dir.path().join("private-key.pem");
    write_private(&certificate_path, certificate.cert.pem().as_bytes()).unwrap();
    write_private(
        &key_path,
        certificate.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    let tls = airc::transport::acceptor(&airc::config::Tls {
        certificate: certificate_path.clone(),
        private_key: key_path,
    })
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let upstream = server.artifact_address.unwrap();
    let puts = Arc::new(AtomicUsize::new(0));
    let counted = puts.clone();
    let tls_task = Proxy(tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let stream = accepted.unwrap().0;
                    let acceptor = tls.clone();
                    let counted = counted.clone();
                    clients.spawn(async move {
                        let Ok(mut stream) = acceptor.accept(stream).await else { return };
                        let mut header = Vec::new();
                        while !header.ends_with(b"\r\n\r\n") {
                            header.push(stream.read_u8().await.unwrap());
                            assert!(header.len() < 8192);
                        }
                        if header.starts_with(b"PUT ") {
                            counted.fetch_add(1, Ordering::SeqCst);
                        }
                        let mut backend = TcpStream::connect(upstream).await.unwrap();
                        backend.write_all(&header).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut stream, &mut backend).await;
                    });
                }
                Some(client) = clients.join_next(), if !clients.is_empty() => client.unwrap(),
            }
        }
    }));
    let (proxy_url, _proxy) = proxy_ports(server.address.unwrap(), endpoint).await;
    let config_file = fixture.dir.path().join("tls-artifact-client.toml");
    let mut config = fixture.client_config(&server, "alice");
    config.proxy = Some(proxy_url);
    config.artifact_url = Some(format!("https://localhost:{}", endpoint.port()));
    let args = [
        "upload",
        "--config",
        config_file.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "tls.txt",
        "--stdin",
    ];
    std::fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
    let untrusted = artifact_cli(&args, b"tls").await;
    assert!(!untrusted.status.success());
    assert_eq!(puts.load(Ordering::SeqCst), 0);
    config.ca_certificate = Some(certificate_path);
    config.artifact_url = Some(format!("https://127.0.0.1:{}", endpoint.port()));
    std::fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
    let wrong_name = artifact_cli(&args, b"tls").await;
    assert!(!wrong_name.status.success());
    assert_eq!(puts.load(Ordering::SeqCst), 0);
    config.artifact_url = Some(format!("https://localhost:{}", endpoint.port()));
    std::fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
    let success = artifact_cli(&args, b"tls").await;
    assert!(
        success.status.success(),
        "{}",
        String::from_utf8_lossy(&success.stderr)
    );
    assert_eq!(puts.load(Ordering::SeqCst), 1);
    let echo = alice.until("PRIVMSG").await;
    let result: serde_json::Value = serde_json::from_slice(&success.stdout).unwrap();
    assert_eq!(echo.tags["msgid"], result["msgid"]);
    drop(tls_task);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn artifact_cli_reports_unavailable_only_when_requested() {
    use axum::{Router, body::Body, http::Response, routing::get};

    for (status, report_unavailable) in [
        (404, false),
        (404, true),
        (401, true),
        (503, true),
        (200, true),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/v1/artifacts/{id}",
            get(move || async move {
                Response::builder()
                    .status(status)
                    .header("Content-Disposition", "attachment; filename=\"empty.txt\"")
                    .body(Body::empty())
                    .unwrap()
            }),
        );
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let fixture = Fixture::new();
        let token = fixture.dir.path().join("token");
        write_private(&token, TOKEN.as_bytes()).unwrap();
        let config = fixture.dir.path().join("client.toml");
        let settings = format!(
            "host = '127.0.0.1'\nport = 1\ntls = false\naccount = 'alice'\nnick = 'alice'\ntoken_file = '{}'\nartifact_url = 'http://{endpoint}'\n",
            token.display()
        );
        write_private(&config, settings.as_bytes()).unwrap();
        let destination = fixture.dir.path().join("download");
        let mut args = vec![
            "download",
            "--config",
            config.to_str().unwrap(),
            "12345678-1234-4234-8234-123456789012",
            destination.to_str().unwrap(),
        ];
        if report_unavailable {
            args.push("--report-unavailable");
        }
        let output = artifact_cli(&args, b"").await;
        match (status, report_unavailable) {
            (404, true) => {
                assert!(output.status.success());
                let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
                assert_eq!(result, serde_json::json!({"unavailable":true}));
                assert!(!destination.exists());
            }
            (200, true) => {
                assert!(output.status.success());
                let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
                assert_eq!(result["bytes"], 0);
                assert_eq!(
                    result["sha256"],
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                );
                assert_eq!(result["filename"], "empty.txt");
                assert!(result.get("unavailable").is_none());
                assert!(std::fs::read(&destination).unwrap().is_empty());
            }
            _ => {
                assert!(!output.status.success());
                assert!(output.stdout.is_empty());
                assert!(String::from_utf8_lossy(&output.stderr).contains(&status.to_string()));
                assert!(!destination.exists());
            }
        }
        task.abort();
    }
}

#[tokio::test]
async fn artifact_http_rejects_redirects_oversized_and_malformed_replies() {
    use axum::routing::post;
    use axum::{Router, body::Body, http::Response, routing::get};
    for (status, body, disposition) in [
        (
            503,
            b"actor reply lost".to_vec(),
            "attachment; filename=\"safe.png\"",
        ),
        (302, vec![], "attachment; filename=\"safe.png\""),
        (200, vec![b'x'; 8193], "attachment; filename=\"safe.png\""),
        (
            200,
            b"{}".to_vec(),
            "attachment; filename=\"../unsafe.png\"",
        ),
        (
            200,
            vec![0; client::MAX_ARTIFACT_BYTES + 1],
            "attachment; filename=\"safe.png\"",
        ),
    ] {
        let valid_download = status == 200 && body.len() == 8193;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let redirect = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = format!("http://{}/stolen", redirect.local_addr().unwrap());
        let handler = move || {
            let body = body.clone();
            let location = location.clone();
            async move {
                Response::builder()
                    .status(status)
                    .header("Location", location)
                    .header("Content-Disposition", disposition)
                    .body(Body::from(body))
                    .unwrap()
            }
        };
        let app = Router::new()
            .route(
                "/v2/channels/{channel}/artifacts/begin",
                post(handler.clone()),
            )
            .route("/v1/artifacts/{id}", get(handler));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let fixture = Fixture::new();
        let token = fixture.dir.path().join("token");
        write_private(&token, TOKEN.as_bytes()).unwrap();
        let config: ClientConfig = toml::from_str(&format!("host = '127.0.0.1'\nport = 1\ntls = false\naccount = 'alice'\nnick = 'alice'\ntoken_file = '{}'\nartifact_url = 'http://{endpoint}'\n", token.display())).unwrap();
        let config_path = fixture.dir.path().join("client.toml");
        write_private(&config_path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
        let output = artifact_cli(
            &[
                "upload",
                "--config",
                config_path.to_str().unwrap(),
                "--channel",
                "#work",
                "--name",
                "safe.png",
                "--stdin",
                "--report-failure",
            ],
            b"test",
        )
        .await;
        assert!(!output.status.success());
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["kind"], "not_sent");
        assert_eq!(report["phase"], "begin");
        assert_eq!(report["status"], status);
        assert_eq!(
            output.stderr,
            b"No file was sent. The server did not provide a valid upload reservation. Uploading again is safe.\n"
        );

        let destination = fixture.dir.path().join("destination");
        let result = client::download(
            &config,
            "12345678-1234-4234-8234-123456789012",
            &destination,
        )
        .await;
        if valid_download {
            assert!(result.is_ok());
            assert_eq!(std::fs::metadata(&destination).unwrap().len(), 8193);
        } else {
            assert!(result.is_err());
            assert!(!destination.exists());
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(30), redirect.accept())
                .await
                .is_err()
        );
        task.abort();
    }
}

/// Stage `body` as `account` in #work: the status and the JSON reply.
async fn stage(
    server: &RunningServer,
    account: &str,
    name: &str,
    body: &'static str,
) -> (u16, serde_json::Value) {
    let endpoint = format!(
        "http://{}/v2/channels/%23work/staged",
        server.artifact_address.unwrap()
    );
    let response = raw_upload(
        &reqwest::Client::new(),
        &endpoint,
        account,
        name,
        body.as_bytes(),
    )
    .await;
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or_default())
}

fn attachment_ids(m: &Message) -> Vec<String> {
    m.tags["airc-artifacts"]
        .split(',')
        .map(|item| item.split('/').next().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn staged_attachments_publish_one_message_once_and_replay() {
    let mut fixture = Fixture::new();
    fixture.config.artifacts.as_mut().unwrap().per_channel = 16;
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    let mut plain = Peer::login(&server, "human", false).await;
    plain.join().await;
    // Identical bytes stage as two artifacts: rows are never deduplicated.
    let (status, first) = stage(&server, "alice", "paste-a.png", "same").await;
    assert_eq!(status, 201, "{first}");
    let (_, second) = stage(&server, "alice", "paste-b.png", "same").await;
    assert_eq!(first["staged"], true);
    assert!(
        first.get("msgid").is_none() && first.get("url").is_none(),
        "{first}"
    );
    let sha = first["sha256"].as_str().unwrap().to_owned();
    let a = first["id"].as_str().unwrap().to_owned();
    let b = second["id"].as_str().unwrap().to_owned();
    assert_ne!(a, b);
    // Staged bytes are neither announced nor downloadable, even by their owner.
    let http = reqwest::Client::new();
    let url = |id: &str| {
        format!(
            "http://{}/v1/artifacts/{id}",
            server.artifact_address.unwrap()
        )
    };
    let owner = http.get(url(&a)).basic_auth("alice", Some(TOKEN));
    assert_eq!(owner.send().await.unwrap().status(), 404);
    assert!(
        alice
            .history("CHATHISTORY LATEST #work * 100")
            .await
            .is_empty()
    );

    let text = "look [Image #1] and [Image #2]";
    let send = format!("@+airc-attach={a}@5,{b}@20 PRIVMSG #work :{text}");
    alice.send(&send).await;
    let published = bob.until("PRIVMSG").await;
    assert_eq!(published.params[1], text);
    assert!(!published.tags.contains_key("+airc-attach"));
    assert_eq!(
        published.tags["airc-artifacts"],
        format!("{a}/4/{sha}/5/paste-a.png,{b}/4/{sha}/20/paste-b.png")
    );
    let msgid = alice.until("PRIVMSG").await.tags["msgid"].clone();
    assert_eq!(published.tags["msgid"], msgid);
    // Without message-tags: the same text, markers included, and no metadata.
    let legacy = plain.until("PRIVMSG").await;
    assert_eq!(legacy.params[1], text);
    assert!(legacy.tags.is_empty(), "{legacy:?}");
    for id in [&a, &b] {
        let download = http.get(url(id)).basic_auth("bob", Some(TOKEN));
        let download = download.send().await.unwrap();
        assert_eq!(download.status(), 200);
        assert_eq!(download.bytes().await.unwrap(), "same");
    }
    // A resend never publishes twice; only the owner learns the consuming message.
    alice.send(&send).await;
    let consumed = format!("attachments: consumed k=1 msgid={msgid}");
    assert_eq!(
        alice.until("FAIL").await.params,
        ["PRIVMSG", "ATTACHMENTS", "#work", consumed.as_str()]
    );
    bob.send(&format!("@+airc-attach={a}@0 PRIVMSG #work :[Image #1]"))
        .await;
    assert_eq!(
        bob.until("FAIL").await.params[3],
        "attachments: unknown k=1"
    );
    // History, also after a restart, holds the one message with its metadata.
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let history = alice.history("CHATHISTORY LATEST #work * 100").await;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].tags["msgid"], msgid);
    assert_eq!(
        history[0].tags["airc-artifacts"],
        published.tags["airc-artifacts"]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn attachment_refusals_are_definite_store_nothing_and_name_the_index() {
    let mut fixture = Fixture::new();
    fixture.config.artifacts.as_mut().unwrap().per_channel = 16;
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    let id = |reply: (u16, serde_json::Value)| reply.1["id"].as_str().unwrap().to_owned();
    let a = id(stage(&server, "alice", "a.png", "aaaa").await);
    let c = id(stage(&server, "bob", "c.png", "cccc").await);
    let unknown = "12345678-1234-4234-8234-123456789012";
    for (refs, text, reason) in [
        (format!("{a}@2"), "x [Image #2]", "invalid"),
        (format!("{a}@0"), "[image #1]", "invalid"),
        (format!("{a}@0,{a}@11"), "[Image #1] [Image #2]", "invalid"),
        (format!("{c}@0"), "[Image #1]", "unknown k=1"),
        (
            format!("{a}@0,{unknown}@11"),
            "[Image #1] [Image #2]",
            "unknown k=2",
        ),
    ] {
        alice
            .send(&format!("@+airc-attach={refs} PRIVMSG #work :{text}"))
            .await;
        let fail = alice.until("FAIL").await;
        assert_eq!(fail.params[3], format!("attachments: {reason}"), "{refs}");
    }
    alice
        .send(&format!("@+airc-attach={a}@0 PRIVMSG bob :[Image #1]"))
        .await;
    assert_eq!(
        alice.until("FAIL").await.params[3],
        "attachments: channel-only"
    );
    assert!(
        alice
            .history("CHATHISTORY LATEST #work * 100")
            .await
            .is_empty()
    );
    // Refusals consumed nothing. A typed look-alike marker stays plain text:
    // only the listed span is an attachment.
    let text = "[Image #1] then a literal [Image #1]";
    alice
        .send(&format!("@+airc-attach={a}@0 PRIVMSG #work :{text}"))
        .await;
    let published = bob.until("PRIVMSG").await;
    assert_eq!(published.params[1], text);
    assert_eq!(attachment_ids(&published), [a]);
    assert!(published.tags["airc-artifacts"].contains("/0/a.png"));
    alice.until("PRIVMSG").await; // its own echo
    bob.send(&format!("@+airc-attach={c}@0 PRIVMSG #work :[Image #1]"))
        .await;
    assert_eq!(attachment_ids(&alice.until("PRIVMSG").await), [c]);
    // Neither a NOTICE nor a forged reserved tag carries attachments.
    alice
        .send("@airc-artifacts=forged;+airc-attach=x NOTICE #work :[Image #1]")
        .await;
    let notice = bob.until("NOTICE").await;
    assert_eq!(notice.params[1], "[Image #1]");
    assert!(!notice.tags.contains_key("airc-artifacts"));
    assert!(!notice.tags.contains_key("+airc-attach"));
    // Eight live staged rows per account, then a definite 409; others unaffected.
    for i in 0..8 {
        assert_eq!(
            stage(&server, "alice", &format!("q{i}.png"), "q").await.0,
            201
        );
    }
    let endpoint = format!(
        "http://{}/v2/channels/%23work/staged",
        server.artifact_address.unwrap()
    );
    let quota = raw_upload(&reqwest::Client::new(), &endpoint, "alice", "q8.png", b"q").await;
    assert_eq!(quota.status(), 409);
    // A typed marker: this refusal was decided before anything was stored.
    assert_eq!(quota.headers()["x-airc-refusal"], "staging-quota");
    assert_eq!(stage(&server, "bob", "b.png", "b").await.0, 201);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn multiline_attachment_offsets_use_the_reassembled_text() {
    let mut fixture = Fixture::new();
    fixture.config.artifacts.as_mut().unwrap().per_channel = 16;
    fixture.config.limits.multiline_lines = 8;
    let server = fixture.start().await;
    let mut alice = Peer::login_caps(&server, "alice", Some(MULTILINE_CAPS)).await;
    alice.join().await;
    let mut bob = Peer::login_caps(&server, "bob", Some(MULTILINE_CAPS)).await;
    bob.join().await;
    let mut ids = Vec::new();
    for name in ["a.png", "b.png", "c.png"] {
        ids.push(
            stage(&server, "alice", name, "x").await.1["id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    // A marker on line one, one on a later line, one split by a concat boundary.
    let text = "[Image #1] first\nsecond [Image #2]\nthird [Image #3]";
    let refs: Vec<String> = (1..=3)
        .map(|k| {
            format!(
                "{}@{}",
                ids[k - 1],
                text.find(&format!("[Image #{k}]")).unwrap()
            )
        })
        .collect();
    let lines = [
        "@batch=m1 PRIVMSG #work :[Image #1] first",
        "@batch=m1 PRIVMSG #work :second [Image #2]",
        "@batch=m1 PRIVMSG #work :third [Ima",
        "@batch=m1;draft/multiline-concat PRIVMSG #work :ge #3]",
    ];
    // Wrong offsets for the reassembled text are a definite batch refusal.
    alice
        .send(&format!(
            "@+airc-attach={}@1 BATCH +m0 draft/multiline #work",
            ids[0]
        ))
        .await;
    for line in &lines {
        alice.send(&line.replace("batch=m1", "batch=m0")).await;
    }
    alice.send("BATCH -m0").await;
    let fail = alice.until("FAIL").await;
    assert_eq!(
        fail.params,
        ["BATCH", "ATTACHMENTS", "attachments: invalid"]
    );
    alice
        .send(&format!(
            "@+airc-attach={} BATCH +m1 draft/multiline #work",
            refs.join(",")
        ))
        .await;
    for line in lines {
        alice.send(line).await;
    }
    alice.send("BATCH -m1").await;
    let open = bob.until("BATCH").await;
    let (open, assembled, concat) = multiline_batch(&mut bob, open).await;
    assert_eq!(assembled, text);
    assert_eq!(concat, [false, false, false, true]);
    assert_eq!(attachment_ids(&open), ids);
    let offsets: Vec<usize> = open.tags["airc-artifacts"]
        .split(',')
        .map(|item| item.split('/').nth(3).unwrap().parse().unwrap())
        .collect();
    assert_eq!(offsets, [0, 24, 41]);
    assert_eq!(&text[41..51], "[Image #3]");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn worst_case_attachment_metadata_fits_every_parser_and_the_cli_stages() {
    let mut fixture = Fixture::new();
    fixture.config.artifacts.as_mut().unwrap().per_channel = 16;
    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    alice.join().await;
    let mut bob = Peer::login(&server, "bob", true).await;
    bob.join().await;
    // Eight attachments with 100-byte names, a long reply and client tags at
    // the server's client-tag budget: the relayed and replayed lines parse.
    let mut refs = Vec::new();
    let mut text = String::new();
    for k in 1..=8 {
        let name = format!("{k}{}.png", "n".repeat(95));
        let reply = stage(&server, "alice", &name, "0123456789abcdef0123456789abcdef").await;
        assert_eq!(reply.0, 201, "{}", reply.1);
        refs.push(format!(
            "{}@{}",
            reply.1["id"].as_str().unwrap(),
            text.len()
        ));
        text.push_str(&format!("[Image #{k}] "));
    }
    let attach = refs.join(",");
    let reply = "r".repeat(128);
    // Estimated client tags: (key + 2 × value + 2) each, at most 2048.
    let used = [("+airc-attach", attach.len()), ("+reply", reply.len())]
        .iter()
        .map(|(k, v)| k.len() + 2 * v + 2)
        .sum::<usize>();
    let pad = "p".repeat((2048 - used - "+pad".len() - 2) / 2);
    alice
        .send(&format!(
            "@+airc-attach={attach};+reply={reply};+pad={pad} PRIVMSG #work :{text}"
        ))
        .await;
    let published = bob.until("PRIVMSG").await;
    assert_eq!(attachment_ids(&published).len(), 8);
    let line = published.encode().unwrap();
    let tags = line.split_once(' ').unwrap().0;
    assert!(tags.len() <= airc::protocol::MAX_TAGS, "{}", tags.len());
    let history = bob.history("CHATHISTORY LATEST #work * 1").await;
    assert_eq!(
        history[0].tags["airc-artifacts"],
        published.tags["airc-artifacts"]
    );

    // The CLI stages over HTTP only and reports a definite refusal as such.
    let config = fixture.client_config(&server, "bob");
    let path = fixture.dir.path().join("bob.toml");
    write_private(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
    let args = [
        "upload",
        "--config",
        path.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "paste-1.png",
        "--stdin",
        "--stage",
    ];
    let output = artifact_cli(&args, b"png").await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["staged"], true);
    assert_eq!(result["bytes"], 3);
    assert!(result.get("url").is_none() && result.get("msgid").is_none());
    for _ in 0..7 {
        assert!(artifact_cli(&args, b"png").await.status.success());
    }
    let refused = artifact_cli(&args, b"png").await;
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(
        stderr,
        "The file is not stored. Upload refused (HTTP 409, staging-quota). staging quota exceeded for this account. Correct the cause before uploading again.\n"
    );
    server.shutdown().await.unwrap();
}

async fn fake_begin(
    axum::extract::Path((channel, route)): axum::extract::Path<(String, String)>,
    body: axum::body::Bytes,
) -> impl axum::response::IntoResponse {
    let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
    (
        axum::http::StatusCode::CREATED,
        axum::Json(serde_json::json!({
            "reservation": {
                "upload": request["upload"],
                "artifact": "12345678-1234-4234-8234-123456789012",
                "store": "12345678-1234-4234-8234-123456789013",
                "incarnation": "12345678-1234-4234-8234-123456789014"
            },
            "scope": {"account":"alice","channel":channel,"staged":route == "staged"}
        })),
    )
}

#[tokio::test]
async fn broken_uploads_use_one_lookup_and_do_not_repeat_the_file() {
    use axum::{
        Router,
        body::Bytes,
        extract::Path,
        http::HeaderMap,
        routing::{post, put},
    };
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    let fixture = Fixture::new();
    let token = fixture.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    let config_file = fixture.dir.path().join("client.toml");
    let put_count = Arc::new(AtomicUsize::new(0));
    let resolve_count = Arc::new(AtomicUsize::new(0));
    let managed_lookups = Arc::new(Mutex::new(Vec::new()));
    let puts = put_count.clone();
    let resolutions = resolve_count.clone();
    let observed_lookups = managed_lookups.clone();
    let app = Router::new()
        .route("/v2/channels/{channel}/{route}/begin", post(fake_begin))
        .route(
            "/v2/channels/{channel}/{route}/{upload}/{artifact}",
            put(move |body: Bytes| {
                let count = puts.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    if body.as_ref() == b"once" {
                        // Model the actor reply disappearing after accepting the body.
                        std::panic::resume_unwind(Box::new("fixture cut the PUT connection"));
                    }
                    axum::http::StatusCode::BAD_REQUEST
                }
            }),
        )
        .route(
            "/v2/channels/{channel}/{route}/{upload}/{artifact}/resolve",
            post(
                move |Path((channel, route, upload, artifact)): Path<(
                    String,
                    String,
                    String,
                    String,
                )>,
                      headers: HeaderMap| {
                    let count = resolutions.clone();
                    let lookups = observed_lookups.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        let reservation = serde_json::json!({
                            "upload":upload,"artifact":artifact,
                            "store":headers["x-airc-upload-store"].to_str().unwrap(),
                            "incarnation":headers["x-airc-upload-channel"].to_str().unwrap()
                        });
                        let first_managed_lookup = if channel == "#managed" {
                            let mut lookups = lookups.lock().unwrap();
                            lookups.push(reservation.clone());
                            lookups.len() == 1
                        } else {
                            false
                        };
                        if route == "staged" || first_managed_lookup {
                            std::panic::resume_unwind(Box::new(
                                "fixture cut the resolve connection",
                            ));
                        }
                        axum::Json(serde_json::json!({
                            "result":"not-stored",
                            "reservation":reservation,
                            "scope":{"account":"alice","channel":channel,"staged":false}
                        }))
                    }
                },
            ),
        );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = socket.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    std::fs::write(&config_file, format!(
        "host = '127.0.0.1'\nport = 1\ntls = false\naccount = 'alice'\nnick = 'alice'\ntoken_file = '{}'\nartifact_url = 'http://{endpoint}'\n",
        token.display()
    )).unwrap();
    let mut args = vec![
        "upload",
        "--config",
        config_file.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "test.txt",
        "--stdin",
        "--report-failure",
    ];
    let put = artifact_cli(&args, b"once").await;
    assert!(!put.status.success());
    assert_eq!(
        put.stderr,
        b"The file is not stored. Uploading it again is safe.\n"
    );
    let report: serde_json::Value = serde_json::from_slice(&put.stdout).unwrap();
    assert_eq!(report["kind"], "not_stored");
    assert_eq!(report["phase"], "resolve");
    assert_eq!(put_count.load(Ordering::SeqCst), 1);
    assert_eq!(resolve_count.load(Ordering::SeqCst), 1);

    args.push("--stage");
    let staged = artifact_cli(&args, b"once").await;
    assert!(!staged.status.success());
    let report: serde_json::Value = serde_json::from_slice(&staged.stdout).unwrap();
    let id = report["upload_id"].as_str().unwrap();
    assert_eq!(report["kind"], "no_answer");
    assert_eq!(report["phase"], "resolve");
    assert_eq!(
        String::from_utf8_lossy(&staged.stderr),
        format!(
            "The chat server isn't responding. Upload ID {id} was not confirmed.\nAsk the server operator to restart aircd with its existing server configuration.\nStage the file again after the fix.\n"
        )
    );
    assert_eq!(put_count.load(Ordering::SeqCst), 2);
    assert_eq!(resolve_count.load(Ordering::SeqCst), 2);

    let put_before = put_count.load(Ordering::SeqCst);
    let resolve_before = resolve_count.load(Ordering::SeqCst);
    let state = fixture.dir.path().join("managed-state");
    let mut command = artifact_process(
        &state,
        &[
            "upload",
            "--config",
            config_file.to_str().unwrap(),
            "--channel",
            "#managed",
            "--name",
            "test.txt",
            "--stdin",
            "--report-failure",
        ],
    );
    command
        .env("YOLOCTL_CHAT_CONFIG", &config_file)
        .env("AIRC_UPLOAD_BACKEND", "vm-service")
        .env("AIRC_UPLOAD_SPACE", "dev.one");
    let managed = run_artifact(command, b"once").await;
    assert_eq!(managed.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&managed.stdout).unwrap();
    let id = report["upload_id"].as_str().unwrap();
    assert_eq!(report["kind"], "no_answer");
    assert_eq!(report["phase"], "resolve");
    let diagnostic = std::str::from_utf8(&managed.stderr).unwrap();
    assert_eq!(
        diagnostic,
        format!(
            "The chat server isn't responding. Upload ID {id} was not confirmed.\nAsk the person on the host to run yoloctl chat ensure --restart --space dev.one.\nRun `airc artifact resolve {id}` after the fix to learn whether it was stored.\n"
        )
    );
    assert_eq!(put_count.load(Ordering::SeqCst), put_before + 1);
    assert_eq!(resolve_count.load(Ordering::SeqCst), resolve_before + 1);

    let (upload, _) = id.split_once('.').unwrap();
    let record = state
        .join("airc/.uploads")
        .join(upload)
        .join("details.json");
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(record).unwrap()).unwrap();
    let reservation = &record["reservation"];
    assert_eq!(managed_lookups.lock().unwrap().first(), Some(reservation));

    let command = diagnostic.split('`').nth(1).unwrap();
    let words: Vec<_> = command.split_whitespace().collect();
    assert_eq!(words, ["airc", "artifact", "resolve", id]);
    let resolved = artifact_cli_with_state(&state, &words[2..], b"").await;
    assert!(resolved.status.success());
    assert_eq!(
        resolved.stdout,
        b"The file is not stored. Uploading it again is safe.\n"
    );
    assert!(resolved.stderr.is_empty());
    assert_eq!(put_count.load(Ordering::SeqCst), put_before + 1);
    assert_eq!(resolve_count.load(Ordering::SeqCst), resolve_before + 2);
    assert_eq!(
        *managed_lookups.lock().unwrap(),
        [reservation.clone(), reservation.clone()]
    );
    task.abort();
}

#[tokio::test]
async fn jsonl_orders_quit_after_upload_and_reports_committed_upload_after_irc_closes() {
    use axum::{
        Router,
        body::{Body, Bytes},
        extract::Path,
        http::{HeaderMap, Response},
        routing::{post, put},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    for (version, disconnect) in [(1, false), (1, true), (2, false), (2, true)] {
        let fixture = Fixture::new();
        let server = fixture.start().await;
        let mut observer = Peer::login(&server, "bob", true).await;
        observer.join().await;
        let upstream = server.artifact_address.unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        let release = Arc::new(tokio::sync::Notify::new());
        let release_put = release.clone();
        let app = Router::new()
            .route("/v2/channels/{channel}/artifacts/begin", post(move |Path(channel): Path<String>, headers: HeaderMap, body: Bytes| async move {
                assert_eq!(channel, "#work");
                let response = reqwest::Client::new().post(format!("http://{upstream}/v2/channels/%23work/artifacts/begin"))
                    .headers(headers).body(body).send().await.unwrap();
                Response::builder().status(response.status())
                    .body(Body::from(response.bytes().await.unwrap())).unwrap()
            }))
            .route("/v2/channels/{channel}/artifacts/{upload}/{artifact}", put(
                move |Path((channel, upload, artifact)): Path<(String, String, String)>, headers: HeaderMap, body: Bytes| {
                    assert_eq!(channel, "#work");
                    let counted = counted.clone();
                    let release = release_put.clone();
                    async move {
                        counted.fetch_add(1, Ordering::SeqCst);
                        let response = reqwest::Client::new()
                            .put(format!("http://{upstream}/v2/channels/%23work/artifacts/{upload}/{artifact}"))
                            .headers(headers).body(body).send().await.unwrap();
                        assert_eq!(response.status(), 201);
                        let receipt = response.bytes().await.unwrap();
                        release.notified().await;
                        Response::builder().status(201).body(Body::from(receipt)).unwrap()
                    }
                },
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let http = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = fixture.client_config(&server, "alice");
        config.artifact_url = Some(format!("http://{endpoint}"));
        let (mut child, mut input, mut output) = frontend_process(&fixture, &config, version);
        let ready = read_line(&mut output, 65536).await.unwrap().unwrap();
        assert!(ready.contains("\"ready\""));
        let path = fixture.dir.path().join("held.txt");
        std::fs::write(&path, "committed").unwrap();
        let upload = serde_json::json!({"id":"upload","op":"upload","channel":"#work","path":path});
        input
            .write_all(format!("{upload}\n").as_bytes())
            .await
            .unwrap();
        if !disconnect {
            input
                .write_all(b"{\"id\":\"quit\",\"op\":\"quit\"}\n")
                .await
                .unwrap();
        }
        let announcement = observer.until("PRIVMSG").await;
        let server = if disconnect {
            server.shutdown().await.unwrap();
            None
        } else {
            Some(server)
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(100), child.wait())
                .await
                .is_err()
        );
        release.notify_one();
        let receipt = tokio::time::timeout(Duration::from_secs(5), read_line(&mut output, 65536))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let receipt: serde_json::Value = serde_json::from_str(&receipt).unwrap();
        assert_eq!(receipt["id"], "upload");
        assert_eq!(receipt["ok"], true, "{receipt}");
        assert_eq!(receipt["result"]["msgid"], announcement.tags["msgid"]);
        if let Some(server) = server {
            let quit = read_line(&mut output, 65536).await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&quit).unwrap()["id"],
                "quit"
            );
            assert!(child.wait().await.unwrap().success());
            server.shutdown().await.unwrap();
        } else {
            assert!(!child.wait().await.unwrap().success());
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        http.abort();
    }
}

#[tokio::test]
async fn artifact_resolve_uses_the_original_private_record_after_an_inconclusive_put() {
    use axum::{
        Router,
        body::Bytes,
        extract::Path,
        http::{HeaderMap, HeaderValue, StatusCode},
        response::IntoResponse,
        routing::{post, put},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let fixture = Fixture::new();
    let token = fixture.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    let state_root = fixture.dir.path().join("state");
    let seen_put = Arc::new(AtomicUsize::new(0));
    let seen_resolve = Arc::new(AtomicUsize::new(0));
    let put_count = seen_put.clone();
    let record_root = state_root.clone();
    let resolve_count = seen_resolve.clone();
    let begin_root = state_root.clone();
    let app = Router::new()
        .route(
            "/v2/channels/{channel}/{route}/begin",
            post(move |path: Path<(String, String)>, body: Bytes| {
                let root = begin_root.clone();
                async move {
                    let metadata: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    if metadata["filename"] == "fail-completion.txt" {
                        let upload = metadata["upload"].as_str().unwrap();
                        let partial = root.join("airc/.uploads").join(upload).join("details.tmp");
                        std::fs::write(partial, b"fail the second exclusive state write").unwrap();
                    }
                    let mut reply = fake_begin(path, body).await.into_response();
                    if metadata["filename"] == "marked-begin.txt" {
                        reply
                            .headers_mut()
                            .insert("x-airc-refusal", HeaderValue::from_static("unavailable"));
                    }
                    reply
                }
            }),
        )
        .route(
            "/v2/channels/{channel}/artifacts/{upload}/{artifact}",
            put(
                move |Path((_channel, upload, artifact)): Path<(String, String, String)>,
                      body: Bytes| {
                    let root = record_root.clone();
                    let count = put_count.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(body.as_ref(), b"test");
                        let path = root.join("airc/.uploads").join(upload).join("details.json");
                        let bytes = std::fs::read(path).unwrap();
                        assert!(
                            !bytes
                                .windows(TOKEN.len())
                                .any(|part| part == TOKEN.as_bytes())
                        );
                        let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                        assert_eq!(record["reservation"]["artifact"], artifact);
                        if record["preparation"]["filename"] == "marked-put.txt" {
                            return (
                                StatusCode::CREATED,
                                [("x-airc-refusal", "closed-upload")],
                                axum::Json(serde_json::json!({
                                    "result":"stored",
                                    "reservation":record["reservation"],
                                    "scope":record["scope"],
                                    "id":artifact,
                                    "bytes":record["preparation"]["bytes"],
                                    "sha256":record["preparation"]["sha256"],
                                    "url":format!("http://127.0.0.1/v1/artifacts/{artifact}"),
                                    "msgid":"12345678-1234-4234-8234-123456789015"
                                })),
                            )
                                .into_response();
                        }
                        (
                            StatusCode::NOT_FOUND,
                            [("x-airc-refusal", "channel-replaced")],
                            "Channel was deleted or replaced after this upload began",
                        )
                            .into_response()
                    }
                },
            ),
        )
        .route(
            "/v2/channels/{channel}/artifacts/{upload}/{artifact}/resolve",
            post(
                move |Path((channel, upload, artifact)): Path<(String, String, String)>,
                      headers: HeaderMap| {
                    let count = resolve_count.clone();
                    async move {
                        let first_lookup = count.fetch_add(1, Ordering::SeqCst) == 0;
                        let mut reply = axum::Json(serde_json::json!({
                            "result":"not-stored",
                            "reservation":{"upload":upload,"artifact":artifact,
                                "store":headers["x-airc-upload-store"].to_str().unwrap(),
                                "incarnation":headers["x-airc-upload-channel"].to_str().unwrap()},
                            "scope":{"account":"alice","channel":channel,"staged":false}
                        }))
                        .into_response();
                        if first_lookup {
                            reply.headers_mut().insert(
                                "x-airc-refusal",
                                HeaderValue::from_static("channel-replaced"),
                            );
                        }
                        reply
                    }
                },
            ),
        );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = socket.local_addr().unwrap();
    let service = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let config_file = fixture.dir.path().join("client.toml");
    let original = format!(
        "host = '127.0.0.1'\nport = 1\ntls = false\naccount = 'alice'\nnick = 'alice'\ntoken_file = '{}'\nartifact_url = 'http://{endpoint}'\n",
        token.display()
    );
    std::fs::write(&config_file, &original).unwrap();
    let args = [
        "upload",
        "--config",
        config_file.to_str().unwrap(),
        "--channel",
        "#work",
        "--name",
        "test.txt",
        "--stdin",
        "--report-failure",
    ];
    let blocked = fixture.dir.path().join("blocked");
    std::fs::write(&blocked, b"not a directory").unwrap();
    let output = artifact_cli_with_state(&blocked, &args, b"test").await;
    assert!(!output.status.success());
    assert!(output.stdout.len() <= 1024);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["kind"], "not_sent");
    assert_eq!(report["phase"], "input");
    assert!(report["upload_id"].is_null());
    assert!(
        report["state_path"]
            .as_str()
            .unwrap()
            .contains("blocked/airc/.uploads/")
    );
    assert!(!report["cause"].as_str().unwrap().is_empty());
    assert_eq!(seen_put.load(Ordering::SeqCst), 0);

    let mut fail_completion = args;
    fail_completion[6] = "fail-completion.txt";
    let output = artifact_cli_with_state(&state_root, &fail_completion, b"test").await;
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["kind"], "not_sent");
    assert_eq!(report["phase"], "begin");
    assert!(
        report["upload_id"]
            .as_str()
            .unwrap()
            .ends_with(".12345678-1234-4234-8234-123456789012")
    );
    assert!(
        report["state_path"]
            .as_str()
            .unwrap()
            .ends_with("/details.json")
    );
    assert!(!report["cause"].as_str().unwrap().is_empty());
    assert_eq!(seen_put.load(Ordering::SeqCst), 0);
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 0);

    let mut marked_begin = args;
    marked_begin[6] = "marked-begin.txt";
    let output = artifact_cli_with_state(&state_root, &marked_begin, b"test").await;
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["kind"], "not_sent");
    assert_eq!(report["phase"], "begin");
    assert_eq!(report["status"], 201);
    assert_eq!(seen_put.load(Ordering::SeqCst), 0);
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 0);

    let named_state = fixture.dir.path().join("named-state");
    let mut overridden = args.to_vec();
    overridden.extend(["--state-dir", named_state.to_str().unwrap()]);
    let output = artifact_cli_with_state(&state_root, &overridden, b"test").await;
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let id = report["upload_id"].as_str().unwrap();
    assert_eq!(report["kind"], "unconfirmed");
    assert_eq!(report["phase"], "put");
    assert_eq!(report["status"], 404);
    assert_eq!(seen_put.load(Ordering::SeqCst), 1);
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 0);
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!(
            "The server did not confirm storage. Run `airc artifact resolve {id}` later to learn whether it was stored.\n"
        )
    );

    std::fs::write(
        &config_file,
        original.replace("account = 'alice'", "account = 'bob'"),
    )
    .unwrap();
    let changed = artifact_cli_with_state(&state_root, &["resolve", id], b"").await;
    assert!(!changed.status.success());
    assert_eq!(
        String::from_utf8_lossy(&changed.stderr),
        format!(
            "The upload configuration has changed. Restore the original configuration. Run `airc artifact resolve {id}` after the fix to learn whether it was stored.\n"
        )
    );
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 0);

    std::fs::write(&config_file, original).unwrap();
    let diagnostic = std::str::from_utf8(&output.stderr).unwrap();
    let command = diagnostic.split('`').nth(1).unwrap();
    let words: Vec<_> = command.split_whitespace().collect();
    assert_eq!(words, ["airc", "artifact", "resolve", id]);
    let contradictory = artifact_cli_with_state(&state_root, &words[2..], b"").await;
    assert!(!contradictory.status.success());
    assert!(contradictory.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&contradictory.stderr),
        format!(
            "Upload receipt does not match the submitted file. Storage is unconfirmed. Run `airc artifact resolve {id}` later to learn whether it was stored.\n"
        )
    );
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 1);
    assert_eq!(seen_put.load(Ordering::SeqCst), 1);

    let resolved = artifact_cli_with_state(&state_root, &words[2..], b"").await;
    assert!(
        resolved.status.success(),
        "{}",
        String::from_utf8_lossy(&resolved.stderr)
    );
    assert_eq!(
        resolved.stdout,
        b"The file is not stored. Uploading it again is safe.\n"
    );
    assert!(resolved.stderr.is_empty());
    let retired = artifact_cli_with_state(&state_root, &["resolve", id], b"").await;
    assert!(!retired.status.success());
    assert!(String::from_utf8_lossy(&retired.stderr).contains("original upload details"));
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 2);
    assert_eq!(seen_put.load(Ordering::SeqCst), 1);

    let mut marked_put = args;
    marked_put[6] = "marked-put.txt";
    let put = artifact_cli_with_state(&state_root, &marked_put, b"test").await;
    assert!(!put.status.success());
    let report: serde_json::Value = serde_json::from_slice(&put.stdout).unwrap();
    assert_eq!(report["kind"], "invalid_receipt");
    assert_eq!(report["phase"], "put");
    assert_eq!(report["status"], 201);
    let id = report["upload_id"].as_str().unwrap();
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 2);
    assert_eq!(seen_put.load(Ordering::SeqCst), 2);

    let resolved = artifact_cli_with_state(&state_root, &["resolve", id], b"").await;
    assert!(resolved.status.success());
    assert_eq!(
        resolved.stdout,
        b"The file is not stored. Uploading it again is safe.\n"
    );
    assert_eq!(seen_resolve.load(Ordering::SeqCst), 3);
    assert_eq!(seen_put.load(Ordering::SeqCst), 2);
    service.abort();
}

#[tokio::test]
async fn staging_distinguishes_refusals_and_never_uses_local_upload_state() {
    use axum::{
        Router,
        body::Body,
        http::Response,
        routing::{post, put},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let fixture = Fixture::new();
    let token = fixture.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    let config_file = fixture.dir.path().join("client.toml");
    let blocked_state = fixture.dir.path().join("blocked");
    std::fs::write(&blocked_state, b"not a directory").unwrap();
    let uploads = Arc::new(AtomicUsize::new(0));
    for (status, marker, body, expected) in [
        (
            503,
            None,
            "actor reply lost".to_owned(),
            "The server did not confirm staging. Stage the file again.",
        ),
        (
            503,
            Some("staging-capacity"),
            "proxy text".to_owned(),
            "The file is not stored. Upload refused (HTTP 503, staging-capacity). staging capacity exhausted; try later. Correct the cause before uploading again.",
        ),
        (
            409,
            Some("Bad Marker!"),
            "damaged".to_owned(),
            "The server did not confirm staging. Stage the file again.",
        ),
        (
            409,
            Some("staging-quota"),
            "q".repeat(100_000),
            "The file is not stored. Upload refused (HTTP 409, staging-quota). staging quota exceeded for this account. Correct the cause before uploading again.",
        ),
        (
            201,
            None,
            "{}".to_owned(),
            "The staging receipt does not match the submitted file. Stage the file again.",
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let counted = uploads.clone();
        let handler = move || {
            counted.fetch_add(1, Ordering::SeqCst);
            let body = body.clone();
            async move {
                let mut reply = Response::builder().status(status);
                if let Some(marker) = marker {
                    reply = reply.header("x-airc-refusal", marker);
                }
                reply.body(Body::from(body)).unwrap()
            }
        };
        let app = Router::new()
            .route("/v2/channels/{channel}/{route}/begin", post(fake_begin))
            .route(
                "/v2/channels/{channel}/staged/{upload}/{artifact}",
                put(handler),
            );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        std::fs::write(&config_file, format!(
            "host = '127.0.0.1'\nport = 1\ntls = false\naccount = 'alice'\nnick = 'alice'\ntoken_file = '{}'\nartifact_url = 'http://{endpoint}'\n",
            token.display()
        )).unwrap();
        let args = [
            "upload",
            "--config",
            config_file.to_str().unwrap(),
            "--channel",
            "#work",
            "--name",
            "paste-1.png",
            "--stdin",
            "--stage",
            "--report-failure",
        ];
        let output = artifact_cli_with_state(&blocked_state, &args, b"test").await;
        assert!(!output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("{expected}\n")
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["phase"], "put");
        assert_eq!(report.as_object().unwrap().len(), 6);
        task.abort();
    }
    assert_eq!(uploads.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn latest_and_targets_use_retained_sequence_order_and_channel_access() {
    let mut fixture = Fixture::new();
    fixture.config.channels.push(Channel {
        name: "#secret".into(),
        members: Some(vec!["bob".into()]),
        operators: vec!["bob".into()],
        moderated: false,
        ..Channel::default()
    });
    fixture.start().await.shutdown().await.unwrap();

    let time = |days| {
        (chrono::Utc::now() - chrono::Duration::days(days))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let first = time(1);
    let prior = time(2);
    let latest = time(3);
    let expired = time(31);
    {
        let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
        for (channel, id, time) in [
            ("#work", "first", &first),
            ("#work", "prior", &prior),
            ("#work", "expired", &expired),
            ("#work", "latest", &latest),
            ("#secret", "secret", &latest),
        ] {
            let mut message = Message::new("PRIVMSG", [channel, id]);
            message.tags.insert("msgid".into(), id.into());
            message.tags.insert("time".into(), time.clone());
            db.execute(
                "INSERT INTO messages(id,channel,time,message) VALUES (?1,?2,?3,?4)",
                rusqlite::params![id, channel, time, serde_json::to_string(&message).unwrap()],
            )
            .unwrap();
        }
    }

    let server = fixture.start().await;
    let mut alice = Peer::login(&server, "alice", true).await;
    let lower = time(4);
    let upper = time(0);
    let targets = alice
        .history(&format!(
            "CHATHISTORY TARGETS timestamp={lower} timestamp={upper} 10"
        ))
        .await;
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].params, ["TARGETS", "#work", &latest]);
    // The newest retained row is outside this interval, despite older
    // sequences with timestamps inside it.
    let excluded = alice
        .history(&format!(
            "CHATHISTORY TARGETS timestamp={latest} timestamp={upper} 10"
        ))
        .await;
    assert!(excluded.is_empty());

    alice.join().await;
    let recent = alice.history("CHATHISTORY LATEST #work * 2").await;
    assert_eq!(
        recent
            .iter()
            .map(|m| m.tags["msgid"].as_str())
            .collect::<Vec<_>>(),
        ["prior", "latest"]
    );
    server.shutdown().await.unwrap();
}

const PINS_CAPS: &str =
    "message-tags server-time batch echo-message draft/chathistory airc.dev/channel-pins";

async fn pin_batch(peer: &mut Peer, request: &str, kind: &str) -> (Message, Vec<Message>) {
    peer.send(request).await;
    let open = peer.until("BATCH").await;
    assert_eq!(open.params[1], kind);
    let batch = open.params[0].strip_prefix('+').unwrap();
    let mut rows = Vec::new();
    loop {
        let row = peer.next().await;
        if row.command == "BATCH" {
            assert_eq!(row.params, [format!("-{batch}")]);
            return (open, rows);
        }
        assert_eq!(row.command, "PINS");
        assert_eq!(row.tags["batch"], batch);
        rows.push(row);
    }
}

#[tokio::test]
async fn channel_pins_require_opt_in_and_current_operator_membership() {
    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(PINS_CAPS)).await;
    let mut alice = Peer::login_caps(&server, "alice", Some(PINS_CAPS)).await;
    // Negotiate tags and history but not pins, so metadata must be filtered too.
    let mut bob = Peer::login(&server, "bob", true).await;
    let mut classic = Peer::open(&server).await;
    classic.send(&format!("PASS bob:{TOKEN}")).await;
    classic.send("NICK classic").await;
    classic.send("USER bob 0 * :Classic").await;
    classic.until("001").await;

    alice.send("PINS LIST #work * 1").await;
    let fail = alice.until("FAIL").await;
    assert_eq!(
        fail.params[..4],
        ["PINS", "INVALID_TARGET", "LIST", "#work"]
    );
    human.join().await;
    alice.join().await;
    bob.join().await;
    classic.join().await;
    bob.send("PINS LIST #work * 1").await;
    assert_eq!(bob.until("FAIL").await.params[1], "CAP_REQUIRED");

    human
        .send("@airc.dev/pin=999:1 PRIVMSG #work :a decision")
        .await;
    let original = human.until("PRIVMSG").await;
    let id = &original.tags["msgid"];
    assert!(!original.tags.contains_key("airc.dev/pin"));
    alice.send(&format!("PINS ADD #work {id}")).await;
    assert_eq!(alice.until("FAIL").await.params[1], "NOT_OPERATOR");
    let label = "0123456789abcdef0123456789abcdef";
    human
        .send(&format!(
            "@+airc.dev/pins-request={label} PINS ADD #work {id}"
        ))
        .await;
    let ack = human.until("PINS").await;
    assert_eq!(ack.params, ["ACK", "#work", "ADD", id, "1"]);
    assert_eq!(ack.tags["airc.dev/pins-request"], label);
    let update = alice.until("PINS").await;
    assert_eq!(update.params, ["UPDATE", "#work", id, "pinned", "1"]);
    assert!(!update.tags.contains_key("airc.dev/pins-request"));

    // A PONG after pinning is a barrier on the same classic connection.
    classic.send("PING :pin-barrier").await;
    loop {
        let message = classic.next().await;
        assert_ne!(message.command, "PINS");
        if message.command == "PRIVMSG" {
            assert_eq!(message.params, ["#work", "a decision"]);
        }
        if message.command == "PONG" {
            break;
        }
    }
    let history = bob.history("CHATHISTORY LATEST #work * 1").await;
    assert!(!history[0].tags.contains_key("airc.dev/pin"));
    let history = alice.history("CHATHISTORY LATEST #work * 1").await;
    assert_eq!(history[0].tags["airc.dev/pin"], "1:1");

    human.send(&format!("PINS ADD #work {id}")).await;
    assert_eq!(human.until("PINS").await.params[0], "UPDATE");
    assert_eq!(
        human.until("PINS").await.params,
        ["ACK", "#work", "ADD", id, "1"]
    );
    let (_, states) = pin_batch(
        &mut alice,
        &format!("PINS STATE #work {id} missing"),
        "airc.dev/pins-state",
    )
    .await;
    assert_eq!(states[0].params, ["STATUS", "#work", id, "pinned"]);
    assert_eq!(
        states[1].params,
        ["STATUS", "#work", "missing", "unavailable"]
    );
    alice.send("PART #work").await;
    alice.until("PART").await;
    human.send(&format!("PINS REMOVE #work {id}")).await;
    assert_eq!(
        human.until("PINS").await.params,
        ["ACK", "#work", "REMOVE", id, "2"]
    );
    alice.send("PING :after-part").await;
    loop {
        let message = alice.next().await;
        assert_ne!(message.command, "PINS");
        if message.command == "PONG" {
            break;
        }
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_pin_reads_check_access_on_each_page_without_joining() {
    let mut fixture = Fixture::new();
    for (name, members) in [
        ("#design", vec!["human".into(), "alice".into()]),
        ("#private", vec!["human".into()]),
    ] {
        fixture.config.channels.push(Channel {
            name: name.into(),
            members: Some(members),
            operators: vec!["human".into()],
            moderated: false,
            ..Channel::default()
        });
    }
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(PINS_CAPS)).await;
    let caps = format!("{PINS_CAPS} airc.dev/channel-pin-reads");
    let mut alice = Peer::login_caps(&server, "alice", Some(&caps)).await;
    for channel in ["#design", "#private"] {
        human.send(&format!("JOIN {channel}")).await;
        human.until("366").await;
        for text in ["older decision", "newer decision"] {
            human.send(&format!("PRIVMSG {channel} :{text}")).await;
            let original = human.until("PRIVMSG").await;
            human
                .send(&format!("PINS ADD {channel} {}", original.tags["msgid"]))
                .await;
            assert_eq!(human.until("PINS").await.params[0], "ACK");
        }
    }

    human.send("PINS READ #design * 1").await;
    assert_eq!(
        human.until("FAIL").await.params[..4],
        ["PINS", "CAP_REQUIRED", "READ", "#design"]
    );
    let label = "0123456789abcdef0123456789abcdef";
    let (page, rows) = pin_batch(
        &mut alice,
        &format!("@+airc.dev/pins-request={label} PINS READ #design * 1"),
        "airc.dev/pins-list",
    )
    .await;
    assert_eq!(page.tags["airc.dev/pins-request"], label);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].params[5], "newer decision");
    let cursor = &page.params[4];
    assert_ne!(cursor, "*");
    for channel in ["#private", "#unknown"] {
        alice
            .send(&format!("PINS READ {channel} bogus-cursor 1"))
            .await;
        let refusal = alice.next().await;
        assert_eq!(refusal.command, "FAIL");
        assert_eq!(
            refusal.params[..4],
            ["PINS", "INVALID_TARGET", "READ", channel]
        );
    }
    alice.send("PINS LIST #design * 1").await;
    assert_eq!(
        alice.until("FAIL").await.params[..4],
        ["PINS", "INVALID_TARGET", "LIST", "#design"]
    );

    human.send("MODE #design +b *!alice@airc").await;
    human.until("MODE").await;
    alice.send(&format!("PINS READ #design {cursor} 1")).await;
    let refusal = alice.next().await;
    assert_eq!(refusal.command, "FAIL");
    assert_eq!(
        refusal.params[..4],
        ["PINS", "INVALID_TARGET", "READ", "#design"]
    );
    let (_, rows) = pin_batch(&mut alice, "PINS READ #work * 1", "airc.dev/pins-list").await;
    assert!(rows.is_empty());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_pins_page_retained_originals_and_invalidate_on_pruning() {
    let mut fixture = Fixture::new();
    fixture.config.limits.history_per_channel = 2;
    fixture.config.channels.push(Channel {
        name: "#other".into(),
        members: Some(vec!["human".into()]),
        operators: vec!["human".into()],
        moderated: false,
        ..Channel::default()
    });
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(PINS_CAPS)).await;
    human.join().await;
    human.send("JOIN #other").await;
    human.until("366").await;
    human.send("PRIVMSG #other :other channel").await;
    let foreign = human.until("PRIVMSG").await.tags["msgid"].clone();
    human.send(&format!("PINS ADD #work {foreign}")).await;
    assert_eq!(human.until("FAIL").await.params[1], "UNAVAILABLE");

    let mut ids = Vec::new();
    for body in ["First   decision", "Second decision"] {
        human.send(&format!("PRIVMSG #work :{body}")).await;
        let message = human.until("PRIVMSG").await;
        let id = message.tags["msgid"].clone();
        human.send(&format!("PINS ADD #work {id}")).await;
        assert_eq!(human.until("PINS").await.params[0], "ACK");
        assert_eq!(human.until("PINS").await.params[0], "UPDATE");
        ids.push((id, message.tags["time"].clone()));
    }
    let (first, page) = pin_batch(&mut human, "PINS LIST #work * 1", "airc.dev/pins-list").await;
    let cursor = &first.params[4];
    assert_ne!(cursor, "*");
    assert_eq!(first.params[2..4], ["#work", "2"]);
    assert_eq!(
        page[0].params,
        [
            "ITEM",
            "#work",
            &ids[1].0,
            "human",
            &ids[1].1,
            "Second decision"
        ]
    );
    human.send(&format!("PINS LIST #other {cursor} 1")).await;
    assert_eq!(human.until("FAIL").await.params[1], "STALE_CURSOR");
    let (last, page) = pin_batch(
        &mut human,
        &format!("PINS LIST #work {cursor} 1"),
        "airc.dev/pins-list",
    )
    .await;
    assert_eq!(last.params[4], "*");
    assert_eq!(page[0].params[2], ids[0].0);
    assert_eq!(page[0].params[5], "First decision");

    // Restart retains the pins and rejects the old stream's listing cursor.
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(PINS_CAPS)).await;
    human.join().await;
    human.send(&format!("PINS LIST #work {cursor} 1")).await;
    assert_eq!(human.until("FAIL").await.params[1], "STALE_CURSOR");
    let (open, rows) = pin_batch(&mut human, "PINS LIST #work * 1", "airc.dev/pins-list").await;
    assert_eq!(rows[0].params[2], ids[1].0);
    human.send("PRIVMSG #work :Third decision").await;
    let update = human.until("PINS").await;
    assert_eq!(update.params, ["INVALIDATE", "#work", "1"]);
    human.until("PRIVMSG").await;
    human
        .send(&format!("PINS LIST #work {} 1", open.params[4]))
        .await;
    assert_eq!(human.until("FAIL").await.params[1], "STALE_CURSOR");
    let (_, states) = pin_batch(
        &mut human,
        &format!("PINS STATE #work {} {} {foreign}", ids[0].0, ids[1].0),
        "airc.dev/pins-state",
    )
    .await;
    assert_eq!(states[0].params[3], "unavailable");
    assert_eq!(states[1].params[3], "pinned");
    assert_eq!(states[2].params[3], "unavailable");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_pins_jsonl_v2_correlates_typed_replies() {
    use serde_json::{Value, json};
    use tokio::io::DuplexStream;

    async fn line(reader: &mut BufReader<DuplexStream>) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), read_line(reader, 65536))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn request(
        input: &mut DuplexStream,
        output: &mut BufReader<DuplexStream>,
        request: Value,
    ) -> Value {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        line(output).await
    }

    let fixture = Fixture::new();
    let server = fixture.start().await;
    let mut bob = Peer::login_caps(
        &server,
        "bob",
        Some("echo-message message-tags airc.dev/listener"),
    )
    .await;
    bob.join().await;
    bob.send("LISTENER on").await;
    bob.through_pong("listening").await;
    bob.send("PRIVMSG #work :a decision").await;
    let msgid = bob.until("PRIVMSG").await.tags["msgid"].clone();
    bob.send("PRIVMSG #work :newer than the decision").await;
    let newer = bob.until("PRIVMSG").await.tags["msgid"].clone();
    let (mut input, requests) = tokio::io::duplex(65536);
    let (responses, output) = tokio::io::duplex(65536);
    let task = tokio::spawn(client::frontend_with(
        fixture.client_config(&server, "human"),
        2,
        BufReader::new(requests),
        responses,
    ));
    let mut output = BufReader::new(output);
    let ready = line(&mut output).await;
    assert_eq!(ready["listener"], true);
    assert_eq!(ready["channel_pins"], true);
    assert_eq!(ready["channel_pin_reads"], true);
    let add = request(
        &mut input,
        &mut output,
        json!({"id":1,"op":"pins_add","channel":"#work","msgid":msgid}),
    )
    .await;
    assert_eq!(add["ok"], true, "{add}");
    assert_eq!(add["result"]["status"], "queued");
    let label = add["result"]["request"].as_str().unwrap();
    let list = request(
        &mut input,
        &mut output,
        json!({"id":2,"op":"pins_list","channel":"#work","limit":2}),
    )
    .await;
    assert_eq!(list["ok"], true, "{list}");
    let list_label = list["result"]["request"].as_str().unwrap();
    assert_ne!(label, list_label);

    let mut cursor = 0;
    let mut seen = Vec::new();
    for n in 0..8 {
        let page = request(
            &mut input,
            &mut output,
            json!({"id":3+n,"op":"read","after":cursor,"limit":100,"wait_ms":500}),
        )
        .await;
        cursor = page["result"]["next"].as_u64().unwrap();
        seen.extend(page["result"]["events"].as_array().unwrap().iter().cloned());
        if seen
            .iter()
            .any(|event| event["event"] == "pins" && event["kind"] == "end")
        {
            break;
        }
    }
    let listener = seen.iter().find(|e| e["command"] == "LISTENER").unwrap();
    assert_eq!(listener["prefix"], "bob!bob@airc");
    assert_eq!(listener["params"], json!(["on"]));
    let pins: Vec<_> = seen.iter().filter(|e| e["event"] == "pins").collect();
    assert_eq!(pins.len(), 5, "{pins:?}");
    assert_eq!(pins[0]["kind"], "ack");
    assert_eq!(pins[0]["request"], label);
    assert_eq!(pins[0]["channel"], "#work");
    assert_eq!(pins[0]["msgid"], msgid);
    assert_eq!(pins[0]["revision"], 1);
    assert_eq!(pins[1]["kind"], "update");
    assert_eq!(pins[1]["state"], "pinned");
    assert_eq!(pins[2]["kind"], "list_start");
    assert_eq!(pins[2]["request"], list_label);
    assert_eq!(pins[2]["revision"], 1);
    assert_eq!(pins[3]["kind"], "item");
    assert_eq!(pins[3]["snippet"], "a decision");
    assert_eq!(pins[4]["kind"], "end");
    assert_eq!(pins[2]["batch"], pins[3]["batch"]);
    assert_eq!(pins[2]["batch"], pins[4]["batch"]);

    let state = request(
        &mut input,
        &mut output,
        json!({"id":20,"op":"pins_state","channel":"#work","msgids":[msgid,newer]}),
    )
    .await;
    let state_label = state["result"]["request"].as_str().unwrap();
    assert_eq!(
        request(
            &mut input,
            &mut output,
            json!({"id":21,"op":"history","channel":"#work","direction":"LATEST","limit":1}),
        )
        .await["ok"],
        true
    );
    let mut seen = Vec::new();
    for n in 0..8 {
        let page = request(
            &mut input,
            &mut output,
            json!({"id":22+n,"op":"read","after":cursor,"limit":100,"wait_ms":500}),
        )
        .await;
        cursor = page["result"]["next"].as_u64().unwrap();
        seen.extend(page["result"]["events"].as_array().unwrap().iter().cloned());
        if seen.iter().any(|e| e["pin"].is_object()) {
            break;
        }
    }
    let states: Vec<_> = seen.iter().filter(|e| e["event"] == "pins").collect();
    assert_eq!(states.len(), 4, "{states:?}");
    assert_eq!(states[0]["kind"], "state_start");
    assert_eq!(states[0]["request"], state_label);
    assert_eq!(states[1]["msgid"], msgid);
    assert_eq!(states[1]["state"], "pinned");
    assert_eq!(states[2]["msgid"], newer);
    assert_eq!(states[2]["state"], "unpinned");
    assert_eq!(states[3]["kind"], "end");
    let history = seen.iter().find(|e| e["pin"].is_object()).unwrap();
    assert_eq!(history["tags"]["msgid"], newer);
    assert_eq!(history["pin"], json!({"revision":1,"pinned":false}));

    let page = request(
        &mut input,
        &mut output,
        json!({"id":40,"op":"pins_read","channel":"#work","limit":1}),
    )
    .await;
    assert_eq!(page["ok"], true);
    let read_label = &page["result"]["request"];
    let mut read = Vec::new();
    for n in 0..8 {
        let page = request(
            &mut input,
            &mut output,
            json!({"id":41+n,"op":"read","after":cursor,"limit":100,"wait_ms":500}),
        )
        .await;
        cursor = page["result"]["next"].as_u64().unwrap();
        read.extend(
            page["result"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["event"] == "pins")
                .cloned(),
        );
        if read.iter().any(|e| e["kind"] == "end") {
            break;
        }
    }
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read[0]["kind"], "list_start");
    assert_eq!(&read[0]["request"], read_label);
    assert_eq!(read[1]["msgid"], msgid);

    assert_eq!(
        request(&mut input, &mut output, json!({"id":100,"op":"quit"})).await["ok"],
        true
    );
    task.await.unwrap().unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_pins_migrate_a_schema_four_store_with_retained_messages() {
    let fixture = Fixture::new();
    {
        let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
        db.execute_batch(
            "CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
              channel TEXT NOT NULL, time TEXT NOT NULL, message TEXT NOT NULL);
             CREATE TABLE artifacts (id TEXT PRIMARY KEY, channel TEXT NOT NULL,
              filename TEXT NOT NULL, data BLOB NOT NULL, time TEXT NOT NULL, account TEXT, msgid TEXT);
             PRAGMA user_version=4;",
        )
        .unwrap();
        let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut original = Message::new("PRIVMSG", ["#work", "Decision before upgrade"]);
        original.prefix = Some("human!human@airc".into());
        original
            .tags
            .insert("msgid".into(), "before-upgrade".into());
        original.tags.insert("time".into(), time.clone());
        db.execute(
            "INSERT INTO messages(id,channel,time,message) VALUES ('before-upgrade','#work',?1,?2)",
            rusqlite::params![time, serde_json::to_string(&original).unwrap()],
        )
        .unwrap();
    }
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(PINS_CAPS)).await;
    human.join().await;
    human.send("PINS ADD #work before-upgrade").await;
    assert_eq!(human.until("PINS").await.params[0], "ACK");
    human.until("PINS").await;
    let (_, rows) = pin_batch(&mut human, "PINS LIST #work * 10", "airc.dev/pins-list").await;
    assert_eq!(rows[0].params[5], "Decision before upgrade");
    server.shutdown().await.unwrap();

    let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
    let version: i64 = db
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 12);
    let actor: String = db
        .query_row(
            "SELECT actor FROM pins WHERE msgid = 'before-upgrade'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(actor, "human");
}

/// Local SYSTEM posts through the server's control socket.
#[cfg(unix)]
mod system_local {
    use super::*;
    use serde_json::{Value, json};
    use std::path::{Path, PathBuf};

    const CAPS: &str = "message-tags server-time batch echo-message account-tag draft/chathistory airc.dev/system-messages";
    const PUBLISHER: &str = "airc.dev/system-publisher";
    const ORIGIN: &str = "airc.dev/system-origin";
    const DATA: &str = "airc.dev/system-data";

    /// A private control directory beside the database, never a listener's.
    fn with_control(fixture: &mut Fixture) -> PathBuf {
        let directory = fixture.dir.path().join("control");
        std::fs::create_dir(&directory).unwrap();
        fixture.config.control_unix = Some(directory.join("control.sock"));
        fixture.config.membership_generation = Some(1);
        fixture.config.limits.history_per_channel = 100;
        directory.join("control.sock")
    }

    fn account(name: &str) -> Account {
        Account {
            name: name.into(),
            token_sha256: token_hash(TOKEN),
            system_publish: Vec::new(),
        }
    }

    fn channel(name: &str, members: &[&str]) -> Channel {
        Channel {
            name: name.into(),
            members: Some(members.iter().map(|m| (*m).into()).collect()),
            operators: vec![members[0].into()],
            moderated: false,
            ..Channel::default()
        }
    }

    async fn control(socket: &Path, request: &Value) -> Value {
        control_text(socket, &request.to_string()).await
    }

    /// One request as raw text, for forms a `Value` cannot hold.
    async fn control_text(socket: &Path, request: &str) -> Value {
        let stream = tokio::net::UnixStream::connect(socket).await.unwrap();
        let mut stream = BufReader::new(stream);
        stream
            .get_mut()
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let line = tokio::time::timeout(Duration::from_secs(5), read_line(&mut stream, 1 << 20))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    fn post(to: Value) -> Value {
        json!({"op":"system_publish","version":1,"source":"yoloctl",
               "kind":"yoloctl.activity","severity":"info","text":"box start qa-1 done",
               "data":{"operation":"op-1"},"to":to})
    }

    /// The channel and msgid of each record of a successful post.
    fn records(reply: &Value) -> Vec<(String, String)> {
        assert_eq!(reply["ok"], true, "{reply}");
        reply["result"]["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["channel"].as_str().unwrap().to_owned(),
                    r["msgid"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    fn channels(reply: &Value) -> Vec<String> {
        records(reply)
            .into_iter()
            .map(|(channel, _)| channel)
            .collect()
    }

    /// No SYSTEM frame arrives before the answer to a PING.
    async fn no_system_until_pong(peer: &mut Peer) {
        peer.send("PING :quiet").await;
        loop {
            let event = peer.next().await;
            assert_ne!(event.command, "SYSTEM", "{event:?}");
            if event.command == "PONG" {
                break;
            }
        }
    }

    fn system_rows(page: &[Message]) -> Vec<&Message> {
        page.iter().filter(|m| m.command == "SYSTEM").collect()
    }

    #[tokio::test]
    async fn local_posts_fan_out_to_every_or_member_channels_with_a_local_origin() {
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.channels.push(channel("#alice", &["alice"]));
        fixture
            .config
            .channels
            .push(channel("#empty", &["outsider"]));
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        let mut alice = Peer::login_caps(&server, "alice", Some(CAPS)).await;
        let mut legacy = Peer::login(&server, "bob", true).await;
        human.join().await;
        alice.join().await;
        alice.send("JOIN #alice").await;
        alice.until("366").await;
        legacy.join().await;

        // Every active channel, the unoccupied one included.
        let all = control(&socket, &post(json!({"all":true}))).await;
        let all_records = records(&all);
        assert_eq!(channels(&all), ["#alice", "#empty", "#work"]);
        let time = all["result"]["time"].as_str().unwrap();
        let msgid = |channel: &str| {
            all_records
                .iter()
                .find(|(c, _)| c == channel)
                .unwrap()
                .1
                .clone()
        };
        let seen = human.until("SYSTEM").await;
        assert_eq!(
            seen.params,
            [
                "#work",
                "1",
                "yoloctl.activity",
                "info",
                "box start qa-1 done"
            ]
        );
        assert_eq!(seen.prefix.as_deref(), Some("test.airc"));
        assert_eq!(seen.tags[PUBLISHER], "yoloctl");
        assert_eq!(seen.tags[ORIGIN], "local");
        assert_eq!(seen.tags[DATA], r#"{"operation":"op-1"}"#);
        assert_eq!(seen.tags["time"], time);
        assert_eq!(seen.tags["msgid"], msgid("#work"));
        assert!(!seen.tags.contains_key("account"));
        assert!(all_records.iter().all(|(_, id)| *id == msgid("#work")));
        let seen = alice.until("SYSTEM").await;
        assert_eq!(seen.params[0], "#alice");
        assert_eq!(seen.tags["msgid"], msgid("#work"));
        assert!(!seen.tags.contains_key("airc.dev/system-channels"));
        no_system_until_pong(&mut alice).await;
        let secondary = alice
            .history(&format!(
                "CHATHISTORY AROUND #work msgid={} 1",
                msgid("#work")
            ))
            .await;
        assert_eq!(system_rows(&secondary)[0].tags["msgid"], seen.tags["msgid"]);

        // The channels whose configured members include a listed account, once each.
        for (to, expected) in [
            (json!({"accounts":["alice"]}), vec!["#alice", "#work"]),
            (
                json!({"accounts":["human","alice"]}),
                vec!["#alice", "#work"],
            ),
            (json!({"accounts":["outsider"]}), vec!["#empty"]),
        ] {
            let reply = control(&socket, &post(to.clone())).await;
            assert_eq!(channels(&reply), expected, "{to}");
        }
        no_system_until_pong(&mut legacy).await;
        let visible = legacy.history("CHATHISTORY LATEST #work * 10").await;
        assert!(system_rows(&visible).is_empty(), "{visible:?}");
        let page = human.history("CHATHISTORY LATEST #work * 10").await;
        assert_eq!(system_rows(&page).len(), 3);

        // The origin is part of the stored record and survives a restart.
        drop((human, alice, legacy));
        server.shutdown().await.unwrap();
        let server = fixture.start().await;
        let mut reader = Peer::login_caps(&server, "human", Some(CAPS)).await;
        reader.join().await;
        let page = reader.history("CHATHISTORY LATEST #work * 10").await;
        let replayed = system_rows(&page);
        assert_eq!(replayed.len(), 3);
        assert_eq!(replayed[0].tags["msgid"], msgid("#work"));
        for record in replayed {
            assert_eq!(record.tags[ORIGIN], "local");
            assert_eq!(record.tags[PUBLISHER], "yoloctl");
        }
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn system_single_delivery_follows_each_connection_and_current_joins() {
        const ROUTE: &str = "airc.dev/system-channels";
        let caps = format!("{CAPS} {ROUTE}");
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.accounts[0].system_publish = vec!["*".into()];
        fixture.config.accounts.push(account("noreader"));
        fixture
            .config
            .channels
            .push(channel("#extra", &["human", "alice"]));
        fixture.config.channels.push(channel("#h", &["outsider"]));
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(&caps)).await;
        let mut second = Peer::login_as(&server, "human", "human-2", Some(&caps)).await;
        let mut outsider = Peer::login_caps(&server, "outsider", Some(&caps)).await;
        let mut no_access = Peer::login_caps(&server, "noreader", Some(&caps)).await;
        human.join().await;
        human.send("JOIN #extra").await;
        human.until("366").await;

        let initial =
            records(&control(&socket, &post(json!({"channels":["#work","#h","#extra"]}))).await);
        assert_eq!(
            initial
                .iter()
                .map(|(channel, _)| channel.as_str())
                .collect::<Vec<_>>(),
            ["#extra", "#h", "#work"]
        );
        assert!(initial.iter().all(|(_, id)| id == &initial[0].1));
        let event = human.until("SYSTEM").await;
        assert_eq!(event.tags[ROUTE], "#extra,#work");
        no_system_until_pong(&mut human).await;
        no_system_until_pong(&mut second).await;
        no_system_until_pong(&mut outsider).await;
        no_system_until_pong(&mut no_access).await;

        second.join().await;
        outsider.send("JOIN #h").await;
        outsider.until("366").await;
        let selected =
            records(&control(&socket, &post(json!({"channels":["#work","#extra"]}))).await);
        assert_eq!(selected.len(), 2);
        let full = human.until("SYSTEM").await;
        let one = second.until("SYSTEM").await;
        assert_eq!(full.tags[ROUTE], "#extra,#work");
        assert_eq!(one.tags[ROUTE], "#work");
        assert_eq!(full.tags["msgid"], one.tags["msgid"]);
        for reader in [&mut human, &mut second, &mut outsider, &mut no_access] {
            no_system_until_pong(reader).await;
        }

        human.send(&format!("@+airc.dev/system-request=0123456789abcdef0123456789abcdef;{ROUTE}=#h SYSTEM #work,#extra 1 test.status info :Account publishing")).await;
        let ack = human.until("SYSTEM").await;
        assert_eq!(ack.params, ["ACK", "2"]);
        let full = human.until("SYSTEM").await;
        let one = second.until("SYSTEM").await;
        assert_eq!(full.tags[ROUTE], "#extra,#work");
        assert_eq!(one.tags[ROUTE], "#work");
        assert_eq!(full.tags["msgid"], one.tags["msgid"]);
        for reader in [&mut human, &mut second, &mut outsider] {
            no_system_until_pong(reader).await;
        }

        human.send("KICK #work human-2 :test").await;
        second.until("KICK").await;
        human.send("PART #extra").await;
        human.until("PART").await;
        let latest =
            records(&control(&socket, &post(json!({"channels":["#work","#h","#extra"]}))).await);
        assert_eq!(human.until("SYSTEM").await.tags[ROUTE], "#work");
        assert_eq!(outsider.until("SYSTEM").await.tags[ROUTE], "#h");
        no_system_until_pong(&mut second).await;
        second.join().await;
        let replay = second
            .history(&format!("CHATHISTORY AROUND #work msgid={} 1", latest[0].1))
            .await;
        assert_eq!(replay[0].params[0], "#work");
        assert_eq!(replay[0].tags["msgid"], latest[0].1);
        assert!(!replay[0].tags.contains_key(ROUTE));
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_system_channels_scope_live_delivery_and_restarted_history() {
        const ROUTE: &str = "airc.dev/system-channels";
        const TARGETS: &str = "CHATHISTORY TARGETS timestamp=1970-01-01T00:00:00.000Z timestamp=2100-01-01T00:00:00.000Z 10";
        let caps = format!("{CAPS} {ROUTE}");
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.channels = vec![
            channel("#space", &["human", "bob"]),
            channel("#ops", &["human", "alice", "bob"]),
            channel("#build", &["human", "alice"]),
        ];
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(&caps)).await;
        let mut legacy = Peer::login_caps(&server, "alice", Some(CAPS)).await;
        let mut no_opt_in = Peer::login(&server, "bob", true).await;
        for (reader, joined) in [
            (&mut human, &["#space", "#ops", "#build"][..]),
            (&mut legacy, &["#ops", "#build"][..]),
            (&mut no_opt_in, &["#space", "#ops"][..]),
        ] {
            for name in joined {
                reader.send(&format!("JOIN {name}")).await;
                reader.until("366").await;
            }
        }
        let quota = json!({
            "op":"system_publish","version":1,"source":"yoloctl","kind":"yoloctl.quota",
            "severity":"info","text":"Quota · main · codex · week · 42% used · observed 2026-12-12 18:00 UTC",
            "to":{"channels":["#space"]},
        });
        let quota = records(&control(&socket, &quota).await);
        assert_eq!(quota.len(), 1);
        assert_eq!(quota[0].0, "#space");
        let frame = human.until("SYSTEM").await;
        assert_eq!(frame.params[0], "#space");
        assert_eq!(frame.params[2], "yoloctl.quota");
        assert_eq!(frame.tags[ROUTE], "#space");
        assert_eq!(frame.tags["msgid"], quota[0].1);
        no_system_until_pong(&mut human).await;
        no_system_until_pong(&mut legacy).await;

        let maintenance = json!({
            "op":"system_publish","version":1,"source":"controller","kind":"project.lifecycle",
            "severity":"warning","text":"Maintenance in ten minutes","to":{"channels":["#ops","#build"]},
        });
        let published = records(&control(&socket, &maintenance).await);
        assert_eq!(published.len(), 2);
        let id = &published[0].1;
        assert_eq!(published[0].0, "#build");
        assert_eq!(published[1], ("#ops".to_owned(), id.clone()));
        let routed = human.until("SYSTEM").await;
        assert_eq!(routed.params[0], "#build");
        assert_eq!(routed.tags[ROUTE], "#build,#ops");
        assert_eq!(routed.tags["msgid"], *id);
        let first = legacy.until("SYSTEM").await;
        assert_eq!(first.params[0], "#build");
        assert_eq!(first.tags["msgid"], *id);
        assert!(!first.tags.contains_key(ROUTE));
        for reader in [&mut human, &mut legacy, &mut no_opt_in] {
            no_system_until_pong(reader).await;
        }
        let targets = legacy.history(TARGETS).await;
        let mut visible = targets
            .iter()
            .map(|message| message.params[1].as_str())
            .collect::<Vec<_>>();
        visible.sort_unstable();
        assert_eq!(visible, ["#build", "#ops"]);
        assert!(no_opt_in.history(TARGETS).await.is_empty());
        legacy.send("CHATHISTORY LATEST #space * 10").await;
        assert_eq!(legacy.until("FAIL").await.params[1], "INVALID_TARGET");
        human
            .send(&format!("CHATHISTORY AROUND #space msgid={id} 1"))
            .await;
        assert_eq!(human.until("FAIL").await.params[1], "HISTORY_LOST");

        drop((human, legacy, no_opt_in));
        server.shutdown().await.unwrap();
        fixture.config.control_unix = None;
        let server = fixture.start().await;
        let mut reader = Peer::login_caps(&server, "human", Some(CAPS)).await;
        for (name, expected) in [("#build", id), ("#ops", id), ("#space", &quota[0].1)] {
            reader.send(&format!("JOIN {name}")).await;
            reader.until("366").await;
            let page = reader
                .history(&format!("CHATHISTORY LATEST {name} * 10"))
                .await;
            let rows = system_rows(&page);
            assert_eq!(rows.len(), 1, "{page:?}");
            assert_eq!(rows[0].tags["msgid"], *expected);
            assert_eq!(rows[0].tags[ORIGIN], "local");
            assert!(!rows[0].tags.contains_key(ROUTE));
        }
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn joined_account_scopes_live_delivery_and_restarted_history() {
        const ROUTE: &str = "airc.dev/system-channels";
        let caps = format!("{CAPS} {ROUTE}");
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let mut ops = channel("#Ops", &["human", "alice", "bob"]);
        ops.moderated = true;
        fixture.config.channels = vec![
            ops,
            channel("#Build", &["human", "alice"]),
            channel("#grant", &["human", "alice", "bob"]),
        ];
        let server = fixture.start().await;
        let mut first = Peer::login_as(&server, "alice", "alice-first", None).await;
        let mut second = Peer::login_as(&server, "alice", "alice-second", None).await;
        let mut human = Peer::login_caps(&server, "human", Some(&caps)).await;
        let mut bob = Peer::login_caps(&server, "bob", Some(&caps)).await;
        for (peer, channels) in [
            (&mut first, &["#Ops", "#Build"][..]),
            (&mut second, &["#Ops"][..]),
            (&mut human, &["#Ops", "#Build", "#grant"][..]),
            (&mut bob, &["#Ops", "#grant"][..]),
        ] {
            for name in channels {
                peer.send(&format!("JOIN {name}")).await;
                peer.until("366").await;
            }
        }
        first.send("AWAY :away").await;
        first.until("306").await;
        first.send("PRIVMSG #Ops :moderated").await;
        first.until("404").await;

        let request = post(json!({"joined_account":"alice"}));
        let published = records(&control(&socket, &request).await);
        assert_eq!(published.len(), 2);
        let (target, id) = &published[0];
        assert_eq!(target, "#Build");
        assert_eq!(published[1], ("#Ops".to_owned(), id.clone()));
        for (peer, channel, route) in [
            (&mut human, "#Build", "#Build,#Ops"),
            (&mut bob, "#Ops", "#Ops"),
        ] {
            let frame = peer.until("SYSTEM").await;
            assert_eq!(frame.params[0], channel);
            assert_eq!(frame.tags["msgid"], *id);
            assert_eq!(frame.tags[ROUTE], route);
            assert_eq!(frame.tags[ORIGIN], "local");
            assert_eq!(frame.tags[PUBLISHER], "yoloctl");
        }
        for peer in [&mut first, &mut second, &mut human, &mut bob] {
            no_system_until_pong(peer).await;
        }

        first.send("PART #Build").await;
        assert_eq!(first.until("PART").await.params[0], "#Build");
        let next = records(&control(&socket, &request).await);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].0, "#Ops");
        assert_ne!(next[0].1, *id);
        for peer in [&mut human, &mut bob] {
            let frame = peer.until("SYSTEM").await;
            assert_eq!(frame.tags["msgid"], next[0].1);
            assert_eq!(frame.tags[ROUTE], "#Ops");
            no_system_until_pong(peer).await;
        }

        drop((first, second, human, bob));
        server.shutdown().await.unwrap();
        fixture.config.control_unix = None;
        let server = fixture.start().await;
        let mut reader = Peer::login_caps(&server, "human", Some(&caps)).await;
        for (name, expected) in [
            ("#Build", &[id.as_str()][..]),
            ("#Ops", &[id.as_str(), next[0].1.as_str()][..]),
            ("#grant", &[][..]),
        ] {
            reader.send(&format!("JOIN {name}")).await;
            reader.until("366").await;
            let page = reader
                .history(&format!("CHATHISTORY LATEST {name} * 10"))
                .await;
            let rows = system_rows(&page);
            assert_eq!(rows.len(), expected.len(), "{page:?}");
            for msgid in expected {
                let frame = rows
                    .iter()
                    .find(|frame| frame.tags["msgid"] == *msgid)
                    .unwrap();
                assert_eq!(frame.params[0], name);
                assert_eq!(frame.tags[ORIGIN], "local");
                assert!(!frame.tags.contains_key(ROUTE));
            }
        }
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn system_jsonl_expands_a_compact_subset_against_128_confirmed_joins() {
        compact_channel_post(Some(63)).await;
    }

    #[tokio::test]
    async fn system_jsonl_expands_a_full_compact_route_with_the_maximum_envelope() {
        compact_channel_post(None).await;
    }

    async fn compact_channel_post(omit: Option<usize>) {
        use anyhow::{Context, Result, ensure};
        use std::collections::BTreeSet;
        use tokio::{io::DuplexStream, time::timeout};

        struct Frontend {
            input: DuplexStream,
            output: BufReader<DuplexStream>,
            epoch: String,
            cursor: u64,
            latest: u64,
            last_command: String,
        }

        impl Frontend {
            async fn exchange(&mut self, request: Value) -> Result<Value> {
                self.input
                    .write_all(format!("{request}\n").as_bytes())
                    .await?;
                let line = read_line(&mut self.output, 1 << 20)
                    .await?
                    .context("JSONL frontend closed")?;
                Ok(serde_json::from_str(&line)?)
            }

            async fn queue(&mut self, op: &str, channel: &str) {
                let response = timeout(
                    Duration::from_secs(5),
                    self.exchange(json!({"id":1,"op":op,"channel":channel})),
                )
                .await
                .unwrap_or_else(|error| panic!("queue {op} for {channel}: {error}"))
                .unwrap_or_else(|error| panic!("queue {op} for {channel}: {error:#}"));
                assert_eq!(response["ok"], true, "queue {op} for {channel}: {response}");
                assert_eq!(response["result"]["status"], "queued", "{response}");
            }

            async fn read_until(
                &mut self,
                phase: &str,
                limit: usize,
                mut observe: impl FnMut(&Value) -> Result<bool>,
            ) -> Result<()> {
                let read = timeout(Duration::from_secs(5), async {
                    loop {
                        let page = self
                            .exchange(json!({
                                "id":1,"op":"read","after":self.cursor,"limit":limit,"wait_ms":500
                            }))
                            .await?;
                        ensure!(page["ok"] == true, "read rejected: {page}");
                        let result = &page["result"];
                        self.latest = result["latest"].as_u64().context("missing latest cursor")?;
                        ensure!(result["epoch"] == self.epoch, "read epoch changed");
                        ensure!(result["gap"] == false, "read reported a gap");
                        let next = result["next"].as_u64().context("missing next cursor")?;
                        let events = result["events"].as_array().context("missing events")?;
                        ensure!(
                            events.is_empty() || next > self.cursor,
                            "read did not advance to {next}"
                        );

                        let mut done = false;
                        for record in events {
                            let command = record["command"]
                                .as_str()
                                .or_else(|| record["event"].as_str())
                                .unwrap_or("unknown");
                            self.last_command = command.to_owned();
                            ensure!(
                                !matches!(command, "ERROR" | "FAIL" | "403" | "474"),
                                "unexpected record: {record}"
                            );
                            done |= observe(record)?;
                        }
                        self.cursor = next;
                        if done {
                            return Ok(());
                        }
                    }
                })
                .await;
                read.context("five-second read deadline expired")
                    .and_then(|result| result)
                    .with_context(|| {
                        format!(
                            "{phase} (cursor {}, latest {}, last command {})",
                            self.cursor, self.latest, self.last_command
                        )
                    })
            }

            async fn confirm_joins(
                &mut self,
                phase: &str,
                limit: usize,
                channels: &[String],
                server_name: &str,
            ) {
                let mut missing = channels.iter().map(String::as_str).collect::<BTreeSet<_>>();
                self.read_until(phase, limit, |record| {
                    if let Some(channel) = numeric_channel(record, "366", server_name) {
                        missing.remove(channel);
                    }
                    Ok(missing.is_empty())
                })
                .await
                .unwrap_or_else(|error| {
                    panic!("{error:#}. Missing JOIN confirmations: {missing:?}")
                });
            }
        }

        fn numeric_channel<'a>(
            record: &'a Value,
            command: &str,
            server_name: &str,
        ) -> Option<&'a str> {
            if record["command"] == command
                && record["prefix"] == server_name
                && record["params"][0] == "human"
            {
                return record["params"][1].as_str();
            }
            None
        }

        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let names = (0..128).map(|i| format!("#{i:047}")).collect::<Vec<_>>();
        let mut visible = names.clone();
        if let Some(index) = omit {
            visible.remove(index);
        }
        fixture.config.server_name = format!("{}.airc", "a".repeat(58));
        // Alice supplies the eligible operator on each channel. Human's
        // startup keeps the original frame count for limit testing.
        fixture.config.channels = names
            .iter()
            .map(|name| channel(name, &["alice", "human"]))
            .collect();
        let server = fixture.start().await;
        const ROUTE: &str = "airc.dev/system-channels";
        let caps = format!("{CAPS} {ROUTE}");
        let mut wire = Peer::login_caps(&server, "alice", Some(&caps)).await;
        for name in &names {
            wire.send(&format!("JOIN {name}")).await;
            wire.until("366").await;
        }
        let mut config = fixture.client_config(&server, "human");
        config.channels = names.into_iter().rev().collect();
        // Keep initial registration numerics within the existing startup
        // buffer. Confirm the last two memberships through normal live JOINs.
        let remaining = config.channels.split_off(126);
        let startup = config.channels.clone();
        let (input, requests) = tokio::io::duplex(16_384);
        let (responses, output) = tokio::io::duplex(64 * 1024);
        let mut output = BufReader::new(output);
        let task = tokio::spawn(client::frontend_with_system(
            config,
            2,
            true,
            BufReader::new(requests),
            responses,
        ));
        let ready = timeout(Duration::from_secs(22), read_line(&mut output, 16_384))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ready: Value = serde_json::from_str(&ready).unwrap();
        assert_eq!(ready["system_channels"], true, "{ready}");

        let mut frontend = Frontend {
            input,
            output,
            epoch: ready["epoch"].as_str().expect("ready epoch").to_owned(),
            cursor: 0,
            latest: 0,
            last_command: "none".into(),
        };
        let server_name = &fixture.config.server_name;
        frontend
            .confirm_joins("startup JOINs", 50, &startup, server_name)
            .await;
        for channel in &remaining {
            frontend.queue("join", channel).await;
        }
        frontend
            .confirm_joins("live JOINs", 1, &remaining, server_name)
            .await;

        let mut request = post(json!({"channels":visible.iter().rev().collect::<Vec<_>>()}));
        request["source"] = json!("p".repeat(24));
        request["kind"] = json!(format!("{}.b", "a".repeat(62)));
        request["severity"] = json!("warning");
        request["text"] = json!("\"".repeat(300));
        request["data"] = json!({"v": ";".repeat(1016)});
        let reply = control(&socket, &request).await;
        let published = records(&reply);
        assert_eq!(channels(&reply), visible);
        assert!(published.iter().all(|(_, id)| id == &published[0].1));
        let routed = wire.until("SYSTEM").await;
        let route = &routed.tags[ROUTE];
        let (mask, digest) = route.strip_prefix('~').unwrap().split_once('.').unwrap();
        let expected_mask = omit.map_or(u128::MAX, |index| u128::MAX ^ (1 << index));
        assert_eq!(mask, format!("{expected_mask:032x}"));
        assert_eq!(digest.len(), 64);
        assert_eq!(routed.tags["msgid"], published[0].1);
        assert_eq!(routed.tags[DATA], request["data"].to_string());
        no_system_until_pong(&mut wire).await;

        // The post queues live delivery before replying. WHO's terminator on
        // the same connection bounds the search for an extra SYSTEM event.
        let who_channel = &visible[0];
        frontend.queue("who", who_channel).await;
        let mut event = None;
        frontend
            .read_until(
                &format!("SYSTEM through WHO 315 for {who_channel}"),
                1,
                |record| {
                    if record["event"] == "system" {
                        ensure!(event.is_none(), "duplicate compact SYSTEM event");
                        event = Some(record.clone());
                    }
                    let end_of_who =
                        numeric_channel(record, "315", server_name) == Some(who_channel);
                    ensure!(
                        !end_of_who || event.is_some(),
                        "missing compact SYSTEM event"
                    );
                    Ok(end_of_who)
                },
            )
            .await
            .unwrap_or_else(|error| panic!("{error:#}"));
        let event = event.expect("one compact SYSTEM event");
        assert_eq!(event["channel"], visible[0]);
        assert_eq!(event["channels"], json!(visible));
        assert_eq!(event["msgid"], published[0].1);
        assert_eq!(event["origin"], "local");
        assert_eq!(event["publisher"], request["source"]);
        frontend
            .input
            .write_all(b"{\"id\":2,\"op\":\"quit\"}\n")
            .await
            .unwrap();
        task.await.unwrap().unwrap();
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn local_posts_of_many_accounts_count_destination_channels() {
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let names = (0..129).map(|n| format!("m{n:023}")).collect::<Vec<_>>();
        for name in &names {
            fixture.config.accounts.push(account(name));
        }
        let members = names.iter().map(String::as_str).collect::<Vec<_>>();
        fixture.config.channels.push(channel("#many", &members));
        let server = fixture.start().await;
        let request = post(json!({ "accounts": names }));
        assert!(request.to_string().len() < 16 * 1024);
        let reply = control(&socket, &request).await;
        assert_eq!(channels(&reply), ["#many"]);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn refused_local_posts_store_and_relay_nothing() {
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.accounts.push(account("carol"));
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        human.join().await;
        let with = |field: &str, value: Value| {
            let mut request = post(json!({"channels":["#work"]}));
            request[field] = value;
            request
        };
        let cases = [
            (
                post(json!({"all":true,"accounts":["alice"]})),
                "INVALID_REQUEST",
            ),
            (post(json!({})), "INVALID_REQUEST"),
            (post(json!({"all":false})), "INVALID_REQUEST"),
            (post(json!({"accounts":[]})), "INVALID_REQUEST"),
            (
                post(json!({"accounts":["alice","alice"]})),
                "INVALID_REQUEST",
            ),
            (post(json!({"accounts":["Alice"]})), "INVALID_REQUEST"),
            (
                post(json!({"all":true,"channels":["#work"]})),
                "INVALID_REQUEST",
            ),
            (post(json!({"all":true,"accounts":null})), "INVALID_REQUEST"),
            (
                post(json!({"all":null,"accounts":["alice"]})),
                "INVALID_REQUEST",
            ),
            (post(json!({"accounts":["alice",1]})), "INVALID_REQUEST"),
            (with("to", json!([true])), "INVALID_REQUEST"),
            (with("to", json!(null)), "INVALID_REQUEST"),
            (with("data", json!(null)), "INVALID_REQUEST"),
            (with("extra", json!(1)), "INVALID_REQUEST"),
            (with("version", json!(2)), "INVALID_REQUEST"),
            (with("source", json!("human")), "INVALID_REQUEST"),
            (with("source", json!("Yoloctl")), "INVALID_REQUEST"),
            (with("source", json!("bad name")), "INVALID_REQUEST"),
            (with("text", json!(" ")), "INVALID_REQUEST"),
            (with("severity", json!("fatal")), "INVALID_REQUEST"),
            (with("kind", json!("nodot")), "INVALID_REQUEST"),
            (with("data", json!([1])), "INVALID_REQUEST"),
            (post(json!({"accounts":["nobody"]})), "INVALID_TARGET"),
            (post(json!({"accounts":["carol"]})), "INVALID_TARGET"),
            (post(json!({"joined_account":"nobody"})), "INVALID_TARGET"),
            (
                post(json!({"joined_account":"carol"})),
                "NO_JOINED_CHANNELS",
            ),
        ];
        for (request, code) in cases {
            let reply = control(&socket, &request).await;
            assert_eq!(reply["ok"], false, "{request} -> {reply}");
            assert_eq!(reply["code"], code, "{request} -> {reply}");
        }
        let too_long = format!("#{}", "x".repeat(48));
        let too_many = (0..129).map(|i| format!("#c{i}")).collect::<Vec<_>>();
        for to in [
            json!({"channel":"#work"}),
            json!({"channels":"#work"}),
            json!({"channels":null}),
            json!({"channels":[]}),
            json!({"channels":too_many}),
            json!({"channels":["#work","#work"]}),
            json!({"channels":["#work","#Work"]}),
            json!({"channels":["#work",too_long]}),
            json!({"channels":["#work","#"]}),
            json!({"channels":["#work","#é"]}),
            json!({"channels":["#work","#bad!"]}),
            json!({"channels":["#work","#work,#other"]}),
            json!({"channels":["#work","*"]}),
            json!({"channels":["#work",1]}),
            json!({"channels":["#work"],"accounts":["human"]}),
            json!({"joined_account":null}),
            json!({"joined_account":["human"]}),
            json!({"joined_account":""}),
            json!({"joined_account":"Human"}),
            json!({"joined_account":"bad name"}),
            json!({"joined_account":"human","all":true}),
            json!({"joined_account":"human","accounts":["human"]}),
            json!({"joined_account":"human","channels":["#work"]}),
        ] {
            let reply = control(&socket, &post(to.clone())).await;
            assert_eq!(reply["code"], "INVALID_REQUEST", "{to} -> {reply}");
            if to["channels"].as_array().is_some_and(Vec::is_empty) {
                assert_eq!(reply["ok"], false, "{reply}");
                let error = reply["error"].as_str().unwrap();
                assert!(
                    error.is_ascii() && error.contains("1-128 channels"),
                    "{error}"
                );
            }
        }
        // A repeated name, as raw text: a `json!` value keeps only one copy.
        let mut head = post(json!({"all":true}));
        head.as_object_mut().unwrap().remove("to");
        let head = head.to_string();
        let head = head.strip_suffix('}').unwrap();
        for to in [
            r#"{"accounts":["nobody"],"accounts":["alice"]}"#,
            r#"{"all":true,"all":true}"#,
            r#"{"joined_account":"nobody","joined_account":"human"}"#,
            r#"{"joined_account":"human","joined_\u0061ccount":"human"}"#,
            r##"{"channels":["#work"],"channels":["#work"]}"##,
            r##"{"channels":["#work","\u0023work"]}"##,
        ] {
            let request = format!("{head},\"to\":{to}}}");
            let reply = control_text(&socket, &request).await;
            assert_eq!(reply["ok"], false, "{request} -> {reply}");
            assert_eq!(reply["code"], "INVALID_REQUEST", "{request} -> {reply}");
        }
        for request in [
            format!(r##"{head},"to":{{"channels":["#work"]}},"to":{{"all":true}}}}"##),
            format!(
                "{}{}",
                post(json!({"channels":["#work"]})),
                " ".repeat(16 * 1024)
            ),
        ] {
            let reply = control_text(&socket, &request).await;
            assert_eq!(reply["code"], "INVALID_REQUEST", "{reply}");
        }
        no_system_until_pong(&mut human).await;
        let page = human.history("CHATHISTORY LATEST #work * 10").await;
        assert!(system_rows(&page).is_empty(), "{page:?}");
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_local_post_whose_caller_leaves_is_delivered_once() {
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.channels.push(channel("#extra", &["human"]));
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        human.join().await;
        human.send("JOIN #extra").await;
        human.until("366").await;
        let mut stream = tokio::net::UnixStream::connect(&socket).await.unwrap();
        let request = post(json!({"channels":["#work","#extra"]}));
        stream
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        drop(stream);
        let live = human.until("SYSTEM").await;
        assert_eq!(live.tags[ORIGIN], "local");
        no_system_until_pong(&mut human).await;
        for channel in ["#extra", "#work"] {
            let page = human
                .history(&format!("CHATHISTORY LATEST {channel} * 10"))
                .await;
            let stored = system_rows(&page);
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].tags["msgid"], live.tags["msgid"]);
        }
        let independent = records(&control(&socket, &request).await);
        assert_ne!(independent[0].1, live.tags["msgid"]);
        assert_eq!(independent[0].1, independent[1].1);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_channels_roll_back_the_first_row_if_the_second_insert_fails() {
        let mut fixture = Fixture::new();
        fixture.config.channels.push(channel("#extra", &["human"]));
        // Install the trigger after setup releases the exclusive store lock.
        fixture.start().await.shutdown().await.unwrap();
        {
            let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
            db.execute_batch(
                "CREATE TRIGGER refuse_second BEFORE INSERT ON messages
                 WHEN NEW.channel = '#work' AND EXISTS (SELECT 1 FROM messages WHERE channel = '#extra')
                 BEGIN SELECT RAISE(ABORT, 'second row refused'); END;",
            ).unwrap();
        }
        let socket = with_control(&mut fixture);
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        human.join().await;
        human.send("JOIN #extra").await;
        human.until("366").await;
        let reply = control(&socket, &post(json!({"channels":["#work","#extra"]}))).await;
        assert_eq!(reply["code"], "STORE_FAILED", "{reply}");
        no_system_until_pong(&mut human).await;
        for channel in ["#extra", "#work"] {
            let page = human
                .history(&format!("CHATHISTORY LATEST {channel} * 10"))
                .await;
            assert!(system_rows(&page).is_empty(), "{page:?}");
        }
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_account_cannot_mark_its_system_record_local() {
        const REQUEST: &str = "airc.dev/system-request";
        const LABEL: &str = "0123456789abcdef0123456789abcdef";
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.accounts[3].system_publish = vec!["#work".into()];
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        let mut outsider = Peer::login_caps(&server, "outsider", Some(CAPS)).await;
        human.join().await;
        outsider
            .send(&format!(
                "@+{REQUEST}={LABEL};{ORIGIN}=local;+{ORIGIN}=local SYSTEM #work 1 test.status info :Forged"
            ))
            .await;
        assert_eq!(outsider.until("SYSTEM").await.params[0], "ACK");
        let seen = human.until("SYSTEM").await;
        assert_eq!(seen.params[4], "Forged");
        assert_eq!(seen.tags[PUBLISHER], "outsider");
        assert!(!seen.tags.contains_key(ORIGIN), "{seen:?}");
        assert!(!seen.tags.contains_key(&format!("+{ORIGIN}")), "{seen:?}");
        // The same server's local path does mark its records.
        let reply = control(&socket, &post(json!({"accounts":["human"]}))).await;
        assert_eq!(channels(&reply), ["#work"]);
        assert_eq!(human.until("SYSTEM").await.tags[ORIGIN], "local");
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn jsonl_v2_types_the_origin_of_each_system_record() {
        use tokio::io::DuplexStream;

        async fn read_json(reader: &mut BufReader<DuplexStream>) -> Value {
            let line = tokio::time::timeout(Duration::from_secs(5), read_line(reader, 65_536))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            serde_json::from_str(&line).unwrap()
        }

        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        fixture.config.accounts[3].system_publish = vec!["#work".into()];
        let server = fixture.start().await;
        let (mut input, requests) = tokio::io::duplex(65_536);
        let (responses, output) = tokio::io::duplex(65_536);
        let mut output = BufReader::new(output);
        let task = tokio::spawn(client::frontend_with_system(
            fixture.client_config(&server, "human"),
            2,
            true,
            BufReader::new(requests),
            responses,
        ));
        assert_eq!(read_json(&mut output).await["system_messages"], true);
        let local = control(&socket, &post(json!({"all":true}))).await;
        let local_id = records(&local)[0].1.clone();
        let mut outsider = Peer::login_caps(&server, "outsider", Some(CAPS)).await;
        outsider
            .send("@+airc.dev/system-request=0123456789abcdef0123456789abcdef SYSTEM #work 1 test.status warning :From an account")
            .await;
        assert_eq!(outsider.until("SYSTEM").await.params[0], "ACK");
        let mut cursor = 0;
        let mut seen = Vec::new();
        for id in 0..8 {
            input
                .write_all(
                    format!(
                        "{}\n",
                        json!({"id":id,"op":"read","after":cursor,"limit":100,"wait_ms":500})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let page = read_json(&mut output).await;
            cursor = page["result"]["next"].as_u64().unwrap();
            for event in page["result"]["events"].as_array().unwrap() {
                if event["event"] == "system" {
                    seen.push(event.clone());
                }
            }
            if seen.len() == 2 {
                break;
            }
        }
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_eq!(seen[0]["msgid"], local_id.as_str());
        assert_eq!(seen[0]["origin"], "local");
        assert_eq!(seen[0]["publisher"], "yoloctl");
        assert_eq!(seen[0]["data"], json!({"operation":"op-1"}));
        assert_eq!(seen[1]["origin"], "account");
        assert_eq!(seen[1]["publisher"], "outsider");
        input
            .write_all(format!("{}\n", json!({"id":"stop","op":"quit"})).as_bytes())
            .await
            .unwrap();
        read_json(&mut output).await;
        task.await.unwrap().unwrap();
        server.shutdown().await.unwrap();
    }

    fn assert_local_system(frame: &Message, channel: &str, id: &str, text: &str) {
        assert_eq!(frame.command, "SYSTEM");
        assert_eq!(frame.prefix.as_deref(), Some("test.airc"));
        assert_eq!(
            frame.params,
            [channel, "1", "yoloctl.activity", "info", text]
        );
        assert_eq!(frame.tags[PUBLISHER], "yoloctl");
        assert_eq!(frame.tags[ORIGIN], "local");
        assert_eq!(frame.tags["msgid"], id);
    }

    #[tokio::test]
    async fn local_channel_accepts_a_48_byte_name() {
        const ROUTE: &str = "airc.dev/system-channels";
        const TEXT: &str = "local post to the longest channel name";
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let name = format!("#{}", "x".repeat(47));
        assert_eq!(name.len(), 48);
        fixture.config.channels = vec![channel(&name, &["human"])];
        let server = fixture.start().await;
        let caps = format!("{CAPS} {ROUTE}");
        let mut human = Peer::login_caps(&server, "human", Some(&caps)).await;
        human.send(&format!("JOIN {name}")).await;
        assert_eq!(human.until("366").await.params[1], name);

        let mut request = post(json!({"channels":[name]}));
        request["text"] = json!(TEXT);
        let published = records(&control(&socket, &request).await);
        assert_eq!(published.len(), 1, "{published:?}");
        let (target, id) = &published[0];
        assert_eq!(target, &name);
        assert!(!id.is_empty());

        let frames = human.through_pong("long-channel-live").await;
        let live = system_rows(&frames);
        assert_eq!(live.len(), 1, "{frames:?}");
        assert_local_system(live[0], &name, id, TEXT);
        assert_eq!(live[0].tags[ROUTE], name);

        let page = human
            .history(&format!("CHATHISTORY LATEST {name} * 10"))
            .await;
        let stored = system_rows(&page);
        assert_eq!(stored.len(), 1, "{page:?}");
        assert_local_system(stored[0], &name, id, TEXT);
        assert!(!stored[0].tags.contains_key(ROUTE), "{stored:?}");
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rate_limited_local_channel_post_adds_no_rows_or_live_frame() {
        const ACCEPTED: &str = "accepted local channel post";
        const REFUSED: &str = "rate-limited local channel post";
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let mut names = (0..127).map(|i| format!("#c{i:03}")).collect::<Vec<_>>();
        names.push("#work".into());
        fixture.config.channels = names.iter().map(|name| channel(name, &["human"])).collect();
        let server = fixture.start().await;
        let mut human = Peer::login_caps(&server, "human", Some(CAPS)).await;
        human.join().await;

        let mut first = post(json!({"channels":names}));
        first["text"] = json!(ACCEPTED);
        let mut second = first.clone();
        second["text"] = json!(REFUSED);
        let (accepted, refused) = tokio::time::timeout(Duration::from_secs(30), async {
            let accepted = control(&socket, &first).await;
            let refused = control(&socket, &second).await;
            (accepted, refused)
        })
        .await
        .expect("local control post pair exceeded 30 seconds");

        let published = records(&accepted);
        assert!(
            published.iter().map(|(name, _)| name).eq(&names),
            "{accepted}"
        );
        let id = &published[0].1;
        assert!(!id.is_empty());
        assert!(
            published.iter().all(|(_, other_id)| other_id == id),
            "{accepted}"
        );
        assert_eq!(refused["ok"], false, "{refused}");
        assert_eq!(refused["code"], "RATE_LIMITED", "{refused}");
        assert!(refused.get("result").is_none(), "{refused}");
        let delay = refused["error"]
            .as_str()
            .and_then(|error| error.strip_prefix("Retry in ")?.strip_suffix(" ms"))
            .unwrap_or_else(|| panic!("missing retry delay: {refused}"));
        assert!(delay.bytes().all(|byte| byte.is_ascii_digit()), "{refused}");
        assert!(
            (1..=64_000).contains(&delay.parse::<u64>().unwrap()),
            "{refused}"
        );

        let frames = human.through_pong("rate-limited-local-live").await;
        let live = system_rows(&frames);
        assert_eq!(live.len(), 1, "{frames:?}");
        assert_local_system(live[0], "#work", id, ACCEPTED);
        let page = human.history("CHATHISTORY LATEST #work * 10").await;
        let stored = system_rows(&page);
        assert_eq!(stored.len(), 1, "{page:?}");
        assert_local_system(stored[0], "#work", id, ACCEPTED);

        drop(human);
        server.shutdown().await.unwrap();
        let db = rusqlite::Connection::open_with_flags(
            &fixture.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut query = db
            .prepare("SELECT channel, is_system, system_id, message FROM messages ORDER BY channel")
            .unwrap();
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), names.len());
        for ((target, is_system, system_id, message), name) in rows.iter().zip(&names) {
            assert_eq!(target, name);
            assert_eq!(*is_system, 1, "{name}");
            assert_eq!(system_id.as_deref(), Some(id.as_str()), "{name}");
            let frame: Message = serde_json::from_str(message).unwrap();
            assert_local_system(&frame, name, id, ACCEPTED);
        }
    }

    #[tokio::test]
    async fn local_system_reaches_joined_readers_under_moderation_and_bans() {
        let mut fixture = Fixture::new();
        let socket = with_control(&mut fixture);
        let server = fixture.start().await;
        let mut human = Peer::login(&server, "human", true).await;
        human.join().await;
        let mut alice = Peer::login_caps(&server, "alice", Some(CAPS)).await;
        alice.join().await;
        let mut bob = Peer::login_caps(&server, "bob", Some(CAPS)).await;

        let mut expected = Vec::new();
        for (phase, text) in [
            ("moderated", "local post under moderation"),
            ("banned", "local post with a channel ban"),
        ] {
            if phase == "moderated" {
                human.send("MODE #work +m").await;
                assert_eq!(alice.until("MODE").await.params, ["#work", "+m"]);
            } else {
                human.send("MODE #work -m").await;
                assert_eq!(alice.until("MODE").await.params, ["#work", "-m"]);
                human.send("MODE #work +b *!*@*").await;
                assert_eq!(alice.until("MODE").await.params, ["#work", "+b", "*!*@*"]);
                bob.send("JOIN #work").await;
                assert_eq!(bob.until("474").await.params[..2], ["bob", "#work"]);
            }
            alice.send("PRIVMSG #work :blocked before SYSTEM").await;
            assert_eq!(alice.until("404").await.params[..2], ["alice", "#work"]);

            let mut request = post(json!({"channels":["#work"]}));
            request["text"] = json!(text);
            let published = records(&control(&socket, &request).await);
            assert_eq!(published.len(), 1, "{published:?}");
            let (target, id) = &published[0];
            assert_eq!(target, "#work");
            assert!(!id.is_empty());

            let frames = alice.through_pong(&format!("{phase}-alice")).await;
            let live = system_rows(&frames);
            assert_eq!(live.len(), 1, "{frames:?}");
            assert_local_system(live[0], "#work", id, text);
            for (peer, nick) in [(&mut human, "human"), (&mut bob, "bob")] {
                let frames = peer.through_pong(&format!("{phase}-{nick}")).await;
                assert!(system_rows(&frames).is_empty(), "{nick}: {frames:?}");
            }
            alice.send("PRIVMSG #work :blocked after SYSTEM").await;
            assert_eq!(alice.until("404").await.params[..2], ["alice", "#work"]);

            expected.push((id.clone(), text));
            let page = alice.history("CHATHISTORY LATEST #work * 10").await;
            let stored = system_rows(&page);
            assert_eq!(stored.len(), expected.len(), "{page:?}");
            for (frame, (id, text)) in stored.iter().zip(&expected) {
                assert_local_system(frame, "#work", id, text);
            }
        }
        assert_ne!(expected[0].0, expected[1].0);
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn listener_is_negotiated_shared_and_connection_local() {
    const CAP: &str = "airc.dev/listener";
    let server = Fixture::new().start().await;
    let mut human = Peer::login_caps(&server, "human", Some(CAP)).await;
    let mut alice = Peer::login_caps(&server, "alice", Some(CAP)).await;
    let mut bob = Peer::login(&server, "bob", false).await;
    let mut outsider = Peer::login_caps(&server, "outsider", Some(CAP)).await;

    human.join().await;
    bob.join().await;
    bob.send("LISTENER on").await;
    assert_eq!(bob.until("FAIL").await.params[0], "LISTENER");
    human.send("LISTENER maybe").await;
    assert_eq!(human.until("FAIL").await.params[0], "LISTENER");
    human.send("LISTENER on").await;
    human.through_pong("human-on").await;
    alice.send("LISTENER on").await;
    alice.through_pong("alice-on").await;
    alice.send("JOIN #work").await;

    for (peer, prefix) in [
        (&mut alice, "human!human@airc"),
        (&mut human, "alice!alice@airc"),
    ] {
        let messages = peer.through_pong("snapshot").await;
        let listener = messages.iter().find(|m| m.command == "LISTENER").unwrap();
        assert_eq!(listener.prefix.as_deref(), Some(prefix));
        assert_eq!(listener.params, ["on"]);
        assert!(listener.tags.is_empty());
    }
    alice.send("LISTENER off").await;
    assert_eq!(human.until("LISTENER").await.params, ["off"]);
    alice.send("LISTENER off").await;
    alice.through_pong("unchanged").await;
    for peer in [&mut human, &mut bob, &mut outsider] {
        assert!(
            !peer
                .through_pong("quiet")
                .await
                .iter()
                .any(|m| m.command == "LISTENER")
        );
    }

    alice.send("LISTENER on").await;
    assert_eq!(human.until("LISTENER").await.params, ["on"]);
    alice.send("QUIT").await;
    human.until("QUIT").await;
    let mut alice = Peer::login_caps(&server, "alice", Some(CAP)).await;
    alice.join().await;
    assert!(
        !human
            .through_pong("rejoined")
            .await
            .iter()
            .any(|m| m.command == "LISTENER")
    );
}

#[path = "collaboration/channel_modes.rs"]
mod channel_modes;

#[path = "collaboration/invites.rs"]
mod invites;
