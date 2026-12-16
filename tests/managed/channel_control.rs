use super::*;
use serde_json::{Value, json};

const CHANNEL: &str = "#space";
const SOCKET_LIMIT: usize = 1024 * 1024;

fn controlled(dir: &Path) -> (Config, PathBuf) {
    let mut config = unix_config(dir);
    let control_dir = dir.join("control");
    std::fs::create_dir(&control_dir).unwrap();
    let socket = control_dir.join("control.sock");
    config.control_unix = Some(socket.clone());
    config.membership_generation = Some(1);
    let space = &mut config.channels[0];
    space.members = None;
    space.initial_mode = InitialChannelMode::Open;
    space.founder = Some("alice".into());
    (config, socket)
}

fn add_account(config: &mut Config, name: &str) {
    config.accounts.push(Account {
        name: name.into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
}

async fn peer(
    server: &server::RunningServer,
    account: &str,
    nick: &str,
    join: bool,
) -> BufReader<tokio::net::UnixStream> {
    let stream = tokio::net::UnixStream::connect(server.unix.as_ref().unwrap())
        .await
        .unwrap();
    let mut peer = BufReader::new(stream);
    irc(
        &mut peer,
        &format!(
            "CAP REQ :message-tags airc.dev/invites\r\nPASS {account}:{TOKEN}\r\nNICK {nick}\r\nUSER {nick} 0 * :Fixture\r\nCAP END"
        ),
    )
    .await;
    expect_irc(&mut peer, "001").await;
    if join {
        irc(&mut peer, "JOIN #space").await;
        assert_eq!(expect_irc(&mut peer, "366").await.params[1], CHANNEL);
    }
    peer
}

async fn irc(peer: &mut BufReader<tokio::net::UnixStream>, command: &str) {
    peer.get_mut()
        .write_all(format!("{command}\r\n").as_bytes())
        .await
        .unwrap();
}

async fn assert_no_invite(peer: &mut BufReader<tokio::net::UnixStream>) {
    irc(peer, "PING :no new invite").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = Message::parse(&read_line(peer, 4608).await.unwrap().unwrap()).unwrap();
            assert_ne!(frame.command, "INVITE");
            if frame.command == "PONG" {
                assert_eq!(frame.params[1], "no new invite");
                break;
            }
        }
    })
    .await
    .unwrap();
}

async fn channel_status(socket: &Path) -> Value {
    let reply = control(socket, r##"{"op":"channel_status","channel":"#space"}"##).await;
    assert_eq!(reply["ok"], true, "{reply}");
    reply
}

async fn action(socket: &Path, id: &str, action: &str, account: Option<&str>) -> Value {
    let mut request = json!({"op":"channel_access","channel":CHANNEL,"id":id,"action":action});
    if let Some(account) = account {
        request["account"] = json!(account);
    }
    control(socket, &request.to_string()).await
}

fn assert_proof(actual: &Value, before: &Value) {
    assert_eq!(actual["ok"], true, "{actual}");
    for key in [
        "channel",
        "id",
        "incarnation",
        "applied_generation",
        "config_sha256",
    ] {
        assert_eq!(actual["result"][key], before["result"][key], "{key}");
    }
}

// Print stable examples from the real socket replies for the controller handoff.
fn example(label: &str, reply: &Value) {
    let mut reply = reply.clone();
    if let Some(result) = reply.get_mut("result") {
        for (key, value) in [
            ("id", "11111111-1111-4111-8111-111111111111"),
            ("incarnation", "22222222-2222-4222-8222-222222222222"),
            (
                "config_sha256",
                "abababababababababababababababababababababababababababababababab",
            ),
        ] {
            if result.get(key).is_some_and(|field| !field.is_null()) {
                result[key] = json!(value);
            }
        }
    }
    println!("S5_FIXTURE {label} {reply}");
}

#[tokio::test]
async fn control_actions_keep_actor_order_and_report_applied_proof() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, socket) = controlled(dir.path());
    for name in ["carol", "dave", "eve"] {
        add_account(&mut config, name);
    }
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let mut alice = peer(&server, "alice", "Alice", true).await;
    let mut bob = peer(&server, "bob", "Bob", true).await;
    let mut other_bob = peer(&server, "bob", "BobOther", true).await;
    let mut dave = peer(&server, "dave", "Dave", true).await;
    let before = channel_status(&socket).await;
    let id = before["result"]["id"].as_str().unwrap();
    assert_eq!(before["result"]["state"], "active");
    assert_eq!(before["result"]["mode"], "open");
    assert_eq!(
        before["result"]["grants"],
        json!([{"account":"alice","pending":false}])
    );
    assert_eq!(
        before["result"]["joined"],
        json!([
            {"account":"alice","joined_sessions":1},
            {"account":"bob","joined_sessions":2},
            {"account":"dave","joined_sessions":1},
        ])
    );
    example("status.open", &before);
    irc(&mut alice, "PRIVMSG #space :retained before Eve joined").await;
    assert_eq!(
        expect_irc(&mut bob, "PRIVMSG").await.params,
        [CHANNEL, "retained before Eve joined"]
    );

    let refusal = action(&socket, id, "remove", Some("bob")).await;
    assert_eq!(
        refusal,
        json!({
            "ok": false,
            "code": "CHANNEL_OPEN",
            "error": "This channel is open to the room. Review Close and keep joined accounts in Manage before removing access."
        })
    );
    assert_eq!(channel_status(&socket).await, before);
    example("access.open_remove", &refusal);

    irc(&mut dave, "PART #space :last part").await;
    expect_irc(&mut dave, "PART").await;
    let mut carol = peer(&server, "carol", "Carol", true).await;
    let closed = action(&socket, id, "close_keep_joined", None).await;
    assert_proof(&closed, &before);
    assert_eq!(closed["result"]["action"], "close_keep_joined");
    assert_eq!(closed["result"]["mode"], "closed");
    assert_eq!(closed["result"]["newly_retained"], json!(["bob", "carol"]));
    assert_eq!(expect_irc(&mut carol, "MODE").await.params, [CHANNEL, "+i"]);
    irc(&mut dave, "JOIN #space").await;
    expect_irc(&mut dave, "473").await;
    example("access.close", &closed);

    let offline = action(&socket, id, "invite", Some("eve")).await;
    assert_proof(&offline, &before);
    assert_eq!(offline["result"]["action"], "invite");
    assert_eq!(offline["result"]["account"], "eve");
    assert_eq!(offline["result"]["pending"], true);
    assert_eq!(offline["result"]["granted"], true);
    assert_eq!(offline["result"]["readable"], true);
    assert_eq!(offline["result"]["joined_sessions"], 0);
    assert_eq!(offline["result"]["kicked_sessions"], 0);
    example("access.invite_offline", &offline);
    let mut eve = peer(&server, "eve", "Eve", false).await;
    irc(&mut eve, "INVITE").await;
    let pending = expect_irc(&mut eve, "336").await;
    assert_eq!(pending.tags["airc.dev/invited-by"], "space-operator");
    expect_irc(&mut eve, "337").await;
    let closed_status = channel_status(&socket).await;
    assert_eq!(
        closed_status["result"]["grants"],
        json!([
            {"account":"alice","pending":false},
            {"account":"bob","pending":false},
            {"account":"carol","pending":false},
            {"account":"eve","pending":true},
        ])
    );
    example("status.closed", &closed_status);

    let already_joined = action(&socket, id, "invite", Some("bob")).await;
    assert_proof(&already_joined, &before);
    assert_eq!(already_joined["result"]["pending"], false);
    assert_eq!(already_joined["result"]["joined_sessions"], 2);
    for peer in [&mut bob, &mut other_bob] {
        assert_no_invite(peer).await;
    }
    example("access.invite_joined", &already_joined);

    let removed = action(&socket, id, "remove", Some("bob")).await;
    assert_proof(&removed, &before);
    assert_eq!(removed["result"]["action"], "remove");
    assert_eq!(removed["result"]["account"], "bob");
    assert_eq!(removed["result"]["pending"], false);
    assert_eq!(removed["result"]["granted"], false);
    assert_eq!(removed["result"]["readable"], false);
    assert_eq!(removed["result"]["joined_sessions"], 0);
    assert_eq!(removed["result"]["kicked_sessions"], 2);
    assert_eq!(
        expect_irc(&mut bob, "KICK").await.params[..2],
        [CHANNEL, "Bob"]
    );
    for nick in ["Bob", "BobOther"] {
        assert_eq!(
            expect_irc(&mut other_bob, "KICK").await.params[..2],
            [CHANNEL, nick]
        );
    }
    example("access.remove", &removed);
    irc(&mut bob, "JOIN #space").await;
    assert_eq!(expect_irc(&mut bob, "473").await.params[1], CHANNEL);

    // Regrant by IRC, then remove through control in the same bound channel.
    irc(&mut alice, "INVITE Bob #space").await;
    assert_eq!(
        expect_irc(&mut alice, "341").await.params[1..],
        ["Bob", CHANNEL]
    );
    expect_irc(&mut bob, "INVITE").await;
    let removed_offer = action(&socket, id, "remove", Some("bob")).await;
    assert_eq!(removed_offer["result"]["granted"], false);
    assert_eq!(removed_offer["result"]["pending"], false);
    irc(&mut bob, "INVITE").await;
    assert_eq!(expect_irc(&mut bob, "337").await.params[0], "Bob");

    // Revoke by IRC, then invite through control using the original UUID.
    irc(&mut alice, "MODE #space -I *!eve@airc").await;
    irc(&mut alice, "PING :revoked").await;
    expect_irc(&mut alice, "PONG").await;
    let invited = action(&socket, id, "invite", Some("eve")).await;
    assert_proof(&invited, &before);
    assert_eq!(invited["result"]["pending"], true);
    let offer = expect_irc(&mut eve, "INVITE").await;
    assert_eq!(offer.prefix.as_deref(), Some("test.airc"));
    assert_eq!(offer.params, ["Eve", CHANNEL]);
    assert_eq!(offer.tags["airc.dev/invited-by"], "space-operator");
    irc(&mut eve, "JOIN #space").await;
    expect_irc(&mut eve, "366").await;
    irc(&mut eve, "CAP REQ :batch draft/chathistory").await;
    assert_eq!(expect_irc(&mut eve, "CAP").await.params[1], "ACK");
    irc(&mut eve, "CHATHISTORY LATEST #space * 10").await;
    assert_eq!(
        expect_irc(&mut eve, "PRIVMSG").await.params,
        [CHANNEL, "retained before Eve joined"]
    );
    expect_irc(&mut eve, "BATCH").await;

    let founder = action(&socket, id, "remove", Some("alice")).await;
    assert_eq!(founder["code"], "PROTECTED_FOUNDER");
    example("access.protected_founder", &founder);
    let opened = action(&socket, id, "open", None).await;
    assert_proof(&opened, &before);
    assert_eq!(opened["result"]["action"], "open");
    assert_eq!(opened["result"]["mode"], "open");
    assert_eq!(expect_irc(&mut eve, "MODE").await.params, [CHANNEL, "-i"]);
    example("access.open", &opened);
    irc(&mut dave, "JOIN #space").await;
    expect_irc(&mut dave, "366").await;

    config.membership_generation = Some(2);
    render(&file, &config);
    let reloaded = control(&socket, r#"{"op":"reload"}"#).await;
    assert_eq!(reloaded["ok"], true, "{reloaded}");
    let status = channel_status(&socket).await;
    assert_eq!(status["result"]["id"], id);
    assert_eq!(status["result"]["applied_generation"], 2);
    assert_eq!(status["result"]["mode"], "open");
    assert_eq!(
        status["result"]["grants"],
        json!([
            {"account":"alice","pending":false},
            {"account":"carol","pending":false},
            {"account":"eve","pending":false},
        ])
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_invite_preserves_an_offer_for_a_disconnected_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let (config, socket) = controlled(dir.path());
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let mut alice = peer(&server, "alice", "Alice", true).await;
    let mut bob_one = peer(&server, "bob", "BobOne", true).await;
    let mut bob_two = peer(&server, "bob", "BobTwo", false).await;

    irc(&mut alice, "INVITE BobTwo #space").await;
    expect_irc(&mut alice, "341").await;
    let invited = expect_irc(&mut bob_two, "INVITE").await;
    assert_eq!(invited.tags["airc.dev/invited-by"], "Alice(alice)");
    irc(&mut bob_two, "QUIT :before JOIN").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let room = control(&socket, r#"{"op":"status"}"#).await;
            if room["result"]["accounts"]["bob"]["connections"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let before = channel_status(&socket).await;
    assert_eq!(
        before["result"]["grants"],
        json!([
            {"account":"alice","pending":false},
            {"account":"bob","pending":true},
        ])
    );
    let id = before["result"]["id"].as_str().unwrap();
    let confirmed = action(&socket, id, "invite", Some("bob")).await;
    assert_proof(&confirmed, &before);
    assert_eq!(confirmed["result"]["pending"], true);
    assert_eq!(confirmed["result"]["granted"], true);
    assert_eq!(confirmed["result"]["readable"], true);
    assert_eq!(confirmed["result"]["joined_sessions"], 1);
    assert_eq!(confirmed["result"]["kicked_sessions"], 0);
    assert_no_invite(&mut bob_one).await;
    assert_eq!(channel_status(&socket).await, before);
    example("access.invite_joined_pending", &confirmed);

    let mut bob_two = peer(&server, "bob", "BobTwo", false).await;
    irc(&mut bob_two, "INVITE").await;
    let row = expect_irc(&mut bob_two, "336").await;
    assert_eq!(row.params, ["BobTwo", CHANNEL]);
    assert_eq!(row.tags["airc.dev/invited-by"], "Alice(alice)");
    expect_irc(&mut bob_two, "337").await;
    irc(&mut bob_two, "JOIN #space").await;
    expect_irc(&mut bob_two, "366").await;
    let consumed = channel_status(&socket).await;
    assert_eq!(
        consumed["result"]["grants"][1],
        json!({"account":"bob","pending":false})
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_channel_identity_rejects_replacement_and_strictly_checks_input() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, socket) = controlled(dir.path());
    let file = dir.path().join("server.toml");
    render(&file, &config);
    let server = server::start_file(&file).await.unwrap();
    let before = channel_status(&socket).await;
    let id = before["result"]["id"].as_str().unwrap();

    for fields in [
        json!({"action":"invite"}),
        json!({"action":"open","account":"bob"}),
        json!({"action":"open","account":null}),
        json!({"action":"invite","account":"BOB"}),
        json!({"action":"open","applied_generation":1}),
        json!({"action":"other"}),
    ] {
        let mut request = json!({"op":"channel_access","channel":CHANNEL,"id":id});
        request
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let reply = control(&socket, &request.to_string()).await;
        assert_eq!(reply["code"], "INVALID_REQUEST", "{reply}");
        if fields["action"] == "invite" && fields.get("account").is_none() {
            example("access.invalid_request", &reply);
        }
    }
    let missing = action(&socket, id, "invite", Some("unknown")).await;
    assert_eq!(missing["code"], "INVALID_ACCOUNT");
    example("access.invalid_account", &missing);
    let invalid_uuid = action(&socket, "not-a-uuid", "open", None).await;
    assert_eq!(invalid_uuid["code"], "INVALID_REQUEST");
    assert_eq!(channel_status(&socket).await, before);

    let original = config.channels[0].clone();
    config.channels[0].name = "#other".into();
    config.removed_channels = vec![CHANNEL.into()];
    config.membership_generation = Some(2);
    render(&file, &config);
    assert_eq!(control(&socket, r#"{"op":"reload"}"#).await["ok"], true);
    let absent = channel_status(&socket).await;
    assert_eq!(absent["result"]["state"], "absent");
    assert!(absent["result"]["id"].is_null());
    assert!(absent["result"]["mode"].is_null());
    assert_eq!(absent["result"]["joined"], json!([]));
    example("status.absent", &absent);
    let unavailable = action(&socket, id, "invite", Some("bob")).await;
    assert_eq!(unavailable["code"], "CHANNEL_UNAVAILABLE");
    example("access.unavailable", &unavailable);

    config.channels.push(original);
    config.removed_channels.clear();
    config.membership_generation = Some(3);
    render(&file, &config);
    assert_eq!(control(&socket, r#"{"op":"reload"}"#).await["ok"], true);
    let replacement = channel_status(&socket).await;
    let new_id = replacement["result"]["id"].as_str().unwrap();
    assert_ne!(new_id, id);
    let refused = action(&socket, id, "invite", Some("bob")).await;
    assert_eq!(refused["code"], "CHANNEL_REPLACED");
    assert_eq!(channel_status(&socket).await, replacement);
    example("access.replaced", &refused);

    let granted = action(&socket, new_id, "invite", Some("bob")).await;
    assert_proof(&granted, &replacement);
    assert_eq!(granted["result"]["pending"], true);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn managed_close_rolls_back_all_retained_grants_on_storage_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, socket) = controlled(dir.path());
    add_account(&mut config, "carol");
    let server = server::start(config.clone()).await.unwrap();
    let server = {
        let _guard = PROCESS_SPAWN.lock().await;
        server.shutdown().await.unwrap();
        {
            let db = rusqlite::Connection::open(&config.database).unwrap();
            db.execute_batch(
                "CREATE TRIGGER refuse_second_retained BEFORE INSERT ON channel_invites
                 WHEN new.channel='#space' AND new.account='carol'
                 BEGIN SELECT raise(ABORT,'retained grant fault'); END;",
            )
            .unwrap();
        }
        server::start(config).await.unwrap()
    };
    let _bob = peer(&server, "bob", "Bob", true).await;
    let _carol = peer(&server, "carol", "Carol", true).await;
    let before = channel_status(&socket).await;
    let id = before["result"]["id"].as_str().unwrap();
    let failed = action(&socket, id, "close_keep_joined", None).await;
    assert_eq!(failed["code"], "STORAGE_ERROR", "{failed}");
    assert_eq!(channel_status(&socket).await, before);
    example("access.storage_error", &failed);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn managed_close_requires_an_eligible_retained_operator() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, socket) = controlled(dir.path());
    config.channels[0].members = Some(vec!["alice".into(), "bob".into()]);
    config.channels[0].founder = None;
    let server = server::start(config).await.unwrap();
    let mut alice = peer(&server, "alice", "Alice", true).await;
    let before = channel_status(&socket).await;
    let id = before["result"]["id"].as_str().unwrap();
    assert_eq!(action(&socket, id, "open", None).await["ok"], true);
    irc(&mut alice, "MODE #space -I *!alice@airc").await;
    expect_irc(&mut alice, "KICK").await;
    let opened = channel_status(&socket).await;
    let denied = action(&socket, id, "close_keep_joined", None).await;
    assert_eq!(denied["code"], "NO_ELIGIBLE_OPERATOR", "{denied}");
    assert_eq!(channel_status(&socket).await, opened);
    example("access.no_eligible_operator", &denied);
    server.shutdown().await.unwrap();
}

async fn status_line(socket: &Path) -> String {
    let mut stream = BufReader::new(tokio::net::UnixStream::connect(socket).await.unwrap());
    stream
        .get_mut()
        .write_all(b"{\"op\":\"channel_status\",\"channel\":\"#space\"}\n")
        .await
        .unwrap();
    let mut line = String::new();
    tokio::time::timeout(
        Duration::from_secs(8),
        tokio::io::AsyncBufReadExt::read_line(&mut stream, &mut line),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(line.len() <= SOCKET_LIMIT);
    assert!(line.ends_with('\n'));
    line
}

#[tokio::test]
async fn control_status_is_complete_at_the_byte_limit_and_refuses_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let (config, socket) = controlled(dir.path());
    let sample = server::start(config).await.unwrap();
    let status = status_line(&socket).await;
    sample.shutdown().await.unwrap();

    let mut empty: Value = serde_json::from_str(&status).unwrap();
    empty["result"]["grants"] = json!([]);
    // Legacy import now supplies the whole requested roster for this fresh channel.
    empty["result"]["mode"] = json!("closed");
    let base = serde_json::to_vec(&empty).unwrap().len() + 1;
    let entry = serde_json::to_vec(&json!({"account":"a".repeat(24),"pending":false}))
        .unwrap()
        .len()
        + 1;
    let max_with_long_names = (SOCKET_LIMIT - base + 1) / entry;
    let extra = (SOCKET_LIMIT - base + 1) % entry;
    let entries = if extra == 0 {
        max_with_long_names
    } else {
        max_with_long_names + 1
    };
    let shorten = (base + entries * entry - 1) - SOCKET_LIMIT;
    let names = (0..entries)
        .map(|i| {
            let length = 24 - (shorten.saturating_sub(i * 16)).min(16);
            let tag = format!("a{i:07}");
            format!("{tag:0<length$}")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        base + names
            .iter()
            .map(|name| entry - (24 - name.len()))
            .sum::<usize>()
            - 1,
        SOCKET_LIMIT
    );

    // Provision separate fresh stores for the managed maximum, the exact byte
    // boundary and the standalone oversized roster.
    for (number, overflow) in [(1025, false), (entries, false), (entries + 1, true)] {
        let case_dir = tempfile::tempdir().unwrap();
        let (mut config, socket) = controlled(case_dir.path());
        config.accounts.clear();
        let mut roster = names.iter().take(number).cloned().collect::<Vec<_>>();
        if overflow {
            roster.push("extra".into());
        }
        for name in &roster {
            add_account(&mut config, name);
        }
        config.channels[0].members = Some(roster);
        config.channels[0].operators = vec![names[0].clone()];
        config.channels[0].founder = Some(names[0].clone());
        let server = server::start(config.clone()).await.unwrap();
        let reply = status_line(&socket).await;
        let parsed: Value = serde_json::from_str(&reply).unwrap();
        if overflow {
            assert_eq!(
                parsed,
                json!({
                    "ok":false,
                    "code":"REPLY_TOO_LARGE",
                    "error":"Channel status exceeds the control reply limit. Ask a joined operator to list grants with MODE #space +I.",
                })
            );
            example("status.too_large", &parsed);
        } else {
            assert_eq!(
                parsed["ok"],
                true,
                "{}",
                parsed.get("error").unwrap_or(&Value::Null)
            );
            let grants = parsed["result"]["grants"].as_array().unwrap();
            assert_eq!(grants.len(), number);
            assert!(
                grants
                    .windows(2)
                    .all(|pair| pair[0]["account"].as_str() < pair[1]["account"].as_str())
            );
            if number == entries {
                assert_eq!(reply.len(), SOCKET_LIMIT);
            }
        }
        server.shutdown().await.unwrap();
    }
}
