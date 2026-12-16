use super::*;
use airc::config::InitialChannelMode;

const END: &str = "End of channel invite exception list";

async fn list(peer: &mut Peer, command: &str) -> Vec<String> {
    peer.send(command).await;
    let mut entries = Vec::new();
    loop {
        let reply = peer.next().await;
        assert_eq!(reply.params[1], "#work");
        match reply.command.as_str() {
            "346" => {
                assert_eq!(reply.params.len(), 3);
                entries.push(reply.params[2].clone());
            }
            "347" => {
                assert_eq!(reply.params.len(), 3);
                assert_eq!(reply.params[2], END);
                return entries;
            }
            _ => panic!("unexpected invite-list reply: {reply:?}"),
        }
        assert!(entries.len() <= 1200);
    }
}

async fn mode(peer: &mut Peer, modes: &str, expected: &[&str]) {
    peer.send(&format!("MODE #work {modes}")).await;
    assert_eq!(peer.until("MODE").await.params, expected);
}

#[tokio::test]
async fn invite_masks_are_canonical_and_lists_are_operator_only() {
    let mut fixture = Fixture::new();
    fixture.config.accounts.push(Account {
        name: "{qa}".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    let server = fixture.start().await;
    let mut human = Peer::login_as(&server, "human", "Operator", None).await;
    let my_info = human.until("004").await;
    assert!(my_info.params[4].contains('I'));
    assert!(my_info.params[4].contains('i'));
    let support = human.until("005").await;
    assert!(support.params.len() < 15);
    for value in ["CHANMODES=bI,,,imnt", "INVEX=I", "MAXLIST=b:100"] {
        assert!(support.params.iter().any(|param| param == value));
    }
    human.join().await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.send("MODE #work I").await;
    alice.until("442").await;
    alice.join().await;
    alice.send("MODE #work +I").await;
    alice.until("482").await;
    human.until("JOIN").await;
    human.send("MODE #work -I *!human@airc").await;
    assert_eq!(
        human.until("696").await.params[1..],
        [
            "#work",
            "I",
            "*!human@airc",
            "The last eligible grant is protected. Ask the server operator to designate an eligible successor.",
        ]
    );
    assert!(human.through_pong("protected-grant").await.is_empty());
    assert_eq!(
        list(&mut human, "MODE #work I").await,
        ["*!alice@airc", "*!bob@airc", "*!human@airc"]
    );
    for mask in [
        "alice!*@airc",
        "*!ali?e@airc",
        "*!alice@elsewhere",
        "$a:alice",
        "*!missing@airc",
    ] {
        human.send(&format!("MODE #work +I {mask}")).await;
        assert_eq!(human.until("696").await.params[1..3], ["#work", "I"]);
    }
    for request in ["MODE #work -I", "MODE #work -i+Ib *!outsider@airc"] {
        human.send(request).await;
        assert_eq!(human.until("461").await.params[1], "MODE");
    }
    human.send("MODE #work").await;
    assert_eq!(human.until("324").await.params[1..], ["#work", "+int"]);
    assert_eq!(
        list(&mut human, "MODE #work +I").await,
        ["*!alice@airc", "*!bob@airc", "*!human@airc"]
    );
    human
        .send("MODE #work +Ibv *![QA]@AIRC *!bad@airc alice")
        .await;
    for expected in [
        ["#work", "+I", "*!{qa}@airc"],
        ["#work", "+b", "*!bad@airc"],
        ["#work", "+v", "alice"],
    ] {
        assert_eq!(human.until("MODE").await.params, expected);
    }
    let changes = alice.through_pong("mode-test-barrier").await;
    assert_eq!(
        changes
            .iter()
            .filter(|reply| reply.command == "MODE")
            .map(|reply| reply.params[1].as_str())
            .collect::<Vec<_>>(),
        ["+b", "+v"]
    );
    human.send("MODE #work +I *!{qa}@airc").await;
    human.send("MODE #work -I *!outsider@airc").await;
    assert!(human.through_pong("mode-test-barrier").await.is_empty());
    human.send("NICK Changed").await;
    human.until("NICK").await;
    human.send("MODE #work +I *!{qa}@airc").await;
    assert!(human.through_pong("mode-test-barrier").await.is_empty());
    server.shutdown().await.unwrap();

    let database = rusqlite::Connection::open(&fixture.config.database).unwrap();
    let pending = database.query_row(
        "SELECT set_by, pending, invited_by FROM channel_invites WHERE channel = '#work' AND account = '{qa}'",
        [],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, String>(2)?)),
    ).unwrap();
    assert_eq!(
        pending,
        ("Operator!human@airc".into(), true, "Operator(human)".into())
    );
    drop(database);
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    assert_eq!(
        list(&mut human, "MODE #work +I").await,
        ["*!alice@airc", "*!bob@airc", "*!human@airc", "*!{qa}@airc"]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invite_only_and_revoke_remove_the_right_live_sessions() {
    let mut fixture = Fixture::new();
    let channel = &mut fixture.config.channels[0];
    channel.members = None;
    channel.founder = Some("human".into());
    channel.operators.push("alice".into());
    channel.initial_mode = InitialChannelMode::Open;
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    let mut alice = Peer::login(&server, "alice", false).await;
    let mut bob = Peer::login(&server, "bob", false).await;
    let mut bob2 = Peer::login_as(&server, "bob", "BobOther", None).await;
    human.join().await;
    alice.join().await;
    bob.join().await;
    bob2.join().await;
    human.through_pong("joined-operators").await;
    alice.send("MODE #work +i").await;
    assert_eq!(
        alice.until("696").await.params[1..],
        ["#work", "i", "*", "Grant your own account +I first."]
    );
    mode(&mut human, "+I *!bob@airc", &["#work", "+I", "*!bob@airc"]).await;
    human.send("KICK #work bob :plain kick").await;
    bob.until("KICK").await;
    human.until("KICK").await;
    assert_eq!(
        list(&mut human, "MODE #work I").await,
        ["*!bob@airc", "*!human@airc"]
    );
    bob.join().await;
    mode(&mut human, "-I *!bob@airc", &["#work", "-I", "*!bob@airc"]).await;
    for (peer, nick) in [(&mut bob, "bob"), (&mut bob2, "BobOther")] {
        let replies = peer.through_pong("mode-test-barrier").await;
        assert!(
            replies.iter().any(|reply| reply.command == "KICK"
                && reply.params == ["#work", nick, "Membership revoked"]),
            "{replies:?}"
        );
        assert!(!replies.iter().any(|reply| reply.command == "MODE"));
        peer.join().await;
    }
    mode(&mut human, "+I *!bob@airc", &["#work", "+I", "*!bob@airc"]).await;
    mode(&mut human, "+i", &["#work", "+i"]).await;
    let replies = alice.through_pong("mode-test-barrier").await;
    assert!(
        replies.iter().any(|reply| reply.command == "KICK"
            && reply.params == ["#work", "alice", "Membership revoked"])
    );
    assert!(
        !replies
            .iter()
            .any(|reply| reply.command == "MODE" && reply.params[1] == "+i")
    );
    alice.send("JOIN #work").await;
    alice.until("473").await;
    bob.send("MODE #work").await;
    assert_eq!(bob.until("324").await.params[1..], ["#work", "+int"]);
    human.send("MODE #work -I *!human@airc").await;
    assert_eq!(
        human.until("696").await.params[1..],
        [
            "#work",
            "I",
            "*!human@airc",
            "The last eligible grant is protected. Grant an eligible successor with +I first.",
        ]
    );
    assert!(human.through_pong("protected-grant").await.is_empty());
    assert_eq!(
        list(&mut human, "MODE #work I").await,
        ["*!bob@airc", "*!human@airc"]
    );
    mode(
        &mut human,
        "+b *!alice@airc",
        &["#work", "+b", "*!alice@airc"],
    )
    .await;
    mode(
        &mut human,
        "+I *!alice@airc",
        &["#work", "+I", "*!alice@airc"],
    )
    .await;
    alice.send("JOIN #work").await;
    alice.until("474").await;
    mode(&mut human, "-i", &["#work", "-i"]).await;
    assert_eq!(
        list(&mut human, "MODE #work I").await,
        ["*!alice@airc", "*!bob@airc", "*!human@airc"]
    );
    human.send("MODE #work -I+i *!human@airc").await;
    assert_eq!(human.until("KICK").await.params[..2], ["#work", "human"]);
    assert_eq!(human.until("442").await.params[1], "#work");
    human.join().await;
    human.send("MODE #work").await;
    assert_eq!(human.until("324").await.params[1..], ["#work", "+nt"]);
    mode(
        &mut human,
        "-I *!alice@airc",
        &["#work", "-I", "*!alice@airc"],
    )
    .await;
    mode(&mut human, "-I *!bob@airc", &["#work", "-I", "*!bob@airc"]).await;
    assert!(list(&mut human, "MODE #work I").await.is_empty());
    server.shutdown().await.unwrap();

    let identity = || {
        rusqlite::Connection::open(&fixture.config.database)
            .unwrap()
            .query_row(
                "SELECT id, founder FROM channel_lifecycle JOIN channels USING (name) WHERE name = '#work'",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap()
    };
    let before = identity();
    assert_eq!(before.1, "human");
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work").await;
    assert_eq!(human.until("324").await.params[1..], ["#work", "+nt"]);
    assert!(list(&mut human, "MODE #work I").await.is_empty());
    server.shutdown().await.unwrap();
    assert_eq!(identity(), before);
}

#[tokio::test]
async fn restricted_channel_keeps_its_successor_after_founder_revocation_and_restart() {
    let mut fixture = Fixture::new();
    let channel = &mut fixture.config.channels[0];
    channel.members = None;
    channel.founder = Some("human".into());
    channel.operators.push("alice".into());
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    mode(
        &mut human,
        "+I *!alice@airc",
        &["#work", "+I", "*!alice@airc"],
    )
    .await;
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.join().await;
    mode(
        &mut alice,
        "-I *!human@airc",
        &["#work", "-I", "*!human@airc"],
    )
    .await;
    assert_eq!(human.until("KICK").await.params[..2], ["#work", "human"]);
    server.shutdown().await.unwrap();

    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.send("JOIN #work").await;
    assert_eq!(human.until("473").await.params[1], "#work");
    let mut alice = Peer::login(&server, "alice", false).await;
    alice.join().await;
    alice.send("MODE #work").await;
    assert_eq!(alice.until("324").await.params[1..], ["#work", "+int"]);
    assert_eq!(list(&mut alice, "MODE #work I").await, ["*!alice@airc"]);
    mode(&mut alice, "+m", &["#work", "+m"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invite_list_reports_exact_wire_bytes_without_partial_replies() {
    let mut fixture = Fixture::new();
    fixture.config.server_name = "s".repeat(63);
    fixture.config.limits.history_page_bytes = 64 * 1024;
    fixture.config.limits.multiline_bytes = 1024;
    fixture.config.limits.multiline_lines = 2;
    let accounts = (0..1100)
        .map(|i| format!("agent{i:019}"))
        .collect::<Vec<_>>();
    fixture
        .config
        .accounts
        .extend(accounts.iter().map(|name| Account {
            name: name.clone(),
            token_sha256: token_hash(TOKEN),
            system_publish: Vec::new(),
        }));
    let members = fixture.config.channels[0].members.as_mut().unwrap();
    members.extend(accounts);
    members.sort();
    let masks = members
        .iter()
        .map(|name| format!("*!{name}@airc"))
        .collect::<Vec<_>>();
    let bytes = masks
        .iter()
        .map(|mask| ("346", mask.as_str()))
        .chain([("347", END)])
        .map(|(code, value)| {
            let mut line = Message::new(code, ["human", "#work", value]);
            line.prefix = Some(fixture.config.server_name.clone());
            line.encode().unwrap().len()
        })
        .sum::<usize>();
    fixture.config.limits.outbound_bytes = bytes;
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    assert!(human.through_pong("mode-test-barrier").await.is_empty());
    assert_eq!(list(&mut human, "MODE #work I").await, masks);
    server.shutdown().await.unwrap();

    fixture.config.limits.outbound_bytes -= 1;
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work +I").await;
    let replies = human.through_pong("mode-test-barrier").await;
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].command, "FAIL");
    assert_eq!(
        replies[0].params,
        [
            "MODE",
            "LIST_TOO_LARGE",
            "#work",
            &format!(
                "Ask the server operator to raise limits.outbound_bytes to at least {bytes} and restart aircd."
            ),
        ]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn wire_revoke_blocks_one_channel_and_keeps_the_other_join() {
    let mut fixture = Fixture::new();
    let mut second = fixture.config.channels[0].clone();
    second.name = "#second".into();
    fixture.config.channels.push(second);
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", true).await;
    human.join().await;
    let caps = format!("{PINS_CAPS} airc.dev/channel-pin-reads airc.dev/catch-up draft/multiline");
    let mut alice = Peer::login_caps(&server, "alice", Some(&caps)).await;
    alice.join().await;
    alice.send("QUIT :create a catch-up checkpoint").await;
    human.until("QUIT").await;
    let mut alice = Peer::login_caps(&server, "alice", Some(&caps)).await;
    alice.join().await;
    alice.send("JOIN #second").await;
    alice.until("366").await;

    let http = reqwest::Client::new();
    let base = format!("http://{}", server.artifact_address.unwrap());
    let endpoint = format!("{base}/v2/channels/%23work/artifacts");
    let stored = raw_upload(&http, &endpoint, "alice", "retained.txt", b"retained").await;
    assert_eq!(stored.status(), 201);
    let receipt: serde_json::Value = stored.json().await.unwrap();
    let artifact = receipt["url"].as_str().unwrap();
    alice.until("PRIVMSG").await;
    let staged = raw_upload(
        &http,
        &format!("{base}/v2/channels/%23work/staged"),
        "alice",
        "stage.txt",
        b"stage",
    )
    .await;
    assert_eq!(staged.status(), 201);
    let stage: serde_json::Value = staged.json().await.unwrap();
    let stage_id = stage["id"].as_str().unwrap();

    alice.send("BATCH +pending draft/multiline #work").await;
    alice
        .send("@batch=pending PRIVMSG #work :must not land")
        .await;
    assert!(alice.through_pong("batch-open").await.is_empty());
    mode(
        &mut human,
        "-I *!alice@airc",
        &["#work", "-I", "*!alice@airc"],
    )
    .await;
    assert_eq!(
        alice.until("KICK").await.params,
        ["#work", "alice", "Membership revoked"]
    );
    assert_eq!(alice.until("FAIL").await.params[1], "MULTILINE_INVALID");
    alice.send("BATCH -pending").await;
    alice.through_pong("batch-ended").await;
    for (request, command) in [
        ("JOIN #work", "473"),
        ("NAMES #work", "442"),
        ("TOPIC #work", "442"),
        ("MODE #work", "442"),
        ("PRIVMSG #work :denied", "404"),
        ("TAGMSG #work", "404"),
        ("CHATHISTORY LATEST #work * 1", "FAIL"),
        ("PINS READ #work * 1", "FAIL"),
    ] {
        alice.send(request).await;
        let reply = alice.next().await;
        assert_eq!(reply.command, command, "{request}: {reply:?}");
        if command == "FAIL" {
            assert_eq!(reply.params[1], "INVALID_TARGET");
        }
    }
    alice.send("NOTICE #work :silent refusal").await;
    assert!(alice.through_pong("notice").await.is_empty());
    alice.send("WHO #work").await;
    assert!(
        alice
            .through_pong("who")
            .await
            .iter()
            .all(|reply| reply.command != "352")
    );
    alice.send("LIST").await;
    let visible = alice.through_pong("list").await;
    let names = visible
        .iter()
        .filter(|reply| reply.command == "322")
        .map(|reply| reply.params[1].as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["#second"]);
    let catchup = alice.history("CATCHUP").await;
    assert_eq!(catchup.len(), 1);
    assert_eq!(catchup[0].params[..2], ["CHANNEL", "#second"]);

    let download = http
        .get(artifact)
        .basic_auth("alice", Some(TOKEN))
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), 404);
    assert_eq!(
        http.get(artifact)
            .basic_auth("human", Some(TOKEN))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let denied = UploadReservation::begin(&http, &endpoint, "alice", "new.txt", b"bytes")
        .await
        .unwrap_err();
    assert_eq!(denied.status(), 404);
    alice.send("PRIVMSG #second :still joined").await;
    assert_eq!(
        alice.until("PRIVMSG").await.params,
        ["#second", "still joined"]
    );
    let targets = alice.history("CHATHISTORY TARGETS timestamp=1970-01-01T00:00:00.000Z timestamp=2100-01-01T00:00:00.000Z 10").await;
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].params[1], "#second");

    mode(
        &mut human,
        "+I *!alice@airc",
        &["#work", "+I", "*!alice@airc"],
    )
    .await;
    alice.join().await;
    alice
        .send(&format!(
            "@+airc-attach={stage_id}@0 PRIVMSG #work :[Image #1]"
        ))
        .await;
    assert_eq!(alice.until("FAIL").await.params[1], "ATTACHMENTS");
    let history = alice.history("CHATHISTORY LATEST #work * 10").await;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].tags["msgid"], receipt["msgid"]);
    server.shutdown().await.unwrap();
}
