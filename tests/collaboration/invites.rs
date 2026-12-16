use super::*;
use airc::config::{InitialChannelMode, multiline_wire_bytes};

const CAP: &str = "message-tags airc.dev/invites";
const META: &str = "airc.dev/invited-by";
const ACCOUNT: &str = "airc.dev/invite-account";
const CONTROL: &str = "airc.dev/control-id";
const ID: &str = "0123456789abcdef0123456789abcdef";

async fn control(peer: &mut Peer, command: &str, numeric: &str) -> Message {
    peer.send(&format!("@+{CONTROL}={ID} {command}")).await;
    let reply = peer.until(numeric).await;
    assert_eq!(reply.tags[CONTROL], ID);
    reply
}

async fn pending(peer: &mut Peer, nick: &str) -> Vec<(String, Option<String>)> {
    peer.send("INVITE").await;
    let mut offers = Vec::new();
    for _ in 0..=128 {
        let reply = peer.next().await;
        assert_eq!(reply.prefix.as_deref(), Some("test.airc"));
        assert_eq!(reply.params.len(), 2);
        assert_eq!(reply.params[0], nick);
        match reply.command.as_str() {
            "336" => offers.push((reply.params[1].clone(), reply.tags.get(META).cloned())),
            "337" => {
                assert_eq!(reply.params[1], "End of /INVITE list");
                return offers;
            }
            _ => panic!("unexpected INVITE listing: {reply:?}"),
        }
    }
    panic!("missing invitation list terminator");
}

#[tokio::test]
async fn invite_correlates_the_current_nick_and_keeps_private_tags_off_observer_copies() {
    let mut fixture = Fixture::new();
    fixture.config.channels[0].operators.push("alice".into());
    fixture.config.accounts.push(Account {
        name: "guest".into(),
        token_sha256: token_hash(TOKEN),
        system_publish: Vec::new(),
    });
    let server = fixture.start().await;
    let mut human = Peer::login_as(&server, "human", "Operator", Some(CAP)).await;
    let mut alice = Peer::login_caps(
        &server,
        "alice",
        Some("message-tags airc.dev/invites invite-notify"),
    )
    .await;
    let mut bob = Peer::login_caps(&server, "bob", Some("message-tags invite-notify")).await;
    let mut former = Peer::login_as(&server, "outsider", "Recycled", Some(CAP)).await;
    human.join().await;
    alice.join().await;
    bob.join().await;
    former.send("NICK Other").await;
    former.until("NICK").await;
    let mut target = Peer::login_as(&server, "guest", "Recycled", Some(CAP)).await;

    for (command, code, tail) in [
        ("INVITE Recycled #missing", "403", "#missing"),
        ("INVITE Unknown #work", "401", "Unknown"),
        ("INVITE bob #work", "443", "bob"),
        ("INVITE Recycled", "461", "INVITE"),
    ] {
        let reply = control(&mut human, command, code).await;
        assert_eq!(reply.params[1], tail);
        assert_eq!(reply.tags.len(), 1);
        if code == "443" {
            assert_eq!(reply.params[2], "#work");
        }
    }
    let reply = control(&mut former, "INVITE Unknown #work", "442").await;
    assert_eq!(reply.params[1], "#work");
    let reply = control(&mut former, "KICK #work bob", "442").await;
    assert_eq!(reply.params[1], "#work");
    let reply = control(&mut human, "KICK #work Unknown", "441").await;
    assert_eq!(reply.params[1..3], ["Unknown", "#work"]);
    bob.send("INVITE Unknown #work").await;
    let reply = bob.until("482").await;
    assert_eq!(reply.params[1], "#work");
    assert!(reply.tags.is_empty());
    human
        .send(&format!("@+{CONTROL}=INVALID INVITE Recycled #work"))
        .await;
    let invalid = human.until("FAIL").await;
    assert_eq!(invalid.params[..2], ["INVITE", "INVALID_PARAMS"]);
    assert!(invalid.tags.is_empty());
    target.send("JOIN #work").await;
    target.until("473").await;

    human.send(&format!(
        "@+{CONTROL}={ID};{META}=Fake(fake);{ACCOUNT}=outsider;{CONTROL}=forged INVITE recycled #WORK"
    )).await;
    let accepted = human.until("341").await;
    assert_eq!(accepted.params, ["Operator", "Recycled", "#work"]);
    assert_eq!(accepted.tags[ACCOUNT], "guest");
    assert_eq!(accepted.tags[CONTROL], ID);
    assert_eq!(accepted.tags.len(), 2);

    let direct = target.until("INVITE").await;
    assert_eq!(direct.prefix.as_deref(), Some("Operator!human@airc"));
    assert_eq!(direct.params, ["Recycled", "#work"]);
    assert_eq!(direct.tags[META], "Operator(human)");
    assert_eq!(direct.tags.len(), 1);
    let observed = alice.until("INVITE").await;
    assert_eq!(observed.prefix, direct.prefix);
    assert_eq!(observed.params, direct.params);
    assert!(observed.tags.is_empty());
    for peer in [&mut human, &mut bob, &mut former] {
        assert!(
            peer.through_pong("only-target-and-observer")
                .await
                .iter()
                .all(|message| message.command != "INVITE")
        );
    }
    assert!(pending(&mut former, "Other").await.is_empty());

    target.join().await;
    human.send(&format!(
        "@+{CONTROL}={ID};+{META}=Fake(fake);+{ACCOUNT}=outsider;{META}=Fake(fake);+example=kept PRIVMSG #work :plain text"
    )).await;
    let chat = target.until("PRIVMSG").await;
    assert_eq!(chat.tags["+example"], "kept");
    for name in [CONTROL, META, ACCOUNT] {
        assert!(!chat.tags.contains_key(name));
        assert!(!chat.tags.contains_key(&format!("+{name}")));
    }
    human.send("CAP REQ :-airc.dev/invites").await;
    assert_eq!(human.until("CAP").await.params[1], "ACK");
    human
        .send(&format!("@+{CONTROL}={ID} INVITE Other #work"))
        .await;
    let accepted = human.until("341").await;
    assert_eq!(accepted.params, ["Operator", "Other", "#work"]);
    assert_eq!(accepted.tags[ACCOUNT], "outsider");
    assert_eq!(accepted.tags.len(), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invite_caps_are_independent_and_the_maximum_ls_frame_fits() {
    let mut fixture = Fixture::new();
    fixture.config.server_name = "s".repeat(63);
    fixture.config.limits.multiline_bytes = 1024 * 1024;
    fixture.config.limits.multiline_lines = 4096;
    fixture.config.limits.outbound_bytes =
        2 * multiline_wire_bytes(&fixture.config.limits) + fixture.config.limits.history_page_bytes;
    let server = fixture.start().await;
    let nick = "a".repeat(24);
    let mut peer = Peer::login_as(&server, "alice", &nick, None).await;
    peer.send("CAP LS 302").await;
    let ls = peer.until("CAP").await;
    assert_eq!(ls.params[..2], [nick, "LS".into()]);
    assert_eq!(ls.encode().unwrap().len(), 460);
    for cap in ["airc.dev/invites", "invite-notify"] {
        assert!(
            ls.params[2]
                .split_ascii_whitespace()
                .any(|entry| entry == cap)
        );
    }
    for (request, outcome) in [
        ("airc.dev/invites invite-notify", "NAK"),
        ("invite-notify", "ACK"),
        ("message-tags airc.dev/invites", "ACK"),
        ("-message-tags -invite-notify", "NAK"),
        ("-message-tags -airc.dev/invites", "ACK"),
    ] {
        peer.send(&format!("CAP REQ :{request}")).await;
        assert_eq!(peer.until("CAP").await.params[1], outcome);
        if request == "airc.dev/invites invite-notify" {
            peer.send("CAP LIST").await;
            let caps = peer.until("CAP").await;
            assert_eq!(caps.params[2], "cap-notify");
        }
    }
    peer.send("CAP LIST").await;
    assert_eq!(
        peer.until("CAP").await.params[2],
        "cap-notify invite-notify"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn offline_offers_survive_restart_and_ban_refusal_consumes_only_its_offer() {
    let mut fixture = Fixture::new();
    let mut second = fixture.config.channels[0].clone();
    second.name = "#annex".into();
    fixture.config.channels.push(second);
    let server = fixture.start().await;
    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("JOIN #annex").await;
    assert_eq!(human.until("366").await.params[1], "#annex");
    for channel in ["#work", "#annex"] {
        human
            .send(&format!("MODE {channel} +I *!outsider@airc"))
            .await;
        assert_eq!(
            human.until("MODE").await.params,
            [channel, "+I", "*!outsider@airc"]
        );
    }
    server.shutdown().await.unwrap();
    let server = fixture.start().await;
    let mut first = Peer::login_as(&server, "outsider", "First", Some(CAP)).await;
    let mut second = Peer::login_as(&server, "outsider", "Second", None).await;
    first.through_pong("registered").await;
    second.through_pong("registered").await;
    let invite = Some("human(human)".to_owned());
    let expected = [
        ("#annex".into(), invite.clone()),
        ("#work".into(), invite.clone()),
    ];
    assert_eq!(pending(&mut first, "First").await, expected);
    first
        .send(&format!(
            "@+{CONTROL}={ID} PART #work,#annex :keep the offers"
        ))
        .await;
    assert_eq!(
        first.until("FAIL").await.params[..2],
        ["PART", "INVALID_PARAMS"]
    );
    assert_eq!(pending(&mut first, "First").await, expected);
    assert_eq!(
        pending(&mut second, "Second").await,
        [("#annex".into(), None), ("#work".into(), None)]
    );

    let mut human = Peer::login(&server, "human", false).await;
    human.join().await;
    human.send("MODE #work +b *!outsider@airc").await;
    human.until("MODE").await;
    first.send("JOIN #work").await;
    assert_eq!(first.until("474").await.params[1], "#work");
    assert_eq!(
        pending(&mut first, "First").await,
        [("#annex".into(), invite)]
    );
    first.send("JOIN #annex").await;
    first.until("366").await;
    assert!(pending(&mut second, "Second").await.is_empty());
    second.send("JOIN #annex").await;
    second.until("366").await;
    human.send("MODE #work -b *!outsider@airc").await;
    human.until("MODE").await;
    first.join().await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mode_offer_and_explicit_reinvite_follow_account_departures() {
    let mut fixture = Fixture::new();
    let channel = &mut fixture.config.channels[0];
    channel.members = None;
    channel.initial_mode = InitialChannelMode::Open;
    channel.founder = Some("human".into());
    let server = fixture.start().await;
    let mut human = Peer::login_as(&server, "human", "Op", Some(CAP)).await;
    let mut first = Peer::login_as(&server, "alice", "First", Some(CAP)).await;
    let mut second = Peer::login_as(&server, "alice", "Second", Some(CAP)).await;
    let mut legacy = Peer::login_as(&server, "alice", "Legacy", None).await;
    human.join().await;
    first.join().await;
    legacy.through_pong("registered").await;
    second.through_pong("registered").await;
    human.send("MODE #work +I *!alice@airc").await;
    assert_eq!(
        human.until("MODE").await.params,
        ["#work", "+I", "*!alice@airc"]
    );
    assert_eq!(second.until("INVITE").await.tags[META], "Op(human)");
    let raw = legacy.until("INVITE").await;
    assert_eq!(raw.params, ["Legacy", "#work"]);
    assert!(raw.tags.is_empty());
    assert!(first.through_pong("already-joined").await.is_empty());
    human.send("MODE #work +I *!alice@airc").await;
    assert!(human.through_pong("duplicate").await.is_empty());
    assert!(second.through_pong("duplicate").await.is_empty());

    human.send("NICK Changed").await;
    human.until("NICK").await;
    first.until("NICK").await;
    control(&mut human, "INVITE Second #work", "341").await;
    assert_eq!(second.until("INVITE").await.tags[META], "Changed(human)");
    assert!(legacy.through_pong("nick-invite").await.is_empty());
    assert_eq!(
        pending(&mut second, "Second").await,
        [("#work".into(), Some("Changed(human)".into()))]
    );
    let reply = control(&mut second, "PART #work :leaving, for now", "442").await;
    assert_eq!(reply.params[1], "#work");
    assert!(first.through_pong("absent-part").await.is_empty());
    assert!(pending(&mut second, "Second").await.is_empty());

    control(&mut human, "INVITE Second #work", "341").await;
    second.until("INVITE").await;

    first
        .send(&format!(
            "@+{CONTROL}={ID} PART #work :leaving while joined"
        ))
        .await;
    assert_eq!(first.until("PART").await.params, ["#work"]);
    let peer_copy = human.until("PART").await;
    assert_eq!(peer_copy.params, ["#work"]);
    assert!(!peer_copy.tags.contains_key(CONTROL));
    assert!(pending(&mut second, "Second").await.is_empty());

    first.join().await;
    control(&mut human, "INVITE Second #work", "341").await;
    second.until("INVITE").await;
    let own = control(&mut human, "KICK #work First", "KICK").await;
    let copy = first.until("KICK").await;
    assert_eq!(copy.params, own.params);
    assert_eq!(copy.params[..2], ["#work", "First"]);
    assert!(!copy.tags.contains_key(CONTROL));
    assert!(pending(&mut second, "Second").await.is_empty());

    human.send("MODE #work +i").await;
    human.until("MODE").await;
    first.join().await;
    control(&mut human, "INVITE Second #work", "341").await;
    second.until("INVITE").await;
    human.send("MODE #work -I *!alice@airc").await;
    human.until("MODE").await;
    assert!(pending(&mut second, "Second").await.is_empty());
    second.send("JOIN #work").await;
    assert_eq!(second.until("473").await.params[1], "#work");
    let own = control(&mut human, "KICK #work Changed", "KICK").await;
    assert_eq!(own.params[..2], ["#work", "Changed"]);
    assert!(human.through_pong("single-self-kick").await.is_empty());
    human.join().await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invite_storage_failure_does_not_send_a_receipt_or_a_partial_departure() {
    let mut fixture = Fixture::new();
    let mut second = fixture.config.channels[0].clone();
    second.name = "#fail".into();
    fixture.config.channels.push(second);
    fixture.start().await.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(&fixture.config.database).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse_invite BEFORE INSERT ON channel_invites
         WHEN new.channel='#fail' AND new.pending=1 BEGIN SELECT raise(ABORT,'invite fault'); END;
         CREATE TRIGGER refuse_consumption BEFORE UPDATE OF pending ON channel_invites
         WHEN old.channel='#work' AND old.pending=1 AND new.pending=0
         BEGIN SELECT raise(ABORT,'consumption fault'); END;",
    )
    .unwrap();
    drop(db);
    let server = fixture.start().await;
    let mut human = Peer::login_caps(&server, "human", Some(CAP)).await;
    human.join().await;
    human.send("JOIN #fail").await;
    human.until("366").await;
    let mut outsider = Peer::login_caps(&server, "outsider", Some(CAP)).await;
    outsider.through_pong("registered").await;

    let refused = control(&mut human, "INVITE outsider #fail", "400").await;
    assert_eq!(refused.tags.len(), 1);
    assert!(outsider.through_pong("failed-offer").await.is_empty());
    outsider.send("JOIN #fail").await;
    outsider.until("473").await;
    control(&mut human, "INVITE outsider #work", "341").await;
    outsider.until("INVITE").await;

    outsider.send("JOIN #work").await;
    outsider.until("400").await;
    assert!(human.through_pong("failed-join").await.is_empty());
    control(&mut outsider, "PART #work", "400").await;
    assert!(human.through_pong("failed-part").await.is_empty());
    assert_eq!(
        pending(&mut outsider, "outsider").await,
        [("#work".into(), Some("human(human)".into()))]
    );
    server.shutdown().await.unwrap();
}
