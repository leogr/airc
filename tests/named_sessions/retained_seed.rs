use super::*;
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

const LEGACY_INPUT: &str = r##"
unix = "irc.sock"
account = "alice"
nick = "alice"
token_file = "token"
channels = ["#space"]
"##;

const CURRENT_INPUT: &str = r#"
unix = "irc.sock"
account = "alice"
nick = "alice"
token_file = "token"
channels = []
previous_space_seed = true
"#;

async fn cli_at(f: &Fixture, binary: &Path, args: &[&str]) -> Output {
    let phase = Phase::new("cli_at", cli_verb(args), "retained store", CLI_BUDGET);
    phase
        .run(
            tokio::process::Command::new(binary)
                .arg("--state-dir")
                .arg(&f.root)
                .args(args)
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .0
        .unwrap()
}

async fn before_cutover(f: &Fixture, binary: &Path, args: &[&str]) -> String {
    let result = cli_at(f, binary, args).await;
    assert_exit(&result, 0);
    text(&result)
}

#[tokio::test]
async fn retained_space_seed_migration_preserves_a_part_and_pending_delivery() {
    let mut f = Fixture::new();
    f.config.listen = None;
    f.config.listen_unix = Some(f.dir.path().join("irc.sock"));
    f.config.channels[0].name = "#space".into();
    f.config.channels.push(Channel {
        name: "#trial".into(),
        members: Some(vec!["alice".into(), "human".into()]),
        operators: vec!["human".into()],
        ..Channel::default()
    });
    let server = f.start().await;
    let config_file = f.dir.path().join("alice.toml");
    let config_path = config_file.to_str().unwrap();
    let token = f.dir.path().join("token");
    write_private(&token, TOKEN.as_bytes()).unwrap();
    write_private(&config_file, LEGACY_INPUT.as_bytes()).unwrap();
    let connect = ["connect", "trial", "--config", config_path];
    let disconnect = ["disconnect", "trial"];

    // The usual suite uses the just-built CLI. An isolated compatibility run
    // can create the same fixture with the installed pre-cutover executable.
    let old_binary = std::env::var_os("AIRC_TEST_RETAINED_CLIENT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_airc")));
    before_cutover(&f, &old_binary, &connect).await;
    before_cutover(&f, &old_binary, &["send", "trial", "#space", "stored send"]).await;
    let mut human = ClientConfig::load(&config_file).unwrap();
    human.account = "human".into();
    human.nick = "human".into();
    human.channels.push("#trial".into());
    let mut human = client::connect(&human).await.unwrap();

    let batch_file = f.dir.path().join("pending.batch");
    let subscribe = [
        "subscribe",
        "trial",
        "--wake",
        "mentions",
        "--receipt-timeout",
        "60",
        "--receipt-scope",
        SCOPE,
        "--",
        "sh",
        "-c",
        "cat > \"$0\"; exit 5",
        batch_file.to_str().unwrap(),
    ];
    let mention = async {
        eventually(
            || before_cutover(&f, &old_binary, &["status", "trial"]),
            |status| status.contains("delivery consumer: subscribe"),
        )
        .await;
        human
            .outbound
            .send(vec![Message::new(
                "PRIVMSG",
                ["#space", "@alice retained delivery"],
            )])
            .await
            .unwrap();
        next(&mut human, "PRIVMSG").await;
    };
    let (failed, ()) = tokio::join!(cli_at(&f, &old_binary, &subscribe), mention);
    assert_exit(&failed, 1);
    let batch = fs::read_to_string(&batch_file).unwrap();
    assert!(batch.contains("@alice retained delivery"), "{batch}");
    let id = delivery_id(&batch);
    let pending = ["deliveries", "trial", "--show", id.as_str()];
    assert_eq!(before_cutover(&f, &old_binary, &pending).await, batch);
    before_cutover(&f, &old_binary, &["part", "trial", "#space"]).await;
    let read = before_cutover(&f, &old_binary, &["read", "trial"]).await;
    before_cutover(&f, &old_binary, &disconnect).await;

    let state_path = f.root.join("trial/state.json");
    let original = fs::read(&state_path).unwrap();
    let old: serde_json::Value = serde_json::from_slice(&original).unwrap();
    assert_eq!(old["channels"]["followed"], json!([]));
    assert_eq!(old["delivery"]["pending"]["id"], id);
    assert!(!old["receipts"].as_array().unwrap().is_empty());
    assert_eq!(
        old["identity"],
        format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&ClientConfig::load(&config_file).unwrap()).unwrap())
        )
    );

    for rejected in [
        CURRENT_INPUT.replace("previous_space_seed = true", ""),
        CURRENT_INPUT.replace("token_file = \"token\"", "token_file = \"wrong.token\""),
        CURRENT_INPUT.replace("unix = \"irc.sock\"", "unix = \"wrong.sock\""),
        CURRENT_INPUT.replace("nick = \"alice\"", "nick = \"changed\""),
        CURRENT_INPUT.replace("account = \"alice\"", "account = \"human\""),
    ] {
        fs::write(&config_file, rejected).unwrap();
        let output = f.cli(&connect).await;
        assert_exit(&output, 1);
        assert!(
            text(&output).contains("session config changed"),
            "{}",
            text(&output)
        );
        assert_eq!(fs::read(&state_path).unwrap(), original);
    }

    fs::write(&config_file, CURRENT_INPUT).unwrap();
    // Wrong token bytes leave the configuration identity unchanged. The new
    // identity and durable state must be saved even if registration fails.
    fs::write(&token, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
    let output = f.cli(&connect).await;
    assert_exit(&output, 1);
    assert!(
        !text(&output).contains("session config changed"),
        "{}",
        text(&output)
    );
    fs::write(&token, TOKEN).unwrap();
    let migrated: serde_json::Value =
        serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    let new_config = ClientConfig::load(&config_file).unwrap();
    let new_hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&new_config).unwrap())
    );
    assert_eq!(migrated["identity"], new_hash);
    assert_ne!(migrated["identity"], old["identity"]);
    for field in [
        "version",
        "channels",
        "checkpoints",
        "receipts",
        "cursor",
        "last_read",
        "delivery",
    ] {
        assert_eq!(migrated[field], old[field], "{field}");
    }

    for input in [
        CURRENT_INPUT.into(),
        CURRENT_INPUT.replace("previous_space_seed = true", ""),
    ] {
        fs::write(&config_file, input).unwrap();
        f.ok(&connect).await;
        let status = f.ok(&["status", "trial"]).await;
        assert!(!status.contains("channel #space: followed"), "{status}");
        let denied = f.cli(&["send", "trial", "#space", "no rejoin"]).await;
        assert_exit(&denied, 1);
        assert!(
            text(&denied).contains("Cannot send to channel"),
            "{}",
            text(&denied)
        );
        assert_eq!(f.ok(&pending).await, batch);
        assert_eq!(f.ok(&["read", "trial", "--again"]).await, read);
        f.ok(&disconnect).await;
    }
    let saved: serde_json::Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    assert_eq!(saved["identity"], new_hash);
    assert_eq!(saved["channels"]["followed"], json!([]));
    assert_eq!(saved["delivery"]["pending"], old["delivery"]["pending"]);
    // The old seed still cannot claim the migrated store.
    fs::write(&config_file, LEGACY_INPUT).unwrap();
    let refused = f.cli(&connect).await;
    assert_exit(&refused, 1);
    assert!(
        text(&refused).contains("session config changed"),
        "{}",
        text(&refused)
    );

    // A genuinely new invitation can add a follow without reviving the PART.
    fs::write(&config_file, CURRENT_INPUT).unwrap();
    f.ok(&connect).await;
    human
        .outbound
        .send(vec![Message::new("INVITE", ["alice", "#trial"])])
        .await
        .unwrap();
    assert_eq!(
        next(&mut human, "341").await.params,
        ["human", "alice", "#trial"]
    );
    let status = eventually(
        || f.ok(&["status", "trial"]),
        |status| status.contains("channel #trial: followed; joined"),
    )
    .await;
    assert!(!status.contains("channel #space: followed"), "{status}");
    assert_eq!(f.ok(&pending).await, batch);
    let invited = f.ok(&["read", "trial"]).await;
    assert_eq!(
        invited
            .matches("! joined #trial (invited by human(human))")
            .count(),
        1,
        "{invited}"
    );
    f.ok(&disconnect).await;

    // A fresh enrollment with an empty seed starts normally with no JOIN.
    fs::write(
        &config_file,
        CURRENT_INPUT.replace("previous_space_seed = true", ""),
    )
    .unwrap();
    f.ok(&["connect", "peer", "--config", config_path]).await;
    let status = f.ok(&["status", "peer"]).await;
    assert!(!status.contains("channel #space:"), "{status}");
    f.ok(&["disconnect", "peer"]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires AIRC_TEST_RETAINED_CLIENT pointing to the pre-cutover airc"]
async fn pre_cutover_reader_refuses_inviter_state_without_rewriting_it() {
    let binary = std::env::var_os("AIRC_TEST_RETAINED_CLIENT")
        .expect("set AIRC_TEST_RETAINED_CLIENT to the pre-cutover airc executable");
    let f = Fixture::new();
    let server = f.start().await;
    f.connect(&server).await;
    f.ok(&["disconnect", "trial"]).await;
    let path = f.root.join("trial/state.json");
    let mut state: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    state["version"] = json!(6);
    state["channels"]["invited_by"] = json!({"#work": "Human(human)"});
    let bytes = serde_json::to_vec(&state).unwrap();
    fs::write(&path, &bytes).unwrap();
    let result = cli_at(&f, Path::new(&binary), &["status", "trial"]).await;
    assert_exit(&result, 1);
    assert!(
        text(&result).contains("invalid session state"),
        "{}",
        text(&result)
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
    server.shutdown().await.unwrap();
}
