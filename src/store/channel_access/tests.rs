use super::*;
use crate::{
    config::{Account, ChannelIdentity, InitialChannelMode, token_hash},
    store::{
        Store, configure_database, initialize_database, open_database,
        tests::{config, schema_eleven, schema_ten},
    },
};

fn roster(directory: &Path) -> Config {
    let mut config = config(directory);
    config.accounts.push(account("bob"));
    config.channels = ["#space", "#work"].map(legacy_channel).to_vec();
    config
}

fn account(name: &str) -> Account {
    Account {
        name: name.into(),
        token_sha256: token_hash("test"),
        system_publish: Vec::new(),
    }
}

fn legacy_channel(name: &str) -> Channel {
    Channel {
        name: name.into(),
        members: Some(vec!["alice".into(), "bob".into(), "alice".into()]),
        operators: vec!["alice".into()],
        initial_mode: InitialChannelMode::Open,
        ..Channel::default()
    }
}

fn version(config: &Config) -> i64 {
    Connection::open(&config.database)
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

fn invites(db: &Connection, channel: &str) -> Vec<(String, bool, Option<String>)> {
    db.prepare(
        "SELECT account,pending,invited_by FROM channel_invites WHERE channel=?1 ORDER BY account",
    )
    .unwrap()
    .query_map([channel], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn granted(db: &Connection, channel: &str) -> Vec<String> {
    invites(db, channel).into_iter().map(|row| row.0).collect()
}

fn mode(db: &Connection, channel: &str) -> (bool, Option<String>) {
    db.query_row(
        "SELECT invite_only,founder FROM channels WHERE name=?1",
        [channel],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

fn offer(db: &Connection, channel: &str, account: &str) {
    assert_eq!(
        db.execute(
            "UPDATE channel_invites SET pending=1,invited_by='Alice' WHERE channel=?1 AND account=?2",
            params![channel, account],
        )
        .unwrap(),
        1
    );
}

#[test]
fn schema_twelve_migration_process() {
    let Some(directory) = std::env::var_os("AIRC_TEST_SCHEMA12_DIR") else {
        return;
    };
    let boundary = std::env::var("AIRC_TEST_SCHEMA12_BOUNDARY").unwrap();
    let config = roster(Path::new(&directory));
    let mut db = open_database(&config.database, false).unwrap();
    configure_database(&db).unwrap();
    let tx = db.transaction().unwrap();
    initialize_database(&tx, &config).unwrap();
    match boundary.as_str() {
        "before" => std::process::exit(72),
        "after" => {
            tx.commit().unwrap();
            std::process::exit(73);
        }
        _ => panic!("unknown migration boundary"),
    }
}

#[test]
fn schema_ten_and_eleven_import_once_after_process_exit_on_either_side_of_commit() {
    use std::process::Command;

    for (old_version, downgrade) in [(10, schema_ten as fn(&Store)), (11, schema_eleven)] {
        for (boundary, exit) in [("before", 72), ("after", 73)] {
            let directory = tempfile::tempdir().unwrap();
            let config = roster(directory.path());
            let store = Store::open(&config).unwrap();
            let identity = store.channel_status("#space").unwrap().unwrap();
            store.set_channel("#space", true, "retained topic").unwrap();
            let artifact_identity = store.upload_store.clone();
            downgrade(&store);
            drop(store);
            let mut child = {
                let _guard = crate::TEST_PROCESS_SPAWN.blocking_lock();
                Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "store::channel_access::tests::schema_twelve_migration_process",
                    ])
                    .env("AIRC_TEST_SCHEMA12_DIR", directory.path())
                    .env("AIRC_TEST_SCHEMA12_BOUNDARY", boundary)
                    .spawn()
                    .unwrap()
            };
            assert_eq!(child.wait().unwrap().code(), Some(exit));
            assert_eq!(
                version(&config),
                if boundary == "before" {
                    old_version
                } else {
                    VERSION
                }
            );
            let store = Store::open(&config).unwrap();
            assert_eq!(store.channel_status("#space").unwrap(), Some(identity));
            assert_eq!(
                store.channel("#space").unwrap(),
                (true, "retained topic".into())
            );
            if old_version == 11 {
                assert_eq!(store.upload_store, artifact_identity);
            }
            for name in ["#space", "#work"] {
                assert_eq!(mode(&store.db, name), (true, None));
                assert_eq!(
                    invites(&store.db, name),
                    [("alice".into(), false, None), ("bob".into(), false, None)]
                );
            }
            store
                .db
                .execute(
                    "DELETE FROM channel_invites WHERE channel='#space' AND account='bob'",
                    [],
                )
                .unwrap();
            drop(store);
            let mut stale = config;
            stale.channels[0].members = Some(vec!["bob".into(), "unknown".into()]);
            let store = Store::open(&stale).unwrap();
            assert_eq!(granted(&store.db, "#space"), ["alice"]);
            assert_eq!(granted(&store.db, "#work"), ["alice", "bob"]);
        }
    }
}

#[test]
fn legacy_import_refuses_missing_invalid_and_mismatched_catalogs_atomically() {
    let directory = tempfile::tempdir().unwrap();
    let config = roster(directory.path());
    let store = Store::open(&config).unwrap();
    schema_eleven(&store);
    drop(store);

    let mut invalid = config.clone();
    invalid.channels[1].members = None;
    assert!(
        Store::open(&invalid)
            .err()
            .unwrap()
            .to_string()
            .contains(LEGACY_REQUIRED)
    );
    invalid.channels[1].members = Some(Vec::new());
    assert!(
        Store::open(&invalid)
            .err()
            .unwrap()
            .to_string()
            .contains(LEGACY_REQUIRED)
    );
    invalid.channels[1].members = Some(vec!["bob".into()]);
    assert!(
        Store::open(&invalid)
            .err()
            .unwrap()
            .to_string()
            .contains("operators and founder")
    );
    invalid.channels.pop();
    assert!(
        Store::open(&invalid)
            .err()
            .unwrap()
            .to_string()
            .contains("Missing legacy roster for #work")
    );
    invalid.archived_channels.push(ChannelIdentity {
        name: "#work".into(),
        id: uuid::Uuid::new_v4().to_string(),
    });
    assert!(
        Store::open(&invalid)
            .err()
            .unwrap()
            .to_string()
            .contains("identity mismatch")
    );

    assert_eq!(version(&config), 11);
    let db = Connection::open(&config.database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='channel_invites'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM channel_lifecycle WHERE state='active'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        2
    );
    drop(db);
    assert!(Store::open(&config).is_ok());
}

#[test]
fn operatorless_legacy_import_rolls_back_until_an_existing_grantee_is_eligible() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    let store = Store::open(&config).unwrap();
    let identity = store.channel_status("#space").unwrap();
    schema_eleven(&store);
    drop(store);
    config.channels[0].operators.clear();
    let error = Store::open(&config).err().unwrap();
    assert!(
        error.to_string().contains(
            "Designate a granted account as an eligible operator for restricted channel #space"
        ),
        "{error:#}"
    );
    assert_eq!(version(&config), 11);
    let db = Connection::open(&config.database).unwrap();
    assert!(db.prepare("SELECT account FROM channel_invites").is_err());
    drop(db);
    config.channels[0].operators.push("bob".into());
    let store = Store::open(&config).unwrap();
    assert_eq!(store.channel_status("#space").unwrap(), identity);
    assert_eq!(granted(&store.db, "#space"), ["alice", "bob"]);
}

#[test]
fn import_has_no_managed_room_grant_limit() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    let members: Vec<_> = (0..1100).map(|i| format!("agent{i}")).collect();
    config
        .accounts
        .extend(members.iter().map(|name| account(name)));
    config.channels[0].members.as_mut().unwrap().extend(members);
    let store = Store::open(&config).unwrap();
    assert_eq!(invites(&store.db, "#space").len(), 1102);
}

#[test]
fn new_roster_free_channels_persist_initial_mode_and_founder() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    config.channels[0].members = None;
    config.channels[0].founder = Some("alice".into());
    config.channels[1].members = None;
    config.channels[1].initial_mode = InitialChannelMode::Closed;
    assert!(
        Store::open(&config)
            .err()
            .unwrap()
            .to_string()
            .contains("Configure an eligible founder")
    );
    assert_eq!(version(&config), 0);
    config.channels[1].founder = Some("alice".into());
    let store = Store::open(&config).unwrap();
    assert_eq!(mode(&store.db, "#space"), (false, Some("alice".into())));
    assert_eq!(mode(&store.db, "#work"), (true, Some("alice".into())));
    assert_eq!(invites(&store.db, "#work"), [("alice".into(), false, None)]);
    drop(store);
    config.channels[0].initial_mode = InitialChannelMode::Closed;
    config.channels[1].initial_mode = InitialChannelMode::Open;
    let store = Store::open(&config).unwrap();
    assert!(!mode(&store.db, "#space").0);
    assert!(mode(&store.db, "#work").0);
}

#[test]
fn a_managed_channel_requires_an_eligible_granted_founder_on_reload() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    config.control_unix = Some(directory.path().join("control.sock"));
    config.channels.truncate(1);
    let channel = &mut config.channels[0];
    channel.members = None;
    channel.operators.push("bob".into());
    assert!(Store::open(&config).is_err());
    config.channels[0].founder = Some("alice".into());
    let mut store = Store::open(&config).unwrap();
    config.channels[0].founder = Some("bob".into());
    let error = store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap_err();
    assert!(error.to_string().contains("must be an eligible grantee"));
    assert_eq!(mode(&store.db, "#space").1.as_deref(), Some("alice"));
    assert_eq!(granted(&store.db, "#space"), ["alice"]);
    store.db.execute(
        "INSERT INTO channel_invites(channel,account,set_by,set_at) VALUES('#space','bob','alice',1)",
        [],
    ).unwrap();
    config.channels[0].operators.remove(0);
    config.accounts.remove(0);
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(granted(&store.db, "#space"), ["bob"]);
    drop(store);
    let store = Store::open(&config).unwrap();
    assert_eq!(mode(&store.db, "#space").1.as_deref(), Some("bob"));
    assert_eq!(granted(&store.db, "#space"), ["bob"]);
}

#[test]
fn reload_refuses_new_legacy_roster_even_if_empty_before_changing_existing_channels() {
    let directory = tempfile::tempdir().unwrap();
    let config = roster(directory.path());
    let mut store = Store::open(&config).unwrap();
    let mut reload = config.clone();
    let mut addition = legacy_channel("#other");
    reload.channels.remove(0);
    reload.removed_channels.push("#space".into());
    for legacy in [Some(Vec::new()), Some(vec!["alice".into()])] {
        addition.members = legacy;
        reload.channels.push(addition.clone());
        let error = store
            .change_channels(&reload, &[], 10, |_, _, _| Ok(()))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Remove members from the configuration for new channel #other. After creation, grant access with INVITE or MODE +I."
        );
        assert_eq!(granted(&store.db, "#space"), ["alice", "bob"]);
        assert!(store.channel_status("#other").unwrap().is_none());
        reload.channels.pop();
    }
    reload.channels[0].members = Some(Vec::new());
    store
        .change_channels(&reload, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(granted(&store.db, "#work"), ["alice", "bob"]);
}

#[test]
fn archive_restore_and_name_reuse_change_grants_only_once() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    config.channels[1].founder = Some("alice".into());
    let mut store = Store::open(&config).unwrap();
    let id = store.channel_status("#work").unwrap().unwrap().0;
    let work = config.channels.pop().unwrap();
    let identity = ChannelIdentity {
        name: "#work".into(),
        id: id.clone(),
    };
    offer(&store.db, "#work", "bob");
    config.archived_channels.push(identity.clone());
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(mode(&store.db, "#work"), (true, Some("alice".into())));
    assert!(invites(&store.db, "#work").is_empty());
    config.archived_channels.clear();
    config.restore_channels.push(identity.clone());
    config.channels.push(work.clone());
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(
        store.channel_status("#work").unwrap(),
        Some((id.clone(), "active".into()))
    );
    assert_eq!(invites(&store.db, "#work"), [("alice".into(), false, None)]);
    store
        .db
        .execute(
            "INSERT INTO channel_invites VALUES('#work','bob','alice',1,1,'Alice')",
            [],
        )
        .unwrap();
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(
        invites(&store.db, "#work").last().unwrap(),
        &("bob".into(), true, Some("Alice".into()))
    );
    config.restore_channels.clear();
    config.channels.pop();
    config.archived_channels.push(identity.clone());
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    config.archived_channels.clear();
    config.purge_archived_channels.push(identity);
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert!(invites(&store.db, "#work").is_empty());
    config.purge_archived_channels.clear();
    config.channels.push(Channel {
        members: None,
        ..work
    });
    store
        .change_channels(&config, &[], 10, |_, _, _| Ok(()))
        .unwrap();
    assert_ne!(store.channel_status("#work").unwrap().unwrap().0, id);
    assert_eq!(invites(&store.db, "#work"), [("alice".into(), false, None)]);
}

#[test]
fn rotation_keeps_grants_and_applied_removal_prunes_invites_and_unpublished_uploads() {
    for remove_on_startup in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = roster(directory.path());
        let mut store = Store::open(&config).unwrap();
        offer(&store.db, "#work", "bob");
        store
            .db
            .execute_batch(
                "INSERT INTO upload_intents VALUES('a','u','bob','#work','key',0,'data',1,'hash');
             INSERT INTO staged(id,account,channel,filename,sha256,bytes,data,expires)
                  VALUES('b','bob','#space','stage','hash',1,X'41','2099-01-01');
             INSERT INTO artifacts(id,account,channel,filename,data,time)
                  VALUES('c','bob','#space','published',X'41','2099-01-01');",
            )
            .unwrap();
        config.accounts[1].token_sha256 = token_hash("rotation");
        store
            .change_channels(&config, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        assert_eq!(granted(&store.db, "#space"), ["alice", "bob"]);
        assert!(invites(&store.db, "#work")[1].1);
        config.accounts.pop();
        if remove_on_startup {
            drop(store);
            store = Store::open(&config).unwrap();
        } else {
            store
                .change_channels(&config, &[], 10, |_, _, _| Ok(()))
                .unwrap();
        }
        assert_eq!(
            invites(&store.db, "#space"),
            [("alice".into(), false, None)]
        );
        assert_eq!(granted(&store.db, "#work"), ["alice"]);
        assert_eq!(
            store
                .db
                .query_row("SELECT count(*) FROM upload_intents", [], |r| r
                    .get::<_, u32>(0))
                .unwrap(),
            0
        );
        assert!(store.staged("b").unwrap().is_none());
        assert_eq!(store.artifact("c").unwrap().unwrap().data, b"A");
        config.accounts.push(account("bob"));
        drop(store);
        let store = Store::open(&config).unwrap();
        assert_eq!(granted(&store.db, "#space"), ["alice"]);
        assert_eq!(invites(&store.db, "#work"), [("alice".into(), false, None)]);
        assert!(store.staged("b").unwrap().is_none());
        assert!(store.artifact("c").unwrap().is_some());
    }
}

#[test]
fn offline_remap_is_atomic_clears_pending_and_records_the_destination() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = roster(directory.path());
    config.channels[0].founder = Some("alice".into());
    let store = Store::open(&config).unwrap();
    let id = store.channel_status("#space").unwrap();
    offer(&store.db, "#space", "bob");
    drop(store);

    config.accounts[1] = account("carol");
    for channel in &mut config.channels {
        channel.members = None;
        channel.operators = vec!["carol".into()];
    }
    config.channels[0].founder = Some("carol".into());
    let source = uuid::Uuid::new_v4();
    let destination = uuid::Uuid::new_v4();
    let incomplete = directory.path().join("incomplete.toml");
    let complete = directory.path().join("complete.toml");
    let mapping = format!(
        "source_room = '{source}'\ndestination_room = '{destination}'\n[accounts]\nalice = 'carol'\n"
    );
    crate::config::write_private(&incomplete, mapping.as_bytes()).unwrap();
    assert!(
        remap_channel_grants(&config, &incomplete)
            .unwrap_err()
            .to_string()
            .contains("incomplete grant mapping")
    );
    let db = Connection::open(&config.database).unwrap();
    assert_eq!(
        invites(&db, "#space")[1],
        ("bob".into(), true, Some("Alice".into()))
    );
    assert_eq!(mode(&db, "#space").1.as_deref(), Some("alice"));
    assert_eq!(
        db.query_row("SELECT count(*) FROM channel_invite_room", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        0
    );
    drop(db);

    crate::config::write_private(&complete, format!("{mapping}bob = 'alice'\n").as_bytes())
        .unwrap();
    remap_channel_grants(&config, &complete).unwrap();
    let store = Store::open(&config).unwrap();
    assert_eq!(store.channel_status("#space").unwrap(), id);
    assert_eq!(mode(&store.db, "#space").1.as_deref(), Some("carol"));
    for channel in ["#space", "#work"] {
        assert_eq!(
            invites(&store.db, channel),
            [("alice".into(), false, None), ("carol".into(), false, None)]
        );
    }
    drop(store);
    assert!(
        remap_channel_grants(&config, &complete)
            .unwrap_err()
            .to_string()
            .contains("already applied")
    );
}

#[test]
fn legacy_founder_transition_does_not_depend_on_the_leftover_roster() {
    let Some(directory) = std::env::var_os("AIRC_TEST_FOUNDER_DIR") else {
        let directory = tempfile::tempdir().unwrap();
        let mut process = {
            let _guard = crate::TEST_PROCESS_SPAWN.blocking_lock();
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "store::channel_access::tests::legacy_founder_transition_does_not_depend_on_the_leftover_roster", "--nocapture"])
                .env("AIRC_TEST_FOUNDER_DIR", directory.path())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        };
        let stderr = process.stderr.take().unwrap();
        let mut warnings = String::new();
        std::io::BufReader::new(stderr)
            .read_to_string(&mut warnings)
            .unwrap();
        assert!(process.wait().unwrap().success(), "{warnings}");
        assert_eq!(
            warnings
                .lines()
                .filter(|line| *line == LEGACY_WARNING)
                .count(),
            4,
            "{warnings}"
        );
        return;
    };
    let mut config = roster(Path::new(&directory));
    config.control_unix = Some(Path::new(&directory).join("control.sock"));
    // The initial import emits no leftover warning. Each of the two residual
    // roster variants emits one warning on startup and one on reload.
    drop(Store::open(&config).unwrap());
    for members in [None, Some(Vec::new()), Some(vec!["no-such-account".into()])] {
        for channel in &mut config.channels {
            channel.members = members.clone();
        }
        let mut store = Store::open(&config).unwrap();
        store
            .change_channels(&config, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        for name in ["#space", "#work"] {
            assert_eq!(mode(&store.db, name), (true, None));
            assert_eq!(granted(&store.db, name), ["alice", "bob"]);
        }
        let mut cutover = config.clone();
        for channel in &mut cutover.channels {
            channel.operators.push("bob".into());
            channel.founder = Some("alice".into());
            // Avoid adding an extra successful-load warning to this count.
            channel.members = None;
        }
        let tx = store.db.transaction().unwrap();
        reconcile_founder(&tx, &cutover, &cutover.channels[0], "#space").unwrap();
        assert_eq!(mode(&tx, "#space").1.as_deref(), Some("alice"));
    }
}

#[test]
fn startup_refuses_unpaired_channels_and_archived_offers_before_lifecycle() {
    for corruption in ["lifecycle", "channel", "archived_offer"] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = roster(directory.path());
        config.channels[0].founder = Some("alice".into());
        let mut store = Store::open(&config).unwrap();
        let identity = store.channel_status("#space").unwrap().unwrap().0;
        if corruption == "archived_offer" {
            let mut archived = config.clone();
            archived.channels.remove(0);
            let entry = ChannelIdentity {
                name: "#space".into(),
                id: identity,
            };
            archived.archived_channels.push(entry.clone());
            store
                .change_channels(&archived, &[], 10, |_, _, _| Ok(()))
                .unwrap();
            config.restore_channels.push(entry);
            store
                .db
                .execute_batch(
                    "INSERT INTO channel_invites VALUES('#space','bob','alice',1,1,'Alice');",
                )
                .unwrap();
        } else {
            let table = if corruption == "lifecycle" {
                "channel_lifecycle"
            } else {
                "channels"
            };
            store
                .db
                .execute_batch(&format!(
                    "PRAGMA foreign_keys=OFF; DELETE FROM {table} WHERE name='#space';"
                ))
                .unwrap();
        }
        config.channels[0].members = None;
        let before = store.channel_status("#space").unwrap();
        let grants = invites(&store.db, "#space");
        drop(store);
        let error = Store::open(&config).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("invalid stored channel access lifecycle"),
            "{error:#}"
        );
        let db = Connection::open(&config.database).unwrap();
        assert_eq!(
            crate::store::channel_lifecycle::status(&db, "#space").unwrap(),
            before
        );
        assert_eq!(invites(&db, "#space"), grants);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM channels WHERE name='#space'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            u32::from(corruption != "channel")
        );
    }
}

#[test]
fn sql_failure_after_first_legacy_grants_rolls_back_the_whole_upgrade() {
    let directory = tempfile::tempdir().unwrap();
    let config = roster(directory.path());
    let store = Store::open(&config).unwrap();
    let previous = store.channel_status("#space").unwrap();
    schema_eleven(&store);
    store.db.execute_batch(
        "CREATE TRIGGER blocked_legacy_import BEFORE UPDATE ON channels WHEN old.name='#work' BEGIN
           SELECT CASE WHEN (SELECT count(*) FROM channel_invites WHERE channel='#space')=2
                THEN RAISE(ABORT,'legacy import fault after first grants')
                ELSE RAISE(ABORT,'first grants missing before fault') END;
         END;").unwrap();
    drop(store);
    let error = Store::open(&config).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("legacy import fault after first grants"),
        "{error:#}"
    );
    assert_eq!(version(&config), 11);
    let db = Connection::open(&config.database).unwrap();
    assert_eq!(db.query_row("SELECT count(*) FROM sqlite_schema WHERE name IN ('channel_invites','channel_invite_room')", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert!(
        db.prepare("SELECT founder,invite_only FROM channels")
            .is_err()
    );
    db.execute_batch("DROP TRIGGER blocked_legacy_import;")
        .unwrap();
    drop(db);
    let store = Store::open(&config).unwrap();
    assert_eq!(store.channel_status("#space").unwrap(), previous);
    for channel in ["#space", "#work"] {
        assert_eq!(granted(&store.db, channel), ["alice", "bob"]);
    }
}

fn map(source: &str, destination: &str) -> Remap {
    Remap {
        source_room: source.into(),
        destination_room: destination.into(),
        accounts: BTreeMap::from([
            ("alice".into(), "bob".into()),
            ("bob".into(), "alice".into()),
        ]),
    }
}

const ROOM_ONE: &str = "64acedc9-16bf-4345-a9a0-c22967eee328";
const ROOM_TWO: &str = "c34fdc13-9227-43dd-9dd7-c25894090746";
const ROOM_THREE: &str = "f684507a-0124-47e3-a9ad-d745312f95bf";

#[test]
fn remap_status_process() {
    let Some(directory) = std::env::var_os("AIRC_TEST_REMAP_STATUS_DIR") else {
        return;
    };
    let config = roster(Path::new(&directory));
    match std::env::var("AIRC_TEST_REMAP_STATUS_ACTION")
        .unwrap()
        .as_str()
    {
        "commit" => {
            let mut db = open_database(&config.database, false).unwrap();
            configure_database(&db).unwrap();
            let tx = db.transaction().unwrap();
            apply_remap(&tx, map(ROOM_ONE, ROOM_TWO)).unwrap();
            tx.commit().unwrap();
            std::process::exit(76);
        }
        "read" => {
            let status = channel_remap_status(&config).unwrap();
            println!("{}", serde_json::to_string(&status).unwrap());
        }
        _ => panic!("unknown remap status action"),
    }
}

#[test]
fn remap_status_reads_a_committed_destination_from_wal_in_a_fresh_process() {
    let dir = tempfile::tempdir().unwrap();
    let config = roster(dir.path());
    let store = Store::open(&config).unwrap();
    offer(&store.db, "#space", "bob");
    drop(store);
    assert_eq!(channel_remap_status(&config).unwrap().room, None);
    let child = |action| {
        let process = {
            let _guard = crate::TEST_PROCESS_SPAWN.blocking_lock();
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::channel_access::tests::remap_status_process",
                    "--nocapture",
                ])
                .env("AIRC_TEST_REMAP_STATUS_DIR", dir.path())
                .env("AIRC_TEST_REMAP_STATUS_ACTION", action)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        };
        process.wait_with_output().unwrap()
    };
    assert_eq!(child("commit").status.code(), Some(76));
    let wal = dir.path().join("state.db-wal");
    assert!(wal.metadata().unwrap().len() > 0);
    let expected = format!("{{\"schema\":12,\"room\":\"{ROOM_TWO}\"}}");
    for _ in 0..2 {
        let read = child("read");
        assert!(read.status.success());
        assert!(
            String::from_utf8(read.stdout)
                .unwrap()
                .lines()
                .any(|line| line == expected)
        );
    }
    let db = Connection::open(&config.database).unwrap();
    assert_eq!(
        invites(&db, "#space"),
        [("alice".into(), false, None), ("bob".into(), false, None)]
    );
    drop(db);
    assert!(
        remap(&config, map(ROOM_ONE, ROOM_THREE))
            .unwrap_err()
            .to_string()
            .contains("source room")
    );
    remap(&config, map(ROOM_TWO, ROOM_THREE)).unwrap();
    assert_eq!(
        channel_remap_status(&config).unwrap().room.as_deref(),
        Some(ROOM_THREE)
    );
}

#[test]
fn remap_status_distinguishes_empty_legacy_and_invalid_databases() {
    let dir = tempfile::tempdir().unwrap();
    let config = roster(dir.path());
    assert!(channel_remap_status(&config).is_err());
    assert!(!config.database.exists());
    drop(Connection::open(&config.database).unwrap());
    let empty = channel_remap_status(&config).unwrap();
    assert_eq!((empty.schema, empty.room), (0, None));
    let db = Connection::open(&config.database).unwrap();
    db.execute_batch(
        "CREATE TABLE sqlite3_notes(note TEXT); INSERT INTO sqlite3_notes VALUES('retained');",
    )
    .unwrap();
    let error = channel_remap_status(&config).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("unversioned database is not empty")
    );
    assert_eq!(
        db.query_row("SELECT note FROM sqlite3_notes", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "retained"
    );
    db.execute_batch("DROP TABLE sqlite3_notes;").unwrap();
    drop(db);
    let store = Store::open(&config).unwrap();
    schema_eleven(&store);
    drop(store);
    let before = std::fs::read(&config.database).unwrap();
    let legacy = channel_remap_status(&config).unwrap();
    assert_eq!((legacy.schema, legacy.room), (11, None));
    assert_eq!(std::fs::read(&config.database).unwrap(), before);
    let store = Store::open(&config).unwrap();
    store
        .db
        .execute_batch("INSERT INTO channel_invite_room VALUES(1,'not a uuid');")
        .unwrap();
    drop(store);
    assert!(channel_remap_status(&config).is_err());
    let db = Connection::open(&config.database).unwrap();
    db.execute_batch("DROP TABLE channel_invite_room;").unwrap();
    assert!(channel_remap_status(&config).is_err());
    db.execute_batch("PRAGMA user_version=13;").unwrap();
    assert!(channel_remap_status(&config).is_err());
    db.execute_batch("PRAGMA user_version=0;").unwrap();
    assert!(channel_remap_status(&config).is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn startup_reserves_unix_endpoints_without_publishing_them_before_commit() {
    use std::{os::unix::net::UnixStream, time::Duration};

    for rollback in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = roster(dir.path());
        let listeners = dir.path().join("listeners");
        let control = dir.path().join("control");
        std::fs::create_dir(&listeners).unwrap();
        std::fs::create_dir(&control).unwrap();
        let irc = listeners.join("irc.sock");
        let artifacts = listeners.join("artifacts.sock");
        let ctl = control.join("control.sock");
        config.listen = None;
        config.listen_unix = Some(irc.clone());
        config.control_unix = Some(ctl.clone());
        config.membership_generation = Some(1);
        config.artifacts = Some(crate::config::Artifacts {
            listen: None,
            listen_unix: Some(artifacts.clone()),
            public_url: "http://airc.local".into(),
            max_bytes: 4096,
            per_channel: 4,
        });
        let store = Store::open(&config).unwrap();
        schema_eleven(&store);
        if rollback {
            store.db.execute_batch("CREATE TRIGGER blocked_upgrade BEFORE UPDATE ON channels BEGIN SELECT RAISE(ABORT,'held migration fault'); END;").unwrap();
        }
        drop(store);
        let mut db = Connection::open(&config.database).unwrap();
        let held = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let starter = tokio::spawn(crate::server::start(config.clone()));
        let lock = listeners.join(".artifacts.sock.lock");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if std::fs::File::open(&lock).is_ok_and(|f| f.try_lock_shared().is_err()) {
                    break;
                }
                assert!(!starter.is_finished());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        for path in [&irc, &artifacts, &ctl] {
            assert!(!path.exists());
            assert!(UnixStream::connect(path).is_err());
        }
        held.commit().unwrap();
        drop(db);
        let started = tokio::time::timeout(Duration::from_secs(3), starter)
            .await
            .unwrap()
            .unwrap();
        if rollback {
            assert!(
                started
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("held migration fault")
            );
            for path in [&irc, &artifacts, &ctl] {
                assert!(!path.exists());
            }
            assert_eq!(version(&config), 11);
        } else {
            let server = started.unwrap();
            for path in [&irc, &artifacts, &ctl] {
                assert!(UnixStream::connect(path).is_ok());
            }
            server.shutdown().await.unwrap();
            assert_eq!(version(&config), VERSION);
        }
    }
}
