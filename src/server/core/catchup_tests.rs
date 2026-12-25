use super::{Event, State, tests::batch_config};
use crate::{
    config::{Account, Config, token_hash},
    protocol::{CATCH_UP, CATCH_UP_BEFORE, Message},
    store::{Departure, Store},
};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

fn config(directory: &Path) -> Config {
    let mut config = batch_config(directory);
    for name in ["bob", "offline", "writer"] {
        config.accounts.push(Account {
            name: name.into(),
            token_sha256: token_hash("test"),
            system_publish: Vec::new(),
        });
        config.channels[0]
            .members
            .as_mut()
            .unwrap()
            .push(name.into());
    }
    config
}

fn time(second: i64) -> DateTime<Utc> {
    "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::seconds(second)
}

fn boundary(second: i64, seq: i64) -> Departure {
    Departure {
        time: time(second).to_rfc3339_opts(SecondsFormat::Millis, true),
        seq,
    }
}

fn state(config: &Config) -> State {
    State::new(Arc::new(config.clone()), Store::open(config).unwrap()).unwrap()
}

fn connect(state: &mut State, id: u64) -> mpsc::Receiver<String> {
    let (out, output) = mpsc::channel(64);
    let (kill, _status) = watch::channel(false);
    state.handle(Event::Connect {
        id,
        out,
        queued: Arc::default(),
        kill,
    });
    output
}

fn input(state: &mut State, id: u64, line: &str, second: i64) {
    state.input(id, Message::parse(line).unwrap(), time(second));
}

fn register(
    state: &mut State,
    id: u64,
    account: &str,
    nick: &str,
    second: i64,
) -> mpsc::Receiver<String> {
    let mut output = connect(state, id);
    for line in [
        "CAP REQ :batch message-tags draft/chathistory airc.dev/catch-up".into(),
        format!("PASS {account}:test"),
        format!("NICK {nick}"),
        "USER test 0 * :test".into(),
        "CAP END".into(),
        "JOIN #work".into(),
    ] {
        input(state, id, &line, second);
    }
    assert!(state.clients[&id].registered);
    drain(&mut output);
    output
}

fn drain(output: &mut mpsc::Receiver<String>) -> Vec<Message> {
    let mut messages = Vec::new();
    while let Ok(group) = output.try_recv() {
        messages.extend(group.lines().map(|line| Message::parse(line).unwrap()));
    }
    messages
}

fn append(state: &mut State, text: &str) -> String {
    let mut message = Message::new("PRIVMSG", ["#work", text]);
    message.prefix = Some("sender!bob@airc".into());
    message.tags.insert("account".into(), "bob".into());
    state.store.append("#work", &mut message, None).unwrap();
    message.tags.remove("msgid").unwrap()
}

fn queries(state: &mut State, id: u64, output: &mut mpsc::Receiver<String>) -> Vec<Message> {
    drain(output);
    state.catchup(id, &[]);
    state
        .history(id, &["LATEST", "#work", "*", "2"].map(String::from), None)
        .unwrap();
    drain(output)
}

fn assert_queries(frames: &[Message], departure: &Departure, history: &[&str], before: usize) {
    assert!(
        frames
            .iter()
            .any(|row| row.command == "BATCH" && row.params[1..] == [CATCH_UP, &departure.time])
    );
    let count = (history.len() - before).to_string();
    assert!(frames.iter().any(|row| row.command == "CATCHUP"
        && row.params == ["CHANNEL", "#work", &count, &count, "complete"]));
    let mentions: Vec<_> = frames
        .iter()
        .filter(|row| row.command == "CATCHUP" && row.params[0] == "MENTION")
        .map(|row| row.params[2].as_str())
        .collect();
    assert_eq!(
        mentions,
        history[before..].iter().rev().copied().collect::<Vec<_>>()
    );
    let rows: Vec<_> = frames
        .iter()
        .filter(|row| row.command == "PRIVMSG")
        .map(|row| {
            (
                row.tags["msgid"].as_str(),
                row.tags.contains_key(CATCH_UP_BEFORE),
            )
        })
        .collect();
    assert_eq!(
        rows,
        history
            .iter()
            .enumerate()
            .map(|(index, id)| (*id, index < before))
            .collect::<Vec<_>>()
    );
}

#[test]
fn checkpoint_keeps_the_first_time_and_limits_writes_to_changed_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = state(&config(dir.path()));
    let (commits, mut committed) = mpsc::channel(8);
    state.store.checkpoint_observer = Some(commits);
    let _second = register(&mut state, 2, "alice", "second", 20);
    let _alice = register(&mut state, 1, "alice", "alice", 10);
    let _bob = register(&mut state, 3, "bob", "bob", 10);
    let _unregistered = connect(&mut state, 4);
    input(&mut state, 4, "PASS offline:test", 0);
    input(&mut state, 1, "PONG :same sequence before first save", 30);
    let start = Instant::now();
    state.checkpoint(start);
    let batch = committed.try_recv().unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch["alice"], boundary(10, 0));
    assert_eq!(batch["bob"], boundary(10, 0));
    assert!(!state.store.checkpoints().unwrap().contains_key("offline"));

    input(&mut state, 1, "PONG :same sequence after save", 40);
    append(&mut state, "passive output");
    input(&mut state, 4, "PONG :still unregistered", 50);
    state.disconnect(1, "first session leaves", false);
    state.checkpoint(start + Duration::from_secs(10));
    assert!(committed.try_recv().is_err());
    assert_eq!(state.store.checkpoints().unwrap()["alice"], boundary(10, 0));
    assert!(state.store.departure("alice").unwrap().is_none());

    // The next sequence first appears at a UTC earlier than the saved one.
    input(&mut state, 2, "PONG :backward UTC", 5);
    input(&mut state, 2, "PONG :same sequence again", 50);
    state.checkpoint(start + Duration::from_secs(20));
    let batch = committed.try_recv().unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch["alice"], boundary(5, 1));

    // Even when every input changes the selected sequence, queued ticks
    // cannot cause more than six batches in the next steady-state minute.
    for elapsed in 21..=80 {
        append(&mut state, "another message");
        input(&mut state, 2, "PONG :unchanged UTC", 5);
        state.checkpoint(start + Duration::from_secs(elapsed));
        state.checkpoint(start + Duration::from_secs(elapsed));
    }
    for seq in [11, 21, 31, 41, 51, 61] {
        let batch = committed.try_recv().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch["alice"], boundary(5, seq));
    }
    assert!(committed.try_recv().is_err());
    assert_eq!(state.store.checkpoints().unwrap().len(), 2);
}

#[test]
fn checkpoint_uses_the_minimum_session_but_silent_exit_keeps_the_latest_input_time() {
    for slow_leaves_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut state = state(&config(dir.path()));
        state
            .store
            .record_departure("alice", &boundary(0, 0).time, 0)
            .unwrap();
        let mut fast = register(&mut state, 1, "alice", "alice", 1);
        let mut slow = register(&mut state, 2, "alice", "second", 2);
        let first = append(&mut state, "@alice one");
        input(&mut state, 2, "PONG :sequence one", 10);
        let second = append(&mut state, "@alice two");
        input(&mut state, 1, "PONG :sequence two", 20);
        let start = Instant::now();
        state.checkpoint(start);
        assert_eq!(state.store.checkpoints().unwrap()["alice"], boundary(10, 1));
        assert_queries(
            &queries(&mut state, 1, &mut fast),
            &boundary(0, 0),
            &[&first, &second],
            0,
        );

        if slow_leaves_first {
            state.disconnect(2, "early close", false);
            state.checkpoint(start + Duration::from_secs(10));
            assert_eq!(state.store.checkpoints().unwrap()["alice"], boundary(20, 2));
            state.shutdown();
            assert!(state.store.departure("alice").unwrap().unwrap().includes(2));
        } else {
            state.disconnect(1, "early close", false);
            // Same recorded sequence, but a later input time than the sample.
            // A passive message after the PONG cannot advance the silent exit.
            input(&mut state, 2, "PONG :sequence two", 30);
            state.checkpoint(start + Duration::from_secs(10));
            input(&mut state, 2, "PONG :sequence two again", 40);
            append(&mut state, "passive after the last PONG");
            state.clients.get_mut(&2).unwrap().active -= Duration::from_secs(121);
            state.handle(Event::Tick);
            assert_eq!(
                state.store.departure("alice").unwrap(),
                Some(boundary(40, 2))
            );
            assert!(drain(&mut slow).iter().all(|row| row.command != "PRIVMSG"));
        }
        assert!(state.store.checkpoints().unwrap().is_empty());
    }
}

#[test]
fn failed_batch_rolls_back_reloads_and_retries_after_a_read_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = state(&config(dir.path()));
    let _alice = register(&mut state, 1, "alice", "alice", 1);
    let _bob = register(&mut state, 2, "bob", "bob", 2);
    let (commits, mut committed) = mpsc::channel(2);
    state.store.checkpoint_observer = Some(commits);
    append(&mut state, "expired");
    state
        .store
        .execute_for_test(
            "UPDATE messages SET time='2000-01-01T00:00:00.000Z';
         CREATE TRIGGER fail_sample BEFORE INSERT ON account_checkpoints WHEN NEW.account='bob'
         BEGIN SELECT RAISE(ABORT,'checkpoint write failed'); END;",
        )
        .unwrap();
    state.handle(Event::Tick);
    assert!(state.store.checkpoints().unwrap().is_empty());
    assert!(state.provisional_departures.is_none());
    assert!(committed.try_recv().is_err());
    assert_eq!(state.store.rows_for_test("#work")[0], 0);

    state
        .store
        .execute_for_test(
            "DROP TRIGGER fail_sample;
         ALTER TABLE account_checkpoints RENAME TO missing_checkpoints;",
        )
        .unwrap();
    let next = state.last_checkpoint_attempt.unwrap() + Duration::from_secs(10);
    state.checkpoint(next);
    assert!(state.provisional_departures.is_none());
    assert!(committed.try_recv().is_err());
    state
        .store
        .execute_for_test(
            "ALTER TABLE missing_checkpoints RENAME TO account_checkpoints;
         INSERT INTO account_checkpoints VALUES ('alice','2025-01-01T00:00:00.000Z',0);",
        )
        .unwrap();
    state.checkpoint(next + Duration::from_secs(10));
    let batch = committed.try_recv().unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch["bob"], boundary(2, 0));
    let samples = state.store.checkpoints().unwrap();
    assert_eq!(samples["alice"].time, "2025-01-01T00:00:00.000Z");
    assert_eq!(samples.len(), 2);
}

#[test]
fn failed_finalization_recovers_on_open_offline_tick_or_a_later_exact_exit() {
    for recovery in [
        "open",
        "offline tick",
        "equal reconnect",
        "advanced reconnect",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        let mut actor = state(&config);
        let _alice = register(&mut actor, 1, "alice", "alice", 1);
        let prior = boundary(0, 0);
        actor
            .store
            .record_departure("alice", &prior.time, prior.seq)
            .unwrap();
        let first = append(&mut actor, "@alice one");
        input(&mut actor, 1, "PONG :sequence one", 10);
        let start = Instant::now();
        actor.checkpoint(start);
        let saved = boundary(10, 1);
        actor
            .store
            .execute_for_test(
                "CREATE TEMP TRIGGER fail_finalization BEFORE DELETE ON main.account_checkpoints
             BEGIN SELECT RAISE(ABORT,'finalization failed'); END;",
            )
            .unwrap();
        actor.disconnect(1, "exact departure", false);
        assert!(actor.provisional_departures.is_none());
        assert_eq!(actor.store.departure("alice").unwrap(), Some(prior.clone()));
        assert_eq!(actor.store.checkpoints().unwrap()["alice"], saved);
        actor
            .store
            .execute_for_test("DROP TRIGGER fail_finalization;")
            .unwrap();

        let next = start + Duration::from_secs(10);
        let second;
        if recovery == "equal reconnect" {
            let mut output = register(&mut actor, 2, "alice", "alice", 20);
            actor.checkpoint(next);
            assert_eq!(actor.store.checkpoints().unwrap()["alice"], saved);
            second = append(&mut actor, "@alice two");
            assert_queries(
                &queries(&mut actor, 2, &mut output),
                &prior,
                &[&first, &second],
                0,
            );
        } else {
            second = append(&mut actor, "@alice two");
            match recovery {
                "open" => {
                    drop(actor);
                    actor = state(&config);
                }
                "offline tick" => actor.checkpoint(next),
                "advanced reconnect" => {}
                _ => unreachable!(),
            }
            let mut output = register(&mut actor, 2, "alice", "alice", 20);
            if recovery == "advanced reconnect" {
                assert_queries(
                    &queries(&mut actor, 2, &mut output),
                    &prior,
                    &[&first, &second],
                    0,
                );
                actor.checkpoint(next);
                assert_eq!(actor.store.checkpoints().unwrap()["alice"], boundary(20, 2));
                assert_queries(
                    &queries(&mut actor, 2, &mut output),
                    &prior,
                    &[&first, &second],
                    0,
                );
            } else {
                assert!(actor.store.checkpoints().unwrap().is_empty());
                assert_queries(
                    &queries(&mut actor, 2, &mut output),
                    &saved,
                    &[&first, &second],
                    1,
                );
            }
        }
        actor.finalize_departures(["alice"], time(-10), 2);
        assert_eq!(
            actor.store.departure("alice").unwrap(),
            Some(boundary(-10, 2))
        );
        assert!(actor.store.checkpoints().unwrap().is_empty());
    }
}

#[test]
fn revocation_finalizes_the_checkpoint_on_the_last_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    let mut state = state(&config);
    let _alice = register(&mut state, 1, "alice", "alice", 1);
    let _second = register(&mut state, 2, "alice", "second", 2);
    state.checkpoint(Instant::now());
    assert_eq!(state.store.checkpoints().unwrap()["alice"], boundary(1, 0));
    append(&mut state, "last message before revocation");
    config.accounts[0].token_sha256 = token_hash("rotated");
    config.membership_generation = Some(1);
    let digest = "a".repeat(64);
    state.set_source("b".repeat(64), super::reloadable_baseline(&config).unwrap());
    let result = state.reload(config, digest);
    assert_eq!(
        result["result"]["disconnected"],
        serde_json::json!(["alice"]),
        "{result}"
    );
    assert!(state.clients.is_empty());
    assert_eq!(state.store.departure("alice").unwrap().unwrap().seq, 1);
    assert!(state.store.checkpoints().unwrap().is_empty());
}

#[test]
fn recovered_checkpoints_preserve_history_permissions_and_capability_gates() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.channels.push(crate::config::Channel {
        name: "#private".into(),
        members: Some(vec!["bob".into()]),
        operators: vec!["bob".into()],
        moderated: false,
        ..crate::config::Channel::default()
    });
    let mut actor = state(&config);
    let _alice = register(&mut actor, 1, "alice", "alice", 1);
    let first = append(&mut actor, "@alice one");
    input(&mut actor, 1, "PONG :sequence one", 10);
    actor.checkpoint(Instant::now());
    let mut private = Message::new("PRIVMSG", ["#private", "@alice private"]);
    actor.store.append("#private", &mut private, None).unwrap();
    let second = append(&mut actor, "@alice two");
    drop(actor);

    let mut actor = state(&config);
    let mut output = register(&mut actor, 1, "alice", "alice", 20);
    let frames = queries(&mut actor, 1, &mut output);
    assert_queries(&frames, &boundary(10, 1), &[&first, &second], 1);
    assert!(
        frames
            .iter()
            .all(|row| !row.params.iter().any(|param| param == "#private"))
    );
    input(&mut actor, 1, "CHATHISTORY LATEST #private * 10", 21);
    let frames = drain(&mut output);
    assert!(
        frames
            .iter()
            .any(|row| row.command == "FAIL" && row.params[1] == "INVALID_TARGET")
    );
    input(&mut actor, 1, "CAP REQ :-airc.dev/catch-up", 22);
    let frames = queries(&mut actor, 1, &mut output);
    assert!(
        frames
            .iter()
            .any(|row| row.command == "FAIL" && row.params[1] == "INVALID_STATE")
    );
    let history: Vec<_> = frames
        .iter()
        .filter(|row| row.command == "PRIVMSG")
        .collect();
    assert_eq!(history.len(), 2);
    assert!(
        history
            .iter()
            .all(|row| !row.tags.contains_key(CATCH_UP_BEFORE))
    );
}

#[cfg(target_os = "linux")]
mod process {
    use super::*;
    use crate::{
        protocol::{MAX_LINE, read_line},
        server::{start, start_inner},
    };
    use std::{
        collections::BTreeMap,
        net::SocketAddr,
        os::unix::process::ExitStatusExt,
        process::{ExitStatus, Stdio},
    };
    use tokio::{
        io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
        net::{TcpStream, UnixListener, UnixStream, tcp},
        process::{Child, Command},
        time::{Instant, timeout, timeout_at},
    };

    const CHILD_DIRECTORY: &str = "AIRC_CHECKPOINT_TEST_DIRECTORY";
    const IO_DEADLINE: Duration = Duration::from_secs(8);

    #[tokio::test]
    async fn checkpoint_child() {
        let Some(directory) = std::env::var_os(CHILD_DIRECTORY) else {
            return;
        };
        let directory = Path::new(&directory);
        let control = UnixStream::connect(directory.join("control.sock"))
            .await
            .unwrap();
        let (input, mut output) = control.into_split();
        let mut commands = BufReader::new(input).lines();
        let (commits, mut committed) = mpsc::channel(16);
        let server = start_inner(config(directory), None, Some(commits), None)
            .await
            .unwrap();
        output
            .write_all(format!("{}\n", server.address.unwrap()).as_bytes())
            .await
            .unwrap();
        loop {
            tokio::select! {
                batch = committed.recv() => {
                    for (account, sample) in batch.unwrap() {
                        output
                            .write_all(format!("{account} {} {}\n", sample.seq, sample.time).as_bytes())
                            .await
                            .unwrap();
                    }
                }
                command = commands.next_line() => {
                    if command.unwrap().is_some() {
                        server.shutdown().await.unwrap();
                        output.write_all(b"stopped\n").await.unwrap();
                    }
                    return;
                }
            }
        }
    }

    struct Wire {
        input: BufReader<tcp::OwnedReadHalf>,
        output: tcp::OwnedWriteHalf,
    }

    impl Wire {
        async fn login(address: SocketAddr, account: &str, caps: &str) -> Self {
            let socket = timeout(IO_DEADLINE, TcpStream::connect(address))
                .await
                .unwrap()
                .unwrap();
            let (input, output) = socket.into_split();
            let mut wire = Self {
                input: BufReader::new(input),
                output,
            };
            if !caps.is_empty() {
                wire.send(&format!("CAP REQ :{caps}")).await;
                wire.receive(|row| row.command == "CAP" && row.params[1] == "ACK")
                    .await;
            }
            for line in [
                format!("PASS {account}:test"),
                format!("NICK {account}"),
                "USER test 0 * :test".into(),
                "CAP END".into(),
            ] {
                wire.send(&line).await;
            }
            wire.receive(|row| row.command == "001").await;
            wire.send("JOIN #work").await;
            wire.receive(|row| row.command == "366").await;
            wire
        }

        async fn send(&mut self, line: &str) {
            timeout(
                IO_DEADLINE,
                self.output.write_all(format!("{line}\r\n").as_bytes()),
            )
            .await
            .unwrap()
            .unwrap();
        }

        async fn receive(&mut self, matches: impl Fn(&Message) -> bool) -> Message {
            timeout(IO_DEADLINE, async {
                loop {
                    let line = read_line(&mut self.input, MAX_LINE).await.unwrap().unwrap();
                    let frame = Message::parse(&line).unwrap();
                    if matches(&frame) {
                        return frame;
                    }
                }
            })
            .await
            .expect("timed out waiting for an IRC frame")
        }

        async fn batch(&mut self, command: &str, kind: &str) -> Vec<Message> {
            self.send(command).await;
            let open = self
                .receive(|row| {
                    row.command == "BATCH" && row.params.get(1).is_some_and(|param| param == kind)
                })
                .await;
            let id = open.params[0][1..].to_owned();
            let close = format!("-{id}");
            let mut frames = vec![open];
            loop {
                let row = self
                    .receive(|row| {
                        row.tags.get("batch") == Some(&id)
                            || (row.command == "BATCH" && row.params[0] == close)
                    })
                    .await;
                if row.command == "BATCH" {
                    return frames;
                }
                frames.push(row);
            }
        }
    }

    #[tokio::test]
    async fn committed_checkpoint_survives_sigkill_and_orderly_shutdown_uses_the_later_boundary() {
        const CAPS: &str = "batch message-tags draft/chathistory airc.dev/catch-up";
        for orderly in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let config = config(dir.path());
            {
                let mut actor = state(&config);
                for _ in 0..49 {
                    append(&mut actor, "context");
                }
                actor
                    .store
                    .record_departure("alice", &boundary(0, 10).time, 10)
                    .unwrap();
                actor
                    .store
                    .record_departure("offline", &boundary(1, 11).time, 11)
                    .unwrap();
            }
            let listener = UnixListener::bind(dir.path().join("control.sock")).unwrap();
            let mut child = {
                let _guard = crate::TEST_PROCESS_SPAWN.lock().await;
                Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "server::core::catchup_tests::process::checkpoint_child",
                        "--nocapture",
                    ])
                    .env(CHILD_DIRECTORY, dir.path())
                    .kill_on_drop(true)
                    .spawn()
                    .unwrap()
            };
            let (control, _) = timeout(IO_DEADLINE, listener.accept())
                .await
                .unwrap()
                .unwrap();
            let (control_in, mut control_out) = control.into_split();
            let mut notifications = BufReader::new(control_in).lines();
            let address = timeout(IO_DEADLINE, notifications.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .parse()
                .unwrap();
            let mut alice = Wire::login(address, "alice", CAPS).await;
            let mut bob = Wire::login(address, "bob", CAPS).await;
            let mut writer = Wire::login(address, "writer", "message-tags echo-message").await;

            // Alice has an old departure. Bob has never departed.
            let mention = "@alice @bob before the crash";
            writer.send(&format!("PRIVMSG #work :{mention}")).await;
            let first = writer
                .receive(|row| row.command == "PRIVMSG" && row.params[1] == mention)
                .await
                .tags["msgid"]
                .clone();
            for wire in [&mut alice, &mut bob] {
                wire.send("PING :first-committed").await;
                wire.receive(|row| {
                    row.command == "PONG" && row.params.last().unwrap() == "first-committed"
                })
                .await;
            }
            let samples = timeout(Duration::from_secs(35), async {
                let mut samples = BTreeMap::new();
                while samples.len() < 2 {
                    let record = notifications.next_line().await.unwrap().unwrap();
                    let fields: Vec<_> = record.split_whitespace().collect();
                    if fields[1] == "50" && matches!(fields[0], "alice" | "bob") {
                        samples.insert(fields[0].to_owned(), fields[2].to_owned());
                    }
                }
                samples
            })
            .await
            .expect("checkpoint at the first echo was not observed");

            let mention = "@alice @bob after the checkpoint";
            writer.send(&format!("PRIVMSG #work :{mention}")).await;
            let second = writer
                .receive(|row| row.command == "PRIVMSG" && row.params[1] == mention)
                .await
                .tags["msgid"]
                .clone();
            if orderly {
                control_out.write_all(b"shutdown\n").await.unwrap();
            } else {
                child.start_kill().unwrap();
            }
            let end = Instant::now() + IO_DEADLINE;
            let seen = watch_end(&mut child, orderly.then_some(&mut notifications), end).await;
            if orderly {
                assert!(seen.orderly(), "orderly shutdown: {seen:?}");
            } else {
                assert!(seen.killed(), "kill: {seen:?}");
            }
            drop((alice, bob, writer));

            let mut recovered = BTreeMap::new();
            for _ in 0..2 {
                let store = Store::open(&config).unwrap();
                assert!(store.checkpoints().unwrap().is_empty());
                assert_eq!(store.departure("offline").unwrap(), Some(boundary(1, 11)));
                for account in ["alice", "bob"] {
                    let row = store.departure(account).unwrap().unwrap();
                    if orderly {
                        assert_eq!(row.seq, 51);
                    } else {
                        assert_eq!(
                            row,
                            Departure {
                                time: samples[account].clone(),
                                seq: 50
                            }
                        );
                    }
                    if let Some(previous) = recovered.insert(account, row.clone()) {
                        assert_eq!(row, previous);
                    }
                }
            }
            let server = start(config).await.unwrap();
            for account in ["alice", "bob"] {
                let mut wire = Wire::login(server.address.unwrap(), account, CAPS).await;
                let mut frames = wire.batch("CATCHUP", CATCH_UP).await;
                frames.extend(
                    wire.batch("CHATHISTORY LATEST #work * 2", "chathistory")
                        .await,
                );
                assert_queries(
                    &frames,
                    &recovered[account],
                    &[&first, &second],
                    if orderly { 2 } else { 1 },
                );
            }
            server.shutdown().await.unwrap();
        }
    }

    /// What the parent saw of a child's end, up to one end time.
    #[derive(Debug)]
    struct ChildEnd {
        line: StoppedLine,
        process: ProcessEnd,
    }

    #[derive(Debug, PartialEq)]
    enum StoppedLine {
        Seen(Duration),
        /// With the kind of a read error.
        Closed(Option<std::io::ErrorKind>),
        NotSeen,
        NotAsked,
    }

    #[derive(Debug, PartialEq)]
    enum ProcessEnd {
        InTime(ExitStatus),
        /// Seen only after the end time, so never a pass.
        Late(ExitStatus),
        /// With one line for each thread, taken after the end time.
        NotObserved(Vec<String>),
    }

    impl ChildEnd {
        fn orderly(&self) -> bool {
            matches!(self.line, StoppedLine::Seen(_))
                && matches!(self.process, ProcessEnd::InTime(status) if status.success())
        }

        fn killed(&self) -> bool {
            matches!(self.process, ProcessEnd::InTime(status) if status.signal() == Some(9))
        }
    }

    /// Wait for the child's `stopped` line, if asked, and then for its exit.
    async fn watch_end<R: AsyncBufRead + Unpin>(
        child: &mut Child,
        lines: Option<&mut Lines<R>>,
        end: Instant,
    ) -> ChildEnd {
        let started = Instant::now();
        let line = match lines {
            None => StoppedLine::NotAsked,
            Some(lines) => timeout_at(end, async {
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) if line == "stopped" => {
                            break StoppedLine::Seen(started.elapsed());
                        }
                        Ok(Some(_)) => {} // A late checkpoint sample.
                        Ok(None) => break StoppedLine::Closed(None),
                        Err(error) => break StoppedLine::Closed(Some(error.kind())),
                    }
                }
            })
            .await
            .unwrap_or(StoppedLine::NotSeen),
        };
        let process = match timeout_at(end, child.wait()).await {
            Ok(status) => ProcessEnd::InTime(status.unwrap()),
            Err(_) => match child.try_wait().unwrap() {
                Some(status) => ProcessEnd::Late(status),
                None => ProcessEnd::NotObserved(child.id().map(threads).unwrap_or_default()),
            },
        };
        ChildEnd { line, process }
    }

    /// Name, state and system call of each thread, with the file of a write.
    fn threads(pid: u32) -> Vec<String> {
        const WRITES: &[&str] = if cfg!(target_arch = "aarch64") {
            &["64", "66"]
        } else if cfg!(target_arch = "x86_64") {
            &["1", "20"]
        } else {
            &[]
        };
        let unavailable = || "unavailable".to_owned();
        let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
            return vec![unavailable()];
        };
        let describe = |task: std::fs::DirEntry| {
            let read = |file: &str| std::fs::read_to_string(task.path().join(file));
            let state = read("stat").ok().and_then(|stat| {
                let (name, rest) = stat.split_once('(')?.1.rsplit_once(") ")?;
                Some(format!("{name} {}", rest.split(' ').next()?))
            });
            let call = read("syscall").ok().and_then(|syscall| {
                let mut fields = syscall.split_whitespace();
                let call = fields.next()?;
                if !WRITES.contains(&call) {
                    return Some(call.to_owned());
                }
                let file = u32::from_str_radix(fields.next()?.strip_prefix("0x")?, 16).ok()?;
                let target = std::fs::read_link(format!("/proc/{pid}/fd/{file}"))
                    .map_or_else(|_| unavailable(), |target| target.display().to_string());
                Some(format!("{call}, a write to file {file}, {target}"))
            });
            format!(
                "{}, system call {}",
                state.unwrap_or_else(unavailable),
                call.unwrap_or_else(unavailable)
            )
        };
        tasks
            .map(|task| task.map_or_else(|_| unavailable(), describe))
            .collect()
    }

    async fn stand_in(program: &str, args: &[&str], stdout: Stdio) -> Child {
        let _guard = crate::TEST_PROCESS_SPAWN.lock().await;
        Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(stdout)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    #[tokio::test]
    async fn child_end_without_the_line_is_not_orderly() {
        let short = Duration::from_millis(300);
        let cases: [(_, &[&str], _, _, Option<i32>); 4] = [
            ("sleep", &["30"], false, short, None),
            ("sleep", &["30"], true, short, None),
            ("sh", &["-c", "exit 3"], true, IO_DEADLINE, Some(3)),
            ("true", &[], true, IO_DEADLINE, Some(0)),
        ];
        for (program, args, closed, wait, code) in cases {
            let mut child = stand_in(program, args, Stdio::null()).await;
            let (control, other) = UnixStream::pair().unwrap();
            let mut lines = BufReader::new(control).lines();
            let other = (!closed).then_some(other);
            let seen = watch_end(&mut child, Some(&mut lines), Instant::now() + wait).await;
            drop(other);
            let line = if closed {
                StoppedLine::Closed(None)
            } else {
                StoppedLine::NotSeen
            };
            assert_eq!(seen.line, line, "{program}: {seen:?}");
            match (&seen.process, code) {
                (ProcessEnd::InTime(status), Some(code)) => assert_eq!(status.code(), Some(code)),
                (ProcessEnd::NotObserved(threads), None) => assert!(!threads.is_empty()),
                _ => panic!("{program}: {seen:?}"),
            }
            assert!(!seen.orderly(), "{program}: {seen:?}");
        }
    }

    #[tokio::test]
    async fn stopped_line_without_an_exit_in_time_is_not_orderly() {
        let mut child = stand_in("sleep", &["30"], Stdio::null()).await;
        let (control, mut other) = UnixStream::pair().unwrap();
        let mut lines = BufReader::new(control).lines();
        other
            .write_all(b"alice 50 sample\nstopped\n")
            .await
            .unwrap();
        // The reader now holds the second line too.
        assert_eq!(
            lines.next_line().await.unwrap().as_deref(),
            Some("alice 50 sample")
        );
        let seen = watch_end(&mut child, Some(&mut lines), Instant::now()).await;
        assert!(matches!(seen.line, StoppedLine::Seen(_)), "{seen:?}");
        assert!(
            matches!(seen.process, ProcessEnd::NotObserved(_)),
            "{seen:?}"
        );
        assert!(!seen.orderly(), "{seen:?}");
    }

    #[tokio::test]
    async fn late_samples_before_the_stopped_line_are_skipped() {
        let mut child = stand_in("true", &[], Stdio::null()).await;
        let (control, mut other) = UnixStream::pair().unwrap();
        let mut lines = BufReader::new(control).lines();
        other
            .write_all(b"alice 51 sample\nbob 51 sample\nstopped\n")
            .await
            .unwrap();
        let end = Instant::now() + IO_DEADLINE;
        let seen = watch_end(&mut child, Some(&mut lines), end).await;
        assert!(seen.orderly(), "{seen:?}");
    }

    #[test]
    fn an_exit_seen_only_after_the_end_time_fails_both_rules() {
        let end = |line, process| ChildEnd { line, process };
        let good = ExitStatus::from_raw(0);
        let killed = ExitStatus::from_raw(9);
        let seen = || StoppedLine::Seen(Duration::ZERO);
        assert!(end(seen(), ProcessEnd::InTime(good)).orderly());
        assert!(!end(seen(), ProcessEnd::Late(good)).orderly());
        assert!(end(StoppedLine::NotAsked, ProcessEnd::InTime(killed)).killed());
        assert!(!end(StoppedLine::NotAsked, ProcessEnd::Late(killed)).killed());
    }

    #[tokio::test]
    async fn threads_names_a_blocked_write_and_its_file() {
        // Nobody reads the pipe, so it fills and the writer sleeps.
        let mut writer = stand_in("dd", &["if=/dev/zero", "bs=65536"], Stdio::piped()).await;
        let end = Instant::now() + IO_DEADLINE;
        loop {
            assert!(writer.try_wait().unwrap().is_none(), "the writer ended");
            let seen = threads(writer.id().unwrap());
            if seen.iter().any(|thread| {
                thread.starts_with("dd S, ")
                    && (thread.contains("a write to file 1, pipe:[")
                        || thread.ends_with("system call unavailable"))
            }) {
                break;
            }
            assert!(Instant::now() < end, "no sleeping write seen: {seen:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
