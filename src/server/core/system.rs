use super::{BTreeMap, BTreeSet, Config, Duration, Instant, Message, State, control_failure, fold};
use crate::{
    server::{LocalPublish, LocalTarget},
    system::{self, Envelope, MAX_TARGETS},
};

const PUBLISHER_RATE: u32 = 2;
const SERVER_RATE: u32 = 4;
const BURST: Duration = Duration::from_secs(MAX_TARGETS as u64);

struct Bucket {
    credit: Duration,
    updated: Instant,
    rate: u32,
}

impl Bucket {
    fn new(now: Instant, rate: u32) -> Self {
        Self {
            credit: BURST,
            updated: now,
            rate,
        }
    }

    fn refill(&mut self, now: Instant) {
        self.credit = self
            .credit
            .saturating_add(
                now.saturating_duration_since(self.updated)
                    .saturating_mul(self.rate),
            )
            .min(BURST);
        self.updated = now;
    }

    fn delay_ms(&self, cost: Duration) -> u128 {
        cost.saturating_sub(self.credit)
            .as_nanos()
            .div_ceil(u128::from(self.rate) * 1_000_000)
    }
}

pub(super) struct Rates {
    total: Bucket,
    publishers: BTreeMap<String, Bucket>,
    /// Control-socket sources, kept apart from accounts so a reload that
    /// drops accounts never resets them.
    local: BTreeMap<String, Bucket>,
}

impl Rates {
    pub(super) fn new() -> Self {
        Self {
            total: Bucket::new(Instant::now(), SERVER_RATE),
            publishers: BTreeMap::new(),
            local: BTreeMap::new(),
        }
    }

    pub(super) fn retain_accounts(&mut self, config: &Config) {
        self.publishers
            .retain(|name, _| config.accounts.iter().any(|account| account.name == *name));
    }

    fn admit(&mut self, publisher: &str, copies: usize, now: Instant) -> Result<(), u128> {
        charge(
            &mut self.total,
            &mut self.publishers,
            publisher,
            copies,
            now,
        )
    }

    fn admit_local(&mut self, source: &str, copies: usize, now: Instant) -> Result<(), u128> {
        charge(&mut self.total, &mut self.local, source, copies, now)
    }
}

/// Charge one copy per destination to the publisher's bucket and the
/// server's shared one, or charge nothing and return the wait.
fn charge(
    total: &mut Bucket,
    buckets: &mut BTreeMap<String, Bucket>,
    publisher: &str,
    copies: usize,
    now: Instant,
) -> Result<(), u128> {
    let own = buckets
        .entry(publisher.to_owned())
        .or_insert_with(|| Bucket::new(now, PUBLISHER_RATE));
    total.refill(now);
    own.refill(now);
    let cost = Duration::from_secs(copies as u64);
    let retry = total.delay_ms(cost).max(own.delay_ms(cost));
    if retry != 0 {
        return Err(retry);
    }
    total.credit -= cost;
    own.credit -= cost;
    Ok(())
}

struct PreparedSystem {
    rows: Vec<Message>,
    live: Vec<(u64, Message)>,
}

impl State {
    pub(super) fn system_publish(&mut self, id: u64, message: &Message) {
        let label = message
            .tags
            .get(system::CLIENT_REQUEST)
            .map(String::as_str)
            .filter(|label| system::valid_label(label));
        if !system::enabled(&self.clients[&id].caps) {
            self.system_failure(
                id,
                label,
                "CAP_REQUIRED",
                "Negotiate airc.dev/system-messages first",
            );
            return;
        }
        if label.is_none() || message.tags.contains_key("batch") {
            self.system_failure(
                id,
                label,
                "INVALID_PARAMS",
                "SYSTEM requires a request label and one frame",
            );
            return;
        }
        let data = message.tags.get(system::CLIENT_DATA).map(String::as_str);
        let Ok((targets, envelope)) = Envelope::parse(&message.params, data) else {
            self.system_failure(id, label, "INVALID_PARAMS", "Invalid SYSTEM envelope");
            return;
        };
        let Ok(targets) = system::targets(targets) else {
            self.system_failure(id, label, "INVALID_PARAMS", "Invalid SYSTEM target list");
            return;
        };
        let publisher = self.clients[&id]
            .account
            .clone()
            .expect("registered SYSTEM publisher");
        let grant = self.config.system_publish_grant(&publisher);
        let all = grant == ["*"];
        let targets = match targets {
            None if all => self.channels.keys().cloned().collect::<Vec<_>>(),
            Some(targets)
                if targets.iter().all(|target| {
                    self.channels.contains_key(target) && (all || grant.contains(target))
                }) =>
            {
                targets
            }
            _ => {
                self.system_failure(id, label, "INVALID_TARGET", "SYSTEM target unavailable");
                return;
            }
        };
        let Ok(PreparedSystem {
            rows: frames,
            live: deliveries,
        }) = self.prepare_system(&targets, &envelope, &publisher, None)
        else {
            self.system_failure(
                id,
                label,
                "INVALID_PARAMS",
                "SYSTEM frame exceeds wire limits",
            );
            return;
        };
        if let Err(delay) = self
            .system_rates
            .admit(&publisher, frames.len(), Instant::now())
        {
            self.system_failure(id, label, "RATE_LIMITED", &format!("Retry in {delay} ms"));
            return;
        }
        if self.store.commit_system(&frames).is_err() {
            self.system_failure(id, label, "STORE_FAILED", "SYSTEM was not stored");
            return;
        }
        let mut ack = Message::new("SYSTEM", ["ACK".to_owned(), frames.len().to_string()]);
        if frames.len() == 1 {
            ack.params.push(frames[0].tags["msgid"].clone());
        }
        self.system_reply(id, label, ack);
        for (peer, frame) in deliveries {
            self.send(peer, frame);
        }
    }

    /// Post from the control socket. The server picks the channels, stamps
    /// `source` as publisher and marks every copy local; it commits all
    /// copies, queues their live delivery, then returns the reply value.
    pub(super) fn local_system_publish(&mut self, request: LocalPublish) -> serde_json::Value {
        let LocalPublish {
            source,
            envelope,
            to,
        } = request;
        if self
            .config
            .accounts
            .iter()
            .any(|account| account.name == source)
        {
            return control_failure("INVALID_REQUEST", "source must not be a configured account");
        }
        let targets = match to {
            LocalTarget::All => self.channels.keys().cloned().collect::<Vec<_>>(),
            LocalTarget::Accounts(accounts) => {
                let known = self
                    .config
                    .accounts
                    .iter()
                    .map(|account| account.name.as_str())
                    .collect::<BTreeSet<_>>();
                if !accounts
                    .iter()
                    .all(|account| known.contains(account.as_str()))
                {
                    return control_failure("INVALID_TARGET", "unknown account");
                }
                let accounts = accounts.iter().map(String::as_str).collect::<BTreeSet<_>>();
                self.config
                    .channels
                    .iter()
                    .filter(|channel| {
                        channel
                            .members
                            .iter()
                            .any(|member| accounts.contains(member.as_str()))
                    })
                    .map(|channel| fold(&channel.name))
                    .filter(|key| self.channels.contains_key(key))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect()
            }
            LocalTarget::JoinedAccount(account) => {
                if !self
                    .config
                    .accounts
                    .iter()
                    .any(|entry| entry.name == account)
                {
                    return control_failure("INVALID_TARGET", "unknown account");
                }
                let targets = self
                    .channels
                    .iter()
                    .filter(|(key, channel)| {
                        self.config.may_read(&account, key)
                            && channel.members.keys().any(|id| {
                                self.clients.get(id).is_some_and(|client| {
                                    client.registered
                                        && client.account.as_deref() == Some(account.as_str())
                                })
                            })
                    })
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>();
                if targets.is_empty() {
                    return control_failure(
                        "NO_JOINED_CHANNELS",
                        "account has no readable joined channels",
                    );
                }
                targets
            }
            LocalTarget::Channels(channels) => {
                if !channels.iter().all(|name| self.channels.contains_key(name)) {
                    return control_failure("INVALID_TARGET", "SYSTEM target unavailable");
                }
                channels
            }
        };
        if targets.is_empty() {
            return control_failure("INVALID_TARGET", "no active channel has these accounts");
        }
        let Ok(PreparedSystem {
            rows: frames,
            live: deliveries,
        }) = self.prepare_system(&targets, &envelope, &source, Some("local"))
        else {
            return control_failure("INVALID_REQUEST", "SYSTEM frame exceeds wire limits");
        };
        if let Err(delay) = self
            .system_rates
            .admit_local(&source, frames.len(), Instant::now())
        {
            return control_failure("RATE_LIMITED", &format!("Retry in {delay} ms"));
        }
        if self.store.commit_system(&frames).is_err() {
            return control_failure("STORE_FAILED", "SYSTEM was not stored");
        }
        let time = frames[0].tags["time"].clone();
        let records = frames
            .iter()
            .map(|frame| serde_json::json!({"channel": frame.params[0], "msgid": frame.tags["msgid"]}))
            .collect::<Vec<_>>();
        for (peer, frame) in deliveries {
            self.send(peer, frame);
        }
        serde_json::json!({"ok": true, "result": {"time": time, "records": records}})
    }

    /// Prepare one singleton row per destination and preflight the live
    /// frames before a transaction can commit them.
    fn prepare_system(
        &self,
        targets: &[String],
        envelope: &Envelope,
        publisher: &str,
        origin: Option<&str>,
    ) -> anyhow::Result<PreparedSystem> {
        let id = uuid::Uuid::new_v4().to_string();
        let time = crate::store::now();
        let mut visible = BTreeMap::<u64, BTreeMap<&str, usize>>::new();
        let mut frames = Vec::with_capacity(targets.len());
        for target in targets {
            let channel = &self.channels[target];
            let mut frame = envelope.frame(&channel.name, system::DATA)?;
            frame.prefix = Some(self.config.server_name.clone());
            if let Some(origin) = origin {
                frame.tags.insert(system::ORIGIN.into(), origin.into());
            }
            system::stamp(&mut frame, publisher, &id, &time);
            system::check_history_frame(&frame)?;
            for &peer in channel.members.keys() {
                let client = &self.clients[&peer];
                if system::enabled(&client.caps)
                    && client
                        .account
                        .as_deref()
                        .is_some_and(|account| self.config.may_read(account, target))
                {
                    visible
                        .entry(peer)
                        .or_default()
                        .insert(target, frames.len());
                }
            }
            frames.push(frame);
        }

        let mut deliveries = Vec::with_capacity(visible.len());
        for (peer, channels) in visible {
            let mut frame = frames[*channels.first_key_value().expect("visible channel").1].clone();
            if system::channels_enabled(&self.clients[&peer].caps) {
                let names = channels
                    .keys()
                    .map(|key| self.channels[*key].name.as_str())
                    .collect::<Vec<_>>();
                let joined = self
                    .channels
                    .values()
                    .filter(|channel| channel.members.contains_key(&peer))
                    .map(|channel| channel.name.as_str())
                    .collect::<Vec<_>>();
                system::route(&mut frame, &names, &joined)?;
            }
            deliveries.push((peer, frame));
        }
        Ok(PreparedSystem {
            rows: frames,
            live: deliveries,
        })
    }

    fn system_failure(&mut self, id: u64, label: Option<&str>, code: &str, reason: &str) {
        self.system_reply(
            id,
            label,
            Message::new("FAIL", ["SYSTEM", code, "*", reason]),
        );
    }

    fn system_reply(&mut self, id: u64, label: Option<&str>, mut message: Message) {
        message.prefix = Some(self.config.server_name.clone());
        if let Some(label) = label {
            message.tags.insert(system::REQUEST.into(), label.into());
        }
        self.send(id, message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{Account, Channel, Limits, token_hash},
        server::Event,
        store::Store,
    };
    use std::sync::Arc;

    /// An actor with these accounts and channels and no connected client.
    fn state(accounts: &[&str], channels: &[(&str, &[&str])]) -> (State, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: Some(1),
            database: directory.path().join("state.db"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            limits: Limits::default(),
            accounts: accounts
                .iter()
                .map(|name| Account {
                    name: (*name).into(),
                    token_sha256: token_hash("test"),
                    system_publish: Vec::new(),
                })
                .collect(),
            channels: channels
                .iter()
                .map(|(name, members)| Channel {
                    name: (*name).into(),
                    members: members.iter().map(|m| (*m).into()).collect(),
                    operators: Vec::new(),
                    moderated: false,
                })
                .collect(),
            artifacts: None,
        });
        let store = Store::open(&config).unwrap();
        (State::new(config, store).unwrap(), directory)
    }

    fn local(text: &str, to: LocalTarget) -> LocalPublish {
        LocalPublish {
            source: "yoloctl".into(),
            envelope: Envelope::new("yoloctl.activity", "info", text, None).unwrap(),
            to,
        }
    }

    fn system_rows(state: &State, channel: &str) -> usize {
        state.store.rows_for_test(channel)[0] as usize
    }

    #[test]
    fn local_targets_are_active_channels_or_the_union_of_configured_memberships() {
        let (mut state, _directory) = state(
            &["alice", "bob", "carol"],
            &[
                ("#work", &["alice", "bob"]),
                ("#Solo", &["bob"]),
                ("#quiet", &["carol"]),
            ],
        );
        let channels = |reply: &serde_json::Value| {
            assert_eq!(reply["ok"], true, "{reply}");
            reply["result"]["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|record| record["channel"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let all = state.local_system_publish(local("all", LocalTarget::All));
        assert_eq!(channels(&all), ["#quiet", "#Solo", "#work"]);
        let union = state.local_system_publish(local(
            "union",
            LocalTarget::Accounts(vec!["alice".into(), "bob".into()]),
        ));
        assert_eq!(channels(&union), ["#Solo", "#work"]);
        assert_eq!(
            [system_rows(&state, "#work"), system_rows(&state, "#solo")],
            [2, 2]
        );
        let stored = state.store.history("#work").unwrap();
        let ids = union["result"]["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| record["msgid"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert!(stored.iter().any(|entry| entry.id == ids[1]));
    }

    #[test]
    fn explicit_channels_resolve_before_charging_and_charge_both_buckets_per_row() {
        let (mut state, _directory) = state(&["alice"], &[("#A", &["alice"]), ("#z", &["alice"])]);
        let later = Instant::now() + Duration::from_secs(3600);
        state.system_rates.total.updated = later;
        state
            .system_rates
            .local
            .insert("yoloctl".into(), Bucket::new(later, PUBLISHER_RATE));
        let publish = |state: &mut State, second: &str| {
            state.local_system_publish(local(
                "selected",
                LocalTarget::Channels(vec!["#a".into(), second.into()]),
            ))
        };
        let credits = |state: &State| {
            [
                state.system_rates.total.credit,
                state.system_rates.local["yoloctl"].credit,
            ]
        };

        assert_eq!(
            publish(&mut state, "#missing"),
            serde_json::json!({"ok":false,"code":"INVALID_TARGET","error":"SYSTEM target unavailable"})
        );
        assert_eq!(credits(&state), [BURST; 2]);
        assert_eq!(
            [system_rows(&state, "#a"), system_rows(&state, "#z")],
            [0, 0]
        );

        let posted = publish(&mut state, "#z");
        assert_eq!(posted["ok"], true, "{posted}");
        assert_eq!(posted["result"]["records"][0]["channel"], "#A");
        assert_eq!(posted["result"]["records"][1]["channel"], "#z");
        assert_eq!(credits(&state), [BURST - Duration::from_secs(2); 2]);
        assert_eq!(
            [system_rows(&state, "#a"), system_rows(&state, "#z")],
            [1, 1]
        );

        for (total, own) in [(1, 2), (2, 1)] {
            state.system_rates.total.credit = Duration::from_secs(total);
            state.system_rates.total.updated = later;
            let source = state.system_rates.local.get_mut("yoloctl").unwrap();
            source.credit = Duration::from_secs(own);
            source.updated = later;
            let before = credits(&state);
            let refused = publish(&mut state, "#z");
            assert_eq!(refused["code"], "RATE_LIMITED", "{refused}");
            assert!(refused["error"].as_str().unwrap().starts_with("Retry in "));
            assert_eq!(credits(&state), before);
            assert_eq!(
                [system_rows(&state, "#a"), system_rows(&state, "#z")],
                [1, 1]
            );
        }
    }

    #[test]
    fn joined_account_resolves_in_actor_order_before_charging_each_distinct_channel() {
        let (mut state, _directory) = state(&["alice"], &[("#A", &["alice"]), ("#z", &["alice"])]);
        let publish = |state: &mut State, account: &str| {
            state.local_system_publish(local(
                "selected",
                LocalTarget::JoinedAccount(account.into()),
            ))
        };
        let later = Instant::now() + Duration::from_secs(3600);
        let set_credits = |state: &mut State, shared, own| {
            state.system_rates.total.credit = shared;
            state.system_rates.total.updated = later;
            let mut source = Bucket::new(later, PUBLISHER_RATE);
            source.credit = own;
            state.system_rates.local.insert("yoloctl".into(), source);
        };
        let credits = |state: &State| {
            [
                state.system_rates.total.credit,
                state.system_rates.local["yoloctl"].credit,
            ]
        };
        let rows = |state: &State| [system_rows(state, "#a"), system_rows(state, "#z")];
        let empty = serde_json::json!({
            "ok": false,
            "code": "NO_JOINED_CHANNELS",
            "error": "account has no readable joined channels",
        });
        set_credits(&mut state, Duration::ZERO, Duration::ZERO);
        assert_eq!(publish(&mut state, "alice"), empty);
        assert_eq!(publish(&mut state, "unknown")["code"], "INVALID_TARGET");
        assert_eq!(credits(&state), [Duration::ZERO; 2]);
        assert_eq!(rows(&state), [0, 0]);

        let register = |state: &mut State, id, nick: &str| {
            let (out, wire) = tokio::sync::mpsc::channel(64);
            let (kill, _) = tokio::sync::watch::channel(false);
            state.handle(Event::Connect {
                id,
                out,
                queued: Arc::default(),
                kill,
            });
            let nick = format!("NICK {nick}");
            for line in [
                "CAP LS 302",
                "CAP REQ :message-tags server-time batch airc.dev/system-messages",
                "PASS alice:test",
                &nick,
                "USER alice 0 * :Alice",
                "CAP END",
            ] {
                state.handle(Event::Message(id, Message::parse(line).unwrap()));
            }
            wire
        };
        let mut first = register(&mut state, 1, "alice-first");
        let mut second = register(&mut state, 2, "alice-second");
        assert_eq!(publish(&mut state, "alice"), empty);
        for (id, line) in [(1, "JOIN #a"), (2, "JOIN #a"), (1, "JOIN #z")] {
            state.handle(Event::Message(id, Message::parse(line).unwrap()));
        }
        for wire in [&mut first, &mut second] {
            while wire.try_recv().is_ok() {}
        }
        set_credits(&mut state, BURST, BURST);
        let first_post = publish(&mut state, "alice");
        let records = first_post["result"]["records"].as_array().unwrap();
        assert_eq!(records.len(), 2, "{first_post}");
        assert_eq!(records[0]["channel"], "#A");
        assert_eq!(records[1]["channel"], "#z");
        assert_eq!(credits(&state), [BURST - Duration::from_secs(2); 2]);
        assert_eq!(rows(&state), [1, 1]);
        for wire in [&mut first, &mut second] {
            assert!(wire.try_recv().unwrap().contains(" SYSTEM "));
            assert!(wire.try_recv().is_err());
        }

        for (shared, own) in [(1, 2), (2, 1)] {
            set_credits(
                &mut state,
                Duration::from_secs(shared),
                Duration::from_secs(own),
            );
            let before = credits(&state);
            let reply = publish(&mut state, "alice");
            assert_eq!(reply["code"], "RATE_LIMITED", "{reply}");
            assert_eq!(credits(&state), before);
            assert_eq!(rows(&state), [1, 1]);
            assert!(first.try_recv().is_err());
            assert!(second.try_recv().is_err());
        }

        for part in ["PART #a", "PART #z"] {
            state.handle(Event::Message(1, Message::parse(part).unwrap()));
        }
        set_credits(&mut state, BURST, BURST);
        let after_part = publish(&mut state, "alice");
        let records = after_part["result"]["records"].as_array().unwrap();
        assert_eq!(records.len(), 1, "{after_part}");
        assert_eq!(records[0]["channel"], "#A");
        assert_eq!(rows(&state), [2, 1]);
        state.handle(Event::Disconnect {
            id: 2,
            write_timed_out: false,
        });
        assert_eq!(publish(&mut state, "alice"), empty);
        state.handle(Event::Disconnect {
            id: 1,
            write_timed_out: false,
        });
        assert_eq!(publish(&mut state, "alice"), empty);
        assert_eq!(rows(&state), [2, 1]);
    }

    #[test]
    fn a_failed_local_store_relays_nothing_and_reports_store_failed() {
        let (mut state, _directory) = state(&["alice"], &[("#work", &["alice"])]);
        state
            .store
            .execute_for_test(
                "CREATE TRIGGER refuse BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT, 'full'); END;",
            )
            .unwrap();
        let reply = state.local_system_publish(local("lost", LocalTarget::All));
        assert_eq!(reply["code"], "STORE_FAILED", "{reply}");
        assert_eq!(system_rows(&state, "#work"), 0);
    }

    #[test]
    fn a_rate_limited_local_post_stores_nothing() {
        let (mut state, _directory) = state(&["alice"], &[("#work", &["alice"])]);
        // Spend the source's whole burst at a later instant, so no wall-clock
        // refill can admit the post below.
        let later = Instant::now() + Duration::from_secs(3600);
        assert_eq!(
            state
                .system_rates
                .admit_local("yoloctl", MAX_TARGETS, later),
            Ok(())
        );
        let limited = state.local_system_publish(local("over", LocalTarget::All));
        assert_eq!(limited["code"], "RATE_LIMITED", "{limited}");
        assert!(limited["error"].as_str().unwrap().starts_with("Retry in "));
        assert_eq!(system_rows(&state, "#work"), 0);
    }

    #[test]
    fn local_rate_buckets_are_apart_from_accounts_and_share_server_credit() {
        let now = Instant::now();
        let mut rates = Rates::new();
        assert_eq!(rates.admit_local("yoloctl", MAX_TARGETS, now), Ok(()));
        // The server's credit is shared with account publishers.
        assert_eq!(rates.admit("alice", 1, now), Err(250));
        let later = now + Duration::from_secs(1);
        assert_eq!(rates.admit_local("yoloctl", 2, later), Ok(()));
        // An account of the same name has its own bucket.
        assert_eq!(rates.admit("yoloctl", 1, later), Ok(()));
        assert_eq!(rates.admit_local("yoloctl", 1, later), Err(500));
        // A reload that drops accounts keeps local buckets.
        let (state, _directory) = state(&["carol"], &[("#work", &["carol"])]);
        rates.retain_accounts(&state.config);
        assert!(rates.publishers.is_empty());
        assert_eq!(rates.admit_local("yoloctl", 1, later), Err(500));
    }

    #[test]
    fn system_rate_charges_each_destination_and_shares_server_credit() {
        let now = Instant::now();
        let mut rates = Rates::new();
        assert_eq!(rates.admit("first", MAX_TARGETS, now), Ok(()));
        assert_eq!(rates.admit("second", 1, now), Err(250));
        let quarter = now + Duration::from_millis(250);
        assert_eq!(rates.admit("first", 1, quarter), Err(250));
        assert_eq!(rates.admit("second", 1, quarter), Ok(()));
        let half = now + Duration::from_millis(500);
        assert_eq!(rates.admit("first", 1, half), Ok(()));
        assert_eq!(rates.admit("first", 2, half), Err(1000));
    }
}
