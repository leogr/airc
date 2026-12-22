use super::{ControlOp, Event, ban};
use crate::{
    attachments::{self, Published},
    config::Config,
    pins as pin_protocol,
    protocol::{
        CATCH_UP, CATCH_UP_BEFORE, CONTROL_ID_REPLY, INVITE_ACCOUNT_TAG, INVITE_NOTIFY_CAP,
        INVITED_BY_TAG, INVITES_CAP, LISTENER_CAP, MAX_TAGS, Message, NICK_REGAIN, READ_ID_CAP,
        READ_ID_DEPENDENCIES, READ_ID_REPLY, READ_ID_REQUEST, STATE_CHANGE_TAG, fold,
        invites_enabled, valid_channel, valid_control_id, valid_nick, valid_read_id,
    },
    store::{
        Ban, ChannelAccess, Departure, FatalAccessState, HistoryVisibility, Store, Trim, timestamp,
    },
    system as system_protocol,
};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

mod catchup;
mod channel_control;
mod channel_modes;
mod invites;
mod pins;
mod system;
mod uploads;

#[cfg(test)]
mod catchup_tests;

fn attach_read_id(message: &mut Message, read_id: Option<&str>) {
    if let Some(value) = read_id {
        message.tags.insert(READ_ID_REPLY.into(), value.into());
    }
}

const CAPS: &[&str] = &[
    "sasl",
    "message-tags",
    "server-time",
    "account-tag",
    "batch",
    "echo-message",
    "draft/chathistory",
    READ_ID_CAP,
    "cap-notify",
    "away-notify",
    INVITE_NOTIFY_CAP,
    INVITES_CAP,
    LISTENER_CAP,
    MULTILINE,
    NICK_REGAIN,
    CATCH_UP,
    pin_protocol::CAP,
    pin_protocol::READ_CAP,
    system_protocol::CAP,
    system_protocol::CHANNELS,
];
const AWAY_LEN: usize = 200;
const MULTILINE: &str = "draft/multiline";
const CONCAT: &str = "draft/multiline-concat";
const BATCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Tag bytes kept free on a published attachment message for the `batch`
/// reference and pin metadata that relays and history replays add.
const TAG_HEADROOM: usize = 128;

/// An upload the server refused with a definite status; nothing was stored.
#[derive(Debug)]
pub(super) struct UploadRefusal {
    pub status: u16,
    pub code: &'static str,
    pub reason: &'static str,
}

impl std::fmt::Display for UploadRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason)
    }
}

impl std::error::Error for UploadRefusal {}

/// One client-initiated draft/multiline batch, assembled before any delivery.
struct OpenBatch {
    reference: String,
    target: String,
    tags: BTreeMap<String, String>,
    command: Option<String>,
    text: String,
    /// Byte length and draft/multiline-concat flag of each received line.
    lines: Vec<(usize, bool)>,
    /// Last accepted line; human clients may pace batch lines slowly.
    active: Instant,
}

struct Client {
    nick: String,
    user: bool,
    account: Option<String>,
    registered: bool,
    /// Explicit session availability; never inferred from activity or waiters.
    away: Option<String>,
    listener: bool,
    negotiating: bool,
    cap302: bool,
    caps: BTreeSet<String>,
    sasl: Option<String>,
    failures: u8,
    out: mpsc::Sender<String>,
    queued: Arc<AtomicUsize>,
    kill: watch::Sender<bool>,
    batch: Option<OpenBatch>,
    /// Recently failed batch references whose remaining lines are ignored.
    discarded: VecDeque<String>,
    created: Instant,
    active: Instant,
    active_departure: (chrono::DateTime<chrono::Utc>, i64),
    /// First registered input at this sequence, or the registration boundary.
    checkpoint_departure: Option<(chrono::DateTime<chrono::Utc>, i64)>,
}
#[derive(Default, Clone, Copy)]
struct Role {
    op: bool,
    voice: bool,
}
struct Channel {
    name: String,
    moderated: bool,
    topic: String,
    bans: BTreeMap<String, Ban>,
    members: BTreeMap<u64, Role>,
    pins: pins::ChannelPins,
}

impl Channel {
    fn load(config: &crate::config::Channel, store: &Store) -> Result<Self> {
        let key = fold(&config.name);
        Self::new(
            config,
            store.channel(&key)?,
            store.bans(&key, ban::MAX_BANS)?,
        )
    }

    /// Validate one channel's stored state before it becomes live.
    fn new(
        config: &crate::config::Channel,
        (moderated, topic): (bool, String),
        bans: Vec<Ban>,
    ) -> Result<Self> {
        ensure!(
            topic.len() <= 200 && !topic.contains(['\r', '\n', '\0']),
            "invalid stored topic"
        );
        for entry in &bans {
            ensure!(
                ban::normalize(&entry.mask).as_deref() == Some(entry.mask.as_str()),
                "invalid stored ban mask"
            );
        }
        Ok(Self {
            name: config.name.clone(),
            moderated,
            topic,
            bans: bans
                .into_iter()
                .map(|entry| (entry.mask.clone(), entry))
                .collect(),
            members: BTreeMap::new(),
            pins: pins::ChannelPins::default(),
        })
    }
}

/// The live configuration; reload replaces credentials and limits for HTTP readers.
pub(super) type SharedConfig = Arc<std::sync::RwLock<Arc<Config>>>;

pub(super) struct State {
    config: Arc<Config>,
    shared: SharedConfig,
    store: Store,
    fatal_error: Option<anyhow::Error>,
    clients: BTreeMap<u64, Client>,
    channels: BTreeMap<String, Channel>,
    access: BTreeMap<String, ChannelAccess>,
    credentials: BTreeMap<String, String>,
    /// Invalidated on a write failure and reloaded before the next comparison.
    provisional_departures: Option<BTreeMap<String, Departure>>,
    last_checkpoint_attempt: Option<Instant>,
    system_rates: system::Rates,
    batch: u64,
    /// Random per process, so a status from a replaced server never matches.
    incarnation: String,
    /// SHA-256 of the configuration bytes last applied from the source file.
    digest: Option<String>,
    /// Non-reloadable configuration; reload refuses any difference from it.
    baseline: Option<serde_json::Value>,
}

/// Configuration fields that a reload must leave unchanged.
pub(super) fn reloadable_baseline(config: &Config) -> Result<serde_json::Value> {
    let mut value = serde_json::to_value(config)?;
    if let Some(fields) = value.as_object_mut() {
        for reloadable in [
            "accounts",
            "channels",
            "removed_channels",
            "archived_channels",
            "restore_channels",
            "purge_archived_channels",
            "membership_generation",
        ] {
            fields.remove(reloadable);
        }
    }
    Ok(value)
}

fn account_credentials(config: &Config) -> BTreeMap<String, String> {
    config
        .accounts
        .iter()
        .map(|account| (account.name.clone(), account.token_sha256.clone()))
        .collect()
}

impl State {
    pub fn new(config: Arc<Config>, store: Store) -> Result<Self> {
        let mut channels = BTreeMap::new();
        let mut access = BTreeMap::new();
        for c in &config.channels {
            let key = fold(&c.name);
            access.insert(key.clone(), store.channel_access(&key)?);
            channels.insert(key, Channel::load(c, &store)?);
        }
        Ok(Self {
            shared: Arc::new(std::sync::RwLock::new(config.clone())),
            credentials: account_credentials(&config),
            config,
            store,
            fatal_error: None,
            clients: BTreeMap::new(),
            channels,
            access,
            provisional_departures: Some(BTreeMap::new()),
            last_checkpoint_attempt: None,
            system_rates: system::Rates::new(),
            batch: 0,
            incarnation: uuid::Uuid::new_v4().to_string(),
            digest: None,
            baseline: None,
        })
    }

    pub fn shared_config(&self) -> SharedConfig {
        self.shared.clone()
    }

    /// Mark this server as started from a file whose bytes had `digest`.
    pub fn set_source(&mut self, digest: String, baseline: serde_json::Value) {
        self.digest = Some(digest);
        self.baseline = Some(baseline);
    }

    fn control(&mut self, op: ControlOp) -> serde_json::Value {
        match op {
            ControlOp::Status => serde_json::json!({"ok": true, "result": self.status()}),
            ControlOp::ChannelStatus(channel) => self.channel_status(&channel),
            ControlOp::ChannelAccess {
                channel,
                id,
                action,
                account,
            } => self.control_channel_access(&channel, &id, action, account.as_deref()),
            ControlOp::Reload(Err(error)) => control_failure("INVALID_CONFIG", &error),
            ControlOp::Reload(Ok(loaded)) => {
                let (config, digest) = *loaded;
                self.reload(config, digest)
            }
            ControlOp::SystemPublish(request) => self.local_system_publish(*request),
        }
    }

    fn status(&self) -> serde_json::Value {
        // Connected accounts only: bounded by the connection limit, never truncated.
        let mut accounts = BTreeMap::<&str, usize>::new();
        for account in self.clients.values().filter_map(|c| c.account.as_deref()) {
            *accounts.entry(account).or_default() += 1;
        }
        let accounts = accounts
            .into_iter()
            .map(|(name, connections)| {
                (
                    name.to_owned(),
                    serde_json::json!({"connections": connections}),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let kind = |unix: bool| if unix { "unix" } else { "tcp" };
        serde_json::json!({
            "protocol": 1,
            "schema": crate::store::SCHEMA_VERSION,
            "features": crate::FEATURES,
            "incarnation": self.incarnation,
            "applied_generation": self.config.membership_generation,
            "config_sha256": self.digest,
            "listeners": {
                "irc": kind(self.config.listen_unix.is_some()),
                "artifacts": self.config.artifacts.as_ref().map(|a| kind(a.listen_unix.is_some())),
            },
            "configured_accounts": self.config.accounts.len(),
            "accounts": accounts,
        })
    }

    /// Apply accounts and channel membership atomically, then revoke live
    /// authority that the new membership no longer grants.
    fn reload(&mut self, new: Config, digest: String) -> serde_json::Value {
        let Some(baseline) = &self.baseline else {
            return control_failure("RESTART_REQUIRED", "server was not started from a file");
        };
        if reloadable_baseline(&new).ok().as_ref() != Some(baseline) {
            return control_failure(
                "RESTART_REQUIRED",
                "only accounts, channel lifecycle/membership and membership_generation reload",
            );
        }
        // Compare with the currently applied catalog, not the startup baseline:
        // A -> A+B -> A+C must refuse dropping B unless removed_channels lists
        // it. Exact spelling is stable even when the generic config uses
        // mixed-case names, so a rename is never a deletion.
        let closing = |name: &str| {
            let key = fold(name);
            new.removed_channels.contains(&key)
                || new.archived_channels.iter().any(|r| r.name == key)
        };
        if self.config.channels.iter().any(|old| {
            !closing(&old.name)
                && !new
                    .channels
                    .iter()
                    .any(|candidate| candidate.name == old.name)
        }) {
            return control_failure(
                "RESTART_REQUIRED",
                "reload cannot rename or close an applied channel without explicit intent",
            );
        }
        let applied = self.config.membership_generation.unwrap_or(0);
        let generation = new.membership_generation.unwrap_or(0);
        if generation < applied {
            return control_failure(
                "GENERATION_STALE",
                &format!("generation {generation} is older than applied {applied}"),
            );
        }
        if generation == applied {
            if self.digest.as_deref() != Some(digest.as_str()) {
                return control_failure(
                    "GENERATION_CONFLICT",
                    &format!("generation {generation} is applied with different content"),
                );
            }
            return self.reloaded(Vec::new(), Vec::new(), 0, Vec::new());
        }
        let additions = new
            .channels
            .iter()
            .filter(|channel| !self.channels.contains_key(&fold(&channel.name)))
            .cloned()
            .collect::<Vec<_>>();
        for (key, access) in &self.access {
            let checked = self.store.channel_status(key).and_then(|stored| {
                FatalAccessState::check_identity(key, &access.incarnation, stored.as_ref())
            });
            if let Err(error) = &checked {
                if error.is::<FatalAccessState>() {
                    self.fatal_error = Some(anyhow::anyhow!("{error:#}"));
                }
                return control_failure(
                    "STORAGE_ERROR",
                    &format!("channel changes were not applied: {error:#}"),
                );
            }
        }
        // Purges and additions, with every stored-state load an addition
        // needs, commit together or not at all.
        let prepared =
            self.store
                .change_channels(&new, &additions, ban::MAX_BANS, |channel, row, bans| {
                    Ok((fold(&channel.name), Channel::new(channel, row, bans)?))
                });
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if error.is::<FatalAccessState>() {
                    self.fatal_error = Some(anyhow::anyhow!("{error:#}"));
                }
                return control_failure(
                    "STORAGE_ERROR",
                    &format!("channel changes were not applied: {error:#}"),
                );
            }
        };
        let old = self.config.clone();
        let mut next = (*old).clone();
        next.accounts = new.accounts;
        next.channels = new.channels;
        next.removed_channels = new.removed_channels;
        next.archived_channels = new.archived_channels;
        next.restore_channels = new.restore_channels;
        next.purge_archived_channels = new.purge_archived_channels;
        next.membership_generation = new.membership_generation;
        let next = Arc::new(next);
        // All fallible store work is committed. Actor state and shared
        // ACL/proof become visible together before the next queued event is
        // processed, so queued JOIN, send, history, topic, staging, upload and
        // download requests for a deleted channel are refused.
        let removed = next
            .removed_channels
            .iter()
            .map(|name| (name, "Channel deleted"))
            .chain(
                next.archived_channels
                    .iter()
                    .map(|entry| (&entry.name, "Channel archived")),
            )
            .filter_map(|(key, reason)| self.channels.remove(key).map(|channel| (channel, reason)))
            .collect::<Vec<_>>();
        self.channels.extend(prepared.added);
        let previous_access = std::mem::replace(&mut self.access, prepared.access);
        let previous_credentials =
            std::mem::replace(&mut self.credentials, account_credentials(&next));
        self.config = next.clone();
        self.system_rates.retain_accounts(&next);
        *self
            .shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = next.clone();
        self.digest = Some(digest);
        // Every joined session of a closed channel learns of it by KICK.
        let mut deletions = Vec::with_capacity(removed.len());
        for (channel, reason) in removed {
            let mut remaining = channel.members.keys().copied().collect::<Vec<_>>();
            while let Some(&id) = remaining.first() {
                let mut kick =
                    Message::new("KICK", [&channel.name, &self.clients[&id].nick, reason]);
                kick.prefix = Some(self.config.server_name.clone());
                self.broadcast(remaining.clone(), kick);
                remaining.remove(0);
            }
            if reason == "Channel deleted" {
                deletions.push(channel.name);
            }
        }
        // A removed account or a changed token hash ends every session of it.
        let revoked = self
            .clients
            .iter()
            .filter_map(|(id, c)| {
                let account = c.account.as_deref()?;
                let kept = self.credentials.get(account).is_some_and(|credential| {
                    previous_credentials.get(account) == Some(credential)
                });
                (!kept).then(|| (*id, account.to_owned()))
            })
            .collect::<Vec<_>>();
        let mut disconnected = BTreeSet::new();
        for (id, account) in revoked {
            self.close(id, "Membership revoked");
            disconnected.insert(account);
        }
        // Channel membership and configured operator roles follow the new ACL.
        let mut kicked = Vec::new();
        let mut kicks = 0usize;
        for channel in &next.channels {
            let key = fold(&channel.name);
            let members = self.channels[&key]
                .members
                .iter()
                .map(|(id, role)| {
                    (
                        *id,
                        *role,
                        self.clients[id].account.clone().unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>();
            for (id, role, account) in members {
                if !self.may_read(&account, &key) {
                    self.evict_channel_member(&key, id);
                    if kicked.len() < MAX_KICK_DETAILS {
                        kicked
                            .push(serde_json::json!({"channel": channel.name, "account": account}));
                    }
                    kicks += 1;
                    continue;
                }
                if role.op && !channel.operators.contains(&account) {
                    let live = self.channels.get_mut(&key).unwrap();
                    live.members.get_mut(&id).unwrap().op = false;
                    let peers = live.members.keys().copied().collect::<Vec<_>>();
                    let mut mode =
                        Message::new("MODE", [&live.name, "-o", &self.clients[&id].nick]);
                    mode.prefix = Some(self.config.server_name.clone());
                    self.broadcast(peers, mode);
                }
            }
        }
        self.abort_access_batches(|state, client, key| {
            previous_access.get(key).is_some_and(|old| {
                !state.access.contains_key(key)
                    || client.account.as_deref().is_some_and(|account| {
                        old.permits(account) && !state.may_read(account, key)
                    })
            })
        });
        self.reloaded(disconnected.into_iter().collect(), kicked, kicks, deletions)
    }

    fn evict_channel_member(&mut self, key: &str, id: u64) {
        let channel = self.channels.get_mut(key).unwrap();
        let mut kick = Message::new(
            "KICK",
            [&channel.name, &self.clients[&id].nick, "Membership revoked"],
        );
        kick.prefix = Some(self.config.server_name.clone());
        let peers = channel.members.keys().copied().collect::<Vec<_>>();
        channel.members.remove(&id);
        self.broadcast(peers, kick);
    }

    fn abort_access_batches(&mut self, affected: impl Fn(&Self, &Client, &str) -> bool) {
        let sessions = self
            .clients
            .iter()
            .filter_map(|(&id, client)| {
                let batch = client.batch.as_ref()?;
                affected(self, client, &fold(&batch.target)).then_some(id)
            })
            .collect::<Vec<_>>();
        for id in sessions {
            self.abort_batch(id, &["MULTILINE_INVALID"], "Channel access changed");
        }
    }

    /// Applied state is always exact. `disconnected` is bounded by the
    /// connection limit; `kicked` details stop at `MAX_KICK_DETAILS`, with the
    /// exact `kicked_count` and `kicked_truncated` reporting the rest.
    /// `deleted` names the applied channels this reload purged (at most 128).
    fn reloaded(
        &self,
        disconnected: Vec<String>,
        kicked: Vec<serde_json::Value>,
        kicks: usize,
        deleted: Vec<String>,
    ) -> serde_json::Value {
        serde_json::json!({"ok": true, "result": {
            "applied_generation": self.config.membership_generation,
            "config_sha256": self.digest,
            "incarnation": self.incarnation,
            "disconnected": disconnected,
            "kicked_truncated": kicks > kicked.len(),
            "kicked": kicked,
            "kicked_count": kicks,
            "deleted": deleted,
        }})
    }

    /// Remove a session immediately, delivering `ERROR :reason` before the
    /// connection closes. Later input from that connection is ignored.
    fn close(&mut self, id: u64, reason: &str) {
        if !self.clients.contains_key(&id) {
            return;
        }
        let mut quit = Message::new("QUIT", [reason]);
        quit.prefix = Some(self.prefix(id));
        let peers = self
            .peers(id)
            .into_iter()
            .filter(|peer| *peer != id)
            .collect::<Vec<_>>();
        self.broadcast(peers, quit);
        for c in self.channels.values_mut() {
            c.members.remove(&id);
        }
        self.send(id, Message::new("ERROR", [reason]));
        if let Some(c) = self.clients.remove(&id) {
            if c.out.try_send(String::new()).is_err() {
                let _ = c.kill.send(true);
            }
            self.record_last_departure(&c, false);
        }
    }

    pub(super) fn take_fatal_error(&mut self) -> Option<anyhow::Error> {
        self.fatal_error.take()
    }

    fn stop_on_fatal_state<T>(&mut self, result: &Result<T>) -> bool {
        if let Err(error) = result
            && (error.is::<FatalAccessState>() || error.is::<crate::store::FatalUploadState>())
        {
            self.fatal_error = Some(anyhow::anyhow!("{error:#}"));
            return true;
        }
        false
    }

    pub fn shutdown(&mut self) {
        let accounts: BTreeSet<_> = self
            .clients
            .values()
            .filter(|c| c.registered)
            .filter_map(|c| c.account.clone())
            .collect();
        let time = chrono::Utc::now();
        for c in self.clients.values() {
            let _ = c.kill.send(true);
        }
        if !accounts.is_empty() {
            self.finalize_departures(
                accounts.iter().map(String::as_str),
                time,
                self.store.latest_message_seq,
            );
        }
    }

    pub fn handle(&mut self, event: Event) {
        let tick = matches!(event, Event::Tick);
        match event {
            Event::Connect {
                id,
                out,
                queued,
                kill,
            } => {
                self.clients.insert(
                    id,
                    Client {
                        nick: String::new(),
                        user: false,
                        account: None,
                        registered: false,
                        away: None,
                        listener: false,
                        negotiating: false,
                        cap302: false,
                        caps: BTreeSet::new(),
                        sasl: None,
                        failures: 0,
                        out,
                        queued,
                        kill,
                        batch: None,
                        discarded: VecDeque::new(),
                        created: Instant::now(),
                        active: Instant::now(),
                        active_departure: (chrono::Utc::now(), self.store.latest_message_seq),
                        checkpoint_departure: None,
                    },
                );
            }
            Event::Disconnect {
                id,
                write_timed_out,
            } => self.disconnect(
                id,
                if write_timed_out {
                    "Socket write timed out"
                } else {
                    "Connection closed"
                },
                write_timed_out,
            ),
            Event::Message(id, message) if self.clients.contains_key(&id) => {
                self.input(id, message, chrono::Utc::now());
                if self.fatal_error.is_some() {
                    return;
                }
            }
            Event::Tick => {
                let expired: Vec<_> = self
                    .clients
                    .iter()
                    .filter(|(_, c)| {
                        (!c.registered && c.created.elapsed() > Duration::from_secs(30))
                            || c.active.elapsed() > Duration::from_secs(120)
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in expired {
                    self.disconnect(id, "Connection timed out", true);
                }
                let late: Vec<_> = self
                    .clients
                    .iter()
                    .filter(|(_, c)| {
                        c.batch
                            .as_ref()
                            .is_some_and(|b| b.active.elapsed() > BATCH_TIMEOUT)
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in late {
                    self.timeout_batch(id);
                }
                let idle: Vec<_> = self
                    .clients
                    .iter()
                    .filter(|(_, c)| c.active.elapsed() > Duration::from_secs(60))
                    .map(|(id, _)| *id)
                    .collect();
                for id in idle {
                    self.reply(id, "PING", &[&self.config.server_name.clone()]);
                }
                match self.store.prune() {
                    Ok(changed) => self.invalidate_pins(changed),
                    Err(_) => eprintln!("aircd: retention maintenance failed"),
                }
            }
            Event::AdmitUpload {
                scope,
                credential,
                key,
                reply,
            } => {
                let result = self.admit_put(&scope, &credential, &key);
                if self.stop_on_fatal_state(&result) {
                    return;
                }
                let _ = reply.send(result);
            }
            Event::Upload {
                scope,
                credential,
                action,
                reply,
            } => {
                let result = self.handle_upload(scope, &credential, action);
                if self.stop_on_fatal_state(&result) {
                    return;
                }
                if let Err(error) = self.store.restore_upload_autocommit() {
                    self.fatal_error = Some(error.context("restore upload database state"));
                    // Dropping the reply breaks an in-flight PUT before headers.
                    return;
                }
                let _ = reply.send(result);
            }
            Event::Download {
                account,
                credential,
                id,
                reply,
            } => {
                let result = if self.has_credential(&account, &credential) {
                    self.store
                        .artifact(&id)
                        .map(|a| a.filter(|a| self.may_read(&account, &a.channel)))
                } else {
                    Ok(None)
                };
                let _ = reply.send(result);
            }
            Event::Control { op, reply } => {
                let result = self.control(op);
                if self.fatal_error.is_none() {
                    let _ = reply.send(result);
                }
            }
            _ => {}
        }
        // A QUIT can itself fill another client's output queue.
        loop {
            let dead: Vec<_> = self
                .clients
                .iter()
                .filter(|(_, c)| *c.kill.borrow())
                .map(|(id, _)| *id)
                .collect();
            if dead.is_empty() {
                break;
            }
            for id in dead {
                self.disconnect(id, "Output queue exceeded", true);
            }
        }
        if tick {
            self.checkpoint(Instant::now());
        }
    }

    fn input(&mut self, id: u64, message: Message, time: chrono::DateTime<chrono::Utc>) {
        let client = self.clients.get_mut(&id).unwrap();
        let seq = self.store.latest_message_seq;
        client.active = Instant::now();
        client.active_departure = (time, seq);
        if client.registered
            && client
                .checkpoint_departure
                .is_none_or(|(_, last)| last != seq)
        {
            client.checkpoint_departure = Some(client.active_departure);
        }
        let read_id = self
            .requested_read_id(id, &message)
            .filter(|value| valid_read_id(value))
            .map(str::to_owned);
        let control_id = self
            .requested_invite_control_id(id, &message)
            .filter(|value| valid_control_id(value))
            .map(str::to_owned);
        if self.command(id, message).is_err() && self.fatal_error.is_none() {
            let params = &["Request could not be completed"];
            if control_id.is_some() {
                self.control_numeric(id, "400", params, control_id.as_deref());
            } else {
                self.read_numeric(id, "400", params, read_id.as_deref());
            }
        }
    }

    fn send(&mut self, id: u64, message: Message) {
        self.send_frames(id, vec![message]);
    }

    /// Queue frames contiguously, filtered for the recipient. A recipient whose
    /// unwritten bytes or queued groups exceed their limits is disconnected.
    fn send_frames(&mut self, id: u64, frames: Vec<Message>) {
        let Some(c) = self.clients.get(&id) else {
            return;
        };
        let mut lines = String::new();
        for mut message in frames {
            message.tags.retain(|key, _| match key.as_str() {
                "time" => c.caps.contains("server-time"),
                "account" => c.caps.contains("account-tag"),
                "batch" => c.caps.contains("batch"),
                READ_ID_REPLY => c.caps.contains(READ_ID_CAP),
                CONTROL_ID_REPLY | INVITED_BY_TAG => invites_enabled(&c.caps),
                INVITE_ACCOUNT_TAG => c.caps.contains("message-tags"),
                CATCH_UP_BEFORE => c.caps.contains(CATCH_UP) && c.caps.contains("batch"),
                CONCAT => c.caps.contains(MULTILINE),
                system_protocol::CHANNELS => system_protocol::channels_enabled(&c.caps),
                pin_protocol::HISTORY_TAG | pin_protocol::SERVER_REQUEST => {
                    pin_protocol::enabled(&c.caps)
                }
                key if key.starts_with('+') => {
                    invites::relayable_client_tag(key) && c.caps.contains("message-tags")
                }
                _ => c.caps.contains("message-tags"),
            });
            match message.encode() {
                Ok(line) => lines.push_str(&line),
                Err(_) => {
                    let _ = c.kill.send(true);
                    return;
                }
            }
        }
        self.queue_lines(id, lines);
    }

    fn queue_lines(&mut self, id: u64, lines: String) {
        let Some(c) = self.clients.get(&id) else {
            return;
        };
        let size = lines.len();
        let queued = c.queued.fetch_add(size, Ordering::Relaxed) + size;
        if queued > self.config.limits.outbound_bytes || c.out.try_send(lines).is_err() {
            let _ = c.kill.send(true);
        }
    }

    fn multiline(&self, id: u64) -> bool {
        self.clients
            .get(&id)
            .is_some_and(|c| c.caps.contains(MULTILINE) && c.caps.contains("batch"))
    }

    fn reply(&mut self, id: u64, command: &str, params: &[&str]) {
        self.read_reply(id, command, params, None);
    }

    fn read_reply(&mut self, id: u64, command: &str, params: &[&str], read_id: Option<&str>) {
        let mut message = Message::new(command, params.iter().copied());
        message.prefix = Some(self.config.server_name.clone());
        attach_read_id(&mut message, read_id);
        self.send(id, message);
    }

    fn numeric(&mut self, id: u64, code: &str, params: &[&str]) {
        self.read_numeric(id, code, params, None);
    }

    fn read_numeric(&mut self, id: u64, code: &str, params: &[&str], read_id: Option<&str>) {
        let mut message = self.numeric_message(id, code, params);
        attach_read_id(&mut message, read_id);
        self.send(id, message);
    }

    fn numeric_message(&self, id: u64, code: &str, params: &[&str]) -> Message {
        let nick = self
            .clients
            .get(&id)
            .map(|c| c.nick.as_str())
            .filter(|n| !n.is_empty())
            .unwrap_or("*");
        let mut message = Message::new(code, std::iter::once(nick).chain(params.iter().copied()));
        message.prefix = Some(self.config.server_name.clone());
        message
    }

    fn fail(&mut self, id: u64, command: &str, code: &str, target: &str, reason: &str) {
        self.reply(id, "FAIL", &[command, code, target, reason]);
    }
    fn prefix(&self, id: u64) -> String {
        let c = &self.clients[&id];
        format!(
            "{}!{}@airc",
            c.nick,
            c.account.as_deref().unwrap_or("unknown")
        )
    }
    fn peers(&self, id: u64) -> BTreeSet<u64> {
        self.channels
            .values()
            .filter(|c| c.members.contains_key(&id))
            .flat_map(|c| c.members.keys().copied())
            .collect()
    }
    fn broadcast(&mut self, ids: impl IntoIterator<Item = u64>, message: Message) {
        for id in ids {
            self.send(id, message.clone());
        }
    }

    fn disconnect(&mut self, id: u64, reason: &str, silent: bool) {
        if !self.clients.contains_key(&id) {
            return;
        }
        let mut m = Message::new("QUIT", [reason]);
        m.prefix = Some(self.prefix(id));
        let peers = self
            .peers(id)
            .into_iter()
            .filter(|peer| *peer != id)
            .collect::<Vec<_>>();
        self.broadcast(peers, m);
        for c in self.channels.values_mut() {
            c.members.remove(&id);
        }
        if let Some(c) = self.clients.remove(&id) {
            let _ = c.kill.send(true);
            self.record_last_departure(&c, silent);
        }
    }

    fn requested_read_id<'a>(&self, id: u64, message: &'a Message) -> Option<&'a str> {
        let correlated = match message.command.as_str() {
            "JOIN" | "NAMES" => true,
            "TOPIC" => message.params.len() <= 1,
            "CHATHISTORY" => message.params.first().is_none_or(|sub| sub != "TARGETS"),
            _ => false,
        };
        (correlated && self.clients[&id].caps.contains(READ_ID_CAP))
            .then(|| message.tags.get(READ_ID_REQUEST).map(String::as_str))
            .flatten()
    }

    fn command(&mut self, id: u64, m: Message) -> Result<()> {
        if m.command == "BATCH" || (m.command != "SYSTEM" && m.tags.contains_key("batch")) {
            if !self.clients[&id].registered {
                self.numeric(id, "451", &["Register first"]);
                return Ok(());
            }
            return self.client_batch(id, m);
        }
        // Client batches must be contiguous; keepalives may still interleave.
        if self.clients[&id].batch.is_some() && !matches!(m.command.as_str(), "PING" | "PONG") {
            self.abort_batch(
                id,
                &["MULTILINE_INVALID"],
                "Batch interrupted by another command",
            );
        }
        let p = &m.params;
        let control_id = self.requested_invite_control_id(id, &m);
        if !self.validate_invite_control(id, &m, control_id) {
            return Ok(());
        }
        let read_id = self.requested_read_id(id, &m);
        if read_id.is_some_and(|value| {
            !valid_read_id(value)
                || (matches!(m.command.as_str(), "JOIN" | "NAMES")
                    && !matches!(p.as_slice(), [name] if !name.contains(',')))
        }) {
            self.fail(
                id,
                &m.command,
                "INVALID_PARAMS",
                "*",
                "Invalid read request",
            );
            return Ok(());
        }
        let required = match m.command.as_str() {
            "NICK" | "REGAIN" | "PASS" | "AUTHENTICATE" | "JOIN" | "PART" | "PING" | "NAMES"
            | "WHO" | "WHOIS" | "USERHOST" | "MODE" | "TOPIC" | "TAGMSG" | "KICK" => 1,
            "PRIVMSG" | "NOTICE" => 2,
            "USER" => 4,
            _ => 0,
        };
        if p.len() < required {
            if m.command != "NOTICE" {
                let params = &[m.command.as_str(), "Not enough parameters"];
                if control_id.is_some() {
                    self.control_numeric(id, "461", params, control_id);
                } else {
                    self.read_numeric(id, "461", params, read_id);
                }
            }
            return Ok(());
        }
        match m.command.as_str() {
            "CAP" => return self.cap(id, p),
            "PING" => {
                self.reply(id, "PONG", &[&self.config.server_name.clone(), &p[0]]);
                return Ok(());
            }
            "PONG" => return Ok(()),
            "QUIT" => {
                self.disconnect(id, "Client quit", false);
                return Ok(());
            }
            "PASS" | "USER" | "AUTHENTICATE" if self.clients[&id].registered => {
                self.numeric(id, "462", &["Already registered"]);
                return Ok(());
            }
            "PASS" => {
                if let Some((name, token)) = p[0].split_once(':') {
                    let account = self.config.authenticate(name, token);
                    if account.is_some() {
                        self.clients.get_mut(&id).unwrap().account = account;
                    } else {
                        self.auth_failed(id);
                    }
                } else {
                    self.auth_failed(id);
                }
            }
            "AUTHENTICATE" => return self.sasl(id, &p[0]),
            "NICK" | "REGAIN" => {
                if !self.nick(id, &p[0], m.command == "REGAIN") {
                    return Ok(());
                }
            }
            "USER" => {
                self.clients.get_mut(&id).unwrap().user = true;
            }
            "LISTENER" => self.listener(id, p),
            _ if !self.clients[&id].registered => {
                self.read_numeric(id, "451", &["Register first"], read_id);
                return Ok(());
            }
            "JOIN" => {
                for name in p[0].split(',').take(128) {
                    self.join(id, name, read_id)?;
                }
            }
            "PART" => {
                for name in p[0].split(',').take(128) {
                    self.part(id, name, control_id)?;
                }
            }
            "PRIVMSG" | "NOTICE" | "TAGMSG" => self.chat(id, m)?,
            "NAMES" => self.names(id, &p[0], read_id),
            "MODE" => self.mode(id, p)?,
            "TOPIC" => self.topic(id, p, read_id)?,
            "KICK" => self.kick(id, p, control_id)?,
            "INVITE" => self.invite(id, p, control_id)?,
            "CHATHISTORY" => self.history(id, p, read_id)?,
            "CATCHUP" => self.catchup(id, p),
            "PINS" => self.pins(id, &m),
            "SYSTEM" => self.system_publish(id, &m),
            "WHO" => self.who(id, &p[0]),
            "WHOIS" => self.whois(id, &p[0]),
            "USERHOST" => self.userhost(id, p),
            "LIST" => {
                let account = self.clients[&id].account.clone().unwrap();
                let list = self
                    .channels
                    .values()
                    .filter(|c| self.may_read(&account, &c.name))
                    .map(|c| (c.name.clone(), c.members.len().to_string(), c.topic.clone()))
                    .collect::<Vec<_>>();
                self.numeric(id, "321", &["Channel", "Users Name"]);
                for (name, count, topic) in list {
                    self.numeric(id, "322", &[&name, &count, &topic]);
                }
                self.numeric(id, "323", &["End of LIST"]);
            }
            "MOTD" => self.numeric(id, "422", &["No MOTD"]),
            "AWAY" => self.away(id, p.first().map(String::as_str)),
            _ => self.numeric(id, "421", &[&m.command, "Unknown command"]),
        }
        self.register(id);
        Ok(())
    }

    /// NICK, or with `regain` the registration-only REGAIN. A nickname another
    /// connection holds is refused with 433, except that a connection which
    /// negotiated NICK_REGAIN and authenticated before registering is told
    /// when that holder is its own account: FAIL NICK_HELD for NICK, while
    /// REGAIN closes the holder ("Session taken over") and takes the name.
    /// The decision compares authenticated accounts, never nickname text.
    /// Returns false when the nickname was refused.
    fn nick(&mut self, id: u64, nick: &str, regain: bool) -> bool {
        let command = if regain { "REGAIN" } else { "NICK" };
        let c = &self.clients[&id];
        if regain && (!c.caps.contains(NICK_REGAIN) || c.registered || c.account.is_none()) {
            let reason = "REGAIN needs nick-regain and SASL before registration";
            self.fail(id, command, "INVALID_STATE", nick, reason);
            return false;
        }
        if !valid_nick(nick) {
            self.numeric(id, "432", &["*", "Erroneous nickname"]);
            return false;
        }
        let holder = self
            .clients
            .iter()
            .find(|(other, c)| **other != id && fold(&c.nick) == fold(nick))
            .map(|(other, c)| (*other, c.account.clone()));
        if let Some((other, account)) = holder {
            let c = &self.clients[&id];
            let own = !c.registered
                && c.caps.contains(NICK_REGAIN)
                && c.account.is_some()
                && account == c.account;
            if !own {
                self.numeric(id, "433", &[nick, "Nickname in use"]);
                return false;
            }
            if !regain {
                let reason = "Nickname is held by another session of this account";
                self.fail(id, command, "NICK_HELD", nick, reason);
                return false;
            }
            self.close(other, "Session taken over");
        }
        if self.clients[&id].registered {
            let mut change = Message::new("NICK", [nick]);
            change.prefix = Some(self.prefix(id));
            let mut peers = self.peers(id);
            peers.insert(id);
            self.broadcast(peers, change);
        }
        self.clients.get_mut(&id).unwrap().nick = nick.to_owned();
        true
    }

    fn register(&mut self, id: u64) {
        let Some(c) = self.clients.get(&id) else {
            return;
        };
        if c.registered || c.negotiating || c.nick.is_empty() || !c.user {
            return;
        }
        if c.account.is_none() {
            self.numeric(
                id,
                "464",
                &["Authentication required: use SASL PLAIN or PASS account:token"],
            );
            return;
        }
        let c = self.clients.get_mut(&id).unwrap();
        c.registered = true;
        c.checkpoint_departure = Some(c.active_departure);
        self.numeric(id, "001", &["Welcome to AIRC"]);
        self.numeric(id, "002", &["Your host is AIRC"]);
        self.numeric(
            id,
            "003",
            &["This server was created for shared conversations"],
        );
        self.numeric(
            id,
            "004",
            &[
                &self.config.server_name.clone(),
                env!("CARGO_PKG_VERSION"),
                "+",
                "bIimnotv",
            ],
        );
        self.numeric(
            id,
            "005",
            &[
                "CHANTYPES=#",
                "CASEMAPPING=rfc1459",
                "PREFIX=(ov)@+",
                "CHANMODES=bI,,,imnt",
                "INVEX=I",
                &format!("MAXLIST=b:{}", ban::MAX_BANS),
                "NICKLEN=24",
                &format!("AWAYLEN={AWAY_LEN}"),
                "CHANNELLEN=48",
                "UTF8ONLY",
                &format!("CHATHISTORY={}", self.config.limits.history_page),
                "MSGREFTYPES=msgid,timestamp",
                "are supported",
            ],
        );
        self.numeric(id, "422", &["No MOTD"]);
    }

    fn cap(&mut self, id: u64, p: &[String]) -> Result<()> {
        let sub = p.first().map(String::as_str).unwrap_or("");
        let nick = if self.clients[&id].nick.is_empty() {
            "*".into()
        } else {
            self.clients[&id].nick.clone()
        };
        match sub {
            "LS" => {
                let c = self.clients.get_mut(&id).unwrap();
                if !c.registered {
                    c.negotiating = true;
                }
                if p.get(1)
                    .and_then(|v| v.parse::<u32>().ok())
                    .is_some_and(|v| v >= 302)
                {
                    c.cap302 = true;
                    c.caps.insert("cap-notify".into());
                }
                let multiline = format!(
                    "{MULTILINE}=max-bytes={},max-lines={}",
                    self.config.limits.multiline_bytes, self.config.limits.multiline_lines
                );
                let caps = CAPS
                    .iter()
                    .map(|cap| match *cap {
                        "sasl" if c.cap302 => "sasl=PLAIN",
                        MULTILINE if c.cap302 => multiline.as_str(),
                        cap => cap,
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                self.reply(id, "CAP", &[&nick, "LS", &caps]);
            }
            "LIST" => {
                let caps = self.clients[&id]
                    .caps
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(" ");
                self.reply(id, "CAP", &[&nick, "LIST", &caps]);
            }
            "REQ" if p.len() == 2 => {
                let c = self.clients.get_mut(&id).unwrap();
                if !c.registered {
                    c.negotiating = true;
                }
                let requested = p[1].split_whitespace().collect::<Vec<_>>();
                if requested.iter().any(|cap| {
                    !CAPS.contains(&cap.strip_prefix('-').unwrap_or(cap))
                        || (*cap == "-cap-notify" && c.cap302)
                }) {
                    self.reply(id, "CAP", &[&nick, "NAK", &p[1]]);
                } else {
                    let mut caps = c.caps.clone();
                    for cap in requested {
                        if let Some(cap) = cap.strip_prefix('-') {
                            caps.remove(cap);
                        } else {
                            caps.insert(cap.into());
                        }
                    }
                    if (caps.contains(READ_ID_CAP)
                        && !READ_ID_DEPENDENCIES
                            .iter()
                            .all(|dependency| caps.contains(*dependency)))
                        || (caps.contains(INVITES_CAP) && !invites_enabled(&caps))
                        || (caps.contains(pin_protocol::CAP) && !pin_protocol::enabled(&caps))
                        || (caps.contains(pin_protocol::READ_CAP)
                            && !pin_protocol::read_enabled(&caps))
                        || (caps.contains(system_protocol::CAP) && !system_protocol::enabled(&caps))
                        || (caps.contains(system_protocol::CHANNELS)
                            && !system_protocol::channels_enabled(&caps))
                    {
                        self.reply(id, "CAP", &[&nick, "NAK", &p[1]]);
                    } else {
                        c.caps = caps;
                        self.reply(id, "CAP", &[&nick, "ACK", &p[1]]);
                    }
                }
            }
            "END" => {
                self.clients.get_mut(&id).unwrap().negotiating = false;
                self.register(id);
            }
            _ => self.numeric(id, "410", &[sub, "Invalid CAP command"]),
        }
        Ok(())
    }

    fn auth_failed(&mut self, id: u64) {
        self.numeric(id, "904", &["Authentication failed"]);
        let c = self.clients.get_mut(&id).unwrap();
        c.sasl = None;
        c.failures += 1;
        if c.failures >= 3 {
            let _ = c.kill.send(true);
        }
    }

    fn sasl(&mut self, id: u64, p: &str) -> Result<()> {
        if !self.clients[&id].caps.contains("sasl") {
            self.auth_failed(id);
            return Ok(());
        }
        if self.clients[&id].account.is_some() {
            self.numeric(id, "907", &["Already authenticated"]);
            return Ok(());
        }
        if p == "*" {
            self.clients.get_mut(&id).unwrap().sasl = None;
            self.numeric(id, "906", &["Authentication aborted"]);
            return Ok(());
        }
        if self.clients[&id].sasl.is_none() {
            if p != "PLAIN" {
                self.auth_failed(id);
                return Ok(());
            }
            self.clients.get_mut(&id).unwrap().sasl = Some(String::new());
            self.reply(id, "AUTHENTICATE", &["+"]);
            return Ok(());
        }
        let buffer = self.clients.get_mut(&id).unwrap().sasl.as_mut().unwrap();
        if p.len() > 400 || buffer.len() + p.len() > 1600 {
            self.auth_failed(id);
            return Ok(());
        }
        if p != "+" {
            buffer.push_str(p);
        }
        if p.len() == 400 {
            return Ok(());
        }
        let encoded = self.clients.get_mut(&id).unwrap().sasl.take().unwrap();
        let auth = STANDARD
            .decode(encoded)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .and_then(|s| {
                let p = s.split('\0').collect::<Vec<_>>();
                if p.len() != 3 || (!p[0].is_empty() && fold(p[0]) != fold(p[1])) {
                    None
                } else {
                    self.config.authenticate(p[1], p[2])
                }
            });
        if let Some(account) = auth {
            self.clients.get_mut(&id).unwrap().account = Some(account.clone());
            self.numeric(
                id,
                "900",
                &[&self.prefix(id), &account, "You are logged in"],
            );
            self.numeric(id, "903", &["SASL authentication successful"]);
            self.register(id);
        } else {
            self.auth_failed(id);
        }
        Ok(())
    }

    fn join(&mut self, id: u64, name: &str, read_id: Option<&str>) -> Result<()> {
        let key = fold(name);
        let account = self.clients[&id].account.clone().unwrap();
        if !self.may_read(&account, &key) {
            let (numeric, reason) = if self.access.contains_key(&key) {
                ("473", "Cannot join channel (+i)")
            } else {
                ("403", "No accessible channel")
            };
            self.read_numeric(id, numeric, &[name, reason], read_id);
            return Ok(());
        }
        let c = &self.channels[&key];
        if c.members.contains_key(&id) {
            return Ok(());
        }
        self.clear_pending_invite(id, &key)?;
        if self.banned(id, &key) {
            self.read_numeric(id, "474", &[name, "Cannot join channel (+b)"], read_id);
            return Ok(());
        }
        let op = self.eligible_operator(&account, &key);
        let c = self.channels.get_mut(&key).unwrap();
        c.members.insert(id, Role { op, voice: false });
        let name = c.name.clone();
        let peers = c.members.keys().copied().collect::<Vec<_>>();
        let topic = c.topic.clone();
        let mut m = Message::new("JOIN", [&name]);
        m.prefix = Some(self.prefix(id));
        self.broadcast(peers.iter().copied().filter(|peer| *peer != id), m.clone());
        attach_read_id(&mut m, read_id);
        self.send(id, m);
        if self.clients[&id].away.is_some() {
            self.notify_away(id, peers.iter().copied(), false);
        }
        self.listener_snapshot(id, &peers);
        if op {
            let mut m = Message::new("MODE", [&name, "+o", &self.clients[&id].nick]);
            m.prefix = Some(self.config.server_name.clone());
            self.broadcast(peers, m);
        }
        if topic.is_empty() {
            self.read_numeric(id, "331", &[&name, "No topic"], read_id);
        } else {
            self.read_numeric(id, "332", &[&name, &topic], read_id);
        }
        self.names(id, &name, read_id);
        Ok(())
    }

    fn member(&mut self, id: u64, name: &str) -> bool {
        self.read_member(id, name, None)
    }

    fn read_member(&mut self, id: u64, name: &str, read_id: Option<&str>) -> bool {
        if self.joined(id, &fold(name)) {
            true
        } else {
            self.read_numeric(id, "442", &[name, "You are not on that channel"], read_id);
            false
        }
    }

    fn may_read(&self, account: &str, channel: &str) -> bool {
        self.credentials.contains_key(account)
            && self
                .access
                .get(&fold(channel))
                .is_some_and(|access| access.permits(account))
    }

    fn has_credential(&self, account: &str, credential: &str) -> bool {
        self.credentials
            .get(account)
            .is_some_and(|hash| hash == credential)
    }

    fn joined(&self, id: u64, key: &str) -> bool {
        self.channels
            .get(key)
            .is_some_and(|channel| channel.members.contains_key(&id))
            && self.clients[&id]
                .account
                .as_deref()
                .is_some_and(|account| self.may_read(account, key))
    }

    fn eligible_operator(&self, account: &str, key: &str) -> bool {
        self.config
            .channels
            .iter()
            .find(|channel| fold(&channel.name) == key)
            .is_some_and(|channel| channel.operators.iter().any(|entry| entry == account))
    }

    fn banned(&self, id: u64, channel: &str) -> bool {
        let prefix = self.prefix(id);
        self.channels[channel]
            .bans
            .keys()
            .any(|mask| ban::matches(mask, &prefix))
    }

    fn may_speak(&self, id: u64, channel: &str) -> bool {
        if !self.joined(id, channel) {
            return false;
        }
        let c = &self.channels[channel];
        c.members
            .get(&id)
            .is_some_and(|r| r.op || r.voice || (!c.moderated && !self.banned(id, channel)))
    }
    fn operator(&mut self, id: u64, name: &str) -> bool {
        self.require_operator(id, name, None)
    }

    fn require_operator(&mut self, id: u64, name: &str, control_id: Option<&str>) -> bool {
        let key = fold(name);
        if !self.joined(id, &key) {
            let name = if valid_channel(name) { name } else { "*" };
            self.control_numeric(
                id,
                "442",
                &[name, "You are not on that channel"],
                control_id,
            );
            return false;
        }
        if self.channels[&key].members[&id].op {
            true
        } else {
            self.control_numeric(id, "482", &[name, "Channel operator required"], control_id);
            false
        }
    }

    fn part(&mut self, id: u64, name: &str, control_id: Option<&str>) -> Result<()> {
        let key = fold(name);
        let joined = self.joined(id, &key);
        if joined || (invites_enabled(&self.clients[&id].caps) && self.access.contains_key(&key)) {
            self.clear_pending_invite(id, &key)?;
        }
        if !joined {
            let name = if valid_channel(name) { name } else { "*" };
            self.control_numeric(
                id,
                "442",
                &[name, "You are not on that channel"],
                control_id,
            );
            return Ok(());
        }
        let c = &self.channels[&key];
        let peers = c.members.keys().copied().collect::<Vec<_>>();
        let mut m = Message::new("PART", [&c.name]);
        m.prefix = Some(self.prefix(id));
        self.broadcast(peers, m);
        self.channels.get_mut(&key).unwrap().members.remove(&id);
        Ok(())
    }

    fn names(&mut self, id: u64, name: &str, read_id: Option<&str>) {
        if !self.read_member(id, name, read_id) {
            return;
        }
        let c = &self.channels[&fold(name)];
        let name = c.name.clone();
        let names = c
            .members
            .iter()
            .map(|(id, role)| {
                format!(
                    "{}{}",
                    if role.op {
                        "@"
                    } else if role.voice {
                        "+"
                    } else {
                        ""
                    },
                    self.clients[id].nick
                )
            })
            .collect::<Vec<_>>();
        for chunk in names.chunks(10) {
            self.read_numeric(id, "353", &["=", &name, &chunk.join(" ")], read_id);
        }
        self.read_numeric(id, "366", &[&name, "End of NAMES"], read_id);
    }

    fn chat(&mut self, id: u64, m: Message) -> Result<()> {
        let notice = m.command == "NOTICE";
        let expected = if m.command == "TAGMSG" { 1 } else { 2 };
        if m.params.len() != expected {
            if !notice {
                self.numeric(id, "461", &[&m.command, "Invalid parameter count"]);
            }
            return Ok(());
        }
        if m.command == "TAGMSG" && !self.clients[&id].caps.contains("message-tags") {
            return Ok(());
        }
        self.relay(id, m, None, false)
    }

    /// Check permission, persist and deliver one logical message. `lines` holds
    /// the (text, concat) composition of a multiline message.
    fn relay(
        &mut self,
        id: u64,
        mut m: Message,
        lines: Option<Vec<(String, bool)>>,
        batch: bool,
    ) -> Result<()> {
        let target = m.params[0].clone();
        let notice = m.command == "NOTICE";
        if target.contains(',') {
            self.deny(id, batch, notice, "407", &["*", "One target per message"]);
            return Ok(());
        }
        m.tags.retain(|k, _| {
            invites::relayable_client_tag(k) && self.clients[&id].caps.contains("message-tags")
        });
        // Only a channel PRIVMSG can publish staged attachments.
        let attach = m.tags.remove(attachments::CLIENT_TAG);
        if attach.is_some() && m.command == "PRIVMSG" && !target.starts_with('#') {
            self.refuse_attachments(id, batch, &target, "channel-only");
            return Ok(());
        }
        let attach = attach.filter(|_| m.command == "PRIVMSG");
        // Reserve space for authoritative tags; never let client metadata overflow a recipient.
        if m.tags
            .iter()
            .map(|(k, v)| k.len() + v.len() * 2 + 2)
            .sum::<usize>()
            > 2048
        {
            self.deny(id, batch, notice, "417", &["Tags too long"]);
            return Ok(());
        }
        m.prefix = Some(self.prefix(id));
        m.tags
            .insert("account".into(), self.clients[&id].account.clone().unwrap());
        m.tags.insert("time".into(), crate::store::now());
        let fits = match &lines {
            None => m.encode().is_ok(),
            Some(lines) => lines.iter().all(|(text, _)| {
                let mut line = Message::new(&m.command, [target.clone(), text.clone()]);
                line.prefix = m.prefix.clone();
                line.encode().is_ok()
            }),
        };
        if !fits {
            self.deny(
                id,
                batch,
                notice,
                "417",
                &["Message too long after relay prefix"],
            );
            return Ok(());
        }
        let mut peers;
        if target.starts_with('#') {
            let key = fold(&target);
            let Some(c) = self.channels.get(&key) else {
                self.deny(id, batch, notice, "403", &[&target, "No such channel"]);
                return Ok(());
            };
            if !self.may_speak(id, &key) {
                self.deny(
                    id,
                    batch,
                    notice,
                    "404",
                    &[&target, "Cannot send to channel"],
                );
                return Ok(());
            }
            m.params[0] = c.name.clone();
            peers = c.members.keys().copied().collect::<BTreeSet<_>>();
            if let Some(raw) = attach {
                if let Err(reason) = self.publish(id, &key, &mut m, &raw) {
                    self.refuse_attachments(id, batch, &target, &reason);
                    return Ok(());
                }
            } else if m.command != "TAGMSG" {
                let pruned = self.store.append(&key, &mut m, None)?;
                self.invalidate_pins(pruned);
            }
        } else {
            if !self.config.allow_private_messages {
                self.deny(
                    id,
                    batch,
                    notice,
                    "404",
                    &[&target, "Private messages are disabled"],
                );
                return Ok(());
            }
            let Some(target_id) = self
                .clients
                .iter()
                .find(|(_, c)| c.registered && fold(&c.nick) == fold(&target))
                .map(|(id, _)| *id)
            else {
                self.deny(id, batch, notice, "401", &[&target, "No such nick"]);
                return Ok(());
            };
            if m.command == "PRIVMSG"
                && let Some(reason) = self.clients[&target_id].away.clone()
            {
                self.numeric(
                    id,
                    "301",
                    &[&self.clients[&target_id].nick.clone(), &reason],
                );
            }
            peers = BTreeSet::from([target_id]);
        }
        if self.clients[&id].caps.contains("echo-message") {
            peers.insert(id);
        } else {
            peers.remove(&id);
        }
        if m.command == "TAGMSG" {
            peers.retain(|id| self.clients[id].caps.contains("message-tags"));
        }
        for peer in peers {
            let multiline = self.multiline(peer);
            let frames = self.chat_frames(&m, lines.as_deref(), multiline, None);
            self.send_frames(peer, frames);
        }
        Ok(())
    }

    /// Verify a send's staged attachments and publish the message with them
    /// in one store transaction. The error is the refusal reason; any refusal
    /// stores nothing. A consumed ID names its message only to its owner.
    fn publish(&mut self, id: u64, key: &str, m: &mut Message, raw: &str) -> Result<(), String> {
        let account = self.clients[&id].account.clone().unwrap();
        let keep = self.config.artifacts.as_ref().map(|a| a.per_channel);
        let refs = attachments::parse_refs(raw)
            .filter(|refs| attachments::valid_positions(&m.params[1], refs))
            .ok_or("invalid")?;
        if keep.is_none() || !self.may_read(&account, key) {
            return Err("unavailable".into());
        }
        let _ = self.store.sweep_staged(attachments::SWEEP_LIMIT);
        let mut items = Vec::with_capacity(refs.len());
        for (k, r) in (1..).zip(&refs) {
            let staged = self.store.staged(&r.id).map_err(|_| "store")?;
            match staged {
                Some(s) if s.account == account && s.channel == key => {
                    items.push(Published {
                        id: r.id.clone(),
                        bytes: s.bytes,
                        sha256: s.sha256,
                        at: r.at,
                        name: s.filename,
                    });
                }
                Some(_) => return Err(format!("unknown k={k}")),
                None => {
                    let published = self.store.published(&r.id).map_err(|_| "store")?;
                    let owned = published
                        .filter(|p| {
                            p.account.as_deref() == Some(account.as_str()) && p.channel == key
                        })
                        .and_then(|p| p.msgid);
                    return Err(match owned {
                        Some(msgid) => format!("consumed k={k} msgid={msgid}"),
                        None => format!("unknown k={k}"),
                    });
                }
            }
        }
        m.tags.insert(
            attachments::RESERVED_TAG.into(),
            attachments::encode_published(&items),
        );
        // Measure the tag section every relay and replay carries, with the
        // message ID the store adds and room for a batch reference. The text
        // is left out: a multiline body is relayed in separate lines.
        let mut probe = Message::new(&m.command, [m.params[0].as_str(), "x"]);
        probe.tags = m.tags.clone();
        probe
            .tags
            .insert("msgid".into(), uuid::Uuid::nil().to_string());
        let fits = probe.encode().is_ok_and(|line| {
            line.split_once(' ')
                .is_some_and(|(tags, _)| tags.len() + TAG_HEADROOM <= MAX_TAGS)
        });
        if !fits {
            m.tags.remove(attachments::RESERVED_TAG);
            return Err("too-long".into());
        }
        let ids: Vec<String> = items.into_iter().map(|p| p.id).collect();
        match self.store.publish(key, m, &ids, keep.unwrap_or(0)) {
            Ok(pruned) => self.invalidate_pins(pruned),
            Err(_) => {
                m.tags.remove(attachments::RESERVED_TAG);
                return Err("store".into());
            }
        }
        Ok(())
    }

    /// A definite attachment refusal the JSONL client maps to `rejected`.
    fn refuse_attachments(&mut self, id: u64, batch: bool, target: &str, reason: &str) {
        let reason = format!("attachments: {reason}");
        if batch {
            self.fail_batch(id, &["ATTACHMENTS"], &reason);
        } else {
            self.fail(id, "PRIVMSG", "ATTACHMENTS", target, &reason);
        }
    }

    /// Reject one message. A rejected multiline batch always reports
    /// `FAIL BATCH`, even for NOTICE, so its sender gets a definite outcome.
    fn deny(&mut self, id: u64, batch: bool, notice: bool, code: &str, params: &[&str]) {
        if batch {
            let reason = params.last().copied().unwrap_or("Message rejected");
            self.fail_batch(id, &["MULTILINE_INVALID"], reason);
        } else if !notice {
            self.numeric(id, code, params);
        }
    }

    /// Frames for one logical message. Multiline-capable recipients receive a
    /// draft/multiline batch; others receive its non-blank lines, with the
    /// message ID and client tags only on the first line.
    fn chat_frames(
        &mut self,
        m: &Message,
        lines: Option<&[(String, bool)]>,
        multiline: bool,
        parent: Option<&str>,
    ) -> Vec<Message> {
        let nest = |mut m: Message| {
            if let Some(parent) = parent {
                m.tags.insert("batch".into(), parent.into());
            }
            m
        };
        let Some(lines) = lines else {
            return vec![nest(m.clone())];
        };
        let target = m.params[0].clone();
        let line = |text: &str| {
            let mut line = Message::new(&m.command, [target.clone(), text.to_owned()]);
            line.prefix = m.prefix.clone();
            line
        };
        if !multiline {
            let mut frames = Vec::new();
            for (text, _) in lines.iter().filter(|(text, _)| !text.is_empty()) {
                let mut fallback = line(text);
                fallback.tags = m
                    .tags
                    .iter()
                    .filter(|(key, _)| {
                        frames.is_empty() || ["account", "time"].contains(&key.as_str())
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                frames.push(nest(fallback));
            }
            return frames;
        }
        self.batch += 1;
        let reference = format!("m{}", self.batch);
        let mut open = Message::new(
            "BATCH",
            [format!("+{reference}"), MULTILINE.into(), target.clone()],
        );
        open.tags = m.tags.clone();
        open.prefix = m.prefix.clone();
        let mut frames = vec![nest(open)];
        for (text, concat) in lines {
            let mut part = line(text);
            part.tags.insert("batch".into(), reference.clone());
            if *concat {
                part.tags.insert(CONCAT.into(), String::new());
            }
            frames.push(part);
        }
        let mut close = Message::new("BATCH", [format!("-{reference}")]);
        close.prefix = m.prefix.clone();
        frames.push(nest(close));
        frames
    }

    fn fail_batch(&mut self, id: u64, params: &[&str], reason: &str) {
        let mut p = vec!["BATCH"];
        p.extend(params);
        p.push(reason);
        self.reply(id, "FAIL", &p);
    }

    fn discard(&mut self, id: u64, reference: &str) {
        let c = self.clients.get_mut(&id).unwrap();
        if reference.len() <= 128 {
            c.discarded.push_back(reference.into());
            if c.discarded.len() > 4 {
                c.discarded.pop_front();
            }
        }
    }

    /// Reject the open batch; its later lines and closing BATCH are ignored.
    fn abort_batch(&mut self, id: u64, params: &[&str], reason: &str) {
        if let Some(batch) = self.clients.get_mut(&id).unwrap().batch.take() {
            self.fail_batch(id, params, reason);
            self.discard(id, &batch.reference);
        }
    }

    fn timeout_batch(&mut self, id: u64) {
        if let Some(reference) = self.clients[&id]
            .batch
            .as_ref()
            .map(|b| b.reference.clone())
        {
            self.abort_batch(id, &["TIMEOUT", &reference], "Batch timed out");
        }
    }

    fn client_batch(&mut self, id: u64, m: Message) -> Result<()> {
        if m.command != "BATCH" {
            let reference = m.tags["batch"].clone();
            let open = self.clients[&id]
                .batch
                .as_ref()
                .map(|b| b.reference.clone());
            if open.as_deref() == Some(reference.as_str()) {
                return self.batch_line(id, m);
            }
            if !self.clients[&id].discarded.contains(&reference) {
                self.fail_batch(id, &["MULTILINE_INVALID"], "Unknown batch reference");
            }
            return Ok(());
        }
        let Some(first) = m.params.first().cloned() else {
            self.numeric(id, "461", &["BATCH", "Not enough parameters"]);
            return Ok(());
        };
        if m.tags.contains_key("batch") {
            let reason = "Nested client batches are not supported";
            if self.clients[&id].batch.is_some() {
                self.abort_batch(id, &["MULTILINE_INVALID"], reason);
            } else {
                self.fail_batch(id, &["MULTILINE_INVALID"], reason);
            }
            if let Some(reference) = first.strip_prefix('+') {
                self.discard(id, reference);
            }
            return Ok(());
        }
        if let Some(reference) = first.strip_prefix('-') {
            let open = self.clients[&id]
                .batch
                .as_ref()
                .map(|b| b.reference.clone());
            if open.as_deref() == Some(reference) {
                return self.close_batch(id);
            }
            let c = self.clients.get_mut(&id).unwrap();
            if let Some(n) = c.discarded.iter().position(|r| r == reference) {
                c.discarded.remove(n);
            } else {
                self.fail_batch(id, &["MULTILINE_INVALID"], "Unknown batch reference");
            }
            return Ok(());
        }
        let Some(reference) = first.strip_prefix('+') else {
            self.fail_batch(id, &["MULTILINE_INVALID"], "Invalid BATCH reference");
            return Ok(());
        };
        if self.clients[&id].batch.is_some() {
            // Overlapping batches violate client-batch framing; reject both.
            self.abort_batch(
                id,
                &["MULTILINE_INVALID"],
                "A batch was opened before the previous batch closed",
            );
            self.discard(id, reference);
            return Ok(());
        }
        if reference.is_empty()
            || reference.len() > 64
            || !reference
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            self.fail_batch(id, &["INVALID_REFTAG", "*"], "Invalid batch reference");
            self.discard(id, reference);
            return Ok(());
        }
        let kind = m.params.get(1).map(String::as_str).unwrap_or("");
        let failure = if kind != MULTILINE {
            let kind = if valid_middle(kind) { kind } else { "*" };
            Some((
                vec!["UNKNOWN_TYPE", reference, kind],
                "Unsupported batch type",
            ))
        } else if !self.multiline(id) {
            Some((
                vec!["MULTILINE_INVALID"],
                "Negotiate batch and draft/multiline first",
            ))
        } else if m.params.len() != 3 || !(valid_channel(&m.params[2]) || valid_nick(&m.params[2]))
        {
            Some((
                vec!["MULTILINE_INVALID"],
                "A multiline batch needs one valid target",
            ))
        } else {
            None
        };
        if let Some((params, reason)) = failure {
            self.fail_batch(id, &params, reason);
            self.discard(id, reference);
            return Ok(());
        }
        let mut tags = m.tags;
        tags.retain(|key, _| invites::relayable_client_tag(key));
        self.clients.get_mut(&id).unwrap().batch = Some(OpenBatch {
            reference: reference.into(),
            target: m.params[2].clone(),
            tags,
            command: None,
            text: String::new(),
            lines: Vec::new(),
            active: Instant::now(),
        });
        Ok(())
    }

    fn batch_line(&mut self, id: u64, m: Message) -> Result<()> {
        let limits = &self.config.limits;
        let prefix = self.prefix(id);
        let b = self.clients[&id].batch.as_ref().unwrap();
        let concat = m.tags.contains_key(CONCAT);
        let max_lines = limits.multiline_lines.to_string();
        let max_bytes = limits.multiline_bytes.to_string();
        let mut relayed = Message::new(
            &m.command,
            [
                b.target.clone(),
                m.params.last().cloned().unwrap_or_default(),
            ],
        );
        relayed.prefix = Some(prefix);
        let too_long = relayed.encode().is_err();
        let failure: Option<(Vec<String>, &str)> = if b.active.elapsed() > BATCH_TIMEOUT {
            Some((
                vec!["TIMEOUT".into(), b.reference.clone()],
                "Batch timed out",
            ))
        } else if !["PRIVMSG", "NOTICE"].contains(&m.command.as_str()) || m.params.len() != 2 {
            Some((
                vec!["MULTILINE_INVALID".into()],
                "Multiline batches contain only PRIVMSG or NOTICE lines",
            ))
        } else if b.command.as_ref().is_some_and(|c| *c != m.command) {
            Some((vec!["MULTILINE_INVALID".into()], "Invalid multiline batch"))
        } else if fold(&m.params[0]) != fold(&b.target) {
            let provided = if valid_middle(&m.params[0]) {
                m.params[0].clone()
            } else {
                "*".into()
            };
            Some((
                vec![
                    "MULTILINE_INVALID_TARGET".into(),
                    b.target.clone(),
                    provided,
                ],
                "Invalid multiline target",
            ))
        } else if m.tags.keys().any(|key| key != "batch" && key != CONCAT) {
            Some((
                vec!["MULTILINE_INVALID".into()],
                "Line tags belong on the opening BATCH",
            ))
        } else if concat && m.params[1].is_empty() {
            Some((
                vec!["MULTILINE_INVALID".into()],
                "Invalid multiline batch with concatenated blank line",
            ))
        } else if too_long {
            Some((
                vec!["MULTILINE_INVALID".into()],
                "Multiline line too long after relay prefix",
            ))
        } else if b.lines.len() >= limits.multiline_lines {
            Some((
                vec!["MULTILINE_MAX_LINES".into(), max_lines],
                "Multiline batch max-lines exceeded",
            ))
        } else if b.text.len() + m.params[1].len() + usize::from(!b.lines.is_empty() && !concat)
            > limits.multiline_bytes
        {
            Some((
                vec!["MULTILINE_MAX_BYTES".into(), max_bytes],
                "Multiline batch max-bytes exceeded",
            ))
        } else {
            None
        };
        if let Some((params, reason)) = failure {
            let params = params.iter().map(String::as_str).collect::<Vec<_>>();
            self.abort_batch(id, &params, reason);
            return Ok(());
        }
        let b = self.clients.get_mut(&id).unwrap().batch.as_mut().unwrap();
        if !b.lines.is_empty() && !concat {
            b.text.push('\n');
        }
        b.text.push_str(&m.params[1]);
        b.lines.push((m.params[1].len(), concat));
        b.command = Some(m.command);
        b.active = Instant::now();
        Ok(())
    }

    fn close_batch(&mut self, id: u64) -> Result<()> {
        if self.clients[&id]
            .batch
            .as_ref()
            .is_some_and(|b| b.active.elapsed() > BATCH_TIMEOUT)
        {
            self.timeout_batch(id);
            return Ok(());
        }
        if self.clients[&id]
            .batch
            .as_ref()
            .is_some_and(|b| b.lines.iter().all(|(len, _)| *len == 0))
        {
            self.abort_batch(
                id,
                &["MULTILINE_INVALID"],
                "Invalid multiline batch with blank lines only",
            );
            return Ok(());
        }
        let b = self.clients.get_mut(&id).unwrap().batch.take().unwrap();
        let mut lines = Vec::with_capacity(b.lines.len());
        let mut offset = 0;
        for (n, (len, concat)) in b.lines.iter().enumerate() {
            if n > 0 && !concat {
                offset += 1;
            }
            lines.push((b.text[offset..offset + len].to_owned(), *concat));
            offset += len;
        }
        let message = Message {
            tags: b.tags,
            prefix: None,
            command: b.command.unwrap(),
            params: vec![b.target, b.text],
        };
        // A lone unconcatenated line is an ordinary message.
        if lines.len() == 1 && !lines[0].1 {
            self.relay(id, message, None, true)
        } else {
            self.relay(id, message, Some(lines), true)
        }
    }

    fn mode(&mut self, id: u64, p: &[String]) -> Result<()> {
        if !p[0].starts_with('#') {
            if fold(&p[0]) == fold(&self.clients[&id].nick) {
                self.numeric(id, "221", &["+"]);
            } else {
                self.numeric(id, "502", &["Cannot change other users"]);
            }
            return Ok(());
        }
        if !self.member(id, &p[0]) {
            return Ok(());
        }
        let key = fold(&p[0]);
        let c = &self.channels[&key];
        let name = c.name.clone();
        if p.len() == 1 {
            let modes = format!(
                "+{}{}nt",
                if self.access[&key].invite_only {
                    "i"
                } else {
                    ""
                },
                if c.moderated { "m" } else { "" }
            );
            self.numeric(id, "324", &[&name, &modes]);
            return Ok(());
        }
        if p.len() == 2 && matches!(p[1].as_str(), "I" | "+I") {
            if self.operator(id, &name) {
                self.invite_exception_list(id, &key, &name)?;
            }
            return Ok(());
        }
        // In a mixed command every list mode consumes a parameter. Reject
        // shortages before changing any mode so a mask cannot be reassigned.
        if p[1].contains('I')
            && p[1]
                .chars()
                .filter(|mode| matches!(mode, 'I' | 'b' | 'o' | 'v'))
                .count()
                > p.len() - 2
        {
            if self.operator(id, &name) {
                self.numeric(id, "461", &["MODE", "Missing mode parameter"]);
            }
            return Ok(());
        }
        let mut adding = true;
        let mut index = 2;
        for mode in p[1].chars() {
            match mode {
                '+' => {
                    adding = true;
                    continue;
                }
                '-' => {
                    adding = false;
                    continue;
                }
                'n' | 't' if adding => continue,
                _ => {}
            }
            if mode == 'b' && p.get(index).is_none() {
                let bans = self.channels[&key]
                    .bans
                    .values()
                    .cloned()
                    .collect::<Vec<_>>();
                for entry in bans {
                    self.numeric(
                        id,
                        "367",
                        &[&name, &entry.mask, &entry.set_by, &entry.set_at.to_string()],
                    );
                }
                self.numeric(id, "368", &[&name, "End of channel ban list"]);
                continue;
            }
            if !self.operator(id, &name) {
                return Ok(());
            }
            if mode == 'i' {
                self.set_invite_only(id, &key, &name, adding)?;
                continue;
            }
            if mode == 'I' {
                self.set_invite_exception(id, &key, &name, adding, &p[index])?;
                index += 1;
                continue;
            }
            let mut params = vec![
                name.clone(),
                format!("{}{mode}", if adding { '+' } else { '-' }),
            ];
            match mode {
                'b' => {
                    let raw = &p[index];
                    index += 1;
                    let Some(mask) = ban::normalize(raw) else {
                        self.numeric(
                            id,
                            "696",
                            &[
                                &name,
                                "b",
                                "*",
                                "Invalid ban mask (maximum 200 ASCII bytes)",
                            ],
                        );
                        continue;
                    };
                    let exists = self.channels[&key].bans.contains_key(&mask);
                    if adding {
                        if exists {
                            continue;
                        }
                        if self.channels[&key].bans.len() >= ban::MAX_BANS {
                            self.numeric(id, "478", &[&name, &mask, "Channel ban list is full"]);
                            continue;
                        }
                        let entry = Ban {
                            mask: mask.clone(),
                            set_by: self.prefix(id),
                            set_at: chrono::Utc::now().timestamp(),
                        };
                        self.store.add_ban(&key, &entry)?;
                        self.channels
                            .get_mut(&key)
                            .unwrap()
                            .bans
                            .insert(mask.clone(), entry);
                    } else {
                        if !exists {
                            continue;
                        }
                        self.store.remove_ban(&key, &mask)?;
                        self.channels.get_mut(&key).unwrap().bans.remove(&mask);
                    }
                    params.push(mask);
                }
                'm' => {
                    let c = &self.channels[&key];
                    self.store.set_channel(&key, adding, &c.topic)?;
                    self.channels.get_mut(&key).unwrap().moderated = adding;
                }
                'o' | 'v' => {
                    let Some(nick) = p.get(index) else {
                        self.numeric(id, "461", &["MODE", "Missing nickname"]);
                        break;
                    };
                    index += 1;
                    let target = self
                        .clients
                        .iter()
                        .find(|(_, c)| fold(&c.nick) == fold(nick))
                        .map(|(id, _)| *id);
                    let Some(target) = target.filter(|&target| self.joined(target, &key)) else {
                        self.numeric(id, "441", &[nick, &name, "User not in channel"]);
                        continue;
                    };
                    if mode == 'o'
                        && adding
                        && !self.clients[&target]
                            .account
                            .as_deref()
                            .is_some_and(|account| self.eligible_operator(account, &key))
                    {
                        self.numeric(
                            id,
                            "696",
                            &[
                                &name,
                                "o",
                                nick,
                                "Target account is not eligible for channel operator",
                            ],
                        );
                        continue;
                    }
                    let role = self
                        .channels
                        .get_mut(&key)
                        .unwrap()
                        .members
                        .get_mut(&target)
                        .unwrap();
                    if mode == 'o' {
                        role.op = adding;
                    } else {
                        role.voice = adding;
                    }
                    params.push(nick.clone());
                }
                _ => {
                    self.numeric(id, "472", &[&mode.to_string(), "Unknown or fixed mode"]);
                    continue;
                }
            }
            let mut m = Message::new("MODE", params);
            m.prefix = Some(self.prefix(id));
            self.broadcast(
                self.channels[&key]
                    .members
                    .keys()
                    .copied()
                    .collect::<Vec<_>>(),
                m,
            );
        }
        Ok(())
    }

    fn topic(&mut self, id: u64, p: &[String], read_id: Option<&str>) -> Result<()> {
        if !self.read_member(id, &p[0], read_id) {
            return Ok(());
        }
        let key = fold(&p[0]);
        let c = &self.channels[&key];
        let name = c.name.clone();
        if p.len() == 1 {
            let topic = c.topic.clone();
            self.read_numeric(
                id,
                if topic.is_empty() { "331" } else { "332" },
                &[&name, &topic],
                read_id,
            );
            return Ok(());
        }
        if !self.operator(id, &name) {
            return Ok(());
        }
        if p[1].len() > 200 {
            self.numeric(id, "417", &["Topic exceeds 200 bytes"]);
            return Ok(());
        }
        let changed = self.channels[&key].topic != p[1];
        self.store
            .set_channel(&key, self.channels[&key].moderated, &p[1])?;
        self.channels.get_mut(&key).unwrap().topic = p[1].clone();
        let mut m = Message::new("TOPIC", [&name, &p[1]]);
        m.prefix = Some(self.prefix(id));
        if changed {
            m.tags.insert(STATE_CHANGE_TAG.into(), String::new());
        }
        self.broadcast(
            self.channels[&key]
                .members
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            m,
        );
        Ok(())
    }

    fn kick(&mut self, id: u64, p: &[String], control_id: Option<&str>) -> Result<()> {
        let [channel, nick, ..] = p else {
            self.control_numeric(id, "461", &["KICK", "Missing nickname"], control_id);
            return Ok(());
        };
        if !self.require_operator(id, channel, control_id) {
            return Ok(());
        }
        let key = fold(channel);
        let target = self
            .registered_nick(nick)
            .filter(|target| self.joined(*target, &key));
        let Some(target) = target else {
            let nick = if valid_nick(nick) { nick } else { "*" };
            self.control_numeric(
                id,
                "441",
                &[nick, channel, "User not in channel"],
                control_id,
            );
            return Ok(());
        };
        self.clear_pending_invite(target, &key)?;
        let mut message = Message::new(
            "KICK",
            [
                &self.channels[&key].name,
                &self.clients[&target].nick,
                "Removed by channel operator",
            ],
        );
        message.prefix = Some(self.prefix(id));
        let peers = self.channels[&key]
            .members
            .keys()
            .copied()
            .filter(|&peer| peer != id)
            .collect::<Vec<_>>();
        self.broadcast(peers, message.clone());
        invites::attach_control_id(&mut message, control_id);
        self.send(id, message);
        self.channels.get_mut(&key).unwrap().members.remove(&target);
        Ok(())
    }

    fn away(&mut self, id: u64, reason: Option<&str>) {
        // Standard AWAY is connection state, not durable account/task state.
        // Truncate at a UTF-8 boundary to the advertised byte limit.
        let away = reason.filter(|text| !text.is_empty()).map(|text| {
            let mut end = text.len().min(AWAY_LEN);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text[..end].to_owned()
        });
        let changed = self.clients[&id].away != away;
        self.clients.get_mut(&id).unwrap().away = away;
        if self.clients[&id].away.is_some() {
            self.numeric(id, "306", &["You have been marked as being away"]);
        } else {
            self.numeric(id, "305", &["You are no longer marked as being away"]);
        }
        if changed {
            self.notify_away(id, self.peers(id), true);
        }
    }

    fn listener(&mut self, id: u64, params: &[String]) {
        let client = &self.clients[&id];
        if !client.registered || !client.caps.contains(LISTENER_CAP) {
            self.reply(
                id,
                "FAIL",
                &[
                    "LISTENER",
                    "CAP_REQUIRED",
                    "Register and negotiate airc.dev/listener",
                ],
            );
            return;
        }
        let on = match params {
            [value] if value == "on" => true,
            [value] if value == "off" => false,
            _ => {
                self.reply(
                    id,
                    "FAIL",
                    &[
                        "LISTENER",
                        "INVALID_PARAMS",
                        "Use LISTENER on or LISTENER off",
                    ],
                );
                return;
            }
        };
        if client.listener == on {
            return;
        }
        self.clients.get_mut(&id).unwrap().listener = on;
        self.notify_listener(id, self.peers(id));
    }

    fn listener_snapshot(&mut self, id: u64, peers: &[u64]) {
        if self.clients[&id].listener {
            self.notify_listener(id, peers.iter().copied());
        }
        if self.clients[&id].caps.contains(LISTENER_CAP) {
            for &peer in peers {
                if peer != id && self.clients[&peer].listener {
                    self.notify_listener(peer, [id]);
                }
            }
        }
    }

    fn notify_listener(&mut self, id: u64, peers: impl IntoIterator<Item = u64>) {
        let value = if self.clients[&id].listener {
            "on"
        } else {
            "off"
        };
        let mut message = Message::new("LISTENER", [value]);
        message.prefix = Some(self.prefix(id));
        let recipients = peers
            .into_iter()
            .filter(|peer| *peer != id && self.clients[peer].caps.contains(LISTENER_CAP))
            .collect::<BTreeSet<_>>();
        self.broadcast(recipients, message);
    }

    fn notify_away(&mut self, id: u64, peers: impl IntoIterator<Item = u64>, changed: bool) {
        let mut message = Message::new("AWAY", self.clients[&id].away.iter().cloned());
        message.prefix = Some(self.prefix(id));
        if changed {
            message.tags.insert(STATE_CHANGE_TAG.into(), String::new());
        }
        let recipients = peers
            .into_iter()
            .filter(|peer| *peer != id && self.clients[peer].caps.contains("away-notify"))
            .collect::<BTreeSet<_>>();
        self.broadcast(recipients, message);
    }

    fn who(&mut self, id: u64, name: &str) {
        if self.joined(id, &fold(name)) {
            let c = &self.channels[&fold(name)];
            let rows = c
                .members
                .iter()
                .map(|(id, r)| {
                    let c = &self.clients[id];
                    (
                        c.account.clone().unwrap(),
                        c.nick.clone(),
                        format!(
                            "{}{}",
                            if c.away.is_some() { "G" } else { "H" },
                            if r.op {
                                "@"
                            } else if r.voice {
                                "+"
                            } else {
                                ""
                            }
                        ),
                    )
                })
                .collect::<Vec<_>>();
            for (account, nick, flags) in rows {
                self.numeric(
                    id,
                    "352",
                    &[
                        name,
                        &account,
                        "airc",
                        &self.config.server_name.clone(),
                        &nick,
                        &flags,
                        "0 AIRC participant",
                    ],
                );
            }
        }
        self.numeric(id, "315", &[name, "End of WHO"]);
    }

    fn userhost(&mut self, id: u64, nicks: &[String]) {
        // RFC 2812: at most five names, unknown/unregistered users omitted.
        // Channel operators are not IRC operators; +/- is explicit away state.
        let users = nicks
            .iter()
            .take(5)
            .filter_map(|nick| {
                self.clients
                    .values()
                    .find(|c| c.registered && fold(&c.nick) == fold(nick))
            })
            .map(|c| {
                format!(
                    "{}={}{}@airc",
                    c.nick,
                    if c.away.is_some() { "-" } else { "+" },
                    c.account.as_deref().unwrap()
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        self.numeric(id, "302", &[&users]);
    }

    fn whois(&mut self, id: u64, nick: &str) {
        if let Some(c) = self
            .clients
            .values()
            .find(|c| c.registered && fold(&c.nick) == fold(nick))
        {
            let account = c.account.clone().unwrap();
            let nick = c.nick.clone();
            let away = c.away.clone();
            self.numeric(
                id,
                "311",
                &[&nick, &account, "airc", "*", "AIRC participant"],
            );
            self.numeric(id, "330", &[&nick, &account, "is logged in as"]);
            if let Some(reason) = away {
                self.numeric(id, "301", &[&nick, &reason]);
            }
        } else {
            self.numeric(id, "401", &[nick, "No such nick"]);
        }
        self.numeric(id, "318", &[nick, "End of WHOIS"]);
    }

    fn history(&mut self, id: u64, p: &[String], read_id: Option<&str>) -> Result<()> {
        let fail = |server: &mut Self, code: &str, target: &str, reason: &str| {
            server.read_reply(id, "FAIL", &["CHATHISTORY", code, target, reason], read_id);
        };
        if !self.clients[&id].caps.contains("draft/chathistory") {
            fail(
                self,
                "INVALID_PARAMS",
                "*",
                "Negotiate draft/chathistory first",
            );
            return Ok(());
        }
        let sub = p.first().map(String::as_str).unwrap_or("");
        if sub == "TARGETS" {
            return self.history_targets(id, p);
        }
        let expected = if sub == "BETWEEN" { 5 } else { 4 };
        if p.len() != expected || !["LATEST", "BEFORE", "AFTER", "AROUND", "BETWEEN"].contains(&sub)
        {
            fail(self, "INVALID_PARAMS", "*", "Invalid history request");
            return Ok(());
        }
        let channel = fold(&p[1]);
        if !self.joined(id, &channel) {
            fail(
                self,
                "INVALID_TARGET",
                &p[1],
                "Join an authorized channel first",
            );
            return Ok(());
        }
        let Some(limit) = p
            .last()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| *n > 0 && *n <= self.config.limits.history_page)
        else {
            fail(self, "INVALID_PARAMS", &p[1], "Invalid limit");
            return Ok(());
        };
        let selected = self.store.history_page(
            &channel,
            sub,
            &p[2],
            p.get(3).map(String::as_str),
            limit,
            self.history_visibility(id),
        );
        let (selected, trim) = match selected {
            Ok(rows) => rows,
            Err(e) if e.is::<rusqlite::Error>() => return Err(e),
            Err(e) => {
                fail(
                    self,
                    if e.is::<crate::store::HistoryReferenceUnavailable>() {
                        "HISTORY_LOST"
                    } else {
                        "INVALID_PARAMS"
                    },
                    &p[1],
                    &e.to_string(),
                );
                return Ok(());
            }
        };
        // Attach a current snapshot only on the negotiated history copy.
        let states = if pin_protocol::enabled(&self.clients[&id].caps) {
            self.store
                .pin_states(&channel, selected.iter().map(|row| row.id.as_str()))?
        } else {
            Vec::new()
        };
        let revision = self.channels[&channel].pins.revision;
        // Selection uses the index; only the bounded page is decoded.
        let mut messages = self.store.messages(&selected)?;
        let client = &self.clients[&id];
        if client.caps.contains(CATCH_UP)
            && client.caps.contains("batch")
            && let Some(account) = client.account.as_deref()
            && let Some(departure) = self.store.departure(account)?
        {
            for (message, entry) in messages.iter_mut().zip(&selected) {
                if departure.includes(entry.seq) {
                    message.tags.insert(CATCH_UP_BEFORE.into(), String::new());
                }
            }
        }
        for (message, state) in messages.iter_mut().zip(states) {
            if message.command == "SYSTEM" {
                continue;
            }
            let pinned = u8::from(state == "pinned");
            message.tags.insert(
                pin_protocol::HISTORY_TAG.into(),
                format!("{revision}:{pinned}"),
            );
        }
        let name = self.channels[&channel].name.clone();
        let batch = self.begin_read_batch(id, "chathistory", &name, read_id);
        let multiline = self.multiline(id);
        let mut pages = Vec::new();
        for mut message in messages {
            if message.command == "SYSTEM" {
                // A restored database may be served under a new server name.
                // The authenticated publisher, msgid and time stay as stored.
                message.prefix = Some(self.config.server_name.clone());
            }
            // Stored multiline messages are re-split into relay-sized lines.
            let lines = message.encode().is_err().then(|| split_lines(&message));
            let frames = self.chat_frames(&message, lines.as_deref(), multiline, batch.as_deref());
            let size: usize = frames
                .iter()
                .map(|m| m.encode().map_or(0, |line| line.len()))
                .sum();
            pages.push((frames, size));
        }
        // Pages are byte-bounded and always hold one message. Trimming keeps a
        // contiguous run nearest the reference (the anchor for AROUND), so
        // paging on from the returned edge never skips one; clients page until
        // an empty batch.
        let sizes = pages.iter().map(|(_, size)| *size).collect::<Vec<_>>();
        let (start, end) = page_window(&sizes, trim, self.config.limits.history_page_bytes);
        for (frames, _) in pages.into_iter().take(end).skip(start) {
            self.send_frames(id, frames);
        }
        if let Some(batch) = batch {
            self.reply(id, "BATCH", &[&format!("-{batch}")]);
        }
        Ok(())
    }

    fn begin_batch(&mut self, id: u64, kind: &str, target: &str) -> Option<String> {
        self.begin_read_batch(id, kind, target, None)
    }

    fn begin_read_batch(
        &mut self,
        id: u64,
        kind: &str,
        target: &str,
        read_id: Option<&str>,
    ) -> Option<String> {
        if !self.clients[&id].caps.contains("batch") {
            return None;
        }
        self.batch += 1;
        let batch = format!("h{}", self.batch);
        if target.is_empty() {
            self.read_reply(id, "BATCH", &[&format!("+{batch}"), kind], read_id);
        } else {
            self.read_reply(id, "BATCH", &[&format!("+{batch}"), kind, target], read_id);
        }
        Some(batch)
    }

    fn history_targets(&mut self, id: u64, p: &[String]) -> Result<()> {
        let parsed = (|| {
            ensure!(p.len() == 4, "parameters");
            let from = timestamp(&p[1])?;
            let to = timestamp(&p[2])?;
            let limit = p[3].parse::<usize>()?;
            ensure!(
                limit > 0 && limit <= self.config.limits.history_page,
                "limit"
            );
            Ok::<_, anyhow::Error>((from, to, limit))
        })();
        let Ok((from, to, limit)) = parsed else {
            self.fail(
                id,
                "CHATHISTORY",
                "INVALID_PARAMS",
                "TARGETS",
                "Invalid target query",
            );
            return Ok(());
        };
        let mut rows = Vec::new();
        for c in self
            .channels
            .values()
            .filter(|c| self.may_read(self.clients[&id].account.as_deref().unwrap(), &c.name))
        {
            if let Some(row) = self
                .store
                .latest_history(&fold(&c.name), 1, self.history_visibility(id))?
                .pop()
                && row.time > std::cmp::min(from.clone(), to.clone())
                && row.time < std::cmp::max(from.clone(), to.clone())
            {
                rows.push((c.name.clone(), row.time));
            }
        }
        rows.sort_by(|a, b| a.1.cmp(&b.1));
        if from > to {
            rows.reverse();
        }
        rows.truncate(limit);
        let batch = self.begin_batch(id, "draft/chathistory-targets", "");
        for (name, time) in rows {
            let mut m = Message::new("CHATHISTORY", ["TARGETS", &name, &time]);
            m.prefix = Some(self.config.server_name.clone());
            if let Some(batch) = &batch {
                m.tags.insert("batch".into(), batch.clone());
            }
            self.send(id, m);
        }
        if let Some(batch) = batch {
            self.reply(id, "BATCH", &[&format!("-{batch}")]);
        }
        Ok(())
    }

    fn history_visibility(&self, id: u64) -> HistoryVisibility {
        if system_protocol::enabled(&self.clients[&id].caps) {
            HistoryVisibility::All
        } else {
            HistoryVisibility::Members
        }
    }
}

/// Kick details in a reload reply; 1024 entries keep it far below 1 MiB.
const MAX_KICK_DETAILS: usize = 1024;

fn control_failure(code: &str, error: &str) -> serde_json::Value {
    serde_json::json!({"ok": false, "code": code, "error": error})
}

fn valid_middle(param: &str) -> bool {
    !param.is_empty()
        && param.len() <= 128
        && !param.starts_with(':')
        && !param.contains([' ', '\r', '\n', '\0'])
}

/// Split a stored multiline message into lines that fit after its relay prefix.
/// Long logical lines become draft/multiline-concat parts, preferably after a space.
fn split_lines(m: &Message) -> Vec<(String, bool)> {
    let overhead = format!(
        ":{} {} {} :\r\n",
        m.prefix.as_deref().unwrap_or(""),
        m.command,
        m.params[0]
    )
    .len();
    let budget = 512usize.saturating_sub(overhead).max(4);
    let mut lines = Vec::new();
    for logical in m.params[1].split('\n') {
        let mut rest = logical;
        let mut concat = false;
        loop {
            let mut cut = rest.len().min(budget);
            while !rest.is_char_boundary(cut) {
                cut -= 1;
            }
            if cut < rest.len()
                && let Some(space) = rest[..cut].rfind(' ')
                && space + 1 > cut / 2
            {
                cut = space + 1;
            }
            lines.push((rest[..cut].to_owned(), concat));
            rest = &rest[cut..];
            concat = true;
            if rest.is_empty() {
                break;
            }
        }
    }
    lines
}

/// The contiguous `[start, end)` rows that fit `budget`, always at least one,
/// grown outward from the end nearest the reference.
fn page_window(sizes: &[usize], trim: Trim, budget: usize) -> (usize, usize) {
    let n = sizes.len();
    if n == 0 {
        return (0, 0);
    }
    let (mut start, mut end) = match trim {
        Trim::Forward => (0, 1),
        Trim::Backward => (n - 1, n),
        Trim::Around(anchor) => (anchor.min(n - 1), anchor.min(n - 1) + 1),
    };
    let mut used = sizes[start];
    loop {
        let mut grew = false;
        if trim != Trim::Backward && end < n && used + sizes[end] <= budget {
            used += sizes[end];
            end += 1;
            grew = true;
        }
        if trim != Trim::Forward && start > 0 && used + sizes[start - 1] <= budget {
            start -= 1;
            used += sizes[start];
            grew = true;
        }
        if !grew {
            return (start, end);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Account, Channel as ChannelConfig, Limits, token_hash};

    #[test]
    fn slow_output_disconnects_only_that_client() {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: None,
            database: directory.path().join("state.db"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            limits: Limits::default(),
            accounts: vec![Account {
                name: "alice".into(),
                token_sha256: token_hash("test"),
                system_publish: Vec::new(),
            }],
            channels: vec![ChannelConfig {
                name: "#work".into(),
                members: Some(vec!["alice".into()]),
                operators: vec!["alice".into()],
                moderated: false,
                ..ChannelConfig::default()
            }],
            artifacts: None,
        });
        let store = Store::open(&config).unwrap();
        let mut state = State::new(config, store).unwrap();
        let (slow, mut unread) = mpsc::channel(2);
        let (fast, mut reading) = mpsc::channel(2);
        let (slow_kill, slow_status) = watch::channel(false);
        let (fast_kill, fast_status) = watch::channel(false);
        state.handle(Event::Connect {
            id: 1,
            out: slow,
            queued: Arc::default(),
            kill: slow_kill,
        });
        state.handle(Event::Connect {
            id: 2,
            out: fast,
            queued: Arc::default(),
            kill: fast_kill,
        });
        for n in 0..10 {
            let message = Message::new("NOTICE", ["#work".into(), n.to_string()]);
            state.broadcast([1, 2], message);
            assert_eq!(
                reading.try_recv().unwrap(),
                format!("NOTICE #work :{n}\r\n")
            );
        }
        assert!(*slow_status.borrow());
        assert!(!*fast_status.borrow());
        assert_eq!(unread.try_recv().unwrap(), "NOTICE #work :0\r\n");
        state.handle(Event::Tick);
        assert!(!state.clients.contains_key(&1));
        assert!(state.clients.contains_key(&2));
    }

    pub(super) fn batch_config(directory: &std::path::Path) -> Config {
        Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: None,
            database: directory.join("state.db"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            limits: Limits::default(),
            accounts: vec![Account {
                name: "alice".into(),
                token_sha256: token_hash("test"),
                system_publish: Vec::new(),
            }],
            channels: vec![ChannelConfig {
                name: "#work".into(),
                members: Some(vec!["alice".into()]),
                operators: vec!["alice".into()],
                moderated: false,
                ..ChannelConfig::default()
            }],
            artifacts: None,
        }
    }

    fn batch_state(lines: &[&str]) -> (State, mpsc::Receiver<String>, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(batch_config(directory.path()));
        let store = Store::open(&config).unwrap();
        let mut state = State::new(config, store).unwrap();
        let (out, output) = mpsc::channel(64);
        let (kill, _status) = watch::channel(false);
        state.handle(Event::Connect {
            id: 1,
            out,
            queued: Arc::default(),
            kill,
        });
        for line in [
            "CAP REQ :batch draft/multiline echo-message",
            "PASS alice:test",
            "NICK alice",
            "USER alice 0 * :x",
            "CAP END",
            "JOIN #work",
        ]
        .iter()
        .chain(lines)
        {
            state.handle(Event::Message(1, Message::parse(line).unwrap()));
        }
        (state, output, directory)
    }

    #[test]
    fn history_database_error_labels_the_private_400() {
        let (mut state, mut wire, _dir) =
            batch_state(&["CAP REQ :message-tags draft/chathistory airc.dev/read-id"]);
        while wire.try_recv().is_ok() {}
        state.store.execute_for_test("DROP TABLE messages").unwrap();
        let request =
            Message::parse("@+airc.dev/read-id=0000000000000001 CHATHISTORY LATEST #work * 1")
                .unwrap();
        state.input(1, request, chrono::Utc::now());
        let reply = Message::parse(&wire.try_recv().unwrap()).unwrap();
        assert_eq!(reply.command, "400");
        assert_eq!(reply.tags[READ_ID_REPLY], "0000000000000001");
        assert!(wire.try_recv().is_err());
    }

    #[test]
    fn history_suppresses_reserved_invitation_lookalikes_from_older_rows() {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(batch_config(directory.path()));
        let mut archived = Message::parse(
            "@+airc.dev/invited-by=Fake(fake);+airc.dev/invite-account=fake;+airc.dev/control-id=forged;+example=kept :alice!alice@airc PRIVMSG #work :saved before invitations",
        )
        .unwrap();
        {
            let mut store = Store::open(&config).unwrap();
            store.append("#work", &mut archived, None).unwrap();
        }

        let store = Store::open(&config).unwrap();
        let mut state = State::new(config, store).unwrap();
        let (out, mut wire) = mpsc::channel(64);
        let (kill, _status) = watch::channel(false);
        state.handle(Event::Connect {
            id: 1,
            out,
            queued: Arc::default(),
            kill,
        });
        for line in [
            "CAP REQ :message-tags batch draft/chathistory airc.dev/invites",
            "PASS alice:test",
            "NICK alice",
            "USER alice 0 * :x",
            "CAP END",
            "JOIN #work",
            "CHATHISTORY LATEST #work * 1",
        ] {
            state.handle(Event::Message(1, Message::parse(line).unwrap()));
        }
        let stored_line = drain(&mut wire)
            .lines()
            .map(|line| Message::parse(line).unwrap())
            .find(|message| message.command == "PRIVMSG")
            .unwrap();
        assert_eq!(stored_line.params, archived.params);
        assert_eq!(stored_line.tags["msgid"], archived.tags["msgid"]);
        assert_eq!(stored_line.tags["+example"], "kept");
        assert!(stored_line.tags.contains_key("batch"));
        for key in [
            "+airc.dev/invited-by",
            "+airc.dev/invite-account",
            "+airc.dev/control-id",
        ] {
            assert!(archived.tags.contains_key(key));
            assert!(!stored_line.tags.contains_key(key));
        }
    }

    #[test]
    fn stored_history_split_can_exceed_the_original_multiline_component_limit() {
        let tail = format!("{} {}{}", "a".repeat(299), "b".repeat(150), "c".repeat(450));
        let body = format!("{}\n{tail}\n{tail}", vec!["x"; 4092].join("\n"));
        let mut message = Message::new("PRIVMSG", ["#work", &body]);
        message.prefix = Some("Nick!user@airc".into());
        let rows = split_lines(&message);
        assert_eq!(rows.len(), 4098);
        for tail in rows[4092..].as_chunks::<3>().0 {
            assert_eq!(tail[0], (format!("{} ", "a".repeat(299)), false));
            assert_eq!(
                tail[1],
                (format!("{}{}", "b".repeat(150), "c".repeat(329)), true)
            );
            assert_eq!(tail[2], ("c".repeat(121), true));
        }
    }

    #[test]
    fn catchup_requires_negotiation_and_reports_no_record() {
        let (_state, mut output, _dir) = batch_state(&[
            "CATCHUP",
            "CAP REQ :airc.dev/catch-up",
            "CATCHUP extra",
            "CATCHUP",
        ]);
        let mut wire = String::new();
        while let Ok(frame) = output.try_recv() {
            wire.push_str(&frame);
        }
        assert!(wire.contains("FAIL CATCHUP INVALID_STATE"), "{wire}");
        assert!(wire.contains("FAIL CATCHUP INVALID_PARAMS"), "{wire}");
        assert!(wire.contains("airc.dev/catch-up :*"), "{wire}");
    }

    #[test]
    fn catchup_records_only_the_last_registered_connection() {
        let (mut state, _out, _dir) = batch_state(&[]);
        let (out, _rx) = mpsc::channel(64);
        let (kill, _status) = watch::channel(false);
        state.handle(Event::Connect {
            id: 2,
            out,
            queued: Arc::default(),
            kill,
        });
        for line in ["PASS alice:test", "NICK second", "USER second 0 * :x"] {
            state.handle(Event::Message(2, Message::parse(line).unwrap()));
        }
        assert!(state.clients[&2].registered);
        state.handle(Event::Disconnect {
            id: 1,
            write_timed_out: false,
        });
        assert!(state.store.departure("alice").unwrap().is_none());
        state.handle(Event::Disconnect {
            id: 2,
            write_timed_out: false,
        });
        let left = state.store.departure("alice").unwrap().unwrap().time;
        assert!(left <= crate::store::now());
    }

    #[test]
    fn catchup_timeout_uses_last_input_and_shutdown_records_registered_accounts() {
        let (mut state, _out, _dir) = batch_state(&[]);
        let (out, _rx) = mpsc::channel(64);
        let (kill, _status) = watch::channel(false);
        state.handle(Event::Connect {
            id: 2,
            out,
            queued: Arc::default(),
            kill,
        });
        state.handle(Event::Message(
            2,
            Message::parse("PASS alice:test").unwrap(),
        ));
        state.handle(Event::Disconnect {
            id: 2,
            write_timed_out: false,
        });
        assert!(state.store.departure("alice").unwrap().is_none());
        let client = state.clients.get_mut(&1).unwrap();
        client.active -= Duration::from_secs(121);
        let then = chrono::Utc::now() - chrono::Duration::seconds(121);
        client.active_departure = (then, 0);
        state.handle(Event::Tick);
        assert_eq!(
            state.store.departure("alice").unwrap().unwrap().time,
            then.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        );

        let (mut state, _out, _dir) = batch_state(&[]);
        state.shutdown();
        assert!(state.store.departure("alice").unwrap().is_some());
    }

    #[test]
    fn catchup_lists_newest_mentions_in_joined_channels_only() {
        let (mut state, mut output, _dir) = batch_state(&["CAP REQ :airc.dev/catch-up"]);
        let mut parent = Message::new("PRIVMSG", ["#work", "parent"]);
        parent.tags.insert("account".into(), "alice".into());
        state.store.append("#work", &mut parent, None).unwrap();
        state
            .store
            .record_departure(
                "alice",
                &crate::store::now(),
                state.store.latest_message_seq,
            )
            .unwrap();
        let mut reply = Message::new("PRIVMSG", ["#work", "reply"]);
        reply
            .tags
            .insert("+reply".into(), parent.tags["msgid"].clone());
        state.store.append("#work", &mut reply, None).unwrap();
        let mut mention = Message::new("PRIVMSG", ["#work", "@alice hello"]);
        state.store.append("#work", &mut mention, None).unwrap();
        let mut context = Message::new("PRIVMSG", ["#work", "general chat"]);
        state.store.append("#work", &mut context, None).unwrap();
        state.handle(Event::Message(1, Message::parse("CATCHUP").unwrap()));
        let mut wire = String::new();
        while let Ok(frame) = output.try_recv() {
            wire.push_str(&frame);
        }
        assert!(
            wire.contains("CATCHUP CHANNEL #work 3 2 :complete"),
            "{wire}"
        );
        let newest = wire.find(&mention.tags["msgid"]).unwrap();
        assert!(newest < wire.find(&reply.tags["msgid"]).unwrap());
        state.handle(Event::Message(1, Message::parse("PART #work").unwrap()));
        state.handle(Event::Message(1, Message::parse("CATCHUP").unwrap()));
        while let Ok(frame) = output.try_recv() {
            assert!(!frame.contains("CATCHUP CHANNEL"));
        }
    }

    #[test]
    fn catchup_history_indicates_which_rows_precede_the_departure() {
        let (mut state, mut output, _dir) =
            batch_state(&["CAP REQ :airc.dev/catch-up draft/chathistory"]);
        let mut before = Message::new("PRIVMSG", ["#work", "@alice before"]);
        state.store.append("#work", &mut before, None).unwrap();
        state
            .store
            .record_departure(
                "alice",
                &before.tags["time"],
                state.store.latest_message_seq,
            )
            .unwrap();
        let mut after = Message::new("PRIVMSG", ["#work", "@alice after"]);
        state.store.append("#work", &mut after, None).unwrap();
        state.handle(Event::Message(
            1,
            Message::parse("CHATHISTORY LATEST #work * 20").unwrap(),
        ));
        let mut rows = Vec::new();
        while let Ok(group) = output.try_recv() {
            rows.extend(group.lines().filter_map(|line| Message::parse(line).ok()));
        }
        let history: Vec<_> = rows
            .into_iter()
            .filter(|row| row.command == "PRIVMSG")
            .collect();
        assert_eq!(history.len(), 2);
        assert!(history[0].tags.contains_key("airc.dev/catch-up-before"));
        assert!(!history[1].tags.contains_key("airc.dev/catch-up-before"));
    }

    #[test]
    fn catchup_write_timeout_keeps_messages_since_last_input_but_clean_close_does_not() {
        for write_timed_out in [false, true] {
            let (mut state, _out, _dir) = batch_state(&[]);
            let mut arrived = Message::new("PRIVMSG", ["#work", "@alice queued"]);
            state.store.append("#work", &mut arrived, None).unwrap();
            state.handle(Event::Disconnect {
                id: 1,
                write_timed_out,
            });
            let departure = state.store.departure("alice").unwrap().unwrap();
            let recovered = state
                .store
                .channel_catchup(
                    "#work",
                    "alice",
                    &departure,
                    HistoryVisibility::Members,
                    20,
                    |_, _| true,
                )
                .unwrap();
            assert_eq!(recovered.messages, usize::from(write_timed_out));
        }
    }

    #[test]
    fn unfinished_batch_times_out_on_tick_and_is_never_delivered() {
        let (mut state, mut output, _dir) = batch_state(&[
            "BATCH +slow draft/multiline #work",
            "@batch=slow PRIVMSG #work :never",
        ]);
        let open = state.clients.get_mut(&1).unwrap().batch.as_mut().unwrap();
        open.active = Instant::now()
            .checked_sub(BATCH_TIMEOUT + Duration::from_secs(1))
            .unwrap();
        state.handle(Event::Tick);
        state.handle(Event::Message(1, Message::parse("BATCH -slow").unwrap()));
        let mut sent = String::new();
        while let Ok(lines) = output.try_recv() {
            sent.push_str(&lines);
        }
        assert!(
            sent.contains("FAIL BATCH TIMEOUT slow :Batch timed out"),
            "{sent}"
        );
        assert!(!sent.contains("never"), "{sent}");
        assert!(state.clients[&1].batch.is_none());
    }

    #[test]
    fn page_window_is_contiguous_and_keeps_the_reference_edge() {
        let sizes = [5, 5, 5, 5, 5];
        assert_eq!(page_window(&sizes, Trim::Forward, 12), (0, 2));
        assert_eq!(page_window(&sizes, Trim::Backward, 12), (3, 5));
        assert_eq!(page_window(&sizes, Trim::Around(2), 16), (1, 4));
        assert_eq!(page_window(&sizes, Trim::Around(5), 1), (4, 5));
        assert_eq!(page_window(&[50, 1], Trim::Forward, 10), (0, 1));
        assert_eq!(page_window(&[], Trim::Forward, 10), (0, 0));
    }

    #[test]
    fn paced_batch_lines_renew_the_inactivity_timeout() {
        let (mut state, mut output, _dir) = batch_state(&["BATCH +paced draft/multiline #work"]);
        for text in ["one", "two", "three"] {
            // Each line arrives 25 s after the previous: 75 s in total.
            let open = state.clients.get_mut(&1).unwrap().batch.as_mut().unwrap();
            open.active = Instant::now().checked_sub(Duration::from_secs(25)).unwrap();
            state.handle(Event::Tick);
            let line = format!("@batch=paced PRIVMSG #work :{text}");
            state.handle(Event::Message(1, Message::parse(&line).unwrap()));
        }
        state.handle(Event::Message(1, Message::parse("BATCH -paced").unwrap()));
        let mut sent = String::new();
        while let Ok(lines) = output.try_recv() {
            sent.push_str(&lines);
        }
        assert!(!sent.contains("FAIL"), "{sent}");
        assert!(sent.contains("PRIVMSG #work :three"), "{sent}");
    }

    #[test]
    fn reload_reports_exact_kick_counts_with_bounded_details() {
        let directory = tempfile::tempdir().unwrap();
        let account = |name: &str| Account {
            name: name.into(),
            token_sha256: token_hash("test"),
            system_publish: Vec::new(),
        };
        let mut config = Config {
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
            accounts: vec![account("alice"), account("bob")],
            channels: vec![ChannelConfig {
                name: "#space".into(),
                members: Some(vec!["alice".into(), "bob".into()]),
                operators: vec!["alice".into()],
                moderated: false,
                ..ChannelConfig::default()
            }],
            artifacts: None,
        };
        let store = Store::open(&config).unwrap();
        let mut state = State::new(Arc::new(config.clone()), store).unwrap();
        state.set_source("one".into(), reloadable_baseline(&config).unwrap());
        // 1100 sessions of one account in the channel; outputs are discarded.
        for id in 1..=1100u64 {
            let (out, _) = mpsc::channel(1);
            let (kill, _) = watch::channel(false);
            state.handle(Event::Connect {
                id,
                out,
                queued: Arc::default(),
                kill,
            });
            let c = state.clients.get_mut(&id).unwrap();
            c.nick = format!("bob{id}");
            c.account = Some("bob".into());
            c.registered = true;
            state
                .channels
                .get_mut("#space")
                .unwrap()
                .members
                .insert(id, Role::default());
        }
        // The first founder designation triggers a staged grant withdrawal for Bob.
        state
            .store
            .execute_for_test(
                "CREATE TRIGGER test_withdraw_grant AFTER UPDATE OF founder ON channels
             WHEN new.name='#space' BEGIN
               DELETE FROM channel_invites WHERE channel='#space' AND account='bob';
             END;",
            )
            .unwrap();
        config.channels[0].founder = Some("alice".into());
        config.membership_generation = Some(2);
        let reply = state.reload(config, "two".into());
        let result = &reply["result"];
        assert_eq!(result["applied_generation"], 2, "{reply}");
        assert_eq!(result["config_sha256"], "two");
        assert_eq!(result["kicked_count"], 1100);
        assert_eq!(result["kicked_truncated"], true);
        assert_eq!(result["kicked"].as_array().unwrap().len(), MAX_KICK_DETAILS);
        assert!(state.channels["#space"].members.is_empty());
        assert!(serde_json::to_vec(&reply).unwrap().len() < 1024 * 1024);
    }

    #[test]
    fn reload_adds_channels_only_against_the_applied_catalog_after_staging_storage() {
        let directory = tempfile::tempdir().unwrap();
        let channel = |name: &str| ChannelConfig {
            name: name.into(),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..ChannelConfig::default()
        };
        let new_channel = |name: &str| ChannelConfig {
            name: name.into(),
            initial_mode: crate::config::InitialChannelMode::Open,
            ..ChannelConfig::default()
        };
        let mut config = Config {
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
            accounts: vec![Account {
                name: "alice".into(),
                token_sha256: token_hash("test"),
                system_publish: Vec::new(),
            }],
            channels: vec![channel("#Mixed")],
            artifacts: None,
        };
        let store = Store::open(&config).unwrap();
        store.set_channel("#mixed", false, "kept topic").unwrap();
        let mut state = State::new(Arc::new(config.clone()), store).unwrap();
        state.set_source("one".into(), reloadable_baseline(&config).unwrap());
        // A -> A+B applies the addition with the exact applied spelling kept.
        config.channels.push(new_channel("#b"));
        config.membership_generation = Some(2);
        let reply = state.reload(config.clone(), "two".into());
        assert_eq!(reply["ok"], true, "{reply}");
        assert!(state.channels.contains_key("#b") && state.may_read("alice", "#b"));
        assert_eq!(state.channels["#mixed"].topic, "kept topic");
        // A+B -> A+C removes B, and a case rename of A, are both refused
        // against the currently applied catalog rather than the startup one.
        let mut replaced = config.clone();
        replaced.channels[1] = new_channel("#c");
        let mut renamed = config.clone();
        renamed.channels[0].name = "#mixed".into();
        for candidate in [replaced, renamed] {
            let mut candidate = candidate;
            candidate.membership_generation = Some(3);
            let reply = state.reload(candidate, "three".into());
            assert_eq!(reply["code"], "RESTART_REQUIRED", "{reply}");
        }
        assert!(!state.channels.contains_key("#c"));
        assert_eq!(state.config.membership_generation, Some(2));
        // A staging failure publishes nothing: no ACL, proof or actor state.
        state
            .store
            .execute_for_test(
                "CREATE TRIGGER bad_topic AFTER INSERT ON channels WHEN new.name='#d' BEGIN
                   UPDATE channels SET topic='bad' || char(10) || 'topic' WHERE name=new.name;
                 END;",
            )
            .unwrap();
        let mut added = config.clone();
        added.channels.push(new_channel("#d"));
        added.membership_generation = Some(3);
        let reply = state.reload(added.clone(), "three".into());
        assert_eq!(reply["code"], "STORAGE_ERROR", "{reply}");
        assert!(
            reply.to_string().contains("invalid stored topic"),
            "{reply}"
        );
        assert!(!state.channels.contains_key("#d") && !state.may_read("alice", "#d"));
        assert_eq!(state.config.membership_generation, Some(2));
        assert_eq!(state.digest.as_deref(), Some("two"));
        assert!(
            !state
                .shared_config()
                .read()
                .unwrap()
                .channels
                .iter()
                .any(|channel| channel.name == "#d")
        );
        // Once storage is repaired, the same desired state applies once.
        state
            .store
            .execute_for_test("DROP TRIGGER bad_topic")
            .unwrap();
        assert_eq!(state.reload(added.clone(), "three".into())["ok"], true);
        assert!(state.channels.contains_key("#d"));
        let same = state.reload(added, "three".into());
        assert_eq!(same["result"]["applied_generation"], 3, "{same}");
    }

    fn drain(output: &mut mpsc::Receiver<String>) -> String {
        let mut sent = String::new();
        while let Ok(lines) = output.try_recv() {
            sent.push_str(&lines);
        }
        sent
    }

    /// #space and #gone, both joined by alice (1) and bob (2), each with
    /// history, a topic, a ban, a staged and a published artifact.
    fn deletion_state() -> (
        State,
        Vec<mpsc::Receiver<String>>,
        Config,
        tempfile::TempDir,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let account = |name: &str| Account {
            name: name.into(),
            token_sha256: token_hash("test"),
            system_publish: Vec::new(),
        };
        let channel = |name: &str| ChannelConfig {
            name: name.into(),
            members: Some(vec!["alice".into(), "bob".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..ChannelConfig::default()
        };
        let config = Config {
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
            accounts: vec![account("alice"), account("bob")],
            channels: vec![channel("#space"), channel("#gone")],
            artifacts: Some(crate::config::Artifacts {
                listen: Some("127.0.0.1:0".parse().unwrap()),
                listen_unix: None,
                public_url: "http://127.0.0.1/".into(),
                max_bytes: 1024,
                per_channel: 4,
            }),
        };
        let store = Store::open(&config).unwrap();
        let mut state = State::new(Arc::new(config.clone()), store).unwrap();
        state.set_source("one".into(), reloadable_baseline(&config).unwrap());
        let mut outputs = Vec::new();
        for (id, name) in [(1u64, "alice"), (2, "bob")] {
            let (out, output) = mpsc::channel(256);
            let (kill, _) = watch::channel(false);
            state.handle(Event::Connect {
                id,
                out,
                queued: Arc::default(),
                kill,
            });
            for line in [
                "CAP REQ :batch draft/multiline draft/chathistory message-tags".to_owned(),
                format!("PASS {name}:test"),
                format!("NICK {name}"),
                format!("USER {name} 0 * :x"),
                "CAP END".into(),
                "JOIN #space".into(),
                "JOIN #gone".into(),
            ] {
                state.handle(Event::Message(id, Message::parse(&line).unwrap()));
            }
            outputs.push(output);
        }
        for channel in ["#space", "#gone"] {
            let line = format!("PRIVMSG {channel} :kept in {channel}");
            state.handle(Event::Message(1, Message::parse(&line).unwrap()));
            state.store.set_channel(channel, false, "a topic").unwrap();
            let ban = Ban {
                mask: "evil!*@*".into(),
                set_by: "alice".into(),
                set_at: 1,
            };
            state.store.add_ban(channel, &ban).unwrap();
            state
                .test_upload("alice", channel, true, b"staged")
                .unwrap();
            state
                .test_upload("alice", channel, false, b"published")
                .unwrap();
        }
        (state, outputs, config, directory)
    }

    #[test]
    fn grant_removal_and_channel_closure_discard_batches_owned_by_absent_sessions() {
        for change in ["revoke", "archive", "delete"] {
            let (mut state, mut wires, mut config, _directory) = deletion_state();
            let send = |state: &mut State, id, line: &str| {
                state.handle(Event::Message(id, Message::parse(line).unwrap()));
            };
            for (id, nick, channel) in [(3, "bob-alt", "#gone"), (4, "bob-space", "#space")] {
                let (out, wire) = mpsc::channel(128);
                let (kill, _) = watch::channel(false);
                state.handle(Event::Connect {
                    id,
                    out,
                    queued: Arc::default(),
                    kill,
                });
                for line in [
                    "CAP REQ :message-tags batch draft/multiline",
                    "PASS bob:test",
                    &format!("NICK {nick}"),
                    "USER bob 0 * :Bob",
                    "CAP END",
                    &format!("JOIN {channel}"),
                ] {
                    send(&mut state, id, line);
                }
                wires.push(wire);
            }
            for (id, channel) in [(2, "#gone"), (3, "#gone"), (4, "#space")] {
                send(
                    &mut state,
                    id,
                    &format!("BATCH +part{id} draft/multiline {channel}"),
                );
                send(
                    &mut state,
                    id,
                    &format!("@batch=part{id} PRIVMSG {channel} :before change"),
                );
                assert!(state.clients[&id].batch.is_some());
            }
            send(&mut state, 1, "KICK #gone bob");
            assert!(!state.joined(2, "#gone"));
            assert!(state.joined(3, "#gone") && state.may_read("bob", "#gone"));
            assert!(state.clients[&2].batch.is_some());
            for wire in &mut wires {
                drain(wire);
            }
            let history_before = state.store.history("#gone").unwrap().len();
            if change == "revoke" {
                state
                    .change_channel_access(
                        "#gone",
                        crate::store::ChannelAccessChange::Revoke("bob"),
                    )
                    .unwrap();
            } else {
                if change == "archive" {
                    let id = state.access["#gone"].incarnation.clone();
                    config
                        .archived_channels
                        .push(crate::config::ChannelIdentity {
                            name: "#gone".into(),
                            id,
                        });
                } else {
                    config.removed_channels.push("#gone".into());
                }
                config.channels.retain(|channel| channel.name != "#gone");
                config.membership_generation = Some(2);
                let applied = state.reload(config, "two".into());
                assert_eq!(applied["ok"], true, "{applied}");
            }
            let absent = drain(&mut wires[1]);
            assert!(
                absent.contains("FAIL BATCH MULTILINE_INVALID"),
                "{change}: {absent}"
            );
            assert!(!absent.contains("KICK"), "{change}: {absent}");
            let joined = drain(&mut wires[2]);
            assert_eq!(
                joined.matches("KICK #gone bob-alt").count(),
                1,
                "{change}: {joined}"
            );
            assert!(
                joined.contains("FAIL BATCH MULTILINE_INVALID"),
                "{change}: {joined}"
            );
            assert!(drain(&mut wires[3]).is_empty());
            assert_eq!(state.clients[&4].batch.as_ref().unwrap().target, "#space");
            drain(&mut wires[0]);
            for id in [2, 3] {
                assert!(state.clients[&id].batch.is_none());
                assert!(state.clients[&id].discarded.contains(&format!("part{id}")));
                send(
                    &mut state,
                    id,
                    &format!("@batch=part{id} PRIVMSG #gone :ignored tail"),
                );
                send(&mut state, id, &format!("BATCH -part{id}"));
            }
            for wire in &mut wires {
                assert!(drain(wire).is_empty());
            }
            let expected = if change == "delete" {
                0
            } else {
                history_before
            };
            assert_eq!(state.store.history("#gone").unwrap().len(), expected);
        }
    }

    #[test]
    fn access_identity_disagreement_stops_the_actor_before_the_next_request() {
        use tokio::sync::oneshot;

        for path in ["begin", "admit", "revoke"] {
            let (mut state, _wires, _config, _directory) = deletion_state();
            let (scope, old) = state.test_begin("bob", "#gone", false, b"x").unwrap();
            assert!(state.joined(2, "#gone"));
            state.store.execute_for_test(
                "UPDATE channel_lifecycle SET id='12345678-1234-4234-8234-123456789012' WHERE name='#gone'",
            ).unwrap();
            let (tx, rx) = mpsc::channel(4);
            let (upload_reply, mut upload) = oneshot::channel();
            let (admit_reply, mut admit) = oneshot::channel();
            match path {
                "begin" => tx
                    .try_send(Event::Upload {
                        scope,
                        credential: token_hash("test"),
                        action: super::super::http::UploadAction::Begin(
                            crate::upload::Preparation {
                                upload: uuid::Uuid::new_v4().to_string(),
                                filename: "fresh.txt".into(),
                                bytes: 1,
                                sha256: token_hash("x"),
                            },
                            super::super::http::ActiveUploads::default(),
                        ),
                        reply: upload_reply,
                    })
                    .unwrap(),
                "admit" => tx
                    .try_send(Event::AdmitUpload {
                        scope,
                        credential: token_hash("test"),
                        key: old,
                        reply: admit_reply,
                    })
                    .unwrap(),
                _ => assert!(
                    state
                        .change_channel_access(
                            "#gone",
                            crate::store::ChannelAccessChange::Revoke("bob")
                        )
                        .unwrap_err()
                        .is::<FatalAccessState>()
                ),
            }
            let (reply, mut status) = oneshot::channel();
            tx.try_send(Event::Control {
                op: ControlOp::Status,
                reply,
            })
            .unwrap();
            drop(tx);
            let error = super::super::run_actor(state, rx).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("channel access identity disagrees with SQLite for #gone"),
                "{error:#}"
            );
            assert!(
                matches!(status.try_recv(), Err(oneshot::error::TryRecvError::Closed)),
                "{path}"
            );
            if path == "begin" {
                assert!(matches!(
                    upload.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                ));
            } else if path == "admit" {
                assert!(matches!(
                    admit.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                ));
            }
        }
    }

    #[test]
    fn grant_revoke_rechecks_queued_channel_paths_and_rolls_back_on_storage_error() {
        let (mut state, mut wires, _config, _directory) = deletion_state();
        let send = |state: &mut State, id, line: &str| {
            state.handle(Event::Message(id, Message::parse(line).unwrap()));
        };
        let bob = state.clients.get_mut(&2).unwrap();
        bob.caps.extend(
            [
                CATCH_UP,
                crate::pins::CAP,
                crate::pins::READ_CAP,
                "echo-message",
            ]
            .map(str::to_owned),
        );
        let (out, mut second) = mpsc::channel(128);
        let (kill, _alive) = watch::channel(false);
        state.handle(Event::Connect {
            id: 3,
            out,
            queued: Arc::default(),
            kill,
        });
        for line in [
            "PASS bob:test",
            "NICK another-bob",
            "USER bob 0 * :Bob",
            "JOIN #gone",
        ] {
            send(&mut state, 3, line);
        }
        state
            .store
            .record_departure("bob", "2000-01-01T00:00:00.000Z", 0)
            .unwrap();
        let owned = state
            .test_upload("bob", "#gone", false, b"published")
            .unwrap()
            .reservation;
        let staged = state
            .test_upload("bob", "#gone", true, b"stage")
            .unwrap()
            .reservation;
        let (scope, key) = state.test_begin("bob", "#gone", false, b"late").unwrap();
        let credential = token_hash("test");
        state.admit_put(&scope, &credential, &key).unwrap();
        let active = super::super::http::ActiveUploads::default()
            .protect(&key.artifact)
            .unwrap();
        let (put_reply, mut put_result) = tokio::sync::oneshot::channel();
        let pending_put = Event::Upload {
            scope,
            credential: credential.clone(),
            action: super::super::http::UploadAction::Put(key.clone(), b"late".to_vec(), active),
            reply: put_reply,
        };
        let download = || {
            let (reply, result) = tokio::sync::oneshot::channel();
            (
                Event::Download {
                    account: "bob".into(),
                    credential: credential.clone(),
                    id: owned.artifact.clone(),
                    reply,
                },
                result,
            )
        };
        let (before, mut before_result) = download();
        state.handle(before);
        assert_eq!(
            before_result.try_recv().unwrap().unwrap().unwrap().data,
            b"published"
        );
        let (pending_download, mut download_result) = download();
        state.store.execute_for_test(
            "UPDATE channel_invites SET pending=1,invited_by='Alice' WHERE channel='#gone' AND account='bob';
             CREATE TRIGGER refuse_stage_removal BEFORE DELETE ON staged
             WHEN old.channel='#gone' AND old.account='bob' BEGIN SELECT RAISE(ABORT,'stage deletion fault'); END;",
        ).unwrap();
        send(
            &mut state,
            2,
            &format!(
                "@+airc-attach={}@0 BATCH +late draft/multiline #gone",
                staged.artifact
            ),
        );
        send(&mut state, 2, "@batch=late PRIVMSG #gone :[Image #1]");
        // Both admitted HTTP work and the open multiline batch wait behind a
        // grant mutation. An aborted mutation changes neither the mirror nor the batch.
        for wire in wires.iter_mut().chain([&mut second]) {
            drain(wire);
        }
        let error = state
            .change_channel_access("#gone", crate::store::ChannelAccessChange::Revoke("bob"))
            .unwrap_err();
        assert!(
            error.to_string().contains("stage deletion fault"),
            "{error:#}"
        );
        assert!(state.joined(2, "#gone") && state.joined(3, "#gone"));
        assert!(state.store.staged(&staged.artifact).unwrap().is_some());
        assert_eq!(
            state.store.invite_for_test("#gone", "bob").unwrap(),
            Some((true, Some("Alice".into())))
        );
        assert!(matches!(
            state
                .store
                .upload_row("bob", &key)
                .unwrap()
                .unwrap()
                .location,
            crate::store::Location::Open
        ));
        assert!(state.clients[&2].batch.is_some());
        assert!(drain(&mut wires[1]).is_empty());
        state
            .store
            .execute_for_test("DROP TRIGGER refuse_stage_removal;")
            .unwrap();
        state
            .change_channel_access("#gone", crate::store::ChannelAccessChange::Revoke("bob"))
            .unwrap();
        assert!(state.credentials.contains_key("bob") && state.joined(2, "#space"));
        assert!(state.clients[&2].batch.is_none());
        assert!(
            !state
                .store
                .channel_access("#gone")
                .unwrap()
                .grants
                .contains("bob")
        );
        assert!(state.store.staged(&staged.artifact).unwrap().is_none());
        assert!(
            state
                .store
                .invite_for_test("#gone", "bob")
                .unwrap()
                .is_none()
        );
        assert!(state.store.upload_row("bob", &key).unwrap().is_none());
        assert!(matches!(
            state
                .store
                .upload_row("bob", &owned)
                .unwrap()
                .unwrap()
                .location,
            crate::store::Location::Published { .. }
        ));
        assert_eq!(
            state.store.artifact(&owned.artifact).unwrap().unwrap().data,
            b"published"
        );
        let initial = drain(&mut wires[1]);
        assert_eq!(initial.matches("KICK #gone").count(), 1, "{initial}");
        assert!(initial.contains("KICK #gone bob"));
        assert!(drain(&mut second).contains("KICK #gone another-bob"));
        state.handle(pending_put);
        let put_error = put_result.try_recv().unwrap().unwrap_err();
        assert_eq!(
            put_error.downcast_ref::<UploadRefusal>().unwrap().code,
            "not-found"
        );
        state.handle(pending_download);
        assert!(download_result.try_recv().unwrap().unwrap().is_none());
        assert!(
            state
                .admit_put(
                    &crate::upload::Scope {
                        account: "bob".into(),
                        channel: "#gone".into(),
                        staged: false,
                    },
                    &credential,
                    &owned
                )
                .is_err()
        );
        assert!(state.test_begin("bob", "#gone", false, b"new").is_err());
        let history = |state: &State| {
            state
                .store
                .history("#gone")
                .unwrap()
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>()
        };
        let before_history = history(&state);
        drain(&mut wires[0]);
        {
            let mut command = |line: &str| {
                send(&mut state, 2, line);
                drain(&mut wires[1])
            };
            for silent in [
                "@batch=late PRIVMSG #gone :ignored",
                "BATCH -late",
                "NOTICE #gone :silent",
            ] {
                assert_eq!(command(silent), "", "unexpected reply to {silent}");
            }
            for line in [
                "PRIVMSG #gone :late chat",
                "@+typing=active TAGMSG #gone",
                &format!(
                    "@+airc-attach={}@0 PRIVMSG #gone :[Image #1]",
                    staged.artifact
                ),
            ] {
                let output = command(line);
                assert!(output.contains("404 bob #gone"), "{line}: {output}");
                assert_eq!(output.lines().count(), 1, "{line}: {output}");
            }
            for (line, rejected, forbidden) in [
                ("NAMES #gone", "442 bob #gone", "353 bob"),
                ("WHO #gone", "315 bob #gone", "352 bob"),
                ("TOPIC #gone", "442 bob #gone", "332 bob"),
                ("MODE #gone", "442 bob #gone", "324 bob"),
                ("JOIN #gone", "473 bob #gone", "JOIN :#gone"),
                (
                    "CHATHISTORY LATEST #gone * 2",
                    "FAIL CHATHISTORY INVALID_TARGET #gone",
                    "BATCH",
                ),
                (
                    "PINS READ #gone * 1",
                    "FAIL PINS INVALID_TARGET READ #gone",
                    "BATCH",
                ),
                (
                    "PINS LIST #gone * 1",
                    "FAIL PINS INVALID_TARGET LIST #gone",
                    "BATCH",
                ),
            ] {
                let output = command(line);
                assert!(
                    output.contains(rejected) && !output.contains(forbidden),
                    "{line}: {output}"
                );
                assert_eq!(output.lines().count(), 1, "{line}: {output}");
            }
            for (line, result, excluded) in [
                ("LIST", "322 bob #space", "322 bob #gone"),
                ("CATCHUP", "CATCHUP CHANNEL #space", "CATCHUP CHANNEL #gone"),
                (
                    "CHATHISTORY TARGETS timestamp=1970-01-01T00:00:00.000Z timestamp=2100-01-01T00:00:00.000Z 10",
                    "CHATHISTORY TARGETS #space",
                    "CHATHISTORY TARGETS #gone",
                ),
            ] {
                let output = command(line);
                assert!(
                    output.contains(result) && !output.contains(excluded),
                    "{line}: {output}"
                );
            }
        }
        assert!(drain(&mut wires[0]).is_empty());
        assert!(drain(&mut second).is_empty());
        assert_eq!(history(&state), before_history);
        for id in [1, 2, 3] {
            state.clients.get_mut(&id).unwrap().caps.extend(
                [
                    "message-tags",
                    "server-time",
                    "batch",
                    system_protocol::CAP,
                    system_protocol::CHANNELS,
                ]
                .map(str::to_owned),
            );
        }
        let post = |state: &mut State, to| {
            state.local_system_publish(super::super::LocalPublish {
                source: "yoloctl".into(),
                envelope: crate::system::Envelope::new(
                    "yoloctl.activity",
                    "info",
                    "selection",
                    None,
                )
                .unwrap(),
                to,
            })
        };
        for to in [
            super::super::LocalTarget::Accounts(vec!["bob".into()]),
            super::super::LocalTarget::JoinedAccount("bob".into()),
        ] {
            let posted = post(&mut state, to);
            let rows = posted["result"]["records"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "{posted}");
            assert_eq!(rows[0]["channel"], "#space");
        }
        for wire in wires.iter_mut().chain([&mut second]) {
            drain(wire);
        }
        let posted = post(
            &mut state,
            super::super::LocalTarget::Channels(vec!["#gone".into(), "#space".into()]),
        );
        assert_eq!(posted["result"]["records"].as_array().unwrap().len(), 2);
        for (wire, visible) in wires.iter_mut().zip(["#gone,#space", "#space"]) {
            let output = drain(wire);
            let frames = output
                .lines()
                .map(|line| Message::parse(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(frames.len(), 1, "{output}");
            assert_eq!(frames[0].command, "SYSTEM");
            assert_eq!(frames[0].tags[system_protocol::CHANNELS], visible);
        }
        assert!(drain(&mut second).is_empty());
    }

    #[test]
    fn a_download_admitted_before_rotation_requires_the_current_credential() {
        let (mut state, _wires, mut config, _directory) = deletion_state();
        let id = state
            .test_upload("bob", "#space", false, b"owned download")
            .unwrap()
            .reservation
            .artifact;
        let event = |credential| {
            let (reply, result) = tokio::sync::oneshot::channel();
            (
                Event::Download {
                    account: "bob".into(),
                    credential,
                    id: id.clone(),
                    reply,
                },
                result,
            )
        };
        let (pending, mut stale_reply) = event(token_hash("test"));
        let rotated = token_hash("rotated");
        config.accounts[1].token_sha256 = rotated.clone();
        config.membership_generation = Some(2);
        assert_eq!(state.reload(config, "two".into())["ok"], true);
        assert!(state.may_read("bob", "#space"));
        state.handle(pending);
        assert!(stale_reply.try_recv().unwrap().unwrap().is_none());
        let (current, mut current_reply) = event(rotated);
        state.handle(current);
        assert_eq!(
            current_reply.try_recv().unwrap().unwrap().unwrap().data,
            b"owned download"
        );
    }

    #[test]
    fn operator_eligibility_changes_revoke_roles_without_granting_or_removing_access() {
        let (mut state, mut outputs, mut config, _directory) = deletion_state();
        let mode = |state: &mut State| {
            state.handle(Event::Message(
                1,
                Message::parse("MODE #gone +o bob").unwrap(),
            ));
        };
        for wire in &mut outputs {
            drain(wire);
        }
        mode(&mut state);
        assert!(drain(&mut outputs[0]).contains("696 alice #gone o bob"));
        assert!(!state.channels["#gone"].members[&2].op);
        config.channels[1].operators.push("bob".into());
        config.membership_generation = Some(2);
        assert_eq!(state.reload(config.clone(), "two".into())["ok"], true);
        assert!(!state.channels["#gone"].members[&2].op);
        mode(&mut state);
        assert!(state.channels["#gone"].members[&2].op);
        config.channels[1].operators.pop();
        config.membership_generation = Some(3);
        assert_eq!(state.reload(config.clone(), "three".into())["ok"], true);
        assert!(!state.channels["#gone"].members[&2].op);
        assert!(state.joined(2, "#gone"));
        let output = drain(&mut outputs[1]);
        assert!(
            output
                .lines()
                .filter_map(|line| Message::parse(line).ok())
                .any(
                    |message| message.command == "MODE" && message.params == ["#gone", "-o", "bob"]
                ),
            "{output}"
        );
        config.channels[1].operators.clear();
        config.membership_generation = Some(4);
        let failed = state.reload(config.clone(), "four".into());
        assert_eq!(failed["code"], "STORAGE_ERROR", "{failed}");
        assert!(state.channels["#gone"].members[&1].op);
        assert!(state.joined(2, "#gone"));
        let identity = state.store.channel_status("#gone").unwrap();
        drop(state);
        let error = Store::open(&config).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("eligible operator for restricted channel #gone"),
            "{error:#}"
        );
        let mut removed = config.clone();
        removed.accounts.retain(|account| account.name != "alice");
        removed.channels[0].operators = vec!["bob".into()];
        let error = Store::open(&removed).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("eligible operator for restricted channel #gone"),
            "{error:#}"
        );
        config.channels[1].operators = vec!["bob".into()];
        let store = Store::open(&config).unwrap();
        assert_eq!(store.channel_status("#gone").unwrap(), identity);
        assert_eq!(
            store.channel_access("#gone").unwrap().grants,
            BTreeSet::from(["alice".into(), "bob".into()])
        );
    }

    #[test]
    fn upload_reconciles_a_late_commit_error_before_broadcast_and_pin_invalidation() {
        let (mut state, mut outputs, _config, _directory) = deletion_state();
        let original = state.store.history("#space").unwrap()[0].id.clone();
        state.store.add_pin("#space", &original, "alice").unwrap();
        state
            .store
            .execute_for_test(&format!(
                "UPDATE messages SET time='2000-01-01T00:00:00.000Z' WHERE id='{original}'"
            ))
            .unwrap();
        let revision = state.channels["#space"].pins.revision;
        let sequence = state.store.latest_message_seq;
        for output in &mut outputs {
            drain(output);
        }

        state.store.upload_commit_fault = Some(crate::store::UploadCommitFault::LateError);
        let receipt = state
            .test_upload("alice", "#space", false, b"durable despite error")
            .unwrap();
        let value = serde_json::to_value(receipt).unwrap();
        let msgid = value["msgid"].as_str().unwrap();
        assert_eq!(state.store.latest_message_seq, sequence + 1);
        assert!(state.channels["#space"].pins.revision > revision);
        let history = state.store.history("#space").unwrap();
        assert_eq!(history.last().unwrap().id, msgid);
        assert!(!history.iter().any(|entry| entry.id == original));
        for output in &mut outputs {
            assert_eq!(
                drain(output)
                    .lines()
                    .filter(|line| line.contains(msgid))
                    .count(),
                1
            );
        }
        assert!(state.take_fatal_error().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn upload_reconciliation_failure_stops_the_supervisor() {
        use tokio::{io::AsyncWriteExt, net::UnixStream};

        let directory = tempfile::tempdir().unwrap();
        let (_state, _outputs, mut config, _other_directory) = deletion_state();
        config.database = directory.path().join("store.db");
        // Private paths cannot be reused by an unrelated ephemeral TCP listener
        // while we check that the supervisor has closed both of its listeners.
        config.listen = None;
        config.listen_unix = Some(directory.path().join("irc.sock"));
        let artifacts = config.artifacts.as_mut().unwrap();
        artifacts.listen = None;
        artifacts.listen_unix = Some(directory.path().join("artifacts.sock"));
        artifacts.public_url = "http://airc.local".into();
        let mut server = super::super::start_inner(
            config.clone(),
            None,
            None,
            Some(crate::store::UploadCommitFault::ReconciliationError),
        )
        .await
        .unwrap();
        let irc = server.unix.clone().unwrap();
        let artifact_socket = server.artifact_unix.clone().unwrap();
        // Keep links to the same socket inodes so removing the published
        // paths cannot hide a listener that remains open after shutdown.
        let irc_probe = directory.path().join("irc.probe");
        let artifact_probe = directory.path().join("artifacts.probe");
        std::fs::hard_link(&irc, &irc_probe).unwrap();
        std::fs::hard_link(&artifact_socket, &artifact_probe).unwrap();
        let stream = UnixStream::connect(&irc_probe).await.unwrap();
        let mut stream = tokio::io::BufReader::new(stream);
        stream
            .get_mut()
            .write_all(b"PASS alice:test\r\nNICK alice\r\nUSER alice 0 * :Alice\r\nJOIN #space\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = crate::protocol::read_line(&mut stream, 4608)
                    .await
                    .unwrap()
                    .unwrap();
                if Message::parse(&frame).unwrap().command == "366" {
                    break;
                }
            }
        })
        .await
        .unwrap();

        let http = reqwest::Client::builder()
            .no_proxy()
            .unix_socket(artifact_probe.as_path())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let endpoint = "http://airc.local/v2/channels/%23space/artifacts";
        let begin = http
            .post(format!("{endpoint}/begin"))
            .basic_auth("alice", Some("test"))
            .json(&crate::upload::Preparation {
                upload: uuid::Uuid::new_v4().to_string(),
                filename: "late.txt".into(),
                bytes: 1,
                sha256: crate::config::token_hash_bytes(b"x"),
            })
            .send()
            .await
            .unwrap();
        assert_eq!(begin.status(), 201);
        let reply: crate::upload::BeginReply = begin.json().await.unwrap();
        let key = reply.reservation;
        let submit = http
            .put(format!("{endpoint}/{}/{}", key.upload, key.artifact))
            .basic_auth("alice", Some("test"))
            .header(crate::upload::STORE_HEADER, &key.store)
            .header(crate::upload::INCARNATION_HEADER, &key.incarnation)
            .body("x")
            .send()
            .await;
        assert!(submit.is_err());
        let error = tokio::time::timeout(Duration::from_secs(5), server.wait())
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected upload reconciliation failure"),
            "{error:#}"
        );
        // Check both paths before yielding to a connection probe.
        for socket in [&irc, &artifact_socket] {
            assert!(
                std::fs::symlink_metadata(socket)
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
                "owned socket not removed: {}",
                socket.display()
            );
        }
        for socket in [&irc_probe, &artifact_probe] {
            let error = UnixStream::connect(socket).await.err();
            assert_eq!(
                error.as_ref().map(std::io::Error::kind),
                Some(std::io::ErrorKind::ConnectionRefused),
                "socket did not refuse a connection: {}",
                socket.display()
            );
        }
        let store = Store::open(&config).unwrap();
        assert_eq!(store.artifact(&key.artifact).unwrap().unwrap().data, b"x");
        assert_eq!(store.history("#space").unwrap().len(), 1);
    }

    #[test]
    fn upload_lookup_distinguishes_revoked_access_and_a_verified_replacement() {
        let (mut state, _outputs, config, _directory) = deletion_state();
        let credential = config
            .accounts
            .iter()
            .find(|account| account.name == "bob")
            .unwrap()
            .token_sha256
            .clone();
        let (scope, key) = state
            .test_begin("bob", "#gone", false, b"published")
            .unwrap();
        state
            .put_upload(scope.clone(), key.clone(), b"published")
            .unwrap();
        state
            .change_channel_access("#gone", crate::store::ChannelAccessChange::Revoke("bob"))
            .unwrap();
        let resolve =
            |state: &mut State, scope: crate::upload::Scope, key: crate::upload::Reservation| {
                let (reply, mut rx) = tokio::sync::oneshot::channel();
                state.handle(Event::Upload {
                    scope,
                    credential: credential.clone(),
                    action: super::super::http::UploadAction::Resolve(key),
                    reply,
                });
                let error = rx.try_recv().unwrap().unwrap_err();
                let refusal = error.downcast_ref::<UploadRefusal>().unwrap();
                (refusal.status, refusal.code, refusal.reason)
            };
        assert_eq!(
            resolve(&mut state, scope.clone(), key.clone()),
            (404, "not-found", "No such channel")
        );
        // A retained owned receipt verifies the original lifecycle identity.
        state.store.execute_for_test(
            "UPDATE channel_lifecycle SET id='12345678-1234-4234-8234-123456789012' WHERE name='#gone'",
        ).unwrap();
        state.access.get_mut("#gone").unwrap().incarnation =
            "12345678-1234-4234-8234-123456789012".into();
        assert_eq!(
            resolve(&mut state, scope, key),
            (404, "channel-replaced", crate::upload::REPLACED)
        );
        assert!(state.take_fatal_error().is_none());
    }

    #[test]
    fn reload_deletes_only_an_explicitly_listed_channel_in_one_transaction() {
        let (mut state, mut outputs, config, _directory) = deletion_state();
        let seeded = [2, 1, 1, 1, 1];
        assert_eq!(state.store.rows_for_test("#gone"), seeded);
        let space = state.store.rows_for_test("#space");
        let unchanged = |state: &State| {
            assert_eq!(state.store.rows_for_test("#gone"), seeded);
            assert_eq!(state.config.membership_generation, Some(1));
            assert_eq!(state.digest.as_deref(), Some("one"));
            assert_eq!(state.channels["#gone"].members.len(), 2);
            assert!(state.may_read("bob", "#gone"));
        };
        // Omission alone is no deletion intent.
        let mut omitted = config.clone();
        omitted.channels.retain(|c| c.name != "#gone");
        omitted.membership_generation = Some(2);
        let reply = state.reload(omitted.clone(), "two".into());
        assert_eq!(reply["code"], "RESTART_REQUIRED", "{reply}");
        unchanged(&state);
        // Stale or conflicting generations purge nothing either.
        let mut deleted = omitted.clone();
        deleted.removed_channels = vec!["#gone".into()];
        for (generation, digest, code) in [
            (0, "zero", "GENERATION_STALE"),
            (1, "other", "GENERATION_CONFLICT"),
        ] {
            let mut candidate = deleted.clone();
            candidate.membership_generation = Some(generation);
            assert_eq!(state.reload(candidate, digest.into())["code"], code);
            unchanged(&state);
        }
        // A failed addition in the same reload rolls the purge back too.
        let mut mixed = deleted.clone();
        mixed.channels.push(ChannelConfig {
            name: "#new".into(),
            initial_mode: crate::config::InitialChannelMode::Open,
            operators: vec![],
            moderated: false,
            ..ChannelConfig::default()
        });
        state
            .store
            .execute_for_test(
                "CREATE TRIGGER bad_topic AFTER INSERT ON channels WHEN new.name='#new' BEGIN
                   UPDATE channels SET topic='bad' || char(10) || 'topic' WHERE name=new.name;
                 END;",
            )
            .unwrap();
        let reply = state.reload(mixed.clone(), "two".into());
        assert_eq!(reply["code"], "STORAGE_ERROR", "{reply}");
        assert!(
            reply.to_string().contains("invalid stored topic"),
            "{reply}"
        );
        unchanged(&state);
        assert!(!state.channels.contains_key("#new"));
        // Before the deletion applies, alice opens a multiline batch for #gone.
        for line in [
            "BATCH +late draft/multiline #gone",
            "@batch=late PRIVMSG #gone :queued before deletion",
        ] {
            state.handle(Event::Message(1, Message::parse(line).unwrap()));
        }
        for output in &mut outputs {
            drain(output);
        }
        let late =
            [false, true].map(|staged| state.test_begin("bob", "#gone", staged, b"late").unwrap());
        // Repaired storage: the purge and the addition commit together.
        state
            .store
            .execute_for_test("DROP TRIGGER bad_topic")
            .unwrap();
        let reply = state.reload(mixed.clone(), "two".into());
        let result = &reply["result"];
        assert_eq!(result["applied_generation"], 2, "{reply}");
        assert_eq!(result["deleted"], serde_json::json!(["#gone"]));
        assert_eq!(result["kicked_count"], 0);
        assert_eq!(state.store.rows_for_test("#gone"), [0; 5]);
        assert_eq!(state.store.rows_for_test("#space"), space);
        assert!(!state.channels.contains_key("#gone") && state.channels.contains_key("#new"));
        assert_eq!(state.channels["#space"].members.len(), 2);
        assert!(!state.may_read("bob", "#gone"));
        for (output, nick) in outputs.iter_mut().zip(["alice", "bob"]) {
            let sent = drain(output);
            assert!(
                sent.contains(&format!(":test.airc KICK #gone {nick} :Channel deleted")),
                "{sent}"
            );
        }
        // Requests after the purge are refused and cannot reintroduce rows.
        for line in [
            "JOIN #gone",
            "PRIVMSG #gone :late",
            "TOPIC #gone :late",
            "CHATHISTORY LATEST #gone * 10",
        ] {
            state.handle(Event::Message(2, Message::parse(line).unwrap()));
        }
        let sent = drain(&mut outputs[1]);
        assert!(
            sent.contains("403 bob #gone :No accessible channel"),
            "{sent}"
        );
        assert!(sent.contains("442 bob #gone"), "{sent}");
        assert!(
            sent.contains("FAIL CHATHISTORY INVALID_TARGET #gone"),
            "{sent}"
        );
        assert!(
            !sent.contains("queued before deletion") && !sent.contains("PRIVMSG"),
            "{sent}"
        );
        assert!(state.test_upload("bob", "#gone", true, b"x").is_err());
        assert!(state.test_upload("bob", "#gone", false, b"x").is_err());
        assert_eq!(state.store.rows_for_test("#gone"), [0; 5]);
        // Repeating the intent for an absent channel is harmless.
        let mut again = mixed.clone();
        again.membership_generation = Some(3);
        let reply = state.reload(again.clone(), "three".into());
        assert_eq!(reply["result"]["deleted"], serde_json::json!([]), "{reply}");
        // A same-name channel created later starts empty.
        let mut recreated = again;
        recreated.removed_channels.clear();
        let mut channel = config.channels[1].clone();
        channel.members = None;
        channel.initial_mode = crate::config::InitialChannelMode::Open;
        recreated.channels.push(channel);
        recreated.membership_generation = Some(4);
        assert_eq!(state.reload(recreated, "four".into())["ok"], true);
        let gone = &state.channels["#gone"];
        assert!(gone.topic.is_empty() && gone.bans.is_empty() && gone.members.is_empty());
        assert!(state.store.history("#gone").unwrap().is_empty());
        state.handle(Event::Message(2, Message::parse("JOIN #gone").unwrap()));
        assert!(drain(&mut outputs[1]).contains("331 bob #gone"));
        // alice's batch, opened before the deletion, cannot post into the
        // successor. The deletion already aborted it and discarded its reference.
        for line in [
            "JOIN #gone",
            "@batch=late PRIVMSG #gone :after recreation",
            "BATCH -late",
        ] {
            state.handle(Event::Message(1, Message::parse(line).unwrap()));
        }
        let sent = drain(&mut outputs[0]);
        assert!(!sent.contains("queued before deletion"), "{sent}");
        assert!(state.clients[&1].batch.is_none());
        assert!(state.store.history("#gone").unwrap().is_empty());
        let relayed = drain(&mut outputs[1]);
        assert!(!relayed.contains("PRIVMSG"), "{relayed}");
        // Uploads admitted before the deletion (generation 1) whose bodies
        // finish only now, after recreation and rejoin, land nowhere; the
        // unrelated #space keeps accepting them, and a fresh admission works.
        for (scope, key) in late {
            assert!(state.put_upload(scope, key, b"late").is_err());
        }
        assert_eq!(state.store.rows_for_test("#gone"), [0, 0, 0, 0, 1]);
        assert!(state.test_upload("bob", "#space", true, b"late").is_ok());
        assert!(state.test_upload("bob", "#space", false, b"late").is_ok());
        assert!(state.test_upload("bob", "#gone", true, b"fresh").is_ok());
    }
}
