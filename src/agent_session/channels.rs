//! Named-session channel state (saved-state version 2): the durable followed
//! preference, current-connection membership/topic evidence, refusals,
//! quarantine and caller-identified join/part/topic controls.
//!
//! Server ACLs remain authoritative. A followed channel is only a preference
//! for explicit reconnect; membership is evidence from this connection alone.
use super::history::{JoinHistory, Notice};
use crate::{
    client::{
        ReadIds,
        invites::{self, Action, JOIN_REFUSALS, Join, Moderation, ModerationReply, Offer, Offers},
        optional_text, own_prefix, server_numeric, topic_message,
    },
    protocol::{Message, READ_ID_REPLY, fold, valid_channel, valid_inviter, valid_nick},
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

/// Distinct channel keys across followed, membership, refusals, quarantine
/// and topics. Managed deployments allow at most 16 channels.
pub(super) const MAX_CHANNELS: usize = 128;
/// Retained channel control receipts (independent of the 32 send receipts).
const MAX_CONTROLS: usize = 32;
const MAX_REASON: usize = 256;
const MAX_DETAIL: usize = 512;
const MAX_TOPIC: usize = 200;
/// Automatic JOIN setup (initial topic and NAMES) must end within this bound.
pub(super) const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Join,
    Part,
    Topic,
    Invite,
    Kick,
}

impl Kind {
    fn moderation(self) -> Option<Action> {
        match self {
            Self::Invite => Some(Action::Invite),
            Self::Kick => Some(Action::Kick),
            _ => None,
        }
    }

    fn changes_membership(self) -> bool {
        matches!(self, Self::Join | Self::Part)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Presence {
    Joined,
    Absent,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Outcome {
    Pending,
    Confirmed,
    Refused,
    Uncertain,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Membership {
    pub channel: String,
    pub epoch: String,
    pub state: Presence,
}

/// Topic evidence from one connection. Empty text with `known` means no topic.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Topic {
    pub channel: String,
    pub epoch: String,
    pub known: bool,
    pub text: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Refusal {
    pub channel: String,
    pub epoch: String,
    pub code: String,
    pub reason: String,
}

/// A target excluded from startup rejoin until an explicit join or part.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Quarantine {
    pub channel: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

/// One caller-identified control and its exact request binding.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Control {
    pub operation_id: String,
    pub epoch: String,
    pub kind: Kind,
    pub channel: String,
    /// Requested topic: absent queries, empty clears. Never null.
    #[serde(
        default,
        deserialize_with = "optional_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub topic: Option<String>,
    #[serde(
        default,
        deserialize_with = "optional_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub nick: Option<String>,
    pub outcome: Outcome,
    pub detail: String,
}

impl Control {
    fn binds(&self, request: &Request) -> bool {
        self.kind == request.kind
            && fold(&self.channel) == fold(&request.channel)
            && self.topic == request.topic
            && self.nick.as_deref().map(fold) == request.nick.as_deref().map(fold)
    }
}

/// The single unresolved control. Its receipt holds the request binding.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pending {
    pub operation_id: String,
    /// Follow preference before this control, restored if it is refused.
    pub followed: bool,
}

#[derive(Clone)]
struct SetupRead {
    label: Option<String>,
    until: Instant,
}

impl SetupRead {
    fn accepts(&self, message: &Message, now: Instant) -> bool {
        message.tags.get(READ_ID_REPLY) == self.label.as_ref()
            && (self.label.is_none() || now < self.until)
    }
}

/// A JOIN snapshot has two terminal replies; either can be repaired separately.
struct Setup {
    topic: Option<SetupRead>,
    names: Option<SetupRead>,
    needs_topic: bool,
    needs_names: bool,
    probed_topic: bool,
    probed_names: bool,
    newer: bool,
    warned: bool,
}

impl Setup {
    fn complete(&self) -> bool {
        !self.needs_topic && !self.needs_names
    }

    fn blocks_legacy_query(&self) -> bool {
        self.topic.is_some()
            || self.names.is_some()
            || (self.needs_topic && !self.probed_topic)
            || (self.needs_names && !self.probed_names)
    }
}

fn topic_snapshot(message: &Message) -> Option<&str> {
    match message.command.as_str() {
        "331" if message.params.len() >= 2 => Some(""),
        "332" => message
            .params
            .get(2)
            .map(String::as_str)
            .filter(|text| valid_topic(text)),
        _ => None,
    }
}

/// Evidence and identity of the live connection; never persisted.
#[derive(Default)]
pub(super) struct Live {
    pub epoch: String,
    pub nick: String,
    pub account: String,
    /// Server name proven at registration; numerics must carry it.
    pub server: String,
    setup: BTreeMap<String, Setup>,
    // Earlier unlabelled JOIN/NAMES exchanges may outlive membership.
    legacy_names: BTreeMap<String, usize>,
    legacy_names_denial: BTreeSet<String>,
    legacy_topics: BTreeSet<String>,
    control_read: Option<String>,
    control_id: Option<String>,
    control_topic_revision: Option<u64>,
    topic_revisions: BTreeMap<String, u64>,
    pub reads: ReadIds,
    pub page_limit: Option<usize>,
    pub history: JoinHistory,
    pub invites: Option<Offers>,
    pub invite_join: Option<Join>,
    pub startup_join: Option<String>,
    pub startup_dirty: bool,
    refused_invites: BTreeSet<String>,
    /// Quiet membership/topic changes that still need saving.
    pub dirty: bool,
}

/// A validated channel control from named IPC.
pub(super) struct Request {
    pub operation_id: String,
    pub kind: Kind,
    pub channel: String,
    pub topic: Option<String>,
    pub nick: Option<String>,
    /// An accepted PART waiting for the automatic JOIN to settle.
    pub after_invited_join: bool,
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            valid_operation_id(&self.operation_id),
            "operation_id must be 32 lowercase hexadecimal digits"
        );
        ensure!(valid_channel(&self.channel), "invalid channel");
        ensure!(
            self.kind == Kind::Topic || self.topic.is_none(),
            "only topic controls carry text"
        );
        ensure!(
            self.kind.moderation().is_some() == self.nick.is_some(),
            "only invite and kick controls require a nickname"
        );
        self.message()?.encode()?;
        Ok(())
    }

    fn message(&self) -> Result<Message> {
        match self.kind {
            Kind::Join => Ok(Message::new("JOIN", [&self.channel])),
            Kind::Part => Ok(Message::new("PART", [&self.channel])),
            Kind::Topic => topic_message(&self.channel, self.topic.as_deref()),
            Kind::Invite | Kind::Kick => self
                .kind
                .moderation()
                .unwrap()
                .message(&self.channel, self.nick.as_deref().unwrap_or_default()),
        }
    }
}

/// A control decided locally, or one to write to the network exactly once.
pub(super) enum Begin {
    Done { ok: bool, text: String },
    Send(Message),
}

/// Membership changes that the session acts on beyond saving them.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Change {
    None,
    /// A fresh authentic self JOIN on this connection.
    Joined(String),
    Kicked(String),
}

pub(super) fn valid_operation_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_epoch(epoch: &str) -> bool {
    (1..=64).contains(&epoch.len()) && epoch.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
}

fn valid_topic(text: &str) -> bool {
    text.len() <= MAX_TOPIC && !text.contains(['\r', '\n', '\0'])
}

/// Truncate at a UTF-8 boundary; stored text is display-escaped when shown.
fn bounded(text: &str, limit: usize) -> String {
    let mut end = text.len().min(limit);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

fn key(keys: &mut BTreeSet<String>, key: &str, channel: &str) -> Result<()> {
    ensure!(
        valid_channel(channel) && fold(channel) == key,
        "invalid saved channel key"
    );
    keys.insert(key.to_owned());
    Ok(())
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Channels {
    /// Display spellings sorted by IRC fold; an explicit empty list stays empty.
    pub followed: Vec<String>,
    /// Inviter of a saved follow awaiting its first confirmed self JOIN (v6).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub invited_by: BTreeMap<String, String>,
    pub membership: BTreeMap<String, Membership>,
    pub refusals: BTreeMap<String, Refusal>,
    pub quarantine: BTreeMap<String, Quarantine>,
    pub topics: BTreeMap<String, Topic>,
    pub pending: Option<Pending>,
    pub receipts: VecDeque<Control>,
    #[serde(skip)]
    pub live: Live,
}

impl Channels {
    /// A new session or a version-1 upgrade follows the original configured channels.
    pub fn seeded(configured: &[String]) -> Result<Self> {
        let mut channels = Self::default();
        for channel in configured {
            channels.follow(channel, true);
        }
        channels.validate()?;
        Ok(channels)
    }

    pub fn validate(&self) -> Result<()> {
        let mut keys = BTreeSet::new();
        let mut previous: Option<String> = None;
        for channel in &self.followed {
            let folded = fold(channel);
            ensure!(
                valid_channel(channel) && previous.as_ref().is_none_or(|p| *p < folded),
                "followed channels must be valid, unique and sorted"
            );
            keys.insert(folded.clone());
            previous = Some(folded);
        }
        for (key, inviter) in &self.invited_by {
            ensure!(
                keys.contains(key) && valid_inviter(inviter),
                "invalid saved channel inviter"
            );
        }
        for (k, m) in &self.membership {
            key(&mut keys, k, &m.channel)?;
            ensure!(valid_epoch(&m.epoch), "invalid membership epoch");
        }
        for (k, r) in &self.refusals {
            key(&mut keys, k, &r.channel)?;
            ensure!(
                valid_epoch(&r.epoch)
                    && (1..=16).contains(&r.code.len())
                    && r.code.bytes().all(|b| b.is_ascii_alphanumeric())
                    && r.reason.len() <= MAX_REASON,
                "invalid channel refusal"
            );
        }
        for (k, q) in &self.quarantine {
            key(&mut keys, k, &q.channel)?;
            ensure!(
                q.reason.len() <= MAX_REASON
                    && q.operation_id.as_deref().is_none_or(valid_operation_id),
                "invalid saved state for a channel blocked from automatic rejoin"
            );
        }
        for (k, t) in &self.topics {
            key(&mut keys, k, &t.channel)?;
            ensure!(
                valid_epoch(&t.epoch) && valid_topic(&t.text) && (t.known || t.text.is_empty()),
                "invalid topic snapshot"
            );
        }
        ensure!(
            self.receipts.len() <= MAX_CONTROLS,
            "too many channel control receipts"
        );
        let mut ids = BTreeSet::new();
        for r in &self.receipts {
            ensure!(
                valid_operation_id(&r.operation_id)
                    && ids.insert(r.operation_id.as_str())
                    && valid_channel(&r.channel)
                    && valid_epoch(&r.epoch)
                    && r.detail.len() <= MAX_DETAIL
                    && (r.kind == Kind::Topic || r.topic.is_none())
                    && r.topic.as_deref().is_none_or(valid_topic)
                    && (r.kind.moderation().is_some() == r.nick.is_some())
                    && r.nick.as_deref().is_none_or(valid_nick),
                "invalid channel control receipt"
            );
        }
        let pending = self
            .receipts
            .iter()
            .filter(|r| r.outcome == Outcome::Pending)
            .collect::<Vec<_>>();
        ensure!(
            match &self.pending {
                None => pending.is_empty(),
                Some(p) => pending.len() == 1 && pending[0].operation_id == p.operation_id,
            },
            "pending control does not match its receipt"
        );
        if let Some(channel) = self.reserved_membership() {
            keys.insert(fold(channel));
        }
        ensure!(
            keys.len() <= MAX_CHANNELS,
            "more than {MAX_CHANNELS} tracked channels"
        );
        Ok(())
    }

    pub fn has_moderation(&self) -> bool {
        self.receipts
            .iter()
            .any(|receipt| receipt.kind.moderation().is_some())
    }

    fn reserved_membership(&self) -> Option<&str> {
        self.pending_receipt()
            .filter(|receipt| receipt.kind.changes_membership())
            .map(|receipt| receipt.channel.as_str())
    }

    pub fn durable_copy(&self) -> Self {
        Self {
            followed: self.followed.clone(),
            invited_by: self.invited_by.clone(),
            membership: self.membership.clone(),
            refusals: self.refusals.clone(),
            quarantine: self.quarantine.clone(),
            topics: self.topics.clone(),
            pending: self.pending.clone(),
            receipts: self.receipts.clone(),
            live: Live::default(),
        }
    }

    fn keys(&self) -> BTreeSet<String> {
        self.followed
            .iter()
            .map(|c| fold(c))
            .chain(self.membership.keys().cloned())
            .chain(self.refusals.keys().cloned())
            .chain(self.quarantine.keys().cloned())
            .chain(self.topics.keys().cloned())
            .chain(self.reserved_membership().map(fold))
            .collect()
    }

    fn tracked_keys(&self) -> BTreeSet<String> {
        let mut keys = self.keys();
        keys.extend(self.live.legacy_names.keys().cloned());
        keys.extend(self.live.legacy_topics.iter().cloned());
        keys.extend(self.live.history.draining().cloned());
        keys
    }

    fn room_for(&self, key: &str) -> bool {
        let keys = self.tracked_keys();
        keys.contains(key) || keys.len() < MAX_CHANNELS
    }

    pub fn next_invite(&mut self) -> (Option<Offer>, Option<String>) {
        let Some(mut offers) = self.live.invites.take() else {
            return (None, None);
        };
        let keys = self.tracked_keys();
        let room =
            |offer: &Offer| keys.len() < MAX_CHANNELS || keys.contains(&fold(&offer.channel));
        let offer =
            offers.pop_ready(|offer| room(offer) && !self.legacy_refusal_pending(&offer.channel));
        let warning = offers
            .capacity_notice(|offer| !room(offer))
            .map(|channel| self.invite_capacity(&channel));
        self.live.invites = Some(offers);
        (offer, warning)
    }

    pub fn accept_invite(&mut self, offer: Offer) -> bool {
        let key = fold(&offer.channel);
        if self.joined(&offer.channel) || self.live.refused_invites.contains(&key) {
            return false;
        }
        self.follow(&offer.channel, true);
        self.quarantine.remove(&key);
        self.record_inviter(offer);
        true
    }

    pub fn record_inviter(&mut self, offer: Offer) {
        let key = fold(&offer.channel);
        if self.invited_by.get(&key) != Some(&offer.inviter) {
            self.invited_by.insert(key, offer.inviter);
            self.live.dirty = true;
            self.live.startup_dirty = true;
        }
    }

    pub fn invite_capacity(&self, channel: &str) -> String {
        let absent = self.keys().into_iter().find(|key| {
            self.presence(key) == Presence::Absent && !self.legacy_refusal_pending(key)
        });
        let action = absent.map_or_else(
            || "Part an unused channel to free a slot.".to_owned(),
            |name| format!("Part {name} to free a slot."),
        );
        format!(
            "Invitation to {channel} is still pending. At most {MAX_CHANNELS} channels can be tracked. {action}"
        )
    }

    fn is_followed(&self, key: &str) -> bool {
        self.followed.iter().any(|c| fold(c) == key)
    }

    fn follow(&mut self, channel: &str, on: bool) {
        let key = fold(channel);
        self.followed.retain(|c| fold(c) != key);
        if on {
            self.followed.push(channel.to_owned());
            self.followed.sort_by_cached_key(|c| fold(c));
        } else {
            self.invited_by.remove(&key);
        }
    }

    /// Membership on the live connection: a new connection is in no channel.
    pub fn presence(&self, channel: &str) -> Presence {
        self.membership
            .get(&fold(channel))
            .filter(|m| m.epoch == self.live.epoch)
            .map_or(Presence::Absent, |m| m.state)
    }

    pub fn joined(&self, channel: &str) -> bool {
        self.presence(channel) == Presence::Joined
    }

    /// Followed channels attempted at startup; quarantined targets wait for
    /// an explicit join or part.
    pub fn startup(&self) -> Vec<String> {
        self.followed
            .iter()
            .filter(|c| !self.quarantine.contains_key(&fold(c)))
            .cloned()
            .collect()
    }

    /// Resolve a control left pending by an earlier process or connection.
    /// Its outcome is unknown; membership targets stay quarantined.
    pub fn interrupt(&mut self, why: &str, own_nick: &str) -> Option<String> {
        let pending = self.pending.take()?;
        self.live.control_read = None;
        self.live.control_id = None;
        self.live.control_topic_revision = None;
        let receipt = self
            .receipts
            .iter_mut()
            .find(|r| r.operation_id == pending.operation_id)?;
        receipt.outcome = Outcome::Uncertain;
        receipt.detail = bounded(
            &format!("{why}; outcome unknown and nothing was retried"),
            MAX_DETAIL,
        );
        let (kind, channel) = (receipt.kind, receipt.channel.clone());
        let id = pending.operation_id;
        let self_kick = kind == Kind::Kick
            && receipt
                .nick
                .as_ref()
                .is_some_and(|nick| fold(nick) == fold(own_nick));
        let quarantined = kind.changes_membership() || self_kick;
        if quarantined {
            let key = fold(&channel);
            self.quarantine.insert(
                key.clone(),
                Quarantine {
                    channel: channel.clone(),
                    reason: format!("interrupted {} control", kind_name(kind)),
                    operation_id: Some(id.clone()),
                },
            );
            if !self.live.epoch.is_empty() {
                self.membership.insert(
                    key,
                    Membership {
                        channel: channel.clone(),
                        epoch: self.live.epoch.clone(),
                        state: Presence::Unknown,
                    },
                );
            }
        }
        self.live.dirty = true;
        Some(format!(
            "operation_id={id} {} {channel}: {why}; outcome uncertain, nothing was retried{}",
            kind_name(kind),
            if quarantined {
                format!(
                    ". You won't rejoin {channel} automatically: run airc join or airc part, or wait for a new invitation."
                )
            } else {
                String::new()
            }
        ))
    }

    /// Start a connection's evidence. Earlier membership and topics prove nothing.
    pub fn reset(&mut self, epoch: &str, nick: &str, account: &str, server: &str) {
        self.membership.clear();
        self.topics.clear();
        self.live = Live {
            epoch: epoch.into(),
            nick: nick.into(),
            account: account.into(),
            server: server.into(),
            ..Live::default()
        };
    }

    pub fn startup_joined(&mut self, channel: &str, label: Option<String>, now: Instant) {
        self.start_setup(channel, label, now + SETUP_TIMEOUT);
    }

    pub fn startup_refused(&mut self, channel: &str, code: &str, reason: &str) -> String {
        self.refuse(channel, code, reason);
        format!(
            "{channel}: JOIN refused by server {code}: {}; follow preference kept, not joined",
            bounded(reason, MAX_REASON)
        )
    }

    fn start_setup(&mut self, channel: &str, label: Option<String>, until: Instant) {
        let key = fold(channel);
        self.set_presence(channel, Presence::Joined);
        self.refusals.remove(&key);
        let mut topic = Some(SetupRead {
            label: label.clone(),
            until,
        });
        let mut names = Some(SetupRead { label, until });
        if !self.live.reads.enabled()
            && (self.live.legacy_names.contains_key(&key) || self.live.legacy_topics.contains(&key))
        {
            // The new JOIN's unlabelled snapshot now overlaps an older exchange.
            // Wait for all NAMES terminators before asking for fresh evidence.
            let ends = self.live.legacy_names.entry(key.clone()).or_default();
            *ends = ends.saturating_add(1);
            topic = None;
            names = None;
        }
        self.live.setup.insert(
            key,
            Setup {
                topic,
                names,
                needs_topic: true,
                needs_names: true,
                probed_topic: false,
                probed_names: false,
                newer: false,
                warned: false,
            },
        );
    }

    fn set_presence(&mut self, channel: &str, state: Presence) {
        let key = fold(channel);
        if state == Presence::Absent {
            self.membership.remove(&key);
        } else {
            self.membership.insert(
                key,
                Membership {
                    channel: channel.into(),
                    epoch: self.live.epoch.clone(),
                    state,
                },
            );
        }
        self.live.dirty = true;
    }

    fn refuse(&mut self, channel: &str, code: &str, reason: &str) {
        let key = fold(channel);
        if self.invited_by.remove(&key).is_some() {
            self.live.refused_invites.insert(key.clone());
        }
        if let Some(offers) = self.live.invites.as_mut() {
            offers.cancel(channel);
        }
        self.set_presence(channel, Presence::Absent);
        self.refusals.insert(
            key,
            Refusal {
                channel: channel.into(),
                epoch: self.live.epoch.clone(),
                code: bounded(code, 16),
                reason: bounded(reason, MAX_REASON),
            },
        );
    }

    /// Absent on this connection: setup, topic evidence and history end.
    fn leave(&mut self, channel: &str) -> Option<Notice> {
        let key = fold(channel);
        self.invited_by.remove(&key);
        self.live.refused_invites.remove(&key);
        self.set_presence(channel, Presence::Absent);
        self.topics.remove(&key);
        self.live.topic_revisions.remove(&key);
        if let Some(setup) = self.live.setup.remove(&key)
            && !self.live.reads.enabled()
        {
            if setup.names.is_some() {
                if setup.probed_names {
                    self.live.legacy_names_denial.insert(key.clone());
                }
                let ends = self.live.legacy_names.entry(key.clone()).or_default();
                *ends = ends.saturating_add(1);
            }
            if setup.probed_topic && setup.topic.is_some() {
                self.live.legacy_topics.insert(key.clone());
            }
        }
        self.live.history.cancel(&key)
    }

    fn set_topic(&mut self, channel: &str, text: &str) {
        let known = valid_topic(text);
        self.topics.insert(
            fold(channel),
            Topic {
                channel: channel.into(),
                epoch: self.live.epoch.clone(),
                known,
                text: if known { text.into() } else { String::new() },
            },
        );
        self.live.dirty = true;
    }

    /// Update evidence from one live inbound event. Authority comes only from
    /// the authenticated prefix (nick and account) or the registered server.
    pub fn track(&mut self, m: &Message) -> (Change, Vec<Notice>) {
        let own = own_prefix(m, &self.live.nick, &self.live.account);
        if self.consume_read(m) {
            return (Change::None, Vec::new());
        }
        let at = |index: usize| m.params.get(index).filter(|c| valid_channel(c)).cloned();
        let mut notices = Vec::new();
        let change = match m.command.as_str() {
            "JOIN" if own && self.control_read_matches(m) => match at(0) {
                Some(channel) if !self.joined(&channel) && self.room_for(&fold(&channel)) => {
                    self.start_setup(
                        &channel,
                        self.live.control_read.clone(),
                        Instant::now() + SETUP_TIMEOUT,
                    );
                    Change::Joined(channel)
                }
                _ => Change::None,
            },
            "PART" if own => {
                if let Some(channel) = at(0).filter(|c| self.joined(c)) {
                    notices.extend(self.leave(&channel));
                }
                Change::None
            }
            "KICK"
                if m.params
                    .get(1)
                    .is_some_and(|nick| fold(nick) == fold(&self.live.nick)) =>
            {
                match at(0).filter(|c| self.joined(c)) {
                    Some(channel) => {
                        notices.extend(self.leave(&channel));
                        let reason = bounded(
                            &format!(
                                "removed by KICK from {}: {}",
                                m.prefix.as_deref().unwrap_or("server"),
                                m.params.get(2).map_or("", String::as_str)
                            ),
                            MAX_REASON,
                        );
                        let key = fold(&channel);
                        self.refusals.insert(
                            key.clone(),
                            Refusal {
                                channel: channel.clone(),
                                epoch: self.live.epoch.clone(),
                                code: "KICK".into(),
                                reason: reason.clone(),
                            },
                        );
                        self.quarantine.insert(
                            key,
                            Quarantine {
                                channel: channel.clone(),
                                reason,
                                operation_id: None,
                            },
                        );
                        Change::Kicked(channel)
                    }
                    None => Change::None,
                }
            }
            "TOPIC"
                if m.params.len() == 2 && m.prefix.as_deref().is_some_and(|p| p.contains('!')) =>
            {
                if let Some(channel) = at(0).filter(|c| self.joined(c)) {
                    self.set_topic(&channel, &m.params[1]);
                    self.newer_topic(&channel);
                }
                Change::None
            }
            _ => Change::None,
        };
        (change, notices)
    }

    fn newer_topic(&mut self, channel: &str) {
        let key = fold(channel);
        let revision = self.live.topic_revisions.entry(key.clone()).or_default();
        *revision = revision.saturating_add(1);
        if let Some(setup) = self.live.setup.get_mut(&key) {
            setup.newer = true;
            setup.needs_topic = false;
        }
    }

    fn pending_receipt(&self) -> Option<&Control> {
        let pending = self.pending.as_ref()?;
        self.receipts
            .iter()
            .find(|receipt| receipt.operation_id == pending.operation_id)
    }

    fn control_read_matches(&self, message: &Message) -> bool {
        let Some(receipt) = self.pending_receipt() else {
            return false;
        };
        if message.tags.get(READ_ID_REPLY) != self.live.control_read.as_ref() {
            return false;
        }
        let channel = fold(&receipt.channel);
        if message.command == "JOIN" {
            return receipt.kind == Kind::Join
                && own_prefix(message, &self.live.nick, &self.live.account)
                && message
                    .params
                    .first()
                    .is_some_and(|target| fold(target) == channel);
        }
        if !server_numeric(message, &self.live.server, &self.live.nick) {
            return false;
        }
        let kind_matches = match receipt.kind {
            Kind::Join => JOIN_REFUSALS.contains(&message.command.as_str()),
            Kind::Topic if receipt.topic.is_none() => {
                matches!(
                    message.command.as_str(),
                    "331" | "332" | "403" | "442" | "482"
                )
            }
            _ => return false,
        };
        (message.command == "400" && self.live.control_read.is_some())
            || (kind_matches
                && message
                    .params
                    .get(1)
                    .is_some_and(|target| fold(target) == channel))
    }

    /// Keep a private reply with its owner. A stale label or setup terminal
    /// must never reach normal wake handling or the pending send's matcher.
    pub fn consume_read(&mut self, message: &Message) -> bool {
        let tagged = message.tags.contains_key(READ_ID_REPLY);
        if tagged && self.control_read_matches(message) {
            return false;
        }
        if message.command == "JOIN" && own_prefix(message, &self.live.nick, &self.live.account) {
            return !self.control_read_matches(message);
        }
        let numeric = server_numeric(message, &self.live.server, &self.live.nick);
        let command = message.command.as_str();
        let field = if command == "353" { 2 } else { 1 };
        if numeric
            && matches!(command, "331" | "332" | "353" | "366" | "403" | "442")
            && let Some(channel) = message
                .params
                .get(field)
                .filter(|channel| valid_channel(channel))
            && self.setup_reply(channel, message, Instant::now())
        {
            return true;
        }
        tagged
    }

    fn setup_reply(&mut self, channel: &str, message: &Message, now: Instant) -> bool {
        let key = fold(channel);
        let command = message.command.as_str();
        let denied = matches!(command, "403" | "442");
        let tagged = message.tags.contains_key(READ_ID_REPLY);
        if !tagged && !self.live.reads.enabled() {
            if matches!(command, "331" | "332" | "403" | "442")
                && self.live.legacy_topics.remove(&key)
            {
                return true;
            }
            if let Some(ends) = self.live.legacy_names.get_mut(&key) {
                if command == "366" || (denied && self.live.legacy_names_denial.remove(&key)) {
                    *ends -= 1;
                    if *ends == 0 {
                        self.live.legacy_names.remove(&key);
                        self.live.legacy_names_denial.remove(&key);
                    }
                    return true;
                }
                if matches!(command, "331" | "332" | "353") {
                    return true;
                }
            }
        }
        let Some(setup) = self.live.setup.get_mut(&key) else {
            return false;
        };
        let matches_topic = setup
            .topic
            .as_ref()
            .is_some_and(|read| read.accepts(message, now));
        let matches_names = setup
            .names
            .as_ref()
            .is_some_and(|read| read.accepts(message, now));
        let mut value = None;
        let mut consumed = false;
        if matches_topic
            && (matches!(command, "331" | "332") || (denied && (tagged || setup.probed_topic)))
        {
            if let Some(text) = topic_snapshot(message) {
                setup.needs_topic = false;
                if !setup.newer {
                    value = Some(text);
                }
            }
            setup.topic = None;
            setup.probed_topic |= denied;
            consumed = true;
        }
        if matches_names && (command == "366" || (denied && (tagged || setup.probed_names))) {
            setup.names = None;
            setup.needs_names = denied;
            setup.probed_names |= denied;
            // An unlabelled topic snapshot would precede the terminal 366.
            if !self.live.reads.enabled() && !setup.probed_topic {
                setup.topic = None;
            }
            consumed = true;
        }
        if let Some(text) = value {
            self.set_topic(channel, text);
        }
        consumed || (command == "353" && matches_names)
    }

    pub fn legacy_refusal_pending(&self, channel: &str) -> bool {
        let key = fold(channel);
        !self.live.reads.enabled()
            && (self.live.legacy_topics.contains(&key)
                || self.live.legacy_names_denial.contains(&key)
                || self.live.setup.get(&key).is_some_and(|setup| {
                    (setup.probed_topic && setup.topic.is_some())
                        || (setup.probed_names && setup.names.is_some())
                }))
    }

    /// Issue only missing setup reads. Active legacy exchanges retain their
    /// terminal matcher even after their diagnostic deadline.
    pub fn setup_tick(
        &mut self,
        now: Instant,
        sending_to: Option<&str>,
    ) -> (Vec<Message>, Vec<String>) {
        let pending = self.pending_receipt().map(|receipt| fold(&receipt.channel));
        let sending_to = sending_to.map(fold);
        let mut requests = Vec::new();
        let mut notices = Vec::new();
        for (key, setup) in &mut self.live.setup {
            if setup.complete() && setup.topic.is_none() && setup.names.is_none() {
                continue;
            }
            let Some(membership) = self.membership.get(key) else {
                continue;
            };
            let channel = &membership.channel;
            let delayed = [&setup.topic, &setup.names]
                .iter()
                .any(|read| read.as_ref().is_some_and(|read| now >= read.until));
            if delayed && !setup.warned && !setup.complete() {
                setup.warned = true;
                notices.push(format!("{channel}: JOIN setup incomplete"));
            }
            if self.live.reads.enabled() {
                // Both replies from the initial JOIN share one read ID.
                // Any missing snapshot remains eligible for exactly one probe.
                for read in [&mut setup.topic, &mut setup.names] {
                    if read.as_ref().is_some_and(|read| now >= read.until) {
                        *read = None;
                    }
                }
            } else if self.live.legacy_names.contains_key(key)
                || self.live.legacy_topics.contains(key)
                || setup.names.is_some()
                || setup.topic.is_some()
                || pending.as_ref() == Some(key)
                || sending_to.as_ref() == Some(key)
            {
                continue;
            }
            for (command, missing, probed, waiting) in [
                (
                    "TOPIC",
                    setup.needs_topic,
                    &mut setup.probed_topic,
                    &mut setup.topic,
                ),
                (
                    "NAMES",
                    setup.needs_names,
                    &mut setup.probed_names,
                    &mut setup.names,
                ),
            ] {
                if missing && !*probed && waiting.is_none() {
                    *probed = true;
                    let mut request = Message::new(command, [channel]);
                    if let Ok(label) = self.live.reads.label(&mut request) {
                        *waiting = Some(SetupRead {
                            label,
                            until: now + SETUP_TIMEOUT,
                        });
                        requests.push(request);
                    }
                    if !self.live.reads.enabled() {
                        break;
                    }
                }
            }
        }
        (requests, notices)
    }

    pub fn dispatch_history(
        &mut self,
        now: Instant,
        multiline: Option<crate::multiline::Limits>,
    ) -> (Option<Message>, Vec<Notice>) {
        let live = &mut self.live;
        let membership = &self.membership;
        let epoch = &live.epoch;
        live.history.dispatch(
            now,
            &mut live.reads,
            live.page_limit.unwrap_or(super::history::JOIN_PAGE),
            multiline,
            |channel| {
                membership.get(channel).is_some_and(|record| {
                    record.epoch == *epoch && record.state == Presence::Joined
                })
            },
        )
    }

    pub fn setup_unsent(&mut self, request: &Message) {
        if let Some(channel) = request.params.first()
            && let Some(setup) = self.live.setup.get_mut(&fold(channel))
        {
            if request.command == "TOPIC" {
                setup.topic = None;
            } else {
                setup.names = None;
            }
            setup.warned = true;
        }
    }

    /// Bind a control to its operation ID, deciding it locally when possible.
    /// A repeated identical ID returns its saved outcome and is never resent.
    pub fn begin(&mut self, request: Request, busy: Option<&str>) -> Result<(Begin, Vec<String>)> {
        if let Some(saved) = self
            .receipts
            .iter()
            .find(|r| r.operation_id == request.operation_id)
        {
            let (ok, text) = if !saved.binds(&request) {
                (
                    false,
                    "operation_id is already bound to a different request; nothing was sent".into(),
                )
            } else {
                match saved.outcome {
                    Outcome::Pending => (
                        false,
                        "this operation is still pending; nothing was resent".into(),
                    ),
                    outcome => (outcome == Outcome::Confirmed, saved.detail.clone()),
                }
            };
            return Ok((
                Begin::Done {
                    ok,
                    text: control_result_text(ok, request.kind, &text, &request.operation_id),
                },
                Vec::new(),
            ));
        }
        let channel = request.channel.clone();
        let key = fold(&channel);
        let offered_part = request.kind == Kind::Part
            && self.presence(&channel) == Presence::Absent
            && (request.after_invited_join
                || self
                    .live
                    .invites
                    .as_ref()
                    .is_some_and(|offers| offers.may_contain(&channel)));
        let moderation = request.kind.moderation();
        let self_kick = request.kind == Kind::Kick
            && request
                .nick
                .as_ref()
                .is_some_and(|nick| fold(nick) == fold(&self.live.nick));
        let unknown = format!(
            "not sent: membership of {channel} is unknown on this connection; disconnect and reconnect explicitly to resolve it"
        );
        let decided = if let Some(why) = busy {
            Some((Outcome::Refused, format!("not sent: {why}")))
        } else if moderation.is_some() && self.live.invites.is_none() {
            Some((
                Outcome::Refused,
                "not sent: server did not negotiate airc.dev/invites".into(),
            ))
        } else if self_kick && !self.joined(&channel) {
            Some((
                Outcome::Refused,
                format!("not sent: not joined to {channel} on this connection"),
            ))
        } else if moderation.is_some() {
            None
        } else {
            match (request.kind, self.presence(&channel)) {
                (Kind::Join, Presence::Joined) => {
                    self.follow(&channel, true);
                    self.refusals.remove(&key);
                    self.quarantine.remove(&key);
                    Some((Outcome::Confirmed, format!("already joined {channel}")))
                }
                (Kind::Part, Presence::Absent) if !offered_part => {
                    self.follow(&channel, false);
                    self.refusals.remove(&key);
                    self.quarantine.remove(&key);
                    self.live.refused_invites.remove(&key);
                    Some((Outcome::Confirmed, format!("already absent from {channel}")))
                }
                (_, Presence::Unknown) => Some((Outcome::Refused, unknown)),
                (Kind::Part, Presence::Absent) if offered_part && !self.room_for(&key) => Some((
                    Outcome::Refused,
                    format!("not sent: {}", self.invite_capacity(&channel)),
                )),
                (Kind::Join, Presence::Absent) if !self.room_for(&key) => Some((
                    Outcome::Refused,
                    format!("not sent: at most {MAX_CHANNELS} channels are tracked"),
                )),
                (Kind::Topic, presence) if presence != Presence::Joined => Some((
                    Outcome::Refused,
                    format!("not sent: not joined to {channel} on this connection"),
                )),
                (_, _) if !offered_part && self.legacy_refusal_pending(&channel) => Some((
                    Outcome::Refused,
                    format!(
                        "not sent: a previous setup or topic read for {channel} is still pending"
                    ),
                )),
                (Kind::Topic, _)
                    if request.topic.is_none()
                        && !self.live.reads.enabled()
                        && (self.live.legacy_topics.contains(&key)
                            || self.live.legacy_names.contains_key(&key)
                            || self
                                .live
                                .setup
                                .get(&key)
                                .is_some_and(Setup::blocks_legacy_query)) =>
                {
                    Some((
                        Outcome::Refused,
                        format!(
                            "not sent: a previous setup or topic read for {channel} is still pending"
                        ),
                    ))
                }
                _ => None,
            }
        };
        let (message, label) = match decided {
            None => {
                let mut message = request.message()?;
                if offered_part || moderation.is_some() {
                    invites::stamp_control(&mut message, &request.operation_id);
                }
                let label = if request.kind == Kind::Join
                    || (request.kind == Kind::Topic && request.topic.is_none())
                {
                    self.live.reads.label(&mut message)?
                } else {
                    None
                };
                (Some(message), label)
            }
            Some(_) => (None, None),
        };
        let (outcome, detail) = decided.unwrap_or((
            Outcome::Pending,
            "pending: sent once, awaiting the server".into(),
        ));
        let mut notices = Vec::new();
        if self.receipts.len() >= MAX_CONTROLS
            && let Some(index) = self
                .receipts
                .iter()
                .position(|r| r.outcome != Outcome::Pending)
            && let Some(old) = self.receipts.remove(index)
            && old.outcome == Outcome::Uncertain
        {
            notices.push(format!(
                "An uncertain channel control receipt (operation_id={}) expired from the {MAX_CONTROLS}-entry journal; inspect channel state before repeating it.",
                old.operation_id
            ));
        }
        let id = request.operation_id.clone();
        self.receipts.push_back(Control {
            operation_id: request.operation_id,
            epoch: self.live.epoch.clone(),
            kind: request.kind,
            channel: channel.clone(),
            topic: request.topic,
            nick: request.nick,
            outcome,
            detail: bounded(&detail, MAX_DETAIL),
        });
        self.live.dirty = true;
        let Some(message) = message else {
            return Ok((
                Begin::Done {
                    ok: outcome == Outcome::Confirmed,
                    text: format!("{detail}; operation_id={id}"),
                },
                notices,
            ));
        };
        // The intent is saved before any network write; a refusal restores it.
        self.live.control_read = label;
        self.live.control_id = (offered_part || moderation.is_some()).then(|| id.clone());
        self.live.control_topic_revision = (request.kind == Kind::Topic
            && message.params.len() == 1)
            .then(|| self.live.topic_revisions.get(&key).copied().unwrap_or(0));
        self.pending = Some(Pending {
            operation_id: id,
            followed: self.is_followed(&key),
        });
        match request.kind {
            Kind::Join => {
                self.quarantine.remove(&key);
                self.follow(&channel, true);
            }
            Kind::Part => self.follow(&channel, false),
            Kind::Topic | Kind::Invite | Kind::Kick => {}
        }
        Ok((Begin::Send(message), notices))
    }

    /// The pending control could not be queued; nothing reached the network.
    pub fn unsent(&mut self, why: &str) -> Option<(bool, String)> {
        self.settle(Outcome::Refused, format!("not sent: {why}"))
    }

    fn settle(&mut self, outcome: Outcome, detail: String) -> Option<(bool, String)> {
        let pending = self.pending.take()?;
        self.live.control_read = None;
        self.live.control_id = None;
        self.live.control_topic_revision = None;
        let receipt = self
            .receipts
            .iter_mut()
            .find(|r| r.operation_id == pending.operation_id)?;
        receipt.outcome = outcome;
        receipt.detail = bounded(&detail, MAX_DETAIL);
        let (kind, channel) = (receipt.kind, receipt.channel.clone());
        if kind.changes_membership() {
            let key = fold(&channel);
            if outcome == Outcome::Confirmed {
                self.refusals.remove(&key);
                self.quarantine.remove(&key);
                self.live.refused_invites.remove(&key);
            } else {
                self.follow(&channel, pending.followed);
            }
        }
        self.live.dirty = true;
        Some((
            outcome == Outcome::Confirmed,
            control_result_text(
                outcome == Outcome::Confirmed,
                kind,
                &detail,
                &pending.operation_id,
            ),
        ))
    }

    /// An unanswered read releases the user-control slot without closing IRC.
    pub fn timeout_query(&mut self) -> Option<(bool, String)> {
        self.end_query("topic query timed out", false)
    }

    pub fn cancel_absent_query(&mut self) -> Option<(bool, String)> {
        self.end_query("topic query canceled; channel is no longer joined", true)
    }

    fn end_query(&mut self, reason: &str, only_absent: bool) -> Option<(bool, String)> {
        let pending = self.pending.as_ref()?;
        let receipt = self
            .receipts
            .iter()
            .find(|r| r.operation_id == pending.operation_id)?;
        if receipt.kind != Kind::Topic
            || receipt.topic.is_some()
            || (only_absent && self.joined(&receipt.channel))
        {
            return None;
        }
        if !self.live.reads.enabled() {
            self.live.legacy_topics.insert(fold(&receipt.channel));
        }
        self.settle(Outcome::Uncertain, reason.into())
    }

    /// Settle the pending control if this event is its correlated outcome.
    /// Call after `track`, which records the membership change itself.
    pub fn resolve(&mut self, m: &Message) -> Option<(bool, String)> {
        if let Some(id) = self.live.control_id.as_deref() {
            let receipt = self.pending_receipt()?;
            if let Some(action) = receipt.kind.moderation() {
                let request = Moderation {
                    action,
                    id,
                    channel: &receipt.channel,
                    nick: receipt.nick.as_deref()?,
                };
                let (outcome, detail) = match request.reply(
                    m,
                    &self.live.server,
                    &self.live.nick,
                    &self.live.account,
                )? {
                    ModerationReply::Invited { nick, account } => (
                        Outcome::Confirmed,
                        format!("Invited {nick}({account}) to {}", receipt.channel),
                    ),
                    ModerationReply::Kicked { nick } => (
                        Outcome::Confirmed,
                        format!("Kicked {nick} from {}", receipt.channel),
                    ),
                    ModerationReply::Refused { code, reason } => (
                        Outcome::Refused,
                        format!("refused by server {code}: {}", bounded(reason, MAX_REASON)),
                    ),
                };
                return self.settle(outcome, detail);
            }
            let channel = receipt.channel.clone();
            if invites::absent_part(m, id, &channel, &self.live.server, &self.live.nick) {
                if let Some(offers) = self.live.invites.as_mut() {
                    offers.cancel(&channel);
                }
                return self.settle(Outcome::Confirmed, format!("left {channel}"));
            }
            if invites::control_reply(m, id)
                && m.command == "400"
                && server_numeric(m, &self.live.server, &self.live.nick)
            {
                return self.settle(
                    Outcome::Refused,
                    format!("refused by server 400 for {channel}"),
                );
            }
            return None;
        }
        let pending = self.pending.as_ref()?;
        if m.tags.get(READ_ID_REPLY) != self.live.control_read.as_ref() {
            return None;
        }
        let receipt = self
            .receipts
            .iter()
            .find(|r| r.operation_id == pending.operation_id)?;
        let (kind, channel, topic) = (receipt.kind, receipt.channel.clone(), receipt.topic.clone());
        let key = fold(&channel);
        let own = own_prefix(m, &self.live.nick, &self.live.account);
        let server = server_numeric(m, &self.live.server, &self.live.nick);
        let numeric = server && m.params.get(1).is_some_and(|c| fold(c) == key);
        let first = m.params.first().is_some_and(|c| fold(c) == key);
        let command = m.command.as_str();
        let refused = || {
            format!(
                "refused by server {command}: {}",
                bounded(
                    &m.params
                        .iter()
                        .skip(2)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(" "),
                    MAX_REASON
                )
            )
        };
        match kind {
            Kind::Join if own && command == "JOIN" && first => {
                self.settle(Outcome::Confirmed, format!("joined {channel}"))
            }
            Kind::Join if numeric && JOIN_REFUSALS.contains(&command) => {
                let reason = m.params.get(2).cloned().unwrap_or_default();
                let detail = refused();
                self.refuse(&channel, command, &reason);
                self.settle(Outcome::Refused, detail)
            }
            Kind::Part if own && command == "PART" && first => {
                self.settle(Outcome::Confirmed, format!("left {channel}"))
            }
            Kind::Part if numeric && matches!(command, "442" | "403") => {
                // The server reports this connection absent from the channel.
                let detail = refused();
                if self.joined(&channel) {
                    self.leave(&channel);
                }
                self.settle(Outcome::Refused, format!("{detail}; now absent"))
            }
            Kind::Topic if topic.is_none() && numeric && matches!(command, "331" | "332") => {
                let returned = topic_snapshot(m)?;
                let current = self.live.topic_revisions.get(&key).copied().unwrap_or(0);
                let text = if self.live.control_topic_revision == Some(current) {
                    self.set_topic(&channel, returned);
                    self.newer_topic(&channel);
                    returned
                } else {
                    self.topics
                        .get(&key)
                        .filter(|topic| topic.known)
                        .map_or(returned, |topic| topic.text.as_str())
                };
                let detail = if text.is_empty() {
                    format!("no topic is set for {channel}")
                } else {
                    format!("topic for {channel}: {}", bounded(text, MAX_TOPIC))
                };
                self.settle(Outcome::Confirmed, detail)
            }
            Kind::Topic
                if own
                    && command == "TOPIC"
                    && first
                    && m.params.len() == 2
                    && topic.as_ref() == m.params.get(1) =>
            {
                let cleared = topic.as_deref() == Some("");
                self.settle(
                    Outcome::Confirmed,
                    format!(
                        "topic {} for {channel}",
                        if cleared { "cleared" } else { "set" }
                    ),
                )
            }
            Kind::Topic | Kind::Join
                if server && command == "400" && self.live.control_read.is_some() =>
            {
                self.settle(
                    Outcome::Refused,
                    "server could not complete the request".into(),
                )
            }
            Kind::Topic if numeric && matches!(command, "403" | "442" | "482") => {
                self.settle(Outcome::Refused, refused())
            }
            Kind::Topic if topic.is_some() && server && command == "417" => {
                self.settle(Outcome::Refused, refused())
            }
            _ => None,
        }
    }

    /// Lines for `airc status`. Stopped sessions prove no membership.
    pub fn describe(&self, running: bool, out: &mut String, safe: impl Fn(&str) -> String) {
        for key in self.keys() {
            let display = self
                .followed
                .iter()
                .find(|c| fold(c) == key)
                .or_else(|| self.membership.get(&key).map(|m| &m.channel))
                .or_else(|| self.refusals.get(&key).map(|r| &r.channel))
                .or_else(|| self.quarantine.get(&key).map(|q| &q.channel))
                .or_else(|| self.topics.get(&key).map(|t| &t.channel))
                .cloned()
                .unwrap_or_else(|| key.clone());
            let mut line = format!(
                "channel {}: {}; ",
                safe(&display),
                if self.is_followed(&key) {
                    "followed"
                } else {
                    "not followed"
                }
            );
            if !running || self.live.epoch.is_empty() {
                line.push_str("membership unknown while not connected");
            } else {
                let presence = self.presence(&display);
                line.push_str(match presence {
                    Presence::Joined => "joined",
                    Presence::Absent => "absent",
                    Presence::Unknown => "membership unknown",
                });
                if presence == Presence::Joined {
                    line.push_str(match self.live.setup.get(&key) {
                        Some(setup) if setup.complete() => "; setup complete",
                        Some(setup) if setup.warned => "; setup unknown",
                        Some(_) => "; setup pending",
                        None => "",
                    });
                    if let Some(history) = self.live.history.status(&key) {
                        line.push_str(&format!("; history {}", safe(history)));
                    }
                    match self.topics.get(&key) {
                        Some(t) if t.known && t.text.is_empty() => line.push_str("; no topic"),
                        Some(t) if t.known => line.push_str(&format!("; topic: {}", safe(&t.text))),
                        _ => line.push_str("; topic unknown"),
                    }
                }
            }
            if let Some(r) = self.refusals.get(&key) {
                line.push_str(&format!(
                    "; refused {} (epoch={}): {}",
                    safe(&r.code),
                    r.epoch,
                    safe(&r.reason)
                ));
            }
            if let Some(q) = self.quarantine.get(&key) {
                line.push_str(&format!(
                    "; won't rejoin automatically: {}",
                    safe(&q.reason)
                ));
                if let Some(id) = &q.operation_id {
                    line.push_str(&format!(" (operation_id={id})"));
                }
            }
            out.push_str(&line);
            out.push('\n');
        }
        for r in self.receipts.iter().rev() {
            let topic = match (r.kind, r.topic.as_deref()) {
                (Kind::Topic, None) => " query",
                (Kind::Topic, Some("")) => " clear",
                (Kind::Topic, Some(_)) => " set",
                _ => "",
            };
            let outcome = match r.outcome {
                Outcome::Pending => "pending",
                Outcome::Confirmed => "confirmed",
                Outcome::Refused => "refused",
                Outcome::Uncertain => "uncertain",
            };
            let target = r
                .nick
                .as_ref()
                .map_or_else(String::new, |nick| format!(" {}", safe(nick)));
            out.push_str(&format!(
                "operation_id={} {}{topic} {}{target} (epoch={}): {outcome}: {}\n",
                r.operation_id,
                kind_name(r.kind),
                safe(&r.channel),
                r.epoch,
                safe(&r.detail)
            ));
        }
    }
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Join => "join",
        Kind::Part => "part",
        Kind::Topic => "topic",
        Kind::Invite => "invite",
        Kind::Kick => "kick",
    }
}

fn control_result_text(ok: bool, kind: Kind, detail: &str, id: &str) -> String {
    let separator = if ok && kind.moderation().is_some() {
        '.'
    } else {
        ';'
    };
    format!("{detail}{separator} operation_id={id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "0123456789abcdef0123456789abcdef";
    const B: &str = "fedcba9876543210fedcba9876543210";

    fn live() -> Channels {
        let mut channels = Channels::seeded(&["#work".into()]).unwrap();
        channels.reset("e1", "Alice", "alice", "test.airc");
        channels
    }

    fn from(prefix: &str, line: &str) -> Message {
        let mut m = Message::parse(line).unwrap();
        m.prefix = Some(prefix.into());
        m
    }

    fn me(line: &str) -> Message {
        from("Alice!alice@airc", line)
    }

    fn server(line: &str) -> Message {
        from("test.airc", line)
    }

    fn request(id: &str, kind: Kind, channel: &str, topic: Option<&str>) -> Request {
        Request {
            operation_id: id.into(),
            kind,
            channel: channel.into(),
            topic: topic.map(Into::into),
            nick: None,
            after_invited_join: false,
        }
    }

    fn send(channels: &mut Channels, request: Request) -> Message {
        match channels.begin(request, None).unwrap().0 {
            Begin::Send(message) => message,
            Begin::Done { text, .. } => panic!("decided locally: {text}"),
        }
    }

    fn done(channels: &mut Channels, request: Request) -> (bool, String) {
        match channels.begin(request, None).unwrap().0 {
            Begin::Done { ok, text } => (ok, text),
            Begin::Send(message) => panic!("sent {message:?}"),
        }
    }

    /// Track, then resolve, in the worker's order.
    fn observe(channels: &mut Channels, m: &Message) -> Option<(bool, String)> {
        channels.track(m);
        channels.resolve(m)
    }

    fn join(channels: &mut Channels, id: &str, channel: &str) {
        send(channels, request(id, Kind::Join, channel, None));
        let joined = observe(channels, &me(&format!("JOIN {channel}"))).unwrap();
        assert!(joined.0, "{joined:?}");
    }

    #[test]
    fn saved_state_is_strict_bounded_and_keeps_an_explicit_empty_follow_set() {
        let empty = Channels::seeded(&[]).unwrap();
        let json = serde_json::to_value(&empty).unwrap();
        assert_eq!(json["followed"], serde_json::json!([]));
        let restored: Channels = serde_json::from_value(json.clone()).unwrap();
        assert!(restored.followed.is_empty() && restored.startup().is_empty());
        let mut unknown = json.clone();
        unknown["extra"] = serde_json::json!(1);
        assert!(serde_json::from_value::<Channels>(unknown).is_err());
        let mut missing = json;
        missing.as_object_mut().unwrap().remove("followed");
        assert!(serde_json::from_value::<Channels>(missing).is_err());
        let mut channels = Channels::seeded(&["#B".into(), "#a".into()]).unwrap();
        assert_eq!(
            channels.followed,
            ["#a", "#B"],
            "sorted by fold, spelling kept"
        );
        channels.followed.push("#A".into());
        assert!(channels.validate().is_err(), "duplicate by fold");
        let many = (0..=MAX_CHANNELS)
            .map(|n| format!("#c{n}"))
            .collect::<Vec<_>>();
        assert!(Channels::seeded(&many).is_err());
        let mut receipt = serde_json::to_value(Control {
            operation_id: A.into(),
            epoch: "e1".into(),
            kind: Kind::Topic,
            channel: "#work".into(),
            topic: None,
            nick: None,
            outcome: Outcome::Confirmed,
            detail: String::new(),
        })
        .unwrap();
        assert!(receipt.get("topic").is_none(), "a query omits topic");
        receipt["topic"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Control>(receipt).is_err());
    }

    #[test]
    fn controls_validate_operation_ids_and_topic_text_before_any_state_change() {
        for (id, kind, channel, topic) in [
            (
                "0123456789ABCDEF0123456789ABCDEF",
                Kind::Join,
                "#work",
                None,
            ),
            ("short", Kind::Part, "#work", None),
            (A, Kind::Join, "work", None),
            (A, Kind::Join, "#work", Some("text")),
            (A, Kind::Topic, "#work", Some("line\nbreak")),
        ] {
            assert!(request(id, kind, channel, topic).validate().is_err());
        }
        assert!(
            request(A, Kind::Topic, "#work", Some(&"é".repeat(101)))
                .validate()
                .is_err()
        );
        assert!(
            request(A, Kind::Topic, "#work", Some(&"é".repeat(100)))
                .validate()
                .is_ok()
        );
        assert!(
            request(A, Kind::Topic, "#work", Some(""))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn join_and_part_are_idempotent_from_confirmed_membership_only() {
        let mut c = live();
        assert_eq!(
            c.presence("#work"),
            Presence::Absent,
            "a new connection is in no channel"
        );
        let wire = send(&mut c, request(A, Kind::Join, "#Work", None));
        assert_eq!(wire.params, ["#Work"]);
        // Another connection of the same account, or a forged nick, cannot confirm.
        for forged in [
            from("Alice2!alice@airc", "JOIN #work"),
            from("Alice!mallory@airc", "JOIN #work"),
            me("JOIN #other"),
        ] {
            assert!(observe(&mut c, &forged).is_none());
        }
        let (ok, text) = observe(&mut c, &me("JOIN #work")).unwrap();
        assert!(
            ok && text.contains("joined #Work") && text.contains(A),
            "{text}"
        );
        let (ok, text) = done(&mut c, request(B, Kind::Join, "#work", None));
        assert!(ok && text.contains("already joined"), "{text}");
        assert!(
            c.pending.is_none(),
            "no wire output, no duplicate JOIN to await"
        );
        // A repeated identical ID returns the saved outcome; a conflicting one is refused.
        let (ok, text) = done(&mut c, request(A, Kind::Join, "#WORK", None));
        assert!(ok && text.contains("joined #Work"), "{text}");
        let (ok, text) = done(&mut c, request(A, Kind::Part, "#work", None));
        assert!(!ok && text.contains("different request"), "{text}");
        send(
            &mut c,
            request("1".repeat(32).as_str(), Kind::Part, "#work", None),
        );
        assert!(c.followed.is_empty(), "intent is saved before the wire");
        let (ok, _) = observe(&mut c, &me("PART #work")).unwrap();
        assert!(ok && !c.joined("#work"));
        let (ok, text) = done(&mut c, request(&"2".repeat(32), Kind::Part, "#work", None));
        assert!(ok && text.contains("already absent"), "{text}");
        c.validate().unwrap();
    }

    #[test]
    fn refusal_restores_the_previous_follow_preference_and_records_evidence() {
        let mut c = live();
        send(&mut c, request(A, Kind::Join, "#denied", None));
        assert!(c.followed.iter().any(|f| f == "#denied"));
        // Another channel's or another recipient's refusal cannot settle it.
        for unrelated in [
            server("474 Alice #other :Cannot join channel (+b)"),
            server("474 Bob #denied :Cannot join channel (+b)"),
            from("evil.airc", "474 Alice #denied :forged origin"),
        ] {
            assert!(observe(&mut c, &unrelated).is_none());
        }
        let (ok, text) =
            observe(&mut c, &server("403 Alice #denied :No accessible channel")).unwrap();
        assert!(!ok && text.contains("403"), "{text}");
        assert_eq!(
            c.followed,
            ["#work"],
            "refusal restores the prior preference"
        );
        assert_eq!(c.refusals["#denied"].code, "403");
        assert_eq!(c.presence("#denied"), Presence::Absent);
        // PART of a known-absent refused target clears it without the wire.
        let (ok, _) = done(&mut c, request(B, Kind::Part, "#denied", None));
        assert!(ok && !c.refusals.contains_key("#denied"));
    }

    #[test]
    fn kick_preserves_preference_quarantines_and_requires_an_explicit_choice() {
        let mut c = live();
        join(&mut c, A, "#work");
        c.track(&server("366 Alice #work :End of NAMES"));
        let (change, _) = c.track(&from("test.airc", "KICK #work Alice :Membership revoked"));
        assert_eq!(change, Change::Kicked("#work".into()));
        assert_eq!(c.followed, ["#work"], "preference kept for inspection");
        assert!(c.quarantine.contains_key("#work") && c.startup().is_empty());
        assert!(!c.joined("#work") && !c.topics.contains_key("#work"));
        // An explicit join clears the quarantine and sends exactly once.
        let wire = send(&mut c, request(B, Kind::Join, "#work", None));
        assert_eq!(wire.command, "JOIN");
        assert!(!c.quarantine.contains_key("#work"));
        observe(&mut c, &server("403 Alice #work :No accessible channel")).unwrap();
        assert_eq!(c.followed, ["#work"]);
        assert!(
            c.startup() == ["#work"],
            "explicit join resolved the quarantine"
        );
    }

    #[test]
    fn delayed_join_setup_refuses_topic_queries_and_keeps_newer_topic_evidence() {
        let mut c = live();
        join(&mut c, A, "#work");
        // Review schedule 1: an immediate query is not sent before 366.
        let (ok, text) = done(&mut c, request(B, Kind::Topic, "#work", None));
        assert!(
            !ok && text.contains("setup") && text.contains("still pending"),
            "{text}"
        );
        // A newer authenticated topic arrives before the stale initial numeric.
        c.track(&from("Op!op@airc", "TOPIC #work :T1 newer"));
        for stale in [
            server("332 Alice #work :T0 stale"),
            server("331 Alice #work :No topic"),
        ] {
            c.track(&stale);
            assert_eq!(c.topics["#work"].text, "T1 newer");
        }
        c.track(&server("366 Alice #work :End of NAMES"));
        assert_eq!(
            c.topics["#work"].text, "T1 newer",
            "366 does not reset newer evidence"
        );
        assert!(c.live.setup["#work"].complete());
        // After the barrier, a query is sent and only a matching numeric settles it.
        let id = "3".repeat(32);
        assert_eq!(
            send(&mut c, request(&id, Kind::Topic, "#work", None)).params,
            ["#work"]
        );
        for wrong in [
            server("332 Alice #other :wrong channel"),
            server("332 Bob #work :wrong recipient"),
            from("Op!op@airc", "TOPIC #work :unsolicited update"),
        ] {
            assert!(observe(&mut c, &wrong).is_none());
        }
        let (ok, text) = observe(&mut c, &server("332 Alice #work :T2 current")).unwrap();
        assert!(ok && text.contains("unsolicited update"), "{text}");
        assert_eq!(c.topics["#work"].text, "unsolicited update");
    }

    #[test]
    fn empty_initial_topic_is_known_until_a_newer_set_and_a_set_does_not_end_setup() {
        let mut c = live();
        join(&mut c, A, "#work");
        c.track(&server("331 Alice #work :No topic"));
        assert!(c.topics["#work"].known && c.topics["#work"].text.is_empty());
        let set = send(&mut c, request(B, Kind::Topic, "#work", Some("")));
        assert_eq!(set.params, ["#work", ""]);
        assert!(observe(&mut c, &from("Alice2!alice@airc", "TOPIC #work :")).is_none());
        let (ok, text) = observe(&mut c, &me("TOPIC #work :")).unwrap();
        assert!(ok && text.contains("cleared"), "{text}");
        assert!(!c.live.setup["#work"].complete());
    }

    #[test]
    fn legacy_setup_timeout_releases_its_topic_barrier_on_the_late_terminator() {
        let mut c = live();
        join(&mut c, A, "#work");
        let (reads, notices) = c.setup_tick(Instant::now() + SETUP_TIMEOUT, None);
        assert!(reads.is_empty());
        assert_eq!(notices.len(), 1);
        assert!(c.live.setup["#work"].warned && !c.live.setup["#work"].complete());
        c.track(&server("332 Alice #work :late"));
        c.track(&server("366 Alice #work :End of NAMES"));
        assert!(c.live.setup["#work"].complete());
        assert_eq!(c.topics["#work"].text, "late");
        assert_eq!(
            send(&mut c, request(B, Kind::Topic, "#work", None)).params,
            ["#work"]
        );
    }

    #[test]
    fn labelled_join_and_topic_reads_use_separate_labels_and_preserve_newer_evidence() {
        let mut c = live();
        c.live.reads = ReadIds::new(true);
        let join = send(&mut c, request(A, Kind::Join, "#work", None));
        let id = &join.tags[crate::protocol::READ_ID_REQUEST];
        let labelled = |raw: &str, id: &str| {
            let mut message = server(raw);
            message.tags.insert(READ_ID_REPLY.into(), id.into());
            message
        };
        let mut self_join = me("JOIN #work");
        self_join.tags.insert(READ_ID_REPLY.into(), id.clone());
        assert!(observe(&mut c, &self_join).unwrap().0);
        let query = send(&mut c, request(B, Kind::Topic, "#work", None));
        let query_id = &query.tags[crate::protocol::READ_ID_REQUEST];
        assert_ne!(id, query_id);
        assert!(observe(&mut c, &labelled("332 Alice #work :initial topic", id)).is_none());
        assert!(
            observe(
                &mut c,
                &labelled("332 Alice #other :wrong target", query_id)
            )
            .is_none()
        );
        assert!(
            observe(&mut c, &labelled("332 Alice #work :newer query", query_id))
                .unwrap()
                .0
        );
        let (probes, _) = c.setup_tick(Instant::now() + SETUP_TIMEOUT, None);
        assert_eq!(probes.len(), 1, "only the missing NAMES reply needs repair");
        assert_eq!(probes[0].command, "NAMES");
        c.track(&labelled("366 Alice #work :obsolete", id));
        assert!(!c.live.setup["#work"].complete());
        let probe_id = &probes[0].tags[crate::protocol::READ_ID_REQUEST];
        c.track(&labelled("366 Alice #work :names", probe_id));
        assert!(c.live.setup["#work"].complete());
        assert_eq!(c.topics["#work"].text, "newer query");
    }

    #[test]
    fn labelled_topic_timeout_does_not_consume_the_next_reply() {
        let mut c = live();
        c.live.reads = ReadIds::new(true);
        c.start_setup("#work", None, Instant::now() + SETUP_TIMEOUT);
        let first = send(&mut c, request(A, Kind::Topic, "#work", None));
        assert!(c.timeout_query().unwrap().1.contains("timed out"));
        let next = send(&mut c, request(B, Kind::Topic, "#work", None));
        let mut reply = server("332 Alice #work :query result");
        reply.tags.insert(
            READ_ID_REPLY.into(),
            first.tags[crate::protocol::READ_ID_REQUEST].clone(),
        );
        assert!(observe(&mut c, &reply).is_none());
        reply.tags.insert(
            READ_ID_REPLY.into(),
            next.tags[crate::protocol::READ_ID_REQUEST].clone(),
        );
        assert!(observe(&mut c, &reply).unwrap().0);
    }

    #[test]
    fn legacy_query_denial_drains_before_mutations_or_new_queries() {
        let mut channels = live();
        join(&mut channels, A, "#work");
        channels.track(&server("331 Alice #work :No topic"));
        channels.track(&server("366 Alice #work :End of NAMES"));
        send(&mut channels, request(B, Kind::Topic, "#work", None));
        assert!(channels.timeout_query().is_some());
        assert!(channels.legacy_refusal_pending("#work"));
        assert!(!channels.legacy_refusal_pending("#other"));
        for (index, kind, topic) in [
            (3, Kind::Part, None),
            (4, Kind::Topic, Some("mutated")),
            (5, Kind::Topic, None),
        ] {
            let (ok, text) = done(
                &mut channels,
                request(&format!("{index:032x}"), kind, "#work", topic),
            );
            assert!(!ok && text.contains("still pending"), "{text}");
        }
        join(&mut channels, &"6".repeat(32), "#other");
        assert!(channels.joined("#other"));
        let late = server("442 Alice #work :old refusal");
        assert!(channels.consume_read(&late));
        assert!(channels.joined("#work"));
        assert!(!channels.legacy_refusal_pending("#work"));
        send(
            &mut channels,
            request(&"7".repeat(32), Kind::Topic, "#work", Some("new")),
        );
        assert!(observe(&mut channels, &me("TOPIC #work :new")).unwrap().0);
    }

    #[test]
    fn a_live_topic_cannot_release_an_unlabelled_probe_until_its_own_reply() {
        let mut channels = live();
        join(&mut channels, A, "#work");
        channels.track(&server("366 Alice #work :End of NAMES"));
        let (reads, _) = channels.setup_tick(Instant::now(), None);
        assert_eq!(
            reads
                .iter()
                .map(|message| message.command.as_str())
                .collect::<Vec<_>>(),
            ["TOPIC"]
        );
        channels.track(&from("Op!op@airc", "TOPIC #work :newer live topic"));
        assert!(channels.live.setup["#work"].complete());
        assert!(channels.legacy_refusal_pending("#work"));
        assert!(!done(&mut channels, request(B, Kind::Topic, "#work", None)).0);
        channels.track(&server("332 Alice #work :older probe"));
        assert_eq!(channels.topics["#work"].text, "newer live topic");
        assert!(!channels.legacy_refusal_pending("#work"));
        send(
            &mut channels,
            request(&"3".repeat(32), Kind::Topic, "#work", None),
        );
        assert!(
            observe(&mut channels, &server("332 Alice #work :current"))
                .unwrap()
                .0
        );
    }

    #[test]
    fn old_and_new_legacy_join_snapshots_drain_before_refresh() {
        let mut channels = live();
        join(&mut channels, A, "#work");
        channels.track(&server("332 Alice #work :old topic"));
        channels.track(&server("KICK #work Alice :removed"));
        join(&mut channels, B, "#work");
        channels.track(&server("332 Alice #work :old delayed snapshot"));
        channels.track(&server("366 Alice #work :old NAMES"));
        assert!(channels.setup_tick(Instant::now(), None).0.is_empty());
        channels.track(&server("332 Alice #work :new snapshot in overlap"));
        channels.track(&server("366 Alice #work :new NAMES"));
        let (reads, _) = channels.setup_tick(Instant::now(), None);
        assert_eq!(
            reads
                .iter()
                .map(|read| read.command.as_str())
                .collect::<Vec<_>>(),
            ["TOPIC"]
        );
        channels.track(&server("332 Alice #work :fresh topic"));
        let (reads, _) = channels.setup_tick(Instant::now(), None);
        assert_eq!(
            reads
                .iter()
                .map(|read| read.command.as_str())
                .collect::<Vec<_>>(),
            ["NAMES"]
        );
        channels.track(&server("366 Alice #work :fresh NAMES"));
        assert_eq!(channels.topics["#work"].text, "fresh topic");
        assert!(channels.live.setup["#work"].complete());
    }

    #[test]
    fn labelled_join_cannot_use_another_target_or_topic_queries_id() {
        let mut channels = live();
        channels.live.reads = ReadIds::new(true);
        let join_request = send(&mut channels, request(A, Kind::Join, "#work", None));
        let id = &join_request.tags[crate::protocol::READ_ID_REQUEST];
        let labelled = |raw: &str, id: &str| {
            let mut message = me(raw);
            message.tags.insert(READ_ID_REPLY.into(), id.into());
            message
        };
        assert!(observe(&mut channels, &labelled("JOIN #other", id)).is_none());
        assert!(observe(&mut channels, &me("JOIN #work")).is_none());
        assert!(!channels.joined("#other") && !channels.joined("#work"));
        assert!(
            observe(&mut channels, &labelled("JOIN #work", id))
                .unwrap()
                .0
        );
        let query = send(&mut channels, request(B, Kind::Topic, "#work", None));
        let id = &query.tags[crate::protocol::READ_ID_REQUEST];
        assert!(observe(&mut channels, &labelled("JOIN #other", id)).is_none());
        assert!(!channels.joined("#other"));
    }

    #[test]
    fn interrupted_controls_are_uncertain_and_quarantine_membership_targets() {
        let mut c = live();
        join(&mut c, A, "#work");
        send(&mut c, request(B, Kind::Part, "#work", None));
        let notice = c
            .interrupt("connection ended before confirmation", "Alice")
            .unwrap();
        assert_eq!(
            notice,
            format!(
                "operation_id={B} part #work: connection ended before confirmation; outcome uncertain, nothing was retried. You won't rejoin #work automatically: run airc join or airc part, or wait for a new invitation."
            )
        );
        assert_eq!(c.presence("#work"), Presence::Unknown);
        let (ok, text) = done(&mut c, request(&"4".repeat(32), Kind::Join, "#work", None));
        assert!(!ok && text.contains("unknown"), "{text}");
        let (ok, text) = done(&mut c, request(B, Kind::Part, "#work", None));
        assert!(!ok && text.contains("outcome unknown"), "{text}");
        // A new connection starts absent; the uncertain PART is not replayed.
        c.reset("e2", "Alice", "alice", "test.airc");
        assert!(c.startup().is_empty() && c.followed.is_empty());
        let (ok, _) = done(&mut c, request(&"5".repeat(32), Kind::Part, "#work", None));
        assert!(ok && c.quarantine.is_empty());
        c.validate().unwrap();
    }

    #[test]
    fn busy_and_full_journals_stay_bounded_without_evicting_the_pending_control() {
        let mut c = live();
        join(&mut c, A, "#work");
        c.track(&server("366 Alice #work :End of NAMES"));
        send(&mut c, request(B, Kind::Topic, "#work", Some("new")));
        for n in 0..40u32 {
            let id = format!("{n:032x}");
            let (begin, _) = c
                .begin(
                    request(&id, Kind::Join, "#work", None),
                    Some("another operation awaits confirmation"),
                )
                .unwrap();
            assert!(matches!(begin, Begin::Done { ok: false, .. }));
        }
        assert_eq!(c.receipts.len(), MAX_CONTROLS);
        assert!(
            c.receipts
                .iter()
                .any(|r| r.operation_id == B && r.outcome == Outcome::Pending)
        );
        c.validate().unwrap();
        let (ok, _) = observe(&mut c, &me("TOPIC #work :new")).unwrap();
        assert!(ok);
    }
}
