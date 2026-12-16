use super::{
    catchup::{self, Fetched, FetchedMessage},
    state::State,
    storage::Storage,
};
use crate::{
    client::{Connection, ReadIds, invites::LIST_TIMEOUT, own_prefix, server_numeric},
    multiline::{self, Assembler, Limits},
    protocol::{CATCH_UP, CATCH_UP_BEFORE, Message, READ_ID_REPLY, fold},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

/// Bounds on retained pages and on the live queue are independent.
pub(super) const JOIN_PAGE: usize = 20;
const JOIN_BYTES: usize = 2 * 1024 * 1024;
const PAGE_BYTES: usize = 64 * 1024 * 1024;
const JOIN_DEADLINE: Duration = Duration::from_secs(20);
const ATTEMPT: Duration = Duration::from_secs(5);
const MAX_QUEUED: usize = 128;
const MAX_QUEUE_BYTES: usize = 16 * 1024;

pub(super) fn page_limit(message: &Message, server: &str, nick: &str) -> Option<usize> {
    if message.command != "005" || !server_numeric(message, server, nick) {
        return None;
    }
    let (_, fields) = message.params.split_last()?;
    fields
        .iter()
        .skip(1)
        .filter_map(|token| {
            if token == "-CHATHISTORY" {
                return Some(JOIN_PAGE);
            }
            let value = token.strip_prefix("CHATHISTORY=")?;
            if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            value.parse::<usize>().ok().map(|limit| {
                if limit == 0 {
                    JOIN_PAGE
                } else {
                    limit.min(JOIN_PAGE)
                }
            })
        })
        .next_back()
}

/// A local fact for the event log; critical notices wake every waiter.
pub(super) struct Notice {
    pub critical: bool,
    pub text: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Row {
    pub message: Message,
    pub fallback: bool,
    first_bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Disposition {
    Live,
    Replay { anchor: bool, rows: Vec<Row> },
    Consumed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LookupKey {
    pub owner: u64,
    pub channel: String,
    pub msgid: String,
}

struct Queued {
    channel: String,
    deadline: Instant,
    live: bool,
    replacement: bool,
    lookup: Option<LookupKey>,
}

impl Queued {
    fn bytes(&self) -> usize {
        self.channel.len()
            + self
                .lookup
                .as_ref()
                .map_or(0, |key| key.channel.len() + key.msgid.len())
    }
}

struct Active {
    queued: Queued,
    started: Instant,
    page: Page,
}

struct LegacyDrain {
    batch: Option<String>,
    repair: Option<Queued>,
}

#[derive(Debug)]
pub(super) enum LookupError {
    ReferenceUnavailable,
    Failed(String),
}

pub(super) type Lookup = Result<Message, LookupError>;

struct Page {
    target: String,
    label: Option<String>,
    batch: Option<String>,
    limit: usize,
    text_left: usize,
    bytes_left: usize,
    rows: Vec<Row>,
    invalid: bool,
    assembler: Option<Assembler>,
}

enum PageEvent {
    Other,
    Consumed,
    Complete,
    Failed { detail: String, lost: bool },
}

fn batch_start<'a>(message: &'a Message, server: &str) -> Option<(&'a str, &'a str)> {
    if message.command == "BATCH"
        && message.prefix.as_deref() == Some(server)
        && !message.tags.contains_key("batch")
        && let [start, kind, target] = message.params.as_slice()
        && kind == "chathistory"
        && let Some(id) = start.strip_prefix('+').filter(|id| valid_batch_id(id))
    {
        return Some((id, target));
    }
    None
}

fn valid_batch_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

fn batch_end<'a>(message: &'a Message, server: &str) -> Option<&'a str> {
    if message.command == "BATCH"
        && message.prefix.as_deref() == Some(server)
        && !message.tags.contains_key("batch")
        && let [end] = message.params.as_slice()
    {
        return end.strip_prefix('-');
    }
    None
}

fn history_fail(message: &Message) -> bool {
    message.command == "FAIL"
        && message
            .params
            .first()
            .is_some_and(|command| command == "CHATHISTORY")
}

pub(super) fn correlation_traffic(message: &Message) -> bool {
    history_fail(message)
        || matches!(message.command.as_str(), "BATCH" | "CATCHUP")
        || message.tags.contains_key("batch")
        || (message.command == "FAIL"
            && message.params.first().is_some_and(|kind| kind == "CATCHUP"))
}

impl Page {
    fn new(
        target: &str,
        label: Option<String>,
        limit: usize,
        text_left: usize,
        multiline: Option<Limits>,
    ) -> Self {
        Self {
            target: fold(target),
            label,
            batch: None,
            limit,
            text_left,
            bytes_left: PAGE_BYTES,
            rows: Vec::new(),
            invalid: false,
            assembler: multiline.map(Assembler::new),
        }
    }

    fn observe(&mut self, message: &Message, server: &str, nick: &str) -> PageEvent {
        let label_matches = message.tags.get(READ_ID_REPLY) == self.label.as_ref();
        if self.batch.is_none() && label_matches {
            if let Some((id, target)) = batch_start(message, server) {
                if fold(target) == self.target {
                    self.batch = Some(id.into());
                    return PageEvent::Consumed;
                }
                if self.label.is_some() {
                    return PageEvent::Failed {
                        detail: "history batch named another channel".into(),
                        lost: false,
                    };
                }
            }
            if history_fail(message) && message.prefix.as_deref() == Some(server) {
                let target = message.params.get(2).map(String::as_str);
                if target.is_some_and(|name| fold(name) == self.target)
                    || (self.label.is_some() && target.is_none_or(|name| name == "*"))
                {
                    return PageEvent::Failed {
                        detail: message.params.join(" "),
                        lost: message
                            .params
                            .get(1)
                            .is_some_and(|code| code == "HISTORY_LOST"),
                    };
                }
            }
            if self.label.is_some()
                && message.command == "400"
                && server_numeric(message, server, nick)
            {
                return PageEvent::Failed {
                    detail: message.params.join(" "),
                    lost: false,
                };
            }
        }
        if let Some(batch) = self.batch.as_deref() {
            if batch_end(message, server) == Some(batch) {
                self.invalid |= self.assembler.as_ref().is_some_and(Assembler::has_open);
                return PageEvent::Complete;
            }
            let parent = message.tags.get("batch").map(String::as_str);
            let edge = (message.command == "BATCH")
                .then(|| message.params.first())
                .flatten()
                .and_then(|value| value.strip_prefix(['+', '-']));
            let child = self.assembler.as_ref().is_some_and(|assembler| {
                parent.is_some_and(|tag| assembler.contains(tag))
                    || (parent == Some(batch) && edge.is_some_and(|id| assembler.contains(id)))
            });
            if parent == Some(batch) || child {
                if !self.invalid && !self.retain_frame(message, server, child) {
                    self.invalid = true;
                    self.rows.clear();
                    self.assembler = None;
                }
                return PageEvent::Consumed;
            }
        }
        if correlation_traffic(message) {
            PageEvent::Consumed
        } else {
            PageEvent::Other
        }
    }

    fn retain_frame(&mut self, message: &Message, server: &str, child: bool) -> bool {
        let nested = message.command == "BATCH";
        if nested {
            match message.params.as_slice() {
                [start, kind, target]
                    if kind == multiline::CAP
                        && fold(target) == self.target
                        && start.strip_prefix('+').is_some_and(valid_batch_id)
                        && !child => {}
                [close] if close.starts_with('-') && child => {}
                _ => return false,
            }
        }
        if nested || child {
            let Some(mut assembler) = self.assembler.take() else {
                return false;
            };
            let mut retained = true;
            assembler.push_each(message.clone(), |row| {
                retained = self.retain(&row, server);
                retained
            });
            self.assembler = Some(assembler);
            return retained;
        }
        self.retain(message, server)
    }

    fn retain(&mut self, message: &Message, server: &str) -> bool {
        let Some(body) = history_text(message).filter(|_| {
            message
                .params
                .first()
                .is_some_and(|name| fold(name) == self.target)
        }) else {
            return false;
        };
        if message.command == "SYSTEM"
            && (message.prefix.as_deref() != Some(server)
                || message.tags.contains_key(crate::system::CHANNELS)
                || crate::system::record(message).is_none())
        {
            return false;
        }
        if let Some(id) = message.tags.get("msgid") {
            if id.is_empty()
                || self.rows.len() >= self.limit
                || self
                    .rows
                    .iter()
                    .any(|row| row.message.tags.get("msgid") == Some(id))
            {
                return false;
            }
            // Charge the retained fields and collection overhead before cloning.
            let bytes = std::mem::size_of::<Row>()
                + message.command.len()
                + message.prefix.as_ref().map_or(0, String::len)
                + message
                    .params
                    .iter()
                    .map(|param| std::mem::size_of::<String>() + param.len())
                    .sum::<usize>()
                + message
                    .tags
                    .iter()
                    .map(|(key, value)| 2 * std::mem::size_of::<String>() + key.len() + value.len())
                    .sum::<usize>();
            if !charge(&mut self.text_left, &mut self.bytes_left, body.len(), bytes) {
                return false;
            }
            self.rows.push(Row {
                message: message.clone(),
                fallback: false,
                first_bytes: body.len(),
            });
            return true;
        }
        let Some(row) = self.rows.last_mut() else {
            return false;
        };
        let first = &mut row.message;
        if !matches!(first.command.as_str(), "PRIVMSG" | "NOTICE")
            || first.command != message.command
            || first.prefix != message.prefix
            || first.params[0] != message.params[0]
            || ["account", "time", "batch"]
                .iter()
                .any(|tag| first.tags.get(*tag) != message.tags.get(*tag))
        {
            return false;
        }
        row.fallback = true;
        // A leading empty fallback frame may carry the only header and msgid.
        if body.is_empty() {
            return true;
        }
        let text = &mut first.params[1];
        let separator = !text.is_empty();
        let bytes = body.len() + usize::from(separator);
        if !charge(&mut self.text_left, &mut self.bytes_left, bytes, bytes) {
            return false;
        }
        if text.capacity() - text.len() < bytes {
            let remaining = self.text_left.min(self.bytes_left);
            let growth = text.capacity().max(bytes).min(bytes + remaining);
            text.reserve_exact(growth);
        }
        if separator {
            text.push('\n');
        }
        text.push_str(body);
        true
    }
}

fn charge(text_left: &mut usize, bytes_left: &mut usize, text: usize, bytes: usize) -> bool {
    let (Some(next_text), Some(next_bytes)) =
        (text_left.checked_sub(text), bytes_left.checked_sub(bytes))
    else {
        return false;
    };
    *text_left = next_text;
    *bytes_left = next_bytes;
    true
}

#[derive(Default)]
struct DiscardedBatches(VecDeque<(String, String)>);

impl DiscardedBatches {
    fn remember(&mut self, batch: &str, target: &str) {
        if self.0.len() == 7 {
            self.0.pop_front();
        }
        self.0.push_back((batch.into(), fold(target)));
    }

    fn observe(&mut self, message: &Message, server: &str, active: Option<&Page>) -> Result<()> {
        if let Some((batch, target)) = batch_start(message, server) {
            ensure!(
                !active.is_some_and(|page| page.batch.as_deref() == Some(batch))
                    && !self.0.iter().any(|(id, _)| id == batch),
                "GAP: duplicate history batch reference"
            );
            let expected = active.is_some_and(|page| {
                page.batch.is_none()
                    && page.target == fold(target)
                    && page.label.as_ref() == message.tags.get(READ_ID_REPLY)
            });
            if !expected {
                self.remember(batch, target);
            }
        }
        if message.command == "SYSTEM"
            && let Some(batch) = message.tags.get("batch")
        {
            let target = message.params.first().map(|name| fold(name));
            ensure!(
                !message.tags.contains_key(crate::system::CHANNELS)
                    && message.prefix.as_deref() == Some(server)
                    && crate::system::record(message).is_some()
                    && (active.is_some_and(|page| page.batch.as_ref() == Some(batch)
                        && target.as_ref() == Some(&page.target))
                        || self
                            .0
                            .iter()
                            .any(|(id, channel)| id == batch && target.as_ref() == Some(channel))),
                "GAP: SYSTEM history has invalid batch or routing"
            );
        }
        if let Some(batch) = batch_end(message, server) {
            self.0.retain(|(id, _)| id != batch);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct JoinHistory {
    queue: VecDeque<Queued>,
    active: Option<Active>,
    // A legacy target cannot be reused until its old exchange terminates.
    legacy: BTreeMap<String, LegacyDrain>,
    discarded: DiscardedBatches,
    status: BTreeMap<String, String>,
    looked_up: Option<(LookupKey, Lookup)>,
    lookup_owner: u64,
}

impl JoinHistory {
    pub fn status(&self, key: &str) -> Option<&str> {
        self.status.get(key).map(String::as_str)
    }

    pub fn draining(&self) -> impl Iterator<Item = &String> {
        self.legacy.keys()
    }

    fn set(&mut self, channel: &str, status: impl Into<String>) {
        self.status.insert(fold(channel), status.into());
    }

    fn queue_room(&self, bytes: usize) -> bool {
        self.queue.len() < MAX_QUEUED
            && self.queue.iter().map(Queued::bytes).sum::<usize>() + bytes <= MAX_QUEUE_BYTES
    }

    pub fn enqueue(&mut self, channel: &str, now: Instant) -> Option<Notice> {
        let matches = |q: &Queued| q.lookup.is_none() && fold(&q.channel) == fold(channel);
        if self.active.as_ref().is_some_and(|a| matches(&a.queued))
            || self.queue.iter().any(matches)
        {
            return None;
        }
        if !self.queue_room(channel.len()) {
            self.set(channel, "unavailable: queue full");
            return Some(gap(channel, "the history queue is full"));
        }
        self.queue.push_back(Queued {
            channel: channel.into(),
            deadline: now + JOIN_DEADLINE,
            live: false,
            replacement: false,
            lookup: None,
        });
        self.set(channel, "queued");
        None
    }

    pub fn lookup(
        &mut self,
        channel: &str,
        msgid: &str,
        now: Instant,
        until: Instant,
    ) -> Result<LookupKey, String> {
        self.lookup_owner = self
            .lookup_owner
            .checked_add(1)
            .ok_or("history lookup IDs exhausted")?;
        let key = LookupKey {
            owner: self.lookup_owner,
            channel: channel.into(),
            msgid: msgid.into(),
        };
        let queued = Queued {
            channel: channel.into(),
            deadline: (now + JOIN_DEADLINE).min(until),
            live: false,
            replacement: false,
            lookup: Some(key.clone()),
        };
        if !self.queue_room(queued.bytes()) {
            return Err("the history queue is full".into());
        }
        self.queue.push_back(queued);
        Ok(key)
    }

    pub fn take_lookup(&mut self) -> Option<(LookupKey, Lookup)> {
        self.looked_up.take()
    }

    pub fn cancel_lookup(&mut self, key: &LookupKey) {
        self.queue
            .retain(|queued| queued.lookup.as_ref() != Some(key));
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.queued.lookup.as_ref() == Some(key))
        {
            let active = self.active.take().expect("matching lookup");
            self.retire(active.page, None);
        }
        if self
            .looked_up
            .as_ref()
            .is_some_and(|(completed, _)| completed == key)
        {
            self.looked_up = None;
        }
    }

    pub fn cancel(&mut self, key: &str) -> Option<Notice> {
        self.status.remove(key);
        if let Some(drain) = self.legacy.get_mut(key) {
            drain.repair = None;
        }
        self.queue.retain(|queued| {
            let cancel = fold(&queued.channel) == key;
            if cancel && let Some(lookup) = &queued.lookup {
                self.looked_up = Some((
                    lookup.clone(),
                    Err(LookupError::Failed(format!("{key} is no longer joined"))),
                ));
            }
            !cancel
        });
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.page.target == key)
        {
            let active = self.active.take().expect("matching channel");
            self.retire(active.page, None);
            if let Some(lookup) = active.queued.lookup {
                self.looked_up = Some((
                    lookup,
                    Err(LookupError::Failed(format!("{key} is no longer joined"))),
                ));
            } else {
                return Some(Notice {
                    critical: false,
                    text: format!("{key}: initial history canceled; no longer joined"),
                });
            }
        }
        None
    }

    fn retire(&mut self, page: Page, repair: Option<Queued>) {
        if let Some(batch) = &page.batch {
            self.discarded.remember(batch, &page.target);
        }
        if page.label.is_none() {
            self.legacy.insert(
                page.target,
                LegacyDrain {
                    batch: page.batch,
                    repair,
                },
            );
        }
    }

    fn drain(
        &mut self,
        message: &Message,
        server: &str,
        now: Instant,
    ) -> (bool, Option<Notice>, Option<String>) {
        if message.tags.contains_key(READ_ID_REPLY) {
            return (false, None, None);
        }
        if let Some((id, target)) = batch_start(message, server)
            && let Some(drain) = self.legacy.get_mut(&fold(target))
            && drain.batch.is_none()
        {
            drain.batch = Some(id.into());
            return (true, None, None);
        }
        let mut denied = false;
        let key = if let Some(id) = batch_end(message, server) {
            self.legacy
                .iter()
                .find_map(|(key, drain)| (drain.batch.as_deref() == Some(id)).then(|| key.clone()))
        } else if history_fail(message) && message.prefix.as_deref() == Some(server) {
            denied = true;
            message.params.get(2).map(|name| fold(name)).filter(|key| {
                self.legacy
                    .get(key)
                    .is_some_and(|drain| drain.batch.is_none())
            })
        } else {
            None
        };
        let Some(key) = key else {
            return (false, None, None);
        };
        let mut drain = self.legacy.remove(&key).expect("matched drain");
        let Some(mut repair) = drain.repair.take() else {
            return (true, None, denied.then_some(key));
        };
        if denied {
            let reported = self
                .status
                .get(&key)
                .is_some_and(|status| status == "incomplete");
            return (
                true,
                if reported {
                    None
                } else {
                    self.failure(repair, &message.params.join(" "), false)
                },
                None,
            );
        }
        if !self.queue_room(repair.bytes()) {
            return (
                true,
                self.failure(repair, "the history queue is full", false),
                None,
            );
        }
        if repair.deadline <= now {
            repair.deadline = now + JOIN_DEADLINE;
        }
        self.set(&repair.channel, "queued");
        self.queue.push_back(repair);
        (true, None, None)
    }

    pub fn dispatch(
        &mut self,
        now: Instant,
        ids: &mut ReadIds,
        limit: usize,
        multiline: Option<Limits>,
        joined: impl Fn(&str) -> bool,
    ) -> (Option<Message>, Vec<Notice>) {
        let mut notices = self.expire(now);
        if self.active.is_some() {
            return (None, notices);
        }
        while let Some(index) = self
            .queue
            .iter()
            .position(|queued| !self.legacy.contains_key(&fold(&queued.channel)))
        {
            let queued = self.queue.remove(index).expect("queued index");
            if queued.lookup.is_some() && !joined(&fold(&queued.channel)) {
                notices.extend(self.failure(
                    queued,
                    "history lookup requires current channel membership",
                    false,
                ));
                continue;
            }
            let (kind, reference, limit) = match &queued.lookup {
                Some(key) => ("AROUND", format!("msgid={}", key.msgid), 1),
                None => ("LATEST", "*".into(), limit),
            };
            let mut request = request(kind, &queued.channel, &reference, limit);
            let label = match ids.label(&mut request) {
                Ok(label) => label,
                Err(error) => {
                    notices.extend(self.failure(queued, &error.to_string(), false));
                    continue;
                }
            };
            if queued.lookup.is_none() {
                self.set(&queued.channel, "loading");
                if !queued.replacement {
                    notices.push(Notice {
                        critical: false,
                        text: format!("{}: joined; initial bounded history window (up to {limit} messages) follows; earlier context may exist", queued.channel),
                    });
                }
            }
            let page = Page::new(&queued.channel, label, limit, JOIN_BYTES, multiline);
            self.active = Some(Active {
                queued,
                started: now,
                page,
            });
            return (Some(request), notices);
        }
        (None, notices)
    }

    pub fn unsent(&mut self) -> Option<Notice> {
        let active = self.active.take()?;
        self.failure(
            active.queued,
            "request was not sent; connection queue unavailable",
            false,
        )
    }

    fn failure(&mut self, queued: Queued, detail: &str, lost: bool) -> Option<Notice> {
        if let Some(key) = queued.lookup {
            let reason = if lost {
                LookupError::ReferenceUnavailable
            } else {
                LookupError::Failed(detail.into())
            };
            self.looked_up = Some((key, Err(reason)));
            return None;
        }
        self.set(&queued.channel, "incomplete");
        Some(gap(&queued.channel, detail))
    }

    pub fn expire(&mut self, now: Instant) -> Vec<Notice> {
        let mut notices = Vec::new();
        let mut index = 0;
        while index < self.queue.len() {
            if self.queue[index].deadline <= now {
                let expired = self.queue.remove(index).expect("queued index");
                notices.extend(self.failure(expired, "timed out while queued", false));
            } else {
                index += 1;
            }
        }
        if self.active.as_ref().is_some_and(|active| {
            let queued = &active.queued;
            now >= queued.deadline
                || (now >= active.started + ATTEMPT
                    && (self.queue.iter().any(|waiting| {
                        active.page.label.is_some() || fold(&waiting.channel) != active.page.target
                    }) || (!queued.replacement && queued.lookup.is_none())))
        }) {
            let Active {
                mut queued, page, ..
            } = self.active.take().expect("expired active read");
            let repair = queued.lookup.is_none() && !queued.replacement && !page.invalid;
            if repair
                && page.label.is_some()
                && queued.deadline > now
                && self.queue_room(queued.bytes())
            {
                self.retire(page, None);
                queued.replacement = true;
                self.set(&queued.channel, "queued");
                self.queue.push_back(queued);
            } else if repair && page.label.is_none() {
                queued.replacement = true;
                if queued.deadline <= now {
                    self.set(&queued.channel, "incomplete");
                    notices.push(gap(&queued.channel, "timed out"));
                }
                self.retire(page, Some(queued));
            } else {
                let detail = if page.invalid {
                    "invalid or oversized history"
                } else {
                    "timed out"
                };
                self.retire(page, None);
                notices.extend(self.failure(queued, detail, false));
            }
        }
        for drain in self.legacy.values_mut() {
            if let Some(waiting) = &drain.repair
                && waiting.deadline <= now
            {
                let channel = waiting.channel.clone();
                if self
                    .status
                    .get(&fold(&channel))
                    .is_some_and(|status| status != "incomplete")
                {
                    self.status.insert(fold(&channel), "incomplete".into());
                    notices.push(gap(&channel, "timed out"));
                }
            }
        }
        notices
    }

    pub fn observe(
        &mut self,
        message: &Message,
        server: &str,
        nick: &str,
        now: Instant,
    ) -> Result<(Disposition, Vec<Notice>)> {
        let mut notices = self.expire(now);
        self.discarded.observe(
            message,
            server,
            self.active.as_ref().map(|active| &active.page),
        )?;
        let (drained, notice, _) = self.drain(message, server, now);
        notices.extend(notice);
        if drained {
            return Ok((Disposition::Consumed, notices));
        }
        if let Some(active) = &mut self.active {
            match active.page.observe(message, server, nick) {
                PageEvent::Other => {}
                PageEvent::Consumed => return Ok((Disposition::Consumed, notices)),
                PageEvent::Failed { detail, lost } => {
                    let active = self.active.take().expect("failed history");
                    notices.extend(self.failure(active.queued, &detail, lost));
                    return Ok((Disposition::Consumed, notices));
                }
                PageEvent::Complete => {
                    let Active {
                        queued, mut page, ..
                    } = self.active.take().expect("completed history");
                    if page.invalid {
                        notices.extend(self.failure(queued, "invalid or oversized history", false));
                    } else if let Some(key) = queued.lookup {
                        let found = page
                            .rows
                            .pop()
                            .map(|row| row.message)
                            .filter(|message| message.tags.get("msgid") == Some(&key.msgid));
                        self.looked_up = Some((
                            key,
                            found.ok_or_else(|| {
                                LookupError::Failed(
                                    "the server returned no single matching message".into(),
                                )
                            }),
                        ));
                    } else {
                        self.set(
                            &queued.channel,
                            format!("complete ({} messages)", page.rows.len()),
                        );
                        return Ok((
                            Disposition::Replay {
                                anchor: !queued.live,
                                rows: page.rows,
                            },
                            notices,
                        ));
                    }
                    return Ok((Disposition::Consumed, notices));
                }
            }
        }
        if correlation_traffic(message) {
            return Ok((Disposition::Consumed, notices));
        }
        if history_text(message).is_some() {
            let targets = event_channels(message).map(fold).collect::<HashSet<_>>();
            if let Some(active) = &mut self.active
                && targets.contains(&active.page.target)
            {
                active.queued.live = true;
            }
            for queued in &mut self.queue {
                queued.live |= targets.contains(&fold(&queued.channel));
            }
            for (key, drain) in &mut self.legacy {
                if let Some(queued) = &mut drain.repair {
                    queued.live |= targets.contains(key);
                }
            }
        }
        Ok((Disposition::Live, notices))
    }
}

fn request(kind: &str, channel: &str, reference: &str, limit: usize) -> Message {
    Message::new(
        "CHATHISTORY",
        [kind, channel, reference, &limit.to_string()],
    )
}

fn gap(channel: &str, detail: &str) -> Notice {
    Notice {
        critical: true,
        text: format!("GAP: history for {channel}: {detail}; context may be missing"),
    }
}

fn history_text(message: &Message) -> Option<&str> {
    match (message.command.as_str(), message.params.as_slice()) {
        ("PRIVMSG" | "NOTICE", [_, text]) | ("SYSTEM", [_, _, _, _, text]) => Some(text),
        _ => None,
    }
}

fn fetched_message(row: &Row, state: &State) -> FetchedMessage {
    let message = &row.message;
    let addressed = if row.fallback {
        let body = &message.params[1];
        let (first, rest) = body.split_at(row.first_bytes);
        let mut header = message.clone();
        header.params[1] = first.into();
        let mut code = first.bytes().filter(|byte| *byte == b'`').count() % 2 != 0;
        let identity = crate::attention::Identity {
            nick: &state.nick,
            account: &state.account,
        };
        let mut addressed = state.recovery_mention(&header);
        for line in rest.strip_prefix('\n').unwrap_or(rest).split('\n') {
            addressed |= crate::attention::continuation_addressed(line, identity, &mut code);
        }
        addressed
    } else {
        state.recovery_mention(message)
    };
    FetchedMessage {
        id: message.tags["msgid"].clone(),
        before: message
            .tags
            .get(CATCH_UP_BEFORE)
            .is_some_and(String::is_empty),
        addressed,
        parent: message.tags.get("+reply").cloned(),
    }
}

fn event_channels(message: &Message) -> impl Iterator<Item = &str> {
    let routed = (message.command == "SYSTEM").then(|| crate::system::channels(message));
    let singleton = message
        .params
        .first()
        .filter(|name| crate::protocol::valid_channel(name));
    routed.into_iter().flatten().chain(
        singleton
            .filter(|_| message.command != "SYSTEM")
            .map(String::as_str),
    )
}

#[derive(Default)]
struct RecoveryPages {
    /// Channel-specific coverage. One shared ID can appear on many pages.
    covered: BTreeMap<String, HashSet<String>>,
    /// Associations for SYSTEM bodies still retained from this startup.
    systems: BTreeMap<String, RecoveredSystem>,
    /// Live bodies already classified, including those subsequently evicted.
    classified_live: HashSet<String>,
}

struct RecoveredSystem {
    sequence: u64,
    channels: BTreeMap<String, String>,
}

impl RecoveredSystem {
    fn include(&mut self, names: impl Iterator<Item = impl AsRef<str>>) {
        for name in names {
            let name = name.as_ref();
            self.channels.insert(fold(name), name.to_owned());
        }
    }
}

impl RecoveryPages {
    fn system(
        &mut self,
        state: &mut State,
        page: &Message,
        live: Option<&Message>,
        fresh: bool,
        quiet: bool,
    ) {
        let id = &page.tags["msgid"];
        state.advance_system(id, event_channels(page));
        if fresh {
            let record = live.unwrap_or(page);
            state.record_system(record, live.is_none(), quiet && live.is_none());
            self.systems
                .retain(|_, row| row.sequence >= state.oldest_event());
            self.systems.insert(
                id.clone(),
                RecoveredSystem {
                    sequence: state.sequence(),
                    channels: BTreeMap::new(),
                },
            );
            if live.is_some() {
                self.classified_live.insert(id.clone());
            }
        }
        if let Some(row) = self.systems.get_mut(id) {
            row.include(event_channels(page));
            if let Some(live) = live {
                row.include(event_channels(live));
            }
            if !fresh {
                state.update_recovered_system(
                    row.sequence,
                    live.unwrap_or(page),
                    row.channels.values().map(String::as_str),
                    live.is_none(),
                    quiet && live.is_none(),
                );
                if live.is_some() && row.sequence >= state.oldest_event() {
                    self.classified_live.insert(id.clone());
                }
            }
        }
    }
}

/// Consume registration, setup and history framing before charging the live
/// buffer. This also handles frames observed before the first history request.
fn startup_frame(state: &mut State, message: &Message, server: &str) -> Result<bool> {
    check_recovery_error(message)?;
    state.history().discarded.observe(message, server, None)?;
    if correlation_traffic(message) || state.track(message) {
        return Ok(false);
    }
    let registration = matches!(
        message.command.as_str(),
        "002" | "003" | "004" | "005" | "422"
    ) && server_numeric(message, server, &state.nick);
    let initial_operator = message.command == "MODE"
        && message.prefix.as_deref() == Some(server)
        && matches!(message.params.as_slice(), [_, mode, nick] if mode == "+o" && fold(nick) == fold(&state.nick));
    Ok(!registration && !initial_operator)
}

fn buffer_startup_event(live: &mut Vec<Message>, message: Message) -> Result<()> {
    ensure!(
        live.len() < 512,
        "live events exceeded recovery buffer; reconnect explicitly"
    );
    live.push(message);
    Ok(())
}

pub(super) async fn discover_invites(
    connection: &mut Connection,
    state: &mut State,
    server: &str,
    deadline: Instant,
    store: &Storage,
) -> Result<Vec<Message>> {
    let mut buffered = Vec::new();
    let Some(offers) = state.offers() else {
        return Ok(buffered);
    };
    let until = (Instant::now() + LIST_TIMEOUT).min(deadline);
    tokio::time::timeout_at(
        until.into(),
        connection.outbound.send(vec![offers.start_list()]),
    )
    .await
    .context("invitation list request timed out")??;
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    while state.offers().is_some_and(|offers| offers.listing()) {
        let Some(frame) = recovery_frame(connection, state, until, &mut tick).await? else {
            state.offers().expect("invite listing is active").end_list();
            state.notice("Invitation list incomplete. Continuing with received offers.");
            break;
        };
        let buffered_frame = startup_frame(state, &frame.message, server)?;
        save_startup_changes(state, store)?;
        if buffered_frame {
            buffer_startup_event(&mut buffered, frame.message)?;
        }
    }
    Ok(buffered)
}

fn save_startup_changes(state: &mut State, store: &Storage) -> Result<()> {
    if state.take_startup_dirty() {
        store.save(state)?;
    }
    Ok(())
}

pub(super) async fn join_startup(
    connection: &mut Connection,
    state: &mut State,
    channels: &[String],
    server: &str,
    deadline: Instant,
    mut buffered: Vec<Message>,
    store: &Storage,
) -> Result<Vec<Message>> {
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    for channel in channels {
        state.prepare_startup_join(channel);
        save_startup_changes(state, store)?;
        let now = Instant::now();
        let until = (now + Duration::from_secs(10)).min(deadline);
        ensure!(now < until, "connection/JOIN confirmation timed out");
        let mut join = Message::new("JOIN", [channel]);
        let label = state.label_read(&mut join)?;
        tokio::time::timeout_at(until.into(), connection.outbound.send(vec![join]))
            .await
            .context("channel JOIN request timed out")??;
        loop {
            let frame = recovery_frame(connection, state, until, &mut tick)
                .await?
                .filter(|frame| frame.at < until)
                .context("channel JOIN confirmation timed out")?;
            let message = frame.message;
            if message.tags.get(READ_ID_REPLY) == label.as_ref()
                && !message.tags.contains_key("batch")
            {
                if message.command == "JOIN"
                    && own_prefix(&message, &state.nick, &state.account)
                    && message
                        .params
                        .first()
                        .is_some_and(|target| fold(target) == fold(channel))
                {
                    if let Some(offers) = state.offers() {
                        offers.cancel(channel);
                    }
                    state.startup_joined(channel, label, frame.at);
                    save_startup_changes(state, store)?;
                    break;
                }
                if server_numeric(&message, server, &state.nick)
                    && message.command.starts_with(['4', '5'])
                {
                    let target = message
                        .params
                        .get(1)
                        .is_some_and(|name| fold(name) == fold(channel));
                    if target && matches!(message.command.as_str(), "403" | "473" | "474") {
                        state.startup_refused(
                            channel,
                            &message.command,
                            message.params.get(2).map_or("", String::as_str),
                        );
                        save_startup_changes(state, store)?;
                        break;
                    }
                    if target || (label.is_some() && message.command == "400") {
                        bail!("channel join failed ({})", message.command);
                    }
                }
            }
            let buffered_frame = startup_frame(state, &message, server)?;
            save_startup_changes(state, store)?;
            if buffered_frame {
                buffer_startup_event(&mut buffered, message)?;
            }
        }
    }
    Ok(buffered)
}

fn check_recovery_error(message: &Message) -> Result<()> {
    if message.command == "ERROR" {
        bail!("{}", message.params.join(" "));
    }
    Ok(())
}

// Recovery is bounded even while a channel remains busy. It cannot prove an
// unlimited complete history; notices explain absent references and truncation.
pub(super) async fn recover(
    connection: &mut Connection,
    state: &mut State,
    channels: &[String],
    server: &str,
    session: &str,
    buffered: Vec<Message>,
    store: &Storage,
) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(20),
        recover_inner(
            connection, state, channels, server, session, buffered, store,
        ),
    )
    .await
    .context("history recovery timed out")?
}

struct PendingChannel {
    channel: String,
    anchor: Option<String>,
    activity: Fetched,
    completed: usize,
    retried: bool,
}

impl PendingChannel {
    fn new(channel: &str, anchors: &BTreeMap<String, String>) -> Self {
        let anchor = anchors.get(&fold(channel)).map(|id| format!("msgid={id}"));
        let activity = Fetched {
            initial: anchor.is_none(),
            ..Fetched::default()
        };
        Self {
            channel: channel.into(),
            anchor,
            activity,
            completed: 0,
            retried: false,
        }
    }

    fn gap(&mut self, state: &mut State, catchup: bool, detail: &str) {
        self.activity.incomplete = true;
        let notice = gap(&self.channel, detail);
        if catchup {
            state.context(notice.text);
        } else {
            state.notice(notice.text);
        }
    }
}

struct Recovery<'a> {
    live: Vec<Message>,
    live_ids: BTreeMap<String, usize>,
    initial: HashSet<String>,
    seen: HashSet<String>,
    pages: RecoveryPages,
    fetched_own: HashSet<String>,
    catchup: bool,
    journal: Option<(&'a Storage, State)>,
}

impl Recovery<'_> {
    fn new(state: &State, catchup: bool) -> Self {
        let initial = state.remembered_ids();
        Self {
            live: Vec::new(),
            live_ids: BTreeMap::new(),
            seen: initial.clone(),
            initial,
            pages: RecoveryPages::default(),
            fetched_own: HashSet::new(),
            catchup,
            journal: None,
        }
    }

    fn buffer(&mut self, state: &mut State, message: Message, server: &str) -> Result<()> {
        let previous = state.sequence();
        let buffered_frame = startup_frame(state, &message, server)?;
        if state.take_startup_dirty()
            && let Some((store, snapshot)) = self.journal.as_mut()
        {
            snapshot.copy_channel_progress(state, previous);
            store.save(snapshot)?;
        }
        if buffered_frame {
            self.buffer_classified(message)?;
        }
        Ok(())
    }

    fn buffer_classified(&mut self, message: Message) -> Result<()> {
        if (self.catchup || message.command == "SYSTEM")
            && let Some(id) = message.tags.get("msgid")
        {
            self.live_ids.insert(id.clone(), self.live.len());
        }
        buffer_startup_event(&mut self.live, message)
    }

    fn apply(
        &mut self,
        state: &mut State,
        pending: &mut PendingChannel,
        rows: Vec<Row>,
    ) -> Option<String> {
        let mut last = None;
        for row in rows {
            let message = &row.message;
            let id = &message.tags["msgid"];
            last = Some(format!("msgid={id}"));
            let fresh = self.seen.insert(id.clone());
            let uncovered = self
                .pages
                .covered
                .entry(fold(&pending.channel))
                .or_default()
                .insert(id.clone());
            let observed_live = fresh && self.live_ids.contains_key(id);
            if self.catchup {
                if message.tags.get("account") == Some(&state.account) {
                    self.fetched_own.insert(id.clone());
                }
                if !self.live_ids.contains_key(id) && uncovered {
                    pending.activity.messages.push(fetched_message(&row, state));
                }
            }
            if message.command == "SYSTEM" {
                let live = self.live_ids.get(id).map(|&index| &self.live[index]);
                self.pages.system(state, message, live, fresh, self.catchup);
            } else {
                state.ingest_recovery_row(&row, self.catchup, observed_live);
            }
        }
        last
    }
}

pub(super) fn send_setup(
    connection: &Connection,
    state: &mut State,
    now: Instant,
    sending_to: Option<&str>,
) {
    for request in state.setup_tick(now, sending_to) {
        if let Err(error) = connection.outbound.try_send(vec![request])
            && let Some(request) = error.into_inner().first()
        {
            state.setup_unsent(request);
        }
    }
}

struct Arrival {
    at: Instant,
    message: Message,
}

async fn recovery_frame(
    connection: &mut Connection,
    state: &mut State,
    until: Instant,
    tick: &mut tokio::time::Interval,
) -> Result<Option<Arrival>> {
    loop {
        if Instant::now() >= until {
            return Ok(None);
        }
        tokio::select! {
            _ = tokio::time::sleep_until(until.into()) => return Ok(None),
            _ = tick.tick() => send_setup(connection, state, Instant::now(), None),
            message = connection.inbound.recv() => {
                let message = message.context("disconnected during history recovery")?;
                check_recovery_error(&message)?;
                return Ok(Some(Arrival { at: Instant::now(), message }));
            }
        }
    }
}

fn drain_startup(
    state: &mut State,
    frame: &Message,
    server: &str,
    catchup: bool,
    waiting: &mut VecDeque<PendingChannel>,
    fetched: &mut BTreeMap<String, Fetched>,
) -> bool {
    let (consumed, _, denied) = state.history().drain(frame, server, Instant::now());
    if let Some(target) = denied
        && let Some(index) = waiting
            .iter()
            .position(|pending| fold(&pending.channel) == target)
    {
        let mut pending = waiting.remove(index).expect("matched recovery channel");
        pending.gap(state, catchup, &frame.params.join(" "));
        if pending.anchor.is_some()
            && frame
                .params
                .get(1)
                .is_some_and(|code| code == "HISTORY_LOST")
        {
            pending.anchor = None;
            waiting.push_back(pending);
        } else if catchup {
            fetched.insert(pending.channel, pending.activity);
        }
    }
    consumed
}

async fn recover_inner(
    connection: &mut Connection,
    state: &mut State,
    channels: &[String],
    server: &str,
    session: &str,
    buffered: Vec<Message>,
    store: &Storage,
) -> Result<()> {
    let catchup = connection.capabilities.contains(CATCH_UP);
    let start = Instant::now();
    let pages_until = start + Duration::from_secs(if catchup { 15 } else { 19 });
    let report_until = start + Duration::from_secs(19);
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    let mut recovery = Recovery::new(state, catchup);
    recovery.journal = Some((store, state.recovery_snapshot()?));
    let mut waiting = channels
        .iter()
        .map(|channel| PendingChannel::new(channel, &state.checkpoints))
        .collect::<VecDeque<_>>();
    let mut fetched = BTreeMap::new();
    for message in buffered {
        recovery.buffer_classified(message)?;
    }
    // Process registration ISUPPORT and snapshots queued before the first page.
    for _ in 0..512 {
        let Ok(message) = connection.inbound.try_recv() else {
            break;
        };
        recovery.buffer(state, message, server)?;
    }
    while !waiting.is_empty() && Instant::now() < pages_until {
        let ready = waiting
            .iter()
            .position(|pending| !state.history().legacy.contains_key(&fold(&pending.channel)));
        let Some(index) = ready else {
            let Some(Arrival { message, .. }) =
                recovery_frame(connection, state, pages_until, &mut tick).await?
            else {
                break;
            };
            state.history().discarded.observe(&message, server, None)?;
            if !drain_startup(state, &message, server, catchup, &mut waiting, &mut fetched)
                && !correlation_traffic(&message)
            {
                recovery.buffer(state, message, server)?;
            }
            continue;
        };
        let mut pending = waiting.remove(index).expect("pending recovery channel");
        if !state.joined(&pending.channel) {
            continue;
        }
        let limit = state.history_limit();
        let latest = pending.anchor.is_none();
        if pending.activity.initial && !pending.retried && pending.completed == 0 {
            state.context(format!("{}: initial bounded history window (up to {limit} messages); earlier context may exist", pending.channel));
        }
        let mut outbound = request(
            if latest { "LATEST" } else { "AFTER" },
            &pending.channel,
            pending.anchor.as_deref().unwrap_or("*"),
            limit,
        );
        let label = state.label_read(&mut outbound)?;
        let mut page = Page::new(
            &pending.channel,
            label,
            limit,
            PAGE_BYTES,
            connection.multiline,
        );
        let until = (Instant::now() + ATTEMPT).min(pages_until);
        match connection.outbound.try_send(vec![outbound]) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                pending.gap(
                    state,
                    catchup,
                    "request was not sent; connection queue unavailable",
                );
                if catchup {
                    fetched.insert(pending.channel, pending.activity);
                }
                continue;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                bail!("disconnected during history request")
            }
        }
        loop {
            let arrival = recovery_frame(connection, state, until, &mut tick).await?;
            let timely = arrival.as_ref().is_some_and(|frame| frame.at < until);
            if !timely {
                let invalid = page.invalid;
                state.history().retire(page, None);
                if !pending.retried && !invalid && Instant::now() < pages_until {
                    pending.retried = true;
                    waiting.push_back(pending);
                } else {
                    pending.gap(
                        state,
                        catchup,
                        if invalid {
                            "invalid or oversized history"
                        } else {
                            "timed out"
                        },
                    );
                    if catchup {
                        fetched.insert(pending.channel, pending.activity);
                    }
                }
                if let Some(Arrival { message, .. }) = arrival {
                    // The timer and an unrelated live frame can become ready
                    // together. Retire the expired page before routing the frame.
                    state.history().discarded.observe(&message, server, None)?;
                    if !drain_startup(state, &message, server, catchup, &mut waiting, &mut fetched)
                        && !correlation_traffic(&message)
                    {
                        recovery.buffer(state, message, server)?;
                    }
                }
                break;
            }
            let message = arrival.expect("timely recovery frame").message;
            state
                .history()
                .discarded
                .observe(&message, server, Some(&page))?;
            if drain_startup(state, &message, server, catchup, &mut waiting, &mut fetched) {
                continue;
            }
            match page.observe(&message, server, &state.nick) {
                PageEvent::Consumed => continue,
                PageEvent::Other => {
                    recovery.buffer(state, message, server)?;
                    if state.joined(&pending.channel) {
                        continue;
                    }
                    state.history().retire(page, None);
                    break;
                }
                PageEvent::Failed { detail, lost } => {
                    pending.gap(state, catchup, &detail);
                    if lost && !latest {
                        pending.anchor = None;
                        waiting.push_front(pending);
                        break;
                    }
                }
                PageEvent::Complete => {
                    if page.invalid {
                        pending.gap(state, catchup, "invalid or oversized history");
                    } else {
                        let next = recovery.apply(state, &mut pending, page.rows);
                        pending.completed += 1;
                        if let Some(anchor) = next.filter(|_| !latest) {
                            if pending.completed < 6 {
                                pending.anchor = Some(anchor);
                                waiting.push_front(pending);
                                break;
                            }
                            pending.gap(state, catchup, "catch-up capped at 6 history pages");
                        }
                    }
                }
            }
            if catchup {
                fetched.insert(pending.channel, pending.activity);
            }
            break;
        }
    }
    for mut pending in waiting {
        if state.joined(&pending.channel) {
            pending.gap(state, catchup, "recovery deadline reached");
            if catchup {
                fetched.insert(pending.channel, pending.activity);
            }
        }
    }
    let report = if catchup {
        Some(
            recover_report(
                connection,
                state,
                &mut recovery,
                server,
                report_until,
                &mut tick,
            )
            .await?,
        )
    } else {
        None
    };
    for activity in fetched.values_mut() {
        activity
            .messages
            .retain(|record| !recovery.live_ids.contains_key(&record.id));
    }
    replay_live(
        state,
        recovery.live,
        recovery.seen,
        &recovery.initial,
        &mut recovery.pages,
    );
    let id = state.sequence() + 1;
    if let Some((notice, full)) =
        report.and_then(|report| report.render(fetched, &recovery.fetched_own, session, id))
    {
        state.record_catchup(notice, full);
    }
    Ok(())
}

async fn recover_report(
    connection: &mut Connection,
    state: &mut State,
    recovery: &mut Recovery<'_>,
    server: &str,
    until: Instant,
    tick: &mut tokio::time::Interval,
) -> Result<catchup::Response> {
    match connection
        .outbound
        .try_send(vec![Message::new("CATCHUP", Vec::<String>::new())])
    {
        Ok(()) => {}
        Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
            return Ok(catchup::Response::unavailable());
        }
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
            bail!("disconnected during catch-up request")
        }
    }
    let mut response = catchup::Response::default();
    while let Some(Arrival { at, message }) = recovery_frame(connection, state, until, tick).await?
    {
        let report_frame = if at < until {
            response.ingest(&message, server)?
        } else {
            None
        };
        match report_frame {
            Some(true) => return Ok(response),
            Some(false) => {}
            None => {
                state.history().discarded.observe(&message, server, None)?;
                if !state.history().drain(&message, server, Instant::now()).0
                    && !correlation_traffic(&message)
                {
                    recovery.buffer(state, message, server)?;
                }
            }
        }
    }
    Ok(catchup::Response::unavailable())
}

fn replay_live(
    state: &mut State,
    live: Vec<Message>,
    mut seen: HashSet<String>,
    initial: &HashSet<String>,
    pages: &mut RecoveryPages,
) {
    // A matched row proves that this and all earlier live positions in its
    // channel are already covered by that channel's page edge.
    let mut edges = BTreeMap::new();
    for (position, message) in live.iter().enumerate() {
        if let Some(id) = message.tags.get("msgid") {
            for channel in event_channels(message).map(fold) {
                if pages
                    .covered
                    .get(&channel)
                    .is_some_and(|ids| ids.contains(id))
                {
                    edges.insert(channel, position);
                }
            }
        }
    }
    for (position, message) in live.into_iter().enumerate() {
        let Some(id) = message.tags.get("msgid") else {
            state.ingest(&message, false);
            continue;
        };
        let fresh = seen.insert(id.clone());
        let uncovered = |channel: &str| {
            edges
                .get(&fold(channel))
                .is_none_or(|edge| *edge < position)
        };
        if message.command == "SYSTEM" {
            state.advance_system(
                id,
                event_channels(&message).filter(|channel| uncovered(channel)),
            );
            if fresh {
                state.record_system(&message, false, false);
            } else if !initial.contains(id) {
                if let Some(row) = pages.systems.get_mut(id)
                    && row.sequence >= state.oldest_event()
                {
                    row.include(event_channels(&message));
                    state.update_recovered_system(
                        row.sequence,
                        &message,
                        row.channels.values().map(String::as_str),
                        false,
                        false,
                    );
                    pages.classified_live.insert(id.clone());
                } else if pages.classified_live.insert(id.clone()) {
                    state.notice("GAP: a live SYSTEM body was evicted during recovery");
                }
            }
        } else if fresh {
            let covered = event_channels(&message)
                .next()
                .filter(|name| !uncovered(name))
                .map(fold);
            let edge = covered
                .as_ref()
                .and_then(|channel| state.checkpoints.get(channel))
                .cloned();
            state.ingest(&message, false);
            if let Some((channel, edge)) = covered.zip(edge) {
                state.checkpoints.insert(channel, edge);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientConfig;

    #[test]
    fn live_recovery_does_not_replay_evicted_history_or_regress_channel_anchor() {
        let config: ClientConfig = toml::from_str(
            r##"
            host = "localhost"
            port = 6697
            account = "alice"
            nick = "alice"
            token_file = "unused"
            channels = ["#first", "#other"]
        "##,
        )
        .unwrap();
        let mut state = State::new(&config).unwrap();
        let mut seen = state.remembered_ids();
        let mut buffered = Vec::new();
        for n in 0..600 {
            let mut m = Message::new(
                "PRIVMSG",
                [if n < 2 { "#first" } else { "#other" }, "message"],
            );
            m.prefix = Some("Human!human@airc".into());
            m.tags.insert("account".into(), "human".into());
            m.tags.insert("msgid".into(), format!("id-{n}"));
            if n == 0 {
                buffered.push(m.clone());
            }
            seen.insert(format!("id-{n}"));
            state.ingest(&m, true);
        }
        assert!(!state.remembered_ids().contains("id-0"));
        while state.has_unread() {
            state.read(200);
        }
        replay_live(
            &mut state,
            buffered,
            seen,
            &HashSet::new(),
            &mut RecoveryPages::default(),
        );
        assert!(
            !state.has_unread(),
            "duplicate must not become new conversation"
        );
        assert_eq!(state.checkpoints["#first"], "id-1");
    }

    #[test]
    fn system_live_routing_protects_active_and_queued_join_anchors() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        for channel in ["#first", "#second", "#third"] {
            assert!(history.enqueue(channel, now).is_none());
        }
        let mut ids = ReadIds::default();
        assert_eq!(dispatch(&mut history, now, &mut ids).params[1], "#first");
        assert_eq!(
            observe(&mut history, now, ":test.airc BATCH +h1 chathistory #first").0,
            Disposition::Consumed
        );
        let mut live = Message::new("SYSTEM", ["#first", "1", "test.kind", "info", "live"]);
        live.tags
            .insert(crate::system::CHANNELS.into(), "#first,#second".into());
        assert_eq!(
            history.observe(&live, "test.airc", "Alice", now).unwrap().0,
            Disposition::Live
        );
        let mut replay = Message::new("SYSTEM", ["#first", "1", "test.kind", "info", "old"]);
        replay.prefix = Some("test.airc".into());
        crate::system::stamp(
            &mut replay,
            "controller",
            "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01",
            "2026-12-12T11:00:00.000Z",
        );
        replay.tags.insert("batch".into(), "h1".into());
        assert_eq!(
            history
                .observe(&replay, "test.airc", "Alice", now)
                .unwrap()
                .0,
            Disposition::Consumed
        );
        let (disposition, _) = observe(&mut history, now, ":test.airc BATCH -h1");
        assert!(
            matches!(disposition, Disposition::Replay { anchor: false, rows } if rows.len() == 1)
        );
        assert!(history.queue[0].live);
        assert!(!history.queue[1].live);
    }

    #[test]
    fn system_recovery_uses_the_late_live_route_without_regressing_page_edges() {
        let config: ClientConfig = toml::from_str(
            r##"
            host = "localhost"
            port = 6697
            account = "alice"
            nick = "alice"
            token_file = "unused"
            channels = ["#extra", "#first", "#second"]
        "##,
        )
        .unwrap();
        let mut state = State::new(&config).unwrap();
        let id = "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01";
        let latest = "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02";
        let frame = |channel, id, body| {
            let mut frame = Message::new("SYSTEM", [channel, "1", "test.kind", "info", body]);
            frame.prefix = Some("test.airc".into());
            crate::system::stamp(&mut frame, "controller", id, "2026-12-12T11:00:00.000Z");
            frame
        };
        let mut pages = RecoveryPages::default();
        for (channel, id, body, fresh) in [
            ("#first", id, "@alice one shared body", true),
            ("#first", latest, "later page edge", true),
            ("#second", id, "@alice one shared body", false),
        ] {
            pages
                .covered
                .entry(channel.into())
                .or_default()
                .insert(id.into());
            pages.system(&mut state, &frame(channel, id, body), None, fresh, true);
        }
        let mut live = frame("#extra", id, "@alice one shared body");
        live.tags
            .insert(crate::system::CHANNELS.into(), "#extra,#first".into());
        let seen = state.remembered_ids();
        replay_live(&mut state, vec![live], seen, &HashSet::new(), &mut pages);
        assert_eq!(state.checkpoints["#first"], latest);
        assert_eq!(state.checkpoints["#second"], id);
        assert_eq!(state.checkpoints["#extra"], id);
        let text = state.read(10);
        assert_eq!(text.matches("one shared body").count(), 1);
        assert!(
            text.contains("#extra,#first,#second System [info]: @alice one shared body"),
            "{text}"
        );
        assert!(
            !text
                .lines()
                .find(|line| line.contains("one shared body"))
                .unwrap()
                .starts_with("history ")
        );
    }

    #[test]
    fn system_recovery_keeps_duplicate_checkpoint_progress_after_ring_eviction() {
        let config: ClientConfig = toml::from_str(
            r##"
            host = "localhost"
            port = 6697
            account = "alice"
            nick = "alice"
            token_file = "unused"
            channels = ["#first", "#other"]
        "##,
        )
        .unwrap();
        let mut state = State::new(&config).unwrap();
        let id = "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01";
        let mut frame = Message::new(
            "SYSTEM",
            ["#first", "1", "test.kind", "info", "@alice old body"],
        );
        frame.prefix = Some("test.airc".into());
        crate::system::stamp(&mut frame, "controller", id, "2026-12-12T11:00:00.000Z");
        let mut pages = RecoveryPages::default();
        pages.system(&mut state, &frame, None, true, true);
        for n in 0..513 {
            let mut member = Message::new("PRIVMSG", ["#first", "unrelated"]);
            member.prefix = Some("Human!human@airc".into());
            member.tags.insert("msgid".into(), format!("id-{n}"));
            state.ingest(&member, true);
        }
        assert!(!state.remembered_ids().contains(id));
        let before = state.sequence();
        frame.params[0] = "#other".into();
        pages.system(&mut state, &frame, None, false, true);
        assert_eq!(state.sequence(), before);
        assert_eq!(state.checkpoints["#other"], id);
        let read = state.read(512);
        assert!(read.contains("GAP"), "{read}");
        assert!(!read.contains("old body"));
    }

    fn line(text: &str) -> Message {
        Message::parse(text).unwrap()
    }

    fn dispatch(history: &mut JoinHistory, now: Instant, ids: &mut ReadIds) -> Message {
        history
            .dispatch(now, ids, JOIN_PAGE, None, |_| true)
            .0
            .unwrap()
    }

    fn observe(history: &mut JoinHistory, now: Instant, frame: &str) -> (Disposition, Vec<Notice>) {
        history
            .observe(&line(frame), "test.airc", "Alice", now)
            .unwrap()
    }

    fn opener(history: &mut JoinHistory, now: Instant, request: &Message, id: &str) {
        let label = &request.tags[crate::protocol::READ_ID_REQUEST];
        let channel = &request.params[1];
        assert_eq!(
            observe(
                history,
                now,
                &format!("@airc.dev/read-id={label} :test.airc BATCH +{id} chathistory {channel}")
            )
            .0,
            Disposition::Consumed
        );
    }

    #[test]
    fn stalled_labelled_page_yields_and_replaces_without_publishing_partial_rows() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        let mut ids = ReadIds::new(true);
        assert!(history.enqueue("#a", now).is_none());
        assert!(history.enqueue("#A", now).is_none());
        assert!(history.enqueue("#b", now).is_none());
        let first = dispatch(&mut history, now, &mut ids);
        assert_eq!(first.params[1], "#a");
        opener(&mut history, now, &first, "old-a");
        assert_eq!(
            observe(
                &mut history,
                now,
                "@batch=old-a;msgid=stale :Bob!bob@airc PRIVMSG #a :partial"
            )
            .0,
            Disposition::Consumed
        );
        assert_eq!(
            observe(
                &mut history,
                now,
                "@msgid=live :Bob!bob@airc PRIVMSG #a :live"
            )
            .0,
            Disposition::Live
        );
        let later = now + ATTEMPT;
        let second = dispatch(&mut history, later, &mut ids);
        assert_eq!(second.params[1], "#b");
        opener(&mut history, later, &second, "b");
        let late_system = "@batch=old-a;airc.dev/system-publisher=controller;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01;time=2026-12-12T11:00:00.000Z :test.airc SYSTEM #a 1 test.kind info :stale system";
        let (stale, notices) = observe(&mut history, later, late_system);
        assert_eq!(stale, Disposition::Consumed);
        assert!(notices.is_empty());
        assert!(
            matches!(observe(&mut history, later, ":test.airc BATCH -b").0, Disposition::Replay { rows, .. } if rows.is_empty())
        );
        let replacement = dispatch(&mut history, later, &mut ids);
        assert_eq!(replacement.params[1], "#a");
        let label = &first.tags[crate::protocol::READ_ID_REQUEST];
        let (stale, notices) = observe(
            &mut history,
            later,
            &format!(
                "@airc.dev/read-id={label} :test.airc FAIL CHATHISTORY HISTORY_LOST #a :late failure"
            ),
        );
        assert_eq!(stale, Disposition::Consumed);
        assert!(notices.is_empty());
        opener(&mut history, later, &replacement, "replacement");
        let (stale, notices) = observe(&mut history, later, late_system);
        assert_eq!(stale, Disposition::Consumed);
        assert!(notices.is_empty());
        assert_eq!(
            observe(&mut history, later, ":test.airc BATCH -old-a").0,
            Disposition::Consumed
        );
        assert_eq!(
            observe(
                &mut history,
                later,
                "@batch=replacement;msgid=fresh :Bob!bob@airc PRIVMSG #a :complete"
            )
            .0,
            Disposition::Consumed
        );
        let (done, notices) = observe(&mut history, later, ":test.airc BATCH -replacement");
        assert!(notices.is_empty());
        assert!(matches!(done, Disposition::Replay { anchor: false, rows }
            if rows.len() == 1 && rows[0].message.params[1] == "complete"));
        assert_eq!(history.status("#a"), Some("complete (1 messages)"));
    }

    #[test]
    fn legacy_drain_keeps_unrelated_channels_available_and_allows_late_repair() {
        let now = Instant::now();
        let later = now + ATTEMPT;
        let mut history = JoinHistory::default();
        let mut ids = ReadIds::default();
        history.enqueue("#a", now);
        history.enqueue("#b", now);
        dispatch(&mut history, now, &mut ids);
        assert_eq!(dispatch(&mut history, later, &mut ids).params[1], "#b");
        observe(&mut history, later, ":test.airc BATCH +late chathistory #a");
        observe(&mut history, later, ":test.airc BATCH +b chathistory #b");
        let (done, _) = observe(&mut history, later, ":test.airc BATCH -b");
        assert!(matches!(done, Disposition::Replay { rows, .. } if rows.is_empty()));
        assert!(
            history
                .dispatch(later, &mut ids, JOIN_PAGE, None, |_| true)
                .0
                .is_none()
        );
        observe(&mut history, later, ":test.airc BATCH -late");
        assert_eq!(dispatch(&mut history, later, &mut ids).params[1], "#a");
        observe(
            &mut history,
            later,
            ":test.airc BATCH +fresh chathistory #a",
        );
        let (done, notices) = observe(&mut history, later, ":test.airc BATCH -fresh");
        assert!(matches!(done, Disposition::Replay { rows, .. } if rows.is_empty()));
        assert!(notices.is_empty());
    }

    #[test]
    fn malformed_page_is_discarded_without_poisoning_other_targets() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        let mut ids = ReadIds::default();
        history.enqueue("#a", now);
        history.enqueue("#b", now);
        dispatch(&mut history, now, &mut ids);
        observe(&mut history, now, ":test.airc BATCH +a chathistory #a");
        observe(
            &mut history,
            now,
            "@batch=a;msgid=first :Bob!bob@airc PRIVMSG #a :one",
        );
        observe(
            &mut history,
            now,
            "@batch=a;msgid=other :Bob!bob@airc PRIVMSG #b :wrong target",
        );
        let (done, notices) = observe(&mut history, now, ":test.airc BATCH -a");
        assert_eq!(done, Disposition::Consumed);
        assert_eq!(notices.len(), 1);
        assert!(notices[0].critical);
        assert_eq!(dispatch(&mut history, now, &mut ids).params[1], "#b");
        assert!(
            observe(
                &mut history,
                now,
                ":elsewhere FAIL CHATHISTORY INVALID_TARGET #b :unrelated"
            )
            .1
            .is_empty()
        );
        observe(&mut history, now, ":test.airc BATCH +b chathistory #b");
        assert!(matches!(
            observe(&mut history, now, ":test.airc BATCH -b").0,
            Disposition::Replay { .. }
        ));
    }

    #[test]
    fn lookup_owner_and_reference_are_bound_through_cancel_and_completion() {
        let now = Instant::now();
        let until = now + JOIN_DEADLINE;
        let mut history = JoinHistory::default();
        let mut ids = ReadIds::new(true);
        let old = history.lookup("#a", "m1", now, until).unwrap();
        let first = dispatch(&mut history, now, &mut ids);
        history.cancel_lookup(&old);
        let new = history.lookup("#a", "m1", now, until).unwrap();
        let second = dispatch(&mut history, now, &mut ids);
        assert_eq!(second.params, ["AROUND", "#a", "msgid=m1", "1"]);
        assert_ne!(old, new);
        opener(&mut history, now, &first, "old");
        opener(&mut history, now, &second, "new");
        for wire in [
            "@batch=old;msgid=m1 :Bob!bob@airc PRIVMSG #a :stale",
            ":test.airc BATCH -old",
            "@batch=new;msgid=m1 :Bob!bob@airc PRIVMSG #a :first",
            "@batch=new :Bob!bob@airc PRIVMSG #a :second",
        ] {
            assert_eq!(observe(&mut history, now, wire).0, Disposition::Consumed);
            assert!(history.take_lookup().is_none());
        }
        assert_eq!(
            observe(&mut history, now, ":test.airc BATCH -new").0,
            Disposition::Consumed
        );
        let (key, result) = history.take_lookup().unwrap();
        assert_eq!(key, new);
        assert_eq!(result.unwrap().params[1], "first\nsecond");
        let missing = history.lookup("#a", "gone", now, until).unwrap();
        let request = dispatch(&mut history, now, &mut ids);
        let label = &request.tags[crate::protocol::READ_ID_REQUEST];
        observe(
            &mut history,
            now,
            &format!("@airc.dev/read-id={label} :test.airc FAIL CHATHISTORY HISTORY_LOST #a :gone"),
        );
        let (key, error) = history.take_lookup().unwrap();
        assert_eq!(key, missing);
        assert!(matches!(error, Err(LookupError::ReferenceUnavailable)));
    }

    #[test]
    fn advertised_history_limit_is_bounded_and_authenticated() {
        for (wire, limit) in [
            (":test.airc 005 Alice CHATHISTORY=1 :are supported", Some(1)),
            (
                ":test.airc 005 Alice CHATHISTORY=19 :are supported",
                Some(19),
            ),
            (
                ":test.airc 005 Alice CHATHISTORY=20 :are supported",
                Some(20),
            ),
            (
                ":test.airc 005 Alice CHATHISTORY=500 :are supported",
                Some(20),
            ),
            (
                ":test.airc 005 Alice CHATHISTORY=0 :are supported",
                Some(20),
            ),
            (":test.airc 005 Alice -CHATHISTORY :are supported", Some(20)),
            (
                ":test.airc 005 Alice CHATHISTORY=invalid :are supported",
                None,
            ),
            (
                ":test.airc 005 Alice CHATHISTORY=18446744073709551616 :are supported",
                None,
            ),
            (":test.airc 005 Bob CHATHISTORY=1 :are supported", None),
            (":spoof.airc 005 Alice CHATHISTORY=1 :are supported", None),
        ] {
            assert_eq!(
                page_limit(&line(wire), "test.airc", "Alice"),
                limit,
                "{wire}"
            );
        }
    }

    fn named_state() -> State {
        let config: ClientConfig = toml::from_str(
            r##"
            host = "localhost"
            port = 6697
            account = "alice"
            nick = "Alice"
            token_file = "unused"
            channels = ["#work"]
        "##,
        )
        .unwrap();
        let mut state = State::new(&config).unwrap();
        state.start_channels("test.airc", ReadIds::new(true));
        state
    }

    #[test]
    fn registration_and_early_snapshots_do_not_use_the_live_event_budget() {
        let mut state = named_state();
        let now = Instant::now();
        for index in 0..128 {
            let channel = format!("#channel-{index}");
            let id = format!("{:016x}", index + 1);
            state.startup_joined(&channel, Some(id.clone()), now);
            for reply in [
                format!(":test.airc MODE {channel} +o Alice"),
                format!("@airc.dev/read-id={id} :test.airc 331 Alice {channel} :No topic"),
                format!("@airc.dev/read-id={id} :test.airc 353 Alice = {channel} :@Alice"),
                format!("@airc.dev/read-id={id} :test.airc 366 Alice {channel} :End of NAMES"),
            ] {
                assert!(
                    !startup_frame(&mut state, &line(&reply), "test.airc").unwrap(),
                    "{reply}"
                );
            }
        }
        // Delaying a later join past the setup deadline cannot age an earlier
        // reply that was processed while it was timely.
        assert!(
            state
                .setup_tick(now + crate::agent_session::channels::SETUP_TIMEOUT, None)
                .is_empty()
        );
        for reply in [
            ":test.airc 002 Alice :Your host",
            ":test.airc 005 Alice CHATHISTORY=19 :are supported",
        ] {
            assert!(!startup_frame(&mut state, &line(reply), "test.airc").unwrap());
        }
        assert_eq!(state.history_limit(), 19);
        let mut recovery = Recovery::new(&state, false);
        for _ in 0..512 {
            recovery
                .buffer(
                    &mut state,
                    line(":Bob!bob@airc PRIVMSG #channel-0 :live"),
                    "test.airc",
                )
                .unwrap();
        }
        assert_eq!(recovery.live.len(), 512);
        assert!(
            recovery
                .buffer(
                    &mut state,
                    line(":Bob!bob@airc PRIVMSG #channel-0 :too many"),
                    "test.airc"
                )
                .is_err()
        );
    }

    #[test]
    fn both_initial_sources_filter_orphans_and_reject_unknown_system_routes() {
        for during_join in [true, false] {
            let mut state = named_state();
            state.startup_joined("#work", None, Instant::now());
            let mut recovery = Recovery::new(&state, true);
            let mut initial = Vec::new();
            let mut feed = |state: &mut State, message: Message| {
                if during_join {
                    if startup_frame(state, &message, "test.airc")? {
                        buffer_startup_event(&mut initial, message)?;
                    }
                    Ok(())
                } else {
                    recovery.buffer(state, message, "test.airc")
                }
            };
            for frame in [
                "@batch=orphan;msgid=orphan :Bob!bob@airc PRIVMSG #work :orphan text",
                "@airc.dev/read-id=0000000000000099 :test.airc BATCH +old chathistory #work",
                "@batch=old;msgid=late :Bob!bob@airc PRIVMSG #work :stale text",
                "@batch=old;airc.dev/system-publisher=controller;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01;time=2026-12-12T11:00:00.000Z :test.airc SYSTEM #work 1 test.kind info :late system",
                ":test.airc BATCH -old",
            ] {
                feed(&mut state, line(frame)).unwrap();
            }
            let bad = line(
                "@batch=orphan;airc.dev/system-publisher=controller;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02;time=2026-12-12T11:00:00.000Z :test.airc SYSTEM #work 1 test.kind info :unknown route",
            );
            let later = line("@msgid=newer :Bob!bob@airc PRIVMSG #work :must not apply");
            let error = [bad, later]
                .into_iter()
                .try_for_each(|message| feed(&mut state, message))
                .unwrap_err();
            assert!(error.to_string().contains("invalid batch or routing"));
            assert!(initial.is_empty() && recovery.live.is_empty());
            assert!(state.checkpoints.is_empty() && !state.has_unread());
        }
    }

    #[test]
    fn stale_labelled_errors_leave_readiness_and_send_matching_unchanged() {
        let mut state = named_state();
        let now = Instant::now();
        state.startup_joined("#work", Some("0000000000000001".into()), now);
        for frame in [
            "@airc.dev/read-id=0000000000000099 :test.airc 400 Alice :stale read",
            "@airc.dev/read-id=0000000000000099 :test.airc 403 Alice #work :stale read",
            ":Alice!alice@airc JOIN #other",
        ] {
            let outcome = state.ingest_live_at(&line(frame), now).unwrap();
            assert!(!outcome.ordinary && outcome.confirmed.is_none() && outcome.control.is_none());
            assert!(!state.has_unread());
        }
        assert!(!state.joined("#other"));
        let error = state
            .ingest_live_at(
                &line(":test.airc 403 Alice #work :real unlabelled error"),
                now,
            )
            .unwrap();
        assert!(error.ordinary);
        assert!(state.has_unread());
    }

    #[test]
    fn lookup_misses_require_membership_and_dispatch_checks_it_again() {
        let mut state = named_state();
        let now = Instant::now();
        let until = now + JOIN_DEADLINE;
        for index in 0..130 {
            let error = state
                .begin_lookup(&format!("#absent{index}"), "missing", until)
                .unwrap_err();
            assert!(error.contains("current membership"));
        }
        assert!(state.history().legacy.is_empty());
        state.startup_joined("#work", None, now);
        state.ingest(
            &line("@msgid=local :Bob!bob@airc PRIVMSG #work :local hit"),
            false,
        );
        assert!(state.retained_show("local").unwrap().contains("local hit"));
        let key = state.begin_lookup("#work", "missing", until).unwrap();
        let mut ids = ReadIds::default();
        assert!(
            state
                .history()
                .dispatch(now, &mut ids, JOIN_PAGE, None, |_| false)
                .0
                .is_none()
        );
        let (finished, result) = state.take_lookup().unwrap();
        assert_eq!(finished, key);
        assert!(
            matches!(result, Err(LookupError::Failed(detail)) if detail.contains("membership"))
        );
        let key = state.begin_lookup("#work", "missing", until).unwrap();
        dispatch(state.history(), now, &mut ids);
        state.cancel_lookup(&key);
        assert_eq!(state.history().legacy.len(), 1);
        state.startup_joined("#other", None, now);
        state.history().enqueue("#other", now);
        assert_eq!(dispatch(state.history(), now, &mut ids).params[1], "#other");
    }

    fn long_replay() -> (Vec<(String, bool)>, String) {
        let logical = format!(
            "{}\n{}\n{}",
            vec!["x"; 4092].join("\n"),
            format_args!("{} {}{}", "a".repeat(299), "b".repeat(150), "c".repeat(450)),
            format_args!(
                "{} {}{} @Alice",
                "a".repeat(299),
                "b".repeat(150),
                "c".repeat(443)
            )
        );
        let frames = multiline::split(&logical, 479);
        let first = format!("{} ", "a".repeat(299));
        let middle = format!("{}{}", "b".repeat(150), "c".repeat(329));
        let last = "c".repeat(121);
        let addressed_last = format!("{} @Alice", "c".repeat(114));
        assert_eq!(frames.len(), 4098);
        for (frame, (expected, concat)) in frames[4092..].iter().zip([
            (&first, false),
            (&middle, true),
            (&last, true),
            (&first, false),
            (&middle, true),
            (&addressed_last, true),
        ]) {
            assert_eq!(frame, &(expected.clone(), concat));
        }
        assert_eq!([first.len(), middle.len(), last.len()], [300, 479, 121]);
        let expected = vec!["x"; 4092]
            .into_iter()
            .chain([
                first.as_str(),
                middle.as_str(),
                last.as_str(),
                first.as_str(),
                middle.as_str(),
                addressed_last.as_str(),
            ])
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(expected.len(), 9989);
        (frames, expected)
    }

    fn replay_wire(
        id: &str,
        nested: bool,
        label: &str,
        frames: &[(String, bool)],
        blank: bool,
    ) -> Vec<Message> {
        let mut wire = vec![line(&format!(
            "@airc.dev/read-id={label} :test.airc BATCH +{id} chathistory #work"
        ))];
        let child = format!("m-{id}");
        let mut stamp = line(&format!(
            "@batch={id};msgid=one;account=user :Nick!user@airc BATCH +{child} draft/multiline #work"
        ));
        if nested {
            wire.push(stamp.clone());
        }
        for (index, (body, concat)) in frames.iter().enumerate() {
            let body = if blank && index == 0 { "" } else { body };
            let mut row = Message::new("PRIVMSG", ["#work", body]);
            row.prefix = stamp.prefix.clone();
            row.tags.insert(
                "batch".into(),
                if nested { child.as_str() } else { id }.into(),
            );
            if !nested {
                row.tags.insert("account".into(), "user".into());
            }
            if !nested && index == 0 {
                row.tags.insert("msgid".into(), "one".into());
            }
            if nested && *concat {
                row.tags
                    .insert("draft/multiline-concat".into(), String::new());
            }
            wire.push(row);
        }
        if nested {
            stamp.params = vec![format!("-{child}")];
            stamp.tags.remove("msgid");
            wire.push(stamp);
        }
        wire.push(line(&format!(":test.airc BATCH -{id}")));
        wire
    }

    #[test]
    fn flat_and_nested_replacements_publish_once_with_the_first_header() {
        let (frames, expected) = long_replay();
        let now = Instant::now();
        let limits = Limits {
            max_bytes: 64 * 1024,
            max_lines: 4096,
        };
        for (nested, blank, interrupted) in
            [(false, false, 3), (true, false, 32), (true, true, 4099)]
        {
            let mut state = named_state();
            state.startup_joined("#work", None, now);
            state.history().enqueue("#work", now);
            let first = state.channel_tick(now, nested.then_some(limits)).unwrap();
            let mut stale = replay_wire(
                "old",
                nested,
                &first.tags[crate::protocol::READ_ID_REQUEST],
                &frames,
                blank,
            )
            .into_iter();
            for frame in stale.by_ref().take(interrupted) {
                state.ingest_live_at(&frame, now).unwrap();
            }
            assert!(state.checkpoints.is_empty());
            let later = now + ATTEMPT;
            let next = state.channel_tick(later, nested.then_some(limits)).unwrap();
            let mut fresh = replay_wire(
                "new",
                nested,
                &next.tags[crate::protocol::READ_ID_REQUEST],
                &frames,
                blank,
            );
            assert_ne!(first.tags, next.tags);
            let close = fresh.pop().unwrap();
            let mut fresh = fresh.into_iter();
            state.ingest_live_at(&fresh.next().unwrap(), later).unwrap();
            for frame in stale.chain(fresh) {
                state.ingest_live_at(&frame, later).unwrap();
            }
            assert!(state.checkpoints.is_empty());
            state.ingest_live_at(&close, later).unwrap();
            assert_eq!(state.checkpoints["#work"], "one");
            assert_eq!(
                state.history().status("#work"),
                Some("complete (1 messages)")
            );
            let text = state.read(512);
            assert_eq!(text.matches("Nick(user):").count(), 1);
            assert!(text.contains(" @Alice"), "{text}");
            let body = if blank {
                &expected[2..]
            } else {
                expected.as_str()
            };
            assert!(text.contains(&body.replace('\n', "\n| ")));
            assert!(!text.contains("GAP"), "{text}");
        }
    }

    #[test]
    fn fallback_catchup_and_around_keep_one_addressed_record_and_no_lookup_checkpoint() {
        let (frames, expected) = long_replay();
        let now = Instant::now();
        let mut state = named_state();
        state.startup_joined("#work", None, now);
        let mut pending = PendingChannel::new("#work", &state.checkpoints);
        let mut recovery = Recovery::new(&state, true);
        let label = "0000000000000089";
        let mut page = Page::new("#work", Some(label.into()), 20, PAGE_BYTES, None);
        for frame in replay_wire("recovery", false, label, &frames, false) {
            page.observe(&frame, "test.airc", "Alice");
        }
        assert!(!page.invalid);
        assert_eq!(
            recovery
                .apply(&mut state, &mut pending, page.rows)
                .as_deref(),
            Some("msgid=one")
        );
        assert_eq!(pending.activity.messages.len(), 1);
        assert!(pending.activity.messages[0].addressed);
        assert_eq!(state.checkpoints["#work"], "one");
        assert!(matches!(
            state.readiness(super::super::attention::WakeMode::Mentions, now),
            Ok(super::super::attention::Readiness::TimedOut)
        ));
        let report = catchup::Response::unavailable()
            .render(
                BTreeMap::from([("#work".into(), pending.activity)]),
                &HashSet::new(),
                "trial",
                1,
            )
            .unwrap();
        assert_eq!(report.0.matches("CATCHUP").count(), 1);
        let key = state
            .begin_lookup("#work", "one", now + JOIN_DEADLINE)
            .unwrap();
        let request = state.channel_tick(now, None).unwrap();
        let label = &request.tags[crate::protocol::READ_ID_REQUEST];
        for frame in replay_wire("lookup", false, label, &frames, false) {
            state.ingest_live_at(&frame, now).unwrap();
        }
        let (id, result) = state.take_lookup().unwrap();
        assert_eq!(id, key);
        assert_eq!(result.unwrap().params[1], expected);
        assert_eq!(state.checkpoints["#work"], "one");
    }

    #[test]
    fn a_silent_page_exhausts_its_replacement_and_reports_one_gap() {
        let now = Instant::now();
        let mut ids = ReadIds::new(true);
        let mut history = JoinHistory::default();
        history.enqueue("#a", now);
        history.enqueue("#b", now);
        let old = dispatch(&mut history, now, &mut ids);
        let later = now + ATTEMPT;
        let b = dispatch(&mut history, later, &mut ids);
        opener(&mut history, later, &b, "b");
        assert!(matches!(
            observe(&mut history, later, ":test.airc BATCH -b").0,
            Disposition::Replay { .. }
        ));
        let replacement = dispatch(&mut history, later, &mut ids);
        opener(&mut history, later, &replacement, "replacement");
        observe(
            &mut history,
            later,
            "@batch=replacement;msgid=partial :Bob!bob@airc PRIVMSG #a :partial",
        );
        let (late, notices) = observe(
            &mut history,
            now + JOIN_DEADLINE,
            ":test.airc BATCH -replacement",
        );
        assert_eq!(late, Disposition::Consumed);
        assert_eq!(notices.iter().filter(|notice| notice.critical).count(), 1);
        opener(&mut history, now + JOIN_DEADLINE, &old, "late-open");
        assert!(
            observe(
                &mut history,
                now + JOIN_DEADLINE,
                ":test.airc BATCH -late-open"
            )
            .1
            .is_empty()
        );
        assert_eq!(history.status("#a"), Some("incomplete"));
        assert_eq!(history.status("#b"), Some("complete (0 messages)"));
    }

    #[test]
    fn oversized_page_and_unsent_queue_report_scoped_failures_without_checkpoints() {
        let now = Instant::now();
        let mut state = named_state();
        state.startup_joined("#work", None, now);
        state.startup_joined("#other", None, now);
        state.history().enqueue("#work", now);
        let first = state.channel_tick(now, None).unwrap();
        state.history().active.as_mut().unwrap().page.text_left = 7;
        let label = &first.tags[crate::protocol::READ_ID_REQUEST];
        for frame in [
            format!("@airc.dev/read-id={label} :test.airc BATCH +h chathistory #work"),
            "@batch=h;msgid=row :Bob!bob@airc PRIVMSG #work :one".into(),
            "@batch=h :Bob!bob@airc PRIVMSG #work :two".into(),
            "@batch=h :Bob!bob@airc PRIVMSG #work :over".into(),
            ":test.airc BATCH -h".into(),
        ] {
            state.ingest_live_at(&line(&frame), now).unwrap();
        }
        assert!(state.checkpoints.is_empty());
        assert_eq!(state.history().status("#work"), Some("incomplete"));
        state.history().enqueue("#other", now);
        assert_eq!(state.channel_tick(now, None).unwrap().params[1], "#other");
        state.history_unsent();
        assert_eq!(state.history().status("#other"), Some("incomplete"));
        let read = state.read(512);
        assert_eq!(read.matches("GAP: history for").count(), 2, "{read}");
        assert!(!read.contains("Bob"), "{read}");
    }

    #[tokio::test]
    async fn a_partial_catchup_report_expires_and_late_report_rows_stay_out_of_service() {
        let (mut connection, peer, mut requests) = Connection::test_transport();
        let mut state = named_state();
        state.startup_joined("#work", None, Instant::now());
        let mut recovery = Recovery::new(&state, true);
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let send = async {
            let request = requests.recv().await.unwrap();
            assert_eq!(request[0].command, "CATCHUP");
            for wire in [
                ":test.airc BATCH +c airc.dev/catch-up 2026-12-12T11:00:00.000Z",
                "@batch=c :test.airc CATCHUP CHANNEL #work 17 2 complete",
                "@msgid=live :Bob!bob@airc PRIVMSG #work :still live",
            ] {
                peer.send(line(wire)).await.unwrap();
            }
        };
        let report = recover_report(
            &mut connection,
            &mut state,
            &mut recovery,
            "test.airc",
            Instant::now() + Duration::from_millis(250),
            &mut tick,
        );
        let (report, ()) = tokio::join!(report, send);
        assert_eq!(recovery.live.len(), 1);
        let report = report
            .unwrap()
            .render(BTreeMap::new(), &HashSet::new(), "trial", 1)
            .unwrap();
        assert!(report.0.contains("server report unavailable"));
        assert!(!report.1.contains("17"));
        for wire in [
            "@batch=c :test.airc CATCHUP CHANNEL #work 37 2 complete",
            ":test.airc BATCH -c",
        ] {
            let outcome = state.ingest_live(&line(wire)).unwrap();
            assert!(!outcome.ordinary);
        }
        assert!(!state.has_unread());
        replay_live(
            &mut state,
            recovery.live,
            recovery.seen,
            &recovery.initial,
            &mut recovery.pages,
        );
        assert_eq!(state.checkpoints["#work"], "live");
    }

    #[test]
    fn fallback_separator_and_retained_header_are_charged_at_exact_bounds() {
        let first = line("@batch=h;msgid=one :Nick!user@airc PRIVMSG #work :one");
        let next = line("@batch=h :Nick!user@airc PRIVMSG #work :two");
        let mut page = Page::new("#work", None, 1, 7, None);
        assert!(page.retain(&first, "test.airc"));
        assert!(page.retain(&next, "test.airc"));
        assert_eq!(page.text_left, 0);
        assert!(!page.retain(&next, "test.airc"));
        let mut page = Page::new("#work", None, 1, 7, None);
        page.bytes_left = 7;
        assert!(
            !page.retain(&first, "test.airc"),
            "header consumes the retained-byte budget"
        );
    }
}
