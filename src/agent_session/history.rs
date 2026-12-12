use super::{
    catchup::{self, Fetched, FetchedMessage},
    state::State,
};
use crate::{
    client::Connection,
    protocol::{CATCH_UP, CATCH_UP_BEFORE, Message, fold},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

/// One LATEST page per fresh live JOIN; deadline includes time in the queue.
const JOIN_PAGE: usize = 20;
const JOIN_BYTES: usize = 2 * 1024 * 1024;
const JOIN_DEADLINE: Duration = Duration::from_secs(20);
const MAX_QUEUED: usize = 128;
const MAX_QUEUE_BYTES: usize = 16 * 1024;
/// Active plus discarded chathistory batch IDs.
const MAX_BATCHES: usize = 8;

/// A local fact for the event log; critical notices wake every waiter.
pub(super) struct Notice {
    pub critical: bool,
    pub text: String,
}

/// How the session handles one inbound event while a JOIN page is fetched.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Disposition {
    Live,
    /// A message of the active page; `anchor` permits moving the channel's
    /// recovery checkpoint (no newer live message has been seen there).
    Replay {
        anchor: bool,
    },
    /// Correlation traffic, a discarded line, or an uncorrelated reply.
    Consumed,
}

struct Queued {
    channel: String,
    deadline: Instant,
    live: bool,
    /// A `show` lookup of one msgid instead of a JOIN page.
    lookup: Option<String>,
}

struct Active {
    channel: String,
    deadline: Instant,
    batch: Option<String>,
    messages: usize,
    bytes: usize,
    complete: bool,
    canceled: bool,
    live: bool,
    lookup: Option<String>,
    /// The single correlated message a lookup returned.
    found: Option<Message>,
}

/// The outcome of one `show` lookup: never recorded as an event.
pub(super) type Lookup = Result<Message, String>;

/// Event-driven initial history for fresh live JOINs: one correlated request
/// at a time, streamed into the bounded event log while live input continues.
#[derive(Default)]
pub(super) struct JoinHistory {
    queue: VecDeque<Queued>,
    active: Option<Active>,
    /// Late or uncorrelated chathistory batches whose lines are dropped.
    discard: VecDeque<String>,
    /// After a timeout or uncorrelated reply, no further fetch on this connection.
    quarantined: bool,
    /// Per joined channel; removed when the channel is left.
    status: BTreeMap<String, String>,
    /// A finished lookup and its msgid, awaiting the `show` that asked for it.
    looked_up: Option<(String, Lookup)>,
}

impl JoinHistory {
    pub fn status(&self, key: &str) -> Option<&str> {
        self.status.get(key).map(String::as_str)
    }

    fn set(&mut self, channel: &str, status: impl Into<String>) {
        self.status.insert(fold(channel), status.into());
    }

    pub fn enqueue(&mut self, channel: &str, now: Instant) -> Option<Notice> {
        let key = fold(channel);
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.lookup.is_none() && fold(&a.channel) == key)
            || self
                .queue
                .iter()
                .any(|q| q.lookup.is_none() && fold(&q.channel) == key)
        {
            return None;
        }
        let bytes = self.queue.iter().map(|q| q.channel.len()).sum::<usize>() + channel.len();
        let refused = if self.quarantined {
            "history setup is stopped for this connection"
        } else if self.queue.len() >= MAX_QUEUED || bytes > MAX_QUEUE_BYTES {
            "the history setup queue is full"
        } else {
            self.queue.push_back(Queued {
                channel: channel.into(),
                deadline: now + JOIN_DEADLINE,
                live: false,
                lookup: None,
            });
            self.set(channel, "queued");
            return None;
        };
        self.set(channel, "unavailable");
        Some(Notice {
            critical: true,
            text: format!(
                "GAP: initial history for {channel} was not fetched: {refused}; reconnect explicitly to recover it"
            ),
        })
    }

    /// Queue one bounded `AROUND msgid=` fetch for `show`; its result arrives via
    /// `take_lookup`, never as a transcript event or checkpoint.
    pub fn lookup(&mut self, channel: &str, msgid: &str, now: Instant) -> Result<(), String> {
        if self.quarantined {
            return Err(
                "history lookups are stopped for this connection; reconnect explicitly".into(),
            );
        }
        if self.queue.len() >= MAX_QUEUED {
            return Err("the history queue is full".into());
        }
        self.looked_up = None;
        self.queue.push_back(Queued {
            channel: channel.into(),
            deadline: now + JOIN_DEADLINE,
            live: false,
            lookup: Some(msgid.into()),
        });
        Ok(())
    }

    /// The finished lookup's msgid and result; callers discard other msgids.
    pub fn take_lookup(&mut self) -> Option<(String, Lookup)> {
        self.looked_up.take()
    }

    fn settle(&mut self, msgid: Option<String>, result: Lookup) {
        if let Some(msgid) = msgid {
            self.looked_up = Some((msgid, result));
        }
    }

    /// The channel was left or kicked: drop it, keeping an in-flight reply correlated.
    pub fn cancel(&mut self, key: &str) -> Option<Notice> {
        self.status.remove(key);
        let (dropped, kept) = std::mem::take(&mut self.queue)
            .into_iter()
            .partition::<VecDeque<_>, _>(|q| fold(&q.channel) == key);
        self.queue = kept;
        for queued in dropped {
            let why = format!("{} is no longer joined", queued.channel);
            self.settle(queued.lookup, Err(why));
        }
        let active = self.active.as_mut().filter(|a| fold(&a.channel) == key)?;
        active.canceled = true;
        if active.lookup.is_some() {
            return None;
        }
        Some(Notice {
            critical: false,
            text: format!(
                "{}: initial history canceled; no longer joined",
                active.channel
            ),
        })
    }

    /// The next request to write, if none is in flight.
    pub fn dispatch(&mut self, now: Instant) -> (Option<Message>, Vec<Notice>) {
        let mut notices = Vec::new();
        if self.active.is_some() || self.quarantined {
            return (None, notices);
        }
        while let Some(next) = self.queue.pop_front() {
            if now >= next.deadline && next.lookup.is_some() {
                self.settle(
                    next.lookup,
                    Err("the history lookup timed out while queued".into()),
                );
                continue;
            }
            if now >= next.deadline {
                self.set(&next.channel, "incomplete: timed out while queued");
                notices.push(Notice {
                    critical: true,
                    text: format!("GAP: initial history for {} timed out while queued; context may be missing", next.channel),
                });
                continue;
            }
            let request = if let Some(msgid) = &next.lookup {
                let reference = format!("msgid={msgid}");
                Message::new(
                    "CHATHISTORY",
                    ["AROUND", next.channel.as_str(), reference.as_str(), "1"],
                )
            } else {
                self.set(&next.channel, "loading");
                notices.push(Notice {
                    critical: false,
                    text: format!("{}: joined; initial bounded history window (up to {JOIN_PAGE} messages) follows; earlier context may exist", next.channel),
                });
                Message::new("CHATHISTORY", ["LATEST", next.channel.as_str(), "*", "20"])
            };
            self.active = Some(Active {
                channel: next.channel,
                deadline: next.deadline,
                batch: None,
                messages: 0,
                bytes: 0,
                complete: true,
                canceled: false,
                live: next.live,
                lookup: next.lookup,
                found: None,
            });
            return (Some(request), notices);
        }
        (None, notices)
    }

    /// The request could not be queued for writing; nothing was sent.
    pub fn unsent(&mut self) -> Option<Notice> {
        let active = self.active.take()?;
        if active.lookup.is_some() {
            let why = "the history lookup was not sent; connection queue unavailable";
            self.settle(active.lookup, Err(why.into()));
            return None;
        }
        self.set(&active.channel, "unavailable: request not sent");
        Some(Notice {
            critical: true,
            text: format!(
                "GAP: initial history for {} was not requested; connection queue unavailable",
                active.channel
            ),
        })
    }

    fn remember(&mut self, batch: &str) {
        if self.discard.len() == MAX_BATCHES - 1 {
            self.discard.pop_front();
        }
        self.discard.push_back(batch.into());
    }

    /// Stop fetching on this connection rather than let a late or ambiguous
    /// reply contaminate another channel's page.
    fn quarantine(&mut self, why: &str) -> Notice {
        self.quarantined = true;
        if let Some(active) = self.active.take() {
            if let Some(batch) = &active.batch {
                self.remember(batch);
            }
            if active.lookup.is_some() {
                self.settle(active.lookup, Err(format!("history lookup stopped: {why}")));
            } else {
                self.set(&active.channel, format!("incomplete: {why}"));
            }
        }
        for queued in std::mem::take(&mut self.queue) {
            if queued.lookup.is_some() {
                self.settle(queued.lookup, Err(format!("history lookup stopped: {why}")));
            } else {
                self.set(&queued.channel, "unavailable: history setup stopped");
            }
        }
        Notice {
            critical: true,
            text: format!(
                "GAP: initial history setup stopped for this connection: {why}; reconnect explicitly to recover"
            ),
        }
    }

    pub fn expire(&mut self, now: Instant) -> Option<Notice> {
        if self.active.as_ref().is_some_and(|a| now >= a.deadline) {
            return Some(self.quarantine("a history reply timed out"));
        }
        None
    }

    fn finish(&mut self, active: Active) -> Option<Notice> {
        if active.lookup.is_some() {
            let result = if active.canceled {
                Err(format!("{} is no longer joined", active.channel))
            } else {
                match active.found {
                    Some(message) if active.complete => Ok(message),
                    _ => Err("the server returned no single matching message".into()),
                }
            };
            self.settle(active.lookup, result);
            return None;
        }
        if active.canceled {
            return None;
        }
        if active.complete {
            self.set(
                &active.channel,
                format!("complete ({} messages)", active.messages),
            );
            return None;
        }
        self.set(&active.channel, "incomplete");
        Some(Notice {
            critical: true,
            text: format!(
                "GAP: initial history for {} is incomplete (over {JOIN_PAGE} messages or {JOIN_BYTES} bytes, or uncorrelated content); context may be missing",
                active.channel
            ),
        })
    }

    pub fn observe(&mut self, m: &Message) -> (Disposition, Option<Notice>) {
        let tag = m.tags.get("batch");
        let active_batch = self.active.as_ref().and_then(|a| a.batch.clone());
        if m.command == "BATCH" {
            let first = m.params.first().map(String::as_str).unwrap_or("");
            if let Some(id) = first.strip_prefix('+')
                && m.params.get(1).is_some_and(|kind| kind == "chathistory")
            {
                if let Some(active) = &mut self.active
                    && active.batch.is_none()
                    && tag.is_none()
                    && m.params
                        .get(2)
                        .is_some_and(|t| fold(t) == fold(&active.channel))
                {
                    active.batch = Some(id.into());
                    return (Disposition::Consumed, None);
                }
                self.remember(id);
                return (
                    Disposition::Consumed,
                    Some(self.quarantine("an uncorrelated history batch arrived")),
                );
            }
            if let Some(id) = first.strip_prefix('-') {
                if active_batch.as_deref() == Some(id) {
                    let active = self.active.take().expect("active batch");
                    return (Disposition::Consumed, self.finish(active));
                }
                if let Some(n) = self.discard.iter().position(|d| d == id) {
                    self.discard.remove(n);
                    return (Disposition::Consumed, None);
                }
            }
        }
        if let Some(tag) = tag {
            if active_batch.as_ref() == Some(tag) {
                return (self.line(m), None);
            }
            if self.discard.contains(tag) {
                return (Disposition::Consumed, None);
            }
            return (Disposition::Live, None);
        }
        if m.command == "FAIL" && m.params.first().is_some_and(|c| c == "CHATHISTORY") {
            let correlated = self.active.as_ref().is_some_and(|a| {
                a.batch.is_none() && m.params.get(2).is_some_and(|t| fold(t) == fold(&a.channel))
            });
            if !correlated {
                return (
                    Disposition::Consumed,
                    Some(self.quarantine("an uncorrelated history failure arrived")),
                );
            }
            let active = self.active.take().expect("correlated request");
            if active.lookup.is_some() {
                // An expired message is an explicit history gap, not an empty answer.
                let why = format!("not retained by the server: {}", m.params.join(" "));
                self.settle(active.lookup, Err(why));
                return (Disposition::Consumed, None);
            }
            if active.canceled {
                return (Disposition::Consumed, None);
            }
            self.set(&active.channel, "unavailable");
            return (
                Disposition::Consumed,
                Some(Notice {
                    critical: true,
                    text: format!(
                        "GAP: initial history unavailable for {}: {}",
                        active.channel,
                        m.params.join(" ")
                    ),
                }),
            );
        }
        if history_text(m).is_some() {
            let targets = event_channels(m).map(fold).collect::<HashSet<_>>();
            // Live traffic after JOIN is newer than the page; keep its anchors.
            if let Some(active) = self
                .active
                .as_mut()
                .filter(|a| targets.contains(&fold(&a.channel)))
            {
                active.live = true;
            }
            for queued in self
                .queue
                .iter_mut()
                .filter(|q| targets.contains(&fold(&q.channel)))
            {
                queued.live = true;
            }
        }
        (Disposition::Live, None)
    }

    fn line(&mut self, m: &Message) -> Disposition {
        let active = self.active.as_mut().expect("active batch");
        if active.canceled || !active.complete {
            return Disposition::Consumed;
        }
        let body = history_text(m).filter(|_| fold(&m.params[0]) == fold(&active.channel));
        if let Some(msgid) = &active.lookup {
            // Exactly the requested message. Without multiline, its later
            // fallback lines carry no msgid and continue the same message.
            match (&mut active.found, m.tags.get("msgid"), body) {
                (None, Some(id), Some(body)) if id == msgid => {
                    active.bytes = body.len();
                    active.found = Some(m.clone());
                }
                (Some(found), None, Some(body))
                    if found.command != "SYSTEM"
                        && m.command != "SYSTEM"
                        && active.bytes + 1 + body.len() <= JOIN_BYTES =>
                {
                    active.bytes += 1 + body.len();
                    found.params[1].push('\n');
                    found.params[1].push_str(body);
                }
                _ => active.complete = false,
            }
            return Disposition::Consumed;
        }
        if let Some(body) = body {
            active.messages += usize::from(m.tags.contains_key("msgid"));
            active.bytes += body.len();
        }
        if body.is_none() || active.messages > JOIN_PAGE || active.bytes > JOIN_BYTES {
            active.complete = false;
            return Disposition::Consumed;
        }
        Disposition::Replay {
            anchor: !active.live,
        }
    }
}

fn history_text(message: &Message) -> Option<&str> {
    match (message.command.as_str(), message.params.as_slice()) {
        ("PRIVMSG" | "NOTICE", [_, text]) | ("SYSTEM", [_, _, _, _, text]) => Some(text),
        _ => None,
    }
}

struct PendingFetched {
    first: Message,
    addressed: bool,
    code: bool,
}

impl PendingFetched {
    fn new(first: &Message, state: &State) -> Self {
        let addressed = state.recovery_mention(first);
        let code = history_text(first)
            .is_some_and(|text| text.bytes().filter(|byte| *byte == b'`').count() % 2 != 0);
        Self {
            first: first.clone(),
            addressed,
            code,
        }
    }

    /// The fallback follows its first frame contiguously, keeping the target,
    /// sender and time without another msgid. Keep only the matching state.
    fn extend(&mut self, continuation: &Message, state: &State) {
        let first = &self.first;
        if matches!(first.command.as_str(), "PRIVMSG" | "NOTICE")
            && first.command == continuation.command
            && first.prefix == continuation.prefix
            && first.params.first() == continuation.params.first()
            && first.tags.get("time") == continuation.tags.get("time")
            && first.tags.get("account") == continuation.tags.get("account")
            && let Some(text) = history_text(continuation)
        {
            self.addressed |= crate::attention::continuation_addressed(
                text,
                crate::attention::Identity {
                    nick: &state.nick,
                    account: &state.account,
                },
                &mut self.code,
            );
        }
    }

    fn finish(mut self) -> FetchedMessage {
        let tags = &mut self.first.tags;
        FetchedMessage {
            id: tags.remove("msgid").expect("fetched message has an ID"),
            before: tags.get(CATCH_UP_BEFORE).is_some_and(String::is_empty),
            addressed: self.addressed,
            parent: tags.remove("+reply"),
        }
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
) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(20),
        recover_inner(connection, state, channels, server, session),
    )
    .await
    .context("history recovery timed out; session was not started, reconnect explicitly")?
}

async fn recover_inner(
    connection: &mut Connection,
    state: &mut State,
    channels: &[String],
    server: &str,
    session: &str,
) -> Result<()> {
    let catchup = connection.capabilities.contains(CATCH_UP);
    let mut fetched = BTreeMap::new();
    let mut fetched_own = HashSet::new();
    let anchors = state.checkpoints.clone();
    // Keep recovery deduplication independent of the 512 reply-reference ring:
    // catching up other channels can evict a reference before live is drained.
    // Bounded by configured channels (128) * pages (6) * page size (20) + 512.
    let initial = state.remembered_ids();
    let mut seen = initial.clone();
    let mut live = Vec::new();
    let mut live_ids = BTreeMap::new();
    let mut pages = RecoveryPages::default();
    // Startup JOIN responses are already in the connection's bounded queue.
    // Membership evidence is tracked as each live event is buffered, so a
    // KICK stops that channel's recovery at once.
    while let Ok(message) = connection.inbound.try_recv() {
        check_recovery_error(&message)?;
        ensure!(
            live.len() < 512,
            "live events exceeded recovery buffer; reconnect explicitly"
        );
        state.track(&message);
        if (catchup || message.command == "SYSTEM")
            && let Some(id) = message.tags.get("msgid")
        {
            live_ids.insert(id.clone(), live.len());
        }
        live.push(message);
    }
    for channel in channels {
        if !state.joined(channel) {
            continue;
        }
        let mut reference = anchors.get(&fold(channel)).map(|id| format!("msgid={id}"));
        let mut latest = reference.is_none();
        let mut fetched_ids = HashSet::new();
        let mut activity = Fetched {
            initial: latest,
            ..Fetched::default()
        };
        if latest {
            state.context(format!("{channel}: initial bounded history window (up to 20 messages); earlier context may exist"));
        }
        for page in 0..6 {
            let m = Message::new(
                "CHATHISTORY",
                [
                    if latest { "LATEST" } else { "AFTER" },
                    channel.as_str(),
                    reference.as_deref().unwrap_or("*"),
                    "20",
                ],
            );
            connection
                .outbound
                .send(vec![m])
                .await
                .context("disconnected during history request")?;
            let mut batch = None;
            let mut count = 0;
            let mut last = None;
            let mut lost = false;
            let mut pending: Option<PendingFetched> = None;
            loop {
                let m = connection
                    .inbound
                    .recv()
                    .await
                    .context("disconnected during history recovery")?;
                check_recovery_error(&m)?;
                // Every reply must name this request's target; an uncorrelated
                // one could belong to nothing this client asked for.
                if m.command == "FAIL" && m.params.first().is_some_and(|v| v == "CHATHISTORY") {
                    if !m.params.get(2).is_some_and(|v| fold(v) == fold(channel)) {
                        bail!("uncorrelated history failure during recovery; reconnect explicitly");
                    }
                    if state.joined(channel) {
                        let gap = format!(
                            "GAP: history unavailable for {channel}: {}",
                            m.params.join(" ")
                        );
                        if catchup {
                            activity.incomplete = true;
                            state.context(gap);
                        } else {
                            state.notice(gap);
                        }
                    }
                    lost = !latest && m.params.get(1).is_some_and(|v| v == "HISTORY_LOST");
                    break;
                }
                if m.command == "BATCH" && batch.is_none() {
                    if let Some(id) = m.params.first().and_then(|v| v.strip_prefix('+'))
                        && m.params.get(1).is_some_and(|v| v == "chathistory")
                    {
                        if !m.params.get(2).is_some_and(|v| fold(v) == fold(channel)) {
                            bail!(
                                "uncorrelated history batch during recovery; reconnect explicitly"
                            );
                        }
                        batch = Some(id.to_string());
                        continue;
                    }
                } else if m.command == "BATCH"
                    && m.params.first().and_then(|v| v.strip_prefix('-')) == batch.as_deref()
                {
                    break;
                }
                if batch.is_some() && m.tags.get("batch") == batch.as_ref() {
                    ensure!(
                        history_text(&m).is_none()
                            || m.params.first().is_some_and(|v| fold(v) == fold(channel)),
                        "history batch contained another target; reconnect explicitly"
                    );
                    // A KICK stops this channel: its remaining replay is dropped.
                    if !state.joined(channel) {
                        continue;
                    }
                    // Multiline fallback lines after the first carry no msgid;
                    // only identified lines count as messages or move the anchor.
                    let mut observed_live = false;
                    if let Some(id) = m.tags.get("msgid") {
                        count += 1;
                        ensure!(count <= 20, "server exceeded requested history bound");
                        last = Some(id.clone());
                        // The live frame can have arrived before its copy in
                        // the fetched page. Keep one record with the live wake.
                        let fresh = seen.insert(id.clone());
                        pages
                            .covered
                            .entry(fold(channel))
                            .or_default()
                            .insert(id.clone());
                        observed_live = fresh && live_ids.contains_key(id);
                        if catchup {
                            if let Some(message) = pending.take() {
                                activity.messages.push(message.finish());
                            }
                            if history_text(&m).is_some() {
                                if m.tags.get("account") == Some(&state.account) {
                                    fetched_own.insert(id.clone());
                                }
                                if !live_ids.contains_key(id) && fetched_ids.insert(id.clone()) {
                                    pending = Some(PendingFetched::new(&m, state));
                                }
                            }
                        }
                        if m.command == "SYSTEM" {
                            let live = live_ids.get(id).map(|&index| &live[index]);
                            pages.system(state, &m, live, fresh, catchup);
                            continue;
                        }
                    } else if let Some(first) = pending.as_mut() {
                        first.extend(&m, state);
                    }
                    if catchup && !observed_live {
                        state.ingest_catchup_history(&m);
                    } else {
                        state.ingest(&m, !observed_live);
                    }
                } else {
                    ensure!(
                        live.len() < 512,
                        "live events exceeded recovery buffer; reconnect explicitly"
                    );
                    state.track(&m);
                    if (catchup || m.command == "SYSTEM")
                        && let Some(id) = m.tags.get("msgid")
                    {
                        live_ids.insert(id.clone(), live.len());
                    }
                    live.push(m);
                }
            }
            if let Some(message) = pending.take() {
                activity.messages.push(message.finish());
            }
            if !state.joined(channel) {
                state.context(format!(
                    "{channel}: history recovery stopped; no longer joined"
                ));
                break;
            }
            if lost {
                latest = true;
                reference = None;
                continue;
            }
            // Byte-bounded pages can be short; only an empty page ends catch-up.
            if count == 0 || latest {
                break;
            }
            if page == 5 {
                let gap = format!(
                    "GAP: {channel} catch-up capped at 6 history pages; additional history may be missing"
                );
                if catchup {
                    activity.incomplete = true;
                    state.context(gap);
                } else {
                    state.notice(gap);
                }
                break;
            }
            reference = last.map(|id| format!("msgid={id}"));
            ensure!(
                reference.is_some(),
                "history response has no message reference"
            );
        }
        if catchup && state.joined(channel) {
            fetched.insert(channel.clone(), activity);
        }
    }
    let report = if catchup {
        connection
            .outbound
            .send(vec![Message::new("CATCHUP", Vec::<String>::new())])
            .await
            .context("disconnected during catch-up request")?;
        let mut response = catchup::Response::default();
        loop {
            let frame = connection
                .inbound
                .recv()
                .await
                .context("disconnected during catch-up response")?;
            check_recovery_error(&frame)?;
            match response.ingest(&frame, server)? {
                Some(true) => break,
                Some(false) => {}
                None => {
                    ensure!(
                        live.len() < 512,
                        "live events exceeded recovery buffer; reconnect explicitly"
                    );
                    state.track(&frame);
                    if let Some(id) = frame.tags.get("msgid") {
                        live_ids.insert(id.clone(), live.len());
                    }
                    live.push(frame);
                }
            }
        }
        Some(response)
    } else {
        None
    };
    for activity in fetched.values_mut() {
        activity
            .messages
            .retain(|record| !live_ids.contains_key(&record.id));
    }
    replay_live(state, live, seen, &initial, &mut pages);
    let id = state.sequence() + 1;
    if let Some((notice, full)) =
        report.and_then(|report| report.render(fetched, &fetched_own, session, id))
    {
        state.record_catchup(notice, full);
    }
    Ok(())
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
        let (request, _) = history.dispatch(now);
        assert_eq!(request.unwrap().params[1], "#first");
        assert_eq!(
            history
                .observe(&line(":test.airc BATCH +h1 chathistory #first"))
                .0,
            Disposition::Consumed
        );
        let mut live = Message::new("SYSTEM", ["#first", "1", "test.kind", "info", "live"]);
        live.tags
            .insert(crate::system::CHANNELS.into(), "#first,#second".into());
        assert_eq!(history.observe(&live).0, Disposition::Live);
        let mut replay = Message::new("SYSTEM", ["#first", "1", "test.kind", "info", "old"]);
        replay.tags.insert("batch".into(), "h1".into());
        replay.tags.insert("msgid".into(), "old-id".into());
        assert_eq!(
            history.observe(&replay).0,
            Disposition::Replay { anchor: false }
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

    #[test]
    fn join_history_correlates_one_page_at_a_time_and_quarantines_strays() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        assert!(history.enqueue("#a", now).is_none());
        assert!(history.enqueue("#A", now).is_none(), "deduplicated by fold");
        assert!(history.enqueue("#b", now).is_none());
        let (request, notices) = history.dispatch(now);
        assert_eq!(request.unwrap().params, ["LATEST", "#a", "*", "20"]);
        assert!(notices.iter().all(|n| !n.critical));
        assert!(history.dispatch(now).0.is_none(), "one request in flight");
        // Live traffic newer than the page keeps the live anchor.
        let live = line("@msgid=live :Bob!bob@airc PRIVMSG #a :live");
        assert_eq!(history.observe(&live).0, Disposition::Live);
        let open = line(":test.airc BATCH +h1 chathistory #a");
        assert_eq!(history.observe(&open).0, Disposition::Consumed);
        let replay = line("@batch=h1;msgid=1 :Bob!bob@airc PRIVMSG #a :old");
        assert_eq!(
            history.observe(&replay).0,
            Disposition::Replay { anchor: false }
        );
        // Another target inside the page makes it incomplete, never live.
        let stray = line("@batch=h1;msgid=2 :Bob!bob@airc PRIVMSG #b :elsewhere");
        assert_eq!(history.observe(&stray).0, Disposition::Consumed);
        let (end, notice) = history.observe(&line(":test.airc BATCH -h1"));
        assert_eq!(end, Disposition::Consumed);
        assert!(notice.is_some_and(|n| n.critical));
        assert_eq!(history.status("#a"), Some("incomplete"));
        assert_eq!(history.dispatch(now).0.unwrap().params[1], "#b");
        // A failure naming another channel cannot settle #b: fetching stops.
        let (failure, notice) = history.observe(&line(
            ":test.airc FAIL CHATHISTORY INVALID_TARGET #a :Join first",
        ));
        assert_eq!(failure, Disposition::Consumed);
        assert!(notice.is_some_and(|n| n.critical));
        assert!(history.status("#b").unwrap().starts_with("incomplete"));
        assert!(history.enqueue("#c", now).is_some_and(|n| n.critical));
        assert!(history.dispatch(now).0.is_none());
        // A late reply is discarded rather than recorded as live conversation.
        for late in [
            ":test.airc BATCH +h2 chathistory #b",
            "@batch=h2;msgid=3 :Bob!bob@airc PRIVMSG #b :late",
            ":test.airc BATCH -h2",
        ] {
            assert_eq!(
                history.observe(&line(late)).0,
                Disposition::Consumed,
                "{late}"
            );
        }
    }

    #[test]
    fn join_history_bounds_cancellation_and_timeouts_are_explicit() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        history.enqueue("#a", now);
        history.dispatch(now);
        history.observe(&line(":test.airc BATCH +h1 chathistory #a"));
        for n in 0..=JOIN_PAGE {
            let m = line(&format!(
                "@batch=h1;msgid=m{n} :Bob!bob@airc PRIVMSG #a :{n}"
            ));
            let expected = if n < JOIN_PAGE {
                Disposition::Replay { anchor: true }
            } else {
                Disposition::Consumed
            };
            assert_eq!(history.observe(&m).0, expected);
        }
        assert!(history.observe(&line(":test.airc BATCH -h1")).1.is_some());
        // A KICK cancels a queued or in-flight page; its reply stays correlated.
        history.enqueue("#b", now);
        history.dispatch(now);
        assert!(history.cancel("#b").is_some());
        assert_eq!(history.status("#b"), None);
        assert_eq!(
            history
                .observe(&line(
                    ":test.airc FAIL CHATHISTORY INVALID_TARGET #b :Join first"
                ))
                .0,
            Disposition::Consumed
        );
        // A request that outlives its deadline stops further setup fetches.
        history.enqueue("#c", now);
        history.dispatch(now);
        let notice = history.expire(now + JOIN_DEADLINE).unwrap();
        assert!(notice.critical && notice.text.contains("timed out"));
        assert_eq!(
            history
                .observe(&line(":test.airc BATCH +h3 chathistory #c"))
                .0,
            Disposition::Consumed
        );
        assert_eq!(
            history
                .observe(&line("@batch=h3;msgid=x :Bob!bob@airc PRIVMSG #c :late"))
                .0,
            Disposition::Consumed
        );
    }

    #[test]
    fn lookups_are_correlated_single_messages_and_never_replayed() {
        let now = Instant::now();
        let mut history = JoinHistory::default();
        history.lookup("#a", "m1", now).unwrap();
        // A JOIN page for the same channel still queues behind the lookup.
        assert!(history.enqueue("#a", now).is_none());
        let (request, notices) = history.dispatch(now);
        assert_eq!(request.unwrap().params, ["AROUND", "#a", "msgid=m1", "1"]);
        assert!(notices.is_empty());
        assert_eq!(
            history
                .observe(&line(":test.airc BATCH +l1 chathistory #a"))
                .0,
            Disposition::Consumed
        );
        let found = line("@batch=l1;msgid=m1 :Bob!bob@airc PRIVMSG #a :parent");
        assert_eq!(history.observe(&found).0, Disposition::Consumed);
        assert!(history.take_lookup().is_none(), "only at batch end");
        assert_eq!(
            history.observe(&line(":test.airc BATCH -l1")).0,
            Disposition::Consumed
        );
        let (msgid, found) = history.take_lookup().unwrap();
        assert_eq!(
            (msgid.as_str(), found.unwrap().params[1].as_str()),
            ("m1", "parent")
        );
        assert_eq!(history.dispatch(now).0.unwrap().params[0], "LATEST");
        let (_, notice) =
            history.observe(&line(":test.airc FAIL CHATHISTORY INVALID_TARGET #a :x"));
        assert!(notice.is_some_and(|n| n.critical));
        // A missing message is an explicit error; another msgid is not a match.
        let mut history = JoinHistory::default();
        history.lookup("#a", "gone", now).unwrap();
        history.dispatch(now);
        let (_, notice) = history.observe(&line(
            ":test.airc FAIL CHATHISTORY HISTORY_LOST #a :history reference no longer retained",
        ));
        assert!(notice.is_none());
        let (msgid, missing) = history.take_lookup().unwrap();
        assert_eq!(msgid, "gone");
        assert!(missing.unwrap_err().contains("not retained by the server"));
        history.lookup("#a", "m2", now).unwrap();
        history.dispatch(now);
        for event in [
            ":test.airc BATCH +l2 chathistory #a",
            "@batch=l2;msgid=other :Bob!bob@airc PRIVMSG #a :neighbor",
            ":test.airc BATCH -l2",
        ] {
            assert_eq!(history.observe(&line(event)).0, Disposition::Consumed);
        }
        assert!(history.take_lookup().unwrap().1.is_err());
        // Without multiline, fallback lines after the first carry no msgid and
        // continue the same message.
        history.lookup("#a", "m5", now).unwrap();
        history.dispatch(now);
        for event in [
            ":test.airc BATCH +l3 chathistory #a",
            "@batch=l3;msgid=m5 :Bob!bob@airc PRIVMSG #a :first line",
            "@batch=l3 :Bob!bob@airc PRIVMSG #a :second line",
            ":test.airc BATCH -l3",
        ] {
            assert_eq!(history.observe(&line(event)).0, Disposition::Consumed);
        }
        let (msgid, found) = history.take_lookup().unwrap();
        assert_eq!(
            (msgid.as_str(), found.unwrap().params[1].as_str()),
            ("m5", "first line\nsecond line")
        );
        // A timed-out lookup quarantines like any history reply and reports it.
        history.lookup("#a", "m3", now).unwrap();
        history.dispatch(now);
        assert!(history.expire(now + JOIN_DEADLINE).is_some());
        let (msgid, expired) = history.take_lookup().unwrap();
        assert_eq!(msgid, "m3");
        assert!(expired.unwrap_err().contains("timed out"));
        assert!(history.lookup("#a", "m4", now).is_err());
    }
}
