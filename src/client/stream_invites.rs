use super::{
    ClientConfig, ReadIds, Ring, SEND_TIMEOUT,
    invites::{self, Action, Moderation, ModerationReply},
    own_prefix, server_numeric,
};
use crate::protocol::{CONTROL_ID_REPLY, Message, fold, valid_channel};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Instant};

const CHANNEL_LIMIT: usize = 128;

enum Membership {
    Join {
        request: invites::Join,
        inviter: Option<String>,
    },
    Part {
        channel: String,
        id: String,
        until: Instant,
    },
    Moderation(PendingModeration),
}

struct PendingModeration {
    action: Action,
    receipt: String,
    channel: String,
    nick: String,
    until: Instant,
}

impl PendingModeration {
    fn request(&self) -> Moderation<'_> {
        Moderation {
            action: self.action,
            id: &self.receipt,
            channel: &self.channel,
            nick: &self.nick,
        }
    }

    fn event(&self, frame: &Message, reply: ModerationReply<'_>) -> Value {
        let mut event = json!({"event":"receipt","receipt":self.receipt,
            "op":self.action.name(),"channel":self.channel});
        match reply {
            ModerationReply::Invited { nick, account } => {
                event["state"] = json!("confirmed");
                event["nick"] = json!(nick);
                event["account"] = json!(account);
                event["target"] = json!(format!("{nick}({account})"));
            }
            ModerationReply::Kicked { nick } => {
                event["state"] = json!("confirmed");
                event["nick"] = json!(nick);
                event["command"] = json!(frame.command);
                event["prefix"] = json!(frame.prefix);
                event["params"] = json!(frame.params);
                event["tags"] = json!(frame.tags);
            }
            ModerationReply::Refused { code, reason } => {
                event["state"] = json!("rejected");
                event["nick"] = json!(self.nick);
                event["code"] = json!(code);
                event["reason"] = json!(reason);
            }
        }
        event
    }
}

impl Membership {
    fn until(&self) -> Instant {
        match self {
            Self::Join { request, .. } => request.until,
            Self::Part { until, .. } => *until,
            Self::Moderation(pending) => pending.until,
        }
    }
}

/// One opted-in stream owns its live membership. Its consumer persists follows
/// across epochs from authenticated JOIN/PART evidence returned through read.
pub(super) struct StreamInvites {
    pub automatic: bool,
    offers: invites::Offers,
    reads: ReadIds,
    joined: BTreeSet<String>,
    refused: BTreeSet<String>,
    listing_until: Option<Instant>,
    pending: Option<Membership>,
    deferred_part: Option<(String, bool)>,
}

impl StreamInvites {
    pub fn start(reads: ReadIds, automatic: bool) -> (Self, Option<Message>) {
        let mut offers = invites::Offers::default();
        let list = automatic.then(|| offers.start_list());
        (
            Self {
                automatic,
                offers,
                reads,
                joined: BTreeSet::new(),
                refused: BTreeSet::new(),
                listing_until: automatic.then(|| Instant::now() + invites::LIST_TIMEOUT),
                pending: None,
                deferred_part: None,
            },
            list,
        )
    }

    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.pending
            .as_ref()
            .map(Membership::until)
            .into_iter()
            .chain(self.listing_until)
            .min()
            .map(Into::into)
    }

    pub fn busy(&self) -> bool {
        self.pending.is_some() || self.deferred_part.is_some()
    }

    pub fn moderation_pending(&self) -> bool {
        matches!(self.pending, Some(Membership::Moderation(_)))
    }

    pub fn moderation_uncertain(&self) -> Option<Value> {
        let Some(Membership::Moderation(pending)) = &self.pending else {
            return None;
        };
        Some(json!({"receipt":pending.receipt,"op":pending.action.name(),
            "channel":pending.channel,"nick":pending.nick}))
    }

    pub fn moderate(
        &mut self,
        outbound: &tokio::sync::mpsc::Sender<Vec<Message>>,
        action: Action,
        channel: String,
        nick: String,
    ) -> Result<String> {
        ensure!(
            !self.busy(),
            "not sent: another channel control awaits confirmation"
        );
        let mut message = action.message(&channel, &nick)?;
        let receipt = uuid::Uuid::new_v4().simple().to_string();
        invites::stamp_control(&mut message, &receipt);
        message.encode()?;
        outbound
            .try_send(vec![message])
            .context("not sent: connection queue unavailable")?;
        self.pending = Some(Membership::Moderation(PendingModeration {
            action,
            receipt: receipt.clone(),
            channel,
            nick,
            until: Instant::now() + SEND_TIMEOUT,
        }));
        Ok(receipt)
    }

    fn has_room(&self, channel: &str) -> bool {
        self.joined.contains(channel)
            || self.refused.contains(channel)
            || self.joined.len() + self.refused.len() < CHANNEL_LIMIT
    }

    pub fn user_control(&mut self, message: Message) -> Result<Option<Message>> {
        let channel = message.params[0].clone();
        ensure!(valid_channel(&channel), "invalid channel");
        let invited_join = matches!(&self.pending, Some(Membership::Join { request, inviter: Some(_) })
            if fold(&request.channel) == fold(&channel));
        if message.command == "PART"
            && self.deferred_part.is_none()
            && (invited_join || (self.pending.is_none() && self.offers.listing()))
        {
            self.deferred_part = Some((channel, invited_join));
            return Ok(None);
        }
        ensure!(
            !self.busy(),
            "not sent: another channel control awaits confirmation"
        );
        if message.command == "PART" {
            return Ok(Some(self.part(channel, false)));
        }
        ensure!(
            !self.joined.contains(&fold(&channel)),
            "not sent: already joined {channel}"
        );
        ensure!(
            self.has_room(&fold(&channel)),
            "not sent: at most {CHANNEL_LIMIT} channels are tracked"
        );
        let (request, message) =
            invites::Join::new(channel, &mut self.reads, Instant::now() + SEND_TIMEOUT)?;
        let inviter = self
            .offers
            .take(&request.channel)
            .map(|offer| offer.inviter);
        self.pending = Some(Membership::Join { request, inviter });
        Ok(Some(message))
    }

    fn part(&mut self, channel: String, after_invited_join: bool) -> Message {
        let key = fold(&channel);
        let mut message = Message::new("PART", [&channel]);
        let needs_reply =
            self.joined.contains(&key) || after_invited_join || self.offers.may_contain(&channel);
        self.offers.cancel(&channel);
        self.refused.remove(&key);
        if needs_reply {
            let id = uuid::Uuid::new_v4().simple().to_string();
            invites::stamp_control(&mut message, &id);
            self.pending = Some(Membership::Part {
                channel,
                id,
                until: Instant::now() + SEND_TIMEOUT,
            });
        }
        message
    }

    pub fn advance(&mut self, ring: &mut Ring, blocked: bool) -> Result<Option<Message>> {
        let now = Instant::now();
        if self.listing_until.is_some_and(|until| now >= until) {
            self.offers.end_list();
            self.listing_until = None;
            ring.push(json!({"event":"invite_list","state":"incomplete",
                "text":"Invitation list incomplete. Continuing with received offers."}));
        }
        ensure!(
            self.pending
                .as_ref()
                .is_none_or(|pending| now < pending.until()),
            "channel confirmation timed out; reconnect explicitly"
        );
        if !self.automatic || self.pending.is_some() || blocked || self.offers.listing() {
            return Ok(None);
        }
        if let Some((channel, after_invited_join)) = self.deferred_part.take() {
            return Ok(Some(self.part(channel, after_invited_join)));
        }
        let joined = &self.joined;
        let refused = &self.refused;
        let room = |offer: &invites::Offer| {
            let key = fold(&offer.channel);
            joined.contains(&key)
                || refused.contains(&key)
                || joined.len() + refused.len() < CHANNEL_LIMIT
        };
        let mut next = None;
        while let Some(offer) = self.offers.pop_ready(room) {
            let key = fold(&offer.channel);
            if self.joined.contains(&key) || self.refused.contains(&key) {
                continue;
            }
            let (request, message) =
                invites::Join::new(offer.channel, &mut self.reads, now + SEND_TIMEOUT)?;
            self.pending = Some(Membership::Join {
                request,
                inviter: Some(offer.inviter),
            });
            next = Some(message);
            break;
        }
        if let Some(channel) = self.offers.capacity_notice(|offer| !room(offer)) {
            ring.push(
                json!({"event":"invite_join","state":"pending","channel":channel,
                "text":"Invitation is still pending. Part an unused channel to free a slot."}),
            );
        }
        Ok(next)
    }

    /// Return true when this frame has been handled as invitation/control traffic.
    pub fn observe(
        &mut self,
        message: &Message,
        server: &str,
        config: &ClientConfig,
        ring: &mut Ring,
    ) -> bool {
        let nick = &config.nick;
        let account = &config.account;
        if let Some(Membership::Moderation(pending)) = self.pending.as_ref()
            && Instant::now() < pending.until
            && let Some(reply) = pending.request().reply(message, server, nick, account)
        {
            if let ModerationReply::Kicked { nick: target } = reply
                && fold(target) == fold(nick)
            {
                self.offers.cancel(&pending.channel);
                let key = fold(&pending.channel);
                self.joined.remove(&key);
                self.refused.remove(&key);
            }
            ring.push(pending.event(message, reply));
            self.pending = None;
            return true;
        }
        if !self.automatic {
            return message.tags.contains_key(CONTROL_ID_REPLY);
        }
        match self.offers.observe(message, server, nick, account) {
            invites::OfferFrame::Ordinary => {}
            invites::OfferFrame::Consumed => {
                if !self.offers.listing() {
                    self.listing_until = None;
                }
                return true;
            }
            invites::OfferFrame::Offered(offer) => {
                if let Some(Membership::Join { request, inviter }) = &mut self.pending
                    && fold(&request.channel) == fold(&offer.channel)
                {
                    *inviter = Some(offer.inviter);
                } else {
                    self.offers.push(offer);
                }
                return true;
            }
        }
        if let Some(channel) = invites::departure(message, server, nick, account) {
            let key = fold(channel);
            self.joined.remove(&key);
            self.refused.remove(&key);
            if matches!(&self.pending, Some(Membership::Part { channel, .. }) if fold(channel) == key)
            {
                self.pending = None;
            }
            return false;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| Instant::now() >= pending.until())
        {
            return true;
        }
        if let Some(Membership::Part { channel, id, .. }) = &self.pending {
            if invites::absent_part(message, id, channel, server, nick) {
                self.offers.cancel(channel);
                self.joined.remove(&fold(channel));
                ring.push(json!({"event":"invite_part","state":"confirmed","channel":channel,"operation_id":id}));
                self.pending = None;
                return true;
            }
            if invites::control_reply(message, id)
                && message.command == "400"
                && server_numeric(message, server, nick)
            {
                ring.push(json!({"event":"invite_part","state":"rejected","channel":channel,"operation_id":id,"code":"400"}));
                self.pending = None;
                return true;
            }
        }
        if let Some(Membership::Join { request, .. }) = &self.pending
            && let Some(confirmed) = request.reply(message, server, nick, account)
        {
            let Some(Membership::Join { request, inviter }) = self.pending.take() else {
                unreachable!()
            };
            let key = fold(&request.channel);
            self.offers.cancel(&request.channel);
            if confirmed {
                self.refused.remove(&key);
                self.joined.insert(key);
            } else if inviter.is_some() {
                self.refused.insert(key);
            }
            if let Some(inviter) = inviter {
                if confirmed {
                    Self::record_join(ring, &request.channel, &inviter, message);
                } else {
                    ring.push(json!({"event":"invite_join","state":"rejected","channel":request.channel,"inviter":inviter,
                        "code":message.command,"reason":message.params.last()}));
                }
                return true;
            }
        } else if message.command == "JOIN"
            && !message.tags.contains_key("batch")
            && own_prefix(message, nick, account)
            && let Some(channel) = message
                .params
                .first()
                .filter(|channel| valid_channel(channel))
        {
            // Explicit configured joins can already be buffered at readiness.
            self.joined.insert(fold(channel));
            self.refused.remove(&fold(channel));
            let offer = self.offers.take(channel);
            self.offers.cancel(channel);
            if let Some(offer) = offer {
                Self::record_join(ring, channel, &offer.inviter, message);
                return true;
            }
        }
        message.tags.contains_key(CONTROL_ID_REPLY)
    }

    fn record_join(ring: &mut Ring, channel: &str, inviter: &str, message: &Message) {
        ring.push(
            json!({"event":"invite_join","state":"confirmed","channel":channel,"inviter":inviter,
            "text":format!("! {}", invites::joined_notice(channel, inviter)),
            "command":"JOIN","prefix":message.prefix,"params":message.params,"tags":message.tags}),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::CONTROL_ID_REQUEST;
    use std::collections::VecDeque;

    #[test]
    fn full_outbound_queue_refuses_a_moderation_control_without_a_receipt() {
        let (mut stream, _) = StreamInvites::start(ReadIds::new(false), false);
        let (outbound, mut incoming) = tokio::sync::mpsc::channel(1);
        outbound
            .try_send(vec![Message::new("PING", ["fixture"])])
            .unwrap();
        let error = stream
            .moderate(&outbound, Action::Invite, "#work".into(), "Guest".into())
            .unwrap_err();
        assert!(error.to_string().starts_with("not sent:"));
        assert!(!stream.busy());
        assert!(stream.moderation_uncertain().is_none());
        assert_eq!(incoming.try_recv().unwrap()[0].command, "PING");
        let receipt = stream
            .moderate(&outbound, Action::Invite, "#work".into(), "Guest".into())
            .unwrap();
        let frames = incoming.try_recv().unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].params, ["Guest", "#work"]);
        assert_eq!(frames[0].tags[CONTROL_ID_REQUEST], receipt);
        assert!(incoming.try_recv().is_err());
    }

    #[test]
    fn a_stream_reuses_a_freed_slot_and_reports_the_latest_inviter() {
        let config: ClientConfig =
            toml::from_str("account = 'alice'\nnick = 'Alice'\ntoken_file = 'unused'").unwrap();
        let mut ring = Ring {
            events: VecDeque::new(),
            bytes: 0,
            cursor: 0,
            error: None,
            pins: None,
        };
        let (mut client, _) = StreamInvites::start(ReadIds::new(true), true);
        client.offers.end_list();
        client.listing_until = None;
        client
            .joined
            .extend((0..CHANNEL_LIMIT).map(|i| format!("#old-{i:03}")));
        let frame = Message::parse(
            "@airc.dev/invited-by=Human(human) :Human!human@airc INVITE Alice #work",
        )
        .unwrap();
        assert!(client.observe(&frame, "test.airc", &config, &mut ring));
        assert!(client.advance(&mut ring, false).unwrap().is_none());
        assert!(client.advance(&mut ring, false).unwrap().is_none());
        assert_eq!(ring.events.len(), 1);
        assert!(client.offers.contains("#work"));
        let departure = Message::parse(":Alice!alice@airc PART #old-000").unwrap();
        assert!(!client.observe(&departure, "test.airc", &config, &mut ring));
        let join = client.advance(&mut ring, false).unwrap().unwrap();
        assert_eq!(join.params, ["#work"]);
        let frame = Message::parse(
            "@airc.dev/invited-by=Other(human) :Other!human@airc INVITE Alice #work",
        )
        .unwrap();
        assert!(client.observe(&frame, "test.airc", &config, &mut ring));
        let label = &join.tags[crate::protocol::READ_ID_REQUEST];
        let reply = Message::parse(&format!(
            "@airc.dev/read-id={label} :Alice!alice@airc JOIN #work"
        ))
        .unwrap();
        assert!(client.observe(&reply, "test.airc", &config, &mut ring));
        assert_eq!(ring.events.back().unwrap().1["inviter"], "Other(human)");
        assert_eq!(ring.events.back().unwrap().1["state"], "confirmed");
        assert!(client.advance(&mut ring, false).unwrap().is_none());
        assert_eq!(client.joined.len(), CHANNEL_LIMIT);
    }

    #[test]
    fn a_stream_can_part_an_offer_before_discovery_has_finished() {
        let config: ClientConfig =
            toml::from_str("account = 'alice'\nnick = 'Alice'\ntoken_file = 'unused'").unwrap();
        let mut ring = Ring {
            events: VecDeque::new(),
            bytes: 0,
            cursor: 0,
            error: None,
            pins: None,
        };
        let (mut invites, _) = StreamInvites::start(ReadIds::new(true), true);
        assert!(
            invites
                .user_control(Message::new("PART", ["#work"]))
                .unwrap()
                .is_none()
        );
        assert!(invites.advance(&mut ring, false).unwrap().is_none());
        for line in [
            "@airc.dev/invited-by=Human(human) :test.airc 336 Alice #work",
            ":test.airc 337 Alice :end",
        ] {
            let frame = Message::parse(line).unwrap();
            assert!(invites.observe(&frame, "test.airc", &config, &mut ring));
        }
        let part = invites.advance(&mut ring, false).unwrap().unwrap();
        assert_eq!(part.command, "PART");
        let id = &part.tags[CONTROL_ID_REQUEST];
        let frame = Message::parse(&format!(
            "@airc.dev/control-id={id} :test.airc 442 Alice #work :absent"
        ))
        .unwrap();
        assert!(invites.observe(&frame, "test.airc", &config, &mut ring));
        assert_eq!(ring.events.back().unwrap().1["state"], "confirmed");
        assert!(invites.advance(&mut ring, false).unwrap().is_none());
    }
}
