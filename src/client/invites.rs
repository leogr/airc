//! Scoped invitation input shared by named sessions and opt-in JSONL.
use super::{ReadIds, own_prefix, server_numeric};
use crate::protocol::{
    CONTROL_ID_REPLY, CONTROL_ID_REQUEST, INVITE_ACCOUNT_TAG, INVITED_BY_TAG, Message,
    READ_ID_REPLY, fold, valid_channel, valid_control_id, valid_inviter, valid_nick,
};
use anyhow::{Result, ensure};
use std::{collections::VecDeque, time::Instant};

const MAX_OFFERS: usize = 128;
pub(crate) const LIST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
pub(crate) const JOIN_REFUSALS: &[&str] = &["403", "405", "471", "473", "474", "475", "476", "477"];

pub(crate) struct Offer {
    pub channel: String,
    pub inviter: String,
}

pub(crate) enum OfferFrame {
    Ordinary,
    Consumed,
    Offered(Offer),
}

pub(crate) fn joined_notice(channel: &str, inviter: &str) -> String {
    let inviter = if inviter == "space-operator" {
        "the space operator"
    } else {
        inviter
    };
    format!("joined {channel} (invited by {inviter})")
}

/// One bounded discovery list and the as-yet undispatched live offers.
#[derive(Default)]
pub(crate) struct Offers {
    listing: bool,
    pending: VecDeque<Offer>,
    overflow: Option<String>,
    overflowed: bool,
    capacity_announced: bool,
}

impl Offers {
    pub fn start_list(&mut self) -> Message {
        self.listing = true;
        Message::new("INVITE", [] as [&str; 0])
    }

    pub fn listing(&self) -> bool {
        self.listing
    }

    pub fn end_list(&mut self) {
        self.listing = false;
    }

    pub fn contains(&self, channel: &str) -> bool {
        let key = fold(channel);
        self.pending.iter().any(|offer| fold(&offer.channel) == key)
    }

    pub fn may_contain(&self, channel: &str) -> bool {
        self.overflowed || self.contains(channel)
    }

    pub fn cancel(&mut self, channel: &str) {
        let key = fold(channel);
        self.pending.retain(|offer| fold(&offer.channel) != key);
        if self.overflow.as_ref().is_some_and(|name| fold(name) == key) {
            self.overflow = None;
        }
    }

    pub fn pop_ready(&mut self, ready: impl FnMut(&Offer) -> bool) -> Option<Offer> {
        let index = self.pending.iter().position(ready)?;
        self.pending.remove(index)
    }

    pub fn take(&mut self, channel: &str) -> Option<Offer> {
        let key = fold(channel);
        self.pop_ready(|offer| fold(&offer.channel) == key)
    }

    pub fn capacity_notice(&mut self, mut blocked: impl FnMut(&Offer) -> bool) -> Option<String> {
        let channel = self.overflow.clone().or_else(|| {
            self.pending
                .iter()
                .find(|offer| blocked(offer))
                .map(|offer| offer.channel.clone())
        });
        if self.pending.len() < MAX_OFFERS {
            self.overflow = None;
        }
        let previous = std::mem::replace(&mut self.capacity_announced, channel.is_some());
        if previous { None } else { channel }
    }

    pub fn push(&mut self, offer: Offer) {
        let key = fold(&offer.channel);
        if let Some(existing) = self
            .pending
            .iter_mut()
            .find(|offer| fold(&offer.channel) == key)
        {
            existing.inviter = offer.inviter;
        } else if self.pending.len() < MAX_OFFERS {
            self.pending.push_back(offer);
        } else {
            self.overflowed = true;
            self.overflow.get_or_insert(offer.channel);
        }
    }

    /// Consume invitation traffic outside ordinary event/history buffers.
    /// Cancel older offers as soon as an authenticated departure is observed.
    pub fn observe(
        &mut self,
        message: &Message,
        server: &str,
        nick: &str,
        account: &str,
    ) -> OfferFrame {
        if let Some(channel) = departure(message, server, nick, account) {
            self.cancel(channel);
        }
        let kind = message.command.as_str();
        if !matches!(kind, "INVITE" | "336" | "337") {
            return OfferFrame::Ordinary;
        }
        if message.tags.contains_key("batch")
            || !message
                .params
                .first()
                .is_some_and(|recipient| fold(recipient) == fold(nick))
        {
            return OfferFrame::Consumed;
        }
        let from_server = message.prefix.as_deref() == Some(server);
        if kind == "337" && from_server && self.listing && message.params.len() == 2 {
            self.end_list();
        } else if let Some(channel) = message
            .params
            .get(1)
            .filter(|channel| valid_channel(channel))
            && message.params.len() == 2
            && let Some(inviter) = message
                .tags
                .get(INVITED_BY_TAG)
                .filter(|label| valid_inviter(label))
            && match kind {
                "336" => self.listing && from_server,
                "INVITE" => {
                    from_server
                        || user_source(message).is_some_and(|(source, account)| {
                            inviter == &format!("{source}({account})")
                        })
                }
                _ => false,
            }
        {
            return OfferFrame::Offered(Offer {
                channel: channel.clone(),
                inviter: inviter.clone(),
            });
        }
        OfferFrame::Consumed
    }
}

fn user_source(message: &Message) -> Option<(&str, &str)> {
    let (nick, userhost) = message.prefix.as_deref()?.split_once('!')?;
    let account = userhost.strip_suffix("@airc")?;
    (valid_nick(nick) && valid_nick(account) && fold(account) == account).then_some((nick, account))
}

pub(crate) fn departure<'a>(
    message: &'a Message,
    server: &str,
    nick: &str,
    account: &str,
) -> Option<&'a str> {
    if message.tags.contains_key("batch") {
        return None;
    }
    let channel = match (message.command.as_str(), message.params.as_slice()) {
        ("PART", [channel, ..]) if own_prefix(message, nick, account) => channel,
        ("KICK", [channel, target, ..])
            if fold(target) == fold(nick)
                && (message.prefix.as_deref() == Some(server)
                    || user_source(message).is_some()) =>
        {
            channel
        }
        _ => return None,
    };
    valid_channel(channel).then_some(channel)
}

pub(crate) struct Join {
    pub channel: String,
    pub label: Option<String>,
    pub until: Instant,
}

impl Join {
    pub fn new(channel: String, reads: &mut ReadIds, until: Instant) -> Result<(Self, Message)> {
        let mut message = Message::new("JOIN", [&channel]);
        let label = reads.label(&mut message)?;
        Ok((
            Self {
                channel,
                label,
                until,
            },
            message,
        ))
    }

    pub fn reply(
        &self,
        message: &Message,
        server: &str,
        nick: &str,
        account: &str,
    ) -> Option<bool> {
        if message.tags.get(READ_ID_REPLY) != self.label.as_ref()
            || message.tags.contains_key("batch")
        {
            return None;
        }
        let target = |index| {
            message
                .params
                .get(index)
                .is_some_and(|channel: &String| fold(channel) == fold(&self.channel))
        };
        if message.command == "JOIN" && own_prefix(message, nick, account) && target(0) {
            return Some(true);
        }
        (server_numeric(message, server, nick)
            && ((JOIN_REFUSALS.contains(&message.command.as_str()) && target(1))
                || (self.label.is_some() && message.command == "400")))
            .then_some(false)
    }
}

pub(crate) fn stamp_control(message: &mut Message, id: &str) {
    debug_assert!(valid_control_id(id));
    message.tags.insert(CONTROL_ID_REQUEST.into(), id.into());
}

pub(crate) fn control_reply(message: &Message, id: &str) -> bool {
    !message.tags.contains_key("batch")
        && message
            .tags
            .get(CONTROL_ID_REPLY)
            .is_some_and(|value| value == id)
}

pub(crate) fn absent_part(
    message: &Message,
    id: &str,
    channel: &str,
    server: &str,
    nick: &str,
) -> bool {
    control_reply(message, id)
        && message.command == "442"
        && server_numeric(message, server, nick)
        && message
            .params
            .get(1)
            .is_some_and(|target| fold(target) == fold(channel))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Invite,
    Kick,
}

impl Action {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Invite => "invite",
            Self::Kick => "kick",
        }
    }

    pub(crate) fn message(self, channel: &str, nick: &str) -> Result<Message> {
        ensure!(valid_channel(channel), "invalid channel");
        ensure!(valid_nick(nick), "invalid nickname");
        Ok(match self {
            Self::Invite => Message::new("INVITE", [nick, channel]),
            Self::Kick => Message::new("KICK", [channel, nick]),
        })
    }
}

pub(crate) struct Moderation<'a> {
    pub action: Action,
    pub id: &'a str,
    pub channel: &'a str,
    pub nick: &'a str,
}

pub(crate) enum ModerationReply<'a> {
    Invited { nick: &'a str, account: &'a str },
    Kicked { nick: &'a str },
    Refused { code: &'a str, reason: &'a str },
}

impl Moderation<'_> {
    pub(crate) fn reply<'a>(
        &self,
        message: &'a Message,
        server: &str,
        nick: &str,
        account: &str,
    ) -> Option<ModerationReply<'a>> {
        if !control_reply(message, self.id) {
            return None;
        }
        let target_channel = |channel: &str| fold(channel) == fold(self.channel);
        let target_nick = |nick: &str| valid_nick(nick) && fold(nick) == fold(self.nick);
        let command = message.command.as_str();
        let params = message.params.as_slice();
        if self.action == Action::Kick
            && command == "KICK"
            && own_prefix(message, nick, account)
            && let [channel, target, _] = params
            && target_channel(channel)
            && target_nick(target)
        {
            return Some(ModerationReply::Kicked { nick: target });
        }
        if !server_numeric(message, server, nick) {
            return None;
        }
        if self.action == Action::Invite
            && command == "341"
            && let [_, target, channel] = params
            && target_nick(target)
            && target_channel(channel)
        {
            let grantee = message.tags.get(INVITE_ACCOUNT_TAG)?;
            return (valid_nick(grantee) && fold(grantee) == *grantee).then_some(
                ModerationReply::Invited {
                    nick: target,
                    account: grantee,
                },
            );
        }
        let reason = match (self.action, command, params) {
            (_, "400", [_, reason]) => reason,
            (_, "403" | "442" | "482", [_, channel, reason]) if target_channel(channel) => reason,
            (Action::Invite, "401", [_, target, reason]) if target_nick(target) => reason,
            (Action::Invite, "443", [_, target, channel, reason])
            | (Action::Kick, "441", [_, target, channel, reason])
                if target_nick(target) && target_channel(channel) =>
            {
                reason
            }
            _ => return None,
        };
        Some(ModerationReply::Refused {
            code: command,
            reason,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moderation_confirmation_requires_the_matching_actor_scope_and_one_grantee() {
        let id = "a1234567890123456789012345678901";
        let invite = Moderation {
            action: Action::Invite,
            id,
            channel: "#work",
            nick: "gUeSt",
        };
        for (tags, response) in [
            (
                "airc.dev/invite-account=alice",
                ":other.airc 341 Human Guest #work",
            ),
            (
                "airc.dev/invite-account=alice",
                ":test.airc 341 Other Guest #work",
            ),
            (
                "airc.dev/invite-account=alice",
                ":test.airc 341 Human Else #work",
            ),
            (
                "airc.dev/invite-account=alice",
                ":test.airc 341 Human Guest #else",
            ),
            (
                "airc.dev/invite-account=alice",
                ":test.airc 341 Human #work Guest",
            ),
            (
                "airc.dev/invite-account=Alice",
                ":test.airc 341 Human Guest #work",
            ),
            (
                "airc.dev/invite-account=",
                ":test.airc 341 Human Guest #work",
            ),
            (
                "airc.dev/invite-account=alice;airc.dev/invite-account=human",
                ":test.airc 341 Human Guest #work",
            ),
            (
                "airc.dev/invite-account=alice;batch=x",
                ":test.airc 341 Human Guest #work",
            ),
            (
                "airc.dev/invite-account=alice;airc.dev/control-id=11111111111111111111111111111111",
                ":test.airc 341 Human Guest #work",
            ),
            ("time=now", ":test.airc 341 Human Guest #work"),
        ] {
            let frame =
                Message::parse(&format!("@airc.dev/control-id={id};{tags} {response}")).unwrap();
            assert!(
                invite
                    .reply(&frame, "test.airc", "human", "human")
                    .is_none(),
                "{response} {tags}"
            );
        }
        let frame = Message::parse(&format!("@airc.dev/control-id={id};airc.dev/invite-account=alice :test.airc 341 Human Guest #Work")).unwrap();
        assert!(matches!(
            invite.reply(&frame, "test.airc", "human", "human"),
            Some(ModerationReply::Invited {
                nick: "Guest",
                account: "alice"
            })
        ));
        let kick = Moderation {
            action: Action::Kick,
            ..invite
        };
        for response in [
            ":Other!human@airc KICK #work Guest :reason",
            ":Human!alice@airc KICK #work Guest :reason",
            ":Human!human@airc KICK #else Guest :reason",
            ":Human!human@airc KICK #work Other :reason",
            ":test.airc 441 Human #work Guest :reversed",
            ":test.airc 482 Human #else :denied",
        ] {
            let frame = Message::parse(&format!("@airc.dev/control-id={id} {response}")).unwrap();
            assert!(
                kick.reply(&frame, "test.airc", "human", "human").is_none(),
                "{response}"
            );
        }
        let confirmed = Message::parse(&format!(
            "@airc.dev/control-id={id} :Human!human@airc KICK #work Guest :removed"
        ))
        .unwrap();
        assert!(matches!(
            kick.reply(&confirmed, "test.airc", "human", "human"),
            Some(ModerationReply::Kicked { nick: "Guest" })
        ));
        let refused = Message::parse(&format!(
            "@airc.dev/control-id={id} :test.airc 441 Human Guest #work :User not in channel"
        ))
        .unwrap();
        assert!(matches!(
            kick.reply(&refused, "test.airc", "human", "human"),
            Some(ModerationReply::Refused { code: "441", .. })
        ));
    }

    fn observed(offers: &mut Offers, frame: &str) -> bool {
        match offers.observe(
            &Message::parse(frame).unwrap(),
            "test.airc",
            "Alice",
            "alice",
        ) {
            OfferFrame::Ordinary => false,
            OfferFrame::Consumed => true,
            OfferFrame::Offered(offer) => {
                offers.push(offer);
                true
            }
        }
    }

    #[test]
    fn discovery_is_scoped_bounded_and_preserves_the_latest_valid_offer() {
        let mut offers = Offers::default();
        assert!(observed(
            &mut offers,
            "@airc.dev/invited-by=Human(human) :test.airc 336 Alice #before"
        ));
        assert!(offers.pop_ready(|_| true).is_none());
        assert_eq!(offers.start_list().command, "INVITE");
        for line in [
            "@airc.dev/invited-by=Human(human) :wrong.airc 336 Alice #wrong",
            "@airc.dev/invited-by=Human(human) :test.airc 336 Bob #wrong",
            "@airc.dev/invited-by=Human(human) :Fake!fake@airc INVITE Alice #wrong",
            "@+airc.dev/invited-by=Human(human) :Human!human@airc INVITE Alice #wrong",
            "@batch=history;airc.dev/invited-by=Human(human) :test.airc 336 Alice #wrong",
            "@airc.dev/invited-by=Human(human);airc.dev/invited-by=Human(human) :test.airc 336 Alice #wrong",
            ":test.airc 337 Bob :unrelated list",
        ] {
            assert!(observed(&mut offers, line));
            assert!(offers.listing());
            assert!(offers.pop_ready(|_| true).is_none(), "{line}");
        }
        assert!(observed(
            &mut offers,
            "@airc.dev/invited-by=Human(human) :test.airc 336 Alice #Work"
        ));
        assert!(observed(
            &mut offers,
            "@airc.dev/invited-by=Other(other) :Other!other@airc INVITE Alice #work"
        ));
        assert!(observed(&mut offers, ":test.airc 337 Alice :end"));
        assert!(!offers.listing());
        assert!(observed(
            &mut offers,
            "@airc.dev/invited-by=Human(human) :test.airc 336 Alice #Work"
        ));
        let offer = offers.pop_ready(|_| true).unwrap();
        assert_eq!(
            (offer.channel.as_str(), offer.inviter.as_str()),
            ("#Work", "Other(other)")
        );
        assert!(offers.pop_ready(|_| true).is_none());
        for n in 0..=MAX_OFFERS {
            assert!(observed(
                &mut offers,
                &format!(
                    "@airc.dev/invited-by=space-operator :test.airc INVITE Alice #channel-{n}"
                )
            ));
        }
        assert_eq!(offers.capacity_notice(|_| true).unwrap(), "#channel-128");
        assert!(offers.capacity_notice(|_| true).is_none());
        assert!(offers.may_contain("#not-recorded"));
        assert_eq!(offers.pending.len(), MAX_OFFERS);
        assert_eq!(
            joined_notice("#channel-0", "space-operator"),
            "joined #channel-0 (invited by the space operator)"
        );
    }

    #[test]
    fn live_departures_cancel_older_offers_and_the_part_id_is_private() {
        let mut offers = Offers::default();
        let direct = "@airc.dev/invited-by=Human(human) :Human!human@airc INVITE Alice #work";
        assert!(observed(&mut offers, direct));
        assert!(!observed(
            &mut offers,
            ":Human!human@airc KICK #work Alice :removed"
        ));
        assert!(!offers.contains("#work"));
        assert!(observed(&mut offers, direct));
        assert!(offers.contains("#work"));
        assert!(!observed(&mut offers, ":Alice!alice@airc PART #WORK"));
        assert!(!offers.contains("#work"));
        const ID: &str = "0123456789abcdef0123456789abcdef";
        for line in [
            ":test.airc 442 Alice #work :unlabelled",
            "@airc.dev/control-id=11111111111111111111111111111111 :test.airc 442 Alice #work :other",
            "@airc.dev/control-id=0123456789abcdef0123456789abcdef :wrong.airc 442 Alice #work :other",
            "@airc.dev/control-id=0123456789abcdef0123456789abcdef :test.airc 442 Bob #work :other",
            "@airc.dev/control-id=0123456789abcdef0123456789abcdef :test.airc 442 Alice #else :other",
        ] {
            let frame = Message::parse(line).unwrap();
            assert!(!absent_part(&frame, ID, "#work", "test.airc", "Alice"));
        }
        let line = "@airc.dev/control-id=0123456789abcdef0123456789abcdef :test.airc 442 Alice #WORK :absent";
        assert!(absent_part(
            &Message::parse(line).unwrap(),
            ID,
            "#work",
            "test.airc",
            "Alice"
        ));
    }
}
