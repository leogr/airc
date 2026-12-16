use super::{Message, State, fold, valid_channel, valid_nick};
use crate::{
    protocol::{
        CONTROL_ID_REPLY, CONTROL_ID_REQUEST, INVITE_ACCOUNT_TAG, INVITE_NOTIFY_CAP,
        INVITED_BY_TAG, invites_enabled, valid_control_id,
    },
    store::ChannelAccessChange,
};
use anyhow::Result;

pub(super) fn attach_control_id(message: &mut Message, control_id: Option<&str>) {
    if let Some(value) = control_id {
        message.tags.insert(CONTROL_ID_REPLY.into(), value.into());
    }
}

pub(super) fn relayable_client_tag(key: &str) -> bool {
    key.starts_with('+')
        && !matches!(
            &key[1..],
            CONTROL_ID_REPLY | INVITE_ACCOUNT_TAG | INVITED_BY_TAG
        )
}

impl State {
    pub(super) fn requested_invite_control_id<'a>(
        &self,
        id: u64,
        message: &'a Message,
    ) -> Option<&'a str> {
        let client = &self.clients[&id];
        (client.registered
            && invites_enabled(&client.caps)
            && matches!(message.command.as_str(), "INVITE" | "KICK" | "PART"))
        .then(|| message.tags.get(CONTROL_ID_REQUEST).map(String::as_str))
        .flatten()
    }

    pub(super) fn control_numeric(
        &mut self,
        id: u64,
        code: &str,
        params: &[&str],
        control_id: Option<&str>,
    ) {
        let mut reply = self.numeric_message(id, code, params);
        attach_control_id(&mut reply, control_id);
        self.send(id, reply);
    }

    pub(super) fn invite(
        &mut self,
        id: u64,
        params: &[String],
        control_id: Option<&str>,
    ) -> Result<()> {
        let (nick, channel) = match params {
            [] => return self.list_pending_invites(id),
            [nick, channel] => (nick.as_str(), channel.as_str()),
            _ => {
                self.control_numeric(
                    id,
                    "461",
                    &["INVITE", "Use INVITE nick channel"],
                    control_id,
                );
                return Ok(());
            }
        };
        let key = fold(channel);
        if !self.channels.contains_key(&key) {
            let channel = if valid_channel(channel) { channel } else { "*" };
            self.control_numeric(id, "403", &[channel, "No accessible channel"], control_id);
            return Ok(());
        }
        if !self.require_operator(id, channel, control_id) {
            return Ok(());
        }
        let target = self.registered_nick(nick);
        let Some(target) = target else {
            let nick = if valid_nick(nick) { nick } else { "*" };
            self.control_numeric(id, "401", &[nick, "No such nick"], control_id);
            return Ok(());
        };
        let nick = self.clients[&target].nick.clone();
        let name = self.channels[&key].name.clone();
        if self.joined(target, &key) {
            self.control_numeric(
                id,
                "443",
                &[&nick, &name, "Already on that channel"],
                control_id,
            );
            return Ok(());
        }
        let account = self.clients[&target].account.clone().unwrap();
        let prefix = self.prefix(id);
        let inviter = self.inviter_snapshot(id);
        self.change_channel_access(
            &key,
            ChannelAccessChange::Grant {
                account: &account,
                setter: &prefix,
                invited_by: Some(&inviter),
                refresh_offer: true,
            },
        )?;
        let mut reply = self.numeric_message(id, "341", &[&nick, &name]);
        attach_control_id(&mut reply, control_id);
        reply.tags.insert(INVITE_ACCOUNT_TAG.into(), account);
        self.send(id, reply);

        let mut invitation = Message::new("INVITE", [&nick, &name]);
        invitation.prefix = Some(prefix);
        let observers = self.channels[&key]
            .members
            .iter()
            .filter_map(|(&peer, role)| {
                (peer != id
                    && peer != target
                    && role.op
                    && self.clients[&peer].caps.contains(INVITE_NOTIFY_CAP))
                .then_some(peer)
            })
            .collect::<Vec<_>>();
        self.broadcast(observers, invitation.clone());
        invitation.tags.insert(INVITED_BY_TAG.into(), inviter);
        self.send(target, invitation);
        Ok(())
    }

    fn list_pending_invites(&mut self, id: u64) -> Result<()> {
        let client = &self.clients[&id];
        let account = client.account.as_deref().unwrap();
        let mut frames = Vec::new();
        for (key, inviter) in self.store.pending_invites(account)? {
            if let Some(channel) = self.channels.get(&key) {
                let mut row = self.numeric_message(id, "336", &[&channel.name]);
                if let Some(inviter) = inviter {
                    row.tags.insert(INVITED_BY_TAG.into(), inviter);
                }
                frames.push(row);
            }
        }
        frames.push(self.numeric_message(id, "337", &["End of /INVITE list"]));
        self.send_frames(id, frames);
        Ok(())
    }

    pub(super) fn registered_nick(&self, nick: &str) -> Option<u64> {
        let key = fold(nick);
        self.clients.iter().find_map(|(&id, client)| {
            (client.registered && fold(&client.nick) == key).then_some(id)
        })
    }

    pub(super) fn inviter_snapshot(&self, id: u64) -> String {
        let source = &self.clients[&id];
        format!("{}({})", source.nick, source.account.as_deref().unwrap())
    }

    pub(super) fn notify_granted_sessions(
        &mut self,
        id: u64,
        key: &str,
        account: &str,
        inviter: &str,
    ) {
        let name = self.channels[key].name.clone();
        let prefix = self.prefix(id);
        let recipients = self
            .clients
            .iter()
            .filter_map(|(&peer, client)| {
                (client.registered
                    && client.account.as_deref() == Some(account)
                    && !self.joined(peer, key))
                .then_some((peer, client.nick.clone()))
            })
            .collect::<Vec<_>>();
        for (peer, nick) in recipients {
            let mut invitation = Message::new("INVITE", [nick.as_str(), &name]);
            invitation.prefix = Some(prefix.clone());
            invitation
                .tags
                .insert(INVITED_BY_TAG.into(), inviter.into());
            self.send(peer, invitation);
        }
    }

    pub(super) fn clear_pending_invite(&mut self, id: u64, key: &str) -> Result<()> {
        let account = self.clients[&id].account.as_deref().unwrap();
        let result = self
            .store
            .clear_pending_invite(key, &self.access[key].incarnation, account);
        self.stop_on_fatal_state(&result);
        result
    }

    pub(super) fn validate_invite_control(
        &mut self,
        id: u64,
        message: &Message,
        control_id: Option<&str>,
    ) -> bool {
        if control_id.is_some_and(|value| {
            !valid_control_id(value)
                || (message.command == "PART"
                    && !matches!(message.params.as_slice(), [name] | [name, _] if !name.contains(',')))
        }) {
            self.fail(
                id,
                &message.command,
                "INVALID_PARAMS",
                "*",
                "Invalid invitation control request",
            );
            return false;
        }
        true
    }
}
