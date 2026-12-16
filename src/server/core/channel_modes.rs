use super::{Message, State, fold, valid_nick};
use crate::{
    config::MAX_OUTBOUND_BYTES,
    store::{ChannelAccessChange, ChannelAccessRefusal},
};
use anyhow::{Context, Result};

fn invite_mask_account(mask: &str) -> Option<String> {
    let mask = fold(mask);
    let account = mask.strip_prefix("*!")?.strip_suffix("@airc")?;
    valid_nick(account).then(|| account.into())
}

impl State {
    pub(super) fn set_invite_only(
        &mut self,
        id: u64,
        key: &str,
        name: &str,
        enabled: bool,
    ) -> Result<()> {
        if enabled
            && !self.access[key]
                .grants
                .contains(self.clients[&id].account.as_deref().unwrap())
        {
            self.numeric(
                id,
                "696",
                &[name, "i", "*", "Grant your own account +I first."],
            );
            return Ok(());
        }
        self.apply_access_mode(
            id,
            key,
            name,
            None,
            ChannelAccessChange::InviteOnly(enabled),
        )
        .map(|_| ())
    }

    pub(super) fn set_invite_exception(
        &mut self,
        id: u64,
        key: &str,
        name: &str,
        adding: bool,
        mask: &str,
    ) -> Result<()> {
        let Some(account) = invite_mask_account(mask) else {
            self.numeric(
                id,
                "696",
                &[name, "I", "*", "Use an exact *!account@airc invite mask"],
            );
            return Ok(());
        };
        let mask = format!("*!{account}@airc");
        if !self.credentials.contains_key(&account) {
            self.numeric(id, "696", &[name, "I", &mask, "No such configured account"]);
            return Ok(());
        }
        if !adding {
            return self
                .apply_access_mode(
                    id,
                    key,
                    name,
                    Some(&mask),
                    ChannelAccessChange::Revoke(&account),
                )
                .map(|_| ());
        }
        let mut sessions = self
            .clients
            .iter()
            .filter(|(_, client)| {
                client.registered && client.account.as_deref() == Some(account.as_str())
            })
            .peekable();
        let pending = sessions.peek().is_none()
            || sessions.any(|(session, _)| !self.channels[key].members.contains_key(session));
        let inviter = pending.then(|| self.inviter_snapshot(id));
        let setter = self.prefix(id);
        let changed = self.apply_access_mode(
            id,
            key,
            name,
            Some(&mask),
            ChannelAccessChange::Grant {
                account: &account,
                setter: &setter,
                invited_by: inviter.as_deref(),
                refresh_offer: false,
            },
        )?;
        if changed && let Some(inviter) = inviter.as_deref() {
            self.notify_granted_sessions(key, &account, &setter, inviter);
        }
        Ok(())
    }

    fn apply_access_mode(
        &mut self,
        id: u64,
        key: &str,
        name: &str,
        mask: Option<&str>,
        change: ChannelAccessChange<'_>,
    ) -> Result<bool> {
        let mode = match change {
            ChannelAccessChange::InviteOnly(true) | ChannelAccessChange::CloseKeeping { .. } => {
                "+i"
            }
            ChannelAccessChange::InviteOnly(false) => "-i",
            ChannelAccessChange::Grant { .. } => "+I",
            ChannelAccessChange::Revoke(_) => "-I",
        };
        match self.change_channel_access(key, change) {
            Ok(false) => return Ok(false),
            Err(error) => {
                if let Some(refusal) = error.downcast_ref::<ChannelAccessRefusal>() {
                    self.numeric(
                        id,
                        "696",
                        &[name, &mode[1..], mask.unwrap_or("*"), &refusal.to_string()],
                    );
                    return Ok(false);
                }
                return Err(error);
            }
            Ok(true) => {}
        }
        self.broadcast_access_mode(key, mode, mask, &self.prefix(id));
        Ok(true)
    }

    pub(super) fn broadcast_access_mode(
        &mut self,
        key: &str,
        mode: &str,
        mask: Option<&str>,
        prefix: &str,
    ) {
        let mut message = Message::new(
            "MODE",
            [self.channels[key].name.as_str(), mode]
                .into_iter()
                .chain(mask),
        );
        message.prefix = Some(prefix.to_owned());
        let recipients = self.channels[key]
            .members
            .iter()
            .filter_map(|(&session, role)| (mask.is_none() || role.op).then_some(session))
            .collect::<Vec<_>>();
        self.broadcast(recipients, message);
    }

    pub(super) fn change_channel_access(
        &mut self,
        key: &str,
        change: ChannelAccessChange<'_>,
    ) -> Result<bool> {
        let channel = self
            .config
            .channels
            .iter()
            .find(|channel| fold(&channel.name) == key)
            .context("no active channel")?;
        let result = self.store.change_channel_access(
            key,
            &self.access[key].incarnation,
            channel,
            self.config.control_unix.is_some(),
            change,
        );
        self.stop_on_fatal_state(&result);
        let Some(updated) = result? else {
            return Ok(false);
        };
        self.access.insert(key.to_owned(), updated);
        if matches!(
            change,
            ChannelAccessChange::InviteOnly(true)
                | ChannelAccessChange::CloseKeeping { .. }
                | ChannelAccessChange::Revoke(_)
        ) {
            let affected = |state: &Self, account: Option<&str>| match change {
                ChannelAccessChange::Revoke(revoked) => account == Some(revoked),
                _ => account.is_some_and(|account| !state.may_read(account, key)),
            };
            let sessions = self.channels[key]
                .members
                .keys()
                .copied()
                .filter(|id| affected(self, self.clients[id].account.as_deref()))
                .collect::<Vec<_>>();
            for id in sessions {
                self.evict_channel_member(key, id);
            }
            self.abort_access_batches(|state, client, target| {
                target == key && affected(state, client.account.as_deref())
            });
        }
        Ok(true)
    }

    pub(super) fn invite_exception_list(&mut self, id: u64, key: &str, name: &str) -> Result<()> {
        let client = &self.clients[&id];
        let nick = client.nick.as_str();
        let frame = |code: &str, text: &str| {
            let mut message = Message::new(code, [nick, name, text]);
            message.prefix = Some(self.config.server_name.clone());
            message.encode()
        };
        let end = frame("347", "End of channel invite exception list")?;
        let budget = self.config.limits.outbound_bytes;
        let mut size = end.len();
        let mut lines = String::new();
        for account in &self.access[key].grants {
            let line = frame("346", &format!("*!{account}@airc"))?;
            let next = size
                .checked_add(line.len())
                .filter(|bytes| *bytes <= MAX_OUTBOUND_BYTES);
            let Some(next) = next else {
                self.fail(
                    id,
                    "MODE",
                    "LIST_TOO_LARGE",
                    name,
                    "Ask the server operator to list the grants from a private database backup.",
                );
                return Ok(());
            };
            size = next;
            if size <= budget {
                lines.push_str(&line);
            }
        }
        if size > budget {
            self.fail(id, "MODE", "LIST_TOO_LARGE", name,
                &format!("Ask the server operator to raise limits.outbound_bytes to at least {size} and restart aircd."));
        } else {
            lines.push_str(&end);
            self.queue_lines(id, lines);
        }
        Ok(())
    }
}
