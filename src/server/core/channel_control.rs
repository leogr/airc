use super::{State, control_failure, fold, valid_channel, valid_nick};
use crate::{
    config::InitialChannelMode,
    server::{AccessAction, MAX_CONTROL_REPLY},
    store::{ChannelAccessChange, ChannelAccessRefusal, FatalAccessState},
    upload::canonical_uuid,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const CONTROL_INVITER: &str = "space-operator";

impl State {
    fn channel_proof(&self, channel: &str, id: Option<&str>) -> Value {
        json!({
            "channel": channel,
            "id": id,
            "applied_generation": self.config.membership_generation,
            "config_sha256": self.digest,
            "incarnation": self.incarnation,
        })
    }

    fn access_mode(&self, key: &str) -> InitialChannelMode {
        if self.access[key].invite_only {
            InitialChannelMode::Closed
        } else {
            InitialChannelMode::Open
        }
    }

    fn joined_accounts(&self, key: &str) -> BTreeMap<&str, usize> {
        let mut joined = BTreeMap::new();
        for session in self.channels[key].members.keys() {
            if let Some(account) = self.clients[session].account.as_deref() {
                *joined.entry(account).or_default() += 1;
            }
        }
        joined
    }

    pub(super) fn channel_status(&mut self, channel: &str) -> Value {
        if !valid_channel(channel) || channel != fold(channel) {
            return control_failure("INVALID_REQUEST", "expected a canonical channel name");
        }
        let current = match self.store.channel_status(channel) {
            Ok(current) => current,
            Err(error) => return control_failure("STORAGE_ERROR", &error.to_string()),
        };
        if let Some(access) = self.access.get(channel) {
            let identity =
                FatalAccessState::check_identity(channel, &access.incarnation, current.as_ref());
            if self.stop_on_fatal_state(&identity) {
                return control_failure(
                    "STORAGE_ERROR",
                    "Could not verify the live channel identity.",
                );
            }
        }
        let (id, state) = current
            .filter(|(_, state)| state != "active" || self.channels.contains_key(channel))
            .map_or((None, "absent".into()), |(id, state)| (Some(id), state));
        let mut result = self.channel_proof(channel, id.as_deref());
        result["state"] = json!(state);
        result["mode"] = Value::Null;
        result["grants"] = json!([]);
        result["joined"] = json!([]);
        if state != "active" {
            return json!({"ok": true, "result": result});
        }
        result["mode"] = json!(self.access_mode(channel));
        result["joined"] = json!(
            self.joined_accounts(channel).into_iter()
                .map(|(account, joined_sessions)| json!({"account": account, "joined_sessions": joined_sessions}))
                .collect::<Vec<_>>()
        );
        let mut reply = json!({"ok": true, "result": result});
        // Count the exact JSON encoding, including array commas and the newline.
        // The SQLite visitor stops before adding an entry that would exceed it.
        let mut bytes = serde_json::to_vec(&reply)
            .expect("serializable status")
            .len()
            + 1;
        let grants = reply["result"]["grants"].as_array_mut().unwrap();
        let complete = if bytes <= MAX_CONTROL_REPLY {
            self.store
                .visit_channel_grants(channel, |account, pending| {
                    let row = json!({"account": account, "pending": pending});
                    bytes += serde_json::to_vec(&row)?.len() + usize::from(!grants.is_empty());
                    if bytes > MAX_CONTROL_REPLY {
                        return Ok(false);
                    }
                    grants.push(row);
                    Ok(true)
                })
        } else {
            Ok(false)
        };
        match complete {
            Ok(true) => reply,
            Ok(false) => control_failure(
                "REPLY_TOO_LARGE",
                &format!(
                    "Channel status exceeds the control reply limit. Ask a joined operator to list grants with MODE {channel} +I."
                ),
            ),
            Err(error) => control_failure("STORAGE_ERROR", &error.to_string()),
        }
    }

    pub(super) fn control_channel_access(
        &mut self,
        key: &str,
        id: &str,
        action: AccessAction,
        account: Option<&str>,
    ) -> Value {
        if !valid_channel(key) || key != fold(key) || !canonical_uuid(id) {
            return control_failure(
                "INVALID_REQUEST",
                "Expected a canonical channel name and UUID.",
            );
        }
        let needs_account = matches!(action, AccessAction::Invite | AccessAction::Remove);
        if needs_account != account.is_some()
            || account.is_some_and(|value| !valid_nick(value) || value != fold(value))
        {
            return control_failure(
                "INVALID_REQUEST",
                "Invite and remove require a canonical account. Mode actions omit account.",
            );
        }
        let Some(access) = self.access.get(key) else {
            return control_failure("CHANNEL_UNAVAILABLE", "The channel is not active.");
        };
        if access.incarnation != id {
            return control_failure(
                "CHANNEL_REPLACED",
                "The channel identity changed. Refresh channel status.",
            );
        }
        let identity = self
            .store
            .channel_status(key)
            .and_then(|current| FatalAccessState::check_identity(key, id, current.as_ref()));
        if identity.is_err() {
            self.stop_on_fatal_state(&identity);
            return control_failure(
                "STORAGE_ERROR",
                "Could not verify the live channel identity.",
            );
        }
        if account.is_some_and(|value| !self.credentials.contains_key(value)) {
            return control_failure(
                "INVALID_ACCOUNT",
                "The account is no longer configured in this room.",
            );
        }
        let mut result = self.channel_proof(key, Some(id));
        let server = self.config.server_name.clone();
        let effects = match action {
            AccessAction::Invite => self.control_invite(key, account.unwrap(), &server),
            AccessAction::Remove => {
                if !self.access[key].invite_only {
                    return control_failure(
                        "CHANNEL_OPEN",
                        "This channel is open to the room. Review Close and keep joined accounts in Manage before removing access.",
                    );
                }
                self.control_remove(key, account.unwrap(), &server)
            }
            AccessAction::CloseKeepJoined => self.control_close(key, &server),
            AccessAction::Open => self.control_open(key, &server),
        };
        match effects {
            Ok(effects) => {
                let fields = result.as_object_mut().unwrap();
                fields.extend(effects);
                fields.insert("action".into(), json!(action));
                fields.insert("mode".into(), json!(self.access_mode(key)));
                json!({"ok": true, "result": result})
            }
            Err(error) => match error.downcast_ref::<ChannelAccessRefusal>() {
                Some(ChannelAccessRefusal::ManagedFounder) => {
                    control_failure("PROTECTED_FOUNDER", &error.to_string())
                }
                Some(_) => control_failure("NO_ELIGIBLE_OPERATOR", &error.to_string()),
                None => control_failure("STORAGE_ERROR", "Could not save channel access."),
            },
        }
    }

    fn control_invite(
        &mut self,
        key: &str,
        account: &str,
        server: &str,
    ) -> anyhow::Result<serde_json::Map<String, Value>> {
        let joined = self.joined_accounts(key).get(account).copied().unwrap_or(0);
        let registered = self
            .clients
            .values()
            .filter(|client| client.registered && client.account.as_deref() == Some(account))
            .count();
        let invite = registered == 0 || joined < registered;
        // A joined sibling may predate an offer to a session that disconnected.
        // Confirming access preserves that offer and reports the persisted bit.
        let pending = invite || self.store.has_pending_invite(key, account)?;
        let was_granted = self.access[key].grants.contains(account);
        self.change_channel_access(
            key,
            ChannelAccessChange::Grant {
                account,
                setter: server,
                invited_by: invite.then_some(CONTROL_INVITER),
                refresh_offer: invite,
            },
        )?;
        if !was_granted {
            self.broadcast_access_mode(key, "+I", Some(&format!("*!{account}@airc")), server);
        }
        if invite {
            self.notify_granted_sessions(key, account, server, CONTROL_INVITER);
        }
        Ok(self.account_effects(key, account, pending, joined, 0))
    }

    fn control_remove(
        &mut self,
        key: &str,
        account: &str,
        server: &str,
    ) -> anyhow::Result<serde_json::Map<String, Value>> {
        let joined = self.joined_accounts(key).get(account).copied().unwrap_or(0);
        let changed = self.change_channel_access(key, ChannelAccessChange::Revoke(account))?;
        if changed {
            self.broadcast_access_mode(key, "-I", Some(&format!("*!{account}@airc")), server);
        }
        Ok(self.account_effects(key, account, false, 0, joined))
    }

    fn account_effects(
        &self,
        key: &str,
        account: &str,
        pending: bool,
        joined: usize,
        kicked: usize,
    ) -> serde_json::Map<String, Value> {
        serde_json::Map::from_iter([
            ("account".into(), json!(account)),
            (
                "granted".into(),
                json!(self.access[key].grants.contains(account)),
            ),
            ("readable".into(), json!(self.may_read(account, key))),
            ("pending".into(), json!(pending)),
            ("joined_sessions".into(), json!(joined)),
            ("kicked_sessions".into(), json!(kicked)),
        ])
    }

    fn control_close(
        &mut self,
        key: &str,
        server: &str,
    ) -> anyhow::Result<serde_json::Map<String, Value>> {
        let already_closed = self.access[key].invite_only;
        let retained = self
            .joined_accounts(key)
            .into_keys()
            .filter(|account| !self.access[key].grants.contains(*account))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let accounts = retained.iter().map(String::as_str).collect::<Vec<_>>();
        self.change_channel_access(
            key,
            ChannelAccessChange::CloseKeeping {
                accounts: &accounts,
                setter: server,
            },
        )?;
        if !already_closed {
            self.broadcast_access_mode(key, "+i", None, server);
        }
        Ok(serde_json::Map::from_iter([(
            "newly_retained".into(),
            json!(retained),
        )]))
    }

    fn control_open(
        &mut self,
        key: &str,
        server: &str,
    ) -> anyhow::Result<serde_json::Map<String, Value>> {
        if self.change_channel_access(key, ChannelAccessChange::InviteOnly(false))? {
            self.broadcast_access_mode(key, "-i", None, server);
        }
        Ok(serde_json::Map::new())
    }
}
