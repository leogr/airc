use super::{Client, State};
use crate::{
    agent_session::attention::{Classification, Identity, classify},
    protocol::{CATCH_UP, Message},
};
use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};

impl State {
    pub(super) fn record_last_departure(&self, client: &Client, silent: bool) {
        if !client.registered {
            return;
        }
        let Some(account) = client.account.as_deref() else {
            return;
        };
        if self
            .clients
            .values()
            .any(|c| c.registered && c.account.as_deref() == Some(account))
        {
            return;
        }
        let (time, seq) = if silent {
            client.active_departure
        } else {
            (Utc::now(), self.store.latest_message_seq)
        };
        self.record_departure(account, time, seq);
    }

    pub(super) fn record_departure(&self, account: &str, time: DateTime<Utc>, seq: i64) {
        let time = time.to_rfc3339_opts(SecondsFormat::Millis, true);
        if let Err(error) = self.store.record_departure(account, &time, seq) {
            eprintln!("could not record AIRC departure: {error}");
        }
    }

    pub(super) fn catchup(&mut self, id: u64, params: &[String]) {
        let client = &self.clients[&id];
        let failure = if !(client.caps.contains(CATCH_UP) && client.caps.contains("batch")) {
            Some(("INVALID_STATE", "Negotiate catch-up and batch first"))
        } else if !params.is_empty() {
            Some(("INVALID_PARAMS", "CATCHUP takes no arguments"))
        } else {
            match self.catchup_frames(id) {
                Ok(frames) => {
                    self.send_frames(id, frames);
                    None
                }
                Err(error) => {
                    eprintln!("could not read AIRC catch-up: {error}");
                    Some(("UNAVAILABLE", "Catch-up could not be completed"))
                }
            }
        };
        if let Some((code, reason)) = failure {
            self.reply(id, "FAIL", &["CATCHUP", code, reason]);
        }
    }

    fn catchup_frames(&mut self, id: u64) -> Result<Vec<Message>> {
        let client = &self.clients[&id];
        let account = client.account.as_deref().expect("registered account");
        let identity = Identity {
            nick: &client.nick,
            account,
        };
        let departure = self.store.departure(account)?;
        self.batch += 1;
        let batch = format!("h{}", self.batch);
        let frame = |command, params: Vec<String>| {
            let mut message = Message::new(command, params);
            message.prefix = Some(self.config.server_name.clone());
            if command == "CATCHUP" {
                message.tags.insert("batch".into(), batch.clone());
            }
            message
        };
        let open = frame(
            "BATCH",
            vec![
                format!("+{batch}"),
                CATCH_UP.into(),
                departure.as_ref().map_or("*", |d| d.time.as_str()).into(),
            ],
        );
        let close = frame("BATCH", vec![format!("-{batch}")]);
        let mut bytes = open.encode()?.len() + close.encode()?.len();
        let mut channels = Vec::new();
        if let Some(departure) = departure {
            let visibility = self.history_visibility(id);
            for (key, channel) in &self.channels {
                if !channel.members.contains_key(&id)
                    || !self.config.may_read(account, &channel.name)
                {
                    continue;
                }
                let result = self.store.channel_catchup(
                    key,
                    account,
                    &departure,
                    visibility,
                    self.config.limits.history_page,
                    |message, reply| {
                        matches!(
                            classify(message, identity, reply),
                            Classification::Message {
                                addressed: true,
                                ..
                            }
                        )
                    },
                )?;
                let header = frame(
                    "CATCHUP",
                    vec![
                        "CHANNEL".into(),
                        channel.name.clone(),
                        result.messages.to_string(),
                        result.mentions.to_string(),
                        if result.incomplete {
                            "incomplete"
                        } else {
                            "complete"
                        }
                        .into(),
                    ],
                );
                bytes += header.encode()?.len();
                channels.push((header, channel.name.as_str(), result.ids));
            }
        }
        let mut frames = vec![open];
        for (header, channel, mentions) in channels {
            frames.push(header);
            for msgid in mentions {
                let mention = frame("CATCHUP", vec!["MENTION".into(), channel.into(), msgid]);
                let size = mention.encode()?.len();
                if bytes + size > self.config.limits.history_page_bytes {
                    break;
                }
                bytes += size;
                frames.push(mention);
            }
        }
        frames.push(close);
        Ok(frames)
    }
}
