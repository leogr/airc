use super::{Client, State};
use crate::{
    attention::{Classification, Identity, classify},
    protocol::{CATCH_UP, Message},
    store::Departure,
};
use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(10);

impl State {
    pub(super) fn record_last_departure(&mut self, client: &Client, silent: bool) {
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
        self.finalize_departures([account], time, seq);
    }

    pub(super) fn finalize_departures<'a>(
        &mut self,
        accounts: impl IntoIterator<Item = &'a str> + Clone,
        time: DateTime<Utc>,
        seq: i64,
    ) {
        let departure = Departure {
            time: time.to_rfc3339_opts(SecondsFormat::Millis, true),
            seq,
        };
        let rows = accounts
            .clone()
            .into_iter()
            .map(|account| (account, &departure));
        match self.store.finalize_departures(rows) {
            Ok(()) => {
                if let Some(cache) = &mut self.provisional_departures {
                    for account in accounts {
                        cache.remove(account);
                    }
                }
            }
            Err(error) => {
                self.provisional_departures = None;
                eprintln!("could not record AIRC departure: {error}");
            }
        }
    }

    pub(super) fn checkpoint(&mut self, now: Instant) {
        if self
            .last_checkpoint_attempt
            .is_some_and(|last| now.duration_since(last) < CHECKPOINT_INTERVAL)
        {
            return;
        }
        self.last_checkpoint_attempt = Some(now);
        if let Err(error) = self.checkpoint_departures() {
            self.provisional_departures = None;
            eprintln!("could not checkpoint AIRC departures: {error}");
        }
    }

    fn checkpoint_departures(&mut self) -> Result<()> {
        if self.provisional_departures.is_none() {
            self.provisional_departures = Some(self.store.checkpoints()?);
        }
        let cache = self
            .provisional_departures
            .as_mut()
            .expect("checkpoint cache");
        let mut active = BTreeMap::new();
        // Clients are ordered by connection ID. Keep the first on a tie.
        for client in self.clients.values() {
            if let (Some(account), Some(sample)) =
                (client.account.as_deref(), client.checkpoint_departure)
            {
                let selected = active.entry(account).or_insert(sample);
                if sample.1 < selected.1 {
                    *selected = sample;
                }
            }
        }
        let mut changed = BTreeMap::new();
        for (&account, &(time, seq)) in &active {
            if cache.get(account).is_none_or(|row| row.seq != seq) {
                changed.insert(
                    account.to_owned(),
                    Departure {
                        time: time.to_rfc3339_opts(SecondsFormat::Millis, true),
                        seq,
                    },
                );
            }
        }
        let offline: Vec<_> = cache
            .iter()
            .filter(|(account, _)| !active.contains_key(account.as_str()))
            .map(|(account, sample)| (account.as_str(), sample))
            .collect();
        if !changed.is_empty() || !offline.is_empty() {
            self.store.checkpoint_departures(&changed, &offline)?;
            cache.retain(|account, _| active.contains_key(account.as_str()));
            cache.extend(changed);
        }
        Ok(())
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
