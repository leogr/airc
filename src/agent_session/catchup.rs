use super::{delivery::RECORD_ROOM, reference};
use crate::{
    protocol::{CATCH_UP, Message, fold, valid_channel},
    store::timestamp,
};
use anyhow::{Result, bail, ensure};
use std::collections::{BTreeMap, HashSet};

#[derive(Default)]
pub(super) struct Fetched {
    pub messages: Vec<FetchedMessage>,
    pub incomplete: bool,
    pub initial: bool,
}

pub(super) struct FetchedMessage {
    pub id: String,
    pub before: bool,
    pub addressed: bool,
    pub parent: Option<String>,
}

impl Fetched {
    fn mentions(self, own: &HashSet<String>) -> impl Iterator<Item = FetchedMessage> {
        self.messages.into_iter().rev().filter(|message| {
            message.addressed || message.parent.as_ref().is_some_and(|id| own.contains(id))
        })
    }
}

#[derive(Default)]
struct Channel {
    messages: u64,
    mentions: u64,
    incomplete: bool,
    ids: Vec<String>,
}

#[derive(Default)]
pub(super) struct Response {
    batch: Option<String>,
    since: Option<String>,
    channels: Vec<(String, Channel)>,
    seen: HashSet<String>,
    unavailable: bool,
}

impl Response {
    pub fn unavailable() -> Self {
        Self {
            unavailable: true,
            ..Self::default()
        }
    }

    /// Consume only this request's response. Other frames remain live traffic.
    pub fn ingest(&mut self, message: &Message, server: &str) -> Result<Option<bool>> {
        if message.prefix.as_deref() != Some(server) {
            return Ok(None);
        }
        let params = message.params.as_slice();
        match (message.command.as_str(), params) {
            ("FAIL", [command, ..]) if command == "CATCHUP" => {
                ensure!(self.batch.is_none(), "catch-up failed inside a batch");
                self.unavailable = true;
                Ok(Some(true))
            }
            ("BATCH", [start, kind, since]) if kind == CATCH_UP => {
                let id = start
                    .strip_prefix('+')
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("invalid catch-up batch start"))?;
                ensure!(self.batch.is_none(), "duplicate catch-up batch");
                self.batch = Some(id.to_owned());
                if since != "*" {
                    self.since = Some(wire_time(since)?);
                }
                Ok(Some(false))
            }
            ("BATCH", [end])
                if end.strip_prefix('-') == self.batch.as_deref() && self.batch.is_some() =>
            {
                Ok(Some(true))
            }
            ("CATCHUP", _) => {
                ensure!(
                    self.batch.is_some()
                        && self.since.is_some()
                        && message.tags.get("batch") == self.batch.as_ref(),
                    "uncorrelated catch-up row"
                );
                match params {
                    [kind, name, messages, mentions, status] if kind == "CHANNEL" => {
                        let messages = messages.parse::<u64>()?;
                        let mentions = mentions.parse::<u64>()?;
                        ensure!(
                            valid_channel(name)
                                && self.channels.len() < 128
                                && self.seen.insert(fold(name))
                                && mentions <= messages,
                            "invalid catch-up channel counts or duplicate channel"
                        );
                        let incomplete = match status.as_str() {
                            "complete" => false,
                            "incomplete" => true,
                            _ => bail!("invalid catch-up completeness marker"),
                        };
                        self.channels.push((
                            name.clone(),
                            Channel {
                                messages,
                                mentions,
                                incomplete,
                                ids: Vec::new(),
                            },
                        ));
                    }
                    [kind, name, id] if kind == "MENTION" => {
                        let (channel, row) = self
                            .channels
                            .last_mut()
                            .ok_or_else(|| anyhow::anyhow!("catch-up mention has no channel"))?;
                        ensure!(
                            fold(channel) == fold(name)
                                && row.ids.len() < 500
                                && (row.ids.len() as u64) < row.mentions
                                && reference::exact(id).is_some(),
                            "invalid catch-up mention"
                        );
                        row.ids.push(id.clone());
                    }
                    _ => bail!("invalid catch-up row"),
                }
                Ok(Some(false))
            }
            _ => Ok(None),
        }
    }

    pub fn render(
        self,
        fetched: BTreeMap<String, Fetched>,
        own: &HashSet<String>,
        session: &str,
        report: u64,
    ) -> Option<(String, String)> {
        let introduction = if let Some(since) = &self.since {
            format!("CATCHUP [{report}] since {since}. DMs excluded.")
        } else if self.unavailable {
            format!(
                "CATCHUP [{report}] server report unavailable. Fetched history only. DMs excluded."
            )
        } else {
            format!("CATCHUP [{report}] no server record. DMs excluded.")
        };
        let mut lines = Vec::new();
        if self.since.is_some() {
            for (name, row) in self.channels {
                if row.messages == 0 && !row.incomplete {
                    continue;
                }
                channel_lines(&mut lines, &name, &row, "");
            }
            for (name, row) in fetched {
                let incomplete = row.incomplete;
                let older: Vec<_> = row
                    .mentions(own)
                    .filter(|message| message.before)
                    .filter_map(|message| reference::exact(&message.id))
                    .collect();
                if !older.is_empty() {
                    lines.push(format!(
                        "{name}: mentions from before the record {}.",
                        older.len()
                    ));
                    lines.extend(older);
                }
                if incomplete {
                    lines.push(format!("{name}: fetched history incomplete."));
                }
            }
        } else {
            for (name, row) in fetched {
                if row.messages.is_empty() && !row.incomplete {
                    continue;
                }
                let context = if row.initial { " (latest page)" } else { "" };
                let messages = row.messages.len() as u64;
                let incomplete = row.incomplete;
                let ids: Vec<_> = row.mentions(own).map(|message| message.id).collect();
                let counts = Channel {
                    messages,
                    mentions: ids.len() as u64,
                    incomplete,
                    ids,
                };
                channel_lines(&mut lines, &name, &counts, context);
            }
        }
        if lines.is_empty() && !self.unavailable {
            return None;
        }
        let actions =
            format!("Use airc show {session} REF --channel '#channel' or airc read {session}.");
        let full = format!("{introduction}\n{}\n{actions}\n", lines.join("\n"));
        let more = format!("\n| Full list: airc catch-up {session} {report}");
        let mut notice = format!("! {introduction}");
        let actions = if notice.len() + more.len() + 3 + actions.len() < RECORD_ROOM {
            actions.as_str()
        } else {
            "Use airc show with --channel '#channel', or airc read."
        };
        for (index, line) in lines.iter().enumerate() {
            let trailer = if index + 1 == lines.len() {
                0
            } else {
                more.len()
            };
            if notice.len() + 3 + line.len() + 3 + actions.len() + trailer >= RECORD_ROOM {
                notice.push_str(&more);
                break;
            }
            notice.push_str("\n| ");
            notice.push_str(line);
        }
        notice.push_str("\n| ");
        notice.push_str(actions);
        Some((notice, full))
    }
}

fn channel_lines(lines: &mut Vec<String>, name: &str, row: &Channel, context: &str) {
    let count_suffix = if row.incomplete { " or more" } else { "" };
    let refs = if row.ids.len() as u64 != row.mentions {
        ", reference list limited"
    } else {
        ""
    };
    lines.push(format!(
        "{name}{context}: messages {}{count_suffix}, mentions {}{refs}.",
        row.messages, row.mentions
    ));
    lines.extend(row.ids.iter().filter_map(|id| reference::exact(id)));
}

pub(super) fn wire_time(raw: &str) -> Result<String> {
    timestamp(&format!("timestamp={raw}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_notice_keeps_whole_references_and_saved_report_keeps_every_reference() {
        let messages = (0..100)
            .map(|id| FetchedMessage {
                id: uuid::Uuid::from_u128(id).to_string(),
                before: false,
                addressed: true,
                parent: None,
            })
            .collect::<Vec<_>>();
        let last = reference::exact(&messages[0].id).unwrap();
        let fetched = BTreeMap::from([(
            "#work".into(),
            Fetched {
                messages,
                initial: true,
                incomplete: false,
            },
        )]);
        let (notice, full) = Response::default()
            .render(
                fetched,
                &HashSet::new(),
                "abcdefghijklmnopqrstuvwxyz123456",
                u64::MAX,
            )
            .unwrap();
        assert!(notice.len() < RECORD_ROOM, "{notice}");
        assert!(notice.contains("Full list: airc catch-up"), "{notice}");
        assert!(!notice.contains(&last));
        assert!(full.contains(&last));
        assert_eq!(
            full.lines()
                .filter(|line| reference::shareable(line))
                .count(),
            100
        );
    }
}
