//! AIRC's shared channel pins extension.
pub const CAP: &str = "airc.dev/channel-pins";
pub const READ_CAP: &str = "airc.dev/channel-pin-reads";
pub const LIST: &str = "airc.dev/pins-list";
pub const STATE: &str = "airc.dev/pins-state";
pub const HISTORY_TAG: &str = "airc.dev/pin";
pub const CLIENT_REQUEST: &str = "+airc.dev/pins-request";
pub const SERVER_REQUEST: &str = "airc.dev/pins-request";

/// IRC allows 15 parameters. STATE spends two on the operation and channel.
pub const MAX_STATE_IDS: usize = 13;
pub const MAX_PAGE: usize = 500;

pub fn valid_request(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit())
}

pub fn valid_msgid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with(':')
        && !s.contains(|c: char| c.is_whitespace() || c.is_control())
}

pub fn enabled(caps: &std::collections::BTreeSet<String>) -> bool {
    [CAP, "batch", "message-tags"]
        .into_iter()
        .all(|cap| caps.contains(cap))
}

pub fn read_enabled(caps: &std::collections::BTreeSet<String>) -> bool {
    enabled(caps) && caps.contains(READ_CAP)
}

/// Pin batches from one JSONL stream. AIRC writes each batch as one group.
pub(crate) struct Events {
    server: String,
    batch: Option<(String, String, bool)>,
}

impl Events {
    pub(crate) fn new(server: String) -> Self {
        Self {
            server,
            batch: None,
        }
    }

    pub(crate) fn observe(
        &mut self,
        message: &crate::protocol::Message,
    ) -> Option<serde_json::Value> {
        use serde_json::json;
        if message.prefix.as_deref() != Some(&self.server) {
            return None;
        }
        let p = message
            .params
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let request = message
            .tags
            .get(SERVER_REQUEST)
            .filter(|s| valid_request(s));
        let mut event = match (message.command.as_str(), p.as_slice()) {
            ("BATCH", [id, LIST, channel, rev, next]) => {
                let batch = id.strip_prefix('+')?.to_owned();
                let revision = rev.parse::<u64>().ok()?;
                self.batch = Some((batch.clone(), (*channel).into(), true));
                json!({"kind":"list_start","channel":channel,"revision":revision,
                    "batch":batch,"next":(*next != "*").then_some(next)})
            }
            ("BATCH", [id, STATE, channel, rev]) => {
                let batch = id.strip_prefix('+')?.to_owned();
                let revision = rev.parse::<u64>().ok()?;
                self.batch = Some((batch.clone(), (*channel).into(), false));
                json!({"kind":"state_start","channel":channel,"revision":revision,"batch":batch})
            }
            ("BATCH", [id]) => {
                let end = id.strip_prefix('-')?;
                let (batch, _, _) = self.batch.as_ref().filter(|(id, _, _)| id == end)?;
                let event = json!({"kind":"end","batch":batch});
                self.batch = None;
                event
            }
            ("PINS", ["ITEM", channel, id, sender, time, snippet]) => {
                let batch = self.row_batch(message, channel, true)?;
                json!({"kind":"item","channel":channel,"msgid":id,"sender":sender,
                    "time":time,"snippet":snippet,"batch":batch})
            }
            ("PINS", ["STATUS", channel, id, state]) => {
                let batch = self.row_batch(message, channel, false)?;
                json!({"kind":"state","channel":channel,"msgid":id,"state":state,"batch":batch})
            }
            ("PINS", ["ACK", channel, operation, id, rev]) => {
                json!({"kind":"ack","channel":channel,"operation":operation.to_ascii_lowercase(),
                    "msgid":id,"revision":rev.parse::<u64>().ok()?})
            }
            ("PINS", ["UPDATE", channel, id, state, rev]) => {
                json!({"kind":"update","channel":channel,"msgid":id,"state":state,
                    "revision":rev.parse::<u64>().ok()?})
            }
            ("PINS", ["INVALIDATE", channel, rev]) => {
                json!({"kind":"invalidate","channel":channel,"revision":rev.parse::<u64>().ok()?})
            }
            ("FAIL", ["PINS", code, operation, channel, reason]) => {
                json!({"kind":"error","channel":channel,"operation":operation.to_ascii_lowercase(),
                    "code":code,"reason":reason})
            }
            _ => return None,
        };
        event["event"] = json!("pins");
        if let Some(request) = request {
            event["request"] = json!(request);
        }
        Some(event)
    }

    fn row_batch(
        &self,
        message: &crate::protocol::Message,
        channel: &str,
        list: bool,
    ) -> Option<&str> {
        let (id, target, is_list) = self.batch.as_ref()?;
        (*is_list == list && target == channel && message.tags.get("batch")? == id)
            .then_some(id.as_str())
    }
}

pub(crate) fn history_snapshot(message: &crate::protocol::Message) -> Option<serde_json::Value> {
    if !matches!(message.command.as_str(), "PRIVMSG" | "NOTICE") {
        return None;
    }
    let (rev, value) = message.tags.get(HISTORY_TAG)?.split_once(':')?;
    let pinned = match value {
        "0" => false,
        "1" => true,
        _ => return None,
    };
    Some(serde_json::json!({"revision":rev.parse::<u64>().ok()?,"pinned":pinned}))
}
