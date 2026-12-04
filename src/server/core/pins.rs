use super::State;
use crate::{
    pins,
    protocol::{Message, fold, valid_channel},
    store::PinChange,
};
use anyhow::Result;

pub(super) struct ChannelPins {
    scope: String,
    pub(super) revision: u64,
}

impl Default for ChannelPins {
    fn default() -> Self {
        Self {
            scope: uuid::Uuid::new_v4().simple().to_string(),
            revision: 0,
        }
    }
}

impl ChannelPins {
    fn cursor(&self, order: i64) -> String {
        format!("{}.{}.{}", self.scope, self.revision, order)
    }

    fn order(&self, cursor: &str) -> Option<i64> {
        let (scope, rest) = cursor.split_once('.')?;
        let (revision, order) = rest.split_once('.')?;
        let order = order.parse().ok()?;
        (scope == self.scope && revision.parse::<u64>().ok() == Some(self.revision) && order > 0)
            .then_some(order)
    }
}

struct Request<'a> {
    sub: &'a str,
    target: &'a str,
    label: Option<&'a str>,
}

impl State {
    pub(super) fn pins(&mut self, id: u64, message: &Message) {
        let p = &message.params;
        let sub = p.first().map_or("", String::as_str);
        let target = p.get(1).map_or("", String::as_str);
        let cap = pins::enabled(&self.clients[&id].caps);
        let label = message.tags.get(pins::CLIENT_REQUEST).map(String::as_str);
        let request = Request {
            sub: if matches!(sub, "LIST" | "READ" | "STATE" | "ADD" | "REMOVE") {
                sub
            } else {
                "*"
            },
            target: if valid_channel(target) { target } else { "*" },
            label: label.filter(|v| cap && pins::valid_request(v)),
        };
        if !cap {
            self.pin_fail(
                id,
                &request,
                "CAP_REQUIRED",
                "Negotiate airc.dev/channel-pins",
            );
            return;
        }
        if label.is_some() && request.label.is_none() {
            self.pin_fail(id, &request, "INVALID_PARAMS", "Invalid request label");
            return;
        }
        if request.sub == "*" || request.target == "*" {
            self.pin_fail(id, &request, "INVALID_PARAMS", "Invalid pin request");
            return;
        }
        let key = fold(target);
        if sub == "READ" {
            let client = &self.clients[&id];
            if !pins::read_enabled(&client.caps) {
                self.pin_fail(
                    id,
                    &request,
                    "CAP_REQUIRED",
                    "Negotiate airc.dev/channel-pin-reads",
                );
                return;
            }
            if !self.channels.contains_key(&key)
                || !client
                    .account
                    .as_deref()
                    .is_some_and(|account| self.config.may_read(account, &key))
                || self.banned(id, &key)
            {
                self.pin_fail(id, &request, "INVALID_TARGET", "No accessible channel");
                return;
            }
        } else {
            let Some(role) = self.channels.get(&key).and_then(|c| c.members.get(&id)) else {
                self.pin_fail(
                    id,
                    &request,
                    "INVALID_TARGET",
                    "Join an authorized channel first",
                );
                return;
            };
            if matches!(sub, "ADD" | "REMOVE") && !role.op {
                self.pin_fail(id, &request, "NOT_OPERATOR", "Channel operator required");
                return;
            }
        }

        let result = match (sub, &p[2..]) {
            ("LIST" | "READ", [cursor, limit]) => match limit.parse::<usize>() {
                Ok(n) if (1..=self.config.limits.history_page).contains(&n) => {
                    self.list_pins(id, &key, &request, cursor, n)
                }
                _ => {
                    self.pin_fail(id, &request, "INVALID_PARAMS", "Invalid page limit");
                    Ok(())
                }
            },
            ("STATE", ids)
                if !ids.is_empty()
                    && ids.len() <= self.config.limits.history_page
                    && ids.len() <= pins::MAX_STATE_IDS
                    && ids.iter().all(|id| pins::valid_msgid(id)) =>
            {
                self.pin_states(id, &key, &request, ids)
            }
            ("ADD" | "REMOVE", [msgid]) if pins::valid_msgid(msgid) => {
                self.change_pin(id, &key, &request, msgid)
            }
            _ => {
                self.pin_fail(id, &request, "INVALID_PARAMS", "Invalid pin arguments");
                Ok(())
            }
        };
        if result.is_err() {
            self.pin_fail(
                id,
                &request,
                "STORE_ERROR",
                "Pin operation could not be completed",
            );
        }
    }

    fn list_pins(
        &mut self,
        id: u64,
        key: &str,
        request: &Request<'_>,
        cursor: &str,
        limit: usize,
    ) -> Result<()> {
        let channel = &self.channels[key];
        let before = if cursor == "*" {
            None
        } else if let Some(order) = channel.pins.order(cursor) {
            Some(order)
        } else {
            self.pin_fail(id, request, "STALE_CURSOR", "Restart the listing at *");
            return Ok(());
        };
        let Some(rows) = self.store.pin_page(key, before, limit + 1)? else {
            self.pin_fail(id, request, "STALE_CURSOR", "Restart the listing at *");
            return Ok(());
        };
        let name = channel.name.clone();
        let revision = channel.pins.revision.to_string();
        let longest = channel.pins.cursor(i64::MAX);

        let batch = self.pin_batch_id();
        let open_id = format!("+{batch}");
        let close_id = format!("-{batch}");
        let close = self.pin_frame("BATCH", &[&close_id], None);
        let envelope = self.pin_frame(
            "BATCH",
            &[&open_id, pins::LIST, &name, &revision, &longest],
            request.label,
        );
        let mut bytes = envelope.encode()?.len() + close.encode()?.len();
        let mut items = Vec::new();
        let mut last = None;
        let total = rows.len();
        for row in rows.into_iter().take(limit) {
            let mut snippet = row.snippet;
            let (frame, size) = loop {
                let mut frame = self.pin_frame(
                    "PINS",
                    &["ITEM", &name, &row.msgid, &row.sender, &row.time, &snippet],
                    None,
                );
                frame.tags.insert("batch".into(), batch.clone());
                match frame.encode() {
                    Ok(line) => break (frame, line.len()),
                    Err(_) if snippet.pop().is_some() => {}
                    Err(error) => return Err(error),
                }
            };
            if bytes + size > self.config.limits.history_page_bytes {
                break;
            }
            bytes += size;
            last = Some(row.order);
            items.push(frame);
        }
        // The validated history byte budget exceeds any single IRC row plus
        // these delimiters. Count or byte truncation resumes after the last row.
        let next = if items.len() < total {
            let order = last.ok_or_else(|| anyhow::anyhow!("pin page could not fit one row"))?;
            self.channels[key].pins.cursor(order)
        } else {
            "*".into()
        };
        let open = self.pin_frame(
            "BATCH",
            &[&open_id, pins::LIST, &name, &revision, &next],
            request.label,
        );
        let frames = std::iter::once(open)
            .chain(items)
            .chain(std::iter::once(close))
            .collect();
        self.send_frames(id, frames);
        Ok(())
    }

    fn pin_states(
        &mut self,
        id: u64,
        key: &str,
        request: &Request<'_>,
        ids: &[String],
    ) -> Result<()> {
        let states = self.store.pin_states(key, ids.iter().map(String::as_str))?;
        let batch = self.pin_batch_id();
        let channel = &self.channels[key];
        let open = self.pin_frame(
            "BATCH",
            &[
                &format!("+{batch}"),
                pins::STATE,
                &channel.name,
                &channel.pins.revision.to_string(),
            ],
            request.label,
        );
        let items = ids.iter().zip(states).map(|(msgid, state)| {
            let mut frame = self.pin_frame("PINS", &["STATUS", &channel.name, msgid, state], None);
            frame.tags.insert("batch".into(), batch.clone());
            frame
        });
        let close = self.pin_frame("BATCH", &[&format!("-{batch}")], None);
        // At most 13 IRC rows plus the delimiters, below the minimum page budget.
        self.send_frames(
            id,
            std::iter::once(open).chain(items).chain([close]).collect(),
        );
        Ok(())
    }

    fn change_pin(&mut self, id: u64, key: &str, request: &Request<'_>, msgid: &str) -> Result<()> {
        let add = request.sub == "ADD";
        let result = if add {
            self.store
                .add_pin(key, msgid, self.clients[&id].account.as_deref().unwrap())?
        } else {
            self.store.remove_pin(key, msgid)?
        };
        if result == PinChange::Unavailable {
            self.pin_fail(id, request, "UNAVAILABLE", "Message unavailable");
            return Ok(());
        }
        let changed = result == PinChange::Changed;
        let channel = self.channels.get_mut(key).unwrap();
        if changed {
            channel.pins.revision += 1;
        }
        let name = channel.name.clone();
        let revision = channel.pins.revision.to_string();
        self.send(
            id,
            self.pin_frame(
                "PINS",
                &["ACK", &name, request.sub, msgid, &revision],
                request.label,
            ),
        );
        if changed {
            let state = if add { "pinned" } else { "unpinned" };
            self.pin_broadcast(key, &["UPDATE", &name, msgid, state, &revision]);
        }
        Ok(())
    }

    pub(super) fn invalidate_pins(&mut self, keys: Vec<String>) {
        for key in keys {
            if let Some(channel) = self.channels.get_mut(&key) {
                channel.pins.revision += 1;
                let name = channel.name.clone();
                let revision = channel.pins.revision.to_string();
                self.pin_broadcast(&key, &["INVALIDATE", &name, &revision]);
            }
        }
    }

    fn pin_batch_id(&mut self) -> String {
        self.batch += 1;
        format!("p{}", self.batch)
    }

    fn pin_broadcast(&mut self, key: &str, params: &[&str]) {
        let peers: Vec<_> = self.channels[key]
            .members
            .keys()
            .filter(|id| pins::enabled(&self.clients[id].caps))
            .copied()
            .collect();
        self.broadcast(peers, self.pin_frame("PINS", params, None));
    }

    fn pin_frame(&self, command: &str, params: &[&str], label: Option<&str>) -> Message {
        let mut message = Message::new(command, params.iter().copied());
        message.prefix = Some(self.config.server_name.clone());
        if let Some(label) = label {
            message
                .tags
                .insert(pins::SERVER_REQUEST.into(), label.into());
        }
        message
    }

    fn pin_fail(&mut self, id: u64, request: &Request<'_>, code: &str, reason: &str) {
        self.send(
            id,
            self.pin_frame(
                "FAIL",
                &["PINS", code, request.sub, request.target, reason],
                request.label,
            ),
        );
    }
}
