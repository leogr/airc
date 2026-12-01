use super::{BTreeMap, Config, Duration, Instant, Message, State, fold};
use crate::system::{self, Envelope, MAX_TARGETS};

const PUBLISHER_RATE: u32 = 2;
const SERVER_RATE: u32 = 4;
const BURST: Duration = Duration::from_secs(MAX_TARGETS as u64);

struct Bucket {
    credit: Duration,
    updated: Instant,
    rate: u32,
}

impl Bucket {
    fn new(now: Instant, rate: u32) -> Self {
        Self {
            credit: BURST,
            updated: now,
            rate,
        }
    }

    fn refill(&mut self, now: Instant) {
        self.credit = self
            .credit
            .saturating_add(
                now.saturating_duration_since(self.updated)
                    .saturating_mul(self.rate),
            )
            .min(BURST);
        self.updated = now;
    }

    fn delay_ms(&self, cost: Duration) -> u128 {
        cost.saturating_sub(self.credit)
            .as_nanos()
            .div_ceil(u128::from(self.rate) * 1_000_000)
    }
}

pub(super) struct Rates {
    total: Bucket,
    publishers: BTreeMap<String, Bucket>,
}

impl Rates {
    pub(super) fn new() -> Self {
        Self {
            total: Bucket::new(Instant::now(), SERVER_RATE),
            publishers: BTreeMap::new(),
        }
    }

    pub(super) fn retain_accounts(&mut self, config: &Config) {
        self.publishers
            .retain(|name, _| config.accounts.iter().any(|account| account.name == *name));
    }

    fn admit(&mut self, publisher: &str, copies: usize, now: Instant) -> Result<(), u128> {
        let account = self
            .publishers
            .entry(publisher.to_owned())
            .or_insert_with(|| Bucket::new(now, PUBLISHER_RATE));
        self.total.refill(now);
        account.refill(now);
        let cost = Duration::from_secs(copies as u64);
        let retry = self.total.delay_ms(cost).max(account.delay_ms(cost));
        if retry != 0 {
            return Err(retry);
        }
        self.total.credit -= cost;
        account.credit -= cost;
        Ok(())
    }
}

impl State {
    pub(super) fn system_publish(&mut self, id: u64, message: &Message) {
        let label = message
            .tags
            .get(system::CLIENT_REQUEST)
            .map(String::as_str)
            .filter(|label| system::valid_label(label));
        if !system::enabled(&self.clients[&id].caps) {
            self.system_failure(
                id,
                label,
                "CAP_REQUIRED",
                "Negotiate airc.dev/system-messages first",
            );
            return;
        }
        if label.is_none() || message.tags.contains_key("batch") {
            self.system_failure(
                id,
                label,
                "INVALID_PARAMS",
                "SYSTEM requires a request label and one frame",
            );
            return;
        }
        let data = message.tags.get(system::CLIENT_DATA).map(String::as_str);
        let Ok((targets, envelope)) = Envelope::parse(&message.params, data) else {
            self.system_failure(id, label, "INVALID_PARAMS", "Invalid SYSTEM envelope");
            return;
        };
        let Ok(targets) = system::targets(targets) else {
            self.system_failure(id, label, "INVALID_PARAMS", "Invalid SYSTEM target list");
            return;
        };
        let publisher = self.clients[&id]
            .account
            .clone()
            .expect("registered SYSTEM publisher");
        let grant = self.config.system_publish_grant(&publisher);
        let all = grant == ["*"];
        let targets = match targets {
            None if all => self.channels.keys().cloned().collect::<Vec<_>>(),
            Some(targets)
                if targets.iter().all(|target| {
                    self.channels.contains_key(target) && (all || grant.contains(target))
                }) =>
            {
                targets
            }
            _ => {
                self.system_failure(id, label, "INVALID_TARGET", "SYSTEM target unavailable");
                return;
            }
        };
        let frames: anyhow::Result<Vec<_>> = targets
            .iter()
            .map(|target| {
                let mut frame = envelope.frame(&self.channels[target].name, system::DATA)?;
                frame.prefix = Some(self.config.server_name.clone());
                frame.encode()?;
                Ok(frame)
            })
            .collect();
        let Ok(mut frames) = frames else {
            self.system_failure(
                id,
                label,
                "INVALID_PARAMS",
                "SYSTEM frame exceeds wire limits",
            );
            return;
        };
        if let Err(delay) = self
            .system_rates
            .admit(&publisher, frames.len(), Instant::now())
        {
            self.system_failure(id, label, "RATE_LIMITED", &format!("Retry in {delay} ms"));
            return;
        }
        if self.store.publish_system(&publisher, &mut frames).is_err() {
            self.system_failure(id, label, "STORE_FAILED", "SYSTEM was not stored");
            return;
        }
        let mut ack = Message::new("SYSTEM", ["ACK".to_owned(), frames.len().to_string()]);
        if frames.len() == 1 {
            ack.params.push(frames[0].tags["msgid"].clone());
        }
        self.system_reply(id, label, ack);
        for frame in frames {
            let peers = self.channels[&fold(&frame.params[0])]
                .members
                .keys()
                .copied()
                .filter(|peer| system::enabled(&self.clients[peer].caps))
                .collect::<Vec<_>>();
            self.broadcast(peers, frame);
        }
    }

    fn system_failure(&mut self, id: u64, label: Option<&str>, code: &str, reason: &str) {
        self.system_reply(
            id,
            label,
            Message::new("FAIL", ["SYSTEM", code, "*", reason]),
        );
    }

    fn system_reply(&mut self, id: u64, label: Option<&str>, mut message: Message) {
        message.prefix = Some(self.config.server_name.clone());
        if let Some(label) = label {
            message.tags.insert(system::REQUEST.into(), label.into());
        }
        self.send(id, message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_rate_charges_each_destination_and_shares_server_credit() {
        let now = Instant::now();
        let mut rates = Rates::new();
        assert_eq!(rates.admit("first", MAX_TARGETS, now), Ok(()));
        assert_eq!(rates.admit("second", 1, now), Err(250));
        let quarter = now + Duration::from_millis(250);
        assert_eq!(rates.admit("first", 1, quarter), Err(250));
        assert_eq!(rates.admit("second", 1, quarter), Ok(()));
        let half = now + Duration::from_millis(500);
        assert_eq!(rates.admit("first", 1, half), Ok(()));
        assert_eq!(rates.admit("first", 2, half), Err(1000));
    }
}
