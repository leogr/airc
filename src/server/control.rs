//! Server-only control socket: one bounded JSONL request per connection.
//! It reports applied state, reloads membership and posts local SYSTEM
//! records; it never carries tokens and never returns chat messages.
//! Replies stay under 1 MiB: status lists connected accounts only, reload
//! caps per-channel kick details while reporting exact counts, and a post
//! lists at most one record per channel.
use super::{
    AccessAction, ControlOp, Event, LocalPublish, LocalTarget, MAX_CONTROL_REPLY, OwnedSocket,
};
use crate::{
    config::Config,
    protocol::{fold, read_line, valid_channel, valid_nick},
    system::{Envelope, MAX_TARGETS},
};
use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

const MAX_REQUEST: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Status,
    ChannelStatus {
        channel: String,
    },
    ChannelAccess {
        channel: String,
        id: String,
        action: AccessAction,
        #[serde(default, deserialize_with = "supplied")]
        account: Option<String>,
    },
    Reload,
    SystemPublish {
        version: u64,
        source: String,
        kind: String,
        severity: String,
        text: String,
        /// Omitted means no data; a supplied value, `null` included, must be
        /// an object, as in the IRC envelope.
        #[serde(default, deserialize_with = "supplied")]
        data: Option<Value>,
        /// Exactly one member, read as it is decoded (`Member`).
        to: Member,
    },
}

/// An object with exactly one member. A `null`, positional or other form is
/// refused, and so is a second member, repeated name included, as it is
/// read: a map type would keep the last copy of a repeated name.
struct Member(String, Value);

impl<'de> Deserialize<'de> for Member {
    fn deserialize<D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Self, D::Error> {
        struct One;
        impl<'de> serde::de::Visitor<'de> for One {
            type Value = Member;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object with exactly one member")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Member, A::Error> {
                use serde::de::{Error, IgnoredAny};
                let Some((name, value)) = map.next_entry::<String, Value>()? else {
                    return Err(A::Error::custom("to has no member"));
                };
                if map.next_key::<IgnoredAny>()?.is_some() {
                    return Err(A::Error::custom("to has more than one member"));
                }
                Ok(Member(name, value))
            }
        }
        value.deserialize_map(One)
    }
}

fn supplied<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    value: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(value).map(Some)
}

pub(super) async fn serve(
    listener: UnixListener,
    _owned: OwnedSocket,
    source: Option<PathBuf>,
    tx: mpsc::Sender<Event>,
    mut stop: watch::Receiver<bool>,
) {
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            Some(_) = requests.join_next(), if !requests.is_empty() => {}
            accepted = listener.accept(), if requests.len() < 4 => {
                let Ok((stream, _)) = accepted else { continue };
                let (source, tx) = (source.clone(), tx.clone());
                requests.spawn(async move {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(10),
                        handle(stream, source, tx),
                    )
                    .await;
                });
            }
        }
    }
    requests.abort_all();
}

async fn handle(
    stream: UnixStream,
    source: Option<PathBuf>,
    tx: mpsc::Sender<Event>,
) -> Result<()> {
    let mut stream = BufReader::new(stream);
    let reply = match read_line(&mut stream, MAX_REQUEST).await {
        Ok(Some(line)) => match serde_json::from_str::<Request>(&line) {
            Ok(request) => match operation(request, source.as_deref()) {
                Ok(op) => {
                    let (reply, response) = oneshot::channel();
                    tx.send(Event::Control { op, reply }).await?;
                    response.await?
                }
                Err(error) => failure("INVALID_REQUEST", &error),
            },
            Err(_) => failure(
                "INVALID_REQUEST",
                "expected a status, channel_status, channel_access, reload, or system_publish request",
            ),
        },
        _ => failure("INVALID_REQUEST", "request exceeds 16 KiB or is incomplete"),
    };
    let mut line = serde_json::to_vec(&reply)?;
    // The actor bounds every reply; this cap only guards that invariant.
    anyhow::ensure!(
        line.len() < MAX_CONTROL_REPLY,
        "control reply exceeds its bound"
    );
    line.push(b'\n');
    stream.get_mut().write_all(&line).await?;
    stream.get_mut().shutdown().await?;
    Ok(())
}

fn failure(code: &str, error: &str) -> Value {
    json!({"ok": false, "code": code, "error": error})
}

/// A post is refused here, before the actor, when its own fields are invalid.
fn operation(request: Request, source: Option<&Path>) -> std::result::Result<ControlOp, String> {
    Ok(match request {
        Request::Status => ControlOp::Status,
        Request::ChannelStatus { channel } => ControlOp::ChannelStatus(channel),
        Request::ChannelAccess {
            channel,
            id,
            action,
            account,
        } => ControlOp::ChannelAccess {
            channel,
            id,
            action,
            account,
        },
        Request::Reload => ControlOp::Reload(match source {
            Some(path) => Config::load_with_digest(path)
                .map(Box::new)
                .map_err(|e| format!("{e:#}")),
            None => Err("server was not started from a configuration file".into()),
        }),
        Request::SystemPublish {
            version,
            source: publisher,
            kind,
            severity,
            text,
            data,
            to,
        } => ControlOp::SystemPublish(Box::new(local_publish(
            version, publisher, &kind, &severity, &text, data, to,
        )?)),
    })
}

/// Check everything a post can be checked for without the live configuration:
/// the shared envelope rules, a canonical source and exactly one target form.
fn local_publish(
    version: u64,
    source: String,
    kind: &str,
    severity: &str,
    text: &str,
    data: Option<Value>,
    Member(name, value): Member,
) -> std::result::Result<LocalPublish, String> {
    if version != 1 {
        return Err("unsupported SYSTEM version".into());
    }
    if !canonical(&source) {
        return Err("source must be a canonical IRC name".into());
    }
    let data = data.map(|data| data.to_string());
    let envelope =
        Envelope::new(kind, severity, text, data.as_deref()).map_err(|e| format!("{e:#}"))?;
    let to = match (name.as_str(), value) {
        ("all", Value::Bool(true)) => LocalTarget::All,
        ("accounts", Value::Array(list)) if !list.is_empty() => {
            let mut seen = BTreeSet::new();
            let mut accounts = Vec::with_capacity(list.len());
            for account in &list {
                match account.as_str() {
                    Some(name) if canonical(name) && seen.insert(name) => {
                        accounts.push(name.to_owned())
                    }
                    _ => return Err("accounts must be distinct canonical account names".into()),
                }
            }
            LocalTarget::Accounts(accounts)
        }
        ("joined_account", Value::String(account)) if canonical(&account) => {
            LocalTarget::JoinedAccount(account)
        }
        ("channels", Value::Array(list)) if (1..=MAX_TARGETS).contains(&list.len()) => {
            let mut channels = BTreeSet::new();
            for entry in &list {
                let Some(name) = entry.as_str() else {
                    return Err("channels must be distinct canonical channel names".into());
                };
                if !valid_channel(name) || name != fold(name) || !channels.insert(name) {
                    return Err("channels must be distinct canonical channel names".into());
                }
            }
            LocalTarget::Channels(channels.into_iter().map(str::to_owned).collect())
        }
        _ => {
            return Err(format!(
                "to must contain exactly one selector: all=true, a nonempty accounts list, a canonical joined_account, or 1-{MAX_TARGETS} channels"
            ));
        }
    };
    Ok(LocalPublish {
        source,
        envelope,
        to,
    })
}

fn canonical(name: &str) -> bool {
    valid_nick(name) && name == fold(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_posts_and_irc_publishers_share_one_envelope_rule_set() {
        let all = || serde_json::Map::from_iter([("all".to_owned(), Value::Bool(true))]);
        let nested = |n| format!("{{\"nested\":{}0{}}}", "[".repeat(n), "]".repeat(n));
        let (fits, long) = ("é".repeat(150), "é".repeat(151));
        let (longest_kind, too_long_kind) = (
            format!("{}.b", "a".repeat(62)),
            format!("{}.b", "a".repeat(63)),
        );
        let big = format!("{{\"v\":\"{}\"}}", "x".repeat(1024));
        let cases = [
            ("test.status", "info", "ok", None, true),
            (
                "test.status-2",
                "warning",
                fits.as_str(),
                Some(nested(7)),
                true,
            ),
            (longest_kind.as_str(), "error", "ok", None, true),
            (too_long_kind.as_str(), "info", "ok", None, false),
            ("nodot", "info", "ok", None, false),
            ("Test.status", "info", "ok", None, false),
            ("test.2nd", "info", "ok", None, false),
            ("test.status", "fatal", "ok", None, false),
            ("test.status", "info", long.as_str(), None, false),
            ("test.status", "info", " ", None, false),
            ("test.status", "info", "a\u{2028}b", None, false),
            ("test.status", "info", "a\tb", None, false),
            ("test.status", "info", "ok", Some(nested(8)), false),
            ("test.status", "info", "ok", Some("[]".into()), false),
            ("test.status", "info", "ok", Some("null".into()), false),
            ("test.status", "info", "ok", Some("1".into()), false),
            ("test.status", "info", "ok", Some(big), false),
        ];
        for (kind, severity, text, data, valid) in cases {
            let params = ["#work", "1", kind, severity, text].map(String::from);
            let irc = Envelope::parse(&params, data.as_deref()).is_ok();
            // Through the socket's own decoder, so nothing it erases is missed.
            let mut request = json!({"op":"system_publish","version":1,"source":"yoloctl",
                "kind":kind,"severity":severity,"text":text,"to":all()});
            if let Some(data) = data.as_deref() {
                request["data"] = serde_json::from_str(data).unwrap();
            }
            let local = serde_json::from_value::<Request>(request)
                .ok()
                .and_then(|request| operation(request, None).ok())
                .is_some();
            assert_eq!(
                (irc, local),
                (valid, valid),
                "{kind} {severity} {text:?} {data:?}"
            );
        }
    }
}
