//! The negotiated SYSTEM envelope shared by the server and AIRC clients.

use crate::protocol::{Message, fold, valid_channel, valid_nick};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

pub(crate) const CAP: &str = "airc.dev/system-messages";
pub(crate) const CLIENT_REQUEST: &str = "+airc.dev/system-request";
pub(crate) const REQUEST: &str = "airc.dev/system-request";
pub(crate) const CLIENT_DATA: &str = "+airc.dev/system-data";
pub(crate) const DATA: &str = "airc.dev/system-data";
pub(crate) const PUBLISHER: &str = "airc.dev/system-publisher";
/// Server tag on records posted through the local control socket.
pub(crate) const ORIGIN: &str = "airc.dev/system-origin";
pub(crate) const MAX_TARGETS: usize = 128;
const MAX_TEXT: usize = 300;
const MAX_DATA: usize = 1024;
const MAX_DEPTH: usize = 8;

pub(crate) fn enabled(caps: &BTreeSet<String>) -> bool {
    [CAP, "message-tags", "server-time", "batch"]
        .iter()
        .all(|cap| caps.contains(*cap))
}

pub(crate) fn valid_label(label: &str) -> bool {
    label.len() == 32 && label.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// A wildcard has no explicit targets. Named targets are folded and unique.
pub(crate) fn targets(raw: &str) -> Result<Option<Vec<String>>> {
    if raw == "*" {
        return Ok(None);
    }
    let mut seen = BTreeSet::new();
    let mut targets = Vec::new();
    for channel in raw.split(',') {
        ensure!(valid_channel(channel), "invalid system target");
        let channel = fold(channel);
        ensure!(seen.insert(channel.clone()), "duplicate system target");
        targets.push(channel);
        ensure!(targets.len() <= MAX_TARGETS, "too many system targets");
    }
    Ok(Some(targets))
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Severity {
    Info,
    Warning,
    Error,
}

impl Severity {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Envelope {
    pub kind: String,
    pub severity: Severity,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl Envelope {
    pub(crate) fn parse<'a>(params: &'a [String], data: Option<&str>) -> Result<(&'a str, Self)> {
        let [target, version, kind, severity, text] = params else {
            anyhow::bail!("invalid SYSTEM envelope");
        };
        ensure!(version == "1", "unsupported SYSTEM version");
        Ok((target, Self::new(kind, severity, text, data)?))
    }

    /// The field checks shared by IRC publishers and the local control socket.
    pub(crate) fn new(kind: &str, severity: &str, text: &str, data: Option<&str>) -> Result<Self> {
        ensure!(
            kind.len() <= 64
                && kind.contains('.')
                && kind.split('.').all(|segment| {
                    segment
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_lowercase)
                        && segment.bytes().all(|byte| {
                            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                        })
                }),
            "invalid SYSTEM kind"
        );
        let severity = match severity {
            "info" => Severity::Info,
            "warning" => Severity::Warning,
            "error" => Severity::Error,
            _ => anyhow::bail!("invalid SYSTEM severity"),
        };
        ensure!(
            text.len() <= MAX_TEXT
                && !text.trim().is_empty()
                && !text
                    .chars()
                    .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')),
            "invalid SYSTEM text"
        );
        Ok(Self {
            kind: kind.into(),
            severity,
            text: text.into(),
            data: data.map(parse_data).transpose()?,
        })
    }

    pub(crate) fn frame(&self, target: &str, data_tag: &str) -> Result<Message> {
        let mut frame = Message::new(
            "SYSTEM",
            [target, "1", &self.kind, self.severity.as_str(), &self.text],
        );
        if let Some(data) = &self.data {
            let encoded = serde_json::to_string(data)?;
            ensure!(
                encoded.len() <= MAX_DATA,
                "re-encoded SYSTEM data is too large"
            );
            frame.tags.insert(data_tag.into(), encoded);
        }
        Ok(frame)
    }
}

fn parse_data(raw: &str) -> Result<Value> {
    ensure!(raw.len() <= MAX_DATA, "SYSTEM data is too large");
    let value: Value = serde_json::from_str(raw)?;
    ensure!(
        value.is_object() && bounded_depth(&value, MAX_DEPTH),
        "invalid SYSTEM data object"
    );
    Ok(value)
}

fn bounded_depth(value: &Value, remaining: usize) -> bool {
    match value {
        Value::Array(values) => {
            remaining > 0 && values.iter().all(|v| bounded_depth(v, remaining - 1))
        }
        Value::Object(values) => {
            remaining > 0 && values.values().all(|v| bounded_depth(v, remaining - 1))
        }
        _ => true,
    }
}

/// Who handed the record to the server: a granted account over IRC, or a
/// process beside the server through its control socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    Account,
    Local,
}

impl Origin {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Account => "account",
            Self::Local => "local",
        }
    }
}

pub(crate) struct Record<'a> {
    pub target: &'a str,
    pub publisher: &'a str,
    pub msgid: &'a str,
    pub time: &'a str,
    pub origin: Origin,
    pub envelope: Envelope,
}

pub(crate) fn record(message: &Message) -> Option<Record<'_>> {
    if message.command != "SYSTEM" || message.tags.contains_key("account") {
        return None;
    }
    let prefix = message.prefix.as_deref()?;
    if prefix.is_empty() || prefix.contains(['!', '@']) {
        return None;
    }
    let publisher = message.tags.get(PUBLISHER)?;
    let msgid = message.tags.get("msgid")?;
    let time = message.tags.get("time")?;
    let origin = match message.tags.get(ORIGIN).map(String::as_str) {
        None => Origin::Account,
        Some("local") => Origin::Local,
        Some(_) => return None,
    };
    let (target, envelope) =
        Envelope::parse(&message.params, message.tags.get(DATA).map(String::as_str)).ok()?;
    if !valid_channel(target)
        || !valid_nick(publisher)
        || *publisher != fold(publisher)
        || !crate::pins::valid_msgid(msgid)
        || chrono::DateTime::parse_from_rfc3339(time).is_err()
    {
        return None;
    }
    Some(Record {
        target,
        publisher,
        msgid,
        time,
        origin,
        envelope,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_envelope_checks_utf8_bytes_and_structured_data_depth() {
        let frame = |text| {
            [
                "#work".into(),
                "1".into(),
                "test.status".into(),
                "info".into(),
                text,
            ]
        };
        let nested = |n| format!("{{\"nested\":{}0{}}}", "[".repeat(n), "]".repeat(n));
        assert!(Envelope::parse(&frame("é".repeat(150)), Some(&nested(7))).is_ok());
        assert!(Envelope::parse(&frame("é".repeat(151)), None).is_err());
        assert!(Envelope::parse(&frame("a\u{2028}b".into()), None).is_err());
        assert!(Envelope::parse(&frame("ok".into()), Some(&nested(8))).is_err());
        assert!(Envelope::parse(&frame("ok".into()), Some("[]")).is_err());
        assert!(
            Envelope::parse(
                &frame("ok".into()),
                Some(&format!("{{\"v\":\"{}\"}}", "x".repeat(1024)))
            )
            .is_err()
        );
    }

    #[test]
    fn system_targets_fold_names_and_refuse_duplicate_or_empty_targets() {
        assert_eq!(targets("*").unwrap(), None);
        assert_eq!(
            targets("#Work,#Different").unwrap().unwrap(),
            ["#work", "#different"]
        );
        for invalid in ["", "#work,", "#Work,#work", "*,#work"] {
            assert!(targets(invalid).is_err(), "{invalid}");
        }
    }
}
