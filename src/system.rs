//! The negotiated SYSTEM envelope shared by the server and AIRC clients.

use crate::protocol::{MAX_TAGS, Message, fold, valid_channel, valid_nick};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const CAP: &str = "airc.dev/system-messages";
pub(crate) const CHANNELS: &str = "airc.dev/system-channels";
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

pub(crate) fn channels_enabled(caps: &BTreeSet<String>) -> bool {
    caps.contains(CHANNELS) && enabled(caps)
}

pub(crate) fn stamp(frame: &mut Message, publisher: &str, id: &str, time: &str) {
    frame.tags.insert("msgid".into(), id.into());
    frame.tags.insert("time".into(), time.into());
    frame.tags.insert(PUBLISHER.into(), publisher.into());
}

/// Include worst-case history metadata in the stored singleton's budget.
pub(crate) fn check_history_frame(frame: &Message) -> Result<()> {
    let mut replay = frame.clone();
    replay.tags.insert("batch".into(), format!("h{}", u64::MAX));
    replay
        .tags
        .insert(crate::protocol::CATCH_UP_BEFORE.into(), String::new());
    replay.encode()?;
    Ok(())
}

/// Send literal names where they fit; otherwise encode positions in the
/// recipient's complete, folded-name-ordered JOIN set.
pub(crate) fn route(frame: &mut Message, visible: &[&str], joined: &[&str]) -> Result<()> {
    frame.tags.insert(CHANNELS.into(), visible.join(","));
    if routed_frame_fits(frame) {
        return Ok(());
    }
    ensure!(joined.len() <= MAX_TARGETS, "too many SYSTEM joins");
    let keys = visible
        .iter()
        .map(|name| fold(name))
        .collect::<BTreeSet<_>>();
    let mask = joined.iter().enumerate().fold(0_u128, |mask, (i, name)| {
        mask | (u128::from(keys.contains(&fold(name))) << i)
    });
    frame.tags.insert(
        CHANNELS.into(),
        format!("~{mask:032x}.{}", channel_digest(visible.iter().copied())),
    );
    ensure!(
        routed_frame_fits(frame),
        "compact SYSTEM frame exceeds wire limits"
    );
    Ok(())
}

fn routed_frame_fits(frame: &Message) -> bool {
    // The limit counts both the leading @ and the space after the escaped tags.
    frame
        .encode()
        .is_ok_and(|wire| wire.find(' ').is_some_and(|end| end < MAX_TAGS))
}

pub(crate) fn expand_route(
    value: &str,
    target: &str,
    joined: &BTreeMap<String, String>,
) -> Result<String> {
    let names = if let Some(compact) = value.strip_prefix('~') {
        let (mask, digest) = compact.split_once('.').unwrap_or_default();
        let lower_hex = |v: &str| {
            v.bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        };
        ensure!(
            mask.len() == 32 && digest.len() == 64 && lower_hex(mask) && lower_hex(digest),
            "invalid SYSTEM channel mask"
        );
        let mask = u128::from_str_radix(mask, 16)?;
        ensure!(
            mask != 0 && joined.len() <= MAX_TARGETS,
            "invalid SYSTEM channel mask"
        );
        ensure!(
            joined.len() == MAX_TARGETS || mask >> joined.len() == 0,
            "SYSTEM channel mask exceeds JOIN set"
        );
        let names = joined
            .values()
            .enumerate()
            .filter(|(index, _)| mask & (1_u128 << index) != 0)
            .map(|(_, name)| name.as_str())
            .collect::<Vec<_>>();
        ensure!(
            channel_digest(names.iter().copied()) == digest,
            "SYSTEM channel digest mismatch"
        );
        names
    } else {
        let mut previous = None;
        let mut names = Vec::new();
        for name in value.split(',') {
            let key = fold(name);
            ensure!(
                names.len() < MAX_TARGETS
                    && valid_channel(name)
                    && previous.as_ref().is_none_or(|prior| prior < &key)
                    && joined.contains_key(&key),
                "invalid SYSTEM channel list"
            );
            previous = Some(key);
            names.push(name);
        }
        names
    };
    ensure!(
        names.first() == Some(&target),
        "SYSTEM target disagrees with channel list"
    );
    Ok(names.join(","))
}

fn channel_digest<'a>(channels: impl Iterator<Item = &'a str>) -> String {
    let keys = channels.map(fold).collect::<Vec<_>>().join(",");
    format!("{:x}", Sha256::digest(keys.as_bytes()))
}

/// An inbound routing tag has been expanded and checked before it is buffered.
pub(crate) fn channels(message: &Message) -> impl Iterator<Item = &str> {
    message
        .tags
        .get(CHANNELS)
        .or_else(|| message.params.first())
        .into_iter()
        .flat_map(|names| names.split(','))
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
    fn system_lists_fit_the_wire_or_round_trip_as_an_exact_mask() {
        let names = (0..128).map(|i| format!("#{i:047}")).collect::<Vec<_>>();
        let names = names.iter().map(String::as_str).collect::<Vec<_>>();
        let joined = names
            .iter()
            .map(|name| (fold(name), (*name).into()))
            .collect();
        let data = format!(r#"{{"value":"{}"}}"#, r"\".repeat(500));
        for (size, data, compact) in [
            (79, None, false),
            (80, None, true),
            (128, None, true),
            (79, Some(data.as_str()), true),
        ] {
            let envelope = Envelope::new("test.status", "warning", "Job paused", data).unwrap();
            let mut frame = envelope.frame(names[0], DATA).unwrap();
            frame.prefix = Some("test.airc".into());
            frame.tags.insert(ORIGIN.into(), "local".into());
            stamp(
                &mut frame,
                "abcdefghijklmnopqrstuvwx",
                "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01",
                "2026-12-12T11:00:00.000Z",
            );
            check_history_frame(&frame).unwrap();
            route(&mut frame, &names[..size], &names).unwrap();
            let frame = Message::parse(&frame.encode().unwrap()).unwrap();
            let value = &frame.tags[CHANNELS];
            assert_eq!(value.starts_with('~'), compact);
            assert_eq!(
                expand_route(value, names[0], &joined).unwrap(),
                names[..size].join(",")
            );
        }

        // A 127-channel subset leaves one interior bit clear, including bit 127.
        let visible = names
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != 63)
            .map(|(_, name)| *name)
            .collect::<Vec<_>>();
        let mut frame = Message::new("SYSTEM", [names[0], "1", "test.kind", "info", "ok"]);
        route(&mut frame, &visible, &names).unwrap();
        assert_eq!(
            expand_route(&frame.tags[CHANNELS], names[0], &joined).unwrap(),
            visible.join(",")
        );
    }

    #[test]
    fn exact_system_tag_budget_includes_both_wire_delimiters() {
        let names = (0..80).map(|i| format!("#{i:047}")).collect::<Vec<_>>();
        let names = names.iter().map(String::as_str).collect::<Vec<_>>();
        let joined = names
            .iter()
            .map(|name| (fold(name), (*name).into()))
            .collect();
        let literal = names.join(",");
        for (publisher, tag_bytes, compact) in [
            ("abcdefghijklmnopqrstu", 4094, false),
            ("abcdefghijklmnopqrstuv", 4095, true),
        ] {
            let envelope = Envelope::new("test.status", "warning", "Job paused", None).unwrap();
            let mut frame = envelope.frame(names[0], DATA).unwrap();
            frame.prefix = Some("test.airc".into());
            frame.tags.insert(ORIGIN.into(), "local".into());
            stamp(
                &mut frame,
                publisher,
                "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01",
                "2026-12-12T11:00:00.000Z",
            );
            let without_route = frame.encode().unwrap().find(' ').unwrap() - 1;
            assert_eq!(
                without_route + 1 + CHANNELS.len() + 1 + literal.len(),
                tag_bytes
            );
            route(&mut frame, &names, &names).unwrap();
            assert!(frame.encode().unwrap().find(' ').unwrap() < MAX_TAGS);
            let value = &frame.tags[CHANNELS];
            assert_eq!(value.starts_with('~'), compact);
            assert_eq!(expand_route(value, names[0], &joined).unwrap(), literal);
        }
    }

    #[test]
    fn system_invalid_routing_never_guesses_channels() {
        let joined = [("#a".into(), "#a".into()), ("#b".into(), "#b".into())].into();
        let digest = channel_digest(["#a", "#b"].into_iter());
        let masks = [
            format!("~{:032x}.{digest}", 0),
            format!("~{:032x}.{digest}", 7),
            format!("~{:032x}.{digest}", 1),
            format!("~{:032x}.{}", 3, digest.to_ascii_uppercase()),
            format!("~3.{digest}"),
        ];
        for value in ["*", "#a,#hidden", "#a,#A", "#b,#a", "#a,", ""]
            .into_iter()
            .chain(masks.iter().map(String::as_str))
        {
            assert!(expand_route(value, "#a", &joined).is_err(), "{value}");
        }
        assert!(expand_route("#a,#b", "#b", &joined).is_err());
    }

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
