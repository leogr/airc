//! Atomic subscriber replacement uses a normal pending batch with one local
//! notice. The saved skip outcome identifies the original batch until the
//! notice is accepted or dropped.

use super::{
    Batch, Compact, Delivery, GAP_LINE, Header, Outcome, ReceiptRequest, Rendering, Settings, Wrap,
    record_reference, reference, time, valid_session, validate_id, wrap,
};
use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::fmt::Write as _;

const PREFIX: &str = "! Skipped pending batch ";
const LOSS: &str = " GAP. Context is incomplete.";
const NO_REFS: &str = " No usable message references.";
const REPORT: &str = " Receipt reported ";
const MAX_REFS: usize = 512;

pub(in crate::agent_session) fn replace(
    delivery: &Delivery,
    session: &str,
    settings: Settings,
    receipt: Option<ReceiptRequest>,
    now: String,
) -> Result<Option<(Outcome, Batch)>> {
    let Some(pending) = &delivery.pending else {
        return Ok(None);
    };
    let previous = delivery.last.as_ref().filter(|last| last.kind == "skipped");
    let summary = if let Some(last) = previous {
        Summary::saved(pending, last, session).context("invalid saved skip notice")?
    } else {
        Summary::from_pending(pending, session)
    };
    ensure!(
        summary.refs.len() + summary.omitted <= MAX_REFS,
        "invalid pending batch reference count"
    );
    let id = uuid::Uuid::new_v4().to_string();
    let header = Header {
        id: &id,
        session,
        events: 0,
        context: 0,
        more: false,
        gap: summary.gap,
    };
    let open = header.open();
    let budget = Budget::new(&header, &settings, receipt.as_ref());
    let records = summary.fit(session, budget)?;
    let outcome = Outcome {
        id: summary.id.into(),
        kind: "skipped".into(),
        at: previous.map_or_else(|| now.clone(), |last| last.at.clone()),
    };
    let batch = Batch {
        id,
        after: pending.after,
        through: pending.through,
        created: now,
        header: open,
        records,
        lost: pending.lost,
        compact: Some(Compact {
            settings,
            notice: true,
        }),
        receipt,
    };
    Ok(Some((outcome, batch)))
}

pub(in crate::agent_session) fn valid(delivery: &Delivery) -> bool {
    match (
        delivery.last.as_ref().filter(|last| last.kind == "skipped"),
        delivery.pending.as_ref(),
    ) {
        (Some(last), Some(batch)) => {
            let session = batch
                .header
                .split(' ')
                .nth(2)
                .and_then(|s| s.strip_prefix("session="));
            !delivery.credits.iter().any(|credit| credit.id == last.id)
                && session.is_some_and(|session| Summary::saved(batch, last, session).is_some())
        }
        (Some(_), None) => false,
        (None, Some(batch)) => !batch.records.starts_with(PREFIX),
        (None, None) => true,
    }
}

/// Wrap only the generated line. The unchanged CLI still wraps the settings
/// line, and only explicit retry applies its usual splitter to the saved line.
pub(in crate::agent_session) fn first(batch: &Batch) -> String {
    let width = width(
        batch
            .compact
            .as_ref()
            .expect("skip notices are compact")
            .settings
            .wrap,
    );
    let mut rendered = batch.render(Rendering::First);
    if let Some(width) = width {
        rendered.truncate(rendered.len() - batch.records.len());
        let mut size = LineSize::new(Some(width));
        for (index, word) in batch.records.trim_end_matches('\n').split(' ').enumerate() {
            if index != 0 {
                rendered.push_str(if size.breaks_before(word.len()) {
                    "\n| "
                } else {
                    " "
                });
            }
            rendered.push_str(word);
            size.push(word.len());
        }
        rendered.push('\n');
    }
    rendered
}

struct Summary<'a> {
    id: &'a str,
    gap: bool,
    received: Option<String>,
    refs: Vec<&'a str>,
    omitted: usize,
}

impl<'a> Summary<'a> {
    fn from_pending(batch: &'a Batch, session: &str) -> Self {
        let flags = || batch.header.split_ascii_whitespace();
        let gap = flags().any(|flag| matches!(flag, "gap" | "gap=yes"))
            || batch.records.starts_with(GAP_LINE);
        let mut seen = HashSet::new();
        // Round-tripping tokens have one spelling per resolved msgid.
        let mut refs: Vec<_> = batch
            .records
            .lines()
            .filter_map(|line| {
                let head = line.strip_prefix("history ").unwrap_or(line);
                let (token, _) = head.split_once(' ')?;
                if !(token.starts_with("m:") || token.starts_with("msgid:")) {
                    return None;
                }
                record_reference(line).filter(|token| seen.insert(*token))
            })
            .take(MAX_REFS + 1)
            .collect();

        if refs.is_empty()
            && flags()
                .find_map(|f| f.strip_prefix("events="))
                .unwrap_or("1")
                == "1"
            && let Some(token) = truncated_reference(&batch.records, session, gap)
        {
            refs.push(token);
        }
        let count = refs.len();
        refs.retain(|token| safe_token(token));
        Self {
            id: &batch.id,
            gap,
            received: batch
                .receipt
                .as_ref()
                .and_then(|request| request.received.as_deref())
                .and_then(time)
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
            omitted: count - refs.len(),
            refs,
        }
    }

    fn saved(batch: &'a Batch, last: &'a Outcome, session: &str) -> Option<Self> {
        let compact = batch.compact.as_ref().filter(|compact| compact.notice)?;
        let gap = batch.header.ends_with(" gap");
        let header = Header {
            id: &batch.id,
            session,
            events: 0,
            context: 0,
            more: false,
            gap,
        };
        if !valid_session(session)
            || batch.id == last.id
            || !stamp(last.at.as_str())
            || !stamp(&batch.created)
            || validate_id(&last.id).is_err()
            || batch.header != header.open()
            || batch
                .receipt
                .as_ref()
                .is_some_and(|r| r.session != session || compact.settings.wrap != Wrap::Off)
        {
            return None;
        }
        let mut rest = batch
            .records
            .strip_suffix('\n')?
            .strip_prefix(PREFIX)?
            .strip_prefix(&last.id)?
            .strip_prefix('.')?;
        if gap {
            rest = rest.strip_prefix(LOSS)?;
        }
        let received = if let Some(report) = rest.strip_prefix(REPORT) {
            let (at, tail) = report.split_once("Z.")?;
            let at = format!("{at}Z");
            if !stamp(&at) {
                return None;
            }
            rest = tail;
            Some(at)
        } else {
            None
        };
        let mut omitted = 0;
        if let Some((head, count)) = rest.rsplit_once(" +") {
            omitted = decimal(count.strip_suffix(" omitted.")?)?;
            if omitted == 0 || omitted > MAX_REFS {
                return None;
            }
            rest = head;
        }
        let mut refs = Vec::new();
        if let Some(list) = rest.strip_prefix(&show_prefix(session)) {
            let mut seen = HashSet::new();
            for token in list.strip_prefix(' ')?.split(' ') {
                if !safe_token(token) || !reference::shareable(token) || !seen.insert(token) {
                    return None;
                }
                refs.push(token);
            }
        } else if (omitted == 0 && rest != NO_REFS) || (omitted != 0 && !rest.is_empty()) {
            return None;
        }
        if omitted + refs.len() > MAX_REFS {
            return None;
        }
        let summary = Self {
            id: &last.id,
            gap,
            received,
            refs,
            omitted,
        };
        let budget = Budget::new(&header, &compact.settings, batch.receipt.as_ref());
        (summary.fit(session, budget).ok().as_deref() == Some(batch.records.as_str()))
            .then_some(summary)
    }

    fn fit(&self, session: &str, budget: Budget) -> Result<String> {
        let mut head = format!("{PREFIX}{}.", self.id);
        if self.gap {
            head.push_str(LOSS);
        }
        if let Some(at) = &self.received {
            write!(head, "{REPORT}{at}.").unwrap();
        }
        let mut base = LineSize::new(budget.width);
        base.extend(&head);
        let lookup = show_prefix(session);
        let mut with_lookup = base;
        with_lookup.extend(lookup.trim_start());
        let omission = |count| format!(" +{count} omitted.");
        let total = self.refs.len() + self.omitted;
        let mut all = if self.refs.is_empty() {
            base
        } else {
            with_lookup
        };
        for token in &self.refs {
            all.push(token.len());
        }
        if self.omitted != 0 {
            all.omission(self.omitted);
        } else if self.refs.is_empty() {
            all.extend(NO_REFS.trim_start());
        }

        let all_fit = budget.fits(all);
        let mut count = 0;
        let mut size = base;
        for token in &self.refs {
            let mut candidate = if count == 0 { with_lookup } else { size };
            candidate.push(token.len());
            let mut complete = candidate;
            if total > count + 1 {
                complete.omission(total - count - 1);
            }
            if all_fit || budget.fits(complete) {
                if count == 0 {
                    head.push_str(&lookup);
                }
                head.push(' ');
                head.push_str(token);
                count += 1;
                size = candidate;
            }
        }
        let tail = match total - count {
            0 if count == 0 => NO_REFS.to_owned(),
            0 => String::new(),
            count => omission(count),
        };
        size.extend(tail.trim_start());
        ensure!(
            budget.fits(size),
            "skip notice does not fit the delivery byte budget"
        );
        head.push_str(&tail);
        head.push('\n');
        Ok(head)
    }
}

fn show_prefix(session: &str) -> String {
    let end_options = if session.starts_with('-') { "-- " } else { "" };
    format!(" Use airc show {end_options}{session} REF for each reference.")
}

fn safe_token(token: &str) -> bool {
    token
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._:+/-".contains(&b))
}

fn stamp(value: &str) -> bool {
    time(value)
        .is_some_and(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) == value)
}

fn decimal(value: &str) -> Option<usize> {
    if !value.bytes().all(|b| b.is_ascii_digit()) || (value.len() > 1 && value.starts_with('0')) {
        return None;
    }
    value.parse().ok()
}

fn truncated_reference<'a>(records: &'a str, session: &str, gap: bool) -> Option<&'a str> {
    let records = if gap {
        records.strip_prefix(GAP_LINE)?
    } else {
        records
    };
    let (kept, marker) = records.strip_suffix('\n')?.rsplit_once('\n')?;
    let marker = marker.strip_prefix("! record truncated: ")?;
    let (omitted, marker) = marker.split_once(" of ")?;
    let (total, hint) = marker.split_once(" bytes not delivered; airc show ")?;
    let (name, token) = hint.strip_suffix(" prints all of it")?.split_once(' ')?;
    let (omitted, total) = (decimal(omitted)?, decimal(total)?);
    let header = format!("history {token}");
    let header_len = if kept.is_empty() || token.starts_with(kept) {
        token.len()
    } else {
        header.len()
    };
    (name == session
        && omitted > 0
        && kept.len().checked_add(omitted) == Some(total)
        && total > header_len
        && (token.starts_with(kept) || header.starts_with(kept))
        && reference::shareable(token))
    .then_some(token)
}

fn width(wrap: Wrap) -> Option<usize> {
    match wrap {
        Wrap::Off => None,
        Wrap::Unknown => Some(super::MIN_WRAP),
        Wrap::Bytes(width) => Some(width),
    }
}

struct Budget {
    saved: usize,
    sink: usize,
    width: Option<usize>,
}

impl Budget {
    fn new(header: &Header<'_>, settings: &Settings, receipt: Option<&ReceiptRequest>) -> Self {
        let notice = settings.notice();
        let receipt = receipt.map_or(0, |request| request.notice(header.id).len());
        let width = width(settings.wrap);
        let sink_notice = width.map_or(notice.len(), |width| {
            wrap(&format!("\n{notice}"), width).len() - 1
        });
        Self {
            saved: settings
                .max_bytes
                .saturating_sub(header.bound() + notice.len() + receipt),
            sink: settings
                .max_bytes
                .saturating_sub(header.open().len() + "]\n".len() + sink_notice + receipt),
            width,
        }
    }

    fn fits(&self, size: LineSize) -> bool {
        size.words_fit && size.bytes < self.saved && size.bytes + size.breaks * 2 < self.sink
    }
}

#[derive(Clone, Copy)]
struct LineSize {
    width: Option<usize>,
    bytes: usize,
    line: usize,
    breaks: usize,
    words_fit: bool,
}

impl LineSize {
    fn new(width: Option<usize>) -> Self {
        Self {
            width,
            bytes: 0,
            line: 0,
            breaks: 0,
            words_fit: true,
        }
    }

    fn breaks_before(self, word: usize) -> bool {
        self.line != 0 && self.width.is_some_and(|width| self.line + 1 + word > width)
    }

    fn push(&mut self, word: usize) {
        self.words_fit &= self.width.is_none_or(|width| word <= width - 2);
        self.bytes += word + usize::from(self.line != 0);
        if self.breaks_before(word) {
            self.breaks += 1;
            self.line = 2 + word;
        } else {
            self.line += word + usize::from(self.line != 0);
        }
    }

    fn extend(&mut self, text: &str) {
        for word in text.split_ascii_whitespace() {
            self.push(word.len());
        }
    }

    fn omission(&mut self, count: usize) {
        self.push(count.ilog10() as usize + 2); // '+' and the decimal count
        self.push("omitted.".len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_session::attention::WakeMode;

    const OLD: &str = "11111111-1111-4111-8111-111111111111";
    const NEW: &str = "22222222-2222-4222-8222-222222222222";
    const REF: &str = "m:Ej5FZ-ibQtOkVkJmFBdAAA";
    const AT: &str = "2026-12-17T22:00:00.123Z";

    fn pending(records: String, gap: bool) -> Batch {
        Batch {
            id: OLD.into(),
            created: AT.into(),
            after: 7,
            through: 10,
            header: format!(
                "[airc delivery id={OLD} session=space account=alice nick=alice wake=mentions events=1 context=0 bytes=128 more=no gap={}",
                if gap { "yes" } else { "no" },
            ),
            records,
            lost: super::super::Lost::default(),
            compact: None,
            receipt: None,
        }
    }

    fn settings(wrap: Wrap, max_bytes: usize) -> Settings {
        Settings::new(
            "alice".into(),
            "alice".into(),
            super::super::Options {
                wake: WakeMode::Mentions,
                max_bytes,
                min_interval: 0,
                wrap,
                receipt: None,
            },
        )
    }

    #[test]
    fn notice_bytes_and_legacy_width_preserve_whole_tokens() {
        let replacement = |mode| {
            let original = pending(format!("{REF} #work Bob(bob): @alice hi\n"), false);
            let mut batch = replace(
                &Delivery {
                    pending: Some(original),
                    ..Delivery::default()
                },
                "space",
                settings(mode, 8192),
                None,
                AT.into(),
            )
            .unwrap()
            .unwrap()
            .1;
            batch.id = NEW.into();
            batch.header = format!("[airc id={NEW} session=space events=0");
            batch
        };
        let expected = format!(
            concat!(
                "[airc id={} session=space events=0]\n",
                "! delivery settings: account=alice nick=alice wake=mentions max-bytes=8192 wrap=off min-interval=0\n",
                "! Skipped pending batch {}. Use airc show space REF for each reference. {}\n",
            ),
            NEW, OLD, REF
        );
        assert_eq!(expected.len(), 300);
        assert_eq!(replacement(Wrap::Off).render(Rendering::First), expected);

        let batch = replacement(Wrap::Unknown);
        assert_eq!(
            batch.render(Rendering::First),
            expected.replace("wrap=off", "wrap=unknown")
        );
        let sink = wrap(&first(&batch), 64);
        let lines: Vec<_> = sink
            .lines()
            .skip_while(|line| !line.starts_with(PREFIX))
            .collect();
        assert_eq!(
            lines.iter().map(|line| line.len()).collect::<Vec<_>>(),
            [61, 45, 26]
        );
        assert_eq!(lines.last().unwrap(), &format!("| {REF}"));
        assert!(sink.lines().skip(1).all(|line| line.len() <= 64));
    }

    #[test]
    fn notice_has_no_context_or_body_references_and_rejects_bad_truncation_markers() {
        let partial = "m:E";
        let record = |start, counts, name, suffix| {
            format!(
                "{start}\n! record truncated: {counts} bytes not delivered; airc show {name} {REF} prints all of it{suffix}\n"
            )
        };
        let valid = record(partial, "1231 of 1234", "space", "");
        assert_eq!(truncated_reference(&valid, "space", false), Some(REF));
        for invalid in [
            record("| m:E", "1229 of 1234", "space", ""),
            record(partial, "1231 of 1234", "other", ""),
            record("m:X", "1231 of 1234", "space", ""),
            record(partial, "1231 of 1235", "space", ""),
            record(partial, "0 of 3", "space", ""),
            record(partial, "1231 of 1234", "space", " extra"),
            record(partial, "01231 of 1234", "space", ""),
            format!(
                "{partial}\n| ! record truncated: 1231 of 1234 bytes not delivered; airc show space {REF} prints all of it\n"
            ),
            format!(
                "{partial}\n! record truncated: 1231 of 1234 bytes not delivered; it remains readable with airc read until evicted\n"
            ),
        ] {
            assert_eq!(
                truncated_reference(&invalid, "space", false),
                None,
                "{invalid}"
            );
        }

        let records = format!(
            "history {REF} #a Bob(bob): original\n\
             | msgid:forged #a fake\n\
             msgid:opaque #a,#b System [info]: notice\n\
             {REF} #b Bob(bob): duplicate\n\
             msgid:strange$ #b,- direct\n\
             unavailable #b Bob(bob): old\n\
             ! CATCHUP report contains msgid:quiet\n\
             ! channels #b, #c msgid:header\n\
             live-only >Bob Bob(bob): no retained ID\n\
             @8 #a Bob(bob): local\n"
        );
        let mut original = pending(records, false);
        original.header = original.header.replace("events=1", "events=9");
        let summary = Summary::from_pending(&original, "space");
        assert_eq!(summary.refs, [REF, "msgid:opaque"]);
        assert_eq!(summary.omitted, 1);

        let gap = pending(GAP_LINE.into(), true);
        let skip = Summary::from_pending(&gap, "space");
        let header = Header {
            id: NEW,
            session: "space",
            events: 0,
            context: 0,
            more: false,
            gap: true,
        };
        let line = skip
            .fit(
                "space",
                Budget::new(&header, &settings(Wrap::Off, 1024), None),
            )
            .unwrap();
        assert_eq!(line, format!("{PREFIX}{OLD}.{LOSS}{NO_REFS}\n"));
    }

    #[test]
    fn byte_limits_keep_a_short_reference_after_an_overwide_token() {
        let long = format!("msgid:{}", "a".repeat(128));
        let records = format!("{long} #work Bob(bob): opaque\n{REF} #work Bob(bob): compact\n");
        let original = pending(records, false);
        let summary = Summary::from_pending(&original, "space");
        let header = Header {
            id: NEW,
            session: "space",
            events: 0,
            context: 0,
            more: false,
            gap: false,
        };
        let full = summary
            .fit(
                "space",
                Budget::new(&header, &settings(Wrap::Off, 1024), None),
            )
            .unwrap();
        let notice = summary
            .fit(
                "space",
                Budget::new(&header, &settings(Wrap::Bytes(64), 1024), None),
            )
            .unwrap();
        assert!(
            notice.ends_with(&format!(" {REF} +1 omitted.\n")),
            "{notice}"
        );
        let short = full.replace(&format!(" {REF}\n"), " +1 omitted.\n");
        for (limit, expected) in [(full.len(), full.clone()), (full.len() - 1, short)] {
            let budget = Budget {
                saved: limit,
                sink: limit,
                width: None,
            };
            assert_eq!(summary.fit("space", budget).unwrap(), expected);
        }
        let batch = Batch {
            records: full,
            compact: Some(Compact {
                settings: settings(Wrap::Off, 1024),
                notice: true,
            }),
            header: header.open(),
            id: NEW.into(),
            ..original
        };
        let retry = batch.render(Rendering::Retry);
        assert_eq!(wrap(&retry, 64).replace("\n| ", ""), retry);
        assert!(retry.contains(&long));
    }

    #[test]
    fn every_consumer_budget_bounds_first_issue_and_canonical_reissue() {
        let records: String = (0..512)
            .map(|id| {
                let msgid = uuid::Uuid::from_u128(id).hyphenated().to_string();
                format!(
                    "{} #work Bob(bob): hi\n",
                    reference::compact(&msgid).unwrap()
                )
            })
            .collect();
        let original = pending(records, true);
        let mut delivery = Delivery {
            pending: Some(original),
            ..Delivery::default()
        };
        for (max, mode) in [
            (1_048_576, Wrap::Bytes(480)),
            (1024, Wrap::Unknown),
            (1024, Wrap::Bytes(64)),
        ] {
            let (last, batch) = replace(&delivery, "space", settings(mode, max), None, AT.into())
                .unwrap()
                .unwrap();
            let sink = wrap(&first(&batch), width(mode).unwrap());
            assert!(sink.len() <= max, "{max} {}", sink.len());
            assert!(
                sink.lines()
                    .skip(1)
                    .all(|line| line.len() <= width(mode).unwrap())
            );
            assert_eq!(last.id, OLD);
            let summary = Summary::saved(&batch, &last, "space").unwrap();
            assert_eq!(summary.refs.len() + summary.omitted, 512);
            delivery.last = Some(last);
            delivery.pending = Some(batch);
            assert!(valid(&delivery));
        }
    }
}
