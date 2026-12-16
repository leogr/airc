use super::{Entry, Store};
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, ToSql, params, params_from_iter};
use std::collections::BTreeSet;

pub(super) const HISTORY_BLOCK: &str = "(history_ordinal - 1) / 1024";

pub(super) fn install(db: &Connection) -> Result<()> {
    let has_ordinal: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='history_ordinal')",
        [],
        |row| row.get(0),
    )?;
    if has_ordinal {
        return Ok(());
    }

    // Number retained messages independently in each channel. The server
    // appends in global sequence order, so its inserts can use the previous
    // surviving row in the same channel even after pruning or purge.
    db.execute_batch(&format!(
        "DROP INDEX IF EXISTS messages_history_block_time;
         ALTER TABLE messages ADD COLUMN history_ordinal INTEGER NOT NULL DEFAULT 0;
         WITH numbered AS (
             SELECT seq, ROW_NUMBER() OVER (PARTITION BY channel ORDER BY seq) AS ordinal
             FROM messages INDEXED BY messages_channel
         )
         UPDATE messages SET history_ordinal=numbered.ordinal
         FROM numbered WHERE messages.seq=numbered.seq;
         CREATE INDEX messages_history_block_time ON messages(channel,{HISTORY_BLOCK},time);
         CREATE TRIGGER messages_history_ordinal_insert AFTER INSERT ON messages BEGIN
             UPDATE messages SET history_ordinal=1+COALESCE((
                 SELECT history_ordinal FROM messages INDEXED BY messages_channel
                 WHERE channel=NEW.channel AND seq<NEW.seq ORDER BY seq DESC LIMIT 1
             ),0) WHERE seq=NEW.seq;
         END;"
    ))?;
    Ok(())
}

/// Which end of a selected page stays nearest the request's reference.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Trim {
    Forward,
    Backward,
    /// Index of the first row at or after an AROUND reference.
    Around(usize),
}

#[derive(Clone, Copy)]
pub(crate) enum HistoryVisibility {
    Members,
    All,
}

impl HistoryVisibility {
    pub(super) fn filter(self) -> &'static str {
        match self {
            Self::Members => " AND is_system=0",
            Self::All => "",
        }
    }

    pub(super) fn sequence_index(self) -> &'static str {
        match self {
            Self::Members => "messages_member_channel",
            Self::All => "messages_channel",
        }
    }

    fn time_indexes(self) -> (&'static str, &'static str) {
        match self {
            Self::Members => ("messages_member_time", "messages_member_block_time"),
            Self::All => ("messages_history_time", "messages_history_block_time"),
        }
    }
}

struct HistoryQuery<'a> {
    channel: &'a str,
    cutoff: &'a str,
    visibility: HistoryVisibility,
}

pub(crate) fn timestamp(reference: &str) -> Result<String> {
    let raw = reference
        .strip_prefix("timestamp=")
        .ok_or_else(|| anyhow::anyhow!("invalid timestamp reference"))?;
    Ok(chrono::DateTime::parse_from_rfc3339(raw)?
        .with_timezone(&chrono::Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// The requested message anchor is unavailable within the authorized query.
#[derive(Debug)]
pub(crate) struct HistoryReferenceUnavailable;

impl std::fmt::Display for HistoryReferenceUnavailable {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("Reference unavailable in this channel")
    }
}

impl std::error::Error for HistoryReferenceUnavailable {}

enum Reference {
    Sequence(i64),
    Time(String),
}

impl Reference {
    fn column(&self) -> &'static str {
        match self {
            Self::Sequence(_) => "seq",
            Self::Time(_) => "time",
        }
    }

    fn value(&self) -> &dyn ToSql {
        match self {
            Self::Sequence(seq) => seq,
            Self::Time(time) => time,
        }
    }
}

impl Store {
    fn history_reference(&self, query: &HistoryQuery<'_>, reference: &str) -> Result<Reference> {
        if let Some(id) = reference.strip_prefix("msgid=") {
            let seq = self.db.query_row(
                &format!(
                    "SELECT seq FROM messages WHERE id=?1 AND channel=?2 AND system_id IS NULL AND (protected=1 OR time>=?3){}",
                    query.visibility.filter()
                ),
                params![id, query.channel, query.cutoff],
                |row| row.get::<_, i64>(0),
            ).optional()?;
            let seq = match (seq, query.visibility) {
                (None, HistoryVisibility::All) => self.db.query_row(
                    "SELECT seq FROM messages WHERE system_id=?1 AND channel=?2 AND (protected=1 OR time>=?3)",
                    params![id, query.channel, query.cutoff],
                    |row| row.get(0),
                ).optional()?,
                (seq, _) => seq,
            };
            return seq
                .map(Reference::Sequence)
                .ok_or_else(|| HistoryReferenceUnavailable.into());
        }
        Ok(Reference::Time(timestamp(reference)?))
    }

    /// A page in sequence order. Protected history can outgrow any ordinary
    /// retention window, so keep limits in every ordered SQL query.
    pub(crate) fn history_page(
        &self,
        channel: &str,
        sub: &str,
        reference: &str,
        second: Option<&str>,
        limit: usize,
        visibility: HistoryVisibility,
    ) -> Result<(Vec<Entry>, Trim)> {
        if sub == "LATEST" && reference == "*" {
            return Ok((
                self.latest_history(channel, limit, visibility)?,
                Trim::Backward,
            ));
        }
        let cutoff = self.cutoff();
        let query = HistoryQuery {
            channel,
            cutoff: &cutoff,
            visibility,
        };
        let reference = self.history_reference(&query, reference)?;
        let column = reference.column();
        let timestamp = matches!(&reference, Reference::Time(_));
        let value = reference.value();
        match sub {
            "LATEST" | "BEFORE" | "AFTER" => {
                let comparison = if sub == "BEFORE" { "<" } else { ">" };
                let backward = sub != "AFTER";
                let rows = self.history_range(
                    &query,
                    (&format!("{column}{comparison}?3"), &[value]),
                    backward,
                    timestamp,
                    limit,
                )?;
                Ok((
                    rows,
                    if backward {
                        Trim::Backward
                    } else {
                        Trim::Forward
                    },
                ))
            }
            "AROUND" => {
                let at_or_after = self.history_range(
                    &query,
                    (&format!("{column}>=?3"), &[value]),
                    false,
                    timestamp,
                    1,
                )?;
                let Some(anchor) = at_or_after.first() else {
                    // The old AROUND picks the last row as its anchor when
                    // there is no row at or after the requested timestamp.
                    let rows = self.history_range(&query, ("1", &[]), true, false, limit)?;
                    let anchor = rows.len();
                    return Ok((rows, Trim::Around(anchor)));
                };
                let mut after =
                    self.history_range(&query, ("seq>=?3", &[&anchor.seq]), false, false, limit)?;
                let mut before =
                    self.history_range(&query, ("seq<?3", &[&anchor.seq]), true, false, limit - 1)?;
                let keep_before = (limit / 2).max(limit - after.len()).min(before.len());
                before.drain(..before.len() - keep_before);
                after.truncate(limit - keep_before);
                before.extend(after);
                Ok((before, Trim::Around(keep_before)))
            }
            "BETWEEN" => {
                let second = second.ok_or_else(|| anyhow::anyhow!("missing second reference"))?;
                let second = self.history_reference(&query, second)?;
                let other = second.column();
                let values = [value, second.value()];
                let forward = format!("{column}>?3 AND {other}<?4");
                let backward = format!("{column}<?3 AND {other}>?4");
                let reverse = match (&reference, &second) {
                    (Reference::Sequence(a), Reference::Sequence(b)) => a > b,
                    (Reference::Time(a), Reference::Time(b)) => a > b,
                    // Out-of-sequence timestamps let mixed bounds match in
                    // both directions. Keep the existing reverse rule.
                    _ => !self
                        .history_range(&query, (&backward, &values), true, false, 1)?
                        .is_empty(),
                };
                let filter = if column == other {
                    if reverse { backward } else { forward }
                } else {
                    format!("({forward}) OR ({backward})")
                };
                let rows = self.history_range(
                    &query,
                    (&filter, &values),
                    reverse,
                    timestamp && column == other,
                    limit,
                )?;
                Ok((
                    rows,
                    if reverse {
                        Trim::Backward
                    } else {
                        Trim::Forward
                    },
                ))
            }
            _ => bail!("invalid history operation"),
        }
    }

    fn history_range(
        &self,
        query: &HistoryQuery<'_>,
        filter: (&str, &[&dyn ToSql]),
        backward: bool,
        timestamp: bool,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        let (predicate, arguments) = filter;
        let mut parameters: Vec<&dyn ToSql> = vec![&query.channel, &query.cutoff];
        parameters.extend_from_slice(arguments);
        if timestamp {
            return self.timestamp_history_range(query, predicate, &parameters, backward, limit);
        }
        let limit = limit as i64;
        parameters.push(&limit);
        let order = if backward { "seq DESC" } else { "seq ASC" };
        let index = query.visibility.sequence_index();
        let visibility = query.visibility.filter();
        let mut rows = self.history_rows(
            &format!("SELECT seq,COALESCE(system_id,id),time FROM messages INDEXED BY {index}
              WHERE channel=?1 AND (protected=1 OR time>=?2){visibility} AND ({predicate}) ORDER BY {order} LIMIT ?"),
            params_from_iter(parameters),
        )?;
        if backward {
            rows.reverse();
        }
        Ok(rows)
    }

    fn timestamp_history_range(
        &self,
        query: &HistoryQuery<'_>,
        predicate: &str,
        parameters: &[&dyn ToSql],
        backward: bool,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        let (order, compare, mut block) = if backward {
            ("DESC", "<", i64::MAX)
        } else {
            ("ASC", ">", i64::MIN)
        };
        let (time_index, block_index) = query.visibility.time_indexes();
        let visibility = query.visibility.filter();
        let mut next_block = self.db.prepare_cached(&format!(
            "SELECT {HISTORY_BLOCK} FROM messages INDEXED BY {block_index}
             WHERE channel=?1{visibility} AND {HISTORY_BLOCK}{compare}?2
             ORDER BY {HISTORY_BLOCK} {order} LIMIT 1"
        ))?;
        let mut block_page = self.db.prepare_cached(&format!(
            "SELECT seq,COALESCE(system_id,id),time FROM messages INDEXED BY {block_index}
             WHERE channel=?1 AND (protected=1 OR time>=?2){visibility} AND ({predicate})
               AND {HISTORY_BLOCK}=? ORDER BY seq {order} LIMIT ?"
        ))?;
        let mut time = self.db.prepare_cached(&format!(
            "SELECT seq, protected=1 OR time>=?2 FROM messages INDEXED BY {time_index}
             WHERE channel=?1{visibility} AND ({predicate}) ORDER BY time"
        ))?;
        let mut by_time = time.query(params_from_iter(parameters.iter().copied()))?;

        let mut sequence_page = Vec::with_capacity(limit);
        let mut time_page = BTreeSet::new();
        // A sparse time range can finish before the sequence walk reaches it.
        // Each sequence step seeks over a block, including its nonmatching rows.
        // A full page from that walk is already exact in sequence order.
        while sequence_page.len() < limit {
            let Some(row) = by_time.next()? else {
                let mut entry = self.db.prepare_cached(
                    "SELECT seq,COALESCE(system_id,id),time FROM messages WHERE seq=?1",
                )?;
                return time_page
                    .into_iter()
                    .map(|seq| Ok(entry.query_row([seq], Entry::from_row)?))
                    .collect();
            };
            if row.get::<_, bool>(1)? {
                time_page.insert(row.get::<_, i64>(0)?);
                if time_page.len() > limit {
                    if backward {
                        time_page.pop_first();
                    } else {
                        time_page.pop_last();
                    }
                }
            }
            let Some(next) = next_block
                .query_row(params![query.channel, block], |row| row.get(0))
                .optional()?
            else {
                break;
            };
            block = next;
            let remaining = (limit - sequence_page.len()) as i64;
            let bindings = parameters
                .iter()
                .copied()
                .chain([&block as &dyn ToSql, &remaining]);
            for entry in block_page.query_map(params_from_iter(bindings), Entry::from_row)? {
                sequence_page.push(entry?);
            }
        }
        if backward {
            sequence_page.reverse();
        }
        Ok(sequence_page)
    }
}
