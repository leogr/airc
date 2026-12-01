use super::{Store, now};
use crate::{attachments, protocol::Message, protocol::valid_nick};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};

pub(super) fn install(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS pins (
            channel TEXT NOT NULL REFERENCES channels(name) ON DELETE CASCADE,
            pin_order INTEGER NOT NULL,
            msgid TEXT NOT NULL UNIQUE REFERENCES messages(id) ON DELETE CASCADE,
            pinned_at TEXT NOT NULL,
            actor TEXT NOT NULL,
            PRIMARY KEY(channel, pin_order)) WITHOUT ROWID;
         CREATE TEMP TABLE pruned_pin_channels (channel TEXT PRIMARY KEY) WITHOUT ROWID;
         CREATE TEMP TRIGGER record_pin_removal AFTER DELETE ON main.pins
         BEGIN
             INSERT OR IGNORE INTO pruned_pin_channels(channel) VALUES (OLD.channel);
         END;",
    )?;
    Ok(())
}

/// Take cascade notifications in the same transaction as the deletes. A failed
/// commit rolls back both the deletion and its notification.
pub(super) fn take_removals(db: &Connection) -> Result<Vec<String>> {
    let mut stmt = db.prepare_cached("DELETE FROM temp.pruned_pin_channels RETURNING channel")?;
    let rows = stmt.query_map([], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) struct PinItem {
    pub order: i64,
    pub msgid: String,
    pub time: String,
    pub sender: String,
    pub snippet: String,
}

#[derive(PartialEq, Eq)]
pub(crate) enum PinChange {
    Unavailable,
    Unchanged,
    Changed,
}

impl Store {
    pub(crate) fn add_pin(&mut self, channel: &str, msgid: &str, actor: &str) -> Result<PinChange> {
        let cutoff = self.cutoff();
        let tx = self.db.transaction()?;
        let retained: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE id=?1 AND channel=?2 AND is_system=0 AND (protected=1 OR time>=?3))",
            params![msgid, channel, cutoff],
            |row| row.get(0),
        )?;
        if !retained {
            return Ok(PinChange::Unavailable);
        }
        let changed = tx.execute(
            "INSERT INTO pins(channel, pin_order, msgid, pinned_at, actor)
             VALUES (?1, (SELECT COALESCE(max(pin_order), 0) + 1 FROM pins WHERE channel=?1),
                     ?2, ?3, ?4)
             ON CONFLICT(msgid) DO NOTHING",
            params![channel, msgid, now(), actor],
        )? != 0;
        tx.commit()?;
        Ok(if changed {
            PinChange::Changed
        } else {
            PinChange::Unchanged
        })
    }

    pub(crate) fn remove_pin(&mut self, channel: &str, msgid: &str) -> Result<PinChange> {
        let tx = self.db.transaction()?;
        let changed = tx.execute(
            "DELETE FROM pins WHERE channel=?1 AND msgid=?2",
            params![channel, msgid],
        )? != 0;
        if changed {
            // Explicit removal is reported as an update, not a cascade signal.
            tx.execute(
                "DELETE FROM temp.pruned_pin_channels WHERE channel=?1",
                [channel],
            )?;
        }
        tx.commit()?;
        Ok(if changed {
            PinChange::Changed
        } else {
            PinChange::Unchanged
        })
    }

    pub(crate) fn pin_page(
        &self,
        channel: &str,
        before: Option<i64>,
        limit: usize,
    ) -> Result<Option<Vec<PinItem>>> {
        let cutoff = self.cutoff();
        if let Some(before) = before {
            let exists: bool = self.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM pins p JOIN messages m ON m.id=p.msgid
                  AND m.channel=p.channel WHERE p.channel=?1 AND p.pin_order=?2 AND (m.protected=1 OR m.time>=?3))",
                params![channel, before, cutoff],
                |row| row.get(0),
            )?;
            if !exists {
                return Ok(None);
            }
        }
        let mut stmt = self.db.prepare_cached(
            "SELECT p.pin_order, m.id, m.time, m.message
             FROM pins p JOIN messages m ON m.id=p.msgid AND m.channel=p.channel
             WHERE p.channel=?1 AND p.pin_order<=?2 AND (m.protected=1 OR m.time>=?3)
             ORDER BY p.pin_order DESC LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            channel,
            before.map_or(i64::MAX, |order| order - 1),
            cutoff,
            limit as i64
        ])?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            let message: Message = serde_json::from_str(row.get_ref(3)?.as_str()?)?;
            let msgid: String = row.get(1)?;
            ensure!(
                crate::pins::valid_msgid(&msgid),
                "invalid stored message ID"
            );
            let sender = message
                .prefix
                .as_deref()
                .and_then(|prefix| prefix.split_once('!'))
                .map(|(nick, _)| nick)
                .filter(|nick| valid_nick(nick))
                .unwrap_or("*")
                .to_owned();
            items.push(PinItem {
                order: row.get(0)?,
                msgid,
                time: row.get(2)?,
                sender,
                snippet: snippet(&message),
            });
        }
        Ok(Some(items))
    }

    pub(crate) fn pin_states<'a>(
        &self,
        channel: &str,
        msgids: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<&'static str>> {
        let cutoff = self.cutoff();
        let mut stmt = self.db.prepare_cached(
            "SELECT p.msgid IS NOT NULL FROM messages m
             LEFT JOIN pins p ON p.msgid=m.id AND p.channel=m.channel
             WHERE m.id=?1 AND m.channel=?2 AND m.is_system=0 AND (m.protected=1 OR m.time>=?3)",
        )?;
        msgids
            .into_iter()
            .map(|msgid| {
                Ok(
                    match stmt
                        .query_row(params![msgid, channel, cutoff], |r| r.get::<_, bool>(0))
                        .optional()?
                    {
                        Some(true) => "pinned",
                        Some(false) => "unpinned",
                        None => "unavailable",
                    },
                )
            })
            .collect()
    }
}

fn snippet(message: &Message) -> String {
    let text = message.params.get(1).map_or("", String::as_str);
    let mut output = String::new();
    let mut space = false;
    let mut count = 0;
    for ch in text.chars() {
        if ch.is_whitespace() {
            space = !output.is_empty();
        } else if !ch.is_control() {
            if space {
                output.push(' ');
                count += 1;
                space = false;
                if count == 60 {
                    break;
                }
            }
            output.push(ch);
            count += 1;
            if count == 60 {
                break;
            }
        }
    }
    if output.is_empty() {
        if message.tags.contains_key(attachments::RESERVED_TAG) {
            "Image".into()
        } else if message.tags.contains_key("airc-artifact") {
            "Attachment".into()
        } else {
            "Message".into()
        }
    } else {
        output
    }
}
