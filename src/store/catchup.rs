use super::{HistoryVisibility, Store};
use crate::protocol::Message;
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};

pub(super) fn migrate(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE account_departures (
             account TEXT PRIMARY KEY, time TEXT NOT NULL, seq INTEGER NOT NULL
         );
         ALTER TABLE channels ADD COLUMN member_pruned_seq INTEGER NOT NULL DEFAULT 0;
         ALTER TABLE channels ADD COLUMN system_pruned_seq INTEGER NOT NULL DEFAULT 0;
         CREATE TRIGGER catchup_message_removed AFTER DELETE ON messages BEGIN
             UPDATE channels SET member_pruned_seq=MAX(member_pruned_seq, OLD.seq)
             WHERE name=OLD.channel AND OLD.is_system=0;
             UPDATE channels SET system_pruned_seq=MAX(system_pruned_seq, OLD.seq)
             WHERE name=OLD.channel AND OLD.is_system=1;
         END;",
    )?;
    Ok(())
}

pub(crate) struct Departure {
    pub time: String,
    seq: i64,
}

impl Departure {
    pub(crate) fn includes(&self, sequence: i64) -> bool {
        sequence <= self.seq
    }
}

pub(crate) struct ChannelCatchup {
    pub messages: usize,
    pub mentions: usize,
    pub incomplete: bool,
    pub ids: Vec<String>,
}

impl Store {
    pub(crate) fn record_departure(&self, account: &str, time: &str, seq: i64) -> Result<()> {
        self.db.execute(
            "INSERT INTO account_departures(account,time,seq) VALUES (?1,?2,?3)
             ON CONFLICT(account) DO UPDATE SET time=excluded.time,seq=excluded.seq",
            params![account, time, seq],
        )?;
        Ok(())
    }

    pub(crate) fn departure(&self, account: &str) -> Result<Option<Departure>> {
        Ok(self
            .db
            .query_row(
                "SELECT time,seq FROM account_departures WHERE account=?1",
                [account],
                |row| {
                    Ok(Departure {
                        time: row.get(0)?,
                        seq: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    pub(crate) fn channel_catchup(
        &self,
        channel: &str,
        account: &str,
        departure: &Departure,
        visibility: HistoryVisibility,
        page: usize,
        addressed: impl Fn(&Message, bool) -> bool,
    ) -> Result<ChannelCatchup> {
        let marker = match visibility {
            HistoryVisibility::Members => "member_pruned_seq",
            HistoryVisibility::All => "MAX(member_pruned_seq,system_pruned_seq)",
        };
        let incomplete = self.db.query_row(
            &format!("SELECT {marker}>?2 FROM channels WHERE name=?1"),
            params![channel, departure.seq],
            |row| row.get(0),
        )?;
        let mut result = ChannelCatchup {
            messages: 0,
            mentions: 0,
            incomplete,
            ids: Vec::new(),
        };
        let filter = visibility.filter();
        let cutoff = self.cutoff();
        let mut rows = self.db.prepare(&format!(
            "SELECT id,message,(protected=1 OR time>=?3) FROM messages
             WHERE channel=?1 AND seq>?2{filter} ORDER BY seq DESC"
        ))?;
        let mut rows = rows.query(params![channel, departure.seq, cutoff])?;
        // References are global. Only test whether the retained parent belongs
        // to the requester, without returning anything about the parent.
        let mut reply = self
            .db
            .prepare("SELECT message FROM messages WHERE id=?1 AND (protected=1 OR time>=?2)")?;
        while let Some(row) = rows.next()? {
            if !row.get::<_, bool>(2)? {
                result.incomplete = true;
                continue;
            }
            result.messages += 1;
            let stored: String = row.get(1)?;
            let message: Message = serde_json::from_str(&stored)?;
            let mut reply_to_own = false;
            if let Some(id) = message.tags.get("+reply")
                && let Some(parent) = reply
                    .query_row(params![id, cutoff], |row| row.get::<_, String>(0))
                    .optional()?
            {
                let parent: Message = serde_json::from_str(&parent)?;
                reply_to_own = parent
                    .tags
                    .get("account")
                    .is_some_and(|author| author == account);
            }
            if addressed(&message, reply_to_own) {
                result.mentions += 1;
                if result.ids.len() < page {
                    result.ids.push(row.get(0)?);
                }
            }
        }
        Ok(result)
    }
}
