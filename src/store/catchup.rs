use super::{HistoryVisibility, Store};
use crate::protocol::Message;
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;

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

pub(super) fn install_checkpoints(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE account_checkpoints (
             account TEXT NOT NULL PRIMARY KEY, time TEXT NOT NULL, seq INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

/// Called only inside the opening transaction, with exclusive store ownership.
pub(super) fn recover_checkpoints(db: &Connection) -> Result<()> {
    db.execute_batch(
        "INSERT INTO account_departures(account,time,seq)
         SELECT account,time,seq FROM account_checkpoints WHERE true
         ON CONFLICT(account) DO UPDATE SET time=excluded.time,seq=excluded.seq;
         DELETE FROM account_checkpoints;",
    )?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Departure {
    pub time: String,
    pub seq: i64,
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
    pub(crate) fn finalize_departures<'a>(
        &mut self,
        departures: impl IntoIterator<Item = (&'a str, &'a Departure)>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        finalize(&tx, departures)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn checkpoints(&self) -> Result<BTreeMap<String, Departure>> {
        let mut query = self
            .db
            .prepare("SELECT account,time,seq FROM account_checkpoints")?;
        let rows = query.query_map([], |row| {
            Ok((
                row.get(0)?,
                Departure {
                    time: row.get(1)?,
                    seq: row.get(2)?,
                },
            ))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn checkpoint_departures(
        &mut self,
        changed: &BTreeMap<String, Departure>,
        offline: &[(&str, &Departure)],
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        if !changed.is_empty() {
            let mut upsert = tx.prepare(
                "INSERT INTO account_checkpoints(account,time,seq) VALUES (?1,?2,?3)
                 ON CONFLICT(account) DO UPDATE SET time=excluded.time,seq=excluded.seq",
            )?;
            for (account, sample) in changed {
                upsert.execute(params![account, sample.time, sample.seq])?;
            }
        }
        if !offline.is_empty() {
            finalize(&tx, offline.iter().copied())?;
        }
        tx.commit()?;
        #[cfg(test)]
        if let Some(observer) = &self.checkpoint_observer {
            observer
                .try_send(changed.clone())
                .expect("checkpoint test observer must keep up");
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn record_departure(&mut self, account: &str, time: &str, seq: i64) -> Result<()> {
        let departure = Departure {
            time: time.to_owned(),
            seq,
        };
        self.finalize_departures([(account, &departure)])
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
            "SELECT COALESCE(system_id,id),message,(protected=1 OR time>=?3) FROM messages
             WHERE channel=?1 AND seq>?2{filter} ORDER BY seq DESC"
        ))?;
        let mut rows = rows.query(params![channel, departure.seq, cutoff])?;
        // References are global. Only test whether the retained parent belongs
        // to the requester, without returning anything about the parent.
        let mut reply = self
            .db
            .prepare("SELECT message FROM messages WHERE id=?1 AND is_system=0 AND (protected=1 OR time>=?2)")?;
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

fn finalize<'a>(
    db: &Connection,
    departures: impl IntoIterator<Item = (&'a str, &'a Departure)>,
) -> Result<()> {
    let mut upsert = db.prepare(
        "INSERT INTO account_departures(account,time,seq) VALUES (?1,?2,?3)
         ON CONFLICT(account) DO UPDATE SET time=excluded.time,seq=excluded.seq",
    )?;
    let mut clear = db.prepare("DELETE FROM account_checkpoints WHERE account=?1")?;
    for (account, departure) in departures {
        upsert.execute(params![account, departure.time, departure.seq])?;
        clear.execute([account])?;
    }
    Ok(())
}
