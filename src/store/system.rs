use super::Store;
use crate::protocol::{Message, fold};
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};

const SYSTEM_RETENTION: usize = 1000;

pub(super) fn migrate(db: &Connection) -> Result<()> {
    db.execute_batch(&format!(
        "ALTER TABLE messages ADD COLUMN is_system INTEGER NOT NULL DEFAULT 0 CHECK(is_system IN (0, 1));
         CREATE INDEX messages_member_channel ON messages(channel,seq) WHERE is_system=0;
         CREATE INDEX messages_member_time ON messages(channel,time) WHERE is_system=0;
         CREATE INDEX messages_member_block_time ON messages(channel,{},time) WHERE is_system=0;
         DROP INDEX messages_live_channel;
         CREATE INDEX messages_live_channel ON messages(channel,is_system,seq) WHERE protected=0;
         CREATE INDEX messages_live_kind_time ON messages(channel,is_system,time) WHERE protected=0;",
        super::history::HISTORY_BLOCK,
    ))?;
    Ok(())
}

pub(super) fn migrate_shared_id(db: &Connection) -> Result<()> {
    db.execute_batch(
        "ALTER TABLE messages ADD COLUMN system_id TEXT;
         CREATE UNIQUE INDEX messages_system_id ON messages(system_id,channel)
             WHERE system_id IS NOT NULL;",
    )?;
    Ok(())
}

pub(super) fn ensure_unused_shared_id(db: &Connection, id: &str) -> Result<()> {
    let used = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages WHERE system_id=?1)",
        [id],
        |row| row.get::<_, bool>(0),
    )?;
    ensure!(!used, "message ID already used by a SYSTEM publication");
    Ok(())
}

/// Count the pre-prune rows of this kind, including expired ones. A missing
/// Nth row is NULL and deletes nothing by count.
pub(super) fn prune_kind(
    db: &Connection,
    channel: &str,
    is_system: bool,
    keep: usize,
    cutoff: &str,
) -> Result<()> {
    db.execute(
        "DELETE FROM messages WHERE channel=?1 AND is_system=?2 AND protected=0 AND seq < (
            SELECT seq FROM messages WHERE channel=?1 AND is_system=?2 AND protected=0
            ORDER BY seq DESC LIMIT 1 OFFSET ?3
        )",
        params![channel, is_system, keep as i64 - 1],
    )?;
    db.execute(
        "DELETE FROM messages INDEXED BY messages_live_kind_time
         WHERE channel=?1 AND is_system=?2 AND protected=0 AND time < ?3",
        params![channel, is_system, cutoff],
    )?;
    Ok(())
}

impl Store {
    /// Commit all singleton rows under one public ID before live delivery.
    pub(crate) fn commit_system(&mut self, frames: &[Message]) -> Result<()> {
        let Some(first) = frames.first() else {
            return Ok(());
        };
        let id = &first.tags["msgid"];
        let time = &first.tags["time"];
        let cutoff = self.cutoff();
        let keep = self.retention.min(SYSTEM_RETENTION);
        let tx = self.db.transaction()?;
        ensure_unused_shared_id(&tx, id)?;
        let used = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE id=?1)",
            [id],
            |row| row.get::<_, bool>(0),
        )?;
        ensure!(!used, "message ID already used by a retained row");
        let mut latest = self.latest_message_seq;
        for frame in frames {
            let channel = fold(&frame.params[0]);
            let key = format!("system:{id}:{channel}");
            tx.execute(
                "INSERT INTO messages(id,channel,time,message,is_system,system_id) VALUES (?1,?2,?3,?4,1,?5)",
                params![key, channel, time, serde_json::to_string(frame)?, id],
            )?;
            latest = tx.last_insert_rowid();
            prune_kind(&tx, &channel, true, keep, &cutoff)?;
        }
        tx.commit()?;
        self.latest_message_seq = latest;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn publish_system(&mut self, publisher: &str, frames: &mut [Message]) -> Result<()> {
        let id = uuid::Uuid::new_v4().to_string();
        let time = super::now();
        for frame in &mut *frames {
            crate::system::stamp(frame, publisher, &id, &time);
            crate::system::check_history_frame(frame)?;
        }
        self.commit_system(frames)
    }
}
