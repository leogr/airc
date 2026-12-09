use super::{Store, now};
use crate::{
    protocol::{Message, fold},
    system::PUBLISHER,
};
use anyhow::Result;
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
    /// Stamp and commit every destination copy before the actor acknowledges
    /// or relays any. Each copy gets a msgid and they share the wire time.
    pub(crate) fn publish_system(&mut self, publisher: &str, frames: &mut [Message]) -> Result<()> {
        let time = now();
        let cutoff = self.cutoff();
        let keep = self.retention.min(SYSTEM_RETENTION);
        let tx = self.db.transaction()?;
        let mut latest = self.latest_message_seq;
        for frame in frames {
            let id = uuid::Uuid::new_v4().to_string();
            frame.tags.insert("msgid".into(), id.clone());
            frame.tags.insert("time".into(), time.clone());
            frame.tags.insert(PUBLISHER.into(), publisher.into());
            // Also budget the batch tag of a later replay before committing.
            let mut replay = frame.clone();
            replay.tags.insert("batch".into(), format!("h{}", u64::MAX));
            replay.encode()?;
            let channel = fold(&frame.params[0]);
            tx.execute(
                "INSERT INTO messages(id,channel,time,message,is_system) VALUES (?1,?2,?3,?4,1)",
                params![id, channel, time, serde_json::to_string(frame)?],
            )?;
            latest = tx.last_insert_rowid();
            prune_kind(&tx, &channel, true, keep, &cutoff)?;
        }
        tx.commit()?;
        self.latest_message_seq = latest;
        Ok(())
    }
}
