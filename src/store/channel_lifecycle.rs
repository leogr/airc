use super::{channel_access, purge};
use crate::{
    config::{ChannelIdentity, Config},
    protocol::fold,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::BTreeSet;

pub(super) fn migrate(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "ALTER TABLE messages ADD COLUMN protected INTEGER NOT NULL DEFAULT 0;
         ALTER TABLE artifacts ADD COLUMN protected INTEGER NOT NULL DEFAULT 0;
         DROP INDEX IF EXISTS messages_channel_time;
         CREATE INDEX messages_live_channel ON messages(channel,seq) WHERE protected=0;
         CREATE INDEX messages_live_channel_time ON messages(channel,time) WHERE protected=0;
         CREATE INDEX messages_live_time ON messages(time) WHERE protected=0;
         CREATE INDEX messages_history_time ON messages(channel,time);
         CREATE INDEX artifacts_live_channel ON artifacts(channel) WHERE protected=0;
         CREATE INDEX artifacts_live_time ON artifacts(time) WHERE protected=0;
         CREATE TABLE channel_lifecycle (
           name TEXT PRIMARY KEY,
           id TEXT NOT NULL UNIQUE,
           state TEXT NOT NULL CHECK(state IN ('active','archived','purged'))
         );",
    )?;
    let mut existing = tx.prepare("SELECT name FROM channels")?;
    for name in existing.query_map([], |row| row.get::<_, String>(0))? {
        create(tx, &name?)?;
    }
    Ok(())
}

pub(super) fn status(db: &Connection, name: &str) -> Result<Option<(String, String)>> {
    Ok(db
        .query_row(
            "SELECT id,state FROM channel_lifecycle WHERE name=?1",
            [name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

fn create(tx: &Transaction<'_>, name: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO channel_lifecycle(name,id,state) VALUES (?1,?2,'active')
         ON CONFLICT(name) DO UPDATE SET id=excluded.id,state='active' WHERE state='purged'",
        params![name, uuid::Uuid::new_v4().to_string()],
    )?;
    Ok(())
}

fn state_of(tx: &Transaction<'_>, entry: &ChannelIdentity) -> Result<String> {
    let (id, state) = status(tx, &entry.name)?.unwrap_or_default();
    ensure!(
        id == entry.id,
        "channel lifecycle identity mismatch for {}",
        entry.name
    );
    Ok(state)
}

fn archive(tx: &Transaction<'_>, name: &str, cutoff: &str) -> Result<()> {
    for (table, index) in [
        ("messages", "messages_live_channel_time"),
        ("artifacts", "artifacts_live_channel"),
    ] {
        // Expired rows must stay unavailable even after a later cutoff change.
        tx.execute(
            &format!("DELETE FROM {table} INDEXED BY {index} WHERE channel=?1 AND protected=0 AND time<?2"),
            params![name, cutoff],
        )?;
        tx.execute(
            &format!(
                "UPDATE {table} INDEXED BY {index} SET protected=1 WHERE channel=?1 AND protected=0"
            ),
            [name],
        )?;
    }
    tx.execute("DELETE FROM staged WHERE channel=?1", [name])?;
    tx.execute("DELETE FROM upload_intents WHERE channel=?1", [name])?;
    channel_access::archive(tx, name)?;
    tx.execute(
        "UPDATE channel_lifecycle SET state='archived' WHERE name=?1",
        [name],
    )?;
    Ok(())
}

pub(super) fn apply(
    tx: &Transaction<'_>,
    config: &Config,
    cutoff: &str,
    import_legacy: bool,
) -> Result<bool> {
    let mut created = BTreeSet::new();
    for channel in &config.channels {
        let key = fold(&channel.name);
        if status(tx, &key)?.is_none_or(|(_, state)| state == "purged") {
            ensure!(
                import_legacy || channel.members.is_none(),
                "Remove members from the configuration for new channel {}. After creation, grant access with INVITE or MODE +I.",
                channel.name
            );
            created.insert(key);
        }
    }
    for name in &config.removed_channels {
        let current = status(tx, name)?;
        ensure!(
            current.is_none_or(|(_, state)| state == "active"),
            "legacy deletion cannot target an archived or purged channel: {name}"
        );
        purge(tx, std::slice::from_ref(name))?;
        tx.execute("DELETE FROM channel_lifecycle WHERE name=?1", [name])?;
    }
    for entry in &config.archived_channels {
        match state_of(tx, entry)?.as_str() {
            "active" => archive(tx, &entry.name, cutoff)?,
            "archived" => {}
            _ => anyhow::bail!("channel {} cannot be archived", entry.name),
        }
    }
    let mut restored = BTreeSet::new();
    for entry in &config.restore_channels {
        match state_of(tx, entry)?.as_str() {
            "archived" => {
                tx.execute(
                    "UPDATE channel_lifecycle SET state='active' WHERE name=?1",
                    [&entry.name],
                )?;
                restored.insert(entry.name.as_str());
            }
            "active" => {}
            _ => anyhow::bail!("channel {} cannot be restored", entry.name),
        }
    }
    for entry in &config.purge_archived_channels {
        match state_of(tx, entry)?.as_str() {
            "archived" => {
                purge(tx, std::slice::from_ref(&entry.name))?;
                tx.execute(
                    "UPDATE channel_lifecycle SET state='purged' WHERE name=?1",
                    [&entry.name],
                )?;
            }
            "purged" => {}
            _ => anyhow::bail!("channel {} must be archived before purge", entry.name),
        }
    }

    let archived = config
        .archived_channels
        .iter()
        .map(|entry| entry.name.as_str())
        .collect::<BTreeSet<_>>();
    let mut query = tx.prepare("SELECT name FROM channel_lifecycle WHERE state='archived'")?;
    for name in query.query_map([], |row| row.get::<_, String>(0))? {
        let name = name?;
        ensure!(
            archived.contains(name.as_str()),
            "missing lifecycle intent for archived channel {name}"
        );
    }
    for channel in &config.channels {
        let key = fold(&channel.name);
        create(tx, &key)?;
        tx.execute(
            "INSERT OR IGNORE INTO channels(name,moderated) VALUES (?1,?2)",
            params![&key, channel.moderated],
        )?;
        if !import_legacy {
            let restoring = restored.contains(key.as_str());
            if created.contains(&key) || restoring {
                channel_access::initialize(tx, config, channel, &key, restoring)?;
            } else {
                channel_access::reconcile_founder(tx, config, channel, &key)?;
            }
        }
    }
    Ok(!import_legacy
        && config
            .channels
            .iter()
            .any(|channel| channel.members.is_some()))
}
