use super::{Store, now};
use crate::upload::{Outcome, Preparation, Reservation, Scope, canonical_uuid, valid_digest};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::HashSet;
use uuid::Uuid;

const PER_ACCOUNT: i64 = 64;
const GLOBAL: i64 = 4096;

pub(super) fn migrate(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "CREATE TABLE upload_store (slot INTEGER PRIMARY KEY CHECK(slot=1), id TEXT NOT NULL);
         CREATE TABLE upload_intents (
            artifact TEXT PRIMARY KEY, upload TEXT NOT NULL, account TEXT NOT NULL,
            channel TEXT NOT NULL, incarnation TEXT NOT NULL, staged INTEGER NOT NULL,
            filename TEXT NOT NULL, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL,
            UNIQUE(account, upload)
         );
         CREATE INDEX upload_intents_channel ON upload_intents(channel);
         ALTER TABLE staged ADD COLUMN upload TEXT;
         ALTER TABLE staged ADD COLUMN incarnation TEXT;
         CREATE UNIQUE INDEX staged_upload ON staged(account,upload) WHERE upload IS NOT NULL;
         ALTER TABLE artifacts ADD COLUMN upload TEXT;
         ALTER TABLE artifacts ADD COLUMN incarnation TEXT;
         ALTER TABLE artifacts ADD COLUMN upload_staged INTEGER;
         ALTER TABLE artifacts ADD COLUMN upload_sha256 TEXT;
         ALTER TABLE artifacts ADD COLUMN upload_url TEXT;
         CREATE UNIQUE INDEX artifacts_upload ON artifacts(account,upload) WHERE upload IS NOT NULL;",
    )?;
    tx.execute(
        "INSERT INTO upload_store(slot,id) VALUES (1,?1)",
        [Uuid::new_v4().to_string()],
    )?;
    Ok(())
}

pub(super) fn identity(db: &Connection) -> Result<String> {
    let id: String = db.query_row("SELECT id FROM upload_store WHERE slot=1", [], |row| {
        row.get(0)
    })?;
    ensure!(canonical_uuid(&id), "invalid upload store identity");
    Ok(id)
}

#[derive(Debug)]
pub(crate) enum Location {
    Open,
    Stage,
    Published { msgid: String, url: Option<String> },
}

#[derive(Debug)]
pub(crate) struct UploadRow {
    pub scope: Scope,
    pub incarnation: String,
    pub filename: String,
    pub bytes: usize,
    pub sha256: String,
    pub expired: bool,
    pub location: Location,
}

impl UploadRow {
    pub fn matches(&self, scope: &Scope, reservation: &Reservation) -> bool {
        &self.scope == scope && self.incarnation == reservation.incarnation
    }

    pub fn outcome(self, artifact: &str) -> Result<Outcome> {
        let (msgid, url, staged) = match self.location {
            Location::Open => anyhow::bail!("open upload has no receipt"),
            Location::Stage => (None, None, Some(true)),
            Location::Published { msgid, url } => (Some(msgid), url, None),
        };
        Ok(Outcome::Stored {
            id: artifact.into(),
            bytes: self.bytes,
            sha256: self.sha256,
            url,
            msgid,
            staged,
        })
    }
}

/// Checked inside the transaction that creates the corresponding file.
pub(super) fn consume(db: &Connection, scope: &Scope, reservation: &Reservation) -> Result<()> {
    ensure!(
        db.execute(
            "DELETE FROM upload_intents WHERE account=?1 AND upload=?2 AND artifact=?3
             AND channel=?4 AND incarnation=?5 AND staged=?6",
            params![
                scope.account,
                reservation.upload,
                reservation.artifact,
                scope.channel,
                reservation.incarnation,
                scope.staged
            ],
        )? == 1,
        "upload intent is no longer open"
    );
    Ok(())
}

impl Store {
    pub(crate) fn reserve_upload(
        &mut self,
        scope: &Scope,
        request: &Preparation,
        incarnation: String,
        busy: &HashSet<String>,
    ) -> Result<Option<Reservation>> {
        let tx = self.db.transaction()?;
        let occupied = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM upload_intents WHERE account=?1 AND upload=?2
             UNION ALL SELECT 1 FROM staged WHERE account=?1 AND upload=?2
             UNION ALL SELECT 1 FROM artifacts WHERE account=?1 AND upload=?2)",
            params![scope.account, request.upload],
            |row| row.get::<_, bool>(0),
        )?;
        ensure!(!occupied, "upload ID already in use");
        if !free_slot(&tx, Some(&scope.account), PER_ACCOUNT, busy)?
            || !free_slot(&tx, None, GLOBAL, busy)?
        {
            return Ok(None);
        }
        let artifact = Uuid::new_v4().to_string();
        ensure!(
            !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifacts WHERE id=?1
                 UNION ALL SELECT 1 FROM staged WHERE id=?1)",
                [&artifact],
                |row| row.get::<_, bool>(0),
            )?,
            "artifact ID collision"
        );
        tx.execute(
            "INSERT INTO upload_intents(artifact,upload,account,channel,incarnation,staged,filename,bytes,sha256)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![artifact, request.upload, scope.account, scope.channel, incarnation,
                scope.staged, request.filename, request.bytes as i64, request.sha256],
        )?;
        tx.commit()?;
        Ok(Some(Reservation {
            upload: request.upload.clone(),
            artifact,
            store: self.upload_store.clone(),
            incarnation,
        }))
    }

    pub(crate) fn upload_row(&self, account: &str, key: &Reservation) -> Result<Option<UploadRow>> {
        lookup(&self.db, account, key, &self.cutoff())
    }

    /// The actor applies visibility to the unfiltered owner's row first. The
    /// close/expiry decision is then repeated under the effect transaction.
    pub(crate) fn resolve_upload(&mut self, scope: &Scope, key: &Reservation) -> Result<Outcome> {
        let cutoff = self.cutoff();
        let tx = self.db.transaction()?;
        let outcome = match lookup(&tx, &scope.account, key, &cutoff)? {
            None => Outcome::NotStored,
            Some(row) => {
                ensure!(row.matches(scope, key), "upload receipt binding mismatch");
                match row.location {
                    Location::Open => {
                        consume(&tx, scope, key)?;
                        Outcome::NotStored
                    }
                    _ if row.expired => {
                        let sql = match row.location {
                            Location::Stage => "DELETE FROM staged WHERE id=?1",
                            _ => "DELETE FROM artifacts WHERE id=?1",
                        };
                        ensure!(
                            tx.execute(sql, [&key.artifact])? == 1,
                            "upload expiry changed"
                        );
                        Outcome::NotStored
                    }
                    _ => row.outcome(&key.artifact)?,
                }
            }
        };
        tx.commit()?;
        Ok(outcome)
    }
}

fn free_slot(
    tx: &Transaction<'_>,
    account: Option<&str>,
    cap: i64,
    busy: &HashSet<String>,
) -> Result<bool> {
    let count = if let Some(account) = account {
        tx.query_row(
            "SELECT COUNT(*) FROM upload_intents WHERE account=?1",
            [account],
            |row| row.get::<_, i64>(0),
        )?
    } else {
        tx.query_row("SELECT COUNT(*) FROM upload_intents", [], |row| {
            row.get::<_, i64>(0)
        })?
    };
    if count < cap {
        return Ok(true);
    }
    let mut statement = tx.prepare(
        "SELECT artifact FROM upload_intents WHERE (?1 IS NULL OR account=?1) ORDER BY rowid",
    )?;
    let rows = statement.query_map([account], |row| row.get::<_, String>(0))?;
    for id in rows {
        let id = id?;
        if !busy.contains(&id) {
            tx.execute("DELETE FROM upload_intents WHERE artifact=?1", [&id])?;
            return Ok(true);
        }
    }
    Ok(false)
}

// Scope and visibility must never filter out an owned row before validation.
// Never query other owners to tell a foreign identifier from an empty key.
fn lookup(
    db: &Connection,
    account: &str,
    key: &Reservation,
    cutoff: &str,
) -> Result<Option<UploadRow>> {
    let mut statement = db.prepare_cached(
        "SELECT channel,incarnation,staged,filename,bytes,sha256,0,0,NULL,NULL,1
         FROM upload_intents WHERE account=?1 AND upload=?2 AND artifact=?3
         UNION ALL
         SELECT channel,incarnation,1,filename,bytes,sha256,expires<?4,1,NULL,NULL,bytes=length(data)
         FROM staged WHERE account=?1 AND upload=?2 AND id=?3
         UNION ALL
         SELECT channel,incarnation,upload_staged,filename,length(data),upload_sha256,
                protected=0 AND time<?5,2,msgid,upload_url,1
         FROM artifacts WHERE account=?1 AND upload=?2 AND id=?3",
    )?;
    let mut rows = statement.query(params![account, key.upload, key.artifact, now(), cutoff])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    ensure!(row.get::<_, bool>(10)?, "invalid stored staged size");
    let record = UploadRow {
        scope: Scope {
            account: account.into(),
            channel: row.get(0)?,
            staged: row.get(2)?,
        },
        incarnation: row.get(1)?,
        filename: row.get(3)?,
        bytes: usize::try_from(row.get::<_, i64>(4)?)?,
        sha256: row.get(5)?,
        expired: row.get(6)?,
        location: match row.get::<_, u8>(7)? {
            0 => Location::Open,
            1 => Location::Stage,
            _ => Location::Published {
                msgid: row.get(8)?,
                url: row.get(9)?,
            },
        },
    };
    ensure!(rows.next()?.is_none(), "conflicting upload records");
    ensure!(
        canonical_uuid(&record.incarnation)
            && crate::protocol::valid_channel(&record.scope.channel)
            && crate::attachments::valid_name(&record.filename)
            && record.bytes <= crate::upload::MAX_FILE_BYTES
            && valid_digest(&record.sha256),
        "invalid stored upload metadata"
    );
    if let Location::Published { msgid, url } = &record.location {
        ensure!(
            canonical_uuid(msgid) && url.is_some() != record.scope.staged,
            "invalid stored publication metadata"
        );
    }
    Ok(Some(record))
}

pub(super) fn committed_sequence(db: &Connection, msgid: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row("SELECT seq FROM messages WHERE id=?1", [msgid], |row| {
            row.get(0)
        })
        .optional()?)
}
