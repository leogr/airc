use crate::{config::Config, protocol::Message};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OpenFlags, Transaction, params};
use std::{collections::BTreeMap, path::Path};

mod catchup;
mod channel_access;
mod channel_lifecycle;
mod history;
mod pins;
mod system;
mod uploads;

use crate::upload::{Reservation, Scope};
pub(crate) use catchup::Departure;
pub(crate) use channel_access::VERSION as SCHEMA_VERSION;
pub(crate) use channel_access::{ChannelAccess, ChannelAccessChange, ChannelAccessRefusal};
pub use channel_access::{RemapStatus, channel_remap_status, remap_channel_grants};
pub(crate) use history::{HistoryReferenceUnavailable, HistoryVisibility, Trim, timestamp};
pub(crate) use pins::PinChange;
pub(crate) use uploads::Location;

#[cfg(test)]
pub(crate) type CheckpointObserver =
    tokio::sync::mpsc::Sender<std::collections::BTreeMap<String, Departure>>;

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum UploadCommitFault {
    LateError,
    ReconciliationError,
}

pub struct Store {
    db: Connection,
    pub(crate) upload_store: String,
    retention: usize,
    days: u32,
    pub(crate) latest_message_seq: i64,
    #[cfg(test)]
    pub(crate) checkpoint_observer: Option<CheckpointObserver>,
    #[cfg(test)]
    pub(crate) upload_commit_fault: Option<UploadCommitFault>,
}

#[derive(Debug)]
pub(crate) struct ChannelReload<T> {
    pub(crate) added: Vec<T>,
    pub(crate) access: BTreeMap<String, ChannelAccess>,
}

#[derive(Debug)]
pub(crate) enum FatalAccessState {
    Commit(rusqlite::Error),
    Rollback(rusqlite::Error),
    Identity(String),
}

impl FatalAccessState {
    pub(crate) fn check_identity(
        key: &str,
        expected: &str,
        stored: Option<&(String, String)>,
    ) -> Result<()> {
        if !stored.is_some_and(|(id, state)| id == expected && state == "active") {
            return Err(Self::Identity(key.to_owned()).into());
        }
        Ok(())
    }
}

impl std::fmt::Display for FatalAccessState {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Commit(error) => write!(
                out,
                "could not confirm the channel access transaction: {error}"
            ),
            Self::Rollback(error) => write!(
                out,
                "could not roll back the channel access transaction: {error}"
            ),
            Self::Identity(channel) => write!(
                out,
                "channel access identity disagrees with SQLite for {channel}"
            ),
        }
    }
}

impl std::error::Error for FatalAccessState {}

/// History index row: selection never decodes message bodies.
#[derive(Clone)]
pub struct Entry {
    pub seq: i64,
    pub id: String,
    pub time: String,
}

impl Entry {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: row.get(0)?,
            id: row.get(1)?,
            time: row.get(2)?,
        })
    }
}

pub struct Artifact {
    pub channel: String,
    pub filename: String,
    pub data: Vec<u8>,
}

/// A live staged artifact: stored for one account and channel, unannounced
/// and never downloadable until a message publishes it.
pub struct Staged {
    pub account: String,
    pub channel: String,
    pub filename: String,
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Debug)]
pub(crate) struct FatalUploadState(anyhow::Error);

impl std::fmt::Display for FatalUploadState {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            out,
            "could not reconcile the upload transaction: {:#}",
            self.0
        )
    }
}

impl std::error::Error for FatalUploadState {}

pub(crate) struct UploadBinding<'a> {
    pub scope: &'a Scope,
    pub key: &'a Reservation,
    pub sha256: &'a str,
    pub url: Option<&'a str>,
}

/// Owner, channel and publishing message of a retained artifact. Artifacts
/// published before schema 4 have no recorded owner or message.
pub struct Published {
    pub account: Option<String>,
    pub channel: String,
    pub msgid: Option<String>,
}

/// Why staging stored nothing.
#[derive(Debug, PartialEq, Eq)]
pub enum StageRefusal {
    /// The account's live staged count or bytes would exceed its quota.
    Account,
    /// All stored staged bytes would exceed the server-wide cap.
    Server,
}

#[derive(Clone)]
pub struct Ban {
    pub mask: String,
    pub set_by: String,
    pub set_at: i64,
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

impl Store {
    pub fn open(config: &Config) -> Result<Self> {
        let mut db = open_database(&config.database, true)?;
        check_schema(&db)?;
        configure_database(&db)?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)?;
        let (upload_store, legacy_warning) = initialize_database(&tx, config)?;
        tx.commit()?;
        if legacy_warning {
            eprintln!("{}", channel_access::LEGACY_WARNING);
        }
        let latest_message_seq = db.query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='messages'),0)",
            [],
            |row| row.get(0),
        )?;
        Ok(Self {
            db,
            upload_store,
            latest_message_seq,
            retention: config.limits.history_per_channel,
            days: config.limits.history_days,
            #[cfg(test)]
            checkpoint_observer: None,
            #[cfg(test)]
            upload_commit_fault: None,
        })
    }

    pub fn channel(&self, name: &str) -> Result<(bool, String)> {
        channel_row(&self.db, name)
    }

    pub fn channel_status(&self, name: &str) -> Result<Option<(String, String)>> {
        channel_lifecycle::status(&self.db, name)
    }

    pub(crate) fn channel_access(&self, key: &str) -> Result<ChannelAccess> {
        channel_access::load(&self.db, key)
    }

    /// Apply lifecycle, reconcile account state and prepare live additions in
    /// the same transaction. The caller publishes the additions after commit.
    pub(crate) fn change_channels<T>(
        &mut self,
        config: &Config,
        added: &[crate::config::Channel],
        ban_limit: usize,
        mut load: impl FnMut(&crate::config::Channel, (bool, String), Vec<Ban>) -> Result<T>,
    ) -> Result<ChannelReload<T>> {
        let cutoff = self.cutoff();
        let tx = self.db.transaction()?;
        channel_access::validate(&tx)?;
        let legacy_warning = channel_lifecycle::apply(&tx, config, &cutoff, false)?;
        channel_access::validate(&tx)?;
        channel_access::prune_accounts(&tx, config)?;
        let access = config
            .channels
            .iter()
            .map(|channel| {
                let key = crate::protocol::fold(&channel.name);
                let access = channel_access::load(&tx, &key)?;
                access.require_eligible_grantee(channel)?;
                Ok((key, access))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        // Closing channels cease to exist in the actor. Their cascade
        // signals do not belong to a future live incarnation.
        pins::take_removals(&tx)?;
        let mut loaded = Vec::with_capacity(added.len());
        for channel in added {
            let key = crate::protocol::fold(&channel.name);
            loaded.push(load(
                channel,
                channel_row(&tx, &key)?,
                bans(&tx, &key, ban_limit)?,
            )?);
        }
        tx.commit().map_err(FatalAccessState::Commit)?;
        if legacy_warning {
            eprintln!("{}", channel_access::LEGACY_WARNING);
        }
        Ok(ChannelReload {
            added: loaded,
            access,
        })
    }

    pub(crate) fn change_channel_access(
        &mut self,
        key: &str,
        incarnation: &str,
        channel: &crate::config::Channel,
        managed: bool,
        change: ChannelAccessChange<'_>,
    ) -> Result<Option<ChannelAccess>> {
        let tx = self.db.transaction()?;
        let result = (|| {
            FatalAccessState::check_identity(
                key,
                incarnation,
                channel_lifecycle::status(&tx, key)?.as_ref(),
            )?;
            let changed = match change {
                ChannelAccessChange::InviteOnly(enabled) => tx.execute(
                    "UPDATE channels SET invite_only=?2 WHERE name=?1 AND invite_only!=?2",
                    params![key, enabled],
                )?,
                ChannelAccessChange::CloseKeeping { accounts, setter } => {
                    let mut changed = 0;
                    for account in accounts {
                        changed +=
                            channel_access::write_grant(&tx, key, account, setter, None, false)?;
                    }
                    changed
                        + tx.execute(
                            "UPDATE channels SET invite_only=1 WHERE name=?1 AND invite_only=0",
                            [key],
                        )?
                }
                ChannelAccessChange::Grant {
                    account,
                    setter,
                    invited_by,
                    refresh_offer,
                } => channel_access::write_grant(
                    &tx,
                    key,
                    account,
                    setter,
                    invited_by,
                    refresh_offer,
                )?,
                ChannelAccessChange::Revoke(account) => {
                    if managed
                        && tx.query_row(
                            "SELECT founder IS ?2 FROM channels WHERE name=?1",
                            params![key, account],
                            |row| row.get::<_, bool>(0),
                        )?
                    {
                        return Err(ChannelAccessRefusal::ManagedFounder.into());
                    }
                    tx.execute(
                        "DELETE FROM channel_invites WHERE channel=?1 AND account=?2",
                        params![key, account],
                    )?
                }
            };
            if changed == 0 {
                return Ok(None);
            }
            let updated = channel_access::load(&tx, key)?;
            updated
                .require_eligible_grantee(channel)
                .map_err(|refusal| match change {
                    ChannelAccessChange::Revoke(account) => {
                        ChannelAccessRefusal::LastEligibleGrant {
                            can_grant_successor: channel
                                .operators
                                .iter()
                                .any(|eligible| eligible != account),
                        }
                    }
                    _ => refusal,
                })?;
            match change {
                ChannelAccessChange::InviteOnly(true)
                | ChannelAccessChange::CloseKeeping { .. } => {
                    channel_access::discard_ungranted_uploads(&tx, key, None)?
                }
                ChannelAccessChange::Revoke(account) => {
                    channel_access::discard_ungranted_uploads(&tx, key, Some(account))?
                }
                _ => {}
            }
            Ok(Some(updated))
        })();
        Self::finish_access_change(tx, result)
    }

    pub(crate) fn visit_channel_grants(
        &self,
        key: &str,
        visit: impl FnMut(&str, bool) -> Result<bool>,
    ) -> Result<bool> {
        channel_access::visit_grants(&self.db, key, visit)
    }

    pub(crate) fn has_pending_invite(&self, key: &str, account: &str) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM channel_invites WHERE channel=?1 AND account=?2 AND pending=1)",
            params![key, account],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn pending_invites(&self, account: &str) -> Result<Vec<(String, Option<String>)>> {
        channel_access::pending_invites(&self.db, account)
    }

    pub(crate) fn clear_pending_invite(
        &mut self,
        key: &str,
        incarnation: &str,
        account: &str,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        let result = (|| {
            FatalAccessState::check_identity(
                key,
                incarnation,
                channel_lifecycle::status(&tx, key)?.as_ref(),
            )?;
            let changed = tx.execute(
                "UPDATE channel_invites SET pending=0, invited_by=NULL
                 WHERE account=?1 AND channel=?2 AND pending=1",
                params![account, key],
            )?;
            Ok((changed != 0).then_some(()))
        })();
        Self::finish_access_change(tx, result).map(|_| ())
    }

    fn finish_access_change<T>(
        tx: rusqlite::Transaction<'_>,
        result: Result<Option<T>>,
    ) -> Result<Option<T>> {
        if result.as_ref().is_ok_and(Option::is_some) {
            tx.commit().map_err(FatalAccessState::Commit)?;
        } else {
            tx.rollback().map_err(FatalAccessState::Rollback)?;
        }
        result
    }
}

fn open_database(path: &Path, create: bool) -> Result<Connection> {
    match require_database_file(path) {
        Ok(()) => {}
        Err(error)
            if create
                && error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            crate::config::write_private(path, b"")?;
        }
        Err(error) => return Err(error),
    }
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(db)
}

fn require_database_file(path: &Path) -> Result<()> {
    ensure!(
        std::fs::symlink_metadata(path)?.is_file(),
        "database must be a regular file"
    );
    Ok(())
}

fn check_schema(db: &Connection) -> Result<i64> {
    let version = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(
        version <= channel_access::VERSION,
        "database schema is newer than this binary"
    );
    ensure!(version >= 0, "database schema version is invalid");
    Ok(version)
}

fn configure_database(db: &Connection) -> Result<()> {
    db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")?;
    Ok(())
}

fn database_is_empty(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*')",
        [],
        |row| row.get(0),
    )?)
}

fn initialize_database(tx: &Transaction<'_>, config: &Config) -> Result<(String, bool)> {
    let version = check_schema(tx)?;
    let fresh = version == 0 && database_is_empty(tx)?;
    let import_legacy = version < channel_access::VERSION
        && (!fresh
            || config
                .channels
                .iter()
                .any(|channel| channel.members.is_some()));
    // Version 3 adds no columns: it marks rows that may hold multiline text,
    // which older binaries cannot replay, so they refuse the database.
    // Version 4 adds staged artifacts and artifact owner/message columns.
    tx.execute_batch("CREATE TABLE IF NOT EXISTS messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, channel TEXT NOT NULL, time TEXT NOT NULL, message TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS messages_channel ON messages(channel, seq);
            CREATE TABLE IF NOT EXISTS channels (name TEXT PRIMARY KEY, moderated INTEGER NOT NULL, topic TEXT NOT NULL DEFAULT '');
            CREATE TABLE IF NOT EXISTS artifacts (id TEXT PRIMARY KEY, channel TEXT NOT NULL, filename TEXT NOT NULL, data BLOB NOT NULL, time TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS artifacts_channel ON artifacts(channel, time);
            CREATE TABLE IF NOT EXISTS bans (channel TEXT NOT NULL REFERENCES channels(name), mask TEXT NOT NULL, set_by TEXT NOT NULL, set_at INTEGER NOT NULL, PRIMARY KEY(channel, mask));
            CREATE TABLE IF NOT EXISTS staged (id TEXT PRIMARY KEY, account TEXT NOT NULL, channel TEXT NOT NULL, filename TEXT NOT NULL, sha256 TEXT NOT NULL, bytes INTEGER NOT NULL, data BLOB NOT NULL, expires TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS staged_account ON staged(account, expires);")?;
    if version < 4 {
        tx.execute_batch(
            "ALTER TABLE artifacts ADD COLUMN account TEXT;
                ALTER TABLE artifacts ADD COLUMN msgid TEXT;",
        )?;
    }
    // Version 5 adds shared pins with foreign keys to the originals.
    pins::install(tx)?;
    if version < 6 {
        channel_lifecycle::migrate(tx)?;
    }
    history::install(tx)?;
    if version < 7 {
        system::migrate(tx)?;
    }
    if version < 8 {
        catchup::migrate(tx)?;
    }
    if version < 9 {
        catchup::install_checkpoints(tx)?;
    }
    if version < 10 {
        system::migrate_shared_id(tx)?;
    }
    catchup::recover_checkpoints(tx)?;
    if version < 11 {
        uploads::migrate(tx)?;
    }
    if version < channel_access::VERSION {
        channel_access::migrate(tx)?;
    }
    channel_access::validate(tx)?;
    let upload_store = uploads::identity(tx)?;
    // Expired staged rows never become visible; drop them with their bytes.
    tx.execute("DELETE FROM staged WHERE expires < ?1", [now()])?;
    // Startup honors the same explicit deletion intent as reload, so a
    // crash before or after a reload commit converges; repeating it is
    // harmless. Configured channels are never listed (validated).
    let legacy_warning = channel_lifecycle::apply(
        tx,
        config,
        &history_cutoff(config.limits.history_days),
        import_legacy,
    )?;
    if import_legacy {
        channel_access::import_legacy(tx, config)?;
    }
    channel_access::validate(tx)?;
    channel_access::prune_accounts(tx, config)?;
    for channel in &config.channels {
        channel_access::load(tx, &crate::protocol::fold(&channel.name))?
            .require_eligible_grantee(channel)?;
    }
    pins::take_removals(tx)?;
    tx.pragma_update(None, "user_version", channel_access::VERSION)?;
    Ok((upload_store, legacy_warning))
}

impl Store {
    /// Execute fixture SQL and inject store failures in tests.
    #[cfg(test)]
    pub(crate) fn execute_for_test(&self, sql: &str) -> Result<()> {
        self.db.execute_batch(sql)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn invite_for_test(
        &self,
        key: &str,
        account: &str,
    ) -> Result<Option<(bool, Option<String>)>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .db
            .query_row(
                "SELECT pending,invited_by FROM channel_invites WHERE channel=?1 AND account=?2",
                params![key, account],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    /// Stored messages, artifacts, staged artifacts, bans and channel rows of
    /// one folded channel, for deletion tests only.
    #[cfg(test)]
    pub(crate) fn rows_for_test(&self, channel: &str) -> [i64; 5] {
        let count = |sql: &str| self.db.query_row(sql, [channel], |r| r.get(0)).unwrap();
        [
            count("SELECT COUNT(*) FROM messages WHERE channel=?1"),
            count("SELECT COUNT(*) FROM artifacts WHERE channel=?1"),
            count("SELECT COUNT(*) FROM staged WHERE channel=?1"),
            count("SELECT COUNT(*) FROM bans WHERE channel=?1"),
            count("SELECT COUNT(*) FROM channels WHERE name=?1"),
        ]
    }

    pub fn set_channel(&self, name: &str, moderated: bool, topic: &str) -> Result<()> {
        self.db.execute(
            "UPDATE channels SET moderated=?2, topic=?3 WHERE name=?1",
            params![name, moderated, topic],
        )?;
        Ok(())
    }

    pub fn bans(&self, channel: &str, limit: usize) -> Result<Vec<Ban>> {
        bans(&self.db, channel, limit)
    }

    pub fn add_ban(&self, channel: &str, ban: &Ban) -> Result<()> {
        self.db.execute(
            "INSERT INTO bans(channel,mask,set_by,set_at) VALUES (?1,?2,?3,?4)",
            params![channel, ban.mask, ban.set_by, ban.set_at],
        )?;
        Ok(())
    }

    pub fn remove_ban(&self, channel: &str, mask: &str) -> Result<()> {
        self.db.execute(
            "DELETE FROM bans WHERE channel=?1 AND mask=?2",
            params![channel, mask],
        )?;
        Ok(())
    }

    fn cutoff(&self) -> String {
        history_cutoff(self.days)
    }

    pub fn append(
        &mut self,
        channel: &str,
        message: &mut Message,
        artifact: Option<(&str, &str, &[u8], usize)>,
    ) -> Result<Vec<String>> {
        self.commit(channel, message, artifact, None, None)
    }

    /// Append one message and publish its staged artifacts, in order, in the
    /// same transaction. Any failure stores nothing and leaves them staged.
    pub fn publish(
        &mut self,
        channel: &str,
        message: &mut Message,
        staged: &[String],
        keep: usize,
    ) -> Result<Vec<String>> {
        self.commit(channel, message, None, Some((staged, keep)), None)
    }

    pub(crate) fn append_upload(
        &mut self,
        message: &mut Message,
        artifact: (&str, &[u8], usize),
        binding: &UploadBinding<'_>,
    ) -> Result<Vec<String>> {
        let (filename, data, keep) = artifact;
        self.commit(
            &binding.scope.channel,
            message,
            Some((&binding.key.artifact, filename, data, keep)),
            None,
            Some(binding),
        )
    }

    pub(crate) fn restore_upload_autocommit(&self) -> Result<()> {
        if !self.db.is_autocommit() {
            self.db.execute_batch("ROLLBACK")?;
        }
        ensure!(
            self.db.is_autocommit(),
            "upload transaction could not be rolled back"
        );
        Ok(())
    }

    fn commit(
        &mut self,
        channel: &str,
        message: &mut Message,
        artifact: Option<(&str, &str, &[u8], usize)>,
        staged: Option<(&[String], usize)>,
        binding: Option<&UploadBinding<'_>>,
    ) -> Result<Vec<String>> {
        let id = uuid::Uuid::new_v4().to_string();
        let time = now();
        message.tags.insert("msgid".into(), id.clone());
        message.tags.insert("time".into(), time.clone());
        let account = message.tags.get("account").cloned();
        let cutoff = self.cutoff();
        let tx = self.db.transaction()?;
        system::ensure_unused_shared_id(&tx, &id)?;
        tx.execute(
            "INSERT INTO messages(id,channel,time,message) VALUES (?1,?2,?3,?4)",
            params![id, channel, time, serde_json::to_string(message)?],
        )?;
        let message_seq = tx.last_insert_rowid();
        system::prune_kind(&tx, channel, false, self.retention, &cutoff)?;
        let mut keep = None;
        if let Some((artifact, filename, data, limit)) = artifact {
            if let Some(binding) = binding {
                uploads::consume(&tx, binding.scope, binding.key)?;
            }
            tx.execute(
                "INSERT INTO artifacts(id,channel,filename,data,time,account,msgid,upload,incarnation,upload_staged,upload_sha256,upload_url)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![artifact, channel, filename, data, time, account, id,
                    binding.map(|b| &b.key.upload), binding.map(|b| &b.key.incarnation),
                    binding.map(|b| b.scope.staged), binding.map(|b| b.sha256),
                    binding.and_then(|b| b.url)],
            )?;
            keep = Some(limit);
        }
        if let Some((staged, limit)) = staged {
            for artifact in staged {
                let moved = tx.execute(
                    "INSERT INTO artifacts(id,channel,filename,data,time,account,msgid,upload,incarnation,upload_staged,upload_sha256)
                     SELECT id,channel,filename,data,?2,account,?3,upload,incarnation,
                            CASE WHEN upload IS NOT NULL THEN 1 END,
                            CASE WHEN upload IS NOT NULL THEN sha256 END
                     FROM staged WHERE id=?1 AND channel=?4 AND account=?5 AND expires>=?2",
                    params![artifact, time, id, channel, account],
                )?;
                ensure!(moved == 1, "staged artifact is no longer available");
                tx.execute("DELETE FROM staged WHERE id=?1", [artifact])?;
            }
            keep = Some(limit);
        }
        if let Some(keep) = keep {
            tx.execute("DELETE FROM artifacts WHERE channel=?1 AND protected=0 AND (time < ?2 OR id NOT IN (SELECT id FROM artifacts WHERE channel=?1 AND protected=0 ORDER BY rowid DESC LIMIT ?3))", params![channel,cutoff,keep as i64])?;
        }
        let pruned = pins::take_removals(&tx)?;
        let commit = tx.commit();
        #[cfg(test)]
        let fault = binding.and_then(|_| self.upload_commit_fault.take());
        #[cfg(test)]
        let commit = if commit.is_ok() && fault.is_some() {
            Err(rusqlite::Error::ExecuteReturnedResults)
        } else {
            commit
        };
        if let Err(error) = commit {
            let Some(binding) = binding else {
                return Err(error.into());
            };
            let reconciled = (|| {
                self.restore_upload_autocommit()?;
                #[cfg(test)]
                if matches!(fault, Some(UploadCommitFault::ReconciliationError)) {
                    anyhow::bail!("injected upload reconciliation failure");
                }
                let row = self
                    .upload_row(&binding.scope.account, binding.key)?
                    .ok_or_else(|| {
                        anyhow::anyhow!("upload intent and receipt both missing after commit")
                    })?;
                match row.location {
                    Location::Open => Ok(false),
                    Location::Published { msgid, .. } if msgid == id => {
                        ensure!(
                            uploads::committed_sequence(&self.db, &id)? == Some(message_seq),
                            "committed upload is missing its announcement"
                        );
                        Ok(true)
                    }
                    _ => anyhow::bail!("unexpected upload state after commit"),
                }
            })()
            .map_err(FatalUploadState)?;
            if !reconciled {
                return Err(error.into());
            }
        }
        self.latest_message_seq = message_seq;
        Ok(pruned)
    }

    /// Delete at most `limit` expired staged rows, bytes included.
    pub fn sweep_staged(&self, limit: usize) -> Result<usize> {
        Ok(self.db.execute(
            "DELETE FROM staged WHERE id IN (SELECT id FROM staged WHERE expires < ?1 LIMIT ?2)",
            params![now(), limit as i64],
        )?)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage(
        &mut self,
        id: &str,
        account: &str,
        channel: &str,
        filename: &str,
        sha256: &str,
        data: &[u8],
        account_bytes: usize,
    ) -> Result<std::result::Result<(), StageRefusal>> {
        self.stage_inner(
            id,
            account,
            channel,
            filename,
            sha256,
            data,
            account_bytes,
            None,
        )
    }

    pub(crate) fn stage_upload(
        &mut self,
        filename: &str,
        data: &[u8],
        account_bytes: usize,
        binding: &UploadBinding<'_>,
    ) -> Result<std::result::Result<(), StageRefusal>> {
        self.stage_inner(
            &binding.key.artifact,
            &binding.scope.account,
            &binding.scope.channel,
            filename,
            binding.sha256,
            data,
            account_bytes,
            Some(binding),
        )
    }

    /// Quotas count live rows per account and every stored row server-wide.
    #[allow(clippy::too_many_arguments)]
    fn stage_inner(
        &mut self,
        id: &str,
        account: &str,
        channel: &str,
        filename: &str,
        sha256: &str,
        data: &[u8],
        account_bytes: usize,
        binding: Option<&UploadBinding<'_>>,
    ) -> Result<std::result::Result<(), StageRefusal>> {
        use crate::attachments::{STAGE_TTL_SECONDS, STAGED_PER_ACCOUNT, STAGED_TOTAL_BYTES};
        self.sweep_staged(crate::attachments::SWEEP_LIMIT)?;
        let time = now();
        let expires = (chrono::Utc::now() + chrono::Duration::seconds(STAGE_TTL_SECONDS))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let tx = self.db.transaction()?;
        let (count, bytes): (i64, i64) = tx.query_row(
            "SELECT COUNT(*), COALESCE(SUM(bytes),0) FROM staged WHERE account=?1 AND expires>=?2",
            params![account, time],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if count as usize >= STAGED_PER_ACCOUNT || bytes as usize + data.len() > account_bytes {
            return Ok(Err(StageRefusal::Account));
        }
        let total: i64 = tx.query_row("SELECT COALESCE(SUM(bytes),0) FROM staged", [], |r| {
            r.get(0)
        })?;
        if total as usize + data.len() > STAGED_TOTAL_BYTES {
            return Ok(Err(StageRefusal::Server));
        }
        if let Some(binding) = binding {
            uploads::consume(&tx, binding.scope, binding.key)?;
        }
        tx.execute(
            "INSERT INTO staged(id,account,channel,filename,sha256,bytes,data,expires,upload,incarnation)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![id, account, channel, filename, sha256, data.len() as i64, data, expires,
                    binding.map(|b| &b.key.upload), binding.map(|b| &b.key.incarnation)],
        )?;
        if let Err(error) = tx.commit() {
            let Some(binding) = binding else {
                return Err(error.into());
            };
            let reconciled = (|| {
                self.restore_upload_autocommit()?;
                let row = self.upload_row(account, binding.key)?.ok_or_else(|| {
                    anyhow::anyhow!("upload intent and receipt both missing after staging")
                })?;
                match row.location {
                    Location::Open => Ok(false),
                    Location::Stage => Ok(true),
                    Location::Published { .. } => {
                        anyhow::bail!("unexpected staged upload state after commit")
                    }
                }
            })()
            .map_err(FatalUploadState)?;
            if !reconciled {
                return Err(error.into());
            }
        }
        Ok(Ok(()))
    }

    /// A live staged row; an expired one reads as absent even before a sweep.
    pub fn staged(&self, id: &str) -> Result<Option<Staged>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .db
            .query_row(
                "SELECT account,channel,filename,sha256,bytes FROM staged WHERE id=?1 AND expires>=?2",
                params![id, now()],
                |r| {
                    Ok(Staged {
                        account: r.get(0)?,
                        channel: r.get(1)?,
                        filename: r.get(2)?,
                        sha256: r.get(3)?,
                        bytes: r.get::<_, i64>(4)? as u64,
                    })
                },
            )
            .optional()?)
    }

    /// Owner and message of a retained artifact, for consumed-ID refusals.
    pub fn published(&self, id: &str) -> Result<Option<Published>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .db
            .query_row(
                "SELECT account,channel,msgid FROM artifacts WHERE id=?1 AND (protected=1 OR time>=?2)",
                params![id, self.cutoff()],
                |r| {
                    Ok(Published {
                        account: r.get(0)?,
                        channel: r.get(1)?,
                        msgid: r.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    /// Full retained history index for store and actor assertions.
    #[cfg(test)]
    pub fn history(&self, channel: &str) -> Result<Vec<Entry>> {
        self.history_rows(
            "SELECT seq,COALESCE(system_id,id),time FROM messages INDEXED BY messages_channel
             WHERE channel=?1 AND (protected=1 OR time>=?2) ORDER BY seq",
            params![channel, self.cutoff()],
        )
    }

    /// The newest retained rows, in the same sequence order as `history`.
    /// The sequence index supplies the order so LIMIT can stop the scan early.
    pub(crate) fn latest_history(
        &self,
        channel: &str,
        limit: usize,
        visibility: HistoryVisibility,
    ) -> Result<Vec<Entry>> {
        let index = visibility.sequence_index();
        let filter = visibility.filter();
        let mut rows = self.history_rows(
            &format!(
                "SELECT seq,COALESCE(system_id,id),time FROM messages INDEXED BY {index}
             WHERE channel=?1 AND (protected=1 OR time>=?2){filter} ORDER BY seq DESC LIMIT ?3"
            ),
            params![channel, self.cutoff(), limit as i64],
        )?;
        rows.reverse();
        Ok(rows)
    }

    fn history_rows(&self, sql: &str, args: impl rusqlite::Params) -> Result<Vec<Entry>> {
        let mut stmt = self.db.prepare(sql)?;
        let rows = stmt.query_map(args, Entry::from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Decode only the selected (page-bounded) history messages.
    pub fn messages(&self, entries: &[Entry]) -> Result<Vec<Message>> {
        let mut stmt = self
            .db
            .prepare("SELECT message FROM messages WHERE seq=?1")?;
        entries
            .iter()
            .map(|e| {
                let message: String = stmt.query_row([e.seq], |r| r.get(0))?;
                Ok(serde_json::from_str(&message)?)
            })
            .collect()
    }

    pub fn artifact(&self, id: &str) -> Result<Option<Artifact>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .db
            .query_row(
                "SELECT channel,filename,data FROM artifacts WHERE id=?1 AND (protected=1 OR time>=?2)",
                params![id, self.cutoff()],
                |r| {
                    Ok(Artifact {
                        channel: r.get(0)?,
                        filename: r.get(1)?,
                        data: r.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn prune(&mut self) -> Result<Vec<String>> {
        let cutoff = self.cutoff();
        let tx = self.db.transaction()?;
        tx.execute(
            "DELETE FROM messages WHERE protected=0 AND time < ?1",
            [&cutoff],
        )?;
        tx.execute(
            "DELETE FROM artifacts WHERE protected=0 AND time < ?1",
            [&cutoff],
        )?;
        tx.execute("DELETE FROM staged WHERE expires < ?1", [now()])?;
        let pruned = pins::take_removals(&tx)?;
        tx.commit()?;
        Ok(pruned)
    }
}

fn history_cutoff(days: u32) -> String {
    (chrono::Utc::now() - chrono::Duration::days(days.into()))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn channel_row(db: &Connection, name: &str) -> Result<(bool, String)> {
    Ok(db.query_row(
        "SELECT moderated, topic FROM channels WHERE name=?1",
        [name],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

fn bans(db: &Connection, channel: &str, limit: usize) -> Result<Vec<Ban>> {
    let mut statement =
        db.prepare("SELECT mask,set_by,set_at FROM bans WHERE channel=?1 ORDER BY mask LIMIT ?2")?;
    let rows = statement.query_map(params![channel, (limit + 1) as i64], |r| {
        Ok(Ban {
            mask: r.get(0)?,
            set_by: r.get(1)?,
            set_at: r.get(2)?,
        })
    })?;
    let bans = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(bans.len() <= limit, "stored channel ban list exceeds limit");
    Ok(bans)
}

/// Delete every stored row of each named channel: messages, published and
/// staged artifacts, bans, topic and moderation. Only explicit deletion
/// intent reaches this; a channel merely absent from the configuration keeps
/// its rows. This is logical deletion, not secure erasure.
fn purge(db: &Connection, names: &[String]) -> Result<()> {
    for name in names {
        let key = crate::protocol::fold(name);
        for table in ["messages", "artifacts", "staged", "bans", "upload_intents"] {
            db.execute(&format!("DELETE FROM {table} WHERE channel=?1"), [&key])?;
        }
        db.execute("DELETE FROM channels WHERE name=?1", [&key])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        attachments::{STAGED_PER_ACCOUNT, STAGED_TOTAL_BYTES},
        config::{Limits, token_hash},
    };

    fn open(dir: &std::path::Path) -> Store {
        Store::open(&config(dir)).unwrap()
    }

    #[test]
    fn archive_inventory_accepts_the_channel_after_1024_archives() {
        use crate::config::{Channel, ChannelIdentity, MAX_REMOVED_CHANNELS};

        let directory = tempfile::tempdir().unwrap();
        let mut config = config(directory.path());
        config.channels = ["#space", "#work"]
            .map(|name| Channel {
                name: name.into(),
                members: Some(vec!["alice".into()]),
                operators: vec!["alice".into()],
                moderated: false,
                ..crate::config::Channel::default()
            })
            .to_vec();
        let mut store = Store::open(&config).unwrap();
        let tx = store.db.transaction().unwrap();
        for n in 0..MAX_REMOVED_CHANNELS {
            let entry = ChannelIdentity {
                name: format!("#closed-{n}"),
                id: id(n),
            };
            tx.execute(
                "INSERT INTO channels(name,moderated) VALUES (?1,0)",
                [&entry.name],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO channel_lifecycle(name,id,state) VALUES (?1,?2,'archived')",
                params![&entry.name, &entry.id],
            )
            .unwrap();
            config.archived_channels.push(entry);
        }
        tx.commit().unwrap();
        let (work_id, state) = store.channel_status("#work").unwrap().unwrap();
        assert_eq!(state, "active");
        config.channels.pop();
        config.archived_channels.push(ChannelIdentity {
            name: "#work".into(),
            id: work_id.clone(),
        });
        config.validate().unwrap();
        let changes = store
            .change_channels(&config, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        assert!(changes.added.is_empty());
        drop(store);

        let reopened = Store::open(&config).unwrap();
        assert_eq!(
            reopened.channel_status("#work").unwrap().unwrap(),
            (work_id, "archived".into())
        );
        for entry in &config.archived_channels[..MAX_REMOVED_CHANNELS] {
            assert_eq!(
                reopened.channel_status(&entry.name).unwrap().unwrap(),
                (entry.id.clone(), "archived".into())
            );
        }
    }

    #[test]
    fn bounded_history_keeps_sequence_semantics_with_protected_and_unsorted_times() {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path());
        for (id, second) in [("a", 3), ("b", 2), ("c", 2), ("d", 4), ("e", 1)] {
            let time = format!("2020-01-01T00:00:0{second}.000Z");
            store.db.execute(
                "INSERT INTO messages(id,channel,time,message,protected) VALUES (?1,'#work',?2,'{}',1)",
                params![id, time],
            ).unwrap();
        }
        store.db.execute(
            "INSERT INTO messages(id,channel,time,message) VALUES ('expired','#work','2020-01-01T00:00:04.000Z','{}')",
            [],
        ).unwrap();
        let time = "timestamp=2020-01-01T00:00:02.000Z";
        for (sub, reference, second, limit, ids, trim) in [
            ("LATEST", "*", None, 2, vec!["d", "e"], Trim::Backward),
            ("LATEST", time, None, 3, vec!["a", "d"], Trim::Backward),
            ("BEFORE", time, None, 3, vec!["e"], Trim::Backward),
            ("AFTER", "msgid=b", None, 2, vec!["c", "d"], Trim::Forward),
            (
                "AROUND",
                time,
                None,
                3,
                vec!["a", "b", "c"],
                Trim::Around(0),
            ),
            (
                "AROUND",
                "msgid=e",
                None,
                3,
                vec!["c", "d", "e"],
                Trim::Around(2),
            ),
            (
                "BETWEEN",
                "msgid=c",
                Some(time),
                1,
                vec!["e"],
                Trim::Backward,
            ),
        ] {
            let (rows, actual_trim) = store
                .history_page(
                    "#work",
                    sub,
                    reference,
                    second,
                    limit,
                    HistoryVisibility::Members,
                )
                .unwrap();
            assert_eq!(
                rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
                ids
            );
            assert_eq!(actual_trim, trim);
        }
        assert!(
            store
                .history_page(
                    "#work",
                    "AFTER",
                    "msgid=expired",
                    None,
                    3,
                    HistoryVisibility::Members
                )
                .is_err()
        );
        // A broad time range still returns d before the later-inserted bulk
        // rows whose timestamps place them earlier in the time index.
        store
            .db
            .execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1100)
             INSERT INTO messages(id,channel,time,message,protected)
             SELECT 'bulk-' || i,'#work','2020-01-01T00:00:03.000Z','{}',1 FROM n",
                [],
            )
            .unwrap();
        let (rows, trim) = store
            .history_page("#work", "AFTER", time, None, 2, HistoryVisibility::Members)
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            ["a", "d"]
        );
        assert_eq!(trim, Trim::Forward);
    }

    #[test]
    fn timestamp_catchup_backfills_channel_ordinals_and_keeps_sequence_order() {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path());
        schema_six(&store);
        // Recreate the previous schema-6 query index before seeding history.
        store
            .db
            .execute_batch(
                "DROP TRIGGER IF EXISTS messages_history_ordinal_insert;
             DROP INDEX messages_history_block_time;",
            )
            .unwrap();
        let has_ordinal: bool = store.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='history_ordinal')",
            [],
            |row| row.get(0),
        ).unwrap();
        if has_ordinal {
            store
                .db
                .execute_batch("ALTER TABLE messages DROP COLUMN history_ordinal")
                .unwrap();
        }
        store.db.execute_batch(
            "CREATE INDEX messages_history_block_time ON messages(channel,seq / 1024,time);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO messages(seq,id,channel,time,message,protected)
             SELECT 16*i,'old-' || i,'#work','2020-01-01T00:00:01.000Z','{}',1 FROM n;
             INSERT INTO messages(seq,id,channel,time,message,protected)
             VALUES (17,'other','#other','2020-01-01T00:00:05.000Z','{}',1);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1024)
             INSERT INTO messages(seq,id,channel,time,message,protected)
             SELECT 1000000+16*i,'new-' || i,'#work',
                    CASE WHEN i=1 THEN '2020-01-01T00:00:03.000Z' ELSE '2020-01-01T00:00:02.000Z' END,
                    '{}',1 FROM n;",
        ).unwrap();
        drop(store);
        let mut store = open(directory.path());
        let ordinal = |store: &Store, id: &str| {
            store
                .db
                .query_row(
                    "SELECT history_ordinal FROM messages WHERE id=?1",
                    [id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
        };
        assert_eq!(ordinal(&store, "old-4096"), 4096);
        assert_eq!(ordinal(&store, "new-1"), 4097);
        assert_eq!(ordinal(&store, "other"), 1);
        let mut work = message("alice");
        store.append("#work", &mut work, None).unwrap();
        let mut other = message("alice");
        store.append("#other", &mut other, None).unwrap();
        assert_eq!(ordinal(&store, &work.tags["msgid"]), 5121);
        assert_eq!(ordinal(&store, &other.tags["msgid"]), 2);
        store
            .db
            .execute("DELETE FROM messages WHERE id='old-20'", [])
            .unwrap();
        drop(store);
        let store = open(directory.path());
        assert_eq!(ordinal(&store, &work.tags["msgid"]), 5121);
        let (rows, trim) = store
            .history_page(
                "#work",
                "AFTER",
                "timestamp=2020-01-01T00:00:01.000Z",
                None,
                2,
                HistoryVisibility::Members,
            )
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            ["new-1", "new-2"]
        );
        assert_eq!(trim, Trim::Forward);
    }

    pub(super) fn config(dir: &std::path::Path) -> Config {
        Config {
            server_name: "test.airc".into(),
            listen: Some("127.0.0.1:0".parse().unwrap()),
            listen_unix: None,
            control_unix: None,
            membership_generation: None,
            database: dir.join("state.db"),
            allow_insecure: false,
            allow_private_messages: false,
            removed_channels: Vec::new(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            tls: None,
            limits: Limits::default(),
            accounts: vec![crate::config::Account {
                name: "alice".into(),
                token_sha256: token_hash("test"),
                system_publish: Vec::new(),
            }],
            channels: vec![],
            artifacts: None,
        }
    }

    fn schema_seven(store: &Store) {
        schema_eight(store);
        store
            .db
            .execute_batch(
                "DROP TRIGGER catchup_message_removed;
             DROP TABLE account_departures;
             ALTER TABLE channels DROP COLUMN member_pruned_seq;
             ALTER TABLE channels DROP COLUMN system_pruned_seq;
             PRAGMA user_version=7;",
            )
            .unwrap();
    }

    pub(super) fn schema_eleven(store: &Store) {
        store
            .db
            .execute_batch(
                "DROP TABLE channel_invite_room;
             DROP TABLE channel_invites;
             ALTER TABLE channels DROP COLUMN founder;
             ALTER TABLE channels DROP COLUMN invite_only;
             PRAGMA user_version=11;",
            )
            .unwrap();
    }

    pub(super) fn schema_ten(store: &Store) {
        schema_eleven(store);
        store
            .db
            .execute_batch(
                "DROP INDEX staged_upload;
             DROP INDEX artifacts_upload;
             ALTER TABLE staged DROP COLUMN upload;
             ALTER TABLE staged DROP COLUMN incarnation;
             ALTER TABLE artifacts DROP COLUMN upload;
             ALTER TABLE artifacts DROP COLUMN incarnation;
             ALTER TABLE artifacts DROP COLUMN upload_staged;
             ALTER TABLE artifacts DROP COLUMN upload_sha256;
             ALTER TABLE artifacts DROP COLUMN upload_url;
             DROP TABLE upload_intents;
             DROP TABLE upload_store;
             PRAGMA user_version=10;",
            )
            .unwrap();
    }

    #[test]
    fn upload_schema_eleven_is_atomic_and_preserves_legacy_files() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        let mut store = Store::open(&config).unwrap();
        let mut original = message("alice");
        store
            .append(
                "#work",
                &mut original,
                Some(("legacy", "old.txt", b"legacy", 3)),
            )
            .unwrap();
        assert_eq!(
            store
                .stage(
                    "private",
                    "alice",
                    "#work",
                    "private.png",
                    "legacy",
                    b"old stage",
                    1024
                )
                .unwrap(),
            Ok(())
        );
        schema_ten(&store);
        store
            .db
            .execute_batch("CREATE TABLE upload_intents (conflict TEXT);")
            .unwrap();
        drop(store);
        assert!(Store::open(&config).is_err());
        let db = Connection::open(&config.database).unwrap();
        assert_eq!(
            db.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            10
        );
        assert_eq!(
            db.query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name='upload_store'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        db.execute_batch("DROP TABLE upload_intents;").unwrap();
        drop(db);
        let store = Store::open(&config).unwrap();
        let identity = store.upload_store.clone();
        let artifact = store.artifact("legacy").unwrap().unwrap();
        assert_eq!(artifact.data, b"legacy");
        assert_eq!(store.staged("private").unwrap().unwrap().bytes, 9);
        let legacy: Option<String> = store
            .db
            .query_row(
                "SELECT upload FROM artifacts WHERE id='legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(legacy.is_none());
        drop(store);
        let store = Store::open(&config).unwrap();
        assert_eq!(store.upload_store, identity);
        assert_eq!(
            store
                .db
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            channel_access::VERSION
        );
    }

    #[test]
    fn upload_reclaims_only_inactive_intents_and_expires_bytes_before_sweep() {
        use crate::upload::{Outcome, Preparation};
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&config(dir.path())).unwrap();
        let scope = Scope {
            account: "alice".into(),
            channel: "#work".into(),
            staged: true,
        };
        let incarnation = uuid::Uuid::new_v4().to_string();
        let digest = crate::config::token_hash_bytes(b"x");
        let mut protected = std::collections::HashSet::new();
        let mut keys = Vec::new();
        let reserve = |store: &mut Store, busy: &std::collections::HashSet<String>| {
            let request = Preparation {
                upload: uuid::Uuid::new_v4().to_string(),
                filename: "file.png".into(),
                bytes: 1,
                sha256: digest.clone(),
            };
            store
                .reserve_upload(&scope, &request, incarnation.clone(), busy)
                .unwrap()
        };
        for _ in 0..64 {
            keys.push(reserve(&mut store, &protected).unwrap());
        }
        protected.insert(keys[0].artifact.clone());
        let replacement = reserve(&mut store, &protected).unwrap();
        assert!(store.upload_row("alice", &keys[0]).unwrap().is_some());
        assert!(store.upload_row("alice", &keys[1]).unwrap().is_none());
        let binding = UploadBinding {
            scope: &scope,
            key: &replacement,
            sha256: &digest,
            url: None,
        };
        assert_eq!(
            store
                .stage_upload("file.png", b"x", 1024, &binding)
                .unwrap(),
            Ok(())
        );
        store
            .db
            .execute(
                "UPDATE staged SET expires='2000-01-01' WHERE id=?1",
                [&replacement.artifact],
            )
            .unwrap();
        assert!(
            store
                .upload_row("alice", &replacement)
                .unwrap()
                .unwrap()
                .expired
        );
        assert!(matches!(
            store.resolve_upload(&scope, &replacement).unwrap(),
            Outcome::NotStored
        ));
        assert!(store.upload_row("alice", &replacement).unwrap().is_none());
    }

    #[test]
    fn failed_upload_insert_rolls_back_both_announcement_and_intent_consumption() {
        use crate::upload::Preparation;
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&config(dir.path())).unwrap();
        let scope = Scope {
            account: "alice".into(),
            channel: "#work".into(),
            staged: false,
        };
        let request = Preparation {
            upload: uuid::Uuid::new_v4().to_string(),
            filename: "x.txt".into(),
            bytes: 1,
            sha256: crate::config::token_hash_bytes(b"x"),
        };
        let key = store
            .reserve_upload(
                &scope,
                &request,
                uuid::Uuid::new_v4().to_string(),
                &Default::default(),
            )
            .unwrap()
            .unwrap();
        let binding = UploadBinding {
            scope: &scope,
            key: &key,
            sha256: &request.sha256,
            url: Some("https://test.airc/file"),
        };
        store.db.execute_batch(
            "CREATE TRIGGER reject_upload BEFORE INSERT ON artifacts BEGIN SELECT RAISE(FAIL,'insert failure'); END;"
        ).unwrap();
        assert!(
            store
                .append_upload(&mut message("alice"), ("x.txt", b"x", 2), &binding)
                .is_err()
        );
        assert!(store.db.is_autocommit());
        assert!(store.history("#work").unwrap().is_empty());
        assert!(matches!(
            store.upload_row("alice", &key).unwrap().unwrap().location,
            Location::Open
        ));
        store
            .db
            .execute_batch("DROP TRIGGER reject_upload;")
            .unwrap();
        store
            .append_upload(&mut message("alice"), ("x.txt", b"x", 2), &binding)
            .unwrap();
        assert_eq!(store.history("#work").unwrap().len(), 1);
    }

    fn schema_nine(store: &Store) {
        schema_ten(store);
        store
            .db
            .execute_batch(
                "DROP INDEX messages_system_id;
             ALTER TABLE messages DROP COLUMN system_id;
             PRAGMA user_version=9;",
            )
            .unwrap();
    }

    fn schema_eight(store: &Store) {
        schema_nine(store);
        store
            .db
            .execute_batch("DROP TABLE account_checkpoints; PRAGMA user_version=8;")
            .unwrap();
    }

    fn schema_six(store: &Store) {
        schema_seven(store);
        store
            .db
            .execute_batch(
                "DROP INDEX messages_member_channel;
             DROP INDEX messages_member_time;
             DROP INDEX messages_member_block_time;
             DROP INDEX messages_live_channel;
             DROP INDEX messages_live_kind_time;
             ALTER TABLE messages DROP COLUMN is_system;
             CREATE INDEX messages_live_channel ON messages(channel,seq) WHERE protected=0;
             PRAGMA user_version=6;",
            )
            .unwrap();
    }

    fn system_frame(channel: &str, body: &str) -> Message {
        let mut frame = Message::new("SYSTEM", [channel, "1", "test.lifecycle", "info", body]);
        frame.prefix = Some("test.airc".into());
        frame
    }

    #[test]
    fn system_upgrade_leaves_schema_six_intact_if_the_migration_fails() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(directory.path());
        let mut store = Store::open(&config).unwrap();
        let mut existing = message("alice");
        store.append("#work", &mut existing, None).unwrap();
        schema_six(&store);
        // Force failure after the new column was added.
        store
            .db
            .execute_batch("CREATE INDEX messages_member_channel ON messages(id)")
            .unwrap();
        drop(store);
        assert!(Store::open(&config).is_err());
        let db = Connection::open(&config.database).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 6);
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM pragma_table_info('messages') WHERE name='is_system'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
        db.execute_batch("DROP INDEX messages_member_channel")
            .unwrap();
        drop(db);
        let store = Store::open(&config).unwrap();
        assert_eq!(
            store.history("#work").unwrap()[0].id,
            existing.tags["msgid"]
        );
    }

    #[test]
    fn system_fanout_rolls_back_every_destination_on_storage_failure() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = open(directory.path());
        store
            .db
            .execute_batch(
                "CREATE TRIGGER refuse_second_system BEFORE INSERT ON messages
             WHEN NEW.is_system=1 AND NEW.channel='#other'
             BEGIN SELECT RAISE(FAIL,'test storage failure'); END;",
            )
            .unwrap();
        let mut copies = [
            system_frame("#work", "same event"),
            system_frame("#other", "same event"),
        ];
        assert!(store.publish_system("alice", &mut copies).is_err());
        assert!(store.history("#work").unwrap().is_empty());
        assert!(store.history("#other").unwrap().is_empty());
        store
            .db
            .execute_batch("DROP TRIGGER refuse_second_system")
            .unwrap();
        store.publish_system("alice", &mut copies).unwrap();
        assert_eq!(copies[0].tags["msgid"], copies[1].tags["msgid"]);
        assert_eq!(copies[0].tags["time"], copies[1].tags["time"]);
        assert_eq!(store.history("#work").unwrap().len(), 1);
        assert_eq!(store.history("#other").unwrap().len(), 1);
    }

    #[test]
    fn system_schema_ten_preserves_legacy_singletons_and_recovers_atomically() {
        for version in [8, 9] {
            let directory = tempfile::tempdir().unwrap();
            let config = config(directory.path());
            let store = Store::open(&config).unwrap();
            if version == 8 {
                schema_eight(&store);
            } else {
                schema_nine(&store);
            }
            let time = now();
            let ids = [
                "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01",
                "5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02",
            ];
            for (channel, id) in ["#work", "#other"].into_iter().zip(ids) {
                let mut row = system_frame(channel, "same old body");
                crate::system::stamp(&mut row, "alice", id, &time);
                store.db.execute(
                    "INSERT INTO messages(id,channel,time,message,is_system) VALUES (?1,?2,?3,?4,1)",
                    params![id, channel, time, serde_json::to_string(&row).unwrap()],
                ).unwrap();
            }
            store
                .db
                .execute_batch("CREATE INDEX messages_system_id ON messages(id);")
                .unwrap();
            drop(store);
            assert!(Store::open(&config).is_err());
            let db = Connection::open(&config.database).unwrap();
            assert_eq!(
                db.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                version
            );
            assert_eq!(
                db.query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('messages') WHERE name='system_id'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                0
            );
            if version == 8 {
                assert_eq!(
                    db.query_row(
                        "SELECT COUNT(*) FROM sqlite_schema WHERE name='account_checkpoints'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                    0
                );
            }
            db.execute_batch("DROP INDEX messages_system_id").unwrap();
            drop(db);
            let store = Store::open(&config).unwrap();
            assert_eq!(store.latest_message_seq, 2);
            assert_eq!(store.history("#work").unwrap()[0].id, ids[0]);
            assert_eq!(store.history("#other").unwrap()[0].id, ids[1]);
            assert_eq!(
                store
                    .db
                    .query_row(
                        "SELECT COUNT(*) FROM messages WHERE system_id IS NULL",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                2
            );
        }
    }

    #[test]
    fn system_shared_reference_survives_sibling_expiry_and_restart() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(directory.path());
        let mut store = Store::open(&config).unwrap();
        let mut member = message("alice");
        store.append("#work", &mut member, None).unwrap();
        let mut rows = [
            system_frame("#work", "same body"),
            system_frame("#other", "same body"),
        ];
        store.publish_system("alice", &mut rows).unwrap();
        // Keep the member row retained but before the timestamp AROUND anchor.
        let system_time = chrono::DateTime::parse_from_rfc3339(&rows[0].tags["time"]).unwrap();
        let member_time = (system_time - chrono::TimeDelta::milliseconds(1))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        member.tags.insert("time".into(), member_time.clone());
        assert_eq!(
            store
                .db
                .execute(
                    "UPDATE messages SET time=?1, message=?2 WHERE id=?3",
                    params![
                        member_time,
                        serde_json::to_string(&member).unwrap(),
                        member.tags["msgid"]
                    ],
                )
                .unwrap(),
            1
        );
        let shared = &rows[0].tags["msgid"];
        let anchor = format!("msgid={shared}");
        let time = format!("timestamp={}", rows[0].tags["time"]);
        let newest = store.latest_message_seq;
        for channel in ["#work", "#other"] {
            for reference in [&anchor, &time] {
                let (entries, _) = store
                    .history_page(
                        channel,
                        "AROUND",
                        reference,
                        None,
                        1,
                        HistoryVisibility::All,
                    )
                    .unwrap();
                assert_eq!(&entries[0].id, shared);
                assert_eq!(store.messages(&entries).unwrap()[0].params[0], channel);
            }
            assert!(
                store
                    .history_page(
                        channel,
                        "AROUND",
                        &anchor,
                        None,
                        1,
                        HistoryVisibility::Members,
                    )
                    .is_err()
            );
        }
        let private = format!("msgid=system:{shared}:#work");
        assert!(
            store
                .history_page("#work", "AROUND", &private, None, 1, HistoryVisibility::All)
                .is_err()
        );

        let mut collision = system_frame("#elsewhere", "new body");
        crate::system::stamp(&mut collision, "alice", shared, &now());
        assert!(store.commit_system(&[collision.clone()]).is_err());
        crate::system::stamp(&mut collision, "alice", &member.tags["msgid"], &now());
        assert!(store.commit_system(&[collision]).is_err());
        assert!(system::ensure_unused_shared_id(&store.db, shared).is_err());
        assert_eq!(store.latest_message_seq, newest);
        let plan = store
            .db
            .query_row(
                "EXPLAIN QUERY PLAN SELECT seq FROM messages WHERE system_id=?1 AND channel=?2",
                params![shared, "#work"],
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        assert!(plan.contains("messages_system_id"), "{plan}");

        store
            .db
            .execute(
                "UPDATE messages SET time='2000-01-01T00:00:00Z' WHERE seq=?1",
                [newest],
            )
            .unwrap();
        store.prune().unwrap();
        drop(store);
        for _ in 0..2 {
            let store = Store::open(&config).unwrap();
            assert_eq!(store.latest_message_seq, newest);
            assert!(
                store
                    .history_page("#other", "AROUND", &anchor, None, 1, HistoryVisibility::All)
                    .is_err()
            );
            assert_eq!(&store.history("#work").unwrap().last().unwrap().id, shared);
        }
        let mut store = Store::open(&config).unwrap();
        store
            .publish_system("alice", &mut [system_frame("#other", "same body")])
            .unwrap();
        assert_eq!(store.latest_message_seq, newest + 1);
        assert_ne!(&store.history("#other").unwrap()[0].id, shared);
    }

    #[test]
    fn system_archive_and_purge_are_independent_of_a_shared_sibling() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(directory.path());
        config.channels = ["#work", "#other"]
            .into_iter()
            .map(|name| crate::config::Channel {
                name: name.into(),
                members: Some(vec!["alice".into()]),
                operators: vec!["alice".into()],
                moderated: false,
                ..crate::config::Channel::default()
            })
            .collect();
        let mut store = Store::open(&config).unwrap();
        let mut frames = [
            system_frame("#work", "shared"),
            system_frame("#other", "shared"),
        ];
        store.publish_system("alice", &mut frames).unwrap();
        let id = &frames[0].tags["msgid"];
        let archived = crate::config::ChannelIdentity {
            name: "#work".into(),
            id: store.channel_status("#work").unwrap().unwrap().0,
        };
        config.channels.remove(0);
        config.archived_channels.push(archived.clone());
        store
            .change_channels(&config, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        store
            .db
            .execute(
                "UPDATE messages SET time='2000-01-01T00:00:00Z' WHERE channel='#work'",
                [],
            )
            .unwrap();
        store.prune().unwrap();
        assert_eq!(&store.history("#work").unwrap()[0].id, id);
        assert_eq!(&store.history("#other").unwrap()[0].id, id);

        config.archived_channels.clear();
        config.purge_archived_channels.push(archived);
        store
            .change_channels(&config, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        assert!(store.history("#work").unwrap().is_empty());
        assert_eq!(&store.history("#other").unwrap()[0].id, id);
        assert!(system::ensure_unused_shared_id(&store.db, id).is_err());
    }

    #[test]
    fn archive_retains_mixed_rows_and_applies_independent_live_quotas_after_restore() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(directory.path());
        config.limits.history_per_channel = 2;
        config.channels = ["#work", "#other"]
            .into_iter()
            .map(|name| crate::config::Channel {
                name: name.into(),
                members: Some(vec!["alice".into()]),
                operators: vec!["alice".into()],
                founder: Some("alice".into()),
                moderated: false,
                ..crate::config::Channel::default()
            })
            .collect();
        let mut store = Store::open(&config).unwrap();
        let mut member = message("alice");
        store
            .append(
                "#work",
                &mut member,
                Some(("file", "note.txt", b"preserved", 2)),
            )
            .unwrap();
        let member_id = &member.tags["msgid"];
        assert!(matches!(
            store.add_pin("#work", member_id, "alice").unwrap(),
            PinChange::Changed
        ));
        let mut copies = [
            system_frame("#work", "first"),
            system_frame("#work", "second"),
            system_frame("#work", "third"),
        ];
        // Separate publish operations share one channel's system quota.
        for frame in &mut copies {
            store
                .publish_system("alice", std::slice::from_mut(frame))
                .unwrap();
        }
        let system_id = &copies[2].tags["msgid"];
        assert!(matches!(
            store.add_pin("#work", system_id, "alice").unwrap(),
            PinChange::Unavailable
        ));
        assert_eq!(store.history("#work").unwrap().len(), 3);
        let channel = crate::config::ChannelIdentity {
            name: "#work".into(),
            id: store.channel_status("#work").unwrap().unwrap().0,
        };
        let mut archived = config.clone();
        archived.channels.remove(0);
        archived.archived_channels.push(channel.clone());
        store
            .change_channels(&archived, &[], 10, |_, _, _| Ok(()))
            .unwrap();
        let aged = (chrono::Utc::now() - chrono::Duration::days(60))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        store
            .db
            .execute("UPDATE messages SET time=?1 WHERE channel='#work'", [&aged])
            .unwrap();
        store
            .db
            .execute(
                "UPDATE artifacts SET time=?1 WHERE channel='#work'",
                [&aged],
            )
            .unwrap();
        assert!(store.prune().unwrap().is_empty());
        drop(store);

        config.restore_channels.push(channel.clone());
        let mut store = Store::open(&config).unwrap();
        assert_eq!(
            store.channel_status("#work").unwrap().unwrap().0,
            channel.id
        );
        for i in 0..3 {
            store.append("#work", &mut message("alice"), None).unwrap();
            store
                .publish_system("alice", &mut [system_frame("#work", &i.to_string())])
                .unwrap();
        }
        let mixed = store
            .latest_history("#work", 10, HistoryVisibility::All)
            .unwrap();
        let legacy = store
            .latest_history("#work", 10, HistoryVisibility::Members)
            .unwrap();
        assert_eq!((mixed.len(), legacy.len()), (7, 3));
        assert_eq!(legacy[0].id, *member_id);
        let replay = store.messages(&mixed).unwrap();
        assert_eq!(replay[2].tags["msgid"], *system_id);
        assert_eq!(replay[2].tags[crate::system::PUBLISHER], "alice");
        assert_eq!(replay[2].tags["time"], copies[2].tags["time"]);
        assert_eq!(store.artifact("file").unwrap().unwrap().data, b"preserved");
        assert_eq!(
            store.pin_page("#work", None, 2).unwrap().unwrap()[0].msgid,
            *member_id
        );
    }

    fn id(n: usize) -> String {
        format!("12345678-1234-4234-8234-{n:012}")
    }

    fn message(account: &str) -> Message {
        let mut m = Message::new("PRIVMSG", ["#work", "[Image #1]"]);
        m.tags.insert("account".into(), account.into());
        m
    }

    #[test]
    fn retention_counts_expired_rows_before_pruning_them_on_existing_schema() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.limits.history_per_channel = 2;
        {
            let mut store = Store::open(&config).unwrap();
            let mut oldest = message("alice");
            store.append("#work", &mut oldest, None).unwrap();
            let mut expired = message("alice");
            store.append("#work", &mut expired, None).unwrap();
            store.append("#other", &mut message("alice"), None).unwrap();
            store
                .db
                .execute(
                    "UPDATE messages SET time='2000-01-01T00:00:00.000Z' WHERE id=?1",
                    [&expired.tags["msgid"]],
                )
                .unwrap();
            // Even when the highest sequence is expired, a one-row page
            // must still contain the newest live row.
            let rows = store
                .latest_history("#work", 1, HistoryVisibility::Members)
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, oldest.tags["msgid"]);
            // Recreate the schema-5 layout used by v0.3.0, including its
            // channel/time index, then open it through the real migration.
            schema_six(&store);
            store
                .db
                .execute_batch(
                    "DROP INDEX messages_live_channel;
                     DROP INDEX messages_live_channel_time;
                     DROP INDEX messages_live_time;
                     DROP INDEX messages_history_time;
                     DROP TRIGGER messages_history_ordinal_insert;
                     DROP INDEX messages_history_block_time;
                     ALTER TABLE messages DROP COLUMN history_ordinal;
                     DROP INDEX artifacts_live_channel;
                     DROP INDEX artifacts_live_time;
                     ALTER TABLE messages DROP COLUMN protected;
                     ALTER TABLE artifacts DROP COLUMN protected;
                     DROP TABLE channel_lifecycle;
                     CREATE INDEX messages_channel_time ON messages(channel,time);
                     PRAGMA user_version=5;",
                )
                .unwrap();
        }

        let mut store = Store::open(&config).unwrap();
        let mut newest = message("alice");
        store.append("#work", &mut newest, None).unwrap();
        assert_eq!(store.rows_for_test("#work")[0], 1);
        assert_eq!(store.rows_for_test("#other")[0], 1);
        drop(store);

        let store = Store::open(&config).unwrap();
        let rows = store.history("#work").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, newest.tags["msgid"]);
        let version: i64 = store
            .db
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, channel_access::VERSION);
    }

    #[test]
    fn channel_pins_age_prune_coalesces_removals_per_channel() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.channels.push(crate::config::Channel {
            name: "#work".into(),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..crate::config::Channel::default()
        });
        let mut store = Store::open(&config).unwrap();
        let ids = [(); 3].map(|_| {
            let mut message = message("alice");
            store.append("#work", &mut message, None).unwrap();
            let id = message.tags.remove("msgid").unwrap();
            assert!(store.add_pin("#work", &id, "alice").unwrap() == PinChange::Changed);
            id
        });
        for id in &ids[..2] {
            store
                .db
                .execute(
                    "UPDATE messages SET time='2000-01-01T00:00:00.000Z' WHERE id=?1",
                    [id],
                )
                .unwrap();
        }
        assert_eq!(
            store
                .pin_states("#work", ids.iter().map(String::as_str))
                .unwrap(),
            ["unavailable", "unavailable", "pinned"],
        );
        assert_eq!(store.prune().unwrap(), ["#work"]);
        assert!(store.prune().unwrap().is_empty());
        let remaining = store.pin_page("#work", None, 3).unwrap().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].msgid, ids[2]);
    }

    #[test]
    fn expired_staged_rows_are_not_live_cannot_publish_and_are_swept() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = open(dir.path());
        let stage = |store: &mut Store, n: usize| {
            store
                .stage(&id(n), "alice", "#work", "x.png", "sha", b"x", 1 << 20)
                .unwrap()
        };
        for n in 0..STAGED_PER_ACCOUNT {
            assert_eq!(stage(&mut store, n), Ok(()));
        }
        assert_eq!(stage(&mut store, 99), Err(StageRefusal::Account));
        // Expire one row without sweeping it: it no longer counts or publishes.
        store
            .execute_for_test(&format!(
                "UPDATE staged SET expires='2000-01-01T00:00:00.000Z' WHERE id='{}'",
                id(0)
            ))
            .unwrap();
        assert!(store.staged(&id(0)).unwrap().is_none());
        assert!(store.staged(&id(1)).unwrap().is_some());
        let mut m = message("alice");
        assert!(store.publish("#work", &mut m, &[id(0)], 16).is_err());
        assert!(store.published(&id(0)).unwrap().is_none());
        // A refused publication stored no message and kept the live rows.
        assert!(store.history("#work").unwrap().is_empty());
        let count = |store: &Store| -> i64 {
            store
                .db
                .query_row("SELECT COUNT(*) FROM staged", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(count(&store), STAGED_PER_ACCOUNT as i64);
        // The next stage sweeps the expired row with its bytes and then fits.
        assert_eq!(stage(&mut store, 100), Ok(()));
        assert_eq!(count(&store), STAGED_PER_ACCOUNT as i64);
        let gone: i64 = store
            .db
            .query_row("SELECT COUNT(*) FROM staged WHERE id=?1", [id(0)], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(gone, 0);
        // Publishing moves rows atomically and records owner and message.
        let mut m = message("alice");
        store.publish("#work", &mut m, &[id(1)], 16).unwrap();
        let published = store.published(&id(1)).unwrap().unwrap();
        assert_eq!(published.account.as_deref(), Some("alice"));
        assert_eq!(published.msgid.as_deref(), Some(m.tags["msgid"].as_str()));
        assert!(store.staged(&id(1)).unwrap().is_none());
        // Another account's or channel's staged row never publishes.
        let mut m = message("bob");
        assert!(store.publish("#work", &mut m, &[id(2)], 16).is_err());
        let mut m = message("alice");
        assert!(store.publish("#other", &mut m, &[id(2)], 16).is_err());
        assert_eq!(store.history("#work").unwrap().len(), 1);
    }

    #[test]
    fn server_wide_staged_bytes_include_unswept_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = open(dir.path());
        // One recorded row near the cap (its BLOB is small; quotas use `bytes`).
        store
            .execute_for_test(&format!(
                "INSERT INTO staged(id,account,channel,filename,sha256,bytes,data,expires)
                 VALUES ('{}','bob','#work','b.png','sha',{},x'00','2999-01-01T00:00:00.000Z')",
                id(1),
                STAGED_TOTAL_BYTES - 1
            ))
            .unwrap();
        assert_eq!(
            store
                .stage(&id(2), "alice", "#work", "a.png", "sha", b"xy", 1 << 20)
                .unwrap(),
            Err(StageRefusal::Server)
        );
        assert_eq!(
            store
                .stage(&id(3), "alice", "#work", "a.png", "sha", b"x", 1 << 20)
                .unwrap(),
            Ok(())
        );
    }

    #[test]
    fn startup_purges_only_explicitly_removed_channels_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = |channels: &[&str], removed: &[&str]| Config {
            channels: channels
                .iter()
                .map(|name| crate::config::Channel {
                    name: (*name).into(),
                    members: Some(vec!["alice".into()]),
                    operators: vec!["alice".into()],
                    moderated: false,
                    ..crate::config::Channel::default()
                })
                .collect(),
            removed_channels: removed.iter().map(|name| (*name).into()).collect(),
            archived_channels: Vec::new(),
            restore_channels: Vec::new(),
            purge_archived_channels: Vec::new(),
            ..config(dir.path())
        };
        let mut store = Store::open(&catalog(&["#a", "#b"], &[])).unwrap();
        for (n, channel) in ["#a", "#b"].into_iter().enumerate() {
            store.append(channel, &mut message("alice"), None).unwrap();
            store.set_channel(channel, true, "kept topic").unwrap();
            let ban = Ban {
                mask: "evil!*@*".into(),
                set_by: "alice".into(),
                set_at: 1,
            };
            store.add_ban(channel, &ban).unwrap();
            let staged = store.stage(&id(n), "alice", channel, "x.png", "sha", b"x", 1 << 20);
            assert_eq!(staged.unwrap(), Ok(()));
        }
        let seeded = [1, 0, 1, 1, 1];
        drop(store);
        // Omitting #b is no deletion intent: its rows stay.
        let store = Store::open(&catalog(&["#a"], &[])).unwrap();
        assert_eq!(store.rows_for_test("#b"), seeded);
        drop(store);
        // Listed intent purges at startup; repeating it is harmless and
        // leaves every other channel's rows.
        for _ in 0..2 {
            let store = Store::open(&catalog(&["#a"], &["#b"])).unwrap();
            assert_eq!(store.rows_for_test("#b"), [0; 5]);
            assert_eq!(store.rows_for_test("#a"), seeded);
        }
        // A later channel with the same name starts from fresh defaults.
        let mut recreated = catalog(&["#a", "#b"], &[]);
        recreated.channels[1].members = None;
        recreated.channels[1].initial_mode = crate::config::InitialChannelMode::Open;
        let store = Store::open(&recreated).unwrap();
        assert_eq!(store.channel("#b").unwrap(), (false, String::new()));
        assert!(store.bans("#b", 10).unwrap().is_empty());
        assert!(store.history("#b").unwrap().is_empty());
        assert_eq!(store.channel("#a").unwrap(), (true, "kept topic".into()));
    }

    #[test]
    fn catchup_upgrades_schema_seven_and_survives_restart_and_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.channels.push(crate::config::Channel {
            name: "#work".into(),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..crate::config::Channel::default()
        });
        config.limits.history_per_channel = 2;
        let store = Store::open(&config).unwrap();
        schema_seven(&store);
        drop(store);

        let mut store = Store::open(&config).unwrap();
        assert!(store.departure("alice").unwrap().is_none());
        store
            .record_departure("alice", "2026-01-01T00:00:00.000Z", 0)
            .unwrap();
        for _ in 0..3 {
            store.append("#work", &mut message("alice"), None).unwrap();
        }
        drop(store);
        let store = Store::open(&config).unwrap();
        let departure = store.departure("alice").unwrap().unwrap();
        assert_eq!(departure.time, "2026-01-01T00:00:00.000Z");
        let summary = store
            .channel_catchup(
                "#work",
                "alice",
                &departure,
                HistoryVisibility::Members,
                1,
                |_, _| true,
            )
            .unwrap();
        assert_eq!(
            (summary.messages, summary.mentions, summary.ids.len()),
            (2, 2, 1)
        );
        assert!(summary.incomplete);
    }

    #[test]
    fn catchup_migrates_schema_eight_and_promotes_checkpoints_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.channels.push(crate::config::Channel {
            name: "#work".into(),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..crate::config::Channel::default()
        });
        config.limits.history_per_channel = 2;
        let mut store = Store::open(&config).unwrap();
        let old = Departure {
            time: "2026-01-01T00:00:00.000Z".into(),
            seq: 0,
        };
        store
            .finalize_departures([("alice", &old), ("offline", &old)])
            .unwrap();
        for _ in 0..3 {
            store.append("#work", &mut message("alice"), None).unwrap();
        }
        schema_eight(&store);
        drop(store);

        let mut store = Store::open(&config).unwrap();
        assert_eq!(store.latest_message_seq, 3);
        assert_eq!(store.departure("alice").unwrap(), Some(old.clone()));
        assert!(store.departure("first-login").unwrap().is_none());
        assert!(store.checkpoints().unwrap().is_empty());
        let saved = Departure {
            time: "2026-01-02T00:00:00.000Z".into(),
            seq: 2,
        };
        let checkpoints = std::collections::BTreeMap::from([
            ("alice".into(), saved.clone()),
            ("first-login".into(), saved.clone()),
        ]);
        store.checkpoint_departures(&checkpoints, &[]).unwrap();
        store
            .execute_for_test(
                "CREATE TRIGGER fail_recovery BEFORE DELETE ON account_checkpoints
             BEGIN SELECT RAISE(ABORT,'checkpoint recovery failed'); END;",
            )
            .unwrap();
        drop(store);

        assert!(Store::open(&config).is_err());
        {
            let db = Connection::open(&config.database).unwrap();
            let counts: (i64, i64) = db
                .query_row(
                    "SELECT (SELECT COUNT(*) FROM account_departures WHERE seq=0),
                        (SELECT COUNT(*) FROM account_checkpoints WHERE seq=2)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(counts, (2, 2));
            assert_eq!(
                db.query_row("SELECT COUNT(*) FROM account_departures", [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                2
            );
            db.execute_batch("DROP TRIGGER fail_recovery;").unwrap();
        }
        for _ in 0..2 {
            let store = Store::open(&config).unwrap();
            assert!(store.checkpoints().unwrap().is_empty());
            assert_eq!(store.departure("alice").unwrap(), Some(saved.clone()));
            assert_eq!(store.departure("first-login").unwrap(), Some(saved.clone()));
            assert_eq!(store.departure("offline").unwrap(), Some(old.clone()));
            assert!(store.departure("never-connected").unwrap().is_none());
            let marker = store
                .db
                .query_row(
                    "SELECT member_pruned_seq FROM channels WHERE name='#work'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap();
            assert_eq!(marker, 1);
            assert_eq!(
                store
                    .history("#work")
                    .unwrap()
                    .iter()
                    .map(|row| row.seq)
                    .collect::<Vec<_>>(),
                [2, 3]
            );
            assert_eq!(store.latest_message_seq, 3);
        }
        let mut store = Store::open(&config).unwrap();
        store.append("#work", &mut message("alice"), None).unwrap();
        assert_eq!(store.latest_message_seq, 4);
    }

    #[test]
    #[ignore = "manual WAL/FULL write-cost measurement"]
    fn catchup_checkpoint_write_cost() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.channels.push(crate::config::Channel {
            name: "#work".into(),
            members: Some(vec!["alice".into()]),
            operators: vec!["alice".into()],
            moderated: false,
            ..crate::config::Channel::default()
        });
        let mut store = Store::open(&config).unwrap();
        let mut payload = message("alice");
        store.append("#work", &mut message("alice"), None).unwrap();
        let mut rows: std::collections::BTreeMap<_, _> = (0..4096)
            .map(|index| {
                (
                    format!("account{index}"),
                    Departure {
                        time: now(),
                        seq: 1,
                    },
                )
            })
            .collect();
        store.checkpoint_departures(&rows, &[]).unwrap();
        for row in rows.values_mut() {
            row.seq = 2;
        }
        let start = std::time::Instant::now();
        store.checkpoint_departures(&rows, &[]).unwrap();
        let batch = start.elapsed();
        let start = std::time::Instant::now();
        store.append("#work", &mut payload, None).unwrap();
        let message = start.elapsed();
        assert_eq!(store.checkpoints().unwrap(), rows);
        eprintln!(
            "WAL/FULL checkpoint batch (4096 updated rows): {batch:?}; message commit: {message:?}"
        );
    }

    #[test]
    fn schema_four_adds_staging_and_artifact_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let version: i64 = store
            .db
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, channel_access::VERSION);
        drop(store);
        // Opening the migrated database again leaves the schema intact.
        let store = open(dir.path());
        assert!(store.published(&id(1)).unwrap().is_none());
    }
}
