use crate::{
    config::{Channel, Config},
    protocol::{fold, valid_channel, valid_nick},
    upload::canonical_uuid,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, Transaction, params};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::OpenOptions,
    io::Read,
    path::Path,
};

#[cfg(test)]
mod tests;

pub(crate) const VERSION: i64 = 12;
pub(super) const LEGACY_WARNING: &str =
    "Channel access is stored in the database. Remove members from the configuration.";
const LEGACY_REQUIRED: &str =
    "Restore the complete last applied roster configuration before upgrading to schema 12.";

#[derive(Clone, Copy)]
pub(crate) enum ChannelAccessChange<'a> {
    InviteOnly(bool),
    CloseKeeping {
        accounts: &'a [&'a str],
        setter: &'a str,
    },
    Grant {
        account: &'a str,
        setter: &'a str,
        invited_by: Option<&'a str>,
        refresh_offer: bool,
    },
    Revoke(&'a str),
}

#[derive(Debug)]
pub(crate) enum ChannelAccessRefusal {
    ManagedFounder,
    NoEligibleOperator(String),
    LastEligibleGrant { can_grant_successor: bool },
}

impl std::fmt::Display for ChannelAccessRefusal {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ManagedFounder => out.write_str(
                "Grant an eligible successor and designate them as founder before removing this grant.",
            ),
            Self::NoEligibleOperator(channel) => write!(
                out,
                "Designate a granted account as an eligible operator for restricted channel {channel}.",
            ),
            Self::LastEligibleGrant { can_grant_successor: true } => out.write_str(
                "The last eligible grant is protected. Grant an eligible successor with +I first.",
            ),
            Self::LastEligibleGrant { can_grant_successor: false } => out.write_str(
                "The last eligible grant is protected. Ask the server operator to designate an eligible successor.",
            ),
        }
    }
}

impl std::error::Error for ChannelAccessRefusal {}

#[derive(Debug)]
pub(crate) struct ChannelAccess {
    pub(crate) incarnation: String,
    pub(crate) invite_only: bool,
    pub(crate) grants: BTreeSet<String>,
}

impl ChannelAccess {
    pub(crate) fn permits(&self, account: &str) -> bool {
        !self.invite_only || self.grants.contains(account)
    }

    pub(super) fn require_eligible_grantee(
        &self,
        channel: &Channel,
    ) -> std::result::Result<(), ChannelAccessRefusal> {
        if self.invite_only
            && !channel
                .operators
                .iter()
                .any(|account| self.grants.contains(account))
        {
            return Err(ChannelAccessRefusal::NoEligibleOperator(
                channel.name.clone(),
            ));
        }
        Ok(())
    }
}

pub(super) fn load(db: &Connection, key: &str) -> Result<ChannelAccess> {
    let (incarnation, invite_only) = db.query_row(
        "SELECT l.id,c.invite_only FROM channels c JOIN channel_lifecycle l ON l.name=c.name
         WHERE c.name=?1 AND l.state='active'",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let grants = db
        .prepare("SELECT account FROM channel_invites WHERE channel=?1")?
        .query_map([key], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(ChannelAccess {
        incarnation,
        invite_only,
        grants,
    })
}

pub(super) fn migrate(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "ALTER TABLE channels ADD COLUMN invite_only INTEGER NOT NULL DEFAULT 1
             CHECK(invite_only IN (0,1));
         ALTER TABLE channels ADD COLUMN founder TEXT;
         CREATE TABLE channel_invites (
           channel TEXT NOT NULL REFERENCES channels(name) ON DELETE CASCADE,
           account TEXT NOT NULL,
           set_by TEXT NOT NULL,
           set_at INTEGER NOT NULL,
           pending INTEGER NOT NULL DEFAULT 0 CHECK(pending IN (0,1)),
           invited_by TEXT CHECK(pending=1 OR invited_by IS NULL),
           PRIMARY KEY(channel,account)
         );
         CREATE INDEX channel_invites_account ON channel_invites(account);
         CREATE TABLE channel_invite_room (
           slot INTEGER PRIMARY KEY CHECK(slot=1),
           room TEXT NOT NULL
         );",
    )?;
    Ok(())
}

fn grant(tx: &Transaction<'_>, channel: &str, account: &str, setter: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO channel_invites(channel,account,set_by,set_at) VALUES(?1,?2,?3,?4)
         ON CONFLICT(channel,account) DO NOTHING",
        params![channel, account, setter, chrono::Utc::now().timestamp()],
    )?;
    Ok(())
}

pub(super) fn import_legacy(tx: &Transaction<'_>, config: &Config) -> Result<()> {
    let accounts: BTreeSet<_> = config.accounts.iter().map(|a| a.name.as_str()).collect();
    let rosters: BTreeMap<_, _> = config.channels.iter().map(|c| (fold(&c.name), c)).collect();
    let mut statement = tx.prepare("SELECT name FROM channel_lifecycle WHERE state='active'")?;
    for key in statement.query_map([], |row| row.get::<_, String>(0))? {
        let key = key?;
        ensure!(
            rosters.contains_key(&key),
            "Missing legacy roster for {key}. {LEGACY_REQUIRED}"
        );
    }
    // Validate the entire source before granting any of its accounts.
    for (key, channel) in &rosters {
        let members = channel.legacy_members();
        ensure!(
            !members.is_empty() && members.iter().all(|a| accounts.contains(a.as_str())),
            "Missing or invalid legacy roster for {key}. {LEGACY_REQUIRED}"
        );
        ensure!(
            channel.operators.iter().all(|a| members.contains(a))
                && channel
                    .founder
                    .as_ref()
                    .is_none_or(|a| { channel.operators.contains(a) && members.contains(a) }),
            "Legacy operators and founder must be members of {key}. {LEGACY_REQUIRED}"
        );
    }
    for (key, channel) in rosters {
        tx.execute(
            "UPDATE channels SET invite_only=1,founder=?2 WHERE name=?1",
            params![key, channel.founder],
        )?;
        for account in channel.legacy_members() {
            grant(tx, &key, account, &config.server_name)?;
        }
    }
    Ok(())
}

pub(super) fn archive(tx: &Transaction<'_>, key: &str) -> Result<()> {
    tx.execute("DELETE FROM channel_invites WHERE channel=?1", [key])?;
    tx.execute("UPDATE channels SET invite_only=1 WHERE name=?1", [key])?;
    Ok(())
}

pub(super) fn initialize(
    tx: &Transaction<'_>,
    config: &Config,
    channel: &Channel,
    key: &str,
    restoring: bool,
) -> Result<()> {
    let closed = restoring || channel.initial_mode.is_closed();
    ensure!(
        channel.founder.is_some() || (!closed && config.control_unix.is_none()),
        "Configure an eligible founder for channel {}.",
        channel.name
    );
    tx.execute(
        "UPDATE channels SET invite_only=?2,founder=?3 WHERE name=?1",
        params![key, closed, channel.founder],
    )?;
    if let Some(founder) = &channel.founder {
        ensure!(
            channel.operators.contains(founder)
                && config.accounts.iter().any(|a| a.name == *founder),
            "founder must be an eligible operator for {}",
            channel.name
        );
        grant(tx, key, founder, &config.server_name)?;
    }
    Ok(())
}

pub(super) fn reconcile_founder(
    tx: &Transaction<'_>,
    config: &Config,
    channel: &Channel,
    key: &str,
) -> Result<()> {
    let current: Option<String> =
        tx.query_row("SELECT founder FROM channels WHERE name=?1", [key], |r| {
            r.get(0)
        })?;
    let founder = channel.founder.as_ref().or(current.as_ref());
    // An unchanged standalone founder records how the channel was created.
    // Validate new designations and transfers, and protect managed founders on every load.
    if let Some(founder) = founder
        && (config.control_unix.is_some() || current.as_ref() != Some(founder))
    {
        ensure!(
            channel.operators.contains(founder)
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM channel_invites WHERE channel=?1 AND account=?2)",
                    params![key, founder],
                    |row| row.get::<_, bool>(0),
                )?,
            "The founder of {} must be an eligible grantee. Designate an eligible granted successor first.",
            channel.name
        );
        tx.execute(
            "UPDATE channels SET founder=?2 WHERE name=?1",
            params![key, founder],
        )?;
    }
    Ok(())
}

pub(super) fn prune_accounts(tx: &Transaction<'_>, config: &Config) -> Result<()> {
    tx.execute_batch("CREATE TEMP TABLE access_accounts(name TEXT PRIMARY KEY NOT NULL)")?;
    {
        let mut insert = tx.prepare("INSERT INTO access_accounts(name) VALUES (?1)")?;
        for account in &config.accounts {
            insert.execute([&account.name])?;
        }
    }
    tx.execute_batch(
        "DELETE FROM channel_invites WHERE account NOT IN (SELECT name FROM access_accounts);
         DELETE FROM upload_intents WHERE account NOT IN (SELECT name FROM access_accounts);
         DELETE FROM staged WHERE account NOT IN (SELECT name FROM access_accounts);
         UPDATE channels SET founder=NULL WHERE founder NOT IN (SELECT name FROM access_accounts);
         DROP TABLE access_accounts;",
    )?;
    Ok(())
}

pub(super) fn discard_ungranted_uploads(
    tx: &Transaction<'_>,
    channel: &str,
    account: Option<&str>,
) -> Result<()> {
    for table in ["upload_intents", "staged"] {
        tx.execute(
            &format!(
                "DELETE FROM {table} WHERE channel=?1 AND (?2 IS NULL OR account=?2)
                 AND NOT EXISTS(SELECT 1 FROM channel_invites WHERE channel=?1 AND account={table}.account)"
            ),
            params![channel, account],
        )?;
    }
    Ok(())
}

pub(super) fn write_grant(
    tx: &Transaction<'_>,
    key: &str,
    account: &str,
    setter: &str,
    invited_by: Option<&str>,
    refresh_offer: bool,
) -> Result<usize> {
    Ok(tx.execute(
        "INSERT INTO channel_invites(channel,account,set_by,set_at,pending,invited_by)
         VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(channel,account) DO UPDATE SET
            pending=excluded.pending, invited_by=excluded.invited_by WHERE ?7",
        params![
            key,
            account,
            setter,
            chrono::Utc::now().timestamp(),
            invited_by.is_some(),
            invited_by,
            refresh_offer,
        ],
    )?)
}

/// Visit explicit grants in canonical account order without materializing the list.
pub(super) fn visit_grants(
    db: &Connection,
    channel: &str,
    mut visit: impl FnMut(&str, bool) -> Result<bool>,
) -> Result<bool> {
    let mut statement = db
        .prepare("SELECT account,pending FROM channel_invites WHERE channel=?1 ORDER BY account")?;
    let mut rows = statement.query([channel])?;
    while let Some(row) = rows.next()? {
        let account: String = row.get(0)?;
        if !visit(&account, row.get(1)?)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn pending_invites(
    db: &Connection,
    account: &str,
) -> Result<Vec<(String, Option<String>)>> {
    let rows = db
        .prepare(
            "SELECT i.channel,i.invited_by FROM channel_invites i
             JOIN channel_lifecycle l ON l.name=i.channel AND l.state='active'
             WHERE i.account=?1 AND i.pending=1 ORDER BY i.channel",
        )?
        .query_map([account], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

fn canonical_account(account: &str) -> bool {
    valid_nick(account) && fold(account) == account
}

fn valid_inviter(inviter: &str) -> bool {
    if let Some((nick, account)) = inviter
        .strip_suffix(')')
        .and_then(|label| label.split_once('('))
    {
        valid_nick(nick) && canonical_account(account)
    } else {
        valid_nick(inviter)
    }
}

pub(super) fn validate(db: &Connection) -> Result<()> {
    let invalid_links: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM channels c LEFT JOIN channel_lifecycle l ON l.name=c.name
                        WHERE l.name IS NULL OR l.state='purged'
                       UNION ALL
                       SELECT 1 FROM channel_lifecycle l LEFT JOIN channels c ON c.name=l.name
                        WHERE l.state!='purged' AND c.name IS NULL
                       UNION ALL
                       SELECT 1 FROM channel_invites i LEFT JOIN channel_lifecycle l ON l.name=i.channel
                        WHERE l.name IS NULL OR l.state!='active')",
        [],
        |r| r.get(0),
    )?;
    ensure!(!invalid_links, "invalid stored channel access lifecycle");
    let mut statement = db.prepare(
        "SELECT l.name,l.id,l.state,c.invite_only,c.founder
         FROM channel_lifecycle l LEFT JOIN channels c ON c.name=l.name",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let id: String = row.get(1)?;
        let state: String = row.get(2)?;
        let mode: Option<i64> = row.get(3)?;
        let founder: Option<String> = row.get(4)?;
        ensure!(
            valid_channel(&key)
                && fold(&key) == key
                && canonical_uuid(&id)
                && matches!(
                    (state.as_str(), mode),
                    ("active", Some(0 | 1)) | ("archived", Some(1)) | ("purged", None)
                )
                && founder.as_deref().is_none_or(canonical_account),
            "invalid stored channel access state"
        );
    }
    let mut statement =
        db.prepare("SELECT account,set_by,set_at,pending,invited_by FROM channel_invites")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let account: String = row.get(0)?;
        let setter: String = row.get(1)?;
        let at: i64 = row.get(2)?;
        let pending: i64 = row.get(3)?;
        let inviter: Option<String> = row.get(4)?;
        ensure!(
            canonical_account(&account)
                && !setter.is_empty()
                && !setter.contains(char::is_control)
                && at >= 0
                && matches!(pending, 0 | 1)
                && inviter
                    .as_deref()
                    .is_none_or(|inviter| pending == 1 && valid_inviter(inviter)),
            "invalid stored channel invitation"
        );
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Remap {
    source_room: String,
    destination_room: String,
    accounts: BTreeMap<String, String>,
}

#[derive(serde::Serialize)]
pub struct RemapStatus {
    schema: i64,
    room: Option<String>,
}

/// Observe committed import state on a stopped copy without activating it.
pub fn channel_remap_status(config: &Config) -> Result<RemapStatus> {
    super::require_database_file(&config.database)?;
    let mut db = Connection::open_with_flags(&config.database, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(2))?;
    let snapshot = db.transaction()?;
    let schema = super::check_schema(&snapshot)?;
    if schema == 0 {
        ensure!(
            super::database_is_empty(&snapshot)?,
            "unversioned database is not empty"
        );
    }
    let room = if schema == VERSION {
        stored_room(&snapshot)?
    } else {
        None
    };
    snapshot.commit()?;
    Ok(RemapStatus { schema, room })
}

fn stored_room(db: &Connection) -> Result<Option<String>> {
    let is_table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='channel_invite_room' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    ensure!(is_table, "missing channel invite room table");
    let mut statement = db.prepare("SELECT slot, room FROM channel_invite_room")?;
    let mut rows = statement.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let slot: i64 = row.get(0)?;
    let room: String = row.get(1)?;
    ensure!(
        slot == 1 && canonical_uuid(&room) && rows.next()?.is_none(),
        "invalid stored channel invite room"
    );
    Ok(Some(room))
}

/// Remap a stopped schema-12 copy before it is opened with destination accounts.
pub fn remap_channel_grants(config: &Config, mapping: &Path) -> Result<()> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let mut file = options
        .open(mapping)
        .context("open private grant mapping")?;
    let metadata = file.metadata()?;
    ensure!(metadata.is_file(), "grant mapping must be a regular file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            metadata.mode() & 0o077 == 0 && metadata.uid() == rustix::process::geteuid().as_raw(),
            "grant mapping must be private and owned by the current user"
        );
    }
    let mut input = String::new();
    file.read_to_string(&mut input)?;
    let mapping: Remap = toml::from_str(&input)
        .map_err(|error| anyhow::anyhow!("invalid grant mapping TOML: {}", error.message()))?;
    remap(config, mapping)
}

fn remap(config: &Config, mapping: Remap) -> Result<()> {
    ensure!(
        canonical_uuid(&mapping.source_room)
            && canonical_uuid(&mapping.destination_room)
            && mapping.source_room != mapping.destination_room,
        "grant remap requires distinct source and destination room UUIDs"
    );
    let accounts: BTreeSet<_> = config.accounts.iter().map(|a| a.name.as_str()).collect();
    let mut destinations = BTreeSet::new();
    ensure!(
        mapping
            .accounts
            .iter()
            .all(|(old, new)| canonical_account(old)
                && canonical_account(new)
                && accounts.contains(new.as_str())
                && destinations.insert(new)),
        "grant mapping must map canonical accounts to distinct configured destination accounts"
    );
    let mut db = super::open_database(&config.database, false)?;
    ensure!(
        super::check_schema(&db)? == VERSION,
        "grant remap requires a stopped schema-12 database copy"
    );
    super::configure_database(&db)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)?;
    apply_remap(&tx, mapping)?;
    tx.commit()?;
    Ok(())
}

fn apply_remap(tx: &Transaction<'_>, mapping: Remap) -> Result<()> {
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(
        version == VERSION,
        "grant remap requires a stopped schema-12 database copy"
    );
    let room = stored_room(tx)?;
    ensure!(
        room.as_deref() != Some(&mapping.destination_room),
        "grant remap already applied for this destination room"
    );
    ensure!(
        room.as_deref()
            .is_none_or(|room| room == mapping.source_room),
        "grant remap source room does not match the stored room"
    );
    validate(tx)?;
    tx.execute_batch(
        "CREATE TEMP TABLE access_remap(old TEXT PRIMARY KEY, new TEXT NOT NULL UNIQUE)",
    )?;
    {
        let mut insert = tx.prepare("INSERT INTO access_remap VALUES (?1,?2)")?;
        for (old, new) in &mapping.accounts {
            insert.execute(params![old, new])?;
        }
    }
    let incomplete: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM channel_invites WHERE account NOT IN (SELECT old FROM access_remap)
                       UNION ALL
                       SELECT 1 FROM channels WHERE founder NOT IN (SELECT old FROM access_remap))",
        [],
        |r| r.get(0),
    )?;
    ensure!(
        !incomplete,
        "incomplete grant mapping for the stored accounts"
    );
    // Copy before replacing so a permutation of names cannot collide with an old key.
    tx.execute_batch(
        "CREATE TEMP TABLE remapped_invites AS
           SELECT i.channel,m.new AS account,i.set_by,i.set_at
             FROM channel_invites i JOIN access_remap m ON i.account=m.old;
         DELETE FROM channel_invites;
         INSERT INTO channel_invites(channel,account,set_by,set_at)
           SELECT channel,account,set_by,set_at FROM remapped_invites;
         UPDATE channels SET founder=(SELECT new FROM access_remap WHERE old=channels.founder);",
    )?;
    tx.execute(
        "INSERT INTO channel_invite_room(slot,room) VALUES(1,?1)
         ON CONFLICT(slot) DO UPDATE SET room=excluded.room",
        [&mapping.destination_room],
    )?;
    Ok(())
}
