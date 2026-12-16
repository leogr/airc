use crate::protocol::{fold, valid_channel, valid_nick};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
};
use subtle::ConstantTimeEq;

/// Bound on `removed_channels`, so deletion intent stays small and every
/// reload or startup purge is bounded.
pub const MAX_REMOVED_CHANNELS: usize = 1024;
pub(crate) const MAX_OUTBOUND_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server_name: String,
    /// TCP IRC listener; exactly one of `listen` and `listen_unix` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<SocketAddr>,
    /// Unix IRC listener. Unix mode never opens a TCP listener.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_unix: Option<PathBuf>,
    /// Server-only control socket, outside every listener directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_unix: Option<PathBuf>,
    /// Desired membership generation reported and enforced by control reload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership_generation: Option<u64>,
    pub database: PathBuf,
    #[serde(default)]
    pub allow_insecure: bool,
    #[serde(default)]
    pub allow_private_messages: bool,
    /// Explicit deletion intent: canonical names of channels whose stored
    /// state reload and startup purge. Only a listed name absent from
    /// `channels` is deleted; omission alone never deletes anything.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_channels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archived_channels: Vec<ChannelIdentity>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restore_channels: Vec<ChannelIdentity>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purge_archived_channels: Vec<ChannelIdentity>,
    pub tls: Option<Tls>,
    #[serde(default)]
    pub limits: Limits,
    pub accounts: Vec<Account>,
    pub channels: Vec<Channel>,
    pub artifacts: Option<Artifacts>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub connections: usize,
    pub outbound_queue: usize,
    pub history_per_channel: usize,
    pub history_page: usize,
    pub history_days: u32,
    /// Combined text bytes of one draft/multiline message.
    pub multiline_bytes: usize,
    /// PRIVMSG/NOTICE lines in one draft/multiline message.
    pub multiline_lines: usize,
    /// Encoded bytes queued for one connection before it is disconnected.
    pub outbound_bytes: usize,
    /// Encoded bytes of one CHATHISTORY page; a page always holds one message.
    pub history_page_bytes: usize,
}

/// Worst-case encoded size of one relayed multiline message: content, a
/// bounded per-line prefix/tag overhead, plus opening and closing BATCH lines.
pub fn multiline_wire_bytes(limits: &Limits) -> usize {
    limits.multiline_bytes + limits.multiline_lines * 256 + 2 * 4608
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 128,
            outbound_queue: 256,
            history_per_channel: 10_000,
            history_page: 100,
            history_days: 30,
            multiline_bytes: 64 * 1024,
            multiline_lines: 1024,
            outbound_bytes: 4 * 1024 * 1024,
            history_page_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub name: String,
    pub token_sha256: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub system_publish: Vec<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Channel {
    pub name: String,
    /// The last applied roster is import input for stores older than schema 12.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<String>>,
    #[serde(default)]
    pub operators: Vec<String>,
    #[serde(default)]
    pub moderated: bool,
    /// Used when a channel identity is created. Existing mode lives in SQLite.
    #[serde(default, skip_serializing_if = "InitialChannelMode::is_closed")]
    pub initial_mode: InitialChannelMode,
    /// Account designated to hold the founding grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub founder: Option<String>,
}

impl Channel {
    pub(crate) fn legacy_members(&self) -> &[String] {
        self.members.as_deref().unwrap_or_default()
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InitialChannelMode {
    Open,
    #[default]
    Closed,
}

impl InitialChannelMode {
    pub(crate) fn is_closed(&self) -> bool {
        matches!(self, Self::Closed)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChannelIdentity {
    pub name: String,
    pub id: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Artifacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<SocketAddr>,
    /// Unix artifact listener; `public_url` then only names links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_unix: Option<PathBuf>,
    pub public_url: String,
    #[serde(default = "artifact_bytes")]
    pub max_bytes: usize,
    #[serde(default = "artifact_count")]
    pub per_channel: usize,
}
fn artifact_bytes() -> usize {
    4 * 1024 * 1024
}
fn artifact_count() -> usize {
    32
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        Ok(Self::load_with_digest(path)?.0)
    }

    /// Load and validate, returning the SHA-256 of exactly the bytes parsed.
    pub fn load_with_digest(path: &Path) -> Result<(Self, String)> {
        let bytes = std::fs::read(path).context("read server configuration")?;
        let digest = token_hash_bytes(&bytes);
        let mut config: Self = toml::from_str(
            std::str::from_utf8(&bytes).context("server configuration is not UTF-8")?,
        )
        .context("parse server configuration")?;
        let path = std::path::absolute(path)?;
        let parent = path.parent().unwrap_or(Path::new("/"));
        config.database = parent.join(&config.database);
        for socket in [
            config.listen_unix.as_mut(),
            config.control_unix.as_mut(),
            config
                .artifacts
                .as_mut()
                .and_then(|a| a.listen_unix.as_mut()),
        ]
        .into_iter()
        .flatten()
        {
            *socket = parent.join(&*socket);
        }
        if let Some(tls) = &mut config.tls {
            tls.certificate = parent.join(&tls.certificate);
            tls.private_key = parent.join(&tls.private_key);
        }
        config.validate()?;
        Ok((config, digest))
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.server_name.is_empty()
                && self.server_name.len() <= 63
                && self
                    .server_name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b)),
            "invalid server_name"
        );
        match (&self.listen, &self.listen_unix) {
            (Some(listen), None) => ensure!(
                listen.ip().is_loopback() || self.tls.is_some() || self.allow_insecure,
                "non-loopback IRC requires TLS or explicit allow_insecure"
            ),
            (None, Some(path)) => {
                unix_path(path)?;
                ensure!(
                    self.tls.is_none() && !self.allow_insecure,
                    "listen_unix excludes tls and allow_insecure"
                );
                ensure!(
                    self.artifacts
                        .as_ref()
                        .is_none_or(|a| a.listen_unix.is_some()),
                    "listen_unix requires [artifacts] listen_unix; Unix mode opens no TCP listener"
                );
            }
            _ => anyhow::bail!("configure exactly one of listen and listen_unix"),
        }
        if let Some(control) = &self.control_unix {
            unix_path(control)?;
            ensure!(
                self.membership_generation.is_some(),
                "control_unix requires membership_generation"
            );
            let directory = control.parent().unwrap_or(control);
            for listener in [
                self.listen_unix.as_deref(),
                self.artifacts
                    .as_ref()
                    .and_then(|a| a.listen_unix.as_deref()),
            ]
            .into_iter()
            .flatten()
            {
                let shared = listener.parent().unwrap_or(listener);
                ensure!(
                    !directory.starts_with(shared) && !shared.starts_with(directory),
                    "control_unix must not share or nest with a listener directory"
                );
            }
        }
        ensure!(
            (1..=4096).contains(&self.limits.connections),
            "invalid connection limit"
        );
        ensure!(
            (8..=4096).contains(&self.limits.outbound_queue),
            "invalid outbound queue limit"
        );
        ensure!(
            (1..=500).contains(&self.limits.history_page)
                && self.limits.outbound_queue >= self.limits.history_page + 8,
            "history_page must fit outbound_queue with 8 slots spare"
        );
        ensure!(
            (1..=100_000).contains(&self.limits.history_per_channel)
                && (1..=3650).contains(&self.limits.history_days),
            "invalid history retention"
        );
        ensure!(
            (1024..=1024 * 1024).contains(&self.limits.multiline_bytes)
                && (2..=4096).contains(&self.limits.multiline_lines),
            "multiline_bytes must be 1 KiB-1 MiB and multiline_lines 2-4096"
        );
        ensure!(
            (64 * 1024..=64 * 1024 * 1024).contains(&self.limits.history_page_bytes)
                && self.limits.outbound_bytes <= MAX_OUTBOUND_BYTES
                && self.limits.outbound_bytes
                    >= 2 * multiline_wire_bytes(&self.limits) + self.limits.history_page_bytes,
            "outbound_bytes must hold two maximal multiline messages plus history_page_bytes"
        );
        let mut accounts = BTreeSet::new();
        for account in &self.accounts {
            ensure!(
                valid_nick(&account.name)
                    && account.name == fold(&account.name)
                    && accounts.insert(account.name.clone()),
                "account names must be unique, canonical IRC names"
            );
            ensure!(
                account.token_sha256.len() == 64
                    && account
                        .token_sha256
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
                "invalid token hash for {}",
                account.name
            );
        }
        ensure!(!accounts.is_empty(), "at least one account required");
        let mut channels = BTreeSet::new();
        for channel in &self.channels {
            ensure!(
                valid_channel(&channel.name) && channels.insert(fold(&channel.name)),
                "invalid or duplicate channel"
            );
            ensure!(
                channel.operators.iter().all(|a| accounts.contains(a)),
                "operators must be configured accounts for {}",
                channel.name
            );
            ensure!(
                channel
                    .founder
                    .as_ref()
                    .is_none_or(|founder| channel.operators.contains(founder)),
                "founder must be an eligible operator for {}",
                channel.name
            );
        }
        ensure!(
            !channels.is_empty() && channels.len() <= 128,
            "configure 1 to 128 channels"
        );
        for account in &self.accounts {
            if account.system_publish.as_slice() == ["*"] {
                continue;
            }
            let mut granted = BTreeSet::new();
            for name in &account.system_publish {
                ensure!(
                    channels.contains(name) && granted.insert(name),
                    "system_publish for {} must list distinct canonical active channels or only '*'",
                    account.name
                );
            }
        }
        ensure!(
            self.removed_channels.len() <= MAX_REMOVED_CHANNELS,
            "removed_channels lists at most {MAX_REMOVED_CHANNELS} channels"
        );
        let mut removed = BTreeSet::new();
        for name in &self.removed_channels {
            ensure!(
                valid_channel(name) && *name == fold(name) && removed.insert(name.as_str()),
                "removed_channels must list unique canonical channel names"
            );
            ensure!(
                !channels.contains(name),
                "{name} cannot be both configured and removed"
            );
        }
        ensure!(
            self.restore_channels.len() <= MAX_REMOVED_CHANNELS
                && self.purge_archived_channels.len() <= MAX_REMOVED_CHANNELS,
            "too many channel restore or purge requests"
        );
        let mut lifecycle_names = removed;
        let mut lifecycle_ids = BTreeSet::new();
        for (intents, active) in [
            (&self.archived_channels, false),
            (&self.restore_channels, true),
            (&self.purge_archived_channels, false),
        ] {
            for entry in intents {
                ensure!(
                    valid_channel(&entry.name)
                        && entry.name == fold(&entry.name)
                        && lifecycle_names.insert(&entry.name)
                        && lifecycle_ids.insert(&entry.id)
                        && uuid::Uuid::parse_str(&entry.id)
                            .is_ok_and(|id| id.to_string() == entry.id),
                    "invalid or conflicting channel lifecycle identity"
                );
                ensure!(
                    channels.contains(&entry.name) == active,
                    "invalid active catalog for {}",
                    entry.name
                );
            }
        }
        if let Some(a) = &self.artifacts {
            match (&a.listen, &a.listen_unix) {
                (Some(listen), None) => ensure!(
                    self.listen.is_some() && (listen.ip().is_loopback() || self.allow_insecure),
                    "artifact HTTP requires loopback or explicit allow_insecure; use a TLS reverse proxy remotely"
                ),
                (None, Some(path)) => {
                    unix_path(path)?;
                    ensure!(
                        self.listen_unix.is_some(),
                        "[artifacts] listen_unix requires listen_unix for IRC"
                    );
                }
                _ => anyhow::bail!("configure exactly one artifact listen and listen_unix"),
            }
            let url = reqwest::Url::parse(&a.public_url).context("invalid artifact public_url")?;
            ensure!(
                ["http", "https"].contains(&url.scheme())
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.path() == "/"
                    && a.public_url.len() < 160
                    && !a.public_url.contains(char::is_whitespace),
                "public_url must be an HTTP(S) origin without credentials"
            );
            ensure!(
                url.scheme() == "https"
                    || a.listen_unix.is_some()
                    || self.allow_insecure
                    || url.host_str().is_some_and(|h| h == "localhost"
                        || h.parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())),
                "remote artifact URLs require HTTPS"
            );
            ensure!(
                (1..=16 * 1024 * 1024).contains(&a.max_bytes)
                    && (1..=1024).contains(&a.per_channel),
                "invalid artifact limits"
            );
        }
        Ok(())
    }

    pub fn authenticate(&self, name: &str, token: &str) -> Option<String> {
        let hash = token_hash(token);
        self.accounts
            .iter()
            .find(|a| {
                a.name == fold(name) && bool::from(a.token_sha256.as_bytes().ct_eq(hash.as_bytes()))
            })
            .map(|a| a.name.clone())
    }

    pub(crate) fn system_publish_grant(&self, account: &str) -> &[String] {
        self.accounts
            .iter()
            .find(|entry| entry.name == account)
            .map_or(&[], |entry| entry.system_publish.as_slice())
    }
}

/// Socket paths are absolute after loading and fit `sockaddr_un`.
fn unix_path(path: &Path) -> Result<()> {
    ensure!(
        path.is_absolute()
            && path.file_name().is_some()
            && path.as_os_str().len() < 100
            && !path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir)),
        "Unix socket paths must be absolute, without '..', and shorter than 100 bytes"
    );
    Ok(())
}

pub fn token_hash(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}
pub fn token_hash_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn new_token() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Credentials/configuration are created without overwriting anything, mode 0600.
pub fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_decoding_distinguishes_absent_and_empty_legacy_rosters() {
        let without_members: Channel = toml::from_str("name = '#work'").unwrap();
        assert!(without_members.members.is_none());
        assert!(without_members.initial_mode.is_closed());
        let with_empty: Channel =
            toml::from_str("name = '#work'\nmembers = []\ninitial_mode = 'open'").unwrap();
        assert_eq!(with_empty.members, Some(Vec::new()));
        assert!(!with_empty.initial_mode.is_closed());
        for invalid in [
            "members = 'alice'",
            "initial_mode = 'private'",
            "member = []",
        ] {
            assert!(toml::from_str::<Channel>(&format!("name = '#work'\n{invalid}")).is_err());
        }
    }
}
