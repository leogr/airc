//! Persistent IRC connection with a bounded, cursor-addressed JSONL frontend.
pub(crate) mod invites;
mod stream_invites;

use crate::{
    multiline::{self, Assembler, Limits},
    pins,
    protocol::{
        CATCH_UP, INVITES_CAP, LISTENER_CAP, MAX_LINE, Message, NICK_REGAIN, READ_ID_CAP,
        READ_ID_DEPENDENCIES, READ_ID_REPLY, READ_ID_REQUEST, fold, read_line, valid_channel,
        valid_nick,
    },
    system, transport,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    time::Duration,
};
use stream_invites::StreamInvites;
use tokio::{
    io::{AsyncBufRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub port: u16,
    #[serde(default = "yes")]
    pub tls: bool,
    #[serde(default)]
    pub allow_insecure: bool,
    pub ca_certificate: Option<PathBuf>,
    pub proxy: Option<String>,
    pub account: String,
    pub token_file: PathBuf,
    pub nick: String,
    #[serde(default)]
    pub channels: Vec<String>,
    pub artifact_url: Option<String>,
    /// Unix IRC endpoint; excludes host, port, proxy and TLS settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unix: Option<PathBuf>,
    /// Unix artifact endpoint; excludes `artifact_url`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_unix: Option<PathBuf>,
    /// Take over this account's other session holding `nick` at registration
    /// (`REGAIN`), instead of failing with NICK_HELD. Off unless configured.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub regain: bool,
    /// Input-only hint for an existing managed participant's old #space seed.
    #[serde(default, skip_serializing)]
    pub previous_space_seed: bool,
}
fn yes() -> bool {
    true
}

impl ClientConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        let path = std::path::absolute(path)?;
        let parent = path.parent().unwrap_or(Path::new("/"));
        config.token_file = parent.join(&config.token_file);
        config.ca_certificate = config.ca_certificate.map(|p| parent.join(p));
        config.unix = config.unix.map(|p| parent.join(p));
        config.artifact_unix = config.artifact_unix.map(|p| parent.join(p));
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        if let Some(proxy) = &self.proxy {
            transport::proxy_url(proxy)?;
        }
        ensure!(
            valid_nick(&self.nick) && valid_nick(&self.account),
            "invalid nick or account"
        );
        ensure!(
            self.channels.len() <= 128 && self.channels.iter().all(|c| valid_channel(c)),
            "invalid channels"
        );
        ensure!(
            !self.previous_space_seed || self.unix.is_some(),
            "previous_space_seed requires unix"
        );
        if let Some(path) = &self.unix {
            // Unix mode has no network fallback: every TCP setting is refused.
            ensure!(
                path.is_absolute()
                    && path.as_os_str().len() < 100
                    && self.host.is_empty()
                    && self.port == 0
                    && self.proxy.is_none()
                    && self.ca_certificate.is_none()
                    && !self.allow_insecure,
                "unix excludes host, port, proxy, ca_certificate and allow_insecure"
            );
        } else {
            ensure!(
                !self.host.is_empty() && self.port != 0,
                "configure host and port, or unix"
            );
            ensure!(
                self.tls
                    || self.allow_insecure
                    || self
                        .host
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback()),
                "remote connections require TLS or explicit allow_insecure"
            );
        }
        if let Some(path) = &self.artifact_unix {
            ensure!(
                path.is_absolute()
                    && path.as_os_str().len() < 100
                    && self.unix.is_some()
                    && self.artifact_url.is_none(),
                "artifact_unix requires unix and excludes artifact_url"
            );
        }
        if let Some(url) = &self.artifact_url {
            let url = reqwest::Url::parse(url)?;
            ensure!(
                url.username().is_empty()
                    && url.password().is_none()
                    && url.path() == "/"
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "artifact_url must be an origin"
            );
            ensure!(
                url.scheme() == "https"
                    || (url.scheme() == "http"
                        && (self.allow_insecure
                            || url.host_str().is_some_and(|h| h
                                .parse::<std::net::IpAddr>()
                                .is_ok_and(|ip| ip.is_loopback())))),
                "artifact URL requires HTTPS or explicit allow_insecure"
            );
        }
        Ok(())
    }
    fn token(&self) -> Result<String> {
        let token = std::fs::read_to_string(&self.token_file).context("read token file")?;
        let token = token.trim().to_owned();
        ensure!(
            token.len() >= 32 && token.len() <= 256 && !token.contains(['\r', '\n', '\0', ':']),
            "invalid token file"
        );
        Ok(token)
    }
}

pub struct Connection {
    /// Each item is written contiguously, so one multiline batch is never
    /// interleaved with keepalive replies.
    pub outbound: mpsc::Sender<Vec<Message>>,
    /// Inbound events; negotiated multiline batches arrive as one message.
    pub inbound: mpsc::Receiver<Message>,
    pub capabilities: BTreeSet<String>,
    server_name: String,
    /// Server multiline limits when draft/multiline was negotiated.
    pub multiline: Option<Limits>,
    task: tokio::task::JoinHandle<()>,
}
#[cfg(test)]
impl Connection {
    pub(crate) fn test_transport() -> (Self, mpsc::Sender<Message>, mpsc::Receiver<Vec<Message>>) {
        let (outbound, outgoing) = mpsc::channel(8);
        let (incoming, inbound) = mpsc::channel(8);
        let connection = Self {
            outbound,
            inbound,
            capabilities: BTreeSet::new(),
            server_name: "test.airc".into(),
            multiline: None,
            task: tokio::spawn(std::future::pending()),
        };
        (connection, incoming, outgoing)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Connect without draft/multiline: other participants' batches arrive as the
/// server's fallback lines (JSONL version 1 behavior).
pub async fn connect(config: &ClientConfig) -> Result<Connection> {
    connect_with(config, false).await
}

/// Connect, negotiating draft/multiline when `multiline` is requested and the
/// server advertises limits within this client's bounds.
pub async fn connect_with(config: &ClientConfig, multiline: bool) -> Result<Connection> {
    connect_options(config, multiline, false, false, ConnectionMode::Passive).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnectionMode {
    Passive,
    Named,
    JsonlControls,
    AutoInvites,
}

async fn connect_options(
    config: &ClientConfig,
    multiline: bool,
    pins: bool,
    want_system: bool,
    mode: ConnectionMode,
) -> Result<Connection> {
    config.validate()?;
    let token = config.token()?;
    tokio::time::timeout(
        Duration::from_secs(20),
        open_connection(
            config,
            &token,
            multiline,
            pins,
            want_system,
            &config.channels,
            mode,
        ),
    )
    .await
    .context("connection/authentication timed out")?
    .map(|startup| startup.connection)
}

/// One connection owns the sequence, including startup JOINs and later reads.
#[derive(Default)]
pub(crate) struct ReadIds(Option<u64>);

impl ReadIds {
    pub fn new(enabled: bool) -> Self {
        Self(enabled.then_some(0))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub fn label(&mut self, message: &mut Message) -> Result<Option<String>> {
        let Some(last) = &mut self.0 else {
            return Ok(None);
        };
        *last = last.checked_add(1).context("read request IDs exhausted")?;
        let label = format!("{:016x}", *last);
        message.tags.insert(READ_ID_REQUEST.into(), label.clone());
        Ok(Some(label))
    }
}

pub(crate) struct NamedStartup {
    pub connection: Connection,
    pub server_name: String,
}

#[cfg(unix)]
pub(crate) async fn connect_named(config: &ClientConfig) -> Result<NamedStartup> {
    config.validate()?;
    let token = config.token()?;
    open_connection(
        config,
        &token,
        true,
        false,
        true,
        &[],
        ConnectionMode::Named,
    )
    .await
}

/// AIRC's authoritative connection prefix, not a display nick or client tag.
pub(crate) fn own_prefix(message: &Message, nick: &str, account: &str) -> bool {
    message
        .prefix
        .as_deref()
        .and_then(|prefix| prefix.split_once('!'))
        .is_some_and(|(sender, userhost)| {
            fold(sender) == fold(nick) && userhost == format!("{account}@airc")
        })
}

pub(crate) fn server_numeric(message: &Message, server: &str, nick: &str) -> bool {
    message.prefix.as_deref() == Some(server)
        && message
            .params
            .first()
            .is_some_and(|recipient| fold(recipient) == fold(nick))
}

async fn open_connection(
    config: &ClientConfig,
    token: &str,
    want_multiline: bool,
    want_pins: bool,
    want_system: bool,
    channels: &[String],
    mode: ConnectionMode,
) -> Result<NamedStartup> {
    let partial = mode == ConnectionMode::Named;
    let scoped_joins = matches!(mode, ConnectionMode::Named | ConnectionMode::AutoInvites);
    let stream = match &config.unix {
        Some(path) => transport::connect_unix(path).await?,
        None => {
            transport::connect(
                &config.host,
                config.port,
                config.tls,
                config.ca_certificate.as_deref(),
                config.proxy.as_deref(),
            )
            .await?
        }
    };
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    let mut capabilities = BTreeSet::new();
    let mut offered_multiline = None;
    write_message(&mut writer, Message::new("CAP", ["LS", "302"])).await?;
    write_message(
        &mut writer,
        Message::new("USER", [&config.account, "0", "*", "AIRC agent"]),
    )
    .await?;
    let server_name = loop {
        let line = read_line(&mut reader, MAX_LINE)
            .await?
            .context("connection closed during authentication")?;
        let m = Message::parse(&line)?;
        match m.command.as_str() {
            "CAP" if m.params.get(1).is_some_and(|s| s == "LS") => {
                let offered = m.params.last().context("invalid CAP response")?;
                ensure!(
                    offered
                        .split_whitespace()
                        .any(|s| s == "sasl" || s.starts_with("sasl=")),
                    "server lacks SASL"
                );
                ensure!(
                    !config.regain || offered.split_whitespace().any(|s| s == NICK_REGAIN),
                    "server lacks nick regain"
                );
                offered_multiline = offered
                    .split_whitespace()
                    .find_map(|s| s.strip_prefix(&format!("{}=", multiline::CAP)))
                    .and_then(Limits::parse)
                    .filter(|_| want_multiline);
                let requested = [
                    "sasl",
                    "message-tags",
                    "server-time",
                    "batch",
                    "echo-message",
                    "account-tag",
                    "away-notify",
                    LISTENER_CAP,
                    "draft/chathistory",
                    multiline::CAP,
                    NICK_REGAIN,
                    pins::CAP,
                    pins::READ_CAP,
                    system::CAP,
                    system::CHANNELS,
                    CATCH_UP,
                    READ_ID_CAP,
                    INVITES_CAP,
                ]
                .into_iter()
                .filter(|c| {
                    let has = |name| {
                        offered
                            .split_whitespace()
                            .any(|s| s.split('=').next() == Some(name))
                    };
                    (*c != multiline::CAP || offered_multiline.is_some())
                        && (*c != LISTENER_CAP || partial || want_pins)
                        && (!matches!(*c, pins::CAP | pins::READ_CAP)
                            || (want_pins && has(pins::CAP) && has("message-tags") && has("batch")))
                        && (!matches!(*c, system::CAP | system::CHANNELS)
                            || (want_system
                                && has(system::CAP)
                                && has("message-tags")
                                && has("server-time")
                                && has("batch")))
                        && (*c != CATCH_UP || (partial && has("batch")))
                        && (*c != INVITES_CAP
                            || (mode != ConnectionMode::Passive && has("message-tags")))
                        && (*c != READ_ID_CAP
                            || (scoped_joins && READ_ID_DEPENDENCIES.iter().all(|cap| has(*cap))))
                        && has(c)
                })
                .collect::<Vec<_>>()
                .join(" ");
                write_message(&mut writer, Message::new("CAP", ["REQ", &requested])).await?;
            }
            "CAP" if m.params.get(1).is_some_and(|s| s == "ACK") => {
                capabilities.extend(
                    m.params
                        .last()
                        .into_iter()
                        .flat_map(|s| s.split_whitespace())
                        .map(str::to_owned),
                );
                write_message(&mut writer, Message::new("AUTHENTICATE", ["PLAIN"])).await?;
            }
            "CAP" if m.params.get(1).is_some_and(|s| s == "NAK") => {
                bail!("capability negotiation rejected")
            }
            "AUTHENTICATE" if m.params.first().is_some_and(|s| s == "+") => {
                let encoded = STANDARD.encode(format!("\0{}\0{token}", config.account));
                for chunk in encoded.as_bytes().chunks(400) {
                    write_message(
                        &mut writer,
                        Message::new("AUTHENTICATE", [std::str::from_utf8(chunk)?]),
                    )
                    .await?;
                }
                if encoded.len() % 400 == 0 {
                    write_message(&mut writer, Message::new("AUTHENTICATE", ["+"])).await?;
                }
            }
            "903" => {
                // The nickname follows authentication, so the server can tell
                // this account's own sessions apart from another account's.
                let command = if config.regain { "REGAIN" } else { "NICK" };
                write_message(&mut writer, Message::new(command, [&config.nick])).await?;
                write_message(&mut writer, Message::new("CAP", ["END"])).await?;
            }
            "001" => {
                // Named sessions correlate later numerics with this server name.
                let server = m.prefix.clone().unwrap_or_default();
                ensure!(
                    !scoped_joins
                        || (!server.is_empty()
                            && !server.contains(['!', '@'])
                            && server_numeric(&m, &server, &config.nick)),
                    "invalid registration identity"
                );
                break server;
            }
            "PING" => write_message(&mut writer, Message::new("PONG", m.params)).await?,
            "ERROR" | "432" | "433" | "464" | "904" | "905" | "906" => {
                bail!("IRC registration failed ({})", m.command)
            }
            "FAIL"
                if matches!(
                    m.params.first().map(String::as_str),
                    Some("NICK" | "REGAIN")
                ) =>
            {
                let code = m.params.get(1).map_or("FAIL", String::as_str);
                bail!("IRC registration failed ({code})")
            }
            _ => {}
        }
    };
    ensure!(
        !capabilities.contains(READ_ID_CAP)
            || (scoped_joins
                && READ_ID_DEPENDENCIES
                    .iter()
                    .all(|cap| capabilities.contains(*cap))),
        "invalid read-id capability acknowledgment"
    );
    let negotiated = offered_multiline
        .filter(|_| capabilities.contains(multiline::CAP) && capabilities.contains("batch"));
    let mut assembler = negotiated.map(Assembler::new);
    let mut system_input = SystemInput {
        enabled: system::enabled(&capabilities),
        routed: system::channels_enabled(&capabilities),
        nick: config.nick.clone(),
        joined: BTreeMap::new(),
        history: None,
        named: partial,
    };
    let account = config.account.clone();
    // Named sessions report their own flag but keep peer flags out of history,
    // notifications and counters. JSONL v1 never negotiates this extension.
    let listener_events = !partial && capabilities.contains(LISTENER_CAP);
    let mut startup = Vec::new();
    // Generic JSONL startup retains the legacy JOIN/NAMES handshake.
    for channel in channels.iter().filter(|_| !partial) {
        write_message(&mut writer, Message::new("JOIN", [channel])).await?;
        loop {
            let line = read_line(&mut reader, MAX_LINE)
                .await?
                .context("connection closed while joining")?;
            let mut message = Message::parse(&line)?;
            if message.command == "PING" {
                write_message(&mut writer, Message::new("PONG", message.params)).await?;
                continue;
            }
            if (message.command == "LISTENER" && !listener_events)
                || !system_input.observe(&mut message, &server_name, &account)?
            {
                continue;
            }
            ensure!(
                (message.command == "422" || !message.command.starts_with(['4', '5']))
                    && message.command != "ERROR",
                "channel join failed ({})",
                message.command
            );
            let joined = message.command == "366"
                && message
                    .params
                    .get(1)
                    .is_some_and(|name| fold(name) == fold(channel));
            match &mut assembler {
                Some(assembler) => startup.extend(assembler.push(message)),
                None => startup.push(message),
            }
            ensure!(startup.len() <= 512, "startup event buffer exceeded");
            if joined {
                break;
            }
        }
    }
    let (outbound, mut outgoing) = mpsc::channel::<Vec<Message>>(32);
    let (incoming, inbound) = mpsc::channel(512);
    for message in startup {
        incoming.try_send(message)?;
    }
    let (pong, mut pongs) = mpsc::channel::<Message>(8);
    let origin = server_name.clone();
    let expected_join = std::sync::Mutex::new(None::<ExpectedJoin>);
    let task = tokio::spawn(async move {
        let input = async {
            while let Ok(Some(line)) = read_line(&mut reader, MAX_LINE).await {
                let Ok(mut m) = Message::parse(&line) else {
                    break;
                };
                if m.command == "PING" {
                    if pong.send(Message::new("PONG", m.params)).await.is_err() {
                        break;
                    }
                    continue;
                }
                if m.command == "LISTENER" && !listener_events {
                    continue;
                }
                if scoped_joins
                    && m.command == "JOIN"
                    && own_prefix(&m, &system_input.nick, &account)
                    && expected_join
                        .lock()
                        .unwrap()
                        .take_if(|expected| expected.matches(&m))
                        .is_none()
                {
                    continue;
                }
                match system_input.observe(&mut m, &origin, &account) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => {
                        let _ = incoming
                            .send(Message::new("ERROR", [error.to_string()]))
                            .await;
                        break;
                    }
                }
                // A named history collector owns the nested multiline state
                // for its page. Retiring the page also drops its partial batches.
                let nested = partial && m.command == "BATCH" && m.tags.contains_key("batch");
                let events = match &mut assembler {
                    Some(assembler) if !nested => assembler.push(m),
                    _ => vec![m],
                };
                for event in events {
                    if incoming.send(event).await.is_err() {
                        return;
                    }
                }
            }
        };
        let output = async {
            loop {
                let frames = tokio::select! {
                    message = pongs.recv() => message.map(|m| vec![m]),
                    frames = outgoing.recv() => frames,
                };
                let Some(frames) = frames else {
                    break;
                };
                let written = tokio::time::timeout(Duration::from_secs(30), async {
                    for message in frames {
                        if scoped_joins && message.command == "JOIN" {
                            let expected = ExpectedJoin::from_request(&message)
                                .context("invalid named JOIN request")?;
                            *expected_join.lock().unwrap() = Some(expected);
                        }
                        write_message(&mut writer, message).await?;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await;
                if !matches!(written, Ok(Ok(()))) {
                    break;
                }
            }
        };
        tokio::select! { _ = input => {}, _ = output => {} }
    });
    Ok(NamedStartup {
        connection: Connection {
            outbound,
            inbound,
            server_name: server_name.clone(),
            multiline: negotiated,
            task,
            capabilities,
        },
        server_name,
    })
}

struct ExpectedJoin {
    channel: String,
    label: Option<String>,
}

impl ExpectedJoin {
    fn from_request(request: &Message) -> Option<Self> {
        let [channel] = request.params.as_slice() else {
            return None;
        };
        (request.command == "JOIN" && valid_channel(channel)).then(|| Self {
            channel: fold(channel),
            label: request.tags.get(READ_ID_REQUEST).cloned(),
        })
    }

    fn matches(&self, reply: &Message) -> bool {
        reply.command == "JOIN"
            && reply.tags.get(READ_ID_REPLY) == self.label.as_ref()
            && !reply.tags.contains_key("batch")
            && reply
                .params
                .first()
                .is_some_and(|channel| fold(channel) == self.channel)
    }
}

/// Track confirmed membership before buffering so a compact mask is always
/// expanded against the JOIN set in effect at that position on the socket.
struct SystemInput {
    enabled: bool,
    routed: bool,
    nick: String,
    joined: BTreeMap<String, String>,
    history: Option<(String, String)>,
    named: bool,
}

impl SystemInput {
    fn observe(&mut self, message: &mut Message, server: &str, account: &str) -> Result<bool> {
        if self.routed && !message.tags.contains_key("batch") {
            let from_server = message.prefix.as_deref() == Some(server);
            match (message.command.as_str(), message.params.as_slice()) {
                ("BATCH", [start, kind, channel])
                    if from_server && kind == "chathistory" && valid_channel(channel) =>
                {
                    if !self.named
                        && let Some(id) = start.strip_prefix('+').filter(|id| !id.is_empty())
                    {
                        self.history = Some((id.into(), fold(channel)));
                    }
                }
                ("BATCH", [end]) if from_server => {
                    if self
                        .history
                        .as_ref()
                        .is_some_and(|(id, _)| end.strip_prefix('-') == Some(id))
                    {
                        self.history = None;
                    }
                }
                ("JOIN", [name, ..])
                    if valid_channel(name) && own_prefix(message, &self.nick, account) =>
                {
                    self.joined.insert(fold(name), name.clone());
                    ensure!(
                        self.joined.len() <= system::MAX_TARGETS,
                        "GAP: SYSTEM JOIN bound exceeded"
                    );
                }
                ("PART", [name, ..]) if own_prefix(message, &self.nick, account) => {
                    self.joined.remove(&fold(name));
                }
                ("KICK", [name, nick, ..]) if fold(nick) == fold(&self.nick) => {
                    self.joined.remove(&fold(name));
                }
                ("NICK", [nick])
                    if valid_nick(nick) && own_prefix(message, &self.nick, account) =>
                {
                    self.nick.clone_from(nick);
                }
                _ => {}
            }
        }
        if message.command != "SYSTEM" {
            return Ok(true);
        }
        if !self.enabled {
            return Ok(false);
        }
        let route = message.tags.get(system::CHANNELS);
        let ack = message.params.first().is_some_and(|field| field == "ACK");
        if message.prefix.as_deref() != Some(server) {
            ensure!(
                !self.routed || (ack && route.is_none()),
                "GAP: invalid SYSTEM server prefix"
            );
            return Ok(false);
        }
        if ack {
            return Ok(route.is_none());
        }
        let batch = message.tags.get("batch");
        if !self.routed {
            return Ok(route.is_none() && system::record(message).is_some());
        }
        let record = system::record(message).context("GAP: invalid SYSTEM record")?;
        ensure!(
            (self.named && batch.is_some()) || self.joined.contains_key(&fold(record.target)),
            "GAP: SYSTEM target is outside the confirmed JOIN set"
        );
        if let Some(batch) = batch {
            ensure!(
                route.is_none()
                    && (self.named
                        || self
                            .history
                            .as_ref()
                            .is_some_and(|(id, name)| id == batch && name == &fold(record.target))),
                "GAP: SYSTEM history has invalid batch or routing"
            );
        } else {
            let route = route.context("GAP: SYSTEM live routing is missing")?;
            let expanded = system::expand_route(route, record.target, &self.joined)
                .context("GAP: invalid SYSTEM live routing")?;
            message.tags.insert(system::CHANNELS.into(), expanded);
        }
        Ok(true)
    }
}

async fn write_message(writer: &mut (impl AsyncWrite + Unpin), message: Message) -> Result<()> {
    writer.write_all(message.encode()?.as_bytes()).await?;
    Ok(())
}

#[derive(Debug, Deserialize)]
struct Request {
    id: Value,
    #[serde(flatten)]
    op: Operation,
}
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Read {
        #[serde(default)]
        after: u64,
        #[serde(default = "page")]
        limit: usize,
        #[serde(default)]
        wait_ms: u64,
    },
    Send {
        target: String,
        text: String,
        reply_to: Option<String>,
        /// Staged artifacts this one message publishes, at their markers.
        #[serde(default)]
        attach: Option<Vec<crate::attachments::Attach>>,
    },
    Join {
        channel: String,
    },
    Part {
        channel: String,
    },
    Topic {
        channel: String,
        #[serde(default, deserialize_with = "optional_text")]
        text: Option<String>,
    },
    Invite {
        channel: String,
        nick: String,
    },
    Kick {
        channel: String,
        nick: String,
    },
    Members {
        channel: String,
    },
    Who {
        channel: String,
    },
    Away {
        reason: String,
    },
    Back,
    History {
        channel: String,
        #[serde(default = "latest")]
        direction: String,
        #[serde(default = "star")]
        reference: String,
        #[serde(default = "page")]
        limit: usize,
    },
    PinsList {
        channel: String,
        #[serde(default = "star")]
        cursor: String,
        limit: usize,
    },
    PinsRead {
        channel: String,
        #[serde(default = "star")]
        cursor: String,
        limit: usize,
    },
    PinsState {
        channel: String,
        msgids: Vec<String>,
    },
    PinsAdd {
        channel: String,
        msgid: String,
    },
    PinsRemove {
        channel: String,
        msgid: String,
    },
    SystemPublish {
        target: SystemTargets,
        version: u8,
        kind: String,
        severity: system::Severity,
        text: String,
        #[serde(default, deserialize_with = "system_data")]
        data: Option<Value>,
    },
    Mode {
        channel: String,
        modes: String,
        nick: Option<String>,
    },
    Typing {
        channel: String,
        active: bool,
    },
    Upload {
        channel: String,
        path: PathBuf,
    },
    Download {
        artifact: String,
        path: PathBuf,
    },
    Quit,
}
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SystemTargets {
    One(String),
    Several(Vec<String>),
}
fn page() -> usize {
    50
}
fn latest() -> String {
    "LATEST".into()
}
fn star() -> String {
    "*".into()
}

#[derive(Serialize)]
struct Event {
    cursor: u64,
    #[serde(flatten)]
    message: Message,
}

/// JSONL requests/replies only on stdout; IRC events remain in a bounded local ring.
pub async fn frontend(
    config: ClientConfig,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin,
) -> Result<()> {
    frontend_with(config, 1, input, output).await
}

/// JSONL frontend. Version 1 is unchanged raw IRC events. Version 2 adds
/// assembled multiline messages, correlated send receipts, typed pins and byte bounds.
pub async fn frontend_with(
    config: ClientConfig,
    version: u8,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin,
) -> Result<()> {
    frontend_with_system(config, version, false, input, output).await
}

/// Enable SYSTEM negotiation explicitly for a version 2 consumer.
pub async fn frontend_with_system(
    config: ClientConfig,
    version: u8,
    want_system: bool,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin,
) -> Result<()> {
    frontend_config(config, None, version, want_system, false, input, output).await
}

/// Open a configuration file and retain its canonical location for uploads.
pub async fn frontend_file(
    path: &Path,
    version: u8,
    want_system: bool,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin,
) -> Result<()> {
    frontend_file_with_invites(path, version, want_system, false, input, output).await
}

pub async fn frontend_file_with_invites(
    path: &Path,
    version: u8,
    want_system: bool,
    auto_join_invites: bool,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin,
) -> Result<()> {
    let path = std::fs::canonicalize(path)?;
    let config = ClientConfig::load(&path)?;
    frontend_config(
        config,
        Some(path),
        version,
        want_system,
        auto_join_invites,
        input,
        output,
    )
    .await
}

async fn frontend_config(
    config: ClientConfig,
    config_path: Option<PathBuf>,
    version: u8,
    want_system: bool,
    auto_join_invites: bool,
    input: impl AsyncBufRead + Unpin + Send + 'static,
    mut output: impl AsyncWrite + Unpin,
) -> Result<()> {
    ensure!(matches!(version, 1 | 2), "JSONL version must be 1 or 2");
    ensure!(
        !want_system || version == 2,
        "SYSTEM requires JSONL version 2"
    );
    ensure!(
        !auto_join_invites || version == 2,
        "--auto-join-invites requires JSONL version 2"
    );
    let mode = if auto_join_invites {
        ConnectionMode::AutoInvites
    } else if version == 2 {
        ConnectionMode::JsonlControls
    } else {
        ConnectionMode::Passive
    };
    let mut connection =
        connect_options(&config, version == 2, version == 2, want_system, mode).await?;
    let supports_invites =
        version == 2 && crate::protocol::invites_enabled(&connection.capabilities);
    let accepts_invites = auto_join_invites && supports_invites;
    let epoch = uuid::Uuid::new_v4().to_string();
    let mut ready = json!({"event":"ready","version":version,"epoch":epoch,"nick":config.nick,"account":config.account});
    if version == 2 {
        ready["invites"] = json!(supports_invites);
        ready["multiline"] = json!(connection.multiline);
        ready["listener"] = json!(connection.capabilities.contains(LISTENER_CAP));
        ready["channel_pins"] = json!(pins::enabled(&connection.capabilities));
        ready["channel_pin_reads"] = json!(pins::read_enabled(&connection.capabilities));
    }
    if want_system {
        ready["system_messages"] = json!(system::enabled(&connection.capabilities));
        ready["system_channels"] = json!(system::channels_enabled(&connection.capabilities));
    }
    if auto_join_invites {
        ready["auto_join_invites"] = json!(accepts_invites);
    }
    output.write_all(format!("{ready}\n").as_bytes()).await?;
    output.flush().await?;
    let invitations = if supports_invites {
        let reads = ReadIds::new(connection.capabilities.contains(READ_ID_CAP));
        let (invitations, list) = StreamInvites::start(reads, accepts_invites);
        if let Some(list) = list {
            connection
                .outbound
                .try_send(vec![list])
                .context("invitation list was not sent")?;
        }
        Some(invitations)
    } else {
        None
    };
    let (requests, mut incoming) = mpsc::channel(8);
    let bound = if version == 2 { V2_REQUEST } else { 32768 };
    let reader = tokio::spawn(async move {
        let mut input = input;
        loop {
            match read_line(&mut input, bound).await {
                Ok(Some(line)) => {
                    if requests.send(Ok(line)).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    let _ = requests.send(Err(e)).await;
                    break;
                }
            }
        }
    });
    let result = if version == 2 {
        run_frontend_v2(
            &config,
            config_path.as_deref(),
            &epoch,
            &mut connection,
            &mut incoming,
            &mut output,
            invitations,
        )
        .await
    } else {
        run_frontend(
            &config,
            config_path.as_deref(),
            &epoch,
            &mut connection,
            &mut incoming,
            &mut output,
        )
        .await
    };
    reader.abort();
    result
}

/// Version 2 request line bound; a 256 KiB message survives JSON escaping.
const V2_REQUEST: usize = 2 * 1024 * 1024;
/// Version 2 retains at most this many serialized event bytes.
const V2_RING_BYTES: usize = 8 * 1024 * 1024;
/// A version 2 read page stops before this many bytes (always one event).
const V2_PAGE_BYTES: usize = 1024 * 1024;
/// Confirmation deadline for one send, extended by its line count.
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// The one unresolved send of a version 2 frontend.
struct Pending {
    receipt: String,
    target: String,
    digest: String,
    /// The echo must carry the same reply and published attachments.
    reply: Option<String>,
    attach: Option<Vec<crate::attachments::Attach>>,
    until: tokio::time::Instant,
}

struct PendingSystem {
    id: Value,
    request: String,
    copies: Option<usize>,
    until: tokio::time::Instant,
}

impl PendingSystem {
    fn result(&self, state: &str, detail: Value) -> Value {
        json!({"event": "system_publish", "id": self.id, "request": self.request,
            "state": state, "detail": detail})
    }

    fn observe(&self, server: &str, frame: &Message) -> Option<Value> {
        if frame.prefix.as_deref() != Some(server)
            || frame.tags.get(system::REQUEST) != Some(&self.request)
        {
            return None;
        }
        match (frame.command.as_str(), frame.params.as_slice()) {
            ("SYSTEM", [ack, count, ids @ ..]) if ack == "ACK" => {
                let count = count.parse::<usize>().ok()?;
                if !(1..=system::MAX_TARGETS).contains(&count)
                    || self.copies.is_some_and(|copies| copies != count)
                {
                    return None;
                }
                let detail = match (count, ids) {
                    (1, [msgid]) if pins::valid_msgid(msgid) => {
                        json!({"count": count, "msgid": msgid})
                    }
                    (2.., []) => json!({"count": count}),
                    _ => return None,
                };
                Some(self.result("committed", detail))
            }
            ("FAIL", [command, code, target, reason]) if command == "SYSTEM" => Some(self.result(
                "rejected",
                json!({"code": code, "target": target, "reason": reason}),
            )),
            _ => None,
        }
    }
}

struct Ring {
    events: VecDeque<(u64, Value, usize)>,
    bytes: usize,
    cursor: u64,
    /// The server's ERROR reason (for example "Session taken over").
    error: Option<String>,
    pins: Option<pins::Events>,
}

impl Ring {
    fn push(&mut self, mut event: Value) {
        self.cursor += 1;
        event["cursor"] = json!(self.cursor);
        let size = event.to_string().len();
        self.bytes += size;
        self.events.push_back((self.cursor, event, size));
        while self.events.len() > 512 || (self.bytes > V2_RING_BYTES && self.events.len() > 1) {
            let (_, _, size) = self.events.pop_front().unwrap();
            self.bytes -= size;
        }
    }
    fn message(&mut self, message: Message) {
        if let Some(record) = system::record(&message) {
            let mut event = json!(record.envelope);
            event["event"] = json!("system");
            event["version"] = json!(1);
            event["channel"] = json!(record.target);
            event["channels"] = json!(system::channels(&message).collect::<Vec<_>>());
            event["publisher"] = json!(record.publisher);
            event["origin"] = json!(record.origin.as_str());
            event["msgid"] = json!(record.msgid);
            event["time"] = json!(record.time);
            if let Some(batch) = message.tags.get("batch") {
                event["batch"] = json!(batch);
            }
            self.push(event);
            return;
        }
        if message.command == "ERROR" {
            self.error = message.params.first().cloned();
        }
        let lines = message
            .params
            .get(1)
            .filter(|text| text.contains('\n') && message.command != "BATCH")
            .map(|text| text.split('\n').count());
        if let Some(event) = self
            .pins
            .as_mut()
            .and_then(|events| events.observe(&message))
        {
            self.push(event);
            return;
        }
        let mut event = serde_json::to_value(&message).unwrap_or(Value::Null);
        if self.pins.is_some()
            && let Some(snapshot) = pins::history_snapshot(&message)
        {
            event["pin"] = snapshot;
        }
        if let Some(lines) = lines {
            event["lines"] = json!(lines);
        }
        self.push(event);
    }
    fn receipt(&mut self, pending: &Pending, state: &str, detail: Value) {
        let mut event = json!({"event":"receipt","receipt":pending.receipt,"state":state,"target":pending.target});
        if let (Some(event), Some(detail)) = (event.as_object_mut(), detail.as_object()) {
            event.extend(detail.clone());
        }
        self.push(event);
    }
}

/// Server replies that reject the single unresolved PRIVMSG to `target`.
pub fn rejects(message: &Message, target: &str) -> bool {
    match message.command.as_str() {
        "401" | "403" | "404" => message
            .params
            .get(1)
            .is_some_and(|v| crate::protocol::fold(v) == crate::protocol::fold(target)),
        "417" => true,
        "FAIL" => match message.params.first().map(String::as_str) {
            Some("PRIVMSG") => message
                .params
                .get(2)
                .is_some_and(|v| crate::protocol::fold(v) == crate::protocol::fold(target)),
            Some("BATCH") => true,
            _ => false,
        },
        _ => false,
    }
}

/// True when `message` is this client's own echo of the pending send.
fn confirms(config: &ClientConfig, pending: &Pending, message: &Message) -> bool {
    use crate::protocol::fold;
    ["PRIVMSG", "NOTICE"].contains(&message.command.as_str())
        && message.params.len() == 2
        && message.tags.get(SEND_TAG) == Some(&pending.receipt)
        && message.tags.get("account") == Some(&config.account)
        && message
            .prefix
            .as_deref()
            .and_then(|p| p.split_once('!'))
            .is_some_and(|(nick, _)| fold(nick) == fold(&config.nick))
        && fold(&message.params[0]) == fold(&pending.target)
        && crate::config::token_hash_bytes(message.params[1].as_bytes()) == pending.digest
        && message.tags.get("+reply") == pending.reply.as_ref()
        && attachments_match(message, pending.attach.as_deref())
}

/// The echo published exactly the staged attachments this send referenced, in
/// order and at the same offsets; a send without attachments published none.
fn attachments_match(message: &Message, sent: Option<&[crate::attachments::Attach]>) -> bool {
    use crate::attachments::{RESERVED_TAG, parse_published};
    match (sent, message.tags.get(RESERVED_TAG)) {
        (None, None) => true,
        (Some(sent), Some(raw)) => parse_published(raw).is_some_and(|items| {
            items.len() == sent.len()
                && items
                    .iter()
                    .zip(sent)
                    .all(|(p, s)| p.id == s.id && p.at == s.at)
        }),
        _ => false,
    }
}

const SEND_TAG: &str = "+airc-send";

/// Record an inbound event; the receipt it resolves follows it in the ring.
fn observe(
    config: &ClientConfig,
    ring: &mut Ring,
    pending: &mut Option<Pending>,
    message: Message,
) {
    let outcome = pending.as_ref().and_then(|p| {
        if confirms(config, p, &message) {
            Some(("confirmed", json!({"msgid": message.tags.get("msgid")})))
        } else if rejects(&message, &p.target) {
            let reason = format!("{} {}", message.command, message.params.join(" "));
            Some(("rejected", json!({"reason": reason})))
        } else {
            None
        }
    });
    ring.message(message);
    // Only a correlated echo or rejection resolves the pending send.
    if let Some((state, detail)) = outcome
        && let Some(p) = pending.take()
    {
        ring.receipt(&p, state, detail);
    }
}

fn observe_with_system(
    config: &ClientConfig,
    ring: &mut Ring,
    pending: &mut Option<Pending>,
    pending_system: &mut Option<PendingSystem>,
    server: &str,
    message: Message,
    invitations: &mut Option<StreamInvites>,
) {
    if invitations
        .as_mut()
        .is_some_and(|invites| invites.observe(&message, server, config, ring))
    {
        return;
    }
    if let Some(result) = pending_system
        .as_ref()
        .and_then(|pending| pending.observe(server, &message))
    {
        ring.push(result);
        *pending_system = None;
    } else if message.command != "SYSTEM"
        || message.params.first().is_none_or(|param| param != "ACK")
    {
        observe(config, ring, pending, message);
    }
}

fn advance_invites(
    invitations: &mut Option<StreamInvites>,
    connection: &Connection,
    ring: &mut Ring,
    blocked: bool,
) -> bool {
    let Some(invites) = invitations.as_mut() else {
        return true;
    };
    match invites.advance(ring, blocked).and_then(|next| {
        if let Some(message) = next {
            connection
                .outbound
                .try_send(vec![message])
                .context("invitation channel control was not sent")?;
        }
        Ok(())
    }) {
        Ok(()) => true,
        Err(error) => {
            ring.error = Some(error.to_string());
            false
        }
    }
}

type UploadReply = std::result::Result<UploadResult, UploadFailure>;

struct PendingUpload {
    request: Value,
    worker: tokio::task::JoinHandle<UploadReply>,
}

impl PendingUpload {
    fn start(
        config: &ClientConfig,
        config_path: Option<&Path>,
        request: Value,
        channel: String,
        path: PathBuf,
    ) -> Self {
        let config = config.clone();
        let config_path = config_path.map(Path::to_owned);
        let worker = tokio::spawn(async move {
            uploads::upload_file(&config, config_path.as_deref(), &channel, &path).await
        });
        Self { request, worker }
    }

    async fn report(
        &self,
        result: std::result::Result<UploadReply, tokio::task::JoinError>,
        output: &mut (impl AsyncWrite + Unpin),
    ) -> Result<()> {
        match result? {
            Ok(result) => {
                write_json(
                    output,
                    &json!({"id":self.request,"ok":true,"result":result.value}),
                )
                .await?;
                result.finish().await;
            }
            Err(failure) => {
                write_json(
                    output,
                    &json!({"id":self.request,"ok":false,"error":failure.to_string()}),
                )
                .await?;
                failure.finish().await;
            }
        }
        Ok(())
    }
}

impl Drop for PendingUpload {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

async fn upload_complete(
    pending: &mut Option<PendingUpload>,
) -> std::result::Result<UploadReply, tokio::task::JoinError> {
    match pending {
        Some(pending) => (&mut pending.worker).await,
        None => std::future::pending().await,
    }
}

async fn run_frontend_v2(
    config: &ClientConfig,
    config_path: Option<&Path>,
    epoch: &str,
    connection: &mut Connection,
    incoming: &mut mpsc::Receiver<Result<String>>,
    output: &mut (impl AsyncWrite + Unpin),
    mut invitations: Option<StreamInvites>,
) -> Result<()> {
    let mut ring = Ring {
        events: VecDeque::new(),
        bytes: 0,
        cursor: 0,
        error: None,
        pins: pins::enabled(&connection.capabilities)
            .then(|| pins::Events::new(connection.server_name.clone())),
    };
    let mut pending: Option<Pending> = None;
    let mut pending_system: Option<PendingSystem> = None;
    let mut upload = None;
    if invitations.as_ref().is_some_and(|stream| stream.automatic) {
        // Configured JOINs were confirmed before ready. Account for the
        // buffered evidence before a request can duplicate those JOINs.
        for _ in 0..512 {
            let Ok(message) = connection.inbound.try_recv() else {
                break;
            };
            observe_with_system(
                config,
                &mut ring,
                &mut pending,
                &mut pending_system,
                &connection.server_name,
                message,
                &mut invitations,
            );
        }
    }
    let failure = 'running: loop {
        if !advance_invites(
            &mut invitations,
            connection,
            &mut ring,
            pending.is_some() || pending_system.is_some() || upload.is_some(),
        ) {
            break "invitation channel control failed";
        }
        let deadline = pending
            .as_ref()
            .map(|p| p.until)
            .into_iter()
            .chain(pending_system.as_ref().map(|p| p.until))
            .min();
        let wake = deadline
            .into_iter()
            .chain(invitations.as_ref().and_then(StreamInvites::deadline))
            .min();
        let line = tokio::select! {
            message = connection.inbound.recv() => {
                match message {
                    Some(message) => observe_with_system(config, &mut ring, &mut pending, &mut pending_system, &connection.server_name, message, &mut invitations),
                    None => break "IRC disconnected; reconnect explicitly",
                }
                continue;
            }
            _ = tokio::time::sleep_until(wake.unwrap_or_else(tokio::time::Instant::now)), if wake.is_some() => {
                if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                    break "send confirmation timed out; reconnect explicitly and inspect history before resending";
                }
                continue;
            }
            finished = upload_complete(&mut upload) => {
                let pending = upload.take().expect("completed upload");
                pending.report(finished, output).await?;
                continue;
            }
            line = incoming.recv(), if upload.is_none() => match line {
                Some(Ok(line)) => line,
                Some(Err(_)) => break "invalid JSONL input framing",
                None if invitations.as_ref().is_some_and(StreamInvites::moderation_pending) => {
                    break "input closed with an unconfirmed channel control";
                }
                None => return Ok(()),
            },
        };
        let request = match serde_json::from_str::<Request>(&line) {
            Ok(request) => request,
            Err(_) => {
                write_json(
                    output,
                    &json!({"id":null,"ok":false,"error":"invalid request"}),
                )
                .await?;
                continue;
            }
        };
        if matches!(request.op, Operation::Quit) {
            if let Some(system) = pending_system.take() {
                write_json(output, &system.result("uncertain", Value::Null)).await?;
            }
            write_json(output, &json!({"id":request.id,"ok":true})).await?;
            if invitations
                .as_ref()
                .is_some_and(StreamInvites::moderation_pending)
            {
                break "quit with an unconfirmed channel control";
            }
            return Ok(());
        }
        let response = match request.op {
            Operation::Read {
                after,
                limit,
                wait_ms,
            } => {
                if limit == 0 || limit > 200 || wait_ms > 60_000 || after > ring.cursor {
                    Err(anyhow::anyhow!("invalid read bounds"))
                } else {
                    let until = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
                    while ring.cursor <= after && tokio::time::Instant::now() < until {
                        let wake = deadline
                            .into_iter()
                            .chain(invitations.as_ref().and_then(StreamInvites::deadline))
                            .fold(until, tokio::time::Instant::min);
                        match tokio::time::timeout_at(wake, connection.inbound.recv()).await {
                            Ok(Some(message)) => observe_with_system(
                                config,
                                &mut ring,
                                &mut pending,
                                &mut pending_system,
                                &connection.server_name,
                                message,
                                &mut invitations,
                            ),
                            Ok(None) => break 'running "IRC disconnected; reconnect explicitly",
                            Err(_)
                                if deadline.is_some_and(|deadline| {
                                    tokio::time::Instant::now() >= deadline
                                }) =>
                            {
                                // The outer loop reports an outstanding send's uncertainty.
                                break;
                            }
                            Err(_) => {}
                        }
                        if !invitations
                            .as_ref()
                            .is_some_and(|stream| stream.automatic || stream.moderation_pending())
                        {
                            break;
                        }
                        if !advance_invites(
                            &mut invitations,
                            connection,
                            &mut ring,
                            pending.is_some() || pending_system.is_some(),
                        ) {
                            break 'running "invitation channel control failed";
                        }
                    }
                    for _ in 0..512 {
                        let Ok(message) = connection.inbound.try_recv() else {
                            break;
                        };
                        observe_with_system(
                            config,
                            &mut ring,
                            &mut pending,
                            &mut pending_system,
                            &connection.server_name,
                            message,
                            &mut invitations,
                        );
                    }
                    let mut used = 0;
                    let page = ring
                        .events
                        .iter()
                        .filter(|(cursor, _, _)| *cursor > after)
                        .take(limit)
                        .take_while(|(_, _, size)| {
                            used += size;
                            used == *size || used <= V2_PAGE_BYTES
                        })
                        .collect::<Vec<_>>();
                    let next = page.last().map_or(after, |(cursor, _, _)| *cursor);
                    Ok(json!({
                        "epoch": epoch,
                        "events": page.iter().map(|(_, event, _)| event).collect::<Vec<_>>(),
                        "next": next,
                        "latest": ring.cursor,
                        "gap": ring.events.front().is_some_and(|(cursor, _, _)| after.saturating_add(1) < *cursor),
                    }))
                }
            }
            operation @ (Operation::Join { .. } | Operation::Part { .. })
                if invitations.is_some() =>
            {
                let sent = to_message(operation).and_then(|message| {
                    let invites = invitations
                        .as_mut()
                        .expect("negotiated invitation controls");
                    if invites.automatic {
                        invites.user_control(message)
                    } else {
                        ensure!(
                            !invites.busy(),
                            "not sent: another channel control awaits confirmation"
                        );
                        Ok(Some(message))
                    }
                });
                match sent {
                    Ok(message) => {
                        if let Some(message) = message
                            && connection.outbound.send(vec![message]).await.is_err()
                        {
                            break "IRC disconnected; reconnect explicitly";
                        }
                        Ok(
                            json!({"status":"queued","delivery":"server replies arrive through read"}),
                        )
                    }
                    Err(error) => Err(error),
                }
            }
            operation @ (Operation::Invite { .. } | Operation::Kick { .. }) => {
                if let Some(invites) = invitations.as_mut() {
                    let (action, channel, nick) = match operation {
                        Operation::Invite { channel, nick } => {
                            (invites::Action::Invite, channel, nick)
                        }
                        Operation::Kick { channel, nick } => (invites::Action::Kick, channel, nick),
                        _ => unreachable!(),
                    };
                    if pending.is_some() || pending_system.is_some() {
                        Err(anyhow::anyhow!(
                            "not sent: another request awaits confirmation"
                        ))
                    } else {
                        invites
                            .moderate(&connection.outbound, action, channel, nick)
                            .map(|receipt| json!({"receipt":receipt,"state":"pending"}))
                    }
                } else {
                    Err(anyhow::anyhow!(
                        "not sent: server did not negotiate airc.dev/invites"
                    ))
                }
            }
            Operation::Send {
                target,
                text,
                reply_to,
                attach,
            } => {
                if pending.is_some() {
                    Err(anyhow::anyhow!(
                        "not sent: another send awaits its receipt; retry after it resolves"
                    ))
                } else if invitations.as_ref().is_some_and(StreamInvites::busy) {
                    Err(anyhow::anyhow!(
                        "not sent: a channel control awaits confirmation"
                    ))
                } else {
                    let receipt = uuid::Uuid::new_v4().simple().to_string();
                    let (sent_reply, sent_attach) = (reply_to.clone(), attach.clone());
                    let prepared = (|| {
                        ensure!(
                            valid_channel(&target) || valid_nick(&target),
                            "invalid target"
                        );
                        let mut tags = std::collections::BTreeMap::new();
                        tags.insert(SEND_TAG.to_owned(), receipt.clone());
                        if let Some(reply) = reply_to {
                            ensure!(
                                reply.len() <= 128 && !reply.contains(char::is_whitespace),
                                "invalid reply id"
                            );
                            tags.insert("+reply".into(), reply);
                        }
                        if let Some(attach) = attach {
                            tags.insert(
                                crate::attachments::CLIENT_TAG.into(),
                                attach_tag(&target, &text, &attach)?,
                            );
                        }
                        multiline::outbound(
                            (&config.nick, &config.account),
                            &target,
                            &text,
                            tags,
                            connection.multiline,
                            &format!("s{}", &receipt[..12]),
                        )
                    })();
                    match prepared {
                        Err(error) => Err(anyhow::anyhow!("not sent: {error:#}")),
                        Ok(frames) => {
                            let wait =
                                SEND_TIMEOUT + Duration::from_millis(12 * frames.len() as u64);
                            pending = Some(Pending {
                                receipt: receipt.clone(),
                                target,
                                digest: crate::config::token_hash_bytes(text.as_bytes()),
                                reply: sent_reply,
                                attach: sent_attach,
                                until: tokio::time::Instant::now() + wait,
                            });
                            if connection.outbound.send(frames).await.is_err() {
                                break "IRC disconnected while sending; the send is uncertain";
                            }
                            Ok(json!({"receipt": receipt, "state": "pending"}))
                        }
                    }
                }
            }
            operation @ Operation::SystemPublish { .. } => {
                if !system::enabled(&connection.capabilities) {
                    Err(anyhow::anyhow!("SYSTEM was not negotiated"))
                } else if pending_system.is_some() {
                    Err(anyhow::anyhow!(
                        "not sent: another SYSTEM publish awaits confirmation"
                    ))
                } else if invitations
                    .as_ref()
                    .is_some_and(StreamInvites::moderation_pending)
                {
                    Err(anyhow::anyhow!(
                        "not sent: another channel control awaits confirmation"
                    ))
                } else {
                    match system_request(operation, request.id.clone()) {
                        Err(error) => Err(error),
                        Ok((message, publisher)) => {
                            let queued = json!({"request": publisher.request, "state": "pending"});
                            pending_system = Some(publisher);
                            if connection.outbound.send(vec![message]).await.is_err() {
                                break "IRC disconnected while publishing SYSTEM; publication is uncertain";
                            }
                            Ok(queued)
                        }
                    }
                }
            }
            operation @ (Operation::PinsList { .. }
            | Operation::PinsRead { .. }
            | Operation::PinsState { .. }
            | Operation::PinsAdd { .. }
            | Operation::PinsRemove { .. }) => {
                if ring.pins.is_none() {
                    Err(anyhow::anyhow!("channel pins were not negotiated"))
                } else if matches!(operation, Operation::PinsRead { .. })
                    && !pins::read_enabled(&connection.capabilities)
                {
                    Err(anyhow::anyhow!("channel pin reads were not negotiated"))
                } else {
                    match pin_request(operation) {
                        Ok((message, request)) => {
                            if connection.outbound.send(vec![message]).await.is_err() {
                                break "IRC disconnected; pin operation may be uncertain";
                            }
                            Ok(json!({"status":"queued","request":request}))
                        }
                        Err(error) => Err(error),
                    }
                }
            }
            Operation::Upload { .. } | Operation::Download { .. }
                if invitations
                    .as_ref()
                    .is_some_and(StreamInvites::moderation_pending) =>
            {
                Err(anyhow::anyhow!(
                    "not sent: another channel control awaits confirmation"
                ))
            }
            Operation::Upload { channel, path } => {
                upload = Some(PendingUpload::start(
                    config,
                    config_path,
                    request.id,
                    channel,
                    path,
                ));
                continue;
            }
            Operation::Download { artifact, path } => download(config, &artifact, &path).await,
            operation => match to_message(operation) {
                Ok(message) => {
                    if connection.outbound.send(vec![message]).await.is_err() {
                        break "IRC disconnected; reconnect explicitly";
                    }
                    Ok(json!({"status":"queued","delivery":"server replies arrive through read"}))
                }
                Err(error) => Err(error),
            },
        };
        let reply = match response {
            Ok(result) => json!({"id":request.id,"ok":true,"result":result}),
            Err(error) => json!({"id":request.id,"ok":false,"error":error.to_string()}),
        };
        write_json(output, &reply).await?;
    };
    if let Some(mut pending) = upload {
        let result = (&mut pending.worker).await;
        pending.report(result, output).await?;
    }
    // The process ends here; report the unresolved send so it is never resent blindly.
    let uncertain = pending
        .iter()
        .map(|p| json!({"receipt": p.receipt, "target": p.target}))
        .chain(
            invitations
                .as_ref()
                .and_then(StreamInvites::moderation_uncertain),
        )
        .collect::<Vec<_>>();
    let mut closed = json!({"event":"closed","error":failure,"uncertain":uncertain});
    if let Some(system) = pending_system {
        closed["uncertain_system"] = system.result("uncertain", Value::Null);
    }
    if let Some(reason) = &ring.error {
        closed["server_error"] = json!(reason);
    }
    write_json(output, &closed).await?;
    match &ring.error {
        Some(reason) => bail!("{failure} (server: {reason})"),
        None => bail!("{failure}"),
    }
}

async fn run_frontend(
    config: &ClientConfig,
    config_path: Option<&Path>,
    epoch: &str,
    connection: &mut Connection,
    incoming: &mut mpsc::Receiver<Result<String>>,
    output: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut events = VecDeque::new();
    let mut cursor = 0;
    let mut upload = None;
    let failure = loop {
        let line = tokio::select! {
            message = connection.inbound.recv() => {
                let Some(message) = message else {
                    break "IRC disconnected; unsatisfied sends have unknown outcome; reconnect explicitly";
                };
                push_event(&mut events, &mut cursor, message);
                continue;
            }
            finished = upload_complete(&mut upload) => {
                let pending = upload.take().expect("completed upload");
                pending.report(finished, output).await?;
                continue;
            }
            line = incoming.recv(), if upload.is_none() => match line {
                Some(line) => line?,
                None => return Ok(()),
            },
        };
        let request = match serde_json::from_str::<Request>(&line) {
            Ok(request) => request,
            Err(_) => {
                write_json(
                    output,
                    &json!({"id":null,"ok":false,"error":"invalid request"}),
                )
                .await?;
                continue;
            }
        };
        if matches!(request.op, Operation::Quit) {
            write_json(output, &json!({"id":request.id,"ok":true})).await?;
            return Ok(());
        }
        let response = match request.op {
            Operation::Read {
                after,
                limit,
                wait_ms,
            } => {
                if limit == 0 || limit > 200 || wait_ms > 60_000 || after > cursor {
                    Err(anyhow::anyhow!("invalid read bounds"))
                } else {
                    if cursor <= after
                        && wait_ms > 0
                        && let Ok(message) = tokio::time::timeout(
                            Duration::from_millis(wait_ms),
                            connection.inbound.recv(),
                        )
                        .await
                    {
                        push_event(
                            &mut events,
                            &mut cursor,
                            message.context("IRC disconnected; delivery may be unknown")?,
                        );
                    }
                    while let Ok(message) = connection.inbound.try_recv() {
                        push_event(&mut events, &mut cursor, message);
                    }
                    let page = events
                        .iter()
                        .filter(|e| e.cursor > after)
                        .take(limit)
                        .collect::<Vec<_>>();
                    let next = page.last().map_or(after, |e| e.cursor);
                    Ok(
                        json!({"epoch":epoch,"events":page,"next":next,"latest":cursor,
                        "gap":events.front().is_some_and(|e| after.saturating_add(1) < e.cursor)}),
                    )
                }
            }
            Operation::Upload { channel, path } => {
                upload = Some(PendingUpload::start(
                    config,
                    config_path,
                    request.id,
                    channel,
                    path,
                ));
                continue;
            }
            Operation::Download { artifact, path } => download(config, &artifact, &path).await,
            Operation::Topic { .. } => Err(anyhow::anyhow!("topic requires JSONL version 2")),
            Operation::Invite { .. } | Operation::Kick { .. } => {
                Err(anyhow::anyhow!("invite and kick require JSONL version 2"))
            }
            operation => match to_message(operation) {
                Ok(message) => {
                    connection
                        .outbound
                        .send(vec![message])
                        .await
                        .context("IRC disconnected; delivery may be unknown")?;
                    Ok(
                        json!({"status":"queued","delivery":"confirm through echo, history, or server reply"}),
                    )
                }
                Err(error) => Err(error),
            },
        };
        let reply = match response {
            Ok(result) => json!({"id":request.id,"ok":true,"result":result}),
            Err(error) => json!({"id":request.id,"ok":false,"error":error.to_string()}),
        };
        write_json(output, &reply).await?;
    };
    if let Some(mut pending) = upload {
        let result = (&mut pending.worker).await;
        pending.report(result, output).await?;
    }
    bail!(failure)
}

async fn write_json(output: &mut (impl AsyncWrite + Unpin), value: &Value) -> Result<()> {
    output.write_all(format!("{value}\n").as_bytes()).await?;
    output.flush().await?;
    Ok(())
}
fn push_event(events: &mut VecDeque<Event>, cursor: &mut u64, message: Message) {
    *cursor += 1;
    events.push_back(Event {
        cursor: *cursor,
        message,
    });
    if events.len() > 512 {
        events.pop_front();
    }
}

/// Bound explicit availability before queuing. The server advertises AWAYLEN=200;
/// clearing it is a separate operation, so an empty reason cannot imply "back".
pub fn away_message(reason: Option<&str>) -> Result<Message> {
    if let Some(reason) = reason {
        ensure!(
            !reason.is_empty() && reason.len() <= 200,
            "away reason must be 1–200 UTF-8 bytes"
        );
    }
    let message = Message::new("AWAY", reason);
    message.encode()?;
    Ok(message)
}

/// Missing text queries, empty text clears; JSON null is never either action.
pub(crate) fn optional_text<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    String::deserialize(deserializer).map(Some)
}

fn system_data<'de, D>(deserializer: D) -> std::result::Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_object() {
        Ok(Some(value))
    } else {
        Err(serde::de::Error::custom("SYSTEM data must be an object"))
    }
}

pub fn topic_message(channel: &str, text: Option<&str>) -> Result<Message> {
    ensure!(valid_channel(channel), "invalid channel");
    if let Some(text) = text {
        ensure!(
            text.len() <= 200 && !text.contains(['\r', '\n', '\0']),
            "topic must be at most 200 UTF-8 bytes without CR/LF/NUL"
        );
    }
    let message = Message::new("TOPIC", std::iter::once(channel).chain(text));
    message.encode()?;
    Ok(message)
}

/// The `+airc-attach` value for a channel message whose text holds each
/// referenced marker; the server repeats every check before publishing.
fn attach_tag(target: &str, text: &str, attach: &[crate::attachments::Attach]) -> Result<String> {
    use crate::attachments::{encode_refs, valid_positions, valid_refs};
    ensure!(valid_channel(target), "attachments need a channel target");
    ensure!(
        valid_refs(attach) && valid_positions(text, attach),
        "invalid attachments: 1–8 unique staged IDs, each at its [Image #k] marker in order"
    );
    Ok(encode_refs(attach))
}

fn pin_request(operation: Operation) -> Result<(Message, String)> {
    let read = matches!(operation, Operation::PinsRead { .. });
    let (sub, channel, args) = match operation {
        Operation::PinsList {
            channel,
            cursor,
            limit,
        }
        | Operation::PinsRead {
            channel,
            cursor,
            limit,
        } => {
            ensure!(
                (1..=pins::MAX_PAGE).contains(&limit) && pins::valid_msgid(&cursor),
                "invalid pin page bounds"
            );
            (
                if read { "READ" } else { "LIST" },
                channel,
                vec![cursor, limit.to_string()],
            )
        }
        Operation::PinsState { channel, msgids } => {
            ensure!(
                (1..=pins::MAX_STATE_IDS).contains(&msgids.len())
                    && msgids.iter().all(|id| pins::valid_msgid(id)),
                "invalid pin state IDs"
            );
            ("STATE", channel, msgids)
        }
        Operation::PinsAdd { channel, msgid } => {
            ensure!(pins::valid_msgid(&msgid), "invalid pin message ID");
            ("ADD", channel, vec![msgid])
        }
        Operation::PinsRemove { channel, msgid } => {
            ensure!(pins::valid_msgid(&msgid), "invalid pin message ID");
            ("REMOVE", channel, vec![msgid])
        }
        _ => bail!("not a pin operation"),
    };
    ensure!(valid_channel(&channel), "invalid pin channel");
    let request = uuid::Uuid::new_v4().simple().to_string();
    let mut message = Message::new("PINS", [sub.to_owned(), channel].into_iter().chain(args));
    message
        .tags
        .insert(pins::CLIENT_REQUEST.into(), request.clone());
    message.encode()?;
    Ok((message, request))
}

fn system_request(operation: Operation, id: Value) -> Result<(Message, PendingSystem)> {
    let Operation::SystemPublish {
        target,
        version,
        kind,
        severity,
        text,
        data,
    } = operation
    else {
        bail!("not a SYSTEM publish");
    };
    let target = match target {
        SystemTargets::One(target) => {
            ensure!(
                target == "*" || valid_channel(&target),
                "invalid SYSTEM target"
            );
            target
        }
        SystemTargets::Several(targets) => {
            ensure!(
                (1..=system::MAX_TARGETS).contains(&targets.len())
                    && targets.iter().all(|target| valid_channel(target)),
                "invalid SYSTEM target list"
            );
            targets.join(",")
        }
    };
    let copies = system::targets(&target)?.map(|targets| targets.len());
    let params = [
        target,
        version.to_string(),
        kind,
        severity.as_str().into(),
        text,
    ];
    let data = data.as_ref().map(serde_json::to_string).transpose()?;
    let (target, envelope) = system::Envelope::parse(&params, data.as_deref())?;
    let request = uuid::Uuid::new_v4().simple().to_string();
    let mut message = envelope.frame(target, system::CLIENT_DATA)?;
    message
        .tags
        .insert(system::CLIENT_REQUEST.into(), request.clone());
    message.encode()?;
    Ok((
        message,
        PendingSystem {
            id,
            request,
            copies,
            until: tokio::time::Instant::now() + SEND_TIMEOUT,
        },
    ))
}

fn to_message(operation: Operation) -> Result<Message> {
    let m = match operation {
        Operation::Send {
            target,
            text,
            reply_to,
            attach,
        } => {
            ensure!(
                valid_channel(&target) || valid_nick(&target),
                "invalid target"
            );
            let attach = attach
                .map(|attach| attach_tag(&target, &text, &attach))
                .transpose()?;
            let mut m = Message::new("PRIVMSG", [target, text]);
            if let Some(reply) = reply_to {
                ensure!(
                    reply.len() <= 128 && !reply.contains(char::is_whitespace),
                    "invalid reply id"
                );
                m.tags.insert("+reply".into(), reply);
            }
            if let Some(attach) = attach {
                m.tags.insert(crate::attachments::CLIENT_TAG.into(), attach);
            }
            m
        }
        Operation::Join { channel } => Message::new("JOIN", [channel]),
        Operation::Part { channel } => Message::new("PART", [channel]),
        Operation::Topic { channel, text } => topic_message(&channel, text.as_deref())?,
        Operation::Members { channel } => Message::new("NAMES", [channel]),
        Operation::Who { channel } => {
            ensure!(valid_channel(&channel), "invalid channel");
            Message::new("WHO", [channel])
        }
        Operation::Away { reason } => away_message(Some(&reason))?,
        Operation::Back => away_message(None)?,
        Operation::History {
            channel,
            direction,
            reference,
            limit,
        } => {
            ensure!(
                ["LATEST", "BEFORE", "AFTER", "AROUND"].contains(&direction.as_str())
                    && (1..=100).contains(&limit),
                "invalid history bounds"
            );
            Message::new(
                "CHATHISTORY",
                [direction, channel, reference, limit.to_string()],
            )
        }
        Operation::Mode {
            channel,
            modes,
            nick,
        } => {
            let mut p = vec![channel, modes];
            p.extend(nick);
            Message::new("MODE", p)
        }
        Operation::Typing { channel, active } => {
            let mut m = Message::new("TAGMSG", [channel]);
            m.tags.insert(
                "+typing".into(),
                if active { "active" } else { "done" }.into(),
            );
            m
        }
        _ => bail!("not an IRC operation"),
    };
    m.encode()?;
    Ok(m)
}

/// Artifact requests use the Unix endpoint when configured; its fixed origin
/// only names the request, it is never resolved.
const UNIX_ARTIFACT_ORIGIN: &str = "http://airc.local";

fn artifact_origin(config: &ClientConfig) -> Result<&str> {
    if config.artifact_unix.is_some() {
        return Ok(UNIX_ARTIFACT_ORIGIN);
    }
    config
        .artifact_url
        .as_deref()
        .context("artifact_url or artifact_unix not configured")
}

fn http_client(config: &ClientConfig) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none());
    #[cfg(unix)]
    if let Some(path) = &config.artifact_unix {
        return Ok(builder.no_proxy().unix_socket(path.as_path()).build()?);
    }
    if let Some(proxy) = &config.proxy {
        builder = builder.proxy(reqwest::Proxy::all(transport::proxy_url(proxy)?)?);
    }
    if let Some(path) = &config.ca_certificate {
        builder =
            builder.add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(path)?)?);
    }
    Ok(builder.build()?)
}
/// Client-side upload/download ceiling; managed servers may impose a lower cap.
pub const MAX_ARTIFACT_BYTES: usize = crate::upload::MAX_FILE_BYTES;
const MAX_ARTIFACT_REPLY: usize = 8192;

async fn artifact_response(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    response.error_for_status_ref()?;
    ensure!(
        response.status().is_success(),
        "artifact redirects are not supported"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            chunk.len() <= limit.saturating_sub(bytes.len()),
            "artifact response too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

mod uploads;
pub use uploads::{
    ResolveResult, UploadFailure, UploadResult, not_stored_message, resolve_upload, submit_upload,
};

/// Upload bytes once, confirming or resolving the receipt without opening IRC.
pub async fn upload_bytes(
    config: &ClientConfig,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
) -> Result<Value> {
    upload_buffer(config, channel, filename, bytes, false).await
}

/// Stage bytes privately for a later message to publish.
pub async fn stage_bytes(
    config: &ClientConfig,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
) -> Result<Value> {
    upload_buffer(config, channel, filename, bytes, true).await
}

async fn upload_buffer(
    config: &ClientConfig,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
    staged: bool,
) -> Result<Value> {
    match uploads::upload_configured(config, None, channel, filename, bytes, staged).await {
        Ok(mut result) => {
            let value = result.value.take();
            result.finish().await;
            Ok(value)
        }
        Err(error) => Err(error.into()),
    }
}

/// Download a UUID from the configured origin into a new private local file.
/// The returned server filename is metadata only; it never selects the path.
pub async fn download(config: &ClientConfig, artifact: &str, path: &Path) -> Result<Value> {
    download_with_unavailable(config, artifact, path, false).await
}

/// Optionally report a missing or inaccessible artifact as an explicit result.
pub async fn download_with_unavailable(
    config: &ClientConfig,
    artifact: &str,
    path: &Path,
    report_unavailable: bool,
) -> Result<Value> {
    let id = uuid::Uuid::parse_str(artifact).context("artifact must be an ID, not a URL")?;
    let base = artifact_origin(config)?;
    let response = http_client(config)?
        .get(format!("{}/v1/artifacts/{id}", base.trim_end_matches('/')))
        .basic_auth(&config.account, Some(config.token()?))
        .send()
        .await?;
    if report_unavailable && response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(json!({"unavailable":true}));
    }
    response.error_for_status_ref()?;
    ensure!(
        response.status().is_success(),
        "artifact redirects are not supported"
    );
    let filename = response
        .headers()
        .get(reqwest::header::CONTENT_DISPOSITION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("attachment; filename=\""))
        .and_then(|h| h.strip_suffix('"'))
        .filter(|name| crate::attachments::valid_name(name))
        .context("invalid artifact filename response")?
        .to_owned();
    let bytes = artifact_response(response, MAX_ARTIFACT_BYTES).await?;
    crate::config::write_private(path, &bytes)?;
    Ok(
        json!({"bytes":bytes.len(),"sha256":crate::config::token_hash_bytes(&bytes),"filename":filename}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_system_membership_requires_the_outbound_join_target_and_label() {
        let join = Message::parse("@+airc.dev/read-id=0000000000000001 JOIN #a").unwrap();
        let pending = ExpectedJoin::from_request(&join).unwrap();
        for wrong in [
            "@airc.dev/read-id=0000000000000001 :Alice!alice@airc JOIN #b",
            ":Alice!alice@airc JOIN #a",
            "@airc.dev/read-id=0000000000000002 :Alice!alice@airc JOIN #a",
            "@airc.dev/read-id=0000000000000001;batch=h :Alice!alice@airc JOIN #a",
            "@airc.dev/read-id=0000000000000001 :Alice!alice@airc TOPIC #a :wrong kind",
        ] {
            assert!(!pending.matches(&Message::parse(wrong).unwrap()));
        }
        let own =
            Message::parse("@airc.dev/read-id=0000000000000001 :Alice!alice@airc JOIN #a").unwrap();
        assert!(pending.matches(&own));
    }

    #[test]
    fn system_routing_uses_authenticated_wire_membership_in_order() {
        let mut input = SystemInput {
            enabled: true,
            routed: true,
            nick: "Reader".into(),
            joined: BTreeMap::new(),
            history: None,
            named: false,
        };
        let server = "test.airc";
        let consume = |input: &mut SystemInput, wire: &str| {
            let mut message = Message::parse(wire)?;
            input
                .observe(&mut message, server, "alice")
                .map(|accepted| (accepted, message))
        };
        consume(&mut input, ":Reader!alice@airc JOIN #qa").unwrap();
        consume(&mut input, ":Reader!outsider@airc JOIN #hidden").unwrap();
        consume(&mut input, ":Reader!alice@airc NICK Renamed").unwrap();
        consume(&mut input, ":Renamed!alice@airc JOIN #ops").unwrap();
        let tags = "airc.dev/system-publisher=controller;time=2026-12-12T11:00:00.000Z;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01";
        let event = |route: &str, prefix: &str| {
            format!(
                "@{tags};airc.dev/system-channels={route} :{prefix} SYSTEM #ops 1 test.status info :ok"
            )
        };
        let joined = ["#ops", "#qa"];
        // Use the bitmask even for a small JOIN set by constructing the same
        // shape that a bounded test server can send.
        use sha2::Digest;
        let digest = format!("{:x}", sha2::Sha256::digest(joined.join(",")));
        let route = format!("~{:032x}.{digest}", 3);
        let wire = event(&route, server);
        let (valid, expanded) = consume(&mut input, &wire).unwrap();
        assert!(valid);
        assert_eq!(expanded.tags[system::CHANNELS], "#ops,#qa");
        let wrong_prefix = consume(&mut input, &event("#ops,#qa", "other.airc")).unwrap_err();
        assert_eq!(
            wrong_prefix.to_string(),
            "GAP: invalid SYSTEM server prefix"
        );
        let mut missing_prefix = expanded;
        missing_prefix.prefix = None;
        let error = input
            .observe(&mut missing_prefix, server, "alice")
            .unwrap_err();
        assert_eq!(error.to_string(), "GAP: invalid SYSTEM server prefix");
        assert!(consume(&mut input, &event("#ops,#hidden", server)).is_err());

        consume(&mut input, ":author!author@airc KICK #qa Renamed :removed").unwrap();
        assert!(consume(&mut input, &wire).is_err());
        assert!(consume(&mut input, &event("#ops", server)).unwrap().0);
        let tagged_history = format!(
            "@batch=h1;{}",
            event("#ops", server).trim_start_matches('@')
        );
        assert!(consume(&mut input, &tagged_history).is_err());
        let history = format!("@batch=h1;{tags} :{server} SYSTEM #ops 1 test.status info :ok");
        assert!(consume(&mut input, &history).is_err());
        consume(&mut input, ":test.airc BATCH +h1 chathistory #ops").unwrap();
        assert!(consume(&mut input, &history).unwrap().0);
        consume(&mut input, ":test.airc BATCH -h1").unwrap();
        assert!(consume(&mut input, &history).is_err());
        consume(&mut input, ":Renamed!alice@airc PART #ops").unwrap();
        assert!(consume(&mut input, &event("#ops", server)).is_err());

        input.routed = false;
        let old = format!("@{tags} :{server} SYSTEM #ops 1 test.status info :ok");
        assert!(consume(&mut input, &old).unwrap().0);
        assert!(
            !consume(&mut input, &old.replace(server, "other.airc"))
                .unwrap()
                .0
        );
        assert!(!consume(&mut input, &event("#ops", server)).unwrap().0);
    }

    #[test]
    fn unrelated_events_never_resolve_or_drop_the_pending_send() {
        let config: ClientConfig = toml::from_str(
            "host = \"127.0.0.1\"\nport = 6667\naccount = \"alice\"\nnick = \"alice\"\ntoken_file = \"t\"\n",
        )
        .unwrap();
        let mut ring = Ring {
            events: VecDeque::new(),
            bytes: 0,
            cursor: 0,
            error: None,
            pins: None,
        };
        let text = "a\nb";
        let mut pending = Some(Pending {
            receipt: "r1".into(),
            target: "#space".into(),
            digest: crate::config::token_hash_bytes(text.as_bytes()),
            reply: None,
            attach: None,
            until: tokio::time::Instant::now(),
        });
        let mut join = Message::new("JOIN", ["#space"]);
        join.prefix = Some("bob!bob@airc".into());
        let mut other = Message::new("PRIVMSG", ["#space", text]);
        other.prefix = Some("bob!bob@airc".into());
        other.tags.insert("account".into(), "bob".into());
        other.tags.insert(SEND_TAG.into(), "r1".into());
        let unrelated = Message::new("404", ["alice", "#other", "Cannot send"]);
        for message in [join, other, unrelated] {
            observe(&config, &mut ring, &mut pending, message);
            assert!(
                pending.is_some(),
                "unrelated or forged events keep the send pending"
            );
        }
        let mut echo = Message::new("PRIVMSG", ["#SPACE", text]);
        echo.prefix = Some("Alice!alice@airc".into());
        echo.tags.insert("account".into(), "alice".into());
        echo.tags.insert(SEND_TAG.into(), "r1".into());
        echo.tags.insert("msgid".into(), "m1".into());
        observe(&config, &mut ring, &mut pending, echo);
        assert!(pending.is_none());
        let (_, receipt, _) = ring.events.back().unwrap();
        assert_eq!(receipt["state"], "confirmed");
        assert_eq!(receipt["msgid"], "m1");
        assert_eq!(ring.events.len(), 5, "every message is still recorded");
    }

    #[test]
    fn a_receipt_needs_the_same_reply_and_published_attachments() {
        use crate::attachments::{Attach, Published, RESERVED_TAG, encode_published};
        let config: ClientConfig = toml::from_str(
            "host = \"127.0.0.1\"\nport = 6667\naccount = \"alice\"\nnick = \"alice\"\ntoken_file = \"t\"\n",
        )
        .unwrap();
        let a = "0f8fad5b-d9cb-469f-a165-70867728950e";
        let b = "7c9e6679-7425-40de-944b-e07fc1f90ae7";
        let text = "see [Image #1]";
        let pending = Pending {
            receipt: "r1".into(),
            target: "#space".into(),
            digest: crate::config::token_hash_bytes(text.as_bytes()),
            reply: Some("parent".into()),
            attach: Some(vec![Attach {
                id: a.into(),
                at: 4,
            }]),
            until: tokio::time::Instant::now(),
        };
        let published = |id: &str, at: usize| {
            encode_published(&[Published {
                id: id.into(),
                bytes: 3,
                sha256: "a".repeat(64),
                at,
                name: "paste-1.png".into(),
            }])
        };
        // Token, account, nick, target and text all match in every case.
        let echo = |reply: Option<&str>, artifacts: Option<String>| {
            let mut m = Message::new("PRIVMSG", ["#space", text]);
            m.prefix = Some("alice!alice@airc".into());
            m.tags.insert("account".into(), "alice".into());
            m.tags.insert(SEND_TAG.into(), "r1".into());
            if let Some(reply) = reply {
                m.tags.insert("+reply".into(), reply.into());
            }
            if let Some(artifacts) = artifacts {
                m.tags.insert(RESERVED_TAG.into(), artifacts);
            }
            m
        };
        assert!(confirms(
            &config,
            &pending,
            &echo(Some("parent"), Some(published(a, 4)))
        ));
        for (why, message) in [
            (
                "other artifact",
                echo(Some("parent"), Some(published(b, 4))),
            ),
            ("other offset", echo(Some("parent"), Some(published(a, 5)))),
            ("no artifacts", echo(Some("parent"), None)),
            ("invalid tag", echo(Some("parent"), Some("x".into()))),
            ("other reply", echo(Some("other"), Some(published(a, 4)))),
            ("no reply", echo(None, Some(published(a, 4)))),
        ] {
            assert!(!confirms(&config, &pending, &message), "{why}");
        }
        let plain = Pending {
            reply: None,
            attach: None,
            ..pending
        };
        assert!(confirms(&config, &plain, &echo(None, None)));
        assert!(
            !confirms(&config, &plain, &echo(None, Some(published(a, 4)))),
            "a plain send never confirms an echo that published attachments"
        );
        // A mismatched echo is recorded but leaves the send pending: no receipt.
        let mut ring = Ring {
            events: VecDeque::new(),
            bytes: 0,
            cursor: 0,
            error: None,
            pins: None,
        };
        let mut waiting = Some(Pending {
            reply: Some("parent".into()),
            attach: Some(vec![Attach {
                id: a.into(),
                at: 4,
            }]),
            ..plain
        });
        observe(
            &config,
            &mut ring,
            &mut waiting,
            echo(Some("parent"), Some(published(b, 4))),
        );
        assert!(waiting.is_some() && ring.events.len() == 1);
        observe(
            &config,
            &mut ring,
            &mut waiting,
            echo(Some("parent"), Some(published(a, 4))),
        );
        assert!(waiting.is_none());
        assert_eq!(ring.events.back().unwrap().1["state"], "confirmed");
    }

    #[tokio::test]
    async fn cursor_pages_report_gaps_and_resume_without_skipping() {
        let config = ClientConfig {
            host: "127.0.0.1".into(),
            port: 0,
            tls: false,
            allow_insecure: false,
            ca_certificate: None,
            proxy: None,
            account: "alice".into(),
            token_file: "unused".into(),
            nick: "alice".into(),
            channels: vec![],
            artifact_url: None,
            unix: None,
            artifact_unix: None,
            regain: false,
            previous_space_seed: false,
        };
        let (to_client, inbound) = mpsc::channel(16);
        let (outbound, _unused) = mpsc::channel(1);
        let mut connection = Connection {
            outbound,
            inbound,
            capabilities: BTreeSet::new(),
            server_name: "test.airc".into(),
            multiline: None,
            task: tokio::spawn(std::future::pending()),
        };
        let (request, mut input) = mpsc::channel(1);
        let (mut output, response) = tokio::io::duplex(65536);
        let frontend = tokio::spawn(async move {
            run_frontend(
                &config,
                None,
                "test-epoch",
                &mut connection,
                &mut input,
                &mut output,
            )
            .await
        });
        for n in 0..600 {
            to_client
                .send(Message::new("NOTICE", ["#work".into(), n.to_string()]))
                .await
                .unwrap();
        }
        let mut response = BufReader::new(response);
        request
            .send(Ok(
                json!({"id":1,"op":"read","after":0,"limit":2}).to_string()
            ))
            .await
            .unwrap();
        let page: Value =
            serde_json::from_str(&read_line(&mut response, 65536).await.unwrap().unwrap()).unwrap();
        assert_eq!(page["result"]["gap"], true);
        assert_eq!(page["result"]["events"].as_array().unwrap().len(), 2);
        let next = page["result"]["next"].as_u64().unwrap();
        assert!(next < page["result"]["latest"].as_u64().unwrap());
        request
            .send(Ok(
                json!({"id":2,"op":"read","after":next,"limit":2}).to_string()
            ))
            .await
            .unwrap();
        let page: Value =
            serde_json::from_str(&read_line(&mut response, 65536).await.unwrap().unwrap()).unwrap();
        assert_eq!(page["result"]["events"][0]["cursor"], next + 1);
        assert_eq!(page["result"]["gap"], false);
        request
            .send(Ok(json!({"id":3,"op":"read","unknown":true}).to_string()))
            .await
            .unwrap();
        let page: Value =
            serde_json::from_str(&read_line(&mut response, 65536).await.unwrap().unwrap()).unwrap();
        assert_eq!(page["ok"], false);
        request
            .send(Ok(json!({"id":4,"op":"quit"}).to_string()))
            .await
            .unwrap();
        frontend.await.unwrap().unwrap();
    }
}

#[cfg(test)]
mod presence_tests {
    use super::*;

    #[test]
    fn topic_operation_distinguishes_query_clear_and_set_and_rejects_null() {
        let operation = |json: &str| serde_json::from_str::<Request>(json).map(|r| r.op);
        for (json, params) in [
            (r##"{"id":1,"op":"topic","channel":"#a"}"##, vec!["#a"]),
            (
                r##"{"id":2,"op":"topic","channel":"#a","text":""}"##,
                vec!["#a", ""],
            ),
            (
                r##"{"id":3,"op":"topic","channel":"#a","text":"Plan: ship"}"##,
                vec!["#a", "Plan: ship"],
            ),
        ] {
            let message = to_message(operation(json).unwrap()).unwrap();
            assert_eq!(message.command, "TOPIC");
            assert_eq!(message.params, params);
        }
        assert!(operation(r##"{"id":4,"op":"topic","channel":"#a","text":null}"##).is_err());
        assert!(operation(r##"{"id":5,"op":"topic","channel":"#a","extra":1}"##).is_err());
        for text in ["é".repeat(101), "a\rb".into(), "a\nb".into(), "a\0b".into()] {
            assert!(topic_message("#a", Some(&text)).is_err());
        }
        assert!(topic_message("not-a-channel", None).is_err());
        assert!(topic_message("#a", Some(&"é".repeat(100))).is_ok());
    }

    #[tokio::test]
    async fn jsonl_version_one_rejects_topic_without_queueing() {
        let config: ClientConfig = toml::from_str(
            "host = \"127.0.0.1\"\nport = 6667\naccount = \"alice\"\nnick = \"alice\"\ntoken_file = \"t\"\n",
        )
        .unwrap();
        let (_to_client, inbound) = mpsc::channel(1);
        let (outbound, mut written) = mpsc::channel(1);
        let mut connection = Connection {
            outbound,
            inbound,
            capabilities: BTreeSet::new(),
            server_name: "test.airc".into(),
            multiline: None,
            task: tokio::spawn(std::future::pending()),
        };
        let (request, mut input) = mpsc::channel(2);
        let (mut output, response) = tokio::io::duplex(65536);
        let frontend = tokio::spawn(async move {
            run_frontend(
                &config,
                None,
                "epoch",
                &mut connection,
                &mut input,
                &mut output,
            )
            .await
        });
        request
            .send(Ok(r##"{"id":1,"op":"topic","channel":"#a"}"##.into()))
            .await
            .unwrap();
        request
            .send(Ok(r#"{"id":2,"op":"quit"}"#.into()))
            .await
            .unwrap();
        let mut response = BufReader::new(response);
        let reply: Value =
            serde_json::from_str(&read_line(&mut response, 65536).await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["ok"], false, "{reply}");
        assert!(reply["error"].as_str().unwrap().contains("version 2"));
        frontend.await.unwrap().unwrap();
        assert!(written.try_recv().is_err(), "nothing was queued");
    }

    #[test]
    fn explicit_presence_and_roster_operations_validate_before_queueing() {
        for (json, command, params) in [
            (
                r#"{"op":"away","reason":"explicit claim"}"#,
                "AWAY",
                vec!["explicit claim"],
            ),
            (r#"{"op":"back"}"#, "AWAY", vec![]),
            (r##"{"op":"who","channel":"#work"}"##, "WHO", vec!["#work"]),
        ] {
            let operation: Operation = serde_json::from_str(json).unwrap();
            let message = to_message(operation).unwrap();
            assert_eq!(message.command, command);
            assert_eq!(message.params, params);
        }
        for reason in [
            "".to_owned(),
            "é".repeat(101),
            "line\nbreak".into(),
            "x\0y".into(),
            "x\ry".into(),
        ] {
            assert!(away_message(Some(&reason)).is_err());
        }
        assert!(away_message(Some(&"é".repeat(100))).is_ok());
        assert!(
            to_message(Operation::Who {
                channel: "not-a-channel".into()
            })
            .is_err()
        );
    }
}
