use super::{ClientConfig, MAX_ARTIFACT_BYTES, MAX_ARTIFACT_REPLY, artifact_origin};
use crate::{
    config::token_hash_bytes,
    protocol::{fold, valid_channel},
    upload::{
        BeginReply, Outcome, Preparation, REPLACED, Receipt, Reservation, Scope, canonical_uuid,
        valid_digest,
    },
};
use anyhow::{Context, Result, ensure};
use http::{ExchangeError, Reply};
use hyper::StatusCode;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

mod http;
mod state;

const REFUSAL_BYTES: usize = 512;
const REFUSAL_HEADER: &str = "x-airc-refusal";

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    NotSent,
    Refused,
    NotStored,
    Consumed,
    ResolveRefused,
    NoAnswer,
    InvalidReceipt,
    Unconfirmed,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Input,
    Begin,
    Put,
    Resolve,
}

#[derive(Debug, Serialize)]
struct FailureDetails {
    kind: Kind,
    phase: Phase,
    upload_id: Option<String>,
    status: Option<u16>,
    code: Option<String>,
    msgid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    state_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cause: Option<String>,
    #[serde(skip)]
    diagnostic: String,
    #[serde(skip)]
    settled: Option<state::Slot>,
}

#[derive(Debug)]
pub struct UploadFailure(Box<FailureDetails>);

impl UploadFailure {
    fn new(kind: Kind, phase: Phase, upload_id: Option<String>, diagnostic: String) -> Self {
        Self(Box::new(FailureDetails {
            kind,
            phase,
            upload_id,
            diagnostic,
            status: None,
            code: None,
            msgid: None,
            cause: None,
            state_path: None,
            settled: None,
        }))
    }

    pub fn input(error: impl std::fmt::Display) -> Self {
        let detail = escaped(&error.to_string(), 512);
        Self::new(
            Kind::NotSent,
            Phase::Input,
            None,
            format!("No file was sent. {detail} Correct the input before uploading again."),
        )
    }

    fn save(phase: Phase, id: Option<String>, path: &Path, error: anyhow::Error) -> Self {
        let display_path = escaped(&path.to_string_lossy(), 1024);
        let display_cause = escaped(&format!("{error:#}"), 512);
        let mut failure = Self::new(
            Kind::NotSent,
            phase,
            id,
            format!(
                "No file was sent. AIRC could not save the upload details at {display_path} ({display_cause}). Fix the state directory before uploading again."
            ),
        );
        failure.0.state_path = Some(escaped(&path.to_string_lossy(), 256));
        failure.0.cause = Some(escaped(&format!("{error:#}"), 128));
        failure
    }

    /// The fixed fields plus the two bounded state diagnostics fit in 1024
    /// bytes after JSON encoding, including the terminating LF.
    pub fn report(&self) -> String {
        serde_json::to_string(&self.0).expect("upload failure uses only serializable fields")
    }

    pub async fn finish(self) {
        if let Some(slot) = self.0.settled {
            let _ = tokio::task::spawn_blocking(move || slot.retire()).await;
        }
    }
}

impl std::fmt::Display for UploadFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(&self.0.diagnostic)
    }
}

impl std::error::Error for UploadFailure {}

fn escaped(value: &str, limit: usize) -> String {
    let mut result = String::new();
    for c in value.chars() {
        let piece = if c.is_control() || matches!(c, '"' | '\\') {
            c.escape_default().to_string()
        } else {
            c.to_string()
        };
        if piece.len() > limit.saturating_sub(result.len()) {
            break;
        }
        result.push_str(&piece);
    }
    result
}

#[derive(Debug)]
pub struct UploadResult {
    pub value: Value,
    slot: Option<state::Slot>,
}

impl UploadResult {
    pub async fn finish(self) {
        if let Some(slot) = self.slot {
            let _ = tokio::task::spawn_blocking(move || slot.retire()).await;
        }
    }
}

#[derive(Debug)]
pub enum ResolveResult {
    Stored(UploadResult),
    NotStored(UploadResult),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    config: ConfigLocation,
    origin: String,
    unix: Option<PathBuf>,
    scope: Scope,
    preparation: Preparation,
    reservation: Option<Reservation>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConfigLocation {
    File(PathBuf),
    // Embedders can pass a configuration directly. Its private record carries
    // the same validated settings and token *location*, never token contents.
    Supplied(Box<ClientConfig>),
}

impl ConfigLocation {
    fn path(&self) -> Option<&Path> {
        match self {
            Self::File(path) => Some(path),
            Self::Supplied(_) => None,
        }
    }

    fn reopen(&self) -> Result<ClientConfig> {
        match self {
            Self::File(path) => {
                ensure!(
                    std::fs::canonicalize(path)? == *path,
                    "upload configuration location changed"
                );
                ClientConfig::load(path)
            }
            Self::Supplied(config) => {
                config.validate()?;
                Ok((**config).clone())
            }
        }
    }
}

impl Binding {
    fn validate(&self, id: &str) -> Result<&Reservation> {
        let key = self
            .reservation
            .as_ref()
            .context("upload details were never completed")?;
        ensure!(
            key.valid()
                && key.id() == id
                && key.upload == self.preparation.upload
                && self.config.path().is_none_or(Path::is_absolute)
                && valid_channel(&self.scope.channel)
                && self.scope.channel == fold(&self.scope.channel)
                && self.scope.account == fold(&self.scope.account)
                && crate::protocol::valid_nick(&self.scope.account)
                && crate::attachments::valid_name(&self.preparation.filename)
                && !self.scope.staged
                && self.preparation.bytes <= MAX_ARTIFACT_BYTES
                && valid_digest(&self.preparation.sha256),
            "upload details do not match the requested ID"
        );
        Ok(key)
    }

    fn matches_config(&self, config: &ClientConfig) -> bool {
        self.scope.account == fold(&config.account)
            && self.unix == config.artifact_unix
            && artifact_origin(config).ok() == Some(&self.origin)
    }

    fn url(&self, key: Option<&Reservation>, tail: Option<&str>) -> Result<Url> {
        let mut url = Url::parse(&self.origin)?;
        let route = if self.scope.staged {
            "staged"
        } else {
            "artifacts"
        };
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid artifact URL"))?;
            path.extend(["v2", "channels", &self.scope.channel, route]);
            if let Some(key) = key {
                path.extend([&key.upload, &key.artifact]);
            }
            if let Some(tail) = tail {
                path.push(tail);
            }
        }
        Ok(url)
    }
}

/// Read the original configuration once, then use its verified identity
/// throughout begin, PUT and automatic resolve.
pub async fn submit_upload(
    config_path: &Path,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
    staged: bool,
    expectations: (Option<u64>, Option<&str>),
) -> std::result::Result<UploadResult, UploadFailure> {
    let path = std::fs::canonicalize(config_path).map_err(UploadFailure::input)?;
    let config = ClientConfig::load(&path).map_err(UploadFailure::input)?;
    submit(
        &config,
        ConfigLocation::File(path),
        channel,
        filename,
        bytes,
        staged,
        expectations,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn submit(
    config: &ClientConfig,
    config_location: ConfigLocation,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
    staged: bool,
    (expected_bytes, expected_digest): (Option<u64>, Option<&str>),
) -> std::result::Result<UploadResult, UploadFailure> {
    if !valid_channel(channel) {
        return Err(UploadFailure::input("invalid channel"));
    }
    if !crate::attachments::valid_name(filename) {
        return Err(UploadFailure::input(
            "filename must use 1–100 letters, digits, dots, dashes or underscores",
        ));
    }
    if bytes.len() > MAX_ARTIFACT_BYTES {
        return Err(UploadFailure::input("upload exceeds 16 MiB"));
    }
    let digest = token_hash_bytes(&bytes);
    if expected_bytes.is_some_and(|size| size != bytes.len() as u64)
        || expected_digest.is_some_and(|sha256| !sha256.eq_ignore_ascii_case(&digest))
    {
        return Err(UploadFailure::new(
            Kind::NotSent, Phase::Input, None,
            "Upload input does not match the expected size or SHA-256. No file was sent. Correct the input or the expected value.".into(),
        ));
    }
    let mut binding = Binding {
        config: config_location,
        origin: artifact_origin(config)
            .map_err(UploadFailure::input)?
            .into(),
        unix: config.artifact_unix.clone(),
        scope: Scope {
            account: fold(&config.account),
            channel: fold(channel),
            staged,
        },
        preparation: Preparation {
            upload: uuid::Uuid::new_v4().to_string(),
            filename: filename.into(),
            bytes: bytes.len(),
            sha256: digest,
        },
        reservation: None,
    };
    let credentials = config.clone();
    let token = tokio::task::spawn_blocking(move || credentials.token())
        .await
        .map_err(UploadFailure::input)?
        .map_err(UploadFailure::input)?;
    let begin = binding
        .url(None, Some("begin"))
        .map_err(UploadFailure::input)?;
    let slot = if staged {
        None
    } else {
        let root = state::root().map_err(|error| {
            UploadFailure::save(Phase::Input, None, Path::new(".uploads"), error)
        })?;
        let path = state::record_path(&root, &binding.preparation.upload);
        let prepared = binding.clone();
        let slot = tokio::task::spawn_blocking(move || {
            state::Slot::reserve(&root, &prepared.preparation.upload, &prepared)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
        .map_err(|error| UploadFailure::save(Phase::Input, None, &path, error))?;
        Some(slot)
    };
    let metadata = serde_json::to_vec(&binding.preparation).map_err(UploadFailure::input)?;
    let begin = match http::post(config, begin, &token, None, metadata).await {
        Ok(reply) => match reservation(&binding, &reply) {
            Ok(key) => key,
            Err(mut failure) => {
                failure.0.settled = slot;
                return Err(failure);
            }
        },
        Err(error) => {
            let mut failure = match error {
                ExchangeError::Break => no_answer(&binding, None),
                ExchangeError::Invalid(status) => invalid_begin(status),
            };
            failure.0.settled = slot;
            return Err(failure);
        }
    };
    let id = begin.id();
    let target = binding
        .url(Some(&begin), None)
        .map_err(|_| invalid_begin(Some(201)))?;
    binding.reservation = Some(begin.clone());
    let slot = if let Some(slot) = slot {
        let path = slot.path();
        let prepared = binding.clone();
        let slot = tokio::task::spawn_blocking(move || {
            slot.save(&prepared)?;
            Ok(slot)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
        .map_err(|error| UploadFailure::save(Phase::Begin, Some(id.clone()), &path, error))?;
        Some(slot)
    } else {
        None
    };
    match http::put(config, target, &token, &begin, bytes).await {
        Ok(reply) => match interpret(&binding, &begin, Phase::Put, reply) {
            Ok(Determined::Stored(value)) => Ok(UploadResult { value, slot }),
            Ok(_) => Err(invalid_receipt(Phase::Put, &begin, staged)),
            Err(mut failure) => {
                if matches!(failure.0.kind, Kind::Refused) {
                    failure.0.settled = slot;
                }
                Err(failure)
            }
        },
        Err(ExchangeError::Invalid(status)) => Err(unconfirmed(Phase::Put, &begin, status, staged)),
        Err(ExchangeError::Break) => match resolve_once(config, &binding, &begin, &token).await? {
            Determined::Stored(value) => Ok(UploadResult { value, slot }),
            Determined::NotStored => {
                let mut failure = UploadFailure::new(
                    Kind::NotStored,
                    Phase::Resolve,
                    Some(id),
                    NOT_STORED.into(),
                );
                failure.0.status = Some(200);
                failure.0.code = Some("not-stored".into());
                failure.0.settled = slot;
                Err(failure)
            }
            Determined::Consumed(msgid, _) => {
                let mut failure =
                    UploadFailure::new(Kind::Consumed, Phase::Resolve, Some(id), consumed(&msgid));
                failure.0.status = Some(200);
                failure.0.msgid = Some(msgid);
                failure.0.settled = slot;
                Err(failure)
            }
        },
    }
}

pub(super) async fn upload_configured(
    config: &ClientConfig,
    config_path: Option<&Path>,
    channel: &str,
    filename: &str,
    bytes: Vec<u8>,
    staged: bool,
) -> std::result::Result<UploadResult, UploadFailure> {
    let source = match config_path {
        Some(path) => ConfigLocation::File(path.into()),
        None => ConfigLocation::Supplied(Box::new(config.clone())),
    };
    submit(
        config,
        source,
        channel,
        filename,
        bytes,
        staged,
        (None, None),
    )
    .await
}

pub(super) async fn upload_file(
    config: &ClientConfig,
    config_path: Option<&Path>,
    channel: &str,
    path: &Path,
) -> std::result::Result<UploadResult, UploadFailure> {
    use tokio::io::AsyncReadExt;
    let input = async {
        let file = tokio::fs::File::open(path).await?;
        let metadata = file.metadata().await?;
        ensure!(
            metadata.is_file() && metadata.len() <= MAX_ARTIFACT_BYTES as u64,
            "upload requires a regular file of at most 16 MiB"
        );
        let mut bytes = Vec::new();
        file.take(MAX_ARTIFACT_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .await?;
        let filename = path
            .file_name()
            .and_then(|s| s.to_str())
            .context("invalid filename")?;
        Ok::<_, anyhow::Error>((filename, bytes, metadata.len()))
    }
    .await
    .map_err(UploadFailure::input)?;
    let (filename, bytes, size) = input;
    let source = match config_path {
        Some(path) => ConfigLocation::File(path.into()),
        None => ConfigLocation::Supplied(Box::new(config.clone())),
    };
    submit(
        config,
        source,
        channel,
        filename,
        bytes,
        false,
        (Some(size), None),
    )
    .await
}

const NOT_STORED: &str = "The file is not stored. Uploading it again is safe.";

pub fn not_stored_message() -> &'static str {
    NOT_STORED
}

fn consumed(msgid: &str) -> String {
    format!("The file was published in message {msgid}. Do not upload it again.")
}

fn reservation(
    binding: &Binding,
    reply: &Reply,
) -> std::result::Result<Reservation, UploadFailure> {
    if let Some(refusal) = marked(reply, Phase::Begin, binding.scope.staged) {
        return Err(refusal.failure(Phase::Begin, None, binding.scope.staged));
    }
    let status = Some(reply.status.as_u16());
    if reply.status != StatusCode::CREATED || reply.headers.contains_key(REFUSAL_HEADER) {
        return Err(invalid_begin(status));
    }
    let reply: BeginReply =
        serde_json::from_slice(&reply.body).map_err(|_| invalid_begin(status))?;
    if !reply.reservation.valid()
        || reply.reservation.upload != binding.preparation.upload
        || reply.scope != binding.scope
    {
        return Err(invalid_begin(status));
    }
    Ok(reply.reservation)
}

fn invalid_begin(status: Option<u16>) -> UploadFailure {
    let mut failure = UploadFailure::new(
        Kind::NotSent,
        Phase::Begin,
        None,
        "No file was sent. The server did not provide a valid upload reservation. Uploading again is safe.".into(),
    );
    failure.0.status = status;
    failure
}

fn invalid_receipt(phase: Phase, key: &Reservation, staged: bool) -> UploadFailure {
    let id = key.id();
    let diagnostic = if staged {
        "The staging receipt does not match the submitted file. Stage the file again.".into()
    } else {
        format!(
            "Upload receipt does not match the submitted file. Storage is unconfirmed. {}",
            lookup_later(&id)
        )
    };
    UploadFailure::new(Kind::InvalidReceipt, phase, Some(id), diagnostic)
}

fn unconfirmed(
    phase: Phase,
    key: &Reservation,
    status: Option<u16>,
    staged: bool,
) -> UploadFailure {
    let id = key.id();
    let diagnostic = if staged {
        "The server did not confirm staging. Stage the file again.".into()
    } else {
        format!("The server did not confirm storage. {}", lookup_later(&id))
    };
    let mut failure = UploadFailure::new(Kind::Unconfirmed, phase, Some(id), diagnostic);
    failure.0.status = status;
    failure
}

fn lookup_later(id: &str) -> String {
    format!("Run `airc artifact resolve {id}` later to learn whether it was stored.")
}

fn lookup_after_fix(id: &str) -> String {
    format!("Run `airc artifact resolve {id}` after the fix to learn whether it was stored.")
}

enum Determined {
    Stored(Value),
    NotStored,
    Consumed(String, Value),
}

fn interpret(
    binding: &Binding,
    key: &Reservation,
    phase: Phase,
    reply: Reply,
) -> std::result::Result<Determined, UploadFailure> {
    if let Some(refusal) = marked(&reply, phase, binding.scope.staged) {
        return Err(refusal.failure(phase, Some(key.id()), binding.scope.staged));
    }
    let resolving = matches!(phase, Phase::Resolve);
    let status = reply.status.as_u16();
    if status != if resolving { 200 } else { 201 } {
        return Err(unconfirmed(phase, key, Some(status), binding.scope.staged));
    }
    let mut invalid = invalid_receipt(phase, key, binding.scope.staged);
    invalid.0.status = Some(status);
    if reply.headers.contains_key(REFUSAL_HEADER) {
        return Err(invalid);
    }
    let Ok(receipt) = serde_json::from_slice::<Receipt>(&reply.body) else {
        return Err(invalid);
    };
    if receipt.reservation != *key || receipt.scope != binding.scope {
        return Err(invalid);
    }
    let Some(outcome) = receipt.into_outcome() else {
        return Err(invalid);
    };
    match outcome {
        Outcome::NotStored if resolving => Ok(Determined::NotStored),
        Outcome::Stored {
            id,
            bytes,
            sha256,
            url,
            msgid,
            staged,
        } if id == key.artifact
            && bytes == binding.preparation.bytes
            && sha256 == binding.preparation.sha256 =>
        {
            match (binding.scope.staged, url, msgid, staged) {
                (true, None, None, Some(true)) => Ok(Determined::Stored(
                    json!({"id":id,"bytes":bytes,"sha256":sha256,"staged":true}),
                )),
                (true, None, Some(msgid), None) if resolving && canonical_uuid(&msgid) => {
                    let value = json!({"id":id,"bytes":bytes,"sha256":sha256,"msgid":msgid});
                    Ok(Determined::Consumed(msgid, value))
                }
                (false, Some(url), Some(msgid), None)
                    if valid_download_url(&url) && canonical_uuid(&msgid) =>
                {
                    Ok(Determined::Stored(
                        json!({"id":id,"bytes":bytes,"sha256":sha256,"url":url,"msgid":msgid}),
                    ))
                }
                _ => Err(invalid),
            }
        }
        _ => Err(invalid),
    }
}

fn valid_download_url(url: &str) -> bool {
    url.len() <= 2048
        && Url::parse(url).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
}

async fn resolve_once(
    config: &ClientConfig,
    binding: &Binding,
    key: &Reservation,
    token: &str,
) -> std::result::Result<Determined, UploadFailure> {
    let url = binding
        .url(Some(key), Some("resolve"))
        .map_err(|_| unconfirmed(Phase::Resolve, key, None, binding.scope.staged))?;
    match http::post(config, url, token, Some(key), Vec::new()).await {
        Ok(reply) => interpret(binding, key, Phase::Resolve, reply),
        Err(ExchangeError::Break) => Err(no_answer(binding, Some(key.id()))),
        Err(ExchangeError::Invalid(status)) => Err(unconfirmed(
            Phase::Resolve,
            key,
            status,
            binding.scope.staged,
        )),
    }
}

pub async fn resolve_upload(id: &str) -> std::result::Result<ResolveResult, UploadFailure> {
    let Some((upload, artifact)) = id.split_once('.') else {
        return Err(unavailable(id, "invalid upload ID"));
    };
    if !canonical_uuid(upload) || !canonical_uuid(artifact) {
        return Err(unavailable(id, "invalid upload ID"));
    }
    let root = state::root().map_err(|error| unavailable(id, &format!("{error:#}")))?;
    let upload = upload.to_owned();
    let (slot, binding) = tokio::task::spawn_blocking(move || state::Slot::open(&root, &upload))
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
        .map_err(|error| unavailable(id, &format!("{error:#}")))?;
    let key = binding
        .validate(id)
        .map_err(|error| unavailable(id, &format!("{error:#}")))?;
    let changed = || {
        let action = lookup_after_fix(id);
        UploadFailure::new(
            Kind::Unconfirmed,
            Phase::Resolve,
            Some(id.into()),
            format!(
                "The upload configuration has changed. Restore the original configuration. {action}"
            ),
        )
    };
    let config = binding.config.reopen().map_err(|_| changed())?;
    if !binding.matches_config(&config) {
        return Err(changed());
    }
    let token = config.token().map_err(|_| changed())?;
    match resolve_once(&config, &binding, key, &token).await? {
        Determined::Stored(value) | Determined::Consumed(_, value) => {
            Ok(ResolveResult::Stored(UploadResult {
                value,
                slot: Some(slot),
            }))
        }
        Determined::NotStored => Ok(ResolveResult::NotStored(UploadResult {
            value: Value::Null,
            slot: Some(slot),
        })),
    }
}

fn unavailable(id: &str, cause: &str) -> UploadFailure {
    let display = escaped(id, 80);
    let cause = escaped(cause, 512);
    UploadFailure::new(
        Kind::Unconfirmed,
        Phase::Resolve,
        Some(display.clone()),
        format!(
            "The original upload details for {display} are unavailable ({cause}). AIRC cannot tell whether the file was stored; uploading it again may publish it twice."
        ),
    )
}

fn no_answer(binding: &Binding, id: Option<String>) -> UploadFailure {
    let action = operator_action(binding.config.path());
    match id {
        Some(id) => {
            let lookup = if binding.scope.staged {
                String::from("Stage the file again after the fix.")
            } else {
                lookup_after_fix(&id)
            };
            let line = format!(
                "The chat server isn't responding. Upload ID {id} was not confirmed.\n{action}\n{lookup}"
            );
            UploadFailure::new(Kind::NoAnswer, Phase::Resolve, Some(id), line)
        }
        None => UploadFailure::new(
            Kind::NoAnswer,
            Phase::Begin,
            None,
            format!("The chat server isn't responding. No file was sent.\n{action}"),
        ),
    }
}

fn operator_action(config: Option<&Path>) -> String {
    let managed =
        std::env::var_os("YOLOCTL_CHAT_CONFIG").and_then(|path| std::fs::canonicalize(path).ok());
    if config.is_none() || managed.as_deref() != config {
        return "Ask the server operator to restart aircd with its existing server configuration."
            .into();
    }
    if let (Ok("vm-service"), Ok(space)) = (
        std::env::var("AIRC_UPLOAD_BACKEND").as_deref(),
        std::env::var("AIRC_UPLOAD_SPACE"),
    ) && valid_upload_space(&space)
    {
        return format!(
            "Ask the person on the host to run yoloctl chat ensure --restart --space {space}."
        );
    }
    "Ask the person on the host to run yoloctl chat ensure --restart --space SPACE for the affected space.".into()
}

fn valid_upload_space(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

struct Marked<'a> {
    status: u16,
    code: &'a str,
    reason: Option<&'static str>,
}

fn marked(reply: &Reply, phase: Phase, staged: bool) -> Option<Marked<'_>> {
    let status = reply.status.as_u16();
    let mut markers = reply.headers.get_all(REFUSAL_HEADER).iter();
    let code = markers.next()?.to_str().ok()?;
    if markers.next().is_some() {
        return None;
    }
    let submits = matches!(phase, Phase::Begin | Phase::Put);
    let put = matches!(phase, Phase::Put);
    let resolve = matches!(phase, Phase::Resolve);
    let reason = match (status, code) {
        (400, "body-read") if submits => Some("Could not read upload body"),
        (400, "filename") if matches!(phase, Phase::Begin) => Some("Invalid filename"),
        (400, "metadata") => Some("Invalid upload metadata"),
        (400, "input-mismatch") if put => {
            Some("Upload size or SHA-256 does not match the reservation")
        }
        (401, "unauthorized") => Some("Authentication required"),
        (403, "unavailable") if submits => {
            Some("Upload unavailable; join with speaking permission")
        }
        (404, "not-found") => match reply.body.as_slice() {
            b"No such channel" => Some("No such channel"),
            body if body == REPLACED.as_bytes() => {
                if !put {
                    return None;
                }
                Some(REPLACED)
            }
            _ => None,
        },
        (404, "channel-replaced") if resolve => Some(REPLACED),
        (408, "timeout") if submits => Some("Upload body timed out"),
        (409, "closed-upload") if put => Some("Upload reservation is closed"),
        (409, "staging-quota") if put && staged => Some("staging quota exceeded for this account"),
        (413, "too-large") if submits => Some("Artifact too large"),
        (503, "busy") => Some("Uploads are busy; try later"),
        (503, "staging-capacity") if put && staged => Some("staging capacity exhausted; try later"),
        (503, "stopping") => Some("Server is stopping"),
        _ => return None,
    };
    Some(Marked {
        status,
        code,
        reason,
    })
}

impl Marked<'_> {
    fn failure(&self, phase: Phase, id: Option<String>, staged: bool) -> UploadFailure {
        let status = self.status;
        let code = self.code;
        let (kind, diagnostic) = if matches!(phase, Phase::Resolve) {
            let id = id.as_deref().expect("resolve has a verified ID");
            let prefix = format!("Receipt lookup refused (HTTP {status}, {code}).");
            let diagnostic = match self.reason {
                Some(REPLACED) if code == "channel-replaced" => format!(
                    "{prefix} {REPLACED}. This upload cannot appear in a new channel with the same name. Uploading it again is safe."
                ),
                Some("No such channel") if staged => format!(
                    "{prefix} No such channel. Ask the server operator to restore channel access, then stage the file again."
                ),
                Some(reason) if staged => {
                    format!("{prefix} {reason}. Staging was not confirmed. Stage the file again.")
                }
                None if staged => {
                    format!("{prefix} Staging was not confirmed. Stage the file again.")
                }
                Some("No such channel") => format!(
                    "{prefix} No such channel. Storage is unconfirmed. Ask the server operator to restore the original account's channel access. {}",
                    lookup_after_fix(id)
                ),
                Some(reason) => format!(
                    "{prefix} {reason}. Storage is unconfirmed. {}",
                    lookup_later(id)
                ),
                None => format!("{prefix} Storage is unconfirmed. {}", lookup_later(id)),
            };
            (Kind::ResolveRefused, diagnostic)
        } else {
            let opening = if matches!(phase, Phase::Begin) {
                "No file was sent."
            } else {
                "The file is not stored."
            };
            let prefix = format!("{opening} Upload refused (HTTP {status}, {code}).");
            let diagnostic = match self.reason {
                Some(reason) => {
                    format!("{prefix} {reason}. Correct the cause before uploading again.")
                }
                None => format!("{prefix} Uploading again is safe."),
            };
            (Kind::Refused, diagnostic)
        };
        let mut result = UploadFailure::new(kind, phase, id, diagnostic);
        result.0.status = Some(status);
        result.0.code = Some(code.into());
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::HeaderMap;

    #[test]
    fn upload_space_names_follow_the_existing_space_grammar() {
        let longest = format!("Dev._-{}.", "A".repeat(56));
        let too_long = format!("{longest}a");
        for space in ["1", "Dev", "dev.one", "a.", "1_b-c", &longest] {
            assert!(valid_upload_space(space), "{space:?}");
        }
        for space in [
            "",
            &too_long,
            ".dev",
            "-dev",
            "_dev",
            "dev/one",
            "dev\\one",
            " dev",
            "dev ",
            "dev\tone",
            "dev\none",
            "dév",
            "dev;one",
            "dev$(one)",
            "dev`one`",
            "dev\0one",
        ] {
            assert!(!valid_upload_space(space), "{space:?}");
        }
    }

    #[test]
    fn upload_recovery_advice_uses_standalone_action_without_a_config_path() {
        assert_eq!(
            operator_action(None),
            "Ask the server operator to restart aircd with its existing server configuration."
        );
    }

    #[tokio::test(start_paused = true)]
    async fn whole_exchanges_enforce_the_three_independent_deadlines() {
        use axum::{
            Json, Router,
            body::Bytes,
            extract::Path,
            routing::{post, put},
        };
        use std::{
            sync::{
                Arc,
                atomic::{AtomicBool, Ordering},
            },
            time::Duration,
        };

        let temp = tempfile::tempdir().unwrap();
        let token = temp.path().join("token");
        std::fs::write(&token, "0123456789abcdef0123456789abcdef").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let config: ClientConfig = toml::from_str(&format!(
            "host='127.0.0.1'\nport=1\ntls=false\naccount='alice'\nnick='alice'\ntoken_file='{}'\nartifact_url='http://{address}'\n",
            token.display()
        )).unwrap();
        let held = Arc::new(AtomicBool::new(true));
        let hold_begin = held.clone();
        let (seen, mut exchanges) = tokio::sync::mpsc::channel(8);
        let began = seen.clone();
        let wrote = seen.clone();
        let app = Router::new()
            .route(
                "/v2/channels/{channel}/staged/begin",
                post(move |Path(channel): Path<String>, body: Bytes| {
                    let began = began.clone();
                    let hold_begin = hold_begin.clone();
                    async move {
                        let prep: Preparation = serde_json::from_slice(&body).unwrap();
                        began.send("begin").await.unwrap();
                        if hold_begin.load(Ordering::SeqCst) {
                            std::future::pending::<()>().await;
                        }
                        (
                            StatusCode::CREATED,
                            Json(BeginReply {
                                reservation: Reservation {
                                    upload: prep.upload,
                                    artifact: uuid::Uuid::new_v4().to_string(),
                                    store: uuid::Uuid::new_v4().to_string(),
                                    incarnation: uuid::Uuid::new_v4().to_string(),
                                },
                                scope: Scope {
                                    account: "alice".into(),
                                    channel,
                                    staged: true,
                                },
                            }),
                        )
                    }
                }),
            )
            .route(
                "/v2/channels/{channel}/staged/{upload}/{artifact}",
                put(move |body: Bytes| {
                    let wrote = wrote.clone();
                    async move {
                        assert_eq!(body.as_ref(), b"flush");
                        wrote.send("put").await.unwrap();
                        std::future::pending::<StatusCode>().await
                    }
                }),
            )
            .route(
                "/v2/channels/{channel}/staged/{upload}/{artifact}/resolve",
                post(move || {
                    let seen = seen.clone();
                    async move {
                        seen.send("resolve").await.unwrap();
                        std::future::pending::<StatusCode>().await
                    }
                }),
            );
        let service = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        // Keep paused time under the test's control while real sockets wake.
        // The wall clock cap prevents a failed fixture from waiting forever.
        let clock_guard = tokio::spawn(async {
            let until = std::time::Instant::now() + Duration::from_secs(8);
            while std::time::Instant::now() < until {
                tokio::task::yield_now().await;
            }
        });
        let start = || {
            let config = config.clone();
            tokio::spawn(async move {
                upload_configured(&config, None, "#work", "file.txt", b"flush".to_vec(), true).await
            })
        };
        let begin = start();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), exchanges.recv())
                .await
                .unwrap(),
            Some("begin")
        );
        tokio::time::advance(Duration::from_secs(119)).await;
        assert!(!begin.is_finished());
        assert!(exchanges.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        let failure = begin.await.unwrap().unwrap_err();
        assert!(matches!(failure.0.phase, Phase::Begin));
        assert!(matches!(failure.0.kind, Kind::NoAnswer));
        assert!(exchanges.try_recv().is_err());

        held.store(false, Ordering::SeqCst);
        let put = start();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), exchanges.recv())
                .await
                .unwrap(),
            Some("begin")
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), exchanges.recv())
                .await
                .unwrap(),
            Some("put")
        );
        tokio::time::advance(Duration::from_secs(119)).await;
        assert!(!put.is_finished());
        assert!(exchanges.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), exchanges.recv())
                .await
                .unwrap(),
            Some("resolve")
        );
        tokio::time::advance(Duration::from_secs(120)).await;
        let failure = put.await.unwrap().unwrap_err();
        assert!(matches!(failure.0.phase, Phase::Resolve));
        assert!(matches!(failure.0.kind, Kind::NoAnswer));
        assert!(failure.0.upload_id.is_some());
        assert!(exchanges.try_recv().is_err());
        clock_guard.abort();
        service.abort();
    }

    #[test]
    fn contradictory_or_repeated_markers_do_not_prove_a_refusal() {
        for (status, codes) in [
            (StatusCode::NOT_FOUND, &["channel-replaced"][..]),
            (StatusCode::FORBIDDEN, &["closed-upload"][..]),
            (StatusCode::CONFLICT, &["closed-upload", "not-found"][..]),
        ] {
            let mut headers = HeaderMap::new();
            for code in codes {
                headers.append(
                    "x-airc-refusal",
                    hyper::header::HeaderValue::from_static(code),
                );
            }
            let reply = Reply {
                status,
                headers,
                body: Vec::new(),
            };
            assert!(marked(&reply, Phase::Put, false).is_none());
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-airc-refusal",
            hyper::header::HeaderValue::from_static("not-found"),
        );
        let reply = Reply {
            status: StatusCode::NOT_FOUND,
            headers,
            body: b"Unrecognized reason".to_vec(),
        };
        let refusal = marked(&reply, Phase::Put, false).unwrap();
        assert!(refusal.reason.is_none());
    }

    #[test]
    fn lookup_refusal_keeps_distinct_machine_codes_and_route_specific_wording() {
        let id = "12345678-1234-4234-8234-123456789012.12345678-1234-4234-8234-123456789013";
        for (code, reason) in [
            ("not-found", "No such channel"),
            ("channel-replaced", REPLACED),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-airc-refusal",
                hyper::header::HeaderValue::from_static(code),
            );
            let reply = Reply {
                status: StatusCode::NOT_FOUND,
                headers,
                body: reason.as_bytes().into(),
            };
            for staged in [false, true] {
                let failure = marked(&reply, Phase::Resolve, staged).unwrap().failure(
                    Phase::Resolve,
                    Some(id.into()),
                    staged,
                );
                let report: Value = serde_json::from_str(&failure.report()).unwrap();
                assert_eq!(
                    report,
                    json!({"kind":"resolve_refused","phase":"resolve","upload_id":id,
                        "status":404,"code":code,"msgid":null})
                );
                let prefix = format!("Receipt lookup refused (HTTP 404, {code}).");
                let expected = match (code, staged) {
                    ("channel-replaced", _) => format!(
                        "{prefix} {REPLACED}. This upload cannot appear in a new channel with the same name. Uploading it again is safe."
                    ),
                    (_, true) => format!(
                        "{prefix} No such channel. Ask the server operator to restore channel access, then stage the file again."
                    ),
                    (_, false) => format!(
                        "{prefix} No such channel. Storage is unconfirmed. Ask the server operator to restore the original account's channel access. Run `airc artifact resolve {id}` after the fix to learn whether it was stored."
                    ),
                };
                assert_eq!(failure.to_string(), expected);
            }
        }
    }
}
