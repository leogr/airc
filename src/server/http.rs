use super::Event;
use super::core::{SharedConfig, UploadRefusal};
use crate::{
    protocol::{fold, valid_channel},
    upload::{INCARNATION_HEADER, METADATA_LIMIT, Preparation, Reservation, STORE_HEADER, Scope},
};
use axum::body::HttpBody;
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};

#[derive(Clone)]
struct Api {
    /// Replaced by membership reload, so revoked tokens stop authenticating.
    config: SharedConfig,
    tx: mpsc::Sender<Event>,
    uploads: Arc<Semaphore>,
    active: ActiveUploads,
    lookups: Arc<Semaphore>,
}

pub(super) async fn serve<L>(
    listener: L,
    config: SharedConfig,
    tx: mpsc::Sender<Event>,
    mut stop: watch::Receiver<bool>,
) -> std::io::Result<()>
where
    L: axum::serve::Listener,
    L::Addr: std::fmt::Debug,
{
    let app = Router::new()
        .route("/v1/channels/{channel}/artifacts", post(legacy))
        .route("/v1/channels/{channel}/staged", post(legacy))
        .route("/v1/artifacts/{id}", get(download))
        .route("/v2/channels/{channel}/{route}/begin", post(begin))
        .route(
            "/v2/channels/{channel}/{route}/{upload}/{artifact}",
            put(submit),
        )
        .route(
            "/v2/channels/{channel}/{route}/{upload}/{artifact}/resolve",
            post(resolve),
        )
        .with_state(Api {
            config,
            tx,
            uploads: Arc::new(Semaphore::new(8)),
            active: ActiveUploads::default(),
            lookups: Arc::new(Semaphore::new(8)),
        });
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = stop.changed().await;
        })
        .await
}

impl Api {
    fn config(&self) -> std::sync::Arc<crate::config::Config> {
        self.config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

fn authenticate(config: &crate::config::Config, headers: &HeaderMap) -> Option<String> {
    let raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let decoded = if let Some(basic) = raw.strip_prefix("Basic ") {
        STANDARD
            .decode(basic)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
    } else {
        raw.strip_prefix("Bearer ").map(str::to_owned)
    };
    decoded
        .as_deref()
        .and_then(|s| s.split_once(':'))
        .and_then(|(name, token)| config.authenticate(name, token))
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [
            (
                header::WWW_AUTHENTICATE.as_str(),
                "Basic realm=\"AIRC artifacts\", charset=\"UTF-8\"",
            ),
            (REFUSAL, "unauthorized"),
        ],
        "Authentication required",
    )
        .into_response()
}

/// Marks an upload answer given before the request reached the store, so
/// nothing was stored. A status without it (a lost actor reply, a proxy
/// failure) proves nothing about the outcome.
const REFUSAL: &str = "x-airc-refusal";

fn refused(status: StatusCode, code: &'static str, reason: &'static str) -> Response {
    (status, [(REFUSAL, code)], reason).into_response()
}

#[derive(Clone, Default)]
pub(super) struct ActiveUploads(Arc<Mutex<HashSet<String>>>);

impl ActiveUploads {
    pub fn snapshot(&self) -> HashSet<String> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(super) fn protect(&self, id: &str) -> Option<ActiveUpload> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.into())
            .then(|| ActiveUpload(self.clone(), id.into()))
    }
}

pub(super) struct ActiveUpload(ActiveUploads, String);

impl Drop for ActiveUpload {
    fn drop(&mut self) {
        self.0
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.1);
    }
}

pub(super) enum UploadAction {
    Begin(Preparation, ActiveUploads),
    Put(Reservation, Vec<u8>, ActiveUpload),
    Resolve(Reservation),
}

async fn legacy(State(api): State<Api>, headers: HeaderMap) -> Response {
    if authenticate(&api.config(), &headers).is_none() {
        return unauthorized();
    }
    refused(
        StatusCode::CONFLICT,
        "upgrade-required",
        "Upgrade airc to use upload IDs.",
    )
}

async fn begin(
    State(api): State<Api>,
    Path((channel, route)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let (scope, credential, _) = match request_scope(&api, &headers, &channel, &route) {
        Ok(scope) => scope,
        Err(response) => return *response,
    };
    let Ok(_permit) = api.uploads.clone().try_acquire_owned() else {
        return busy();
    };
    let bytes = match intake(body, METADATA_LIMIT).await {
        Ok(bytes) => bytes,
        Err(response) => return *response,
    };
    let Ok(preparation) = serde_json::from_slice::<Preparation>(&bytes) else {
        return refused(
            StatusCode::BAD_REQUEST,
            "metadata",
            "Invalid upload metadata",
        );
    };
    dispatch(
        &api,
        scope,
        credential,
        UploadAction::Begin(preparation, api.active.clone()),
    )
    .await
}

type UploadPath = (String, String, String, String);

async fn submit(
    State(api): State<Api>,
    Path((channel, route, upload, artifact)): Path<UploadPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let (scope, credential, cap) = match request_scope(&api, &headers, &channel, &route) {
        Ok(scope) => scope,
        Err(response) => return *response,
    };
    let Some(key) = request_key(upload, artifact, &headers) else {
        return refused(
            StatusCode::BAD_REQUEST,
            "metadata",
            "Invalid upload metadata",
        );
    };
    let Ok(_permit) = api.uploads.clone().try_acquire_owned() else {
        return busy();
    };
    let Some(active) = api.active.protect(&key.artifact) else {
        // Another PUT may commit this reservation. This response is not a
        // definitive refusal of the reservation's effect.
        return StatusCode::CONFLICT.into_response();
    };
    let (reply, rx) = oneshot::channel();
    if api
        .tx
        .send(Event::AdmitUpload {
            scope: scope.clone(),
            credential: credential.clone(),
            key: key.clone(),
            reply,
        })
        .await
        .is_err()
    {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "stopping",
            "Server is stopping",
        );
    }
    match rx.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return actor_failure(&error),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
    let data = match intake(body, cap).await {
        Ok(data) => data,
        Err(response) => return *response,
    };
    dispatch(
        &api,
        scope,
        credential,
        UploadAction::Put(key, data, active),
    )
    .await
}

async fn resolve(
    State(api): State<Api>,
    Path((channel, route, upload, artifact)): Path<UploadPath>,
    headers: HeaderMap,
) -> Response {
    let (scope, credential, _) = match request_scope(&api, &headers, &channel, &route) {
        Ok(scope) => scope,
        Err(response) => return *response,
    };
    let Some(key) = request_key(upload, artifact, &headers) else {
        return refused(
            StatusCode::BAD_REQUEST,
            "metadata",
            "Invalid upload metadata",
        );
    };
    let Ok(_permit) = api.lookups.clone().try_acquire_owned() else {
        return busy();
    };
    dispatch(&api, scope, credential, UploadAction::Resolve(key)).await
}

fn request_scope(
    api: &Api,
    headers: &HeaderMap,
    channel: &str,
    route: &str,
) -> Result<(Scope, String, usize), Box<Response>> {
    let config = api.config();
    let (account, credential) =
        verified_identity(&config, headers).ok_or_else(|| Box::new(unauthorized()))?;
    let staged = match route {
        "artifacts" => false,
        "staged" => true,
        _ => return Err(Box::new(StatusCode::NOT_FOUND.into_response())),
    };
    if !valid_channel(channel) {
        return Err(Box::new(refused(
            StatusCode::NOT_FOUND,
            "not-found",
            "No such channel",
        )));
    }
    let cap = config.artifacts.as_ref().unwrap().max_bytes;
    Ok((
        Scope {
            account,
            channel: fold(channel),
            staged,
        },
        credential,
        cap,
    ))
}

fn verified_identity(
    config: &crate::config::Config,
    headers: &HeaderMap,
) -> Option<(String, String)> {
    let account = authenticate(config, headers)?;
    let credential = config
        .accounts
        .iter()
        .find(|entry| entry.name == account)?
        .token_sha256
        .clone();
    Some((account, credential))
}

fn request_key(upload: String, artifact: String, headers: &HeaderMap) -> Option<Reservation> {
    let key = Reservation {
        upload,
        artifact,
        store: headers.get(STORE_HEADER)?.to_str().ok()?.into(),
        incarnation: headers.get(INCARNATION_HEADER)?.to_str().ok()?.into(),
    };
    key.valid().then_some(key)
}

fn busy() -> Response {
    refused(
        StatusCode::SERVICE_UNAVAILABLE,
        "busy",
        "Uploads are busy; try later",
    )
}

async fn intake(mut body: Body, cap: usize) -> Result<Vec<u8>, Box<Response>> {
    let read = async {
        let mut bytes = Vec::new();
        while let Some(frame) =
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
        {
            let frame = frame.map_err(|_| {
                Box::new(refused(
                    StatusCode::BAD_REQUEST,
                    "body-read",
                    "Could not read upload body",
                ))
            })?;
            if let Ok(data) = frame.into_data() {
                if data.len() > cap.saturating_sub(bytes.len()) {
                    return Err(Box::new(refused(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "too-large",
                        "Artifact too large",
                    )));
                }
                bytes.extend_from_slice(&data);
            }
        }
        Ok(bytes)
    };
    tokio::time::timeout(Duration::from_secs(30), read)
        .await
        .unwrap_or_else(|_| {
            Err(Box::new(refused(
                StatusCode::REQUEST_TIMEOUT,
                "timeout",
                "Upload body timed out",
            )))
        })
}

async fn dispatch(api: &Api, scope: Scope, credential: String, action: UploadAction) -> Response {
    let put = matches!(action, UploadAction::Put(..));
    let status = if matches!(action, UploadAction::Resolve(_)) {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    let (reply, rx) = oneshot::channel();
    if api
        .tx
        .send(Event::Upload {
            scope,
            credential,
            action,
            reply,
        })
        .await
        .is_err()
    {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "stopping",
            "Server is stopping",
        );
    }
    match rx.await {
        Ok(Ok(value)) => (status, axum::Json(value)).into_response(),
        Ok(Err(error)) => actor_failure(&error),
        // Axum's handler service is infallible. Unwind the per-connection
        // task before it writes headers, so the client sees a transport break
        // and can resolve the ambiguous submission.
        Err(_) if put => std::panic::resume_unwind(Box::new("upload actor reply lost")),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn actor_failure(error: &anyhow::Error) -> Response {
    match error.downcast_ref::<UploadRefusal>() {
        Some(refusal) if refusal.status == 401 => unauthorized(),
        Some(refusal) => refused(
            StatusCode::from_u16(refusal.status).expect("fixed refusal status"),
            refusal.code,
            refusal.reason,
        ),
        None => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Upload storage operation failed",
        )
            .into_response(),
    }
}

async fn download(State(api): State<Api>, Path(id): Path<String>, headers: HeaderMap) -> Response {
    let (account, credential) = match verified_identity(&api.config(), &headers) {
        Some(identity) => identity,
        None => return unauthorized(),
    };
    if uuid::Uuid::parse_str(&id).is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Ok(_permit) = api.uploads.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let (reply, rx) = oneshot::channel();
    if api
        .tx
        .send(Event::Download {
            account,
            credential,
            id,
            reply,
        })
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(Ok(Some(artifact))) => (
            [
                (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                (
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{}\"", artifact.filename),
                ),
                (header::CACHE_CONTROL, "private, no-store".to_string()),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
            ],
            artifact.data,
        )
            .into_response(),
        Ok(Ok(None)) => StatusCode::NOT_FOUND.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;

    #[tokio::test]
    async fn upload_intake_distinguishes_overflow_and_a_read_error_at_the_limit() {
        let exact = Body::from("exact");
        assert_eq!(intake(exact, 5).await.unwrap(), b"exact");
        let body = Body::from_stream(futures_util::stream::iter([
            Ok(Bytes::from_static(b"exact")),
            Err(std::io::Error::other("body interrupted")),
        ]));
        let broken = intake(body, 5).await.unwrap_err();
        assert_eq!(broken.status(), 400);
        assert_eq!(broken.headers()[REFUSAL], "body-read");

        let extra = intake(Body::from("exact!"), 5).await.unwrap_err();
        assert_eq!(extra.status(), 413);
        assert_eq!(extra.headers()[REFUSAL], "too-large");
    }

    #[tokio::test(start_paused = true)]
    async fn upload_intake_times_out_before_any_actor_mutation() {
        let body =
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
        let timeout = intake(body, 5).await.unwrap_err();
        assert_eq!(timeout.status(), 408);
        assert_eq!(timeout.headers()[REFUSAL], "timeout");
    }
}
