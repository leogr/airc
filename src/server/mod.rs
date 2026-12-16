mod ban;
#[cfg(unix)]
mod control;
mod core;
mod http;

pub use crate::store::{RemapStatus, channel_remap_status, remap_channel_grants};

use crate::{
    config::Config,
    protocol::{MAX_LINE, Message, read_line},
    transport::{self, Stream},
};
use anyhow::{Context, Result};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{TcpListener, TcpSocket},
    sync::{Semaphore, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
};

const MAX_CONTROL_REPLY: usize = 1024 * 1024;

enum Event {
    /// `out` carries pre-encoded frame groups; `queued` counts their unwritten bytes.
    Connect {
        id: u64,
        out: mpsc::Sender<String>,
        queued: Arc<AtomicUsize>,
        kill: watch::Sender<bool>,
    },
    Message(u64, Message),
    Disconnect {
        id: u64,
        write_timed_out: bool,
    },
    Tick,
    AdmitUpload {
        scope: crate::upload::Scope,
        credential: String,
        key: crate::upload::Reservation,
        reply: oneshot::Sender<Result<()>>,
    },
    Upload {
        scope: crate::upload::Scope,
        credential: String,
        action: http::UploadAction,
        reply: oneshot::Sender<Result<serde_json::Value>>,
    },
    Download {
        account: String,
        credential: String,
        id: String,
        reply: oneshot::Sender<Result<Option<crate::store::Artifact>>>,
    },
    Control {
        op: ControlOp,
        reply: oneshot::Sender<serde_json::Value>,
    },
    Shutdown,
}

/// A control-socket operation. Reload carries the configuration re-read from
/// the server's own file, with the SHA-256 of exactly those bytes.
pub(super) enum ControlOp {
    Status,
    ChannelStatus(String),
    ChannelAccess {
        channel: String,
        id: String,
        action: AccessAction,
        account: Option<String>,
    },
    Reload(std::result::Result<Box<(Config, String)>, String>),
    SystemPublish(Box<LocalPublish>),
}

#[derive(Clone, Copy, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AccessAction {
    Invite,
    Remove,
    CloseKeepJoined,
    Open,
}

/// A SYSTEM post from the control socket, with its envelope already checked.
/// `source` is a canonical IRC name; the actor refuses a configured account.
pub(super) struct LocalPublish {
    pub source: String,
    pub envelope: crate::system::Envelope,
    pub to: LocalTarget,
}

/// Select all active channels, channels by configured membership, readable
/// channels currently joined by one account, or an explicit channel list.
pub(super) enum LocalTarget {
    All,
    Accounts(Vec<String>),
    JoinedAccount(String),
    Channels(Vec<String>),
}

pub struct RunningServer {
    /// The TCP IRC listener, or `None` in Unix mode.
    pub address: Option<SocketAddr>,
    pub unix: Option<PathBuf>,
    pub artifact_address: Option<SocketAddr>,
    pub artifact_unix: Option<PathBuf>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<Result<()>>>,
}

impl RunningServer {
    /// Observe unexpected listener/actor termination as well as graceful shutdown.
    pub async fn wait(&mut self) -> Result<()> {
        if let Some(task) = self.task.as_mut() {
            let result = task.await;
            self.task = None;
            result??;
        }
        Ok(())
    }

    pub async fn shutdown(mut self) -> Result<()> {
        let _ = self.stop.send(true);
        self.wait().await
    }
}
impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// One IRC or artifact listener. Unix sockets are never paired with TCP.
enum Listener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener, OwnedSocket),
}

enum ListenerReservation {
    Tcp(TcpSocket),
    #[cfg(unix)]
    Unix(UnixReservation),
}

impl ListenerReservation {
    fn reserve(tcp: Option<SocketAddr>, unix: Option<&Path>) -> Result<Self> {
        match (tcp, unix) {
            (Some(address), None) => {
                let socket = if address.is_ipv4() {
                    TcpSocket::new_v4()?
                } else {
                    TcpSocket::new_v6()?
                };
                #[cfg(unix)]
                socket.set_reuseaddr(true)?;
                socket.bind(address)?;
                Ok(Self::Tcp(socket))
            }
            #[cfg(unix)]
            (None, Some(path)) => Ok(Self::Unix(reserve_unix(path)?)),
            _ => anyhow::bail!("listener requires one TCP address or Unix path"),
        }
    }

    fn listen(self) -> Result<Listener> {
        match self {
            Self::Tcp(socket) => Ok(Listener::Tcp(socket.listen(1024)?)),
            #[cfg(unix)]
            Self::Unix(reservation) => {
                let (listener, owned) = reservation.publish()?;
                Ok(Listener::Unix(listener, owned))
            }
        }
    }
}

impl Listener {
    fn tcp(&self) -> Option<SocketAddr> {
        match self {
            Self::Tcp(listener) => listener.local_addr().ok(),
            #[cfg(unix)]
            Self::Unix(..) => None,
        }
    }
    fn unix(&self) -> Option<PathBuf> {
        match self {
            Self::Tcp(_) => None,
            #[cfg(unix)]
            Self::Unix(_, owned) => Some(owned.path.clone()),
        }
    }
}

/// Unlinks its socket on drop only while the path still names the same inode,
/// so a replacement server's socket is never removed.
#[cfg(unix)]
pub(super) struct OwnedSocket {
    path: PathBuf,
    identity: (u64, u64),
    /// Held for the listener's lifetime; serializes servers sharing the path.
    _lock: std::fs::File,
}
#[cfg(unix)]
impl Drop for OwnedSocket {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        if std::fs::symlink_metadata(&self.path).is_ok_and(|m| (m.dev(), m.ino()) == self.identity)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(unix)]
struct UnixReservation {
    path: PathBuf,
    lock: std::fs::File,
    stale: Option<(u64, u64)>,
}

/// Hold the stable path lock without binding or publishing a listener.
#[cfg(unix)]
fn reserve_unix(path: &Path) -> Result<UnixReservation> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
    let name = path
        .file_name()
        .context("socket path has no file name")?
        .to_string_lossy();
    let lock_path = path.with_file_name(format!(".{name}.lock"));
    anyhow::ensure!(
        !std::fs::symlink_metadata(&lock_path).is_ok_and(|m| !m.file_type().is_file()),
        "{} must be a regular file",
        lock_path.display()
    );
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)?;
    lock.try_lock()
        .with_context(|| format!("another server owns {}", path.display()))?;
    let stale = match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(
                meta.file_type().is_socket(),
                "{} exists and is not a socket",
                path.display()
            );
            match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => anyhow::bail!("another server is listening on {}", path.display()),
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    Some((meta.dev(), meta.ino()))
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    Ok(UnixReservation {
        path: path.to_owned(),
        lock,
        stale,
    })
}

#[cfg(unix)]
impl UnixReservation {
    /// Remove only the preflighted stale socket and publish a private listener
    /// with a no-replace hard link.
    fn publish(self) -> Result<(tokio::net::UnixListener, OwnedSocket)> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
        let Self { path, lock, stale } = self;
        if let Some(identity) = stale
            && std::fs::symlink_metadata(&path)
                .is_ok_and(|m| m.file_type().is_socket() && (m.dev(), m.ino()) == identity)
        {
            std::fs::remove_file(&path)?;
        }
        let temporary = path.with_file_name(format!(".{}.tmp", uuid::Uuid::new_v4().simple()));
        let listener = std::os::unix::net::UnixListener::bind(&temporary)?;
        let published = (|| {
            std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
            let meta = std::fs::symlink_metadata(&temporary)?;
            std::fs::hard_link(&temporary, &path)?;
            Ok::<_, std::io::Error>((meta.dev(), meta.ino()))
        })();
        let _ = std::fs::remove_file(&temporary);
        let identity = published.with_context(|| format!("publish {}", path.display()))?;
        let owned = OwnedSocket {
            path,
            identity,
            _lock: lock,
        };
        listener.set_nonblocking(true)?;
        Ok((tokio::net::UnixListener::from_std(listener)?, owned))
    }
}

pub async fn start(config: Config) -> Result<RunningServer> {
    start_inner(
        config,
        None,
        #[cfg(test)]
        None,
        #[cfg(test)]
        None,
    )
    .await
}

/// Start from a configuration file. Only such a server can reload membership,
/// and its status reports the SHA-256 of the exact file bytes it applied.
pub async fn start_file(path: &Path) -> Result<RunningServer> {
    let (config, digest) = Config::load_with_digest(path)?;
    start_inner(
        config,
        Some((std::fs::canonicalize(path)?, digest)),
        #[cfg(test)]
        None,
        #[cfg(test)]
        None,
    )
    .await
}

async fn start_inner(
    mut config: Config,
    source: Option<(PathBuf, String)>,
    #[cfg(test)] checkpoint_observer: Option<crate::store::CheckpointObserver>,
    #[cfg(test)] upload_commit_fault: Option<crate::store::UploadCommitFault>,
) -> Result<RunningServer> {
    config.validate()?;
    let baseline = core::reloadable_baseline(&config)?;
    #[cfg(unix)]
    let control = config
        .control_unix
        .as_deref()
        .map(reserve_unix)
        .transpose()?;
    #[cfg(not(unix))]
    anyhow::ensure!(
        config.control_unix.is_none(),
        "control_unix requires a Unix host"
    );
    let tls = config.tls.as_ref().map(transport::acceptor).transpose()?;
    let listener = ListenerReservation::reserve(config.listen, config.listen_unix.as_deref())?;
    let http_listener = config
        .artifacts
        .as_ref()
        .map(|a| ListenerReservation::reserve(a.listen, a.listen_unix.as_deref()))
        .transpose()?;
    let store_config = config.clone();
    let store =
        tokio::task::spawn_blocking(move || crate::store::Store::open(&store_config)).await??;
    let listener = listener.listen()?;
    #[cfg(unix)]
    let control = control.map(UnixReservation::publish).transpose()?;
    let (address, unix) = (listener.tcp(), listener.unix());
    let http_listener = if let Some((reservation, a)) = http_listener.zip(config.artifacts.as_mut())
    {
        let listener = reservation.listen()?;
        if let (Some(requested), Some(bound)) = (a.listen, listener.tcp())
            && requested.port() == 0
        {
            a.public_url = format!("http://{bound}");
        }
        Some(listener)
    } else {
        None
    };
    let artifact_address = http_listener.as_ref().and_then(Listener::tcp);
    let artifact_unix = http_listener.as_ref().and_then(Listener::unix);
    #[cfg(test)]
    let store = {
        let mut store = store;
        store.checkpoint_observer = checkpoint_observer;
        store.upload_commit_fault = upload_commit_fault;
        store
    };
    let config = Arc::new(config);
    let (tx, rx) = mpsc::channel(256);
    let (stop, mut stopping) = watch::channel(false);
    let mut state = core::State::new(config.clone(), store)?;
    let source_path = source.as_ref().map(|(path, _)| path.clone());
    if let Some((_, digest)) = source {
        state.set_source(digest, baseline);
    }
    let shared = state.shared_config();
    #[cfg(unix)]
    let control_task = control.map(|(listener, owned)| {
        tokio::spawn(control::serve(
            listener,
            owned,
            source_path.clone(),
            tx.clone(),
            stopping.clone(),
        ))
    });
    #[cfg(not(unix))]
    let _ = source_path;
    let mut actor = tokio::task::spawn_blocking(move || run_actor(state, rx));
    let http_task = http_listener.map(|listener| {
        let (config, tx, stopping) = (shared.clone(), tx.clone(), stopping.clone());
        tokio::spawn(async move {
            match listener {
                Listener::Tcp(listener) => http::serve(listener, config, tx, stopping).await,
                #[cfg(unix)]
                Listener::Unix(listener, _owned) => {
                    http::serve(listener, config, tx, stopping).await
                }
            }
        })
    });
    let task = tokio::spawn(async move {
        let semaphore = Arc::new(Semaphore::new(config.limits.connections));
        let mut clients = JoinSet::new();
        let mut next_id = 0u64;
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        let mut actor_result = None;
        let result: Result<()> = async {
            loop {
                tokio::select! {
                    exited = &mut actor => { actor_result = Some(exited); break; },
                    _ = stopping.changed() => break,
                    _ = tick.tick() => { tx.send(Event::Tick).await?; },
                    Some(_) = clients.join_next(), if !clients.is_empty() => {},
                    accepted = accept(&listener) => {
                        let socket = accepted?;
                        let Ok(permit) = semaphore.clone().try_acquire_owned() else { continue; };
                        next_id += 1;
                        let id = next_id;
                        let tx = tx.clone();
                        let tls = tls.clone();
                        let limit = config.limits.outbound_queue;
                        let mut stopping = stopping.clone();
                        clients.spawn(async move {
                            let _permit = permit;
                            let connect = async {
                                let stream: Stream = match (socket, tls) {
                                    (Accepted::Tcp(socket), Some(tls)) => Box::new(tls.accept(socket).await?),
                                    (Accepted::Tcp(socket), None) => Box::new(socket),
                                    #[cfg(unix)]
                                    (Accepted::Unix(socket), _) => Box::new(socket),
                                };
                                Ok::<_,anyhow::Error>(stream)
                            };
                            let stream = tokio::select! {
                                _ = stopping.changed() => return,
                                result = tokio::time::timeout(Duration::from_secs(10), connect) => match result { Ok(Ok(s)) => s, _ => return },
                            };
                            let _ = session(id, stream, tx, limit, stopping, Duration::from_secs(10)).await;
                        });
                    }
                }
            }
            Ok(())
        }.await;
        clients.abort_all();
        while clients.join_next().await.is_some() {}
        // Unlink the IRC socket (if still ours) before reporting shutdown.
        drop(listener);
        let actor_result = match actor_result {
            Some(exited) => exited,
            None => {
                let _ = tx.send(Event::Shutdown).await;
                actor.await
            }
        };
        if let Some(task) = http_task {
            task.abort();
            let _ = task.await;
        }
        #[cfg(unix)]
        if let Some(task) = control_task {
            task.abort();
            let _ = task.await;
        }
        actor_result??;
        result
    });
    Ok(RunningServer {
        address,
        unix,
        artifact_address,
        artifact_unix,
        stop,
        task: Some(task),
    })
}

fn run_actor(mut state: core::State, mut rx: mpsc::Receiver<Event>) -> Result<()> {
    if let Some(error) = state.take_fatal_error() {
        return Err(error);
    }
    while let Some(event) = rx.blocking_recv() {
        if matches!(event, Event::Shutdown) {
            break;
        }
        state.handle(event);
        if let Some(error) = state.take_fatal_error() {
            return Err(error);
        }
    }
    state.shutdown();
    Ok(())
}

enum Accepted {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

async fn accept(listener: &Listener) -> std::io::Result<Accepted> {
    match listener {
        Listener::Tcp(listener) => {
            let (socket, _) = listener.accept().await?;
            socket.set_nodelay(true)?;
            Ok(Accepted::Tcp(socket))
        }
        #[cfg(unix)]
        Listener::Unix(listener, _) => Ok(Accepted::Unix(listener.accept().await?.0)),
    }
}

async fn session(
    id: u64,
    stream: Stream,
    tx: mpsc::Sender<Event>,
    limit: usize,
    mut stopping: watch::Receiver<bool>,
    write_timeout: Duration,
) -> Result<()> {
    let (out, mut output) = mpsc::channel::<String>(limit);
    let queued = Arc::new(AtomicUsize::new(0));
    let (kill, mut killed) = watch::channel(false);
    tx.send(Event::Connect {
        id,
        out,
        queued: queued.clone(),
        kill,
    })
    .await?;
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    // Keep reads in their own future: cancelling read_line after consuming partial
    // data would lose a fragmented message when output becomes ready.
    let input = async {
        while let Some(line) = read_line(&mut reader, MAX_LINE).await? {
            if line.trim_matches(['\r', '\n', ' ']).is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            let message = Message::parse(&line)?;
            anyhow::ensure!(message.prefix.is_none(), "client prefix forbidden");
            tx.send(Event::Message(id, message)).await?;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let mut write_timed_out = false;
    let output = async {
        // A frame group (for example one multiline batch) is written contiguously.
        while let Some(lines) = output.recv().await {
            if lines.is_empty() {
                // Graceful close: every group queued before it has been written.
                let _ = tokio::time::timeout(Duration::from_secs(1), writer.shutdown()).await;
                break;
            }
            match tokio::time::timeout(write_timeout, writer.write_all(lines.as_bytes())).await {
                Ok(result) => result?,
                Err(error) => {
                    write_timed_out = true;
                    return Err(error.into());
                }
            }
            queued.fetch_sub(lines.len(), Ordering::Relaxed);
        }
        Ok::<_, anyhow::Error>(())
    };
    // Only an explicit kill (true) closes immediately. When the actor drops a
    // gracefully closed client, its sender disappears and the output drains to
    // the close marker instead, so a queued ERROR is always delivered.
    let kill = async {
        while killed.changed().await.is_ok() {
            if *killed.borrow() {
                return;
            }
        }
        std::future::pending::<()>().await;
    };
    let result = tokio::select! { result = input => result, result = output => result, _ = kill => Ok(()), _ = stopping.changed() => Ok(()) };
    let _ = tx
        .send(Event::Disconnect {
            id,
            write_timed_out,
        })
        .await;
    result
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn graceful_close_delivers_queued_error_after_the_kill_sender_drops() {
        let (tx, mut rx) = mpsc::channel(8);
        let (mut peer, server) = tokio::io::duplex(4096);
        let (_stop, stopping) = watch::channel(false);
        let task = tokio::spawn(session(
            1,
            Box::new(server),
            tx,
            8,
            stopping,
            Duration::from_secs(10),
        ));
        let Some(Event::Connect { out, kill, .. }) = rx.recv().await else {
            panic!("no connect event");
        };
        out.try_send("ERROR :Membership revoked\r\n".into())
            .unwrap();
        out.try_send(String::new()).unwrap();
        // The actor removed the client: its kill sender disappears first.
        drop(kill);
        let mut received = String::new();
        tokio::time::timeout(Duration::from_secs(2), peer.read_to_string(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, "ERROR :Membership revoked\r\n");
        task.await.unwrap().unwrap();
        // An explicit kill still closes at once, without draining.
        let (tx, mut rx) = mpsc::channel(8);
        let (_peer, server) = tokio::io::duplex(4096);
        let (_stop, stopping) = watch::channel(false);
        let task = tokio::spawn(session(
            2,
            Box::new(server),
            tx,
            8,
            stopping,
            Duration::from_secs(10),
        ));
        let Some(Event::Connect { kill, .. }) = rx.recv().await else {
            panic!("no connect event");
        };
        kill.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn stalled_socket_reports_a_write_timeout_to_the_actor() {
        let (tx, mut rx) = mpsc::channel(8);
        let (_peer, server) = tokio::io::duplex(16);
        let (_stop, stopping) = watch::channel(false);
        let task = tokio::spawn(session(
            9,
            Box::new(server),
            tx,
            8,
            stopping,
            Duration::ZERO,
        ));
        let Some(Event::Connect {
            out, kill: _kill, ..
        }) = rx.recv().await
        else {
            panic!("no connect event");
        };
        out.try_send("x".repeat(64)).unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap();
        assert!(matches!(
            event,
            Some(Event::Disconnect {
                id: 9,
                write_timed_out: true
            })
        ));
        assert!(task.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn socket_ownership_is_serialized_by_a_stable_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("irc.sock");
        let _guard = crate::TEST_PROCESS_SPAWN.lock().await;
        let first = reserve_unix(&path).unwrap().publish().unwrap();
        // A second starter cannot even inspect or replace the path meanwhile.
        let error = reserve_unix(&path).err().expect("second owner refused");
        assert!(
            error.to_string().contains("another server owns"),
            "{error:#}"
        );
        drop(first);
        assert!(!path.exists(), "owned socket removed");
        let again = reserve_unix(&path).unwrap().publish().unwrap();
        drop(again);
    }
}
