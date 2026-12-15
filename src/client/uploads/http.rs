use super::{ClientConfig, MAX_ARTIFACT_REPLY, REFUSAL_BYTES, Reservation};
use crate::{
    transport::{self, Stream},
    upload::{INCARNATION_HEADER, STORE_HEADER},
};
use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Method, Request, StatusCode, header};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use std::{
    io::{self, IoSlice},
    pin::Pin,
    task::{Context as TaskContext, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
    time::{Instant, sleep_until, timeout},
};

pub(super) const FAIL_SAFE: Duration = Duration::from_secs(120);

#[derive(Debug)]
pub(super) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub(super) enum ExchangeError {
    Break,
    Invalid(Option<u16>),
}

fn body_limit(status: StatusCode) -> usize {
    if status.is_success() {
        MAX_ARTIFACT_REPLY
    } else {
        REFUSAL_BYTES
    }
}

fn append_reply(
    status: StatusCode,
    bytes: &mut Vec<u8>,
    chunk: &[u8],
) -> std::result::Result<(), ExchangeError> {
    let remaining = body_limit(status).saturating_sub(bytes.len());
    if status.is_success() && chunk.len() > remaining {
        return Err(ExchangeError::Invalid(Some(status.as_u16())));
    }
    bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    Ok(())
}

pub(super) async fn post(
    config: &ClientConfig,
    url: Url,
    token: &str,
    key: Option<&Reservation>,
    body: Vec<u8>,
) -> std::result::Result<Reply, ExchangeError> {
    bounded_post(async {
        let client = post_client(config).map_err(|_| ExchangeError::Invalid(None))?;
        let mut request = client.post(url).basic_auth(&config.account, Some(token));
        if let Some(key) = key {
            request = request
                .header(STORE_HEADER, &key.store)
                .header(INCARNATION_HEADER, &key.incarnation);
        }
        let mut response = request
            .header(header::CONTENT_LENGTH, body.len().to_string())
            .body(body)
            .send()
            .await
            .map_err(|error| {
                if error.is_builder() || malformed(&error) {
                    ExchangeError::Invalid(None)
                } else {
                    ExchangeError::Break
                }
            })?;
        let status = response.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            if malformed(&error) {
                ExchangeError::Invalid(Some(status.as_u16()))
            } else {
                ExchangeError::Break
            }
        })? {
            append_reply(status, &mut bytes, &chunk)?;
        }
        Ok(Reply {
            status,
            headers: response.headers().clone(),
            body: bytes,
        })
    })
    .await
}

async fn bounded_post(
    exchange: impl Future<Output = std::result::Result<Reply, ExchangeError>>,
) -> std::result::Result<Reply, ExchangeError> {
    timeout(FAIL_SAFE, exchange)
        .await
        .unwrap_or(Err(ExchangeError::Break))
}

fn post_client(config: &ClientConfig) -> Result<reqwest::Client> {
    let builder = reqwest::Client::builder()
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    #[cfg(target_os = "linux")]
    let builder = builder.tcp_user_timeout(None);
    #[cfg(unix)]
    if let Some(path) = &config.artifact_unix {
        return Ok(builder.unix_socket(path.as_path()).build()?);
    }
    let mut builder = builder;
    if let Some(proxy) = &config.proxy {
        builder = builder.proxy(reqwest::Proxy::all(transport::proxy_url(proxy)?)?);
    }
    if let Some(path) = &config.ca_certificate {
        builder =
            builder.add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(path)?)?);
    }
    Ok(builder.build()?)
}

pub(super) async fn put(
    config: &ClientConfig,
    url: Url,
    token: &str,
    key: &Reservation,
    body: Vec<u8>,
) -> std::result::Result<Reply, ExchangeError> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let (stream, forward) = put_stream(config, &url)
        .await
        .map_err(|_| ExchangeError::Break)?;
    let len = body.len();
    let (flushed, flush) = oneshot::channel();
    let io = PutWriter {
        stream,
        header_tail: 0,
        body_left: len,
        in_body: false,
        flushed: Some(flushed),
    };
    let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
        .handshake(TokioIo::new(io))
        .await
        .map_err(exchange_error)?;
    let driver = tokio::spawn(connection);
    let _driver = AbortDriver(driver.abort_handle());
    let target = if forward { url.as_str() } else { url.path() };
    let host = url.host_str().ok_or(ExchangeError::Invalid(None))?;
    let authority = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let request = Request::builder()
        .method(Method::PUT)
        .uri(target)
        .header(header::HOST, authority)
        .header(
            header::AUTHORIZATION,
            format!(
                "Basic {}",
                STANDARD.encode(format!("{}:{token}", config.account))
            ),
        )
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::CONNECTION, "close")
        .header(STORE_HEADER, &key.store)
        .header(INCARNATION_HEADER, &key.incarnation)
        .body(Full::new(Bytes::from(body)))
        .map_err(|_| ExchangeError::Invalid(None))?;
    let receive = async {
        let response = sender.send_request(request).await.map_err(exchange_error)?;
        let status = response.status();
        let (parts, mut body) = response.into_parts();
        let mut bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|error| {
                if malformed(&error) {
                    ExchangeError::Invalid(Some(status.as_u16()))
                } else {
                    ExchangeError::Break
                }
            })?;
            if let Ok(chunk) = frame.into_data() {
                append_reply(status, &mut bytes, &chunk)?;
            }
        }
        Ok(Reply {
            status,
            headers: parts.headers,
            body: bytes,
        })
    };
    await_reply(receive, flush).await
}

async fn await_reply(
    receive: impl Future<Output = std::result::Result<Reply, ExchangeError>>,
    flush: oneshot::Receiver<Instant>,
) -> std::result::Result<Reply, ExchangeError> {
    tokio::pin!(receive);
    let sent = tokio::select! {
        biased;
        reply = &mut receive => return reply,
        sent = flush => sent,
    };
    // Without a flush the transport may still return an early, complete
    // refusal. Let the reply classify a closed connection.
    let Ok(sent) = sent else { return receive.await };
    tokio::select! {
        biased;
        reply = &mut receive => reply,
        _ = sleep_until(sent + FAIL_SAFE) => Err(ExchangeError::Break),
    }
}

fn exchange_error(error: hyper::Error) -> ExchangeError {
    if malformed(&error) {
        ExchangeError::Invalid(None)
    } else {
        ExchangeError::Break
    }
}

fn malformed(mut cause: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if cause
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_parse)
            || cause.downcast_ref::<io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput
                )
            })
        {
            return true;
        }
        let Some(source) = cause.source() else {
            return false;
        };
        cause = source;
    }
}

struct AbortDriver(tokio::task::AbortHandle);

impl Drop for AbortDriver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn put_stream(config: &ClientConfig, url: &Url) -> Result<(Stream, bool)> {
    #[cfg(unix)]
    if let Some(path) = &config.artifact_unix {
        return Ok((
            Box::new(tokio::net::UnixStream::connect(path).await?),
            false,
        ));
    }
    let tls = url.scheme() == "https";
    if !tls && let Some(proxy) = &config.proxy {
        let proxy = transport::proxy_url(proxy)?;
        let host = proxy
            .host_str()
            .context("missing proxy host")?
            .trim_matches(['[', ']']);
        let port = proxy
            .port_or_known_default()
            .context("missing proxy port")?;
        let tcp = tokio::net::TcpStream::connect((host, port)).await?;
        tcp.set_nodelay(true)?;
        return Ok((Box::new(tcp), true));
    }
    let host = url
        .host_str()
        .context("missing artifact host")?
        .trim_matches(['[', ']']);
    let port = url
        .port_or_known_default()
        .context("missing artifact port")?;
    let stream = transport::connect_inner(
        host,
        port,
        tls,
        config.ca_certificate.as_deref(),
        config.proxy.as_deref(),
    )
    .await?;
    Ok((stream, false))
}

/// Counts only HTTP bytes accepted by the transport, above TLS. A successful
/// flush after the exact request, including an empty body, starts the clock.
struct PutWriter {
    stream: Stream,
    header_tail: u32,
    body_left: usize,
    in_body: bool,
    flushed: Option<oneshot::Sender<Instant>>,
}

impl PutWriter {
    fn written(&mut self, buf: &[u8]) {
        if self.flushed.is_none() {
            return;
        }
        let mut body = buf;
        if !self.in_body {
            for (index, byte) in buf.iter().enumerate() {
                self.header_tail = (self.header_tail << 8) | u32::from(*byte);
                if self.header_tail == u32::from_be_bytes(*b"\r\n\r\n") {
                    self.in_body = true;
                    body = &buf[index + 1..];
                    break;
                }
            }
        }
        if self.in_body {
            self.body_left -= body.len();
        }
    }
}

impl AsyncRead for PutWriter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for PutWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if let Poll::Ready(Ok(count)) = result {
            self.written(&buf[..count]);
        }
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(count)) = result {
            let mut remaining = count;
            for buf in bufs {
                let part = buf.len().min(remaining);
                self.written(&buf[..part]);
                remaining -= part;
                if remaining == 0 {
                    break;
                }
            }
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if matches!(result, Poll::Ready(Ok(())))
            && self.in_body
            && self.body_left == 0
            && let Some(flushed) = self.flushed.take()
        {
            let _ = flushed.send(Instant::now());
        }
        result
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::sleep,
    };

    fn reply(status: StatusCode) -> std::result::Result<Reply, ExchangeError> {
        Ok(Reply {
            status,
            headers: HeaderMap::new(),
            body: Vec::new(),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn begin_and_resolve_each_bound_the_entire_exchange() {
        for phase in ["begin", "resolve"] {
            let start = Instant::now();
            let accepted = bounded_post(async {
                sleep(Duration::from_secs(119)).await;
                reply(StatusCode::OK)
            })
            .await
            .unwrap();
            assert_eq!(accepted.status, StatusCode::OK, "{phase}");
            assert_eq!(start.elapsed(), Duration::from_secs(119));

            let start = Instant::now();
            let stalled = bounded_post(async {
                sleep(Duration::from_secs(119)).await; // response headers arrive
                sleep(Duration::from_secs(2)).await; // body does not complete
                reply(StatusCode::OK)
            })
            .await;
            assert!(matches!(stalled, Err(ExchangeError::Break)), "{phase}");
            assert_eq!(start.elapsed(), FAIL_SAFE);

            let explicitly_cancelled =
                timeout(Duration::from_secs(3), bounded_post(std::future::pending())).await;
            assert!(explicitly_cancelled.is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn put_reply_clock_waits_for_flush_and_does_not_follow_partial_progress() {
        for (elapsed, after_flush, should_expire) in [(300, 119, false), (300, 121, true)] {
            let start = Instant::now();
            let (send, receive) = oneshot::channel();
            let driver = tokio::spawn(async move {
                sleep(Duration::from_secs(elapsed)).await;
                send.send(Instant::now()).unwrap();
            });
            let result = await_reply(
                async {
                    sleep(Duration::from_secs(elapsed + after_flush)).await;
                    reply(StatusCode::CREATED)
                },
                receive,
            )
            .await;
            driver.await.unwrap();
            assert_eq!(matches!(result, Err(ExchangeError::Break)), should_expire);
            assert_eq!(
                start.elapsed(),
                Duration::from_secs(elapsed + after_flush.min(120))
            );
        }

        let (_writer, flush) = oneshot::channel();
        let early = await_reply(async { reply(StatusCode::REQUEST_TIMEOUT) }, flush)
            .await
            .unwrap();
        assert_eq!(early.status, StatusCode::REQUEST_TIMEOUT);
    }

    #[tokio::test]
    async fn transport_counts_partial_header_body_and_empty_body_flushes() {
        for body in [b"".as_slice(), b"payload".as_slice()] {
            let (writer, mut reader) = tokio::io::duplex(3);
            let (send, mut receive) = oneshot::channel();
            let mut writer = PutWriter {
                stream: Box::new(writer),
                header_tail: 0,
                body_left: body.len(),
                in_body: false,
                flushed: Some(send),
            };
            let header = format!("PUT / HTTP/1.1\r\nContent-Length: {}\r\n\r\n", body.len());
            let expected = header.len() + body.len();
            let read = tokio::spawn(async move {
                let mut bytes = vec![0; expected];
                reader.read_exact(&mut bytes).await.unwrap();
                bytes
            });
            writer
                .write_all(&header.as_bytes()[..header.len() - 1])
                .await
                .unwrap();
            writer.flush().await.unwrap();
            assert!(matches!(
                receive.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            writer.write_all(b"\n").await.unwrap();
            if !body.is_empty() {
                writer.flush().await.unwrap();
                assert!(matches!(
                    receive.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                writer.write_all(body).await.unwrap();
            }
            assert!(matches!(
                receive.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            writer.flush().await.unwrap();
            receive.await.unwrap();
            let mut expected = header.into_bytes();
            expected.extend_from_slice(body);
            assert_eq!(read.await.unwrap(), expected);
        }
    }
}
