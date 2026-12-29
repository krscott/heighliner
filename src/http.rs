//! A minimal HTTP/1.1 client for one request over an open connection.

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::header::HOST;
use hyper::upgrade::OnUpgrade;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};

/// The largest response body accepted.
pub(crate) const MAX_BODY: usize = 64 * 1024 * 1024;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Sends `request` over `stream`, with `host` as the Host header, and
/// returns the status and body.
pub(crate) async fn send<S>(
    stream: S,
    host: &str,
    request: Request<Full<Bytes>>,
) -> Result<(StatusCode, Bytes), BoxError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let response = exchange(stream, host, request).await?;
    Ok((response.status(), response.into_body()))
}

/// Like [`send`], but returns the response with its headers.
pub(crate) async fn exchange<S>(
    stream: S,
    host: &str,
    mut request: Request<Full<Bytes>>,
) -> Result<Response<Bytes>, BoxError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    request.headers_mut().insert(HOST, host.parse()?);
    let response = sender.send_request(request).await?;
    let (head, body) = response.into_parts();
    let body = Limited::new(body, MAX_BODY).collect().await?.to_bytes();
    Ok(Response::from_parts(head, body))
}

/// Relays between two connections once both have changed protocols, as to
/// WebSockets, until either closes or `ended`.
pub(crate) async fn tunnel(a: OnUpgrade, b: OnUpgrade, ended: impl Future<Output = ()>) {
    let (Ok(a), Ok(b)) = tokio::join!(a, b) else {
        return;
    };
    let (mut a, mut b) = (TokioIo::new(a), TokioIo::new(b));
    tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut a, &mut b) => {}
        () = ended => {}
    }
}

/// Percent-encodes everything but unreserved characters, as a query value
/// or path segment.
pub(crate) fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// Decodes a percent-encoded path segment. None if it isn't valid UTF-8 or
/// has a malformed escape.
pub(crate) fn percent_decode(value: &str) -> Option<String> {
    let mut bytes = value.bytes();
    let mut decoded = Vec::with_capacity(value.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut digit = || char::from(bytes.next()?).to_digit(16);
            decoded.push((digit()? * 16 + digit()?) as u8);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).ok()
}

/// Sends a GET for `path`.
pub(crate) async fn get<S>(
    stream: S,
    host: &str,
    path: &str,
) -> Result<(StatusCode, Bytes), BoxError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    send(stream, host, Request::get(path).body(Full::default())?).await
}
