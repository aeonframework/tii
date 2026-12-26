use crate::stream::IntoConnectionStream;
use crate::tii_error::{RequestHeadParsingError, TiiError, TiiResult};
use crate::util::{random_bytes, websocket_accept_key};
use crate::websocket::ws_stream::{new_pair, Role, WebsocketReceiver, WebsocketSender};
use base64::prelude::BASE64_STANDARD;
use base64::Engine;
use std::io::ErrorKind;

const MAX_RESPONSE_HEAD_SIZE: usize = 16 * 1024;

/// Opens a WebSocket as the client side of an already connected stream.
/// `host` is the value of the Host header and `path` may contain a query.
pub fn new_web_socket_client(
  stream: impl IntoConnectionStream,
  host: impl AsRef<str>,
  path: impl AsRef<str>,
) -> TiiResult<(WebsocketSender, WebsocketReceiver)> {
  let (host, path) = (host.as_ref(), path.as_ref());
  if host.is_empty()
    || !path.starts_with('/')
    || path.contains('#')
    || !host.bytes().chain(path.bytes()).all(|byte| byte.is_ascii_graphic())
  {
    return Err(TiiError::new_io(ErrorKind::InvalidInput, "Invalid host or path for a WebSocket"));
  }

  let stream = stream.into_connection_stream();
  let key = BASE64_STANDARD.encode(random_bytes::<16>()?);
  let request = format!(
    "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
    Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
  );
  stream.write_all(request.as_bytes())?;
  stream.flush()?;

  let mut head = Vec::new();
  while !head.ends_with(b"\r\n\r\n") {
    let limit = MAX_RESPONSE_HEAD_SIZE - head.len();
    if limit == 0 {
      return Err(RequestHeadParsingError::WebSocketUpgradeResponseTooLong.into());
    }
    if stream.read_until(b'\n', limit, &mut head)? == 0 {
      return Err(TiiError::from_io_kind(ErrorKind::UnexpectedEof));
    }
  }

  let head = String::from_utf8_lossy(&head);
  let mut lines = head.trim_end().split("\r\n");
  let invalid = |part: &str| {
    TiiError::from(RequestHeadParsingError::InvalidWebSocketUpgradeResponse(part.to_string()))
  };

  let status_line = lines.next().unwrap_or_default();
  let status = status_line
    .strip_prefix("HTTP/1.1 ")
    .and_then(|rest| rest.split(' ').next()?.parse().ok())
    .ok_or_else(|| invalid(status_line))?;
  if status != 101 {
    return Err(RequestHeadParsingError::WebSocketUpgradeRejected(status).into());
  }

  let mut headers = Vec::new();
  for line in lines {
    let (name, value) = line.split_once(':').ok_or_else(|| invalid(line))?;
    headers.push((name.trim(), value.trim()));
  }
  let values = |name: &str| -> Vec<&str> {
    headers.iter().filter(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, value)| *value).collect()
  };

  let upgrade = values("Upgrade");
  let connection = values("Connection").join(",");
  let checks = [
    ("Upgrade", matches!(upgrade[..], [value] if value.eq_ignore_ascii_case("websocket"))),
    ("Connection", connection.split(',').any(|v| v.trim().eq_ignore_ascii_case("upgrade"))),
    ("Sec-WebSocket-Accept", values("Sec-WebSocket-Accept") == [websocket_accept_key(&key)]),
    ("Sec-WebSocket-Extensions", values("Sec-WebSocket-Extensions").is_empty()),
    ("Sec-WebSocket-Protocol", values("Sec-WebSocket-Protocol").is_empty()),
  ];
  if let Some((name, _)) = checks.iter().find(|(_, valid)| !valid) {
    return Err(invalid(name));
  }

  Ok(new_pair(stream, Role::Client))
}
