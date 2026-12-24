use std::{fmt, io, num::NonZeroUsize, str};

use serde::de::{Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

/// Maximum inbound LSP header size, including the final blank line.
pub(crate) const JSON_RPC_HEADER_LIMIT_BYTES: usize = 8 * 1024;
/// How much of a message over the body limit is kept to tell what it is.
const OVERSIZED_HEAD_BYTES: u64 = 4 * 1024;
/// Default maximum JSON-RPC body size in bytes.
#[cfg(test)]
const DEFAULT_JSON_RPC_BODY_LIMIT_BYTES: usize = 64 * 1024 * 1024;

/// Reads bounded Language Server Protocol JSON-RPC frames from one byte stream.
pub(crate) struct JsonRpcFrameReader<R> {
    input: BufReader<R>,
    max_body_bytes: NonZeroUsize,
    /// What is left of a body that was refused for its size.
    refused_bytes: usize,
}

/// One decoded JSON-RPC message with its exact wire bytes.
pub(crate) struct JsonRpcFrame {
    pub(crate) message: Value,
    pub(crate) header: Vec<u8>,
    pub(crate) body: Vec<u8>,
}

/// What a message over the body limit is, as far as its first bytes tell.
#[derive(Debug, PartialEq)]
pub(crate) enum OversizedMessage {
    Response {
        id: Value,
    },
    Request {
        id: Value,
        method: String,
    },
    /// Or a request whose `id` comes after its parameters: only the method can settle it.
    Notification {
        method: String,
    },
    Unknown,
}

impl OversizedMessage {
    fn from_head(head: &[u8]) -> Self {
        let mut members = HeadMembers::default();
        // Fails where the head ends, which leaves the members that came before.
        let _ = serde_json::Deserializer::from_slice(head).deserialize_map(&mut members);
        match (members.method, members.id) {
            (Some(Value::String(method)), Some(id)) => Self::Request { id, method },
            (Some(Value::String(method)), None) if members.params => Self::Notification { method },
            (None, Some(id)) if members.outcome => Self::Response { id },
            _ => Self::Unknown,
        }
    }
}

#[derive(Default)]
struct HeadMembers {
    id: Option<Value>,
    method: Option<Value>,
    params: bool,
    outcome: bool,
}

impl<'de> Visitor<'de> for &mut HeadMembers {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON-RPC message")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut members: A) -> Result<(), A::Error> {
        let mut next = members.next_key::<String>()?;
        while let Some(name) = next {
            match name.as_str() {
                "id" | "method" => {
                    let value = members.next_value()?;
                    // Before the value is kept: a number that the head cuts short looks complete.
                    next = members.next_key()?;
                    if name == "id" {
                        self.id = Some(value);
                    } else {
                        self.method = Some(value);
                    }
                    continue;
                }
                "params" => self.params = true,
                "result" | "error" => self.outcome = true,
                _ => {}
            }
            members.next_value::<IgnoredAny>()?;
            next = members.next_key()?;
        }
        Ok(())
    }
}

impl<R: AsyncRead + Unpin> JsonRpcFrameReader<R> {
    /// Creates a frame reader with the default 64 MiB body limit.
    #[cfg(test)]
    pub(crate) fn new(input: R) -> Self {
        Self::with_body_limit(
            input,
            NonZeroUsize::new(DEFAULT_JSON_RPC_BODY_LIMIT_BYTES).unwrap(),
        )
    }

    /// Creates a frame reader with a validated positive body-byte limit.
    pub(crate) fn with_body_limit(input: R, max_body_bytes: NonZeroUsize) -> Self {
        Self {
            input: BufReader::new(input),
            max_body_bytes,
            refused_bytes: 0,
        }
    }

    /// Returns `None` only when the stream ends between complete frames.
    #[cfg(test)]
    pub(crate) async fn read_json_rpc_frame(
        &mut self,
    ) -> Result<Option<Value>, JsonRpcTransportError> {
        Ok(self
            .read_json_rpc_frame_with_bytes()
            .await?
            .map(|frame| frame.message))
    }

    /// Reads one message while retaining the exact header and body for explicit tracing. After
    /// `InboundBodyTooLarge`, and no other error, the reader goes on with the next message.
    pub(crate) async fn read_json_rpc_frame_with_bytes(
        &mut self,
    ) -> Result<Option<JsonRpcFrame>, JsonRpcTransportError> {
        self.skip_refused_body().await?;
        let Some(header) = self.read_bounded_header().await? else {
            return Ok(None);
        };
        let content_length = parse_content_length(&header)?;
        if content_length > self.max_body_bytes.get() {
            let mut head = Vec::new();
            (&mut self.input)
                .take(OVERSIZED_HEAD_BYTES.min(content_length as u64))
                .read_to_end(&mut head)
                .await
                .map_err(JsonRpcTransportError::ReadBody)?;
            self.refused_bytes = content_length - head.len();
            return Err(JsonRpcTransportError::InboundBodyTooLarge {
                declared_size: content_length,
                limit: self.max_body_bytes.get(),
                message: OversizedMessage::from_head(&head),
            });
        }

        let mut body = vec![0; content_length];
        self.input
            .read_exact(&mut body)
            .await
            .map_err(JsonRpcTransportError::ReadBody)?;
        let body_text = str::from_utf8(&body).map_err(JsonRpcTransportError::NonUtf8Body)?;
        let message: Value =
            serde_json::from_str(body_text).map_err(JsonRpcTransportError::InvalidJsonBody)?;

        match message {
            Value::Object(_) => Ok(Some(JsonRpcFrame {
                message,
                header,
                body,
            })),
            Value::Array(_) => Err(JsonRpcTransportError::BatchUnsupported),
            _ => Err(JsonRpcTransportError::MessageNotObject),
        }
    }

    async fn skip_refused_body(&mut self) -> Result<(), JsonRpcTransportError> {
        while self.refused_bytes > 0 {
            let available = self
                .input
                .fill_buf()
                .await
                .map_err(JsonRpcTransportError::ReadBody)?
                .len();
            if available == 0 {
                return Err(JsonRpcTransportError::ReadBody(
                    io::ErrorKind::UnexpectedEof.into(),
                ));
            }
            let skipped = available.min(self.refused_bytes);
            self.input.consume(skipped);
            self.refused_bytes -= skipped;
        }
        Ok(())
    }

    async fn read_bounded_header(&mut self) -> Result<Option<Vec<u8>>, JsonRpcTransportError> {
        let mut header = Vec::with_capacity(128);

        loop {
            let (consumed, complete) = {
                let available = self
                    .input
                    .fill_buf()
                    .await
                    .map_err(JsonRpcTransportError::ReadHeader)?;
                if available.is_empty() {
                    if header.is_empty() {
                        return Ok(None);
                    }
                    return Err(JsonRpcTransportError::TruncatedHeader);
                }

                let remaining = JSON_RPC_HEADER_LIMIT_BYTES - header.len();
                let mut consumed = 0;
                let mut complete = false;
                for &byte in available.iter().take(remaining) {
                    header.push(byte);
                    consumed += 1;
                    if header.ends_with(b"\r\n\r\n") {
                        complete = true;
                        break;
                    }
                }
                (consumed, complete)
            };

            self.input.consume(consumed);
            if complete {
                return Ok(Some(header));
            }
            if header.len() == JSON_RPC_HEADER_LIMIT_BYTES {
                return Err(JsonRpcTransportError::HeaderTooLarge {
                    limit: JSON_RPC_HEADER_LIMIT_BYTES,
                });
            }
        }
    }
}

/// Writes complete bounded JSON-RPC frames without partial oversize output.
pub(crate) struct JsonRpcFrameWriter<W> {
    output: W,
    max_body_bytes: NonZeroUsize,
    reusable: bool,
}

impl<W: AsyncWrite + Unpin> JsonRpcFrameWriter<W> {
    /// Creates a frame writer with the default 64 MiB body limit.
    #[cfg(test)]
    pub(crate) fn new(output: W) -> Self {
        Self::with_body_limit(
            output,
            NonZeroUsize::new(DEFAULT_JSON_RPC_BODY_LIMIT_BYTES).unwrap(),
        )
    }

    /// Creates a frame writer with a validated positive body-byte limit.
    pub(crate) fn with_body_limit(output: W, max_body_bytes: NonZeroUsize) -> Self {
        Self {
            output,
            max_body_bytes,
            reusable: true,
        }
    }

    /// Serializes, bounds, writes, and flushes one JSON-RPC object.
    #[cfg(test)]
    pub(crate) async fn write_json_rpc_frame(
        &mut self,
        message: &Value,
    ) -> Result<(), JsonRpcTransportError> {
        self.write_json_rpc_frame_with_bytes(
            message,
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        )
        .await
        .map(|_| ())
    }

    pub(crate) fn is_reusable(&self) -> bool {
        self.reusable
    }

    /// Writes one message and returns its exact header and body for explicit tracing.
    pub(crate) async fn write_json_rpc_frame_with_bytes(
        &mut self,
        message: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<(Vec<u8>, Vec<u8>), JsonRpcTransportError> {
        if !self.reusable {
            return Err(JsonRpcTransportError::WriteFrame(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "A previous JSON-RPC frame write did not complete",
            )));
        }
        if !message.is_object() {
            return Err(JsonRpcTransportError::MessageNotObject);
        }

        let body = serde_json::to_vec(message).map_err(JsonRpcTransportError::SerializeBody)?;
        if body.len() > self.max_body_bytes.get() {
            return Err(JsonRpcTransportError::OutboundBodyTooLarge {
                size: body.len(),
                limit: self.max_body_bytes.get(),
            });
        }

        let header = format!("Content-Length: {}\r\n\r\n", body.len()).into_bytes();
        // Cancellation drops this future without clearing the bit: never append to a partial frame.
        self.reusable = false;
        let timeout_error =
            || io::Error::new(io::ErrorKind::TimedOut, "JSON-RPC frame write timed out");
        tokio::time::timeout_at(deadline, async {
            // Ready I/O must not bypass a budget already spent serializing/synchronizing.
            if tokio::time::Instant::now() >= deadline {
                return Err(timeout_error());
            }
            self.output.write_all(&header).await?;
            self.output.write_all(&body).await?;
            self.output.flush().await?;
            if tokio::time::Instant::now() >= deadline {
                return Err(timeout_error());
            }
            Ok(())
        })
        .await
        .map_err(|_| JsonRpcTransportError::WriteFrame(timeout_error()))?
        .map_err(JsonRpcTransportError::WriteFrame)?;
        self.reusable = true;
        Ok((header, body))
    }
}

/// Reports framing, encoding, size, and stream failures at the JSON-RPC boundary.
#[derive(Debug, Error)]
pub(crate) enum JsonRpcTransportError {
    #[error("JSON-RPC header read failed")]
    ReadHeader(#[source] io::Error),
    #[error("JSON-RPC header ended before its blank line")]
    TruncatedHeader,
    #[error("JSON-RPC header exceeded the {limit}-byte limit")]
    HeaderTooLarge { limit: usize },
    #[error("JSON-RPC header contains non-ASCII bytes")]
    NonAsciiHeader,
    #[error("JSON-RPC header line is malformed")]
    MalformedHeaderLine,
    #[error("JSON-RPC Content-Length header is missing")]
    MissingContentLength,
    #[error("JSON-RPC Content-Length header is duplicated")]
    DuplicateContentLength,
    #[error("JSON-RPC Content-Length value is invalid")]
    InvalidContentLength,
    #[error("JSON-RPC Content-Type value is unsupported")]
    UnsupportedContentType,
    #[error("JSON-RPC Content-Type header is duplicated")]
    DuplicateContentType,
    #[error("JSON-RPC inbound body declared {declared_size} bytes, over the {limit}-byte limit")]
    InboundBodyTooLarge {
        declared_size: usize,
        limit: usize,
        message: OversizedMessage,
    },
    #[error("JSON-RPC body read failed")]
    ReadBody(#[source] io::Error),
    #[error("JSON-RPC body is not UTF-8")]
    NonUtf8Body(#[source] str::Utf8Error),
    #[error("JSON-RPC body is not valid JSON")]
    InvalidJsonBody(#[source] serde_json::Error),
    #[error("JSON-RPC batches are unsupported")]
    BatchUnsupported,
    #[error("JSON-RPC message must be an object")]
    MessageNotObject,
    #[error("JSON-RPC body serialization failed")]
    SerializeBody(#[source] serde_json::Error),
    #[error("JSON-RPC outbound body is {size} bytes, over the {limit}-byte limit")]
    OutboundBodyTooLarge { size: usize, limit: usize },
    #[error("JSON-RPC frame write failed")]
    WriteFrame(#[source] io::Error),
}

fn parse_content_length(header: &[u8]) -> Result<usize, JsonRpcTransportError> {
    if !header.is_ascii() {
        return Err(JsonRpcTransportError::NonAsciiHeader);
    }

    let header = str::from_utf8(&header[..header.len() - 4]).unwrap();
    let mut content_length = None;
    let mut content_type_seen = false;

    for line in header.split("\r\n") {
        let (name, value) = line
            .split_once(':')
            .ok_or(JsonRpcTransportError::MalformedHeaderLine)?;
        let name = name.trim();
        let value = value.trim();
        if name.is_empty() {
            return Err(JsonRpcTransportError::MalformedHeaderLine);
        }

        if name.eq_ignore_ascii_case("Content-Length") {
            if content_length.is_some() {
                return Err(JsonRpcTransportError::DuplicateContentLength);
            }
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(JsonRpcTransportError::InvalidContentLength);
            }
            content_length = Some(
                value
                    .parse()
                    .map_err(|_| JsonRpcTransportError::InvalidContentLength)?,
            );
        } else if name.eq_ignore_ascii_case("Content-Type") {
            if content_type_seen {
                return Err(JsonRpcTransportError::DuplicateContentType);
            }
            content_type_seen = true;
            validate_content_type(value)?;
        }
    }

    content_length.ok_or(JsonRpcTransportError::MissingContentLength)
}

fn validate_content_type(content_type: &str) -> Result<(), JsonRpcTransportError> {
    let mut parts = content_type.split(';');
    if !parts.next().is_some_and(|media_type| {
        media_type
            .trim()
            .eq_ignore_ascii_case("application/vscode-jsonrpc")
    }) {
        return Err(JsonRpcTransportError::UnsupportedContentType);
    }

    let mut charset_seen = false;
    for parameter in parts {
        let (name, value) = parameter
            .split_once('=')
            .ok_or(JsonRpcTransportError::UnsupportedContentType)?;
        if name.trim().eq_ignore_ascii_case("charset") {
            if charset_seen {
                return Err(JsonRpcTransportError::UnsupportedContentType);
            }
            charset_seen = true;
            let value = value.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .unwrap_or(value);
            if !value.eq_ignore_ascii_case("utf-8") && !value.eq_ignore_ascii_case("utf8") {
                return Err(JsonRpcTransportError::UnsupportedContentType);
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;

    #[tokio::test]
    async fn reads_partial_and_consecutive_frames() {
        let first = b"Content-Length: 38\r\nX-Test: yes\r\n\r\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}";
        let second = b"Content-Length: 46\r\nContent-Type: application/vscode-jsonrpc; charset=utf8\r\n\r\n{\"jsonrpc\":\"2.0\",\"method\":\"window/logMessage\"}";
        let (mut sender, receiver) = duplex(3);
        let sending = tokio::spawn(async move {
            sender.write_all(first).await.unwrap();
            sender.write_all(second).await.unwrap();
        });
        let mut reader = JsonRpcFrameReader::new(receiver);

        assert_eq!(
            reader.read_json_rpc_frame().await.unwrap(),
            Some(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": null
            }))
        );
        assert_eq!(
            reader.read_json_rpc_frame().await.unwrap(),
            Some(json!({
                "jsonrpc": "2.0",
                "method": "window/logMessage"
            }))
        );
        assert_eq!(reader.read_json_rpc_frame().await.unwrap(), None);
        sending.await.unwrap();
    }

    #[tokio::test]
    async fn rejects_header_and_body_bounds_before_reading_a_body() {
        let oversized_header = vec![b'x'; JSON_RPC_HEADER_LIMIT_BYTES];
        let mut reader = JsonRpcFrameReader::with_body_limit(
            oversized_header.as_slice(),
            NonZeroUsize::new(64).unwrap(),
        );
        assert!(matches!(
            reader.read_json_rpc_frame().await,
            Err(JsonRpcTransportError::HeaderTooLarge { .. })
        ));

        let refused = [b"Content-Length: 65\r\n\r\n".as_slice(), &[b'x'; 65]].concat();
        let mut reader =
            JsonRpcFrameReader::with_body_limit(refused.as_slice(), NonZeroUsize::new(64).unwrap());
        assert!(matches!(
            reader.read_json_rpc_frame().await,
            Err(JsonRpcTransportError::InboundBodyTooLarge {
                declared_size: 65,
                limit: 64,
                message: OversizedMessage::Unknown
            })
        ));
        assert_eq!(reader.read_json_rpc_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn oversized_message_is_known_by_its_first_members() {
        use OversizedMessage::{Notification, Request, Response, Unknown};
        let method = || "m".to_owned();
        let cut_id = format!(r#"{{"method":"m",{}"id":1234,"params":""#, " ".repeat(4075));
        assert!(cut_id[..4096].ends_with(":12"));
        let cases = [
            (r#"{"id":7,"result":""#, Response { id: json!(7) }),
            (r#"{"id":7,"error":{"message":""#, Response { id: json!(7) }),
            (
                r#"{"method":"m","id":"a","params":[""#,
                Request {
                    id: json!("a"),
                    method: method(),
                },
            ),
            // The `id` of the parameters is not the one of the message.
            (
                r#"{"method":"m","params":{"id":7,"text":""#,
                Notification { method: method() },
            ),
            (r#"{"id":7,"other":""#, Unknown),
            (r#"{"method":"m","other":""#, Unknown),
            (r#"{"result":""#, Unknown),
            (r#"[{"id":7,"result":""#, Unknown),
            (&cut_id, Unknown),
        ];
        for (start, expected) in cases {
            let body = format!("{start}{}", "x".repeat(8192));
            let next = b"Content-Length: 2\r\n\r\n{}";
            let header = format!("Content-Length: {}\r\n\r\n", body.len());
            let stream = [header.as_bytes(), body.as_bytes(), next].concat();
            let mut reader = JsonRpcFrameReader::with_body_limit(
                stream.as_slice(),
                NonZeroUsize::new(64).unwrap(),
            );
            let refused = reader.read_json_rpc_frame().await;
            let Err(JsonRpcTransportError::InboundBodyTooLarge { message, .. }) = refused else {
                panic!("{start} was not refused for its size");
            };
            assert_eq!(message, expected, "{start}");
            assert_eq!(reader.read_json_rpc_frame().await.unwrap(), Some(json!({})));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn frame_write_timeout_poisons_partial_frame() {
        use tokio::time::{Duration, Instant, timeout};
        // Capacity three stalls within the header; capacity 64 stalls within the body.
        for capacity in [3, 64] {
            let (sender, mut receiver) = duplex(capacity);
            let mut writer = JsonRpcFrameWriter::new(sender);
            let message = json!({"payload": "x".repeat(256)});
            let result = timeout(
                Duration::from_millis(200),
                writer.write_json_rpc_frame_with_bytes(
                    &message,
                    Instant::now() + Duration::from_millis(20),
                ),
            )
            .await
            .expect("frame write ignored its deadline");
            assert!(
                matches!(result, Err(JsonRpcTransportError::WriteFrame(error)) if error.kind() == io::ErrorKind::TimedOut)
            );
            let mut prefix = vec![0; capacity];
            timeout(Duration::from_millis(100), receiver.read_exact(&mut prefix))
                .await
                .expect("write produced no partial frame")
                .unwrap();
            assert!(
                timeout(
                    Duration::from_millis(100),
                    writer.write_json_rpc_frame(&json!({}))
                )
                .await
                .expect("poisoned writer blocked")
                .is_err()
            );
            drop(writer);
            let mut remainder = Vec::new();
            receiver.read_to_end(&mut remainder).await.unwrap();
            assert!(remainder.is_empty(), "a new frame followed a partial frame");
        }
        // Dropping an in-flight future must poison the writer even without its own timeout.
        let (sender, mut receiver) = duplex(3);
        let mut writer = JsonRpcFrameWriter::new(sender);
        assert!(
            timeout(
                Duration::from_millis(20),
                writer.write_json_rpc_frame(&json!({}))
            )
            .await
            .is_err()
        );
        let mut prefix = [0; 3];
        timeout(Duration::from_millis(100), receiver.read_exact(&mut prefix))
            .await
            .expect("cancelled write produced no partial frame")
            .unwrap();
        assert!(
            timeout(
                Duration::from_millis(100),
                writer.write_json_rpc_frame(&json!({}))
            )
            .await
            .expect("cancelled writer blocked")
            .is_err()
        );
        drop(writer);
        let mut remainder = Vec::new();
        receiver.read_to_end(&mut remainder).await.unwrap();
        assert!(remainder.is_empty());
    }
}
