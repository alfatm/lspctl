use std::{io, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const OWNER_PROTOCOL_VERSION: u32 = 1;
pub(crate) const OWNER_QUEUE_LIMIT: usize = 64;
const OWNER_MESSAGE_LIMIT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OwnerEndpoint {
    pub(crate) format_version: u32,
    pub(crate) owner_protocol_version: u32,
    pub(crate) session_identity: String,
    pub(crate) owner_generation: String,
    pub(crate) token: String,
    pub(crate) address: String,
    pub(crate) workspace_uri: String,
    pub(crate) server: String,
    pub(crate) owner_pid: u32,
    pub(crate) started_at: String,
    pub(crate) state: String,
    /// Absent from an Owner older than this field.
    #[serde(default)]
    pub(crate) owner_build: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthenticatedOwnerRequest {
    pub(crate) owner_protocol_version: u32,
    pub(crate) session_identity: String,
    pub(crate) owner_generation: String,
    pub(crate) token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) queue_deadline_ms: Option<u64>,
    pub(crate) request: OwnerRequest,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum OwnerRequest {
    Status,
    Capabilities,
    Logs {
        tail: usize,
    },
    Diagnostics {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        documents: Vec<OwnerDocumentInput>,
    },
    RefreshDocuments {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        file_operations: Vec<Value>,
    },
    Stop {
        force: bool,
    },
    Dispatch {
        method: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        params: Option<Value>,
        /// Instead of `params`: those of several requests of this method, sent to the server together.
        /// The result is then a list with a `result` or an `error` for each.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        batch: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        documents: Vec<OwnerDocumentInput>,
        refresh_open_documents: bool,
        raw_request: bool,
        request_timeout_ms: u64,
        trace_protocol: bool,
        apply_edits: bool,
    },
}

impl OwnerRequest {
    /// Whether its sender must be told when it may have been carried out. Synchronized Documents
    /// alone are no effect: the next query synchronizes them again.
    pub(crate) fn has_effect(&self) -> bool {
        matches!(
            self,
            Self::Dispatch { .. } | Self::RefreshDocuments { .. } | Self::Stop { .. }
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerDocumentInput {
    pub(crate) path: std::path::PathBuf,
    pub(crate) language_id: String,
    pub(crate) expected_digest: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OwnerResponse {
    pub(crate) owner_protocol_version: u32,
    pub(crate) owner_generation: String,
    pub(crate) ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<Value>,
}

impl OwnerResponse {
    pub(crate) fn success(owner_generation: &str, result: Value) -> Self {
        Self {
            owner_protocol_version: OWNER_PROTOCOL_VERSION,
            owner_generation: owner_generation.to_owned(),
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub(crate) fn failure(owner_generation: &str, error: Value) -> Self {
        Self {
            owner_protocol_version: OWNER_PROTOCOL_VERSION,
            owner_generation: owner_generation.to_owned(),
            ok: false,
            result: None,
            error: Some(error),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OwnerLaunchSettings {
    pub(crate) session_identity: String,
    pub(crate) owner_generation: String,
    pub(crate) token: String,
    pub(crate) workspace_uri: String,
    pub(crate) server: String,
    pub(crate) declaration_digest: Option<String>,
    pub(crate) server_args: Vec<String>,
    pub(crate) initialization_options: Option<Value>,
    pub(crate) settings: Value,
    pub(crate) initialization_timeout_ms: u64,
    pub(crate) cancellation_grace_ms: u64,
    pub(crate) shutdown_timeout_ms: u64,
    pub(crate) idle_timeout_ms: u64,
    pub(crate) max_message_bytes: usize,
    pub(crate) max_partial_result_bytes: usize,
    pub(crate) max_diagnostic_snapshots: u64,
    pub(crate) max_diagnostic_bytes: u64,
    pub(crate) max_open_documents: u64,
    pub(crate) max_document_bytes: u64,
    pub(crate) max_total_text_bytes: u64,
    pub(crate) previews: crate::configuration::PreviewSettings,
    pub(crate) receipts: crate::configuration::ReceiptSettings,
    pub(crate) mutation: crate::configuration::MutationSettings,
    pub(crate) trace_initialization: bool,
}

pub(crate) async fn read_owner_message<R, T>(input: &mut R) -> io::Result<T>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    read_owner_message_within(input, Duration::MAX).await
}

/// Fails when no byte arrives for `silence`.
pub(crate) async fn read_owner_message_within<R, T>(
    input: &mut R,
    silence: Duration,
) -> io::Result<T>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let mut length = [0; 4];
    read_exact_within(input, &mut length, silence).await?;
    let length = u32::from_be_bytes(length) as usize;
    if length > OWNER_MESSAGE_LIMIT_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Owner protocol message exceeds its byte limit",
        ));
    }
    let mut bytes = vec![0; length];
    read_exact_within(input, &mut bytes, silence).await?;
    serde_json::from_slice(&bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

async fn read_exact_within<R>(input: &mut R, bytes: &mut [u8], silence: Duration) -> io::Result<()>
where
    R: AsyncRead + Unpin,
{
    let mut filled = 0;
    while filled < bytes.len() {
        let count = tokio::time::timeout(silence, input.read(&mut bytes[filled..]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "the peer sent nothing"))??;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        filled += count;
    }
    Ok(())
}

/// Replaces a response over the byte limit by a failure: the client would only see its connection
/// close.
pub(crate) async fn write_owner_response<W>(
    output: &mut W,
    response: &OwnerResponse,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let bytes = serde_json::to_vec(response).map_err(io::Error::other)?;
    if bytes.len() <= OWNER_MESSAGE_LIMIT_BYTES {
        return write_owner_frame(output, &bytes).await;
    }
    let failure = OwnerResponse::failure(
        &response.owner_generation,
        inbound_message_too_large(bytes.len(), OWNER_MESSAGE_LIMIT_BYTES),
    );
    write_owner_message(output, &failure).await
}

pub(crate) fn inbound_message_too_large(declared_size: usize, limit: usize) -> Value {
    json!({
        "category": "query",
        "code": "inbound_message_too_large",
        "message": "The language server sent more bytes than one message may hold.",
        "stage": "await_response",
        "delivery": "uncertain",
        "retry": "unsafe",
        "data": {"declaredSize": declared_size, "limit": limit}
    })
}

pub(crate) async fn write_owner_message<W, T>(output: &mut W, value: &T) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    write_owner_frame(output, &encode_owner_message(value)?).await
}

pub(crate) fn encode_owner_message(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > OWNER_MESSAGE_LIMIT_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Owner protocol message exceeds its byte limit",
        ));
    }
    Ok(bytes)
}

pub(crate) async fn write_owner_frame<W>(output: &mut W, bytes: &[u8]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    output.write_u32(bytes.len() as u32).await?;
    output.write_all(bytes).await?;
    output.flush().await
}

pub(crate) fn parse_duration(value: &str) -> Duration {
    if let Some(value) = value.strip_suffix("ms") {
        Duration::from_millis(value.parse().unwrap())
    } else if let Some(value) = value.strip_suffix('s') {
        Duration::from_secs(value.parse().unwrap())
    } else {
        Duration::from_secs(value.strip_suffix('m').unwrap().parse::<u64>().unwrap() * 60)
    }
}

pub(crate) fn constant_time_token_matches(left: &str, right: &str) -> bool {
    let different = left
        .as_bytes()
        .iter()
        .zip(right.as_bytes())
        .fold(left.len() ^ right.len(), |different, (left, right)| {
            different | usize::from(left ^ right)
        });
    different == 0
}
