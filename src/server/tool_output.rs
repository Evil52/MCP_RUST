//! Construction and classification of tool results before they leave the server.

use std::{any::Any, future::Future, io, str::FromStr};

use rmcp::{
    handler::server::tool::IntoCallToolResult,
    model::{CallToolResponse, CallToolResult, ContentBlock},
};
use serde::Serialize;
use serde_json::Value;

use super::tools::{
    operational_reads::{FbsOrdersPage, FbsStatusesResult},
    wb_stock_report::WbSellerStockReportResult,
};
use super::{OzonMcp, OzonResult, WbResult, WbSellerWarehouseStocksResult};
use crate::{reporting::mcp_read::SourceSnapshotResult, tool_telemetry::ToolCallOutcome};

/// Text block that replaces the JSON mirror in [`ToolTextContent::Summary`].
const STRUCTURED_CONTENT_POINTER: &str = "Результат находится в structuredContent.";

/// Same limits as rmcp's `Json<T>` (`vendor/rmcp/src/handler/server/wrapper/json.rs`);
/// `tests::limits_match_rmcp_json` fails if they drift apart.
const MAX_STRUCTURED_CONTENT_BYTES: usize = (2 * 1024 * 1024) + (64 * 1024);
const MAX_SERIALIZED_CALL_TOOL_RESULT_BYTES: usize = (3 * 2 * 1024 * 1024) + (64 * 1024);

/// What the text block of a successful structured tool result carries.
///
/// rmcp mirrors every `structuredContent` object into `content[0].text`, as the
/// MCP specification recommends for clients that predate structured output.
/// `ChatGPT` puts both fields into the model transcript, so the mirror doubles
/// the tokens of every result. Claude Desktop and Claude Code read only
/// `content`, so the mirror stays the default and the compact form is opt-in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolTextContent {
    /// Full JSON copy of `structuredContent`.
    #[default]
    Json,
    /// A short pointer to `structuredContent`.
    Summary,
}

tokio::task_local! {
    static TOOL_TEXT_CONTENT: ToolTextContent;
}

impl FromStr for ToolTextContent {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "json" => Ok(Self::Json),
            "summary" => Ok(Self::Summary),
            _ => anyhow::bail!("MCP_TOOL_TEXT_CONTENT должен быть json или summary"),
        }
    }
}

impl ToolTextContent {
    /// Makes this mode visible to every [`Json`] result built inside `future`.
    pub(super) fn scope<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        TOOL_TEXT_CONTENT.scope(self, future)
    }

    /// Outside a tool call the result keeps the specification default.
    fn current() -> Self {
        TOOL_TEXT_CONTENT.try_with(|mode| *mode).unwrap_or_default()
    }
}

impl OzonMcp {
    #[must_use]
    pub const fn with_tool_text_content(mut self, tool_text_content: ToolTextContent) -> Self {
        self.tool_text_content = tool_text_content;
        self
    }
}

/// Structured tool output.
///
/// It replaces rmcp's `Json<T>` for this server and keeps its name because the
/// `#[tool]` macro derives the output schema only from a return type named
/// `Json<T>`. rmcp serializes the result to bytes, parses them into a second
/// `Value` tree and always builds the text mirror. This wrapper moves an
/// existing tree into `structuredContent` and builds the text block for the
/// current [`ToolTextContent`] only, with the same size limits and errors.
pub struct Json<T>(pub T);

impl<T: Serialize + 'static> IntoCallToolResult for Json<T> {
    fn into_call_tool_result(self) -> Result<CallToolResponse, rmcp::ErrorData> {
        let mode = ToolTextContent::current();
        if mode == ToolTextContent::Json {
            let mut inner = self.0;
            let moved = take_owned_trees(&mut inner);
            // Only already-materialized Value-tree wrappers bypass the pre-pass;
            // arbitrary typed structs must still enforce MAX_STRUCTURED_CONTENT_BYTES
            // before allocating a Value tree.
            if moved[0].is_none() && moved[1].is_none() {
                let _ = serialized_len(&inner, MAX_STRUCTURED_CONTENT_BYTES)?;
            }
            let value = with_moved_fields(serde_json::to_value(&inner), moved)
                .map_err(|_| serialization_error(false))?;
            let text = serialize_bounded_string(&value, MAX_STRUCTURED_CONTENT_BYTES)?;
            let structured_bytes = text.len();
            let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
            // Measure wrapper + JSON-escaped mirror once using a 4-byte `null`
            // placeholder for `structuredContent`, then add the exact pre-measured
            // `structured_bytes` instead of re-serializing the full `Value` tree.
            result.structured_content = Some(Value::Null);
            let with_null = serialized_len(&result, MAX_SERIALIZED_CALL_TOOL_RESULT_BYTES)?;
            let total = with_null
                .saturating_sub(4)
                .checked_add(structured_bytes)
                .ok_or_else(|| serialization_error(true))?;
            if total > MAX_SERIALIZED_CALL_TOOL_RESULT_BYTES {
                return Err(serialization_error(true));
            }
            result.structured_content = Some(value);
            return Ok(result.into());
        }

        let structured_bytes = serialized_len(&self.0, MAX_STRUCTURED_CONTENT_BYTES)?;
        let value = into_structured_value(self.0).map_err(|_| serialization_error(false))?;
        let text = if structured_bytes <= STRUCTURED_CONTENT_POINTER.len() {
            serialize_bounded_string(&value, MAX_STRUCTURED_CONTENT_BYTES)?
        } else {
            STRUCTURED_CONTENT_POINTER.to_owned()
        };
        let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
        result.structured_content = Some(value);
        // Without the mirror (or for a tiny payload shorter than the pointer),
        // the result stays far below the whole-result cap.
        Ok(result.into())
    }
}

pub(super) fn into_structured_value<T: Serialize + 'static>(
    mut inner: T,
) -> serde_json::Result<Value> {
    let moved = take_owned_trees(&mut inner);
    with_moved_fields(serde_json::to_value(&inner), moved)
}

/// Takes the marketplace and snapshot `Value` trees out of the results that
/// own one, so they are moved into `structuredContent` rather than copied.
/// Every other result is small and typed, and is copied by `to_value`.
fn take_owned_trees(result: &mut dyn Any) -> [Option<(&'static str, Value)>; 2] {
    if let Some(result) = result.downcast_mut::<OzonResult>() {
        return [Some(("data", std::mem::take(&mut result.data))), None];
    }
    if let Some(result) = result.downcast_mut::<WbResult>() {
        return [Some(("data", std::mem::take(&mut result.data))), None];
    }
    if let Some(result) = result.downcast_mut::<WbSellerWarehouseStocksResult>() {
        return [
            Some(("data", std::mem::take(&mut result.source.data))),
            None,
        ];
    }
    if let Some(result) = result.downcast_mut::<WbSellerStockReportResult>() {
        return [Some(("data", result.source.data.take())), None];
    }
    if let Some(result) = result.downcast_mut::<FbsStatusesResult>() {
        return [Some(("data", result.source.data.take())), None];
    }
    if let Some(result) = result.downcast_mut::<FbsOrdersPage>() {
        return [Some(("data", result.source.data.take())), None];
    }
    if let Some(result) = result.downcast_mut::<SourceSnapshotResult>() {
        return [
            Some(("rows", Value::Array(std::mem::take(&mut result.rows)))),
            result
                .latest_collection
                .take()
                .map(|value| ("latest_collection", value)),
        ];
    }
    [None, None]
}

/// Puts the fields taken out before serialization back into `object`.
///
/// A field that held `None` is left as serialized, so `skip_serializing_if`
/// and `null` behave exactly as for an untouched value.
fn with_moved_fields(
    object: serde_json::Result<Value>,
    moved: [Option<(&'static str, Value)>; 2],
) -> serde_json::Result<Value> {
    let mut object = object?;
    if moved[0].is_none() && moved[1].is_none() {
        return Ok(object);
    }
    let Value::Object(fields) = &mut object else {
        return Err(serde::ser::Error::custom(
            "structured result must be an object",
        ));
    };
    for (name, value) in moved.into_iter().flatten() {
        fields.insert(name.to_owned(), value);
    }
    Ok(object)
}

/// Writes UTF-8 JSON bytes into a pre-sized buffer, failing past `limit`.
struct BoundedVecWriter {
    buf: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl io::Write for BoundedVecWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self.buf.len().checked_add(buffer.len()) {
            Some(total) if total <= self.limit => {
                self.buf.extend_from_slice(buffer);
                Ok(buffer.len())
            }
            _ => {
                self.exceeded = true;
                Err(io::Error::other(
                    "structured tool result size limit exceeded",
                ))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn estimate_json_bytes_bounded(value: &Value, limit: usize) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(_) => 8,
        Value::String(s) => s.len().saturating_add(2).min(limit),
        Value::Array(items) => {
            let mut acc = 2_usize;
            for item in items {
                acc = acc
                    .saturating_add(estimate_json_bytes_bounded(item, limit))
                    .saturating_add(1);
                if acc >= limit {
                    return limit;
                }
            }
            acc
        }
        Value::Object(map) => {
            let mut acc = 2_usize;
            for (k, v) in map {
                acc = acc
                    .saturating_add(k.len())
                    .saturating_add(4)
                    .saturating_add(estimate_json_bytes_bounded(v, limit));
                if acc >= limit {
                    return limit;
                }
            }
            acc
        }
    }
}

fn serialize_bounded_string(value: &Value, limit: usize) -> Result<String, rmcp::ErrorData> {
    let hint = estimate_json_bytes_bounded(value, limit).min(limit);
    let mut writer = BoundedVecWriter {
        buf: Vec::with_capacity(hint),
        limit,
        exceeded: false,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| serialization_error(writer.exceeded))?;
    String::from_utf8(writer.buf).map_err(|_| serialization_error(false))
}

/// Counts serialized bytes without allocating, failing past `limit`.
struct CountingWriter {
    written: usize,
    limit: usize,
    exceeded: bool,
}

impl io::Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self.written.checked_add(buffer.len()) {
            Some(written) if written <= self.limit => {
                self.written = written;
                Ok(buffer.len())
            }
            _ => {
                self.exceeded = true;
                Err(io::Error::other(
                    "structured tool result size limit exceeded",
                ))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn serialized_len(value: &impl Serialize, limit: usize) -> Result<usize, rmcp::ErrorData> {
    let mut writer = CountingWriter {
        written: 0,
        limit,
        exceeded: false,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| serialization_error(writer.exceeded))?;
    Ok(writer.written)
}

fn serialization_error(limit_exceeded: bool) -> rmcp::ErrorData {
    let message = if limit_exceeded {
        "Structured tool result exceeds the response size limit"
    } else {
        "Failed to serialize structured content"
    };
    rmcp::ErrorData::internal_error(message, None)
}

pub(super) fn classify_tool_call_result(
    result: &Result<CallToolResponse, rmcp::ErrorData>,
) -> (ToolCallOutcome, Option<&'static str>) {
    let Ok(response) = result else {
        return (ToolCallOutcome::Failed, Some("MCP_PROTOCOL_ERROR"));
    };
    let CallToolResponse::Complete(result) = response else {
        return (ToolCallOutcome::Succeeded, None);
    };
    if !result.is_error.unwrap_or(false) {
        return (ToolCallOutcome::Succeeded, None);
    }
    match result
        .structured_content
        .as_ref()
        .and_then(|value| value.pointer("/kind"))
        .and_then(Value::as_str)
    {
        Some("cancelled") => (ToolCallOutcome::Cancelled, Some("MCP_CANCELLED")),
        Some("local_overloaded") => (ToolCallOutcome::Overloaded, Some("MCP_LOCAL_OVERLOADED")),
        _ => (ToolCallOutcome::Failed, Some("MCP_TOOL_FAILURE")),
    }
}

#[cfg(test)]
mod tests;
