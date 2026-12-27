use serde::Deserialize;
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tracing::warn;

/// Copies a message payload into a right-sized standalone allocation so small
/// frames sliced from tungstenite's large read buffer do not pin that buffer.
fn detach_message(msg: &Message) -> Message {
    match msg {
        Message::Text(t) => Message::Text(t.as_str().to_owned().into()),
        Message::Binary(b) => Message::Binary(b.to_vec().into()),
        Message::Ping(b) => Message::Ping(b.to_vec().into()),
        Message::Pong(b) => Message::Pong(b.to_vec().into()),
        Message::Close(c) => Message::Close(c.as_ref().map(|cf| CloseFrame {
            code: cf.code,
            reason: cf.reason.as_str().to_owned().into(),
        })),
        Message::Frame(f) => Message::Frame(f.clone()),
    }
}

/// Generic frame matcher supporting prefix and JSON field equality rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameMatcher {
    Prefix(String),
    /// Exact method name of an Effect RPC subscription.
    EffectStream(String),
    JsonField {
        path: Vec<String>,
        expected: String,
    },
}

impl FrameMatcher {
    pub fn parse(spec: &str) -> Result<Self, String> {
        let trimmed = spec.trim();
        if let Some(tag) = trimmed.strip_prefix("effect-stream:") {
            if tag.is_empty() || tag.trim() != tag {
                return Err("effect-stream requires an exact RPC tag".to_string());
            }
            return Ok(Self::EffectStream(tag.to_string()));
        }
        if let Some(rest) = trimmed.strip_prefix("prefix:") {
            if rest.is_empty() {
                return Err("prefix matcher cannot be empty".to_string());
            }
            return Ok(Self::Prefix(rest.to_string()));
        }
        if let Some(rest) = trimmed.strip_prefix("json:") {
            let (raw_path, expected) = rest
                .split_once('=')
                .ok_or_else(|| format!("json matcher must use 'json:<path>=<value>': '{spec}'"))?;
            if raw_path.is_empty()
                || raw_path.starts_with('.')
                || raw_path.ends_with('.')
                || raw_path.contains("..")
            {
                return Err(format!("json matcher path is malformed: '{spec}'"));
            }
            if expected.is_empty() {
                return Err(format!(
                    "json matcher expected value cannot be empty: '{spec}'"
                ));
            }
            let path: Vec<String> = raw_path.split('.').map(ToString::to_string).collect();
            if path.iter().any(|seg| seg.trim().is_empty()) {
                return Err(format!(
                    "json matcher path contains empty segment: '{spec}'"
                ));
            }
            return Ok(Self::JsonField {
                path,
                expected: expected.to_string(),
            });
        }
        if trimmed.is_empty() {
            return Err("frame matcher cannot be empty".to_string());
        }
        Err(format!(
            "unknown frame matcher scheme in '{spec}': expected 'prefix:<text>', 'json:<dot.path>=<value>', or 'effect-stream:<tag>'"
        ))
    }

    pub fn matches(&self, msg: &Message, parsed_json: Option<&Value>) -> bool {
        match self {
            Self::EffectStream(tag) => parsed_json.is_some_and(|frame| {
                frame.get("_tag").and_then(Value::as_str) == Some("Request")
                    && frame.get("tag").and_then(Value::as_str) == Some(tag.as_str())
                    && frame
                        .get("id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !id.is_empty())
            }),
            Self::Prefix(prefix) => match msg {
                Message::Text(text) => text.starts_with(prefix.as_str()),
                Message::Binary(bytes) => bytes.starts_with(prefix.as_bytes()),
                _ => false,
            },
            Self::JsonField { path, expected } => {
                let Some(root) = parsed_json.filter(|v| v.is_object()) else {
                    return false;
                };
                let Some(val) = lookup_json_path(root, path) else {
                    return false;
                };
                json_scalar_matches(val, expected)
            }
        }
    }

    fn matches_envelope(&self, msg: &Message, envelope: Option<&RpcEnvelope>) -> bool {
        match self {
            Self::EffectStream(tag) => envelope.is_some_and(|env| {
                env.kind.as_deref() == Some("Request")
                    && env.tag.as_deref() == Some(tag.as_str())
                    && env
                        .id
                        .as_ref()
                        .and_then(ScalarId::as_string_id)
                        .is_some_and(|id| !id.is_empty())
            }),
            Self::Prefix(prefix) => match msg {
                Message::Text(text) => text.starts_with(prefix.as_str()),
                Message::Binary(bytes) => bytes.starts_with(prefix.as_bytes()),
                _ => false,
            },
            Self::JsonField { .. } => false,
        }
    }
}

fn lookup_json_path<'a>(root: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut cur = root;
    for seg in path {
        cur = cur.as_object()?.get(seg)?;
    }
    Some(cur)
}

fn json_scalar_matches(val: &Value, expected: &str) -> bool {
    match val {
        Value::String(s) => s == expected,
        Value::Bool(b) => (if *b { "true" } else { "false" }) == expected,
        Value::Number(n) => n.to_string() == expected,
        Value::Null => expected == "null",
        _ => false,
    }
}

/// Opt-in matcher for application-level heartbeat ping text frames answered during handover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppPingMatcher {
    Exact(String),
    ExactOrJson { raw: String, json: Value },
    Prefix(String),
    JsonField { path: Vec<String>, expected: String },
}

impl AppPingMatcher {
    pub fn parse(spec: &str) -> Result<Self, String> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err("app ping matcher cannot be empty".to_string());
        }
        if let Some(rest) = trimmed.strip_prefix("exact:") {
            if rest.is_empty() {
                return Err("app ping exact matcher cannot be empty".to_string());
            }
            return Ok(Self::Exact(rest.to_string()));
        }
        if let Some(rest) = trimmed.strip_prefix("prefix:") {
            if rest.is_empty() {
                return Err("app ping prefix matcher cannot be empty".to_string());
            }
            return Ok(Self::Prefix(rest.to_string()));
        }
        if let Some(rest) = trimmed.strip_prefix("json:") {
            let (raw_path, expected) = rest
                .split_once('=')
                .ok_or_else(|| format!("json matcher must use 'json:<path>=<value>': '{spec}'"))?;
            if raw_path.is_empty()
                || raw_path.starts_with('.')
                || raw_path.ends_with('.')
                || raw_path.contains("..")
            {
                return Err(format!("json matcher path is malformed: '{spec}'"));
            }
            if expected.is_empty() {
                return Err(format!(
                    "json matcher expected value cannot be empty: '{spec}'"
                ));
            }
            let path: Vec<String> = raw_path.split('.').map(ToString::to_string).collect();
            if path.iter().any(|seg| seg.trim().is_empty()) {
                return Err(format!(
                    "json matcher path contains empty segment: '{spec}'"
                ));
            }
            return Ok(Self::JsonField {
                path,
                expected: expected.to_string(),
            });
        }
        if let Ok(json) = serde_json::from_str::<Value>(trimmed) {
            return Ok(Self::ExactOrJson {
                raw: trimmed.to_string(),
                json,
            });
        }
        Ok(Self::Exact(spec.to_string()))
    }

    pub fn matches(&self, msg: &Message) -> bool {
        let Message::Text(text) = msg else {
            return false;
        };
        let s = text.as_str();
        match self {
            Self::Exact(expected) => s == expected,
            Self::ExactOrJson { raw, json } => {
                if s == raw {
                    return true;
                }
                let max_parse_len = raw.len().saturating_mul(4).max(4096);
                if s.len() > max_parse_len {
                    return false;
                }
                serde_json::from_str::<Value>(s).ok().as_ref() == Some(json)
            }
            Self::Prefix(prefix) => s.starts_with(prefix.as_str()),
            Self::JsonField { path, expected } => {
                if s.len() > 65_536 {
                    return false;
                }
                let Ok(root) = serde_json::from_str::<Value>(s) else {
                    return false;
                };
                if !root.is_object() {
                    return false;
                }
                let Some(val) = lookup_json_path(&root, path) else {
                    return false;
                };
                json_scalar_matches(val, expected)
            }
        }
    }
}

/// Configured hold-window application Ping/Pong responder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppPingPongConfig {
    pub matcher: AppPingMatcher,
    pub pong_frame: String,
}

impl AppPingPongConfig {
    pub fn match_pong(&self, msg: &Message) -> Option<Message> {
        if self.matcher.matches(msg) {
            Some(Message::Text(self.pong_frame.clone().into()))
        } else {
            None
        }
    }
}

/// Outcome of observing a client frame in the recorder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObserveOutcome {
    Recorded,
    Unrecorded,
    Ignored,
}

/// Error returned when a client exceeds the configured in-flight RPC request count or byte limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InFlightLimitExceeded {
    Count { limit: usize },
    Bytes { limit: usize },
}

impl std::fmt::Display for InFlightLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count { limit } => {
                write!(f, "in-flight RPC request count exceeded limit ({limit})")
            }
            Self::Bytes { limit } => {
                write!(f, "in-flight RPC request ID bytes exceeded limit ({limit})")
            }
        }
    }
}

impl std::error::Error for InFlightLimitExceeded {}

/// Pre-validated in-flight RPC tracking updates extracted from a single client frame.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PendingRpcEvents {
    had_request: bool,
    added: BTreeSet<String>,
    removed: BTreeSet<String>,
}

impl PendingRpcEvents {
    pub fn has_request(&self) -> bool {
        self.had_request
    }

    pub fn is_empty(&self) -> bool {
        !self.had_request && self.added.is_empty() && self.removed.is_empty()
    }
}

const DEFAULT_MAX_IN_FLIGHT_REQUESTS: usize = 1024;
const DEFAULT_MAX_IN_FLIGHT_REQUEST_BYTES: usize = 262_144;

#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedKey {
    Str(String),
    Number(String),
    Bool(bool),
}

impl RecordedKey {
    fn as_str_key(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            Self::Number(_) | Self::Bool(_) => None,
        }
    }

    fn display_str(&self) -> &str {
        match self {
            Self::Str(s) | Self::Number(s) => s.as_str(),
            Self::Bool(true) => "true",
            Self::Bool(false) => "false",
        }
    }
}

#[derive(Debug, Clone)]
struct RecordedEntry {
    key: Option<RecordedKey>,
    message: Message,
    size: usize,
    /// For `orchestration.subscribeThread` subscriptions, tracks the latest delivered sequence
    /// cursor in O(1) without re-parsing `message` on every upstream `Chunk`. Applied lazily at
    /// `replay_frames()` time.
    thread_cursor: Option<ThreadCursorState>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ThreadCursorState {
    initial_after_sequence: Option<u64>,
    latest_sequence: Option<u64>,
}

impl ThreadCursorState {
    fn effective_sequence(&self) -> Option<u64> {
        match (self.initial_after_sequence, self.latest_sequence) {
            (Some(init), Some(latest)) => Some(init.max(latest)),
            (None, Some(latest)) => Some(latest),
            (Some(init), None) => Some(init),
            (None, None) => None,
        }
    }

    fn advance(&mut self, sequence: u64) {
        if self.effective_sequence().is_none_or(|cur| cur < sequence) {
            self.latest_sequence = Some(sequence);
        }
    }
}

/// Minimal typed probe for `orchestration.subscribeThread` requests so we detect eligibility and
/// any initial `afterSequence` in O(1) memory without building a `serde_json::Value` DOM.
#[derive(Deserialize)]
struct SubscribeThreadProbe {
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    tag: Option<String>,
    #[serde(default, deserialize_with = "deserialize_subscribe_thread_payload")]
    payload: Option<SubscribeThreadPayload>,
}

struct SubscribeThreadPayload {
    has_thread_id: bool,
    after_sequence: Option<u64>,
}

fn deserialize_subscribe_thread_payload<'de, D>(
    deserializer: D,
) -> Result<Option<SubscribeThreadPayload>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    struct RawPayload {
        #[serde(
            rename = "threadId",
            default,
            deserialize_with = "deserialize_optional_string"
        )]
        thread_id: Option<String>,
        #[serde(
            rename = "afterSequence",
            default,
            deserialize_with = "deserialize_optional_u64"
        )]
        after_sequence: Option<u64>,
    }

    struct PayloadVisitor;

    impl<'de> Visitor<'de> for PayloadVisitor {
        type Value = Option<SubscribeThreadPayload>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object or any other value")
        }

        fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let raw = RawPayload::deserialize(de::value::MapAccessDeserializer::new(map))?;
            Ok(Some(SubscribeThreadPayload {
                has_thread_id: raw.thread_id.is_some(),
                after_sequence: raw.after_sequence,
            }))
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(PayloadVisitor)
}

fn detect_thread_cursor_state(msg: &Message) -> Option<ThreadCursorState> {
    let Message::Text(text) = msg else {
        return None;
    };
    if !text.contains("orchestration.subscribeThread") && !text.contains('\\') {
        return None;
    }
    let probe = serde_json::from_str::<SubscribeThreadProbe>(text).ok()?;
    if probe.tag.as_deref() != Some("orchestration.subscribeThread") {
        return None;
    }
    let payload = probe.payload?;
    if !payload.has_thread_id {
        return None;
    }
    Some(ThreadCursorState {
        initial_after_sequence: payload.after_sequence,
        latest_sequence: None,
    })
}

/// Applies `afterSequence` to a recorded `orchestration.subscribeThread` JSON request without
/// building a `serde_json::Value` DOM tree, using a single-pass JSON string splice over the
/// top-level `"payload"` object.
fn splice_thread_cursor_json(request: &str, sequence: u64) -> Option<String> {
    let bytes = request.as_bytes();
    let mut i = skip_ws(bytes, 0);
    if bytes.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;

    // Locate the top-level `"payload"` object value.
    let (payload_start, payload_end) = loop {
        i = skip_ws(bytes, i);
        match bytes.get(i) {
            Some(b'}') | None => return None,
            Some(b',') => {
                i += 1;
                continue;
            }
            Some(b'"') => {
                let (key_str, next_i) = parse_json_string(request, i)?;
                i = skip_ws(bytes, next_i);
                if bytes.get(i) != Some(&b':') {
                    return None;
                }
                i = skip_ws(bytes, i + 1);
                let val_start = i;
                let val_end = skip_json_value(bytes, val_start)?;
                if key_str == "payload" {
                    if bytes.get(val_start) != Some(&b'{') {
                        return None;
                    }
                    break (val_start, val_end);
                }
                i = val_end;
            }
            _ => return None,
        }
    };

    // Scan top-level fields of the `payload` object to find an existing `"afterSequence"` value
    // span, or note the closing `}` position for insertion.
    let mut j = payload_start + 1;
    let mut has_any_field = false;
    let mut existing_val_span: Option<(usize, usize)> = None;
    loop {
        j = skip_ws(bytes, j);
        match bytes.get(j) {
            Some(b'}') => break,
            Some(b',') => {
                j += 1;
                continue;
            }
            Some(b'"') => {
                has_any_field = true;
                let (key_str, next_j) = parse_json_string(request, j)?;
                j = skip_ws(bytes, next_j);
                if bytes.get(j) != Some(&b':') {
                    return None;
                }
                j = skip_ws(bytes, j + 1);
                let val_start = j;
                let val_end = skip_json_value(bytes, val_start)?;
                if key_str == "afterSequence" {
                    existing_val_span = Some((val_start, val_end));
                }
                j = val_end;
            }
            _ => return None,
        }
    }

    let seq_str = sequence.to_string();
    if let Some((start, end)) = existing_val_span {
        let mut out = String::with_capacity(request.len() - (end - start) + seq_str.len());
        out.push_str(&request[..start]);
        out.push_str(&seq_str);
        out.push_str(&request[end..]);
        Some(out)
    } else {
        // Insert before the payload's closing `}` (at `payload_end - 1`).
        let close_brace = payload_end.checked_sub(1)?;
        if bytes.get(close_brace) != Some(&b'}') {
            return None;
        }
        let insertion = if has_any_field {
            format!(r#","afterSequence":{seq_str}"#)
        } else {
            format!(r#""afterSequence":{seq_str}"#)
        };
        let mut out = String::with_capacity(request.len() + insertion.len());
        out.push_str(&request[..close_brace]);
        out.push_str(&insertion);
        out.push_str(&request[close_brace..]);
        Some(out)
    }
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while let Some(&b) = bytes.get(i) {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
        } else {
            break;
        }
    }
    i
}

fn parse_json_string(src: &str, start: usize) -> Option<(std::borrow::Cow<'_, str>, usize)> {
    let bytes = src.as_bytes();
    if bytes.get(start) != Some(&b'"') {
        return None;
    }
    let mut i = start + 1;
    let mut has_escape = false;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                if !has_escape {
                    return Some((std::borrow::Cow::Borrowed(&src[start + 1..i]), i + 1));
                }
                let unescaped: String = serde_json::from_str(&src[start..=i]).ok()?;
                return Some((std::borrow::Cow::Owned(unescaped), i + 1));
            }
            b'\\' => {
                has_escape = true;
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }
    None
}

fn skip_json_value(bytes: &[u8], start: usize) -> Option<usize> {
    let first = *bytes.get(start)?;
    match first {
        b'"' => {
            let mut i = start + 1;
            while i < bytes.len() {
                match bytes[i] {
                    b'"' => return Some(i + 1),
                    b'\\' => i += 2,
                    _ => i += 1,
                }
            }
            None
        }
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut i = start;
            let mut in_str = false;
            while i < bytes.len() {
                let b = bytes[i];
                if in_str {
                    if b == b'\\' {
                        i += 2;
                        continue;
                    }
                    if b == b'"' {
                        in_str = false;
                    }
                } else {
                    match b {
                        b'"' => in_str = true,
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => {
                            depth = depth.checked_sub(1)?;
                            if depth == 0 {
                                return Some(i + 1);
                            }
                        }
                        _ => {}
                    }
                }
                i += 1;
            }
            None
        }
        _ => {
            // Number, true, false, null.
            let mut i = start;
            while let Some(&b) = bytes.get(i) {
                if matches!(b, b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
                    break;
                }
                i += 1;
            }
            if i > start { Some(i) } else { None }
        }
    }
}

/// Records subscribe frames for replay after an upstream reconnect.
#[derive(Debug)]
pub struct FrameRecorder {
    record_matchers: Vec<FrameMatcher>,
    unrecord_matchers: Vec<FrameMatcher>,
    key_path: Option<Vec<String>>,
    effect_streams: bool,
    max_recorded: usize,
    max_recorded_bytes: usize,
    total_recorded_bytes: usize,
    evicted_count: u64,
    entries: Vec<RecordedEntry>,
    max_in_flight_requests: usize,
    max_in_flight_request_bytes: usize,
    total_in_flight_request_bytes: usize,
    in_flight_requests: BTreeSet<String>,
}

impl FrameRecorder {
    pub fn new(
        record_matchers: Vec<FrameMatcher>,
        unrecord_matchers: Vec<FrameMatcher>,
        key_field: Option<&str>,
        max_recorded: usize,
        max_recorded_bytes: usize,
    ) -> Self {
        let effect_streams = record_matchers
            .iter()
            .any(|m| matches!(m, FrameMatcher::EffectStream(_)));
        let key_field = if effect_streams {
            Some("id")
        } else {
            key_field
        };
        let key_path = key_field.and_then(|raw| {
            let parts: Vec<String> = raw
                .split('.')
                .filter(|seg| !seg.is_empty())
                .map(ToString::to_string)
                .collect();
            if parts.is_empty() { None } else { Some(parts) }
        });
        Self {
            record_matchers,
            unrecord_matchers,
            key_path,
            effect_streams,
            max_recorded: max_recorded.max(1),
            max_recorded_bytes,
            total_recorded_bytes: 0,
            evicted_count: 0,
            entries: Vec::new(),
            max_in_flight_requests: DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            max_in_flight_request_bytes: DEFAULT_MAX_IN_FLIGHT_REQUEST_BYTES,
            total_in_flight_request_bytes: 0,
            in_flight_requests: BTreeSet::new(),
        }
    }

    pub fn with_in_flight_limits(mut self, max_requests: usize, max_bytes: usize) -> Self {
        self.max_in_flight_requests = max_requests.max(1);
        self.max_in_flight_request_bytes = max_bytes.max(1);
        self
    }

    fn is_recorded_effect_stream_id(&self, id: &str) -> bool {
        self.effect_streams
            && self
                .entries
                .iter()
                .any(|entry| entry.key.as_ref().and_then(RecordedKey::as_str_key) == Some(id))
    }

    fn is_effect_stream_tag(&self, tag: Option<&str>) -> bool {
        let Some(tag) = tag else {
            return false;
        };
        self.effect_streams
            && self
                .record_matchers
                .iter()
                .any(|m| matches!(m, FrameMatcher::EffectStream(expected) if expected == tag))
    }

    fn insert_in_flight(&mut self, id: String) -> Result<bool, InFlightLimitExceeded> {
        if self.in_flight_requests.contains(&id) {
            return Ok(false);
        }
        if self.in_flight_requests.len() >= self.max_in_flight_requests {
            return Err(InFlightLimitExceeded::Count {
                limit: self.max_in_flight_requests,
            });
        }
        let id_bytes = id.len();
        if self.total_in_flight_request_bytes.saturating_add(id_bytes)
            > self.max_in_flight_request_bytes
        {
            return Err(InFlightLimitExceeded::Bytes {
                limit: self.max_in_flight_request_bytes,
            });
        }
        self.total_in_flight_request_bytes += id_bytes;
        self.in_flight_requests.insert(id);
        Ok(true)
    }

    fn remove_in_flight(&mut self, id: &str) {
        if self.in_flight_requests.remove(id) {
            self.total_in_flight_request_bytes =
                self.total_in_flight_request_bytes.saturating_sub(id.len());
        }
    }

    /// Checks whether tracking `msg` would exceed the configured in-flight request count or byte
    /// limits, without mutating recorder state.
    pub fn check_in_flight_limit(&self, msg: &Message) -> Result<(), InFlightLimitExceeded> {
        self.prepare_sent_request(msg).map(|_| ())
    }

    /// Parses and validates in-flight RPC tracking updates for `msg` in a single pass, stopping
    /// immediately if the configured count or byte limit is exceeded.
    pub fn prepare_sent_request(
        &self,
        msg: &Message,
    ) -> Result<PendingRpcEvents, InFlightLimitExceeded> {
        let Message::Text(text) = msg else {
            return Ok(PendingRpcEvents::default());
        };
        if !text.contains('\\')
            && (!text.contains("\"_tag\"")
                || (!text.contains("\"Request\"") && !text.contains("\"Interrupt\"")))
        {
            return Ok(PendingRpcEvents::default());
        }
        let mut collector = InFlightEventCollector::new(self);
        collector.parse_str(text)?;
        Ok(collector.pending)
    }

    /// Applies pre-validated in-flight RPC updates from [`Self::prepare_sent_request`] or
    /// [`Self::observe_and_prepare`] without re-parsing the frame.
    /// Returns `Ok(true)` if the frame carried at least one non-subscription `Request`.
    pub fn commit_sent_request(
        &mut self,
        pending: &PendingRpcEvents,
    ) -> Result<bool, InFlightLimitExceeded> {
        for id in &pending.removed {
            self.remove_in_flight(id);
        }
        for id in &pending.added {
            self.insert_in_flight(id.clone())?;
        }
        Ok(pending.had_request)
    }

    /// Rolls back `added` in-flight request IDs for a frame that failed before reaching upstream.
    pub fn rollback_sent_request(&mut self, pending: &PendingRpcEvents) {
        for id in &pending.added {
            self.remove_in_flight(id);
        }
    }

    /// Updates in-flight tracking for a client RPC frame (`Request` adds, `Interrupt` clears).
    /// Returns `Ok(true)` if the frame carried at least one non-subscription `Request`.
    pub fn track_sent_request(&mut self, msg: &Message) -> Result<bool, InFlightLimitExceeded> {
        let pending = self.prepare_sent_request(msg)?;
        self.commit_sent_request(&pending)
    }

    pub fn in_flight_request_count(&self) -> usize {
        self.in_flight_requests.len()
    }

    pub fn in_flight_request_bytes(&self) -> usize {
        self.total_in_flight_request_bytes
    }

    /// Drains and returns all in-flight non-subscription RPC request IDs that have not received an
    /// `Exit` frame before an upstream disconnect.
    pub fn take_orphaned_requests(&mut self) -> Vec<String> {
        self.total_in_flight_request_bytes = 0;
        std::mem::take(&mut self.in_flight_requests)
            .into_iter()
            .collect()
    }

    fn clear_in_flight_interrupts_in_msg(&mut self, msg: &Message) {
        if self.in_flight_requests.is_empty() {
            return;
        }
        let Message::Text(text) = msg else {
            return;
        };
        if !text.contains('\\') && (!text.contains("\"_tag\"") || !text.contains("\"Interrupt\"")) {
            return;
        }
        let mut to_remove = Vec::new();
        let mut on_envelope = |env: RpcEnvelope| -> Result<(), ()> {
            if env.kind.as_deref() == Some("Interrupt")
                && let Some(id) = env.request_id.as_deref()
                && self.in_flight_requests.contains(id)
            {
                to_remove.push(id.to_owned());
            }
            Ok(())
        };
        if parse_rpc_envelopes(text, &mut on_envelope).is_ok() {
            for id in &to_remove {
                self.remove_in_flight(id);
            }
        }
    }

    fn clear_in_flight_interrupts(&mut self, value: &Value) {
        match value {
            Value::Array(batch) => {
                for item in batch {
                    self.clear_in_flight_interrupts(item);
                }
            }
            Value::Object(_) => {
                if value.get("_tag").and_then(Value::as_str) == Some("Interrupt")
                    && let Some(id) = value.get("requestId").and_then(Value::as_str)
                {
                    self.remove_in_flight(id);
                }
            }
            _ => {}
        }
    }

    // Effect RPC uses Request.id but Interrupt.requestId and Exit.requestId.
    // Ignore unknown IDs so cancellation of a pending non-stream RPC can still
    // reach its upstream through the normal buffering path.
    fn forget_rpc_id(&mut self, id: &str) -> bool {
        let before = self.entries.len();
        self.retain_entries(|entry| {
            entry.key.as_ref().and_then(RecordedKey::as_str_key) != Some(id)
        });
        before != self.entries.len()
    }

    fn forget_rpc_batch(&mut self, value: &Value) -> bool {
        match value {
            Value::Array(batch) => {
                let mut removed = false;
                for item in batch {
                    if self.forget_rpc_batch(item) {
                        removed = true;
                    }
                }
                removed
            }
            Value::Object(_) => self.forget_rpc(value, "Interrupt"),
            _ => false,
        }
    }

    fn observe_batched_interrupts_in_msg(
        &mut self,
        msg: &Message,
        clear_in_flight: bool,
    ) -> ObserveOutcome {
        let should_clear_in_flight = clear_in_flight && !self.in_flight_requests.is_empty();
        let should_forget_streams = self.effect_streams && !self.entries.is_empty();
        if !should_clear_in_flight && !should_forget_streams {
            return ObserveOutcome::Ignored;
        }
        let Message::Text(text) = msg else {
            return ObserveOutcome::Ignored;
        };
        if !text.contains('\\') && (!text.contains("\"_tag\"") || !text.contains("\"Interrupt\"")) {
            return ObserveOutcome::Ignored;
        }
        let mut interrupt_ids = Vec::new();
        let mut on_envelope = |env: RpcEnvelope| -> Result<(), ()> {
            if env.kind.as_deref() == Some("Interrupt")
                && let Some(id) = env.request_id.filter(|id| !id.is_empty())
            {
                interrupt_ids.push(id);
            }
            Ok(())
        };
        if parse_rpc_envelopes(text, &mut on_envelope).is_err() || interrupt_ids.is_empty() {
            return ObserveOutcome::Ignored;
        }
        let mut removed_stream = false;
        for id in &interrupt_ids {
            if should_clear_in_flight {
                self.remove_in_flight(id);
            }
            if should_forget_streams && self.forget_rpc_id(id) {
                removed_stream = true;
            }
        }
        if removed_stream {
            ObserveOutcome::Unrecorded
        } else {
            ObserveOutcome::Ignored
        }
    }

    fn forget_rpc(&mut self, frame: &Value, kind: &str) -> bool {
        if frame.get("_tag").and_then(Value::as_str) != Some(kind) {
            return false;
        }
        let Some(id) = frame.get("requestId").and_then(Value::as_str) else {
            return false;
        };
        self.forget_rpc_id(id)
    }

    /// Called for server frames on the same connection as the recorded requests.
    pub fn observe_upstream(&mut self, msg: &Message) {
        if (!self.effect_streams || self.entries.is_empty()) && self.in_flight_requests.is_empty() {
            return;
        }
        let Message::Text(text) = msg else {
            return;
        };
        if !text.contains('\\') && !text.contains("\"_tag\"") {
            return;
        }
        let mut updates = Vec::new();
        let mut on_envelope = |env: UpstreamRpcEnvelope| -> Result<(), ()> {
            match env.kind.as_deref() {
                Some("Exit") => {
                    if let Some(id) = env.request_id {
                        updates.push(UpstreamRpcAction::Exit(id));
                    }
                }
                Some("Chunk") if self.effect_streams && !self.entries.is_empty() => {
                    if let (Some(id), Some(sequence)) = (env.request_id, env.max_sequence) {
                        updates.push(UpstreamRpcAction::Chunk { id, sequence });
                    }
                }
                _ => {}
            }
            Ok(())
        };
        if parse_upstream_rpc_envelopes(text, &mut on_envelope).is_ok() {
            for action in updates {
                match action {
                    UpstreamRpcAction::Exit(id) => {
                        self.remove_in_flight(&id);
                        if self.effect_streams {
                            self.retain_entries(|entry| {
                                entry.key.as_ref().and_then(RecordedKey::as_str_key)
                                    != Some(id.as_str())
                            });
                        }
                    }
                    UpstreamRpcAction::Chunk { id, sequence } => {
                        self.update_thread_cursor(&id, sequence);
                    }
                }
            }
        }
    }

    fn update_thread_cursor(&mut self, id: &str, sequence: u64) {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.key.as_ref().and_then(RecordedKey::as_str_key) == Some(id))
        else {
            return;
        };
        if let Some(ref mut cursor) = entry.thread_cursor {
            cursor.advance(sequence);
        }
    }

    /// Takes the number of recorded subscriptions evicted since the last call.
    pub fn take_evicted_count(&mut self) -> u64 {
        std::mem::take(&mut self.evicted_count)
    }

    /// Checks whether `msg` cancels an already-recorded pre-gap subscription or a buffered
    /// replacement subscription in `buffer` (either via an Effect RPC `Interrupt` for a stream
    /// `requestId`, or an `unrecord_match` matching a key / unkeyed record matcher).
    ///
    /// If so, removes matching subscriptions from both the recorder and `buffer` and returns
    /// `true` so neither the cancelled subscription nor the redundant cancel frame is replayed to
    /// the new upstream. Does NOT record new subscriptions, preserving F-13 client ordering during
    /// handover gaps.
    pub fn observe_unrecord_with_buffer(
        &mut self,
        msg: &Message,
        buffer: &mut FrameBuffer,
    ) -> bool {
        self.observe_unrecord_inner(msg, Some(buffer))
    }

    /// Checks whether `msg` cancels an already-recorded pre-gap subscription (without reconciling
    /// against a handover `FrameBuffer`).
    pub fn observe_unrecord_only(&mut self, msg: &Message) -> bool {
        self.observe_unrecord_inner(msg, None)
    }

    fn observe_unrecord_inner(
        &mut self,
        msg: &Message,
        mut buffer: Option<&mut FrameBuffer>,
    ) -> bool {
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return false;
        }
        let buffer_empty = buffer.as_ref().is_none_or(|b| b.is_empty());
        if self.entries.is_empty() && buffer_empty && self.in_flight_requests.is_empty() {
            return false;
        }

        // Effect RPC Interrupt (single object or batched JSON array) cancelling a pre-gap
        // recorded stream or buffered replacement stream.
        if self.effect_streams
            && let Message::Text(text) = msg
            && matches!(
                text.trim_start().as_bytes().first(),
                Some(b'{') | Some(b'[')
            )
            && (text.contains('\\')
                || (text.contains("\"_tag\"") && text.contains("\"Interrupt\"")))
        {
            let mut interrupt_ids: Vec<String> = Vec::new();
            let mut has_non_interrupt = false;
            let mut on_envelope = |env: RpcEnvelope| -> Result<(), ()> {
                if env.kind.as_deref() == Some("Interrupt")
                    && let Some(id) = env.request_id.filter(|id| !id.is_empty())
                {
                    interrupt_ids.push(id);
                } else {
                    has_non_interrupt = true;
                }
                Ok(())
            };
            if parse_rpc_envelopes(text, &mut on_envelope).is_ok() && !interrupt_ids.is_empty() {
                let mut all_cancelled = !has_non_interrupt;
                for id in &interrupt_ids {
                    self.remove_in_flight(id);
                    let removed_recorded = self.forget_rpc_id(id);
                    let removed_buffered = buffer.as_deref_mut().is_some_and(|buf| {
                        buf.retain(|frame| !self.is_buffered_effect_stream_with_id(frame, id)) > 0
                    });
                    if !removed_recorded && !removed_buffered {
                        all_cancelled = false;
                    }
                }
                if all_cancelled {
                    return true;
                }
            }
        }

        if self.unrecord_matchers.is_empty() || (self.entries.is_empty() && buffer_empty) {
            return false;
        }

        let json_val: Option<Value> = match msg {
            Message::Text(text) if text.trim_start().starts_with('{') => {
                serde_json::from_str(text).ok()
            }
            _ => None,
        };
        if !self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches(msg, json_val.as_ref()))
        {
            return false;
        }

        if self.key_path.is_some() {
            let Some(key) = self.extract_key(json_val.as_ref()) else {
                return false;
            };
            let before = self.entries.len();
            self.retain_entries(|entry| entry.key.as_ref() != Some(&key));
            let removed_recorded = self.entries.len() < before;
            let removed_buffered = buffer.is_some_and(|buf| {
                buf.retain(|frame| !self.is_buffered_record_with_key(frame, &key)) > 0
            });
            removed_recorded || removed_buffered
        } else {
            let removed_recorded = !self.entries.is_empty();
            self.entries.clear();
            self.total_recorded_bytes = 0;
            let removed_buffered = buffer
                .is_some_and(|buf| buf.retain(|frame| !self.matches_any_record_matcher(frame)) > 0);
            removed_recorded || removed_buffered
        }
    }

    fn is_buffered_effect_stream_with_id(&self, frame: &Message, id: &str) -> bool {
        let Message::Text(text) = frame else {
            return false;
        };
        if !text.trim_start().starts_with('{') {
            return false;
        }
        let Ok(env) = serde_json::from_str::<RpcEnvelope>(text) else {
            return false;
        };
        if env.id.as_ref().and_then(ScalarId::as_string_id) != Some(id) {
            return false;
        }
        self.record_matchers.iter().any(|m| {
            matches!(m, FrameMatcher::EffectStream(_)) && m.matches_envelope(frame, Some(&env))
        })
    }

    fn is_buffered_record_with_key(&self, frame: &Message, key: &RecordedKey) -> bool {
        if self.record_matchers.is_empty() {
            return false;
        }
        let json_val: Option<Value> = match frame {
            Message::Text(text) if text.trim_start().starts_with('{') => {
                serde_json::from_str(text).ok()
            }
            _ => None,
        };
        if !self
            .record_matchers
            .iter()
            .any(|m| m.matches(frame, json_val.as_ref()))
        {
            return false;
        }
        self.extract_key(json_val.as_ref()).as_ref() == Some(key)
    }

    fn matches_any_record_matcher(&self, frame: &Message) -> bool {
        if self.record_matchers.is_empty() {
            return false;
        }
        let json_val: Option<Value> = match frame {
            Message::Text(text) if text.trim_start().starts_with('{') => {
                serde_json::from_str(text).ok()
            }
            _ => None,
        };
        self.record_matchers
            .iter()
            .any(|m| m.matches(frame, json_val.as_ref()))
    }

    /// Classifies `msg` WITHOUT mutating recorded subscriptions or in-flight state.
    ///
    /// Returns `(would_mutate_recorder, pending_rpc)` where `would_mutate_recorder` is `true` if
    /// `observe(msg)` would record or unrecord a subscription, and `pending_rpc` holds any
    /// non-subscription RPC request tracking events validated against in-flight limits.
    pub fn prepare_send(
        &self,
        msg: &Message,
    ) -> Result<(bool, PendingRpcEvents), InFlightLimitExceeded> {
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return Ok((false, PendingRpcEvents::default()));
        }

        let size = message_byte_len(msg);
        let can_record = !(self.record_matchers.is_empty() && self.unrecord_matchers.is_empty())
            && self.max_recorded_bytes > 0
            && size <= self.max_recorded_bytes;

        if !can_record {
            let pending = self.prepare_sent_request(msg)?;
            return Ok((false, pending));
        }

        if self.uses_only_rpc_envelope() {
            let trimmed_first = match msg {
                Message::Text(text) => text.trim_start().as_bytes().first().copied(),
                _ => None,
            };
            if let (Message::Text(text), Some(b'{')) = (msg, trimmed_first) {
                let needs_parse = self.effect_streams
                    || self.key_path.is_some()
                    || text.contains('\\')
                    || (text.contains("\"_tag\"")
                        && (text.contains("\"Request\"") || text.contains("\"Interrupt\"")));
                let envelope = if needs_parse {
                    serde_json::from_str::<RpcEnvelope>(text).ok()
                } else {
                    None
                };
                let would_mutate = self.would_observe_with_envelope(msg, envelope.as_ref());
                if would_mutate {
                    if let Some(env) = envelope
                        && env.kind.as_deref() == Some("Interrupt")
                    {
                        let mut collector = InFlightEventCollector::new(self);
                        collector.visit_envelope(env)?;
                        return Ok((true, collector.pending));
                    }
                    return Ok((true, PendingRpcEvents::default()));
                }
                if let Some(env) = envelope {
                    let mut collector = InFlightEventCollector::new(self);
                    collector.visit_envelope(env)?;
                    return Ok((false, collector.pending));
                }
                return Ok((false, PendingRpcEvents::default()));
            }
            let would_mutate = self.would_observe_with_envelope(msg, None);
            if would_mutate {
                return Ok((true, PendingRpcEvents::default()));
            }
            if trimmed_first == Some(b'[') {
                let pending = self.prepare_sent_request(msg)?;
                return Ok((false, pending));
            }
            return Ok((false, PendingRpcEvents::default()));
        }

        let parsed_value = match msg {
            Message::Text(text) => serde_json::from_str::<Value>(text).ok(),
            _ => None,
        };
        let parsed_obj = parsed_value.as_ref().filter(|v| v.is_object());
        let would_mutate = self.would_observe_with_value(msg, parsed_obj);
        if would_mutate {
            if let Some(obj) = parsed_obj
                && obj.get("_tag").and_then(Value::as_str) == Some("Interrupt")
            {
                let mut collector = InFlightEventCollector::new(self);
                collector.collect_value(obj)?;
                return Ok((true, collector.pending));
            }
            return Ok((true, PendingRpcEvents::default()));
        }
        if let Some(val) = parsed_value.as_ref() {
            let mut collector = InFlightEventCollector::new(self);
            collector.collect_value(val)?;
            return Ok((false, collector.pending));
        }
        Ok((false, PendingRpcEvents::default()))
    }

    fn would_observe_with_envelope(&self, msg: &Message, envelope: Option<&RpcEnvelope>) -> bool {
        if let Some(env) = envelope
            && env.kind.as_deref() == Some("Interrupt")
            && let Some(id) = env.request_id.as_deref()
            && self.effect_streams
            && self.is_recorded_effect_stream_id(id)
        {
            return true;
        }
        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches_envelope(msg, envelope))
        {
            if self.key_path.is_some() {
                return envelope
                    .and_then(|env| env.id.as_ref())
                    .and_then(ScalarId::to_recorded_key)
                    .is_some();
            }
            return true;
        }
        if self
            .record_matchers
            .iter()
            .any(|m| m.matches_envelope(msg, envelope))
        {
            if self.key_path.is_some() {
                return envelope
                    .and_then(|env| env.id.as_ref())
                    .and_then(ScalarId::to_recorded_key)
                    .is_some();
            }
            return true;
        }
        false
    }

    fn would_observe_with_value(&self, msg: &Message, parsed_json: Option<&Value>) -> bool {
        if self.effect_streams
            && let Some(frame) = parsed_json
            && frame.get("_tag").and_then(Value::as_str) == Some("Interrupt")
            && let Some(id) = frame.get("requestId").and_then(Value::as_str)
            && self.is_recorded_effect_stream_id(id)
        {
            return true;
        }
        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json))
        {
            return self.key_path.is_none() || self.extract_key(parsed_json).is_some();
        }
        if self
            .record_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json))
        {
            return self.key_path.is_none() || self.extract_key(parsed_json).is_some();
        }
        false
    }

    fn uses_only_rpc_envelope(&self) -> bool {
        let has_json_field_matcher = self
            .record_matchers
            .iter()
            .chain(self.unrecord_matchers.iter())
            .any(|m| matches!(m, FrameMatcher::JsonField { .. }));
        !has_json_field_matcher
            && (self.key_path.is_none()
                || self
                    .key_path
                    .as_deref()
                    .is_some_and(|p| p.len() == 1 && p[0] == "id"))
    }

    fn record_entry(
        &mut self,
        msg: &Message,
        key: Option<RecordedKey>,
        size: usize,
        clear_in_flight: bool,
    ) {
        if let Some(ref k) = key {
            if clear_in_flight && let Some(str_key) = k.as_str_key() {
                self.remove_in_flight(str_key);
            }
            self.retain_entries(|entry| entry.key.as_ref() != Some(k));
        } else {
            self.retain_entries(|entry| entry.message != *msg);
        }
        while self.entries.len() >= self.max_recorded
            || self.total_recorded_bytes.saturating_add(size) > self.max_recorded_bytes
        {
            if self.entries.is_empty() {
                break;
            }
            let removed = self.entries.remove(0);
            self.total_recorded_bytes = self.total_recorded_bytes.saturating_sub(removed.size);
            self.evicted_count += 1;
            warn!(
                evicted_key = removed
                    .key
                    .as_ref()
                    .map(RecordedKey::display_str)
                    .unwrap_or("<unkeyed>"),
                evicted_bytes = removed.size,
                max_recorded = self.max_recorded,
                max_recorded_bytes = self.max_recorded_bytes,
                "recorder evicted oldest live subscription to stay within cap"
            );
        }
        let thread_cursor = if self.effect_streams {
            detect_thread_cursor_state(msg)
        } else {
            None
        };
        self.total_recorded_bytes += size;
        self.entries.push(RecordedEntry {
            key,
            message: detach_message(msg),
            size,
            thread_cursor,
        });
    }

    fn observe_with_envelope(
        &mut self,
        msg: &Message,
        size: usize,
        envelope: Option<&RpcEnvelope>,
        clear_in_flight: bool,
    ) -> ObserveOutcome {
        if let Some(env) = envelope
            && env.kind.as_deref() == Some("Interrupt")
            && let Some(id) = env.request_id.as_deref()
        {
            if clear_in_flight {
                self.remove_in_flight(id);
            }
            if self.effect_streams && self.forget_rpc_id(id) {
                return ObserveOutcome::Unrecorded;
            }
        }

        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches_envelope(msg, envelope))
        {
            let key = if self.key_path.is_some() {
                envelope
                    .and_then(|env| env.id.as_ref())
                    .and_then(ScalarId::to_recorded_key)
            } else {
                None
            };
            if let Some(key) = key {
                self.retain_entries(|entry| entry.key.as_ref() != Some(&key));
            } else if self.key_path.is_some() {
                return ObserveOutcome::Ignored;
            } else {
                self.entries.clear();
                self.total_recorded_bytes = 0;
            }
            return ObserveOutcome::Unrecorded;
        }

        if self
            .record_matchers
            .iter()
            .any(|m| m.matches_envelope(msg, envelope))
        {
            let key = if self.key_path.is_some() {
                envelope
                    .and_then(|env| env.id.as_ref())
                    .and_then(ScalarId::to_recorded_key)
            } else {
                None
            };
            if self.key_path.is_some() && key.is_none() {
                return ObserveOutcome::Ignored;
            }
            self.record_entry(msg, key, size, clear_in_flight);
            return ObserveOutcome::Recorded;
        }

        ObserveOutcome::Ignored
    }

    /// Observes a client frame for subscription recording/unrecording AND pre-validates any
    /// in-flight RPC tracking updates, parsing the frame at most once.
    pub fn observe_and_prepare(
        &mut self,
        msg: &Message,
    ) -> Result<(ObserveOutcome, PendingRpcEvents), InFlightLimitExceeded> {
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return Ok((ObserveOutcome::Ignored, PendingRpcEvents::default()));
        }

        let size = message_byte_len(msg);
        let can_record = !(self.record_matchers.is_empty() && self.unrecord_matchers.is_empty())
            && self.max_recorded_bytes > 0
            && size <= self.max_recorded_bytes;

        if !can_record {
            let mut pending = self.prepare_sent_request(msg)?;
            if !pending.removed.is_empty() {
                for id in std::mem::take(&mut pending.removed) {
                    self.remove_in_flight(&id);
                }
            }
            let batch_outcome = self.observe_batched_interrupts_in_msg(msg, false);
            if pending.is_empty() {
                return Ok((batch_outcome, pending));
            }
            return Ok((ObserveOutcome::Ignored, pending));
        }

        if self.uses_only_rpc_envelope() {
            let trimmed_first = match msg {
                Message::Text(text) => text.trim_start().as_bytes().first().copied(),
                _ => None,
            };
            if let (Message::Text(text), Some(b'{')) = (msg, trimmed_first) {
                let needs_parse = self.effect_streams
                    || self.key_path.is_some()
                    || text.contains('\\')
                    || (text.contains("\"_tag\"")
                        && (text.contains("\"Request\"") || text.contains("\"Interrupt\"")));
                let envelope = if needs_parse {
                    serde_json::from_str::<RpcEnvelope>(text).ok()
                } else {
                    None
                };
                let outcome = self.observe_with_envelope(msg, size, envelope.as_ref(), true);
                if outcome != ObserveOutcome::Ignored {
                    return Ok((outcome, PendingRpcEvents::default()));
                }
                if let Some(env) = envelope {
                    let mut collector = InFlightEventCollector::new(self);
                    collector.visit_envelope(env)?;
                    return Ok((ObserveOutcome::Ignored, collector.pending));
                }
                return Ok((ObserveOutcome::Ignored, PendingRpcEvents::default()));
            }
            let outcome = self.observe_with_envelope(msg, size, None, true);
            if outcome != ObserveOutcome::Ignored {
                return Ok((outcome, PendingRpcEvents::default()));
            }
            if trimmed_first == Some(b'[') {
                let mut pending = self.prepare_sent_request(msg)?;
                if !pending.removed.is_empty() {
                    for id in std::mem::take(&mut pending.removed) {
                        self.remove_in_flight(&id);
                    }
                }
                let batch_outcome = self.observe_batched_interrupts_in_msg(msg, false);
                if pending.is_empty() {
                    return Ok((batch_outcome, pending));
                }
                return Ok((ObserveOutcome::Ignored, pending));
            }
            return Ok((ObserveOutcome::Ignored, PendingRpcEvents::default()));
        }

        // General path: custom JsonField matcher or custom key_path, bounded by max_recorded_bytes.
        let parsed_value = match msg {
            Message::Text(text) => serde_json::from_str::<Value>(text).ok(),
            _ => None,
        };
        let parsed_obj = parsed_value.as_ref().filter(|v| v.is_object());
        if let Some(val) = parsed_value.as_ref() {
            self.clear_in_flight_interrupts(val);
            if self.effect_streams && val.is_array() {
                let _ = self.forget_rpc_batch(val);
            }
        }
        let outcome = self.observe_with_value(msg, size, parsed_obj, true);
        if outcome != ObserveOutcome::Ignored {
            return Ok((outcome, PendingRpcEvents::default()));
        }
        if let Some(val) = parsed_value.as_ref() {
            let mut collector = InFlightEventCollector::new(self);
            collector.collect_value(val)?;
            return Ok((ObserveOutcome::Ignored, collector.pending));
        }
        Ok((ObserveOutcome::Ignored, PendingRpcEvents::default()))
    }

    fn observe_with_value(
        &mut self,
        msg: &Message,
        size: usize,
        parsed_json: Option<&Value>,
        clear_in_flight: bool,
    ) -> ObserveOutcome {
        if self.effect_streams
            && parsed_json.is_some_and(|frame| self.forget_rpc(frame, "Interrupt"))
        {
            return ObserveOutcome::Unrecorded;
        }
        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json))
        {
            if let Some(key) = self.extract_key(parsed_json) {
                self.retain_entries(|entry| entry.key.as_ref() != Some(&key));
            } else if self.key_path.is_some() {
                // When a key field is configured, ignore unrecord frames missing a valid scalar key
                // instead of wiping all subscriptions on a malformed frame.
                return ObserveOutcome::Ignored;
            } else {
                self.entries.clear();
                self.total_recorded_bytes = 0;
            }
            return ObserveOutcome::Unrecorded;
        }

        if self
            .record_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json))
        {
            let key = self.extract_key(parsed_json);
            if self.key_path.is_some() && key.is_none() {
                // Reject subscription frames that do not carry a valid key when key-based
                // deduplication is configured.
                return ObserveOutcome::Ignored;
            }
            self.record_entry(msg, key, size, clear_in_flight);
            return ObserveOutcome::Recorded;
        }

        ObserveOutcome::Ignored
    }

    pub fn observe(&mut self, msg: &Message) -> ObserveOutcome {
        self.observe_inner(msg, true)
    }

    /// Observes a confirmed client frame for subscription recording/unrecording without clearing
    /// `in_flight_requests` on `Interrupt`s (used when non-subscription RPC `Request`/`Interrupt`
    /// tracking was already applied in client order at enqueue time).
    pub fn observe_subscriptions_only(&mut self, msg: &Message) -> ObserveOutcome {
        self.observe_inner(msg, false)
    }

    fn observe_inner(&mut self, msg: &Message, clear_in_flight: bool) -> ObserveOutcome {
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return ObserveOutcome::Ignored;
        }
        if self.record_matchers.is_empty() && self.unrecord_matchers.is_empty() {
            if clear_in_flight {
                self.clear_in_flight_interrupts_in_msg(msg);
            }
            return ObserveOutcome::Ignored;
        }

        let size = message_byte_len(msg);
        // Reject oversized frames from subscription recording before building a JSON DOM so a huge
        // frame cannot cause unbounded parser allocations or memory spikes, while still streaming
        // Interrupt envelopes in O(1) memory so cancellations in oversized batches are never lost.
        if self.max_recorded_bytes == 0 || size > self.max_recorded_bytes {
            return self.observe_batched_interrupts_in_msg(msg, clear_in_flight);
        }

        if self.uses_only_rpc_envelope() {
            let trimmed_first = match msg {
                Message::Text(text) => text.trim_start().as_bytes().first().copied(),
                _ => None,
            };
            if let (Message::Text(text), Some(b'{')) = (msg, trimmed_first) {
                let needs_parse = self.effect_streams
                    || self.key_path.is_some()
                    || (clear_in_flight
                        && !self.in_flight_requests.is_empty()
                        && (text.contains('\\')
                            || (text.contains("\"_tag\"") && text.contains("\"Interrupt\""))));
                let envelope = if needs_parse {
                    serde_json::from_str::<RpcEnvelope>(text).ok()
                } else {
                    None
                };
                return self.observe_with_envelope(msg, size, envelope.as_ref(), clear_in_flight);
            }
            if trimmed_first == Some(b'[') {
                let batch_outcome = self.observe_batched_interrupts_in_msg(msg, clear_in_flight);
                if batch_outcome != ObserveOutcome::Ignored {
                    return batch_outcome;
                }
            }
            return self.observe_with_envelope(msg, size, None, clear_in_flight);
        }

        let parsed_value = match msg {
            Message::Text(text) => serde_json::from_str::<Value>(text).ok(),
            _ => None,
        };
        if let Some(val) = parsed_value.as_ref() {
            if clear_in_flight {
                self.clear_in_flight_interrupts(val);
            }
            if self.effect_streams && val.is_array() && self.forget_rpc_batch(val) {
                return ObserveOutcome::Unrecorded;
            }
        }
        let parsed_obj = parsed_value.as_ref().filter(|v| v.is_object());
        self.observe_with_value(msg, size, parsed_obj, clear_in_flight)
    }

    pub fn replay_frames(&mut self) -> Vec<Message> {
        let mut total = self.total_recorded_bytes;
        let max_bytes = self.max_recorded_bytes;
        let mut out = Vec::with_capacity(self.entries.len());
        for entry in &mut self.entries {
            if let Some(ref mut cursor) = entry.thread_cursor
                && let Some(seq) = cursor.latest_sequence
                && cursor.initial_after_sequence.is_none_or(|init| init < seq)
                && let Message::Text(request) = &entry.message
                && let Some(updated) = splice_thread_cursor_json(request, seq)
            {
                let new_total = total.saturating_sub(entry.size) + updated.len();
                let updated_msg = Message::Text(updated.into());
                if new_total <= max_bytes {
                    total = new_total;
                    entry.size = message_byte_len(&updated_msg);
                    entry.message = updated_msg.clone();
                    cursor.initial_after_sequence = Some(seq);
                    cursor.latest_sequence = None;
                }
                // Always emit the freshly spliced cursor frame even when the recorder byte
                // budget is full, rather than silently replaying a stale cursor.
                out.push(updated_msg);
                continue;
            }
            out.push(entry.message.clone());
        }
        self.total_recorded_bytes = total;
        out
    }

    pub fn total_recorded_bytes(&self) -> usize {
        self.total_recorded_bytes
    }

    fn retain_entries<F>(&mut self, mut keep: F)
    where
        F: FnMut(&RecordedEntry) -> bool,
    {
        let mut total = 0usize;
        self.entries.retain(|entry| {
            if keep(entry) {
                total += entry.size;
                true
            } else {
                false
            }
        });
        self.total_recorded_bytes = total;
    }

    fn extract_key(&self, parsed_json: Option<&Value>) -> Option<RecordedKey> {
        let path = self.key_path.as_ref()?;
        let root = parsed_json?;
        if !root.is_object() {
            return None;
        }
        let val = lookup_json_path(root, path)?;
        match val {
            Value::String(s) if !s.is_empty() => Some(RecordedKey::Str(s.clone())),
            Value::Number(n) => Some(RecordedKey::Number(n.to_string())),
            Value::Bool(b) => Some(RecordedKey::Bool(*b)),
            _ => None,
        }
    }
}

/// Shared byte budget bounding total handover buffer memory across all active WebSocket sessions.
#[derive(Debug)]
pub struct GlobalHandoverBufferBudget {
    max_bytes: usize,
    used_bytes: AtomicUsize,
}

impl GlobalHandoverBufferBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: AtomicUsize::new(0),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    pub fn available(&self) -> usize {
        self.max_bytes.saturating_sub(self.used_bytes())
    }

    pub fn try_reserve(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut current = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > self.max_bytes {
                return false;
            }
            match self.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    pub fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.used_bytes.fetch_sub(bytes, Ordering::Release);
        }
    }
}

/// Detailed outcome of pushing a client frame into [`FrameBuffer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BufferPushOutcome {
    /// Frame was buffered cleanly with no drops.
    Buffered,
    /// Frame was buffered after evicting one or more older frames.
    BufferedWithEvictions {
        evicted_frames: u64,
        evicted_messages: Vec<Message>,
    },
    /// Frame can never fit because it exceeds `max_bytes`, `global_budget.max_bytes()`, or
    /// `max_frames == 0`.
    FrameTooLarge { size: usize, limit: usize },
    /// Global handover buffer budget could not reserve space for this frame.
    GlobalBudgetExhausted {
        evicted_frames: u64,
        evicted_messages: Vec<Message>,
    },
}

/// Bounded queue for client frames received while upstream is reconnecting.
#[derive(Debug)]
pub struct FrameBuffer {
    max_frames: usize,
    max_bytes: usize,
    total_bytes: usize,
    frames: VecDeque<(Message, usize)>,
    global_budget: Option<Arc<GlobalHandoverBufferBudget>>,
}

impl FrameBuffer {
    pub fn new(max_frames: usize, max_bytes: usize) -> Self {
        Self {
            max_frames,
            max_bytes,
            total_bytes: 0,
            frames: VecDeque::new(),
            global_budget: None,
        }
    }

    pub fn with_global_budget(
        max_frames: usize,
        max_bytes: usize,
        global_budget: Arc<GlobalHandoverBufferBudget>,
    ) -> Self {
        Self {
            max_frames,
            max_bytes,
            total_bytes: 0,
            frames: VecDeque::new(),
            global_budget: Some(global_budget),
        }
    }

    /// Pushes a frame into the buffer and returns a detailed [`BufferPushOutcome`].
    pub fn push_checked(&mut self, msg: Message) -> BufferPushOutcome {
        let size = message_byte_len(&msg);
        if self.max_frames == 0 {
            return BufferPushOutcome::FrameTooLarge { size, limit: 0 };
        }
        if size > self.max_bytes {
            return BufferPushOutcome::FrameTooLarge {
                size,
                limit: self.max_bytes,
            };
        }
        if let Some(ref budget) = self.global_budget
            && size > budget.max_bytes()
        {
            return BufferPushOutcome::FrameTooLarge {
                size,
                limit: budget.max_bytes(),
            };
        }

        let mut evicted_messages = Vec::new();
        while self.frames.len() >= self.max_frames
            || self.total_bytes.saturating_add(size) > self.max_bytes
        {
            if let Some((old_msg, old_size)) = self.frames.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(old_size);
                if let Some(ref budget) = self.global_budget {
                    budget.release(old_size);
                }
                evicted_messages.push(old_msg);
            } else {
                break;
            }
        }

        let evicted_frames = evicted_messages.len() as u64;
        if let Some(ref budget) = self.global_budget
            && !budget.try_reserve(size)
        {
            return BufferPushOutcome::GlobalBudgetExhausted {
                evicted_frames,
                evicted_messages,
            };
        }

        self.total_bytes += size;
        self.frames.push_back((detach_message(&msg), size));
        if evicted_frames > 0 {
            BufferPushOutcome::BufferedWithEvictions {
                evicted_frames,
                evicted_messages,
            }
        } else {
            BufferPushOutcome::Buffered
        }
    }

    /// Pushes a frame into the buffer. Returns the number of dropped frames.
    pub fn push(&mut self, msg: Message) -> u64 {
        match self.push_checked(msg) {
            BufferPushOutcome::Buffered => 0,
            BufferPushOutcome::BufferedWithEvictions { evicted_frames, .. } => evicted_frames,
            BufferPushOutcome::FrameTooLarge { .. } => 1,
            BufferPushOutcome::GlobalBudgetExhausted { evicted_frames, .. } => evicted_frames + 1,
        }
    }

    pub fn front(&self) -> Option<&Message> {
        self.frames.front().map(|(msg, _)| msg)
    }

    pub fn pop_front(&mut self) -> Option<Message> {
        let (msg, size) = self.frames.pop_front()?;
        self.total_bytes = self.total_bytes.saturating_sub(size);
        if let Some(ref budget) = self.global_budget {
            budget.release(size);
        }
        Some(msg)
    }

    pub fn retain<F>(&mut self, mut keep: F) -> usize
    where
        F: FnMut(&Message) -> bool,
    {
        let mut removed = 0usize;
        let mut released_bytes = 0usize;
        self.frames.retain(|(msg, size)| {
            if keep(msg) {
                true
            } else {
                removed += 1;
                released_bytes += *size;
                false
            }
        });
        if released_bytes > 0 {
            self.total_bytes = self.total_bytes.saturating_sub(released_bytes);
            if let Some(ref budget) = self.global_budget {
                budget.release(released_bytes);
            }
        }
        removed
    }

    pub fn clear(&mut self) {
        self.frames.clear();
        if self.total_bytes > 0 {
            if let Some(ref budget) = self.global_budget {
                budget.release(self.total_bytes);
            }
            self.total_bytes = 0;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }
}

impl Drop for FrameBuffer {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Minimal typed Effect RPC client envelope: Serde skips `payload`, `headers`, and all other
/// unknown fields in O(1) memory without building a `serde_json::Value` DOM tree.
#[derive(Deserialize)]
struct RpcEnvelope {
    #[serde(
        rename = "_tag",
        default,
        deserialize_with = "deserialize_optional_string"
    )]
    kind: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_scalar_id")]
    id: Option<ScalarId>,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    tag: Option<String>,
    #[serde(
        rename = "requestId",
        default,
        deserialize_with = "deserialize_optional_string"
    )]
    request_id: Option<String>,
}

/// Minimal typed Effect RPC upstream envelope for `Exit` and `Chunk` cursor tracking.
#[derive(Deserialize)]
struct UpstreamRpcEnvelope {
    #[serde(
        rename = "_tag",
        default,
        deserialize_with = "deserialize_optional_string"
    )]
    kind: Option<String>,
    #[serde(
        rename = "requestId",
        default,
        deserialize_with = "deserialize_optional_string"
    )]
    request_id: Option<String>,
    #[serde(
        rename = "values",
        default,
        deserialize_with = "deserialize_chunk_max_sequence"
    )]
    max_sequence: Option<u64>,
}

#[derive(Deserialize)]
struct ChunkUpdate {
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    kind: Option<String>,
    #[serde(
        rename = "snapshotSequence",
        default,
        deserialize_with = "deserialize_optional_u64"
    )]
    snapshot_sequence: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    sequence: Option<u64>,
}

enum UpstreamRpcAction {
    Exit(String),
    Chunk { id: String, sequence: u64 },
}

enum ScalarId {
    Str(String),
    Number(String),
    Bool(bool),
}

impl ScalarId {
    fn to_recorded_key(&self) -> Option<RecordedKey> {
        match self {
            Self::Str(s) if !s.is_empty() => Some(RecordedKey::Str(s.clone())),
            Self::Str(_) => None,
            Self::Number(n) => Some(RecordedKey::Number(n.clone())),
            Self::Bool(b) => Some(RecordedKey::Bool(*b)),
        }
    }

    fn as_string_id(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            Self::Number(_) | Self::Bool(_) => None,
        }
    }
}

fn deserialize_optional_scalar_id<'de, D>(deserializer: D) -> Result<Option<ScalarId>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalScalarIdVisitor;

    impl<'de> Visitor<'de> for OptionalScalarIdVisitor {
        type Value = Option<ScalarId>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("any JSON value")
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Str(v.to_owned())))
        }

        fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Str(v)))
        }

        fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Bool(v)))
        }

        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Number(v.to_string())))
        }

        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Number(v.to_string())))
        }

        fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
            Ok(Some(ScalarId::Number(v.to_string())))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(OptionalScalarIdVisitor)
}

fn deserialize_optional_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalStringVisitor;

    impl<'de> Visitor<'de> for OptionalStringVisitor {
        type Value = Option<String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("any JSON value")
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(v.to_owned()))
        }

        fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(OptionalStringVisitor)
}

fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalU64Visitor;

    impl<'de> Visitor<'de> for OptionalU64Visitor {
        type Value = Option<u64>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("any JSON value")
        }

        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
            Ok(u64::try_from(v).ok())
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(OptionalU64Visitor)
}

struct MaybeChunkUpdate(Option<ChunkUpdate>);

impl<'de> Deserialize<'de> for MaybeChunkUpdate {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct MaybeChunkUpdateVisitor;

        impl<'de> Visitor<'de> for MaybeChunkUpdateVisitor {
            type Value = MaybeChunkUpdate;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a chunk update object or other JSON value")
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let update = ChunkUpdate::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(MaybeChunkUpdate(Some(update)))
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(MaybeChunkUpdate(None))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(MaybeChunkUpdate(None))
            }
        }

        deserializer.deserialize_any(MaybeChunkUpdateVisitor)
    }
}

fn deserialize_chunk_max_sequence<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct ChunkValuesVisitor;

    impl<'de> Visitor<'de> for ChunkValuesVisitor {
        type Value = Option<u64>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON array of chunk updates")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut max_seq: Option<u64> = None;
            while let Some(MaybeChunkUpdate(maybe_update)) = seq.next_element()? {
                if let Some(update) = maybe_update {
                    let seq_num = match update.kind.as_deref() {
                        Some("snapshot") => update.snapshot_sequence,
                        Some("event") => update.sequence,
                        _ => None,
                    };
                    if let Some(n) = seq_num {
                        max_seq = Some(max_seq.map_or(n, |cur| cur.max(n)));
                    }
                }
            }
            Ok(max_seq)
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(ChunkValuesVisitor)
}

const MAX_RPC_BATCH_DEPTH: usize = 16;

struct EnvelopeStreamSeed<'a, T, F> {
    on_envelope: &'a mut F,
    depth: usize,
    _marker: std::marker::PhantomData<T>,
}

impl<'de, T, F> DeserializeSeed<'de> for EnvelopeStreamSeed<'_, T, F>
where
    T: Deserialize<'de>,
    F: FnMut(T) -> Result<(), ()>,
{
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de, T, F> Visitor<'de> for EnvelopeStreamSeed<'_, T, F>
where
    T: Deserialize<'de>,
    F: FnMut(T) -> Result<(), ()>,
{
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON object or array of RPC envelopes")
    }

    fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let env = T::deserialize(de::value::MapAccessDeserializer::new(map))?;
        (self.on_envelope)(env).map_err(|()| de::Error::custom("stopped"))
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        if self.depth >= MAX_RPC_BATCH_DEPTH {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            return Ok(());
        }
        while seq
            .next_element_seed(EnvelopeStreamSeed::<T, F> {
                on_envelope: &mut *self.on_envelope,
                depth: self.depth + 1,
                _marker: std::marker::PhantomData,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }
}

fn parse_rpc_envelopes<F>(text: &str, on_envelope: &mut F) -> Result<(), serde_json::Error>
where
    F: FnMut(RpcEnvelope) -> Result<(), ()>,
{
    let mut de = serde_json::Deserializer::from_str(text);
    let seed = EnvelopeStreamSeed::<RpcEnvelope, F> {
        on_envelope,
        depth: 0,
        _marker: std::marker::PhantomData,
    };
    seed.deserialize(&mut de)?;
    de.end()
}

fn parse_upstream_rpc_envelopes<F>(text: &str, on_envelope: &mut F) -> Result<(), serde_json::Error>
where
    F: FnMut(UpstreamRpcEnvelope) -> Result<(), ()>,
{
    let mut de = serde_json::Deserializer::from_str(text);
    let seed = EnvelopeStreamSeed::<UpstreamRpcEnvelope, F> {
        on_envelope,
        depth: 0,
        _marker: std::marker::PhantomData,
    };
    seed.deserialize(&mut de)?;
    de.end()
}

struct InFlightEventCollector<'a> {
    recorder: &'a FrameRecorder,
    count: usize,
    bytes: usize,
    pending: PendingRpcEvents,
}

impl<'a> InFlightEventCollector<'a> {
    fn new(recorder: &'a FrameRecorder) -> Self {
        Self {
            recorder,
            count: recorder.in_flight_requests.len(),
            bytes: recorder.total_in_flight_request_bytes,
            pending: PendingRpcEvents::default(),
        }
    }

    fn parse_str(&mut self, text: &str) -> Result<(), InFlightLimitExceeded> {
        let mut limit_err: Option<InFlightLimitExceeded> = None;
        let mut on_envelope = |env: RpcEnvelope| -> Result<(), ()> {
            if let Err(err) = self.visit_envelope(env) {
                limit_err = Some(err);
                return Err(());
            }
            Ok(())
        };
        let res = parse_rpc_envelopes(text, &mut on_envelope);
        if let Some(err) = limit_err {
            return Err(err);
        }
        if res.is_err() {
            self.pending = PendingRpcEvents::default();
        }
        Ok(())
    }

    fn visit_envelope(&mut self, env: RpcEnvelope) -> Result<(), InFlightLimitExceeded> {
        match env.kind.as_deref() {
            Some("Request") => {
                let Some(id) = env.id.and_then(|id| match id {
                    ScalarId::Str(s) if !s.is_empty() => Some(s),
                    _ => None,
                }) else {
                    return Ok(());
                };
                if self.recorder.is_effect_stream_tag(env.tag.as_deref()) {
                    return Ok(());
                }
                if !self.recorder.effect_streams && env.tag.as_deref().is_none_or(str::is_empty) {
                    return Ok(());
                }
                self.record_request(id)
            }
            Some("Interrupt") => {
                if let Some(id) = env.request_id.filter(|id| !id.is_empty()) {
                    self.record_interrupt(&id);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn collect_value(&mut self, value: &Value) -> Result<(), InFlightLimitExceeded> {
        match value {
            Value::Array(batch) => {
                for item in batch {
                    self.collect_value(item)?;
                }
                Ok(())
            }
            Value::Object(_) => match value.get("_tag").and_then(Value::as_str) {
                Some("Request") => {
                    let Some(id) = value
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                    else {
                        return Ok(());
                    };
                    let tag = value.get("tag").and_then(Value::as_str);
                    if self.recorder.is_effect_stream_tag(tag) {
                        return Ok(());
                    }
                    if !self.recorder.effect_streams && tag.is_none_or(str::is_empty) {
                        return Ok(());
                    }
                    self.record_request(id.to_owned())
                }
                Some("Interrupt") => {
                    if let Some(id) = value
                        .get("requestId")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                    {
                        self.record_interrupt(id);
                    }
                    Ok(())
                }
                _ => Ok(()),
            },
            _ => Ok(()),
        }
    }

    fn record_request(&mut self, id: String) -> Result<(), InFlightLimitExceeded> {
        self.pending.had_request = true;
        let already_present = self.pending.added.contains(&id)
            || (self.recorder.in_flight_requests.contains(&id)
                && !self.pending.removed.contains(&id));
        if already_present {
            return Ok(());
        }
        if self.count >= self.recorder.max_in_flight_requests {
            return Err(InFlightLimitExceeded::Count {
                limit: self.recorder.max_in_flight_requests,
            });
        }
        let id_bytes = id.len();
        if self.bytes.saturating_add(id_bytes) > self.recorder.max_in_flight_request_bytes {
            return Err(InFlightLimitExceeded::Bytes {
                limit: self.recorder.max_in_flight_request_bytes,
            });
        }
        self.count += 1;
        self.bytes += id_bytes;
        if !self.pending.removed.remove(&id) {
            self.pending.added.insert(id);
        }
        Ok(())
    }

    fn record_interrupt(&mut self, id: &str) {
        let was_present = self.pending.added.remove(id)
            || (self.recorder.in_flight_requests.contains(id)
                && self.pending.removed.insert(id.to_owned()));
        if was_present {
            self.count = self.count.saturating_sub(1);
            self.bytes = self.bytes.saturating_sub(id.len());
        }
    }
}

fn message_byte_len(msg: &Message) -> usize {
    match msg {
        Message::Text(t) => t.len(),
        Message::Binary(b) => b.len(),
        Message::Ping(p) | Message::Pong(p) => p.len(),
        Message::Close(Some(c)) => c.reason.len() + 2,
        Message::Close(None) => 2,
        Message::Frame(f) => f.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_recorder_records_dedupes_and_clears_by_key() {
        let rec = FrameMatcher::parse("json:type=subscribe").unwrap();
        let unrec = FrameMatcher::parse("json:type=unsubscribe").unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], Some("channel"), 16, 262_144);

        let sub_a = Message::Text(r#"{"type":"subscribe","channel":"alpha"}"#.into());
        let sub_b = Message::Text(r#"{"type":"subscribe","channel":"beta"}"#.into());
        let unsub_a = Message::Text(r#"{"type":"unsubscribe","channel":"alpha"}"#.into());
        let data = Message::Text(r#"{"type":"message","body":"hi"}"#.into());

        assert_eq!(recorder.observe(&sub_a), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub_b), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&data), ObserveOutcome::Ignored);
        assert_eq!(recorder.replay_frames().len(), 2);

        assert_eq!(recorder.observe(&unsub_a), ObserveOutcome::Unrecorded);
        assert_eq!(recorder.replay_frames(), vec![sub_b]);
    }

    #[test]
    fn prefix_matcher_works_without_key_field() {
        let rec = FrameMatcher::parse("prefix:SUB ").unwrap();
        let unrec = FrameMatcher::parse("prefix:UNSUB").unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], None, 16, 262_144);

        let sub = Message::Text("SUB room-1".into());
        let unsub = Message::Text("UNSUB room-1".into());

        assert_eq!(recorder.observe(&sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.replay_frames(), vec![sub]);

        assert_eq!(recorder.observe(&unsub), ObserveOutcome::Unrecorded);
        assert!(recorder.replay_frames().is_empty());
        assert_eq!(recorder.total_recorded_bytes(), 0);
    }

    #[test]
    fn recorder_enforces_total_byte_cap_and_evicts_oldest() {
        let rec = FrameMatcher::parse("json:type=subscribe").unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![], Some("ch"), 256, 80);

        let f1 = Message::Text(r#"{"type":"subscribe","ch":"one","p":"123456"}"#.into()); // 44 bytes
        let f2 = Message::Text(r#"{"type":"subscribe","ch":"two","p":"123456"}"#.into()); // 44 bytes
        assert!(f1.len() <= 80);

        assert_eq!(recorder.observe(&f1), ObserveOutcome::Recorded);
        assert_eq!(recorder.total_recorded_bytes(), f1.len());

        // Adding f2 exceeds 80 bytes so f1 must be evicted to stay within the cap.
        assert_eq!(recorder.observe(&f2), ObserveOutcome::Recorded);
        assert_eq!(recorder.replay_frames(), vec![f2.clone()]);
        assert_eq!(recorder.total_recorded_bytes(), f2.len());
        assert!(recorder.total_recorded_bytes() <= 80);

        // A single frame larger than max_recorded_bytes is rejected and leaves existing entries intact.
        let huge = Message::Text(
            format!(
                r#"{{"type":"subscribe","ch":"big","pad":"{}"}}"#,
                "x".repeat(120)
            )
            .into(),
        );
        assert_eq!(recorder.observe(&huge), ObserveOutcome::Ignored);
        assert_eq!(recorder.replay_frames(), vec![f2]);
    }

    #[test]
    fn recorder_rejects_malformed_json_non_objects_and_missing_keys() {
        let rec = FrameMatcher::parse("json:type=subscribe").unwrap();
        let unrec = FrameMatcher::parse("json:type=unsubscribe").unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], Some("channel"), 16, 4096);

        // Seed one valid subscription.
        let valid = Message::Text(r#"{"type":"subscribe","channel":"alpha"}"#.into());
        assert_eq!(recorder.observe(&valid), ObserveOutcome::Recorded);

        // Malformed JSON is ignored.
        let malformed = Message::Text(r#"{"type":"subscribe","channel":"#.into());
        assert_eq!(recorder.observe(&malformed), ObserveOutcome::Ignored);

        // Non-object JSON (array / primitive) is ignored.
        let array = Message::Text(r#"[{"type":"subscribe","channel":"beta"}]"#.into());
        assert_eq!(recorder.observe(&array), ObserveOutcome::Ignored);
        let scalar = Message::Text(r#""subscribe""#.into());
        assert_eq!(recorder.observe(&scalar), ObserveOutcome::Ignored);

        // Binary frames do not match JSON matchers.
        let binary = Message::Binary(br#"{"type":"subscribe","channel":"beta"}"#.to_vec().into());
        assert_eq!(recorder.observe(&binary), ObserveOutcome::Ignored);

        // Missing or empty key when key_field is configured is ignored (neither records nor wipes).
        let missing_key = Message::Text(r#"{"type":"subscribe"}"#.into());
        assert_eq!(recorder.observe(&missing_key), ObserveOutcome::Ignored);
        let empty_key = Message::Text(r#"{"type":"subscribe","channel":""}"#.into());
        assert_eq!(recorder.observe(&empty_key), ObserveOutcome::Ignored);
        let unsub_missing_key = Message::Text(r#"{"type":"unsubscribe"}"#.into());
        assert_eq!(
            recorder.observe(&unsub_missing_key),
            ObserveOutcome::Ignored
        );

        // Existing valid subscription remains untouched.
        assert_eq!(recorder.replay_frames(), vec![valid]);
    }

    #[test]
    fn matcher_parse_rejects_malformed_specs() {
        assert!(FrameMatcher::parse("").is_err());
        assert!(FrameMatcher::parse("prefix:").is_err());
        assert!(FrameMatcher::parse("json:type").is_err());
        assert!(FrameMatcher::parse("json:=subscribe").is_err());
        assert!(FrameMatcher::parse("json:type=").is_err());
        assert!(FrameMatcher::parse("json:.type=subscribe").is_err());
        assert!(FrameMatcher::parse("json:type.=subscribe").is_err());
        assert!(FrameMatcher::parse("json:a..b=subscribe").is_err());
        assert!(FrameMatcher::parse("json:a.b=subscribe").is_ok());
    }

    #[test]
    fn frame_buffer_enforces_frame_and_byte_limits() {
        let mut buf = FrameBuffer::new(2, 10);
        assert_eq!(buf.push(Message::Text("12345".into())), 0);
        assert_eq!(buf.push(Message::Text("67890".into())), 0);
        assert_eq!(buf.push(Message::Text("abcde".into())), 1);
        assert_eq!(buf.pop_front(), Some(Message::Text("67890".into())));
        assert_eq!(buf.pop_front(), Some(Message::Text("abcde".into())));
        assert!(buf.is_empty());

        // Frame larger than max_bytes is dropped immediately.
        assert_eq!(buf.push(Message::Text("01234567890".into())), 1);
        assert!(buf.is_empty());
    }

    #[test]
    fn global_handover_buffer_budget_shared_and_released_on_pop_clear_drop() {
        let budget = Arc::new(GlobalHandoverBufferBudget::new(16));
        assert_eq!(budget.max_bytes(), 16);
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(budget.available(), 16);

        let mut b1 = FrameBuffer::with_global_budget(8, 16, Arc::clone(&budget));
        let mut b2 = FrameBuffer::with_global_budget(8, 16, Arc::clone(&budget));

        assert_eq!(b1.push(Message::Text("12345678".into())), 0); // 8 bytes
        assert_eq!(budget.used_bytes(), 8);
        assert_eq!(b2.push(Message::Text("abcdefgh".into())), 0); // 8 bytes -> 16 total
        assert_eq!(budget.used_bytes(), 16);
        assert_eq!(budget.available(), 0);

        // Global budget exhausted: pushes on either session drop and do not exceed max_bytes.
        assert_eq!(b1.push(Message::Text("z".into())), 1);
        assert_eq!(b2.push(Message::Text("y".into())), 1);
        assert_eq!(budget.used_bytes(), 16);

        // Popping from b1 frees 8 bytes for b2.
        assert_eq!(b1.pop_front(), Some(Message::Text("12345678".into())));
        assert_eq!(budget.used_bytes(), 8);
        assert_eq!(b2.push(Message::Text("ijkl".into())), 0); // 4 bytes -> 12 total
        assert_eq!(budget.used_bytes(), 12);

        // Clear releases remaining bytes on b2.
        b2.clear();
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(b2.len(), 0);
        assert_eq!(b2.total_bytes(), 0);

        // Drop releases bytes automatically.
        {
            let mut b3 = FrameBuffer::with_global_budget(8, 16, Arc::clone(&budget));
            assert_eq!(b3.push(Message::Text("123456".into())), 0);
            assert_eq!(budget.used_bytes(), 6);
        }
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn global_handover_buffer_budget_caps_256_sessions() {
        let cap = 32 * 1024; // 32 KiB global cap
        let budget = Arc::new(GlobalHandoverBufferBudget::new(cap));
        let mut buffers: Vec<FrameBuffer> = (0..256)
            .map(|_| FrameBuffer::with_global_budget(256, 1_048_576, Arc::clone(&budget)))
            .collect();

        let payload = "x".repeat(1024); // 1 KiB per frame
        let mut total_dropped = 0u64;
        for buf in &mut buffers {
            for _ in 0..4 {
                total_dropped += buf.push(Message::Text(payload.clone().into()));
                assert!(budget.used_bytes() <= cap);
            }
        }

        // Only 32 frames (32 KiB) fit out of 256 * 4 = 1024 frames.
        assert_eq!(budget.used_bytes(), cap);
        assert_eq!(total_dropped, (256 * 4 - 32) as u64);

        let sum_bytes: usize = buffers.iter().map(FrameBuffer::total_bytes).sum();
        assert_eq!(sum_bytes, cap);

        drop(buffers);
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(budget.available(), cap);
    }

    #[test]
    fn app_ping_matcher_supports_exact_json_prefix_and_json_field() {
        let json_literal = AppPingMatcher::parse(r#"{"_tag":"Ping"}"#).unwrap();
        assert!(json_literal.matches(&Message::Text(r#"{"_tag":"Ping"}"#.into())));
        assert!(json_literal.matches(&Message::Text(r#"{ "_tag": "Ping" }"#.into())));
        assert!(!json_literal.matches(&Message::Text(r#"{"_tag":"Ping","id":"1"}"#.into())));
        assert!(!json_literal.matches(&Message::Text(r#"{"_tag":"Pong"}"#.into())));
        assert!(!json_literal.matches(&Message::Binary(br#"{"_tag":"Ping"}"#.to_vec().into())));

        let json_field = AppPingMatcher::parse("json:_tag=Ping").unwrap();
        assert!(json_field.matches(&Message::Text(r#"{"_tag":"Ping"}"#.into())));
        assert!(json_field.matches(&Message::Text(r#"{"_tag":"Ping","seq":42}"#.into())));
        assert!(!json_field.matches(&Message::Text(r#"{"_tag":"Pong"}"#.into())));

        let exact = AppPingMatcher::parse("exact:PING").unwrap();
        assert!(exact.matches(&Message::Text("PING".into())));
        assert!(!exact.matches(&Message::Text("PING!".into())));

        let prefix = AppPingMatcher::parse("prefix:PING").unwrap();
        assert!(prefix.matches(&Message::Text("PING 123".into())));
        assert!(!prefix.matches(&Message::Text("PONG".into())));

        assert!(AppPingMatcher::parse("").is_err());
        assert!(AppPingMatcher::parse("exact:").is_err());
        assert!(AppPingMatcher::parse("prefix:").is_err());
        assert!(AppPingMatcher::parse("json:_tag=").is_err());
        assert!(AppPingMatcher::parse("json:=Ping").is_err());
    }

    #[test]
    fn effect_rpc_in_flight_request_tracking_clears_on_exit_and_interrupt() {
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            16,
            4096,
        );

        let sub = Message::Text(
            r#"{"_tag":"Request","id":"sub-1","tag":"orchestration.subscribeThread","payload":{},"headers":[]}"#
                .into(),
        );
        let cmd_done = Message::Text(
            r#"{"_tag":"Request","id":"cmd-1","tag":"orchestration.dispatchCommand","payload":{},"headers":[]}"#
                .into(),
        );
        let cmd_interrupted = Message::Text(
            r#"{"_tag":"Request","id":"cmd-2","tag":"orchestration.launchThread","payload":{},"headers":[]}"#
                .into(),
        );
        let cmd_orphaned = Message::Text(
            r#"{"_tag":"Request","id":"cmd-3","tag":"orchestration.dispatchCommand","payload":{},"headers":[]}"#
                .into(),
        );

        // Recorded subscriptions are replayable and never tracked as in-flight non-subscriptions.
        assert_eq!(recorder.observe(&sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.track_sent_request(&sub), Ok(false));
        assert_eq!(recorder.in_flight_request_count(), 0);

        for cmd in [&cmd_done, &cmd_interrupted, &cmd_orphaned] {
            assert_eq!(recorder.observe(cmd), ObserveOutcome::Ignored);
            assert_eq!(recorder.track_sent_request(cmd), Ok(true));
        }
        assert_eq!(recorder.in_flight_request_count(), 3);

        // Upstream Exit clears cmd-1 (also works inside array batch).
        recorder.observe_upstream(&Message::Text(
            r#"[{"_tag":"Exit","requestId":"cmd-1","exit":{"_tag":"Success","value":null}}]"#
                .into(),
        ));
        assert_eq!(recorder.in_flight_request_count(), 2);

        // Client Interrupt clears cmd-2 from in-flight tracking, while returning Ignored so the
        // Interrupt still forwards/buffers to upstream.
        let interrupt_cmd2 = Message::Text(r#"{"_tag":"Interrupt","requestId":"cmd-2"}"#.into());
        assert_eq!(recorder.observe(&interrupt_cmd2), ObserveOutcome::Ignored);
        assert_eq!(recorder.in_flight_request_count(), 1);

        // Handover detects only cmd-3 as orphaned.
        assert_eq!(recorder.take_orphaned_requests(), vec!["cmd-3".to_string()]);
        assert_eq!(recorder.in_flight_request_count(), 0);
        assert_eq!(recorder.in_flight_request_bytes(), 0);

        // Non-effect-stream mode still tracks explicit Effect RPC Requests with `tag`.
        let mut generic = FrameRecorder::new(vec![], vec![], None, 16, 4096);
        assert_eq!(generic.observe(&cmd_orphaned), ObserveOutcome::Ignored);
        assert_eq!(generic.track_sent_request(&cmd_orphaned), Ok(true));
        assert_eq!(generic.in_flight_request_count(), 1);
        generic.observe_upstream(&Message::Text(
            r#"{"_tag":"Exit","requestId":"cmd-3","exit":{"_tag":"Success","value":null}}"#.into(),
        ));
        assert_eq!(generic.in_flight_request_count(), 0);
        assert_eq!(generic.in_flight_request_bytes(), 0);
    }

    #[test]
    fn in_flight_request_limits_enforce_count_and_byte_caps() {
        let mut by_count =
            FrameRecorder::new(vec![], vec![], None, 16, 4096).with_in_flight_limits(2, 1024);
        let r1 = Message::Text(r#"{"_tag":"Request","id":"a1","tag":"cmd"}"#.into());
        let r2 = Message::Text(r#"{"_tag":"Request","id":"a2","tag":"cmd"}"#.into());
        let r3 = Message::Text(r#"{"_tag":"Request","id":"a3","tag":"cmd"}"#.into());

        assert_eq!(by_count.check_in_flight_limit(&r1), Ok(()));
        assert_eq!(by_count.track_sent_request(&r1), Ok(true));
        assert_eq!(by_count.check_in_flight_limit(&r2), Ok(()));
        assert_eq!(by_count.track_sent_request(&r2), Ok(true));
        assert_eq!(by_count.in_flight_request_count(), 2);
        assert_eq!(by_count.in_flight_request_bytes(), 4);

        // Third distinct request exceeds count cap (2).
        assert_eq!(
            by_count.check_in_flight_limit(&r3),
            Err(InFlightLimitExceeded::Count { limit: 2 })
        );
        assert_eq!(
            by_count.track_sent_request(&r3),
            Err(InFlightLimitExceeded::Count { limit: 2 })
        );
        assert_eq!(by_count.in_flight_request_count(), 2);

        // Duplicate ID does not exceed cap.
        assert_eq!(by_count.check_in_flight_limit(&r1), Ok(()));
        assert_eq!(by_count.track_sent_request(&r1), Ok(true));

        // Exit frees a slot and bytes.
        by_count.observe_upstream(&Message::Text(
            r#"{"_tag":"Exit","requestId":"a1","exit":{"_tag":"Success","value":null}}"#.into(),
        ));
        assert_eq!(by_count.in_flight_request_count(), 1);
        assert_eq!(by_count.in_flight_request_bytes(), 2);
        assert_eq!(by_count.check_in_flight_limit(&r3), Ok(()));
        assert_eq!(by_count.track_sent_request(&r3), Ok(true));

        // Byte cap enforcement.
        let mut by_bytes =
            FrameRecorder::new(vec![], vec![], None, 16, 4096).with_in_flight_limits(100, 10);
        let b1 = Message::Text(r#"{"_tag":"Request","id":"123456","tag":"cmd"}"#.into()); // 6 bytes
        let b2 = Message::Text(r#"{"_tag":"Request","id":"abcdef","tag":"cmd"}"#.into()); // 6 bytes -> 12 > 10
        assert_eq!(by_bytes.check_in_flight_limit(&b1), Ok(()));
        assert_eq!(by_bytes.track_sent_request(&b1), Ok(true));
        assert_eq!(by_bytes.in_flight_request_bytes(), 6);
        assert_eq!(
            by_bytes.check_in_flight_limit(&b2),
            Err(InFlightLimitExceeded::Bytes { limit: 10 })
        );
        assert_eq!(
            by_bytes.track_sent_request(&b2),
            Err(InFlightLimitExceeded::Bytes { limit: 10 })
        );
        // Interrupt frees the 6 bytes so b2 now fits.
        let int_b1 = Message::Text(r#"{"_tag":"Interrupt","requestId":"123456"}"#.into());
        assert_eq!(by_bytes.track_sent_request(&int_b1), Ok(false));
        assert_eq!(by_bytes.in_flight_request_bytes(), 0);
        assert_eq!(by_bytes.track_sent_request(&b2), Ok(true));
        assert_eq!(by_bytes.in_flight_request_bytes(), 6);
    }

    #[test]
    fn gap_buffered_request_and_interrupt_clears_in_flight_during_flush() {
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:sub").unwrap()],
            vec![],
            None,
            16,
            4096,
        );
        let req = Message::Text(r#"{"_tag":"Request","id":"gap-1","tag":"cmd"}"#.into());
        let intr = Message::Text(r#"{"_tag":"Interrupt","requestId":"gap-1"}"#.into());

        // During disconnect gap, observe runs on both frames before either is sent.
        assert_eq!(recorder.observe(&req), ObserveOutcome::Ignored);
        assert_eq!(recorder.observe(&intr), ObserveOutcome::Ignored);
        assert_eq!(recorder.in_flight_request_count(), 0);

        // During flush, Request is tracked and Interrupt clears it.
        assert_eq!(recorder.track_sent_request(&req), Ok(true));
        assert_eq!(recorder.in_flight_request_count(), 1);
        assert_eq!(recorder.track_sent_request(&intr), Ok(false));
        assert_eq!(recorder.in_flight_request_count(), 0);
        assert_eq!(recorder.in_flight_request_bytes(), 0);

        // Also works when Request and Interrupt arrive in a single JSON batch frame.
        let batch = Message::Text(
            r#"[{"_tag":"Request","id":"gap-2","tag":"cmd"},{"_tag":"Interrupt","requestId":"gap-2"}]"#
                .into(),
        );
        assert_eq!(recorder.track_sent_request(&batch), Ok(true));
        assert_eq!(recorder.in_flight_request_count(), 0);
        assert_eq!(recorder.in_flight_request_bytes(), 0);
    }

    #[test]
    fn four_mib_request_with_many_small_objects_tracks_id_without_memory_spike() {
        #[cfg(target_os = "linux")]
        fn read_vm_rss_bytes() -> Option<u64> {
            let status = std::fs::read_to_string("/proc/self/status").ok()?;
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                    return Some(kb * 1024);
                }
            }
            None
        }

        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            16,
            262_144,
        );

        // Build a ~4 MiB Request frame whose payload is an array of ~500,000 tiny objects `{"a":0}`.
        // Parsing this into `serde_json::Value` allocates ~384 MiB of DOM nodes; typed streaming
        // deserialization skips `payload` in O(1) memory.
        let count = 500_000usize;
        let mut req_json = String::with_capacity(count * 8 + 128);
        req_json.push_str(
            r#"{"_tag":"Request","id":"big-req-1","tag":"orchestration.dispatchCommand","payload":["#,
        );
        for i in 0..count {
            if i > 0 {
                req_json.push(',');
            }
            req_json.push_str(r#"{"a":0}"#);
        }
        req_json.push_str(r#"],"headers":[]}"#);
        assert!(req_json.len() >= 4_000_000);
        let req_msg = Message::Text(req_json.into());

        #[cfg(target_os = "linux")]
        let rss_before = read_vm_rss_bytes();

        let (outcome, pending) = recorder.observe_and_prepare(&req_msg).unwrap();
        assert_eq!(outcome, ObserveOutcome::Ignored);
        assert!(pending.has_request());
        assert_eq!(recorder.commit_sent_request(&pending), Ok(true));
        assert_eq!(recorder.in_flight_request_count(), 1);

        #[cfg(target_os = "linux")]
        if let (Some(before), Some(after)) = (rss_before, read_vm_rss_bytes()) {
            assert!(
                after.saturating_sub(before) < 64 * 1024 * 1024,
                "RSS spiked by {} bytes while parsing 4 MiB Request frame",
                after.saturating_sub(before)
            );
        }

        // A ~4 MiB Exit frame with many small objects also clears in-flight tracking without DOM allocation.
        let mut exit_json = String::with_capacity(count * 8 + 128);
        exit_json.push_str(
            r#"{"_tag":"Exit","requestId":"big-req-1","exit":{"_tag":"Success","value":["#,
        );
        for i in 0..count {
            if i > 0 {
                exit_json.push(',');
            }
            exit_json.push_str(r#"{"a":0}"#);
        }
        exit_json.push_str(r#"]}}"#);
        assert!(exit_json.len() >= 4_000_000);
        recorder.observe_upstream(&Message::Text(exit_json.into()));
        assert_eq!(recorder.in_flight_request_count(), 0);

        // Oversized batch stops collecting immediately once the in-flight count limit is exceeded.
        let mut limited =
            FrameRecorder::new(vec![], vec![], None, 16, 4096).with_in_flight_limits(2, 1024);
        let mut batch = String::from("[");
        for i in 0..5_000 {
            if i > 0 {
                batch.push(',');
            }
            batch.push_str(&format!(r#"{{"_tag":"Request","id":"r{i}","tag":"cmd"}}"#));
        }
        batch.push(']');
        let batch_msg = Message::Text(batch.into());
        assert_eq!(
            limited.observe_and_prepare(&batch_msg),
            Err(InFlightLimitExceeded::Count { limit: 2 })
        );
        assert_eq!(limited.in_flight_request_count(), 0);
    }

    #[test]
    fn prefix_matcher_with_id_key_preserves_scalar_ids() {
        let rec = FrameMatcher::parse(r#"prefix:{"type":"subscribe""#).unwrap();
        let unrec = FrameMatcher::parse(r#"prefix:{"type":"unsubscribe""#).unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], Some("id"), 16, 4096);
        assert!(recorder.uses_only_rpc_envelope());

        let sub_str = Message::Text(r#"{"type":"subscribe","id":"1"}"#.into());
        let sub_num = Message::Text(r#"{"type":"subscribe","id":2}"#.into());
        let sub_bool = Message::Text(r#"{"type":"subscribe","id":true}"#.into());

        assert_eq!(recorder.observe(&sub_str), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub_num), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub_bool), ObserveOutcome::Recorded);
        assert_eq!(recorder.entries.len(), 3);
        assert_eq!(
            recorder.replay_frames(),
            vec![sub_str.clone(), sub_num.clone(), sub_bool.clone()]
        );

        let unsub_num = Message::Text(r#"{"type":"unsubscribe","id":2}"#.into());
        let unsub_bool = Message::Text(r#"{"type":"unsubscribe","id":true}"#.into());
        assert_eq!(recorder.observe(&unsub_num), ObserveOutcome::Unrecorded);
        assert_eq!(recorder.observe(&unsub_bool), ObserveOutcome::Unrecorded);
        assert_eq!(recorder.replay_frames(), vec![sub_str]);
    }

    #[test]
    fn frame_buffer_and_recorder_detach_bytes_slices() {
        let backing_len = 4 * 1024 * 1024;
        let mut raw = vec![b'x'; backing_len];
        let text_slice = br#"{"type":"sub"}"#;
        raw[..text_slice.len()].copy_from_slice(text_slice);
        let backing = tokio_tungstenite::tungstenite::Bytes::from(raw);
        let backing_start = backing.as_ptr() as usize;
        let backing_end = backing_start + backing_len;

        let text_bytes = backing.slice(..text_slice.len());
        let text_utf8 = tokio_tungstenite::tungstenite::Utf8Bytes::try_from(text_bytes).unwrap();
        let text_msg = Message::Text(text_utf8);
        let bin_msg = Message::Binary(backing.slice(100..108));

        let mut buf = FrameBuffer::new(4, 1024);
        assert_eq!(buf.push(text_msg.clone()), 0);
        assert_eq!(buf.push(bin_msg.clone()), 0);

        match buf.pop_front().unwrap() {
            Message::Text(t) => {
                let ptr = t.as_bytes().as_ptr() as usize;
                assert!(
                    ptr < backing_start || ptr >= backing_end,
                    "FrameBuffer Text frame still points into 4 MiB backing buffer"
                );
                assert_eq!(t.as_str(), r#"{"type":"sub"}"#);
            }
            other => panic!("expected Text, got {other:?}"),
        }
        match buf.pop_front().unwrap() {
            Message::Binary(b) => {
                let ptr = b.as_ptr() as usize;
                assert!(
                    ptr < backing_start || ptr >= backing_end,
                    "FrameBuffer Binary frame still points into 4 MiB backing buffer"
                );
                assert_eq!(b.as_ref(), b"xxxxxxxx");
            }
            other => panic!("expected Binary, got {other:?}"),
        }

        let rec = FrameMatcher::parse(r#"prefix:{"type":"sub""#).unwrap();
        let mut recorder = FrameRecorder::new(vec![rec], vec![], None, 8, 1024);
        assert_eq!(recorder.observe(&text_msg), ObserveOutcome::Recorded);
        match recorder.replay_frames().pop().unwrap() {
            Message::Text(t) => {
                let ptr = t.as_bytes().as_ptr() as usize;
                assert!(
                    ptr < backing_start || ptr >= backing_end,
                    "FrameRecorder Text frame still points into 4 MiB backing buffer"
                );
                assert_eq!(t.as_str(), r#"{"type":"sub"}"#);
            }
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn f26_splice_thread_cursor_updates_without_dom_parsing_and_handles_large_subs() {
        // Insert afterSequence into payload without one (with escaped quotes and nested objects).
        let raw_insert = r#"{"_tag":"Request","id":"7","tag":"orchestration.subscribeThread","payload":{"threadId":"t-\"1\"","meta":{"nested":"}"}}}"#;
        let spliced = splice_thread_cursor_json(raw_insert, 42).unwrap();
        let parsed: Value = serde_json::from_str(&spliced).unwrap();
        assert_eq!(parsed["payload"]["afterSequence"], 42);
        assert_eq!(parsed["payload"]["threadId"], "t-\"1\"");
        assert_eq!(parsed["payload"]["meta"]["nested"], "}");

        // Replace existing afterSequence in place.
        let raw_replace = r#"{"_tag":"Request","id":"7","tag":"orchestration.subscribeThread","payload":{"threadId":"t-1","afterSequence":10}}"#;
        let replaced = splice_thread_cursor_json(raw_replace, 999).unwrap();
        let parsed2: Value = serde_json::from_str(&replaced).unwrap();
        assert_eq!(parsed2["payload"]["afterSequence"], 999);

        // Insert into empty payload object `{}`.
        let raw_empty =
            r#"{"_tag":"Request","id":"8","tag":"orchestration.subscribeThread","payload":{}}"#;
        let spliced_empty = splice_thread_cursor_json(raw_empty, 5).unwrap();
        let parsed3: Value = serde_json::from_str(&spliced_empty).unwrap();
        assert_eq!(parsed3["payload"]["afterSequence"], 5);

        // Large ~200 KiB recorded subscription updated across 100 chunks: cursor advances O(1)
        // per chunk and splices lazily on replay_frames() while keeping total_recorded_bytes exact.
        let pad = "x".repeat(200_000);
        let big_sub = Message::Text(
            format!(
                r#"{{"_tag":"Request","id":"big-1","tag":"orchestration.subscribeThread","payload":{{"threadId":"t-big","pad":"{pad}"}}}}"#
            )
            .into(),
        );
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            16,
            262_144,
        );
        assert_eq!(recorder.observe(&big_sub), ObserveOutcome::Recorded);
        for seq in 1..=100u64 {
            let chunk = Message::Text(
                format!(
                    r#"{{"_tag":"Chunk","requestId":"big-1","values":[{{"kind":"event","sequence":{seq}}}]}}"#
                )
                .into(),
            );
            recorder.observe_upstream(&chunk);
        }
        let replayed = recorder.replay_frames();
        assert_eq!(replayed.len(), 1);
        assert_eq!(
            recorder.total_recorded_bytes(),
            replayed.iter().map(Message::len).sum::<usize>()
        );
        let replayed_json: Value = serde_json::from_str(replayed[0].to_text().unwrap()).unwrap();
        assert_eq!(replayed_json["payload"]["afterSequence"], 100);
    }

    #[test]
    fn f27_exit_frame_over_256kib_clears_subscription_and_eviction_increments_counter() {
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            2,
            262_144,
        );
        let sub1 = Message::Text(
            r#"{"_tag":"Request","id":"sub-1","tag":"orchestration.subscribeThread","payload":{"threadId":"t1"}}"#.into(),
        );
        let sub2 = Message::Text(
            r#"{"_tag":"Request","id":"sub-2","tag":"orchestration.subscribeThread","payload":{"threadId":"t2"}}"#.into(),
        );
        let sub3 = Message::Text(
            r#"{"_tag":"Request","id":"sub-3","tag":"orchestration.subscribeThread","payload":{"threadId":"t3"}}"#.into(),
        );
        assert_eq!(recorder.observe(&sub1), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub2), ObserveOutcome::Recorded);
        assert_eq!(recorder.take_evicted_count(), 0);

        // Recording a 3rd subscription with max_recorded=2 evicts sub-1 and increments counter.
        assert_eq!(recorder.observe(&sub3), ObserveOutcome::Recorded);
        assert_eq!(recorder.take_evicted_count(), 1);
        assert_eq!(recorder.take_evicted_count(), 0);

        // An Exit frame > 256 KiB must still clear sub-2 from the recorder.
        let huge_payload = "z".repeat(300_000);
        let huge_exit = Message::Text(
            format!(
                r#"{{"_tag":"Exit","requestId":"sub-2","exit":{{"_tag":"Success","value":"{huge_payload}"}}}}"#
            )
            .into(),
        );
        assert!(huge_exit.len() > 262_144);
        recorder.observe_upstream(&huge_exit);

        let replayed = recorder.replay_frames();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0], sub3);
    }

    #[test]
    fn f32_frame_matcher_rejects_unknown_schemes() {
        for bad in [
            "jsn:type=subscribe",
            "plain-prefix-without-scheme",
            "unknown:foo",
            "prefix:",
            "json:noequals",
            "effect-stream:",
        ] {
            assert!(
                FrameMatcher::parse(bad).is_err(),
                "expected {bad:?} to be rejected by FrameMatcher::parse"
            );
        }
    }

    #[test]
    fn h3_cancelled_replacement_subscription_during_handover_does_not_resurrect() {
        // Generic keyed subscription: pre-gap S1, gap replacement S2, gap cancel U -> neither replays.
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("json:type=sub").unwrap()],
            vec![FrameMatcher::parse("json:type=unsub").unwrap()],
            Some("id"),
            16,
            4096,
        );
        let budget = Arc::new(GlobalHandoverBufferBudget::new(4096));
        let mut buffer = FrameBuffer::with_global_budget(16, 4096, Arc::clone(&budget));

        let s1 = Message::Text(r#"{"type":"sub","id":"k1","v":1}"#.into());
        let s2 = Message::Text(r#"{"type":"sub","id":"k1","v":2}"#.into());
        let cmd = Message::Text(r#"{"type":"cmd","v":1}"#.into());
        let cancel = Message::Text(r#"{"type":"unsub","id":"k1"}"#.into());

        assert_eq!(recorder.observe(&s1), ObserveOutcome::Recorded);
        assert_eq!(
            buffer.push_checked(cmd.clone()),
            BufferPushOutcome::Buffered
        );
        assert_eq!(buffer.push_checked(s2), BufferPushOutcome::Buffered);

        assert!(recorder.observe_unrecord_with_buffer(&cancel, &mut buffer));
        assert!(recorder.replay_frames().is_empty());
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.pop_front(), Some(cmd));
        assert_eq!(budget.used_bytes(), 0);

        // Effect RPC stream: pre-gap stream S1, gap replacement S2 with same id, gap Interrupt -> neither replays.
        let mut rpc_rec = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            16,
            4096,
        );
        let rpc_s1 = Message::Text(
            r#"{"_tag":"Request","id":"st-1","tag":"orchestration.subscribeThread","payload":{"threadId":"t1"}}"#.into(),
        );
        let rpc_s2 = Message::Text(
            r#"{"_tag":"Request","id":"st-1","tag":"orchestration.subscribeThread","payload":{"threadId":"t2"}}"#.into(),
        );
        let rpc_cancel = Message::Text(r#"{"_tag":"Interrupt","requestId":"st-1"}"#.into());
        assert_eq!(rpc_rec.observe(&rpc_s1), ObserveOutcome::Recorded);
        assert_eq!(buffer.push_checked(rpc_s2), BufferPushOutcome::Buffered);
        assert!(rpc_rec.observe_unrecord_with_buffer(&rpc_cancel, &mut buffer));
        assert!(rpc_rec.replay_frames().is_empty());
        assert!(buffer.is_empty());
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn m5_escaped_json_method_names_advance_cursor_and_full_recorder_never_replays_stale_cursor() {
        // Escaped JSON method name (`\u0073` = 's') must still be detected for cursor tracking.
        let sub_escaped = Message::Text(
            r#"{"_tag":"Request","id":"esc-1","tag":"orchestration.\u0073ubscribeThread","payload":{"threadId":"t1"}}"#.into(),
        );
        let exact_budget = message_byte_len(&sub_escaped);
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("effect-stream:orchestration.subscribeThread").unwrap()],
            vec![],
            None,
            8,
            exact_budget, // Recorder is completely full after recording `sub_escaped`.
        );
        assert_eq!(recorder.observe(&sub_escaped), ObserveOutcome::Recorded);
        assert_eq!(recorder.total_recorded_bytes(), exact_budget);

        // Escaped upstream `_tag` ("Chun\u006b") must still advance the cursor.
        let chunk_escaped = Message::Text(
            r#"{"_tag":"Chun\u006b","requestId":"esc-1","values":[{"kind":"event","sequence":42}]}"#
                .into(),
        );
        recorder.observe_upstream(&chunk_escaped);

        // Even though recorder is at max_recorded_bytes, replay_frames() MUST emit afterSequence:42
        // instead of silently replaying the stale cursor.
        let replayed = recorder.replay_frames();
        assert_eq!(replayed.len(), 1);
        let Message::Text(replayed_text) = &replayed[0] else {
            panic!("expected text frame");
        };
        let parsed: Value = serde_json::from_str(replayed_text).unwrap();
        assert_eq!(parsed["payload"]["afterSequence"], Value::from(42));
        assert!(recorder.total_recorded_bytes() <= exact_budget);

        // Subsequent advance to 99 must also be reflected on the next replay.
        let chunk_99 = Message::Text(
            r#"{"_tag":"Chunk","requestId":"esc-1","values":[{"kind":"event","sequence":99}]}"#
                .into(),
        );
        recorder.observe_upstream(&chunk_99);
        let replayed2 = recorder.replay_frames();
        let Message::Text(replayed_text2) = &replayed2[0] else {
            panic!("expected text frame");
        };
        let parsed2: Value = serde_json::from_str(replayed_text2).unwrap();
        assert_eq!(parsed2["payload"]["afterSequence"], Value::from(99));
    }

    #[test]
    fn l2_generic_recorder_distinguishes_numeric_and_string_keys() {
        let mut recorder = FrameRecorder::new(
            vec![FrameMatcher::parse("json:type=sub").unwrap()],
            vec![FrameMatcher::parse("json:type=unsub").unwrap()],
            Some("id"),
            16,
            4096,
        );
        let num_sub = Message::Text(r#"{"type":"sub","id":1,"kind":"num"}"#.into());
        let str_sub = Message::Text(r#"{"type":"sub","id":"1","kind":"str"}"#.into());
        assert_eq!(recorder.observe(&num_sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&str_sub), ObserveOutcome::Recorded);
        assert_eq!(
            recorder.replay_frames(),
            vec![num_sub.clone(), str_sub.clone()]
        );

        // Unsubscribing numeric id 1 must NOT remove string id "1".
        let num_unsub = Message::Text(r#"{"type":"unsub","id":1}"#.into());
        assert_eq!(recorder.observe(&num_unsub), ObserveOutcome::Unrecorded);
        assert_eq!(recorder.replay_frames(), vec![str_sub]);
    }
}
