use serde_json::Value;
use std::collections::{BTreeSet, VecDeque};
use tokio_tungstenite::tungstenite::Message;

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
        Ok(Self::Prefix(trimmed.to_string()))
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

const DEFAULT_MAX_IN_FLIGHT_REQUESTS: usize = 1024;
const DEFAULT_MAX_IN_FLIGHT_REQUEST_BYTES: usize = 262_144;

#[derive(Debug, Clone)]
struct RecordedEntry {
    key: Option<String>,
    message: Message,
    size: usize,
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
                .any(|entry| entry.key.as_deref() == Some(id))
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
        let events = extract_effect_rpc_events(msg, self.effect_streams);
        if events.is_empty() {
            return Ok(());
        }
        let mut count = self.in_flight_requests.len();
        let mut bytes = self.total_in_flight_request_bytes;
        let mut added = BTreeSet::<&str>::new();
        let mut removed = BTreeSet::<&str>::new();

        for event in &events {
            match event {
                RpcClientEvent::Request(id) => {
                    let id_str = id.as_str();
                    if self.is_recorded_effect_stream_id(id_str) {
                        continue;
                    }
                    let already_present = added.contains(id_str)
                        || (self.in_flight_requests.contains(id_str) && !removed.contains(id_str));
                    if already_present {
                        continue;
                    }
                    if count >= self.max_in_flight_requests {
                        return Err(InFlightLimitExceeded::Count {
                            limit: self.max_in_flight_requests,
                        });
                    }
                    if bytes.saturating_add(id_str.len()) > self.max_in_flight_request_bytes {
                        return Err(InFlightLimitExceeded::Bytes {
                            limit: self.max_in_flight_request_bytes,
                        });
                    }
                    count += 1;
                    bytes += id_str.len();
                    removed.remove(id_str);
                    added.insert(id_str);
                }
                RpcClientEvent::Interrupt(id) => {
                    let id_str = id.as_str();
                    let was_present = added.remove(id_str)
                        || (self.in_flight_requests.contains(id_str) && removed.insert(id_str));
                    if was_present {
                        count = count.saturating_sub(1);
                        bytes = bytes.saturating_sub(id_str.len());
                    }
                }
            }
        }
        Ok(())
    }

    /// Updates in-flight tracking for a client RPC frame (`Request` adds, `Interrupt` clears).
    /// Returns `Ok(true)` if the frame carried at least one non-subscription `Request`.
    pub fn track_sent_request(&mut self, msg: &Message) -> Result<bool, InFlightLimitExceeded> {
        let events = extract_effect_rpc_events(msg, self.effect_streams);
        let mut had_request = false;
        for event in events {
            match event {
                RpcClientEvent::Request(id) => {
                    if self.is_recorded_effect_stream_id(&id) {
                        continue;
                    }
                    self.insert_in_flight(id)?;
                    had_request = true;
                }
                RpcClientEvent::Interrupt(id) => {
                    self.remove_in_flight(&id);
                }
            }
        }
        Ok(had_request)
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
        if !text.contains("\"_tag\"") || !text.contains("\"Interrupt\"") {
            return;
        }
        if let Ok(value) = serde_json::from_str::<Value>(text) {
            self.clear_in_flight_interrupts(&value);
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
    fn forget_rpc(&mut self, frame: &Value, kind: &str) -> bool {
        if frame.get("_tag").and_then(Value::as_str) != Some(kind) {
            return false;
        }
        let Some(id) = frame.get("requestId").and_then(Value::as_str) else {
            return false;
        };
        let before = self.entries.len();
        self.retain_entries(|entry| entry.key.as_deref() != Some(id));
        before != self.entries.len()
    }

    /// Called for server frames on the same connection as the recorded requests.
    pub fn observe_upstream(&mut self, msg: &Message) {
        if (!self.effect_streams || self.entries.is_empty()) && self.in_flight_requests.is_empty() {
            return;
        }
        let Message::Text(text) = msg else {
            return;
        };
        if !text.contains("\"_tag\"") {
            return;
        }
        if let Ok(frame) = serde_json::from_str::<Value>(text) {
            match frame {
                Value::Array(batch) => {
                    for part in &batch {
                        self.observe_rpc(part);
                    }
                }
                _ => self.observe_rpc(&frame),
            }
        }
    }

    fn observe_rpc(&mut self, frame: &Value) {
        if frame.get("_tag").and_then(Value::as_str) == Some("Exit") {
            if let Some(id) = frame.get("requestId").and_then(Value::as_str) {
                self.remove_in_flight(id);
                if self.effect_streams {
                    self.retain_entries(|entry| entry.key.as_deref() != Some(id));
                }
            }
            return;
        }
        if !self.effect_streams || self.entries.is_empty() || frame["_tag"] != "Chunk" {
            return;
        }
        let Some(id) = frame["requestId"].as_str() else {
            return;
        };
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.key.as_deref() == Some(id))
        else {
            return;
        };
        // Only the thread subscription uses this cursor. Nested sequences
        // in the projection or event payload belong to other timelines.
        let Some(values) = frame["values"].as_array() else {
            return;
        };
        let Some(sequence) = values
            .iter()
            .filter_map(|update| match update["kind"].as_str()? {
                "snapshot" => update["snapshotSequence"].as_u64(),
                "event" => update["sequence"].as_u64(),
                _ => None,
            })
            .max()
        else {
            return;
        };
        if let Message::Text(request) = &entry.message
            && let Ok(mut rpc) = serde_json::from_str::<Value>(request)
            && rpc["tag"] == "orchestration.subscribeThread"
            && rpc["payload"]["threadId"].is_string()
            && rpc["payload"]["afterSequence"]
                .as_u64()
                .is_none_or(|n| n < sequence)
        {
            rpc["payload"]["afterSequence"] = Value::from(sequence);
            let updated = rpc.to_string();
            let total = self.total_recorded_bytes - entry.size + updated.len();
            if total <= self.max_recorded_bytes {
                self.total_recorded_bytes = total;
                entry.size = updated.len();
                entry.message = Message::Text(updated.into());
            }
        }
    }

    pub fn observe(&mut self, msg: &Message) -> ObserveOutcome {
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return ObserveOutcome::Ignored;
        }
        if self.record_matchers.is_empty() && self.unrecord_matchers.is_empty() {
            self.clear_in_flight_interrupts_in_msg(msg);
            return ObserveOutcome::Ignored;
        }

        let size = message_byte_len(msg);
        // Reject oversized frames before JSON parsing so a huge frame cannot cause
        // unbounded parser allocations or memory spikes.
        if self.max_recorded_bytes == 0 || size > self.max_recorded_bytes {
            self.clear_in_flight_interrupts_in_msg(msg);
            return ObserveOutcome::Ignored;
        }

        let has_json_matcher = self
            .record_matchers
            .iter()
            .chain(self.unrecord_matchers.iter())
            .any(|m| matches!(m, FrameMatcher::JsonField { .. }));
        let needs_json = self.key_path.is_some() || has_json_matcher;

        let parsed_json = if needs_json {
            match msg {
                Message::Text(text) => serde_json::from_str::<Value>(text)
                    .ok()
                    .filter(|v| v.is_object()),
                _ => None,
            }
        } else {
            None
        };

        if let Some(frame) = parsed_json.as_ref() {
            self.clear_in_flight_interrupts(frame);
        } else {
            self.clear_in_flight_interrupts_in_msg(msg);
        }

        if self.effect_streams
            && parsed_json
                .as_ref()
                .is_some_and(|frame| self.forget_rpc(frame, "Interrupt"))
        {
            return ObserveOutcome::Unrecorded;
        }
        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json.as_ref()))
        {
            if let Some(key) = self.extract_key(parsed_json.as_ref()) {
                self.retain_entries(|entry| entry.key.as_deref() != Some(key.as_str()));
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
            .any(|m| m.matches(msg, parsed_json.as_ref()))
        {
            let key = self.extract_key(parsed_json.as_ref());
            if self.key_path.is_some() && key.is_none() {
                // Reject subscription frames that do not carry a valid key when key-based
                // deduplication is configured.
                return ObserveOutcome::Ignored;
            }
            if let Some(ref k) = key {
                self.remove_in_flight(k);
                self.retain_entries(|entry| entry.key.as_deref() != Some(k.as_str()));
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
            }
            self.total_recorded_bytes += size;
            self.entries.push(RecordedEntry {
                key,
                message: msg.clone(),
                size,
            });
            return ObserveOutcome::Recorded;
        }

        ObserveOutcome::Ignored
    }

    pub fn replay_frames(&self) -> Vec<Message> {
        self.entries.iter().map(|e| e.message.clone()).collect()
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

    fn extract_key(&self, parsed_json: Option<&Value>) -> Option<String> {
        let path = self.key_path.as_ref()?;
        let root = parsed_json?;
        if !root.is_object() {
            return None;
        }
        let val = lookup_json_path(root, path)?;
        match val {
            Value::String(s) if !s.is_empty() => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            Value::Bool(b) => Some(b.to_string()),
            _ => None,
        }
    }
}

/// Bounded queue for client frames received while upstream is reconnecting.
#[derive(Debug)]
pub struct FrameBuffer {
    max_frames: usize,
    max_bytes: usize,
    total_bytes: usize,
    frames: VecDeque<(Message, usize)>,
}

impl FrameBuffer {
    pub fn new(max_frames: usize, max_bytes: usize) -> Self {
        Self {
            max_frames,
            max_bytes,
            total_bytes: 0,
            frames: VecDeque::new(),
        }
    }

    /// Pushes a frame into the buffer. Returns the number of dropped frames.
    pub fn push(&mut self, msg: Message) -> u64 {
        let size = message_byte_len(&msg);
        if self.max_frames == 0 || size > self.max_bytes {
            return 1;
        }

        let mut dropped = 0u64;
        while self.frames.len() >= self.max_frames || self.total_bytes + size > self.max_bytes {
            if let Some((_, old_size)) = self.frames.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(old_size);
                dropped += 1;
            } else {
                break;
            }
        }

        self.total_bytes += size;
        self.frames.push_back((msg, size));
        dropped
    }

    pub fn pop_front(&mut self) -> Option<Message> {
        let (msg, size) = self.frames.pop_front()?;
        self.total_bytes = self.total_bytes.saturating_sub(size);
        Some(msg)
    }

    pub fn push_front(&mut self, msg: Message) {
        let size = message_byte_len(&msg);
        self.total_bytes += size;
        self.frames.push_front((msg, size));
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }
}

enum RpcClientEvent {
    Request(String),
    Interrupt(String),
}

fn extract_effect_rpc_events(msg: &Message, effect_streams: bool) -> Vec<RpcClientEvent> {
    let Message::Text(text) = msg else {
        return Vec::new();
    };
    if !text.contains("\"_tag\"")
        || (!text.contains("\"Request\"") && !text.contains("\"Interrupt\""))
    {
        return Vec::new();
    }
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    collect_effect_rpc_events(&value, effect_streams, &mut out);
    out
}

fn collect_effect_rpc_events(value: &Value, effect_streams: bool, out: &mut Vec<RpcClientEvent>) {
    match value {
        Value::Array(batch) => {
            for item in batch {
                collect_effect_rpc_events(item, effect_streams, out);
            }
        }
        Value::Object(_) => match value.get("_tag").and_then(Value::as_str) {
            Some("Request") => {
                let Some(id) = value
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                else {
                    return;
                };
                if !effect_streams
                    && value
                        .get("tag")
                        .and_then(Value::as_str)
                        .is_none_or(str::is_empty)
                {
                    return;
                }
                out.push(RpcClientEvent::Request(id.to_string()));
            }
            Some("Interrupt") => {
                if let Some(id) = value
                    .get("requestId")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    out.push(RpcClientEvent::Interrupt(id.to_string()));
                }
            }
            _ => {}
        },
        _ => {}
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
}
