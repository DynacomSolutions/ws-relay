use serde_json::Value;
use std::collections::VecDeque;
use tokio_tungstenite::tungstenite::Message;

/// Generic frame matcher supporting prefix and JSON field equality rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameMatcher {
    Prefix(String),
    JsonField { path: Vec<String>, expected: String },
}

impl FrameMatcher {
    pub fn parse(spec: &str) -> Result<Self, String> {
        let trimmed = spec.trim();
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
            let path: Vec<String> = raw_path
                .split('.')
                .filter(|seg| !seg.is_empty())
                .map(ToString::to_string)
                .collect();
            if path.is_empty() {
                return Err(format!("json matcher path cannot be empty: '{spec}'"));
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
            Self::Prefix(prefix) => match msg {
                Message::Text(text) => text.starts_with(prefix.as_str()),
                Message::Binary(bytes) => bytes.starts_with(prefix.as_bytes()),
                _ => false,
            },
            Self::JsonField { path, expected } => {
                let Some(root) = parsed_json else {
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

/// Outcome of observing a client frame in the recorder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObserveOutcome {
    Recorded,
    Unrecorded,
    Ignored,
}

#[derive(Debug, Clone)]
struct RecordedEntry {
    key: Option<String>,
    message: Message,
}

/// Records subscribe frames for replay after an upstream reconnect.
#[derive(Debug)]
pub struct FrameRecorder {
    record_matchers: Vec<FrameMatcher>,
    unrecord_matchers: Vec<FrameMatcher>,
    key_path: Option<Vec<String>>,
    max_recorded: usize,
    entries: Vec<RecordedEntry>,
}

impl FrameRecorder {
    pub fn new(
        record_matchers: Vec<FrameMatcher>,
        unrecord_matchers: Vec<FrameMatcher>,
        key_field: Option<&str>,
        max_recorded: usize,
    ) -> Self {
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
            max_recorded: max_recorded.max(1),
            entries: Vec::new(),
        }
    }

    pub fn observe(&mut self, msg: &Message) -> ObserveOutcome {
        if self.record_matchers.is_empty() && self.unrecord_matchers.is_empty() {
            return ObserveOutcome::Ignored;
        }
        if !matches!(msg, Message::Text(_) | Message::Binary(_)) {
            return ObserveOutcome::Ignored;
        }

        let needs_json = self.key_path.is_some()
            || self
                .record_matchers
                .iter()
                .chain(self.unrecord_matchers.iter())
                .any(|m| matches!(m, FrameMatcher::JsonField { .. }));

        let parsed_json = if needs_json {
            match msg {
                Message::Text(text) => serde_json::from_str::<Value>(text).ok(),
                _ => None,
            }
        } else {
            None
        };

        if self
            .unrecord_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json.as_ref()))
        {
            if let Some(key) = self.extract_key(parsed_json.as_ref()) {
                self.entries
                    .retain(|entry| entry.key.as_deref() != Some(key.as_str()));
            } else {
                self.entries.clear();
            }
            return ObserveOutcome::Unrecorded;
        }

        if self
            .record_matchers
            .iter()
            .any(|m| m.matches(msg, parsed_json.as_ref()))
        {
            let key = self.extract_key(parsed_json.as_ref());
            if let Some(ref k) = key {
                self.entries
                    .retain(|entry| entry.key.as_deref() != Some(k.as_str()));
            } else {
                self.entries.retain(|entry| entry.message != *msg);
            }
            if self.entries.len() >= self.max_recorded {
                self.entries.remove(0);
            }
            self.entries.push(RecordedEntry {
                key,
                message: msg.clone(),
            });
            return ObserveOutcome::Recorded;
        }

        ObserveOutcome::Ignored
    }

    pub fn replay_frames(&self) -> Vec<Message> {
        self.entries.iter().map(|e| e.message.clone()).collect()
    }

    fn extract_key(&self, parsed_json: Option<&Value>) -> Option<String> {
        let path = self.key_path.as_ref()?;
        let root = parsed_json?;
        let val = lookup_json_path(root, path)?;
        match val {
            Value::String(s) => Some(s.clone()),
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
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], Some("channel"), 16);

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
        let mut recorder = FrameRecorder::new(vec![rec], vec![unrec], None, 16);

        let sub = Message::Text("SUB room-1".into());
        let unsub = Message::Text("UNSUB room-1".into());

        assert_eq!(recorder.observe(&sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.observe(&sub), ObserveOutcome::Recorded);
        assert_eq!(recorder.replay_frames(), vec![sub]);

        assert_eq!(recorder.observe(&unsub), ObserveOutcome::Unrecorded);
        assert!(recorder.replay_frames().is_empty());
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
}
