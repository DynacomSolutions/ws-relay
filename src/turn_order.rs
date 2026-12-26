use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

/// Validated configuration for the opt-in turn-ordering and monotonic-timestamp normalizer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnOrderConfig {
    pub hold_timeout: Duration,
    pub max_buffered_frames: usize,
    pub max_buffered_bytes: usize,
    pub max_turns: usize,
}

impl Default for TurnOrderConfig {
    fn default() -> Self {
        Self {
            hold_timeout: Duration::from_millis(150),
            max_buffered_frames: 64,
            max_buffered_bytes: 1_048_576,
            max_turns: 64,
        }
    }
}

/// Per-call counters returned by [`TurnOrderNormalizer`] for Prometheus reporting.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NormalizerStats {
    pub reordered: u64,
    pub timestamps_adjusted: u64,
    pub timeout_flushes: u64,
    pub overflow_flushes: u64,
}

impl NormalizerStats {
    fn merge(&mut self, other: Self) {
        self.reordered += other.reordered;
        self.timestamps_adjusted += other.timestamps_adjusted;
        self.timeout_flushes += other.timeout_flushes;
        self.overflow_flushes += other.overflow_flushes;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TurnKey {
    stream_id: Option<String>,
    turn_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MessageRole {
    User,
    Assistant,
}

#[derive(Debug, Clone)]
struct ItemMeta {
    role: MessageRole,
    turn_id: String,
}

struct PendingFrame {
    message: Message,
    byte_len: usize,
}

struct TurnState {
    user_seen: bool,
    user_created_at_ms: Option<i64>,
    last_assistant_at_ms: Option<i64>,
    pending_assistant: VecDeque<PendingFrame>,
    first_held_at: Option<Instant>,
    insertion_seq: u64,
}

impl TurnState {
    fn new(insertion_seq: u64) -> Self {
        Self {
            user_seen: false,
            user_created_at_ms: None,
            last_assistant_at_ms: None,
            pending_assistant: VecDeque::new(),
            first_held_at: None,
            insertion_seq,
        }
    }
}

/// Per-connection, bounded, opt-in normalizer that guarantees:
/// 1. For a given `(stream_id, turn_id)`, the authoritative user message frame is flushed strictly
///    before any assistant message/delta frame for that turn (bounded by frame/byte/turn caps and
///    a short safety timeout so a missing user message never stalls a stream).
/// 2. Assistant `createdAt` timestamps within a turn are strictly greater than the user message's
///    `createdAt` (`assistant.createdAt >= user.createdAt + 1ms`) and non-decreasing.
pub struct TurnOrderNormalizer {
    cfg: TurnOrderConfig,
    turns: BTreeMap<TurnKey, TurnState>,
    total_buffered_frames: usize,
    total_buffered_bytes: usize,
    next_seq: u64,
}

impl TurnOrderNormalizer {
    pub fn new(cfg: TurnOrderConfig) -> Self {
        Self {
            cfg,
            turns: BTreeMap::new(),
            total_buffered_frames: 0,
            total_buffered_bytes: 0,
            next_seq: 0,
        }
    }

    /// Number of assistant frames currently held awaiting their turn's user message.
    pub fn buffered_frames(&self) -> usize {
        self.total_buffered_frames
    }

    /// Total bytes of assistant frames currently held awaiting their turn's user message.
    pub fn buffered_bytes(&self) -> usize {
        self.total_buffered_bytes
    }

    /// Number of distinct turns currently tracked.
    pub fn tracked_turns(&self) -> usize {
        self.turns.len()
    }

    /// Earliest deadline at which any held turn must be flushed due to safety timeout.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.turns
            .values()
            .filter_map(|s| s.first_held_at)
            .min()
            .map(|first| first + self.cfg.hold_timeout)
    }

    /// Processes a single upstream WebSocket frame and returns zero or more frames to forward
    /// downstream in normalized order.
    pub fn process(&mut self, msg: Message, now: Instant) -> (Vec<Message>, NormalizerStats) {
        let mut stats = NormalizerStats::default();
        let text = match &msg {
            Message::Text(t) => t.as_str(),
            _ => return (vec![msg], stats),
        };

        // Fast-path: skip JSON parsing for frames that cannot contain turn messages.
        if !text.contains("turnId") && !text.contains("turn_id") {
            return (vec![msg], stats);
        }
        let trimmed = text.trim_start();
        if !trimmed.starts_with('{') && !trimmed.starts_with('[') {
            return (vec![msg], stats);
        }

        let Ok(mut root) = serde_json::from_str::<Value>(text) else {
            return (vec![msg], stats);
        };

        // First reorder within any batch array or Chunk.values array so a single frame carrying
        // both assistant and user items emits user before assistant and adjusts timestamps.
        let mut modified = false;
        let mut per_frame_stats = NormalizerStats::default();
        let classification = match &mut root {
            Value::Object(map) => {
                if map.get("_tag").and_then(Value::as_str) == Some("Chunk") {
                    let stream_id = map
                        .get("requestId")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned);
                    if let Some(Value::Array(values)) = map.get_mut("values") {
                        let (m, s) = self.normalize_values_slice(values, stream_id.as_deref());
                        modified |= m;
                        per_frame_stats.merge(s);
                        classify_chunk_values(values, stream_id)
                    } else {
                        None
                    }
                } else {
                    let (m, s) = self.normalize_single_value(&mut root, None);
                    modified |= m;
                    per_frame_stats.merge(s);
                    classify_value(&root).map(|meta| (None, meta, extract_created_at_ms(&root)))
                }
            }
            Value::Array(batch) => {
                let mut found: Option<(Option<String>, ItemMeta, Option<i64>)> = None;
                let mut saw_user = false;
                let mut saw_assistant = false;
                for entry in batch.iter_mut() {
                    let is_chunk = entry.get("_tag").and_then(Value::as_str) == Some("Chunk");
                    if is_chunk {
                        let stream_id = entry
                            .get("requestId")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                        if let Some(Value::Array(values)) = entry.get_mut("values") {
                            let (m, s) = self.normalize_values_slice(values, stream_id.as_deref());
                            modified |= m;
                            per_frame_stats.merge(s);
                            if let Some(c) = classify_chunk_values(values, stream_id) {
                                match c.1.role {
                                    MessageRole::User => saw_user = true,
                                    MessageRole::Assistant => saw_assistant = true,
                                }
                                if found.is_none() || c.1.role == MessageRole::User {
                                    found = Some(c);
                                }
                            }
                        }
                    } else {
                        let (m, s) = self.normalize_single_value(entry, None);
                        modified |= m;
                        per_frame_stats.merge(s);
                        if let Some(meta) = classify_value(entry) {
                            match meta.role {
                                MessageRole::User => saw_user = true,
                                MessageRole::Assistant => saw_assistant = true,
                            }
                            if found.is_none() || meta.role == MessageRole::User {
                                found = Some((None, meta, extract_created_at_ms(entry)));
                            }
                        }
                    }
                }
                if saw_user && saw_assistant {
                    // Self-contained batch: ensure user chunks appear before assistant chunks of the
                    // same turn, then emit directly without holding.
                    if reorder_batch_entries(batch) {
                        modified = true;
                        per_frame_stats.reordered += 1;
                    }
                    // Update turn state for any user messages in this batch.
                    for entry in batch.iter_mut() {
                        if let Some((stream_id, meta, user_ms)) = extract_batch_entry_info(entry)
                            && meta.role == MessageRole::User
                        {
                            let key = TurnKey {
                                stream_id,
                                turn_id: meta.turn_id,
                            };
                            let state = self.ensure_turn_state(key);
                            state.user_seen = true;
                            if let Some(ms) = user_ms {
                                state.user_created_at_ms = Some(ms);
                            }
                        }
                    }
                    // Clamp any assistant entries against now-known user timestamps.
                    for entry in batch.iter_mut() {
                        let (m, s) = self.normalize_entry_timestamps(entry);
                        modified |= m;
                        per_frame_stats.merge(s);
                    }
                    let out_msg = if modified {
                        Message::Text(root.to_string().into())
                    } else {
                        msg
                    };
                    stats.merge(per_frame_stats);
                    return (vec![out_msg], stats);
                }
                found
            }
            _ => None,
        };

        stats.merge(per_frame_stats);

        let Some((stream_id, meta, ts_ms)) = classification else {
            let out_msg = if modified {
                Message::Text(root.to_string().into())
            } else {
                msg
            };
            return (vec![out_msg], stats);
        };

        let key = TurnKey {
            stream_id,
            turn_id: meta.turn_id,
        };

        match meta.role {
            MessageRole::User => {
                let mut out = Vec::new();
                // Mark user message seen and record authoritative createdAt.
                let state = self.ensure_turn_state(key.clone());
                state.user_seen = true;
                if let Some(ms) = ts_ms {
                    state.user_created_at_ms = Some(ms);
                }
                let out_msg = if modified {
                    Message::Text(root.to_string().into())
                } else {
                    msg
                };
                out.push(out_msg);

                // Flush any assistant frames that arrived early for this turn strictly AFTER the
                // user message, enforcing monotonic createdAt >= user.createdAt + 1ms.
                let pending = self.take_pending_for_turn(&key);
                if !pending.is_empty() {
                    stats.reordered += pending.len() as u64;
                    for frame in pending {
                        let (rewritten, adjusted) =
                            self.clamp_assistant_message_for_turn(&key, frame.message);
                        stats.timestamps_adjusted += adjusted;
                        out.push(rewritten);
                    }
                }
                (out, stats)
            }
            MessageRole::Assistant => {
                if self.turns.get(&key).is_some_and(|s| s.user_seen) {
                    let candidate = if modified {
                        Message::Text(root.to_string().into())
                    } else {
                        msg
                    };
                    let (rewritten, adjusted) =
                        self.clamp_assistant_message_for_turn(&key, candidate);
                    stats.timestamps_adjusted += adjusted;
                    return (vec![rewritten], stats);
                }

                // Buffer assistant frame until user message arrives or safety timeout / cap hits.
                let candidate = if modified {
                    Message::Text(root.to_string().into())
                } else {
                    msg
                };
                let byte_len = message_byte_len(&candidate);
                let mut out = Vec::new();

                // If a single frame exceeds the total byte budget, flush existing pending frames for
                // this turn and pass it straight through rather than dropping or OOMing.
                if byte_len > self.cfg.max_buffered_bytes {
                    stats.overflow_flushes += 1;
                    out.extend(self.drain_oldest_until(0, 0));
                    out.push(candidate);
                    return (out, stats);
                }

                while self.total_buffered_frames + 1 > self.cfg.max_buffered_frames
                    || self.total_buffered_bytes.saturating_add(byte_len)
                        > self.cfg.max_buffered_bytes
                {
                    let drained = self.drain_oldest_turn();
                    if drained.is_empty() {
                        break;
                    }
                    stats.overflow_flushes += 1;
                    out.extend(drained);
                }

                let state = self.ensure_turn_state(key);
                if state.first_held_at.is_none() {
                    state.first_held_at = Some(now);
                }
                state.pending_assistant.push_back(PendingFrame {
                    message: candidate,
                    byte_len,
                });
                self.total_buffered_frames += 1;
                self.total_buffered_bytes += byte_len;

                (out, stats)
            }
        }
    }

    /// Flushes any turns whose hold timeout has elapsed as of `now`.
    pub fn flush_expired(&mut self, now: Instant) -> (Vec<Message>, NormalizerStats) {
        let expired_keys: Vec<TurnKey> = self
            .turns
            .iter()
            .filter_map(|(k, s)| {
                let first = s.first_held_at?;
                if now.saturating_duration_since(first) >= self.cfg.hold_timeout {
                    Some(k.clone())
                } else {
                    None
                }
            })
            .collect();

        let mut out = Vec::new();
        let mut stats = NormalizerStats::default();
        for key in expired_keys {
            let drained = self.take_pending_for_turn(&key);
            if !drained.is_empty() {
                stats.timeout_flushes += 1;
                for frame in drained {
                    let (rewritten, adjusted) =
                        self.clamp_assistant_message_for_turn(&key, frame.message);
                    stats.timestamps_adjusted += adjusted;
                    out.push(rewritten);
                }
            }
        }
        (out, stats)
    }

    /// Flushes all currently buffered frames in FIFO order by turn hold time.
    pub fn flush_all(&mut self) -> (Vec<Message>, NormalizerStats) {
        let mut keys_with_seq: Vec<(u64, TurnKey)> = self
            .turns
            .iter()
            .filter(|(_, s)| !s.pending_assistant.is_empty())
            .map(|(k, s)| (s.insertion_seq, k.clone()))
            .collect();
        keys_with_seq.sort_by_key(|(seq, _)| *seq);

        let mut out = Vec::new();
        let mut stats = NormalizerStats::default();
        for (_, key) in keys_with_seq {
            let drained = self.take_pending_for_turn(&key);
            for frame in drained {
                let (rewritten, adjusted) =
                    self.clamp_assistant_message_for_turn(&key, frame.message);
                stats.timestamps_adjusted += adjusted;
                out.push(rewritten);
            }
        }
        (out, stats)
    }

    fn ensure_turn_state(&mut self, key: TurnKey) -> &mut TurnState {
        if !self.turns.contains_key(&key) {
            if self.turns.len() >= self.cfg.max_turns
                && let Some(oldest_key) = self
                    .turns
                    .iter()
                    .min_by_key(|(_, s)| s.insertion_seq)
                    .map(|(k, _)| k.clone())
            {
                let _ = self.take_pending_for_turn(&oldest_key);
                self.turns.remove(&oldest_key);
            }
            let seq = self.next_seq;
            self.next_seq += 1;
            self.turns.insert(key.clone(), TurnState::new(seq));
        }
        self.turns.get_mut(&key).expect("turn state inserted")
    }

    fn take_pending_for_turn(&mut self, key: &TurnKey) -> Vec<PendingFrame> {
        let Some(state) = self.turns.get_mut(key) else {
            return Vec::new();
        };
        state.first_held_at = None;
        let drained: Vec<PendingFrame> = state.pending_assistant.drain(..).collect();
        for f in &drained {
            self.total_buffered_frames = self.total_buffered_frames.saturating_sub(1);
            self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(f.byte_len);
        }
        drained
    }

    fn drain_oldest_turn(&mut self) -> Vec<Message> {
        let Some(oldest_key) = self
            .turns
            .iter()
            .filter(|(_, s)| !s.pending_assistant.is_empty())
            .min_by_key(|(_, s)| s.insertion_seq)
            .map(|(k, _)| k.clone())
        else {
            return Vec::new();
        };
        self.take_pending_for_turn(&oldest_key)
            .into_iter()
            .map(|f| f.message)
            .collect()
    }

    fn drain_oldest_until(&mut self, max_frames: usize, max_bytes: usize) -> Vec<Message> {
        let mut out = Vec::new();
        while self.total_buffered_frames > max_frames || self.total_buffered_bytes > max_bytes {
            let drained = self.drain_oldest_turn();
            if drained.is_empty() {
                break;
            }
            out.extend(drained);
        }
        out
    }

    fn normalize_values_slice(
        &mut self,
        values: &mut [Value],
        stream_id: Option<&str>,
    ) -> (bool, NormalizerStats) {
        let mut modified = false;
        let mut stats = NormalizerStats::default();

        // Collect (index, meta) for items in this Chunk.values slice.
        // If a user_message appears after an assistant_message for the same turn, move it before
        // the first assistant_message of that turn while preserving relative order of all others.
        let mut first_assistant_by_turn: BTreeMap<String, usize> = BTreeMap::new();
        let mut moves: Vec<(usize, usize)> = Vec::new();

        for (idx, val) in values.iter().enumerate() {
            let Some(meta) = classify_value(val) else {
                continue;
            };
            match meta.role {
                MessageRole::Assistant => {
                    first_assistant_by_turn.entry(meta.turn_id).or_insert(idx);
                }
                MessageRole::User => {
                    if let Some(&first_asst) = first_assistant_by_turn.get(&meta.turn_id)
                        && idx > first_asst
                    {
                        moves.push((idx, first_asst));
                    }
                }
            }
        }

        if !moves.is_empty() {
            // Apply moves in order: rotate each misplaced user item leftward to `target`.
            for (from, to) in moves {
                if from > to && from < values.len() {
                    values[to..=from].rotate_right(1);
                    modified = true;
                    stats.reordered += 1;
                }
            }
        }

        // Now walk in emitted order: record user timestamps and clamp assistant timestamps.
        for val in values.iter_mut() {
            let (m, s) = self.normalize_single_value(val, stream_id);
            modified |= m;
            stats.merge(s);
        }

        (modified, stats)
    }

    fn normalize_single_value(
        &mut self,
        val: &mut Value,
        stream_id: Option<&str>,
    ) -> (bool, NormalizerStats) {
        let mut stats = NormalizerStats::default();
        let Some(meta) = classify_value(val) else {
            return (false, stats);
        };
        let key = TurnKey {
            stream_id: stream_id.map(ToOwned::to_owned),
            turn_id: meta.turn_id,
        };
        match meta.role {
            MessageRole::User => {
                if let Some(ms) = extract_created_at_ms(val) {
                    let state = self.ensure_turn_state(key);
                    state.user_seen = true;
                    state.user_created_at_ms = Some(ms);
                }
                (false, stats)
            }
            MessageRole::Assistant => {
                let min_allowed = self.assistant_floor_ms(&key);
                if let Some(floor_ms) = min_allowed {
                    let (adjusted, effective) = clamp_created_at_in_value(val, floor_ms);
                    if adjusted {
                        stats.timestamps_adjusted += 1;
                    }
                    if let Some(eff) = effective {
                        let state = self.ensure_turn_state(key);
                        state.last_assistant_at_ms =
                            Some(state.last_assistant_at_ms.unwrap_or(eff).max(eff));
                    }
                    return (adjusted, stats);
                }
                (false, stats)
            }
        }
    }

    fn normalize_entry_timestamps(&mut self, entry: &mut Value) -> (bool, NormalizerStats) {
        let mut modified = false;
        let mut stats = NormalizerStats::default();
        if entry.get("_tag").and_then(Value::as_str) == Some("Chunk") {
            let stream_id = entry
                .get("requestId")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            if let Some(Value::Array(values)) = entry.get_mut("values") {
                for val in values.iter_mut() {
                    let (m, s) = self.normalize_single_value(val, stream_id.as_deref());
                    modified |= m;
                    stats.merge(s);
                }
            }
        } else {
            let (m, s) = self.normalize_single_value(entry, None);
            modified |= m;
            stats.merge(s);
        }
        (modified, stats)
    }

    fn assistant_floor_ms(&self, key: &TurnKey) -> Option<i64> {
        let state = self.turns.get(key)?;
        let user_floor = state.user_created_at_ms.map(|ms| ms.saturating_add(1));
        match (user_floor, state.last_assistant_at_ms) {
            (Some(u), Some(a)) => Some(u.max(a)),
            (Some(u), None) => Some(u),
            (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    fn clamp_assistant_message_for_turn(&mut self, key: &TurnKey, msg: Message) -> (Message, u64) {
        let Some(floor_ms) = self.assistant_floor_ms(key) else {
            return (msg, 0);
        };
        let Message::Text(ref text) = msg else {
            return (msg, 0);
        };
        let Ok(mut root) = serde_json::from_str::<Value>(text.as_str()) else {
            return (msg, 0);
        };
        let mut adjusted = 0u64;
        let mut max_eff: Option<i64> = None;

        let apply = |val: &mut Value, adjusted: &mut u64, max_eff: &mut Option<i64>| {
            if let Some(meta) = classify_value(val)
                && meta.role == MessageRole::Assistant
                && meta.turn_id == key.turn_id
            {
                let (was_adj, eff) = clamp_created_at_in_value(val, floor_ms);
                if was_adj {
                    *adjusted += 1;
                }
                if let Some(e) = eff {
                    *max_eff = Some(max_eff.unwrap_or(e).max(e));
                }
            }
        };

        match &mut root {
            Value::Object(map) if map.get("_tag").and_then(Value::as_str) == Some("Chunk") => {
                if let Some(Value::Array(values)) = map.get_mut("values") {
                    for val in values.iter_mut() {
                        apply(val, &mut adjusted, &mut max_eff);
                    }
                }
            }
            Value::Array(batch) => {
                for entry in batch.iter_mut() {
                    if entry.get("_tag").and_then(Value::as_str) == Some("Chunk") {
                        if let Some(Value::Array(values)) = entry.get_mut("values") {
                            for val in values.iter_mut() {
                                apply(val, &mut adjusted, &mut max_eff);
                            }
                        }
                    } else {
                        apply(entry, &mut adjusted, &mut max_eff);
                    }
                }
            }
            _ => apply(&mut root, &mut adjusted, &mut max_eff),
        }

        if let Some(eff) = max_eff {
            let state = self.ensure_turn_state(key.clone());
            state.last_assistant_at_ms = Some(state.last_assistant_at_ms.unwrap_or(eff).max(eff));
        }

        if adjusted > 0 {
            (Message::Text(root.to_string().into()), adjusted)
        } else {
            (msg, 0)
        }
    }
}

fn message_byte_len(msg: &Message) -> usize {
    match msg {
        Message::Text(t) => t.len(),
        Message::Binary(b) => b.len(),
        Message::Ping(b) | Message::Pong(b) => b.len(),
        Message::Close(_) | Message::Frame(_) => 0,
    }
}

fn classify_chunk_values(
    values: &[Value],
    stream_id: Option<String>,
) -> Option<(Option<String>, ItemMeta, Option<i64>)> {
    let mut best: Option<(Option<String>, ItemMeta, Option<i64>)> = None;
    for val in values {
        if let Some(meta) = classify_value(val) {
            let ts = extract_created_at_ms(val);
            match meta.role {
                MessageRole::User => {
                    return Some((stream_id, meta, ts));
                }
                MessageRole::Assistant => {
                    if best.is_none() {
                        best = Some((stream_id.clone(), meta, ts));
                    }
                }
            }
        }
    }
    best
}

fn extract_batch_entry_info(entry: &Value) -> Option<(Option<String>, ItemMeta, Option<i64>)> {
    if entry.get("_tag").and_then(Value::as_str) == Some("Chunk") {
        let stream_id = entry
            .get("requestId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let values = entry.get("values")?.as_array()?;
        classify_chunk_values(values, stream_id)
    } else {
        let meta = classify_value(entry)?;
        Some((None, meta, extract_created_at_ms(entry)))
    }
}

fn reorder_batch_entries(batch: &mut [Value]) -> bool {
    let mut first_asst: BTreeMap<String, usize> = BTreeMap::new();
    let mut moves: Vec<(usize, usize)> = Vec::new();
    for (idx, entry) in batch.iter().enumerate() {
        let Some((_, meta, _)) = extract_batch_entry_info(entry) else {
            continue;
        };
        match meta.role {
            MessageRole::Assistant => {
                first_asst.entry(meta.turn_id).or_insert(idx);
            }
            MessageRole::User => {
                if let Some(&fa) = first_asst.get(&meta.turn_id)
                    && idx > fa
                {
                    moves.push((idx, fa));
                }
            }
        }
    }
    if moves.is_empty() {
        return false;
    }
    for (from, to) in moves {
        if from > to && from < batch.len() {
            batch[to..=from].rotate_right(1);
        }
    }
    true
}

fn role_from_type(raw: &str) -> Option<MessageRole> {
    match raw {
        "user_message" | "user" => Some(MessageRole::User),
        "assistant_message" | "assistant" | "agent_message" | "assistant_delta"
        | "message_delta" => Some(MessageRole::Assistant),
        _ => None,
    }
}

fn role_from_obj(obj: &serde_json::Map<String, Value>) -> Option<MessageRole> {
    if let Some(t) = obj.get("type").and_then(Value::as_str)
        && let Some(r) = role_from_type(t)
    {
        return Some(r);
    }
    if let Some(t) = obj.get("itemType").and_then(Value::as_str)
        && let Some(r) = role_from_type(t)
    {
        return Some(r);
    }
    if let Some(role) = obj.get("role").and_then(Value::as_str)
        && let Some(r) = role_from_type(role)
    {
        return Some(r);
    }
    None
}

fn turn_id_from_obj(obj: &serde_json::Map<String, Value>) -> Option<String> {
    obj.get("turnId")
        .or_else(|| obj.get("turn_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

/// Inspects a JSON event/item object (and common Effect RPC wrappers) to determine whether it
/// represents a `user_message` or `assistant_message`/delta along with its `turnId`.
fn classify_value(val: &Value) -> Option<ItemMeta> {
    let root = val.as_object()?;
    let outer_turn = turn_id_from_obj(root);

    // Candidate nesting paths matching Effect RPC Chunk event wrappers and projected items.
    let nested_candidates = [
        root.get("projectedItem")
            .and_then(Value::as_object)
            .and_then(|p| p.get("item")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("payload"))
            .and_then(Value::as_object)
            .and_then(|p| p.get("item")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("item")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("payload")),
        root.get("event"),
        root.get("payload")
            .and_then(Value::as_object)
            .and_then(|p| p.get("item")),
        root.get("item"),
        root.get("payload"),
        Some(val),
    ];

    let mut fallback_turn = outer_turn;
    for cand in [root.get("event"), root.get("payload")]
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
    {
        if fallback_turn.is_none() {
            fallback_turn = turn_id_from_obj(cand);
        }
    }

    for cand in nested_candidates.into_iter().flatten() {
        let Some(obj) = cand.as_object() else {
            continue;
        };
        if let Some(role) = role_from_obj(obj) {
            let turn_id = turn_id_from_obj(obj).or_else(|| fallback_turn.clone())?;
            return Some(ItemMeta { role, turn_id });
        }
    }
    None
}

fn find_created_at_target(val: &mut Value) -> Option<&mut Value> {
    if !val.is_object() {
        return None;
    }
    if val
        .get("projectedItem")
        .and_then(Value::as_object)
        .and_then(|p| p.get("item"))
        .and_then(Value::as_object)
        .is_some_and(|i| i.contains_key("createdAt"))
    {
        return val
            .get_mut("projectedItem")
            .and_then(Value::as_object_mut)
            .and_then(|p| p.get_mut("item"))
            .and_then(Value::as_object_mut)
            .and_then(|i| i.get_mut("createdAt"));
    }
    if val
        .get("event")
        .and_then(Value::as_object)
        .and_then(|e| e.get("payload"))
        .and_then(Value::as_object)
        .and_then(|p| p.get("item"))
        .and_then(Value::as_object)
        .is_some_and(|i| i.contains_key("createdAt"))
    {
        return val
            .get_mut("event")
            .and_then(Value::as_object_mut)
            .and_then(|e| e.get_mut("payload"))
            .and_then(Value::as_object_mut)
            .and_then(|p| p.get_mut("item"))
            .and_then(Value::as_object_mut)
            .and_then(|i| i.get_mut("createdAt"));
    }
    if val
        .get("event")
        .and_then(Value::as_object)
        .and_then(|e| e.get("item"))
        .and_then(Value::as_object)
        .is_some_and(|i| i.contains_key("createdAt"))
    {
        return val
            .get_mut("event")
            .and_then(Value::as_object_mut)
            .and_then(|e| e.get_mut("item"))
            .and_then(Value::as_object_mut)
            .and_then(|i| i.get_mut("createdAt"));
    }
    if val
        .get("event")
        .and_then(Value::as_object)
        .and_then(|e| e.get("payload"))
        .and_then(Value::as_object)
        .is_some_and(|p| p.contains_key("createdAt"))
    {
        return val
            .get_mut("event")
            .and_then(Value::as_object_mut)
            .and_then(|e| e.get_mut("payload"))
            .and_then(Value::as_object_mut)
            .and_then(|p| p.get_mut("createdAt"));
    }
    if val
        .get("event")
        .and_then(Value::as_object)
        .is_some_and(|e| e.contains_key("createdAt"))
    {
        return val
            .get_mut("event")
            .and_then(Value::as_object_mut)
            .and_then(|e| e.get_mut("createdAt"));
    }
    if val
        .get("payload")
        .and_then(Value::as_object)
        .and_then(|p| p.get("item"))
        .and_then(Value::as_object)
        .is_some_and(|i| i.contains_key("createdAt"))
    {
        return val
            .get_mut("payload")
            .and_then(Value::as_object_mut)
            .and_then(|p| p.get_mut("item"))
            .and_then(Value::as_object_mut)
            .and_then(|i| i.get_mut("createdAt"));
    }
    if val
        .get("item")
        .and_then(Value::as_object)
        .is_some_and(|i| i.contains_key("createdAt"))
    {
        return val
            .get_mut("item")
            .and_then(Value::as_object_mut)
            .and_then(|i| i.get_mut("createdAt"));
    }
    if val
        .get("payload")
        .and_then(Value::as_object)
        .is_some_and(|p| p.contains_key("createdAt"))
    {
        return val
            .get_mut("payload")
            .and_then(Value::as_object_mut)
            .and_then(|p| p.get_mut("createdAt"));
    }
    val.as_object_mut()?.get_mut("createdAt")
}

fn extract_created_at_ms(val: &Value) -> Option<i64> {
    let root = val.as_object()?;
    let candidates = [
        root.get("projectedItem")
            .and_then(Value::as_object)
            .and_then(|p| p.get("item"))
            .and_then(Value::as_object)
            .and_then(|i| i.get("createdAt")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("payload"))
            .and_then(Value::as_object)
            .and_then(|p| p.get("item"))
            .and_then(Value::as_object)
            .and_then(|i| i.get("createdAt")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("item"))
            .and_then(Value::as_object)
            .and_then(|i| i.get("createdAt")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("payload"))
            .and_then(Value::as_object)
            .and_then(|p| p.get("createdAt")),
        root.get("event")
            .and_then(Value::as_object)
            .and_then(|e| e.get("createdAt")),
        root.get("payload")
            .and_then(Value::as_object)
            .and_then(|p| p.get("item"))
            .and_then(Value::as_object)
            .and_then(|i| i.get("createdAt")),
        root.get("item")
            .and_then(Value::as_object)
            .and_then(|i| i.get("createdAt")),
        root.get("payload")
            .and_then(Value::as_object)
            .and_then(|p| p.get("createdAt")),
        root.get("createdAt"),
    ];
    for field in candidates.into_iter().flatten() {
        if let Some(ms) = value_to_epoch_ms(field) {
            return Some(ms);
        }
    }
    None
}

fn clamp_created_at_in_value(val: &mut Value, floor_ms: i64) -> (bool, Option<i64>) {
    let Some(target) = find_created_at_target(val) else {
        return (false, None);
    };
    let Some(cur_ms) = value_to_epoch_ms(target) else {
        return (false, None);
    };
    if cur_ms >= floor_ms {
        return (false, Some(cur_ms));
    }
    match target {
        Value::String(s) => {
            *s = format_epoch_ms_rfc3339(floor_ms);
            (true, Some(floor_ms))
        }
        Value::Number(_) => {
            *target = Value::from(floor_ms);
            (true, Some(floor_ms))
        }
        _ => (false, Some(cur_ms)),
    }
}

fn value_to_epoch_ms(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => parse_rfc3339_epoch_ms(s),
        _ => None,
    }
}

/// Parses an RFC 3339 / ISO-8601 timestamp (e.g. `2026-12-26T10:00:00.123Z` or `+07:00`) into
/// UTC epoch milliseconds without external date crates.
pub fn parse_rfc3339_epoch_ms(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() < 20 {
        return None;
    }
    let year: i64 = parse_digits(&s[0..4])?;
    if bytes[4] != b'-' {
        return None;
    }
    let month: u32 = parse_digits(&s[5..7])? as u32;
    if bytes[7] != b'-' {
        return None;
    }
    let day: u32 = parse_digits(&s[8..10])? as u32;
    if bytes[10] != b'T' && bytes[10] != b't' && bytes[10] != b' ' {
        return None;
    }
    let hour: i64 = parse_digits(&s[11..13])?;
    if bytes[13] != b':' {
        return None;
    }
    let minute: i64 = parse_digits(&s[14..16])?;
    if bytes[16] != b':' {
        return None;
    }
    let second: i64 = parse_digits(&s[17..19])?;

    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    let mut idx = 19;
    let mut millis: i64 = 0;
    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == frac_start {
            return None;
        }
        let frac = &s[frac_start..idx];
        let mut mul = 100i64;
        for b in frac.bytes().take(3) {
            millis += ((b - b'0') as i64) * mul;
            mul /= 10;
        }
    }

    let offset_secs: i64 = match bytes.get(idx) {
        Some(b'Z' | b'z') if idx + 1 == bytes.len() => 0,
        Some(sign @ (b'+' | b'-')) if idx + 6 == bytes.len() && bytes[idx + 3] == b':' => {
            let oh: i64 = parse_digits(&s[idx + 1..idx + 3])?;
            let om: i64 = parse_digits(&s[idx + 4..idx + 6])?;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = oh * 3600 + om * 60;
            if *sign == b'+' { total } else { -total }
        }
        _ => return None,
    };

    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + minute * 60 + second)?
        .checked_sub(offset_secs)?;
    secs.checked_mul(1000)?.checked_add(millis)
}

/// Formats UTC epoch milliseconds as RFC 3339 with millisecond precision (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
pub fn format_epoch_ms_rfc3339(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let hour = sod / 3600;
    let minute = (sod % 3600) / 60;
    let second = sod % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn parse_digits(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

/// Howard Hinnant's `days_from_civil`: days since 1970-01-01 for proleptic Gregorian date.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = m as u64;
    let d = d as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Howard Hinnant's `civil_from_days`: proleptic Gregorian `(year, month, day)` from days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text(v: Value) -> Message {
        Message::Text(v.to_string().into())
    }

    fn parse_text(m: &Message) -> Value {
        serde_json::from_str(m.to_text().expect("text frame")).expect("valid json")
    }

    #[test]
    fn rfc3339_roundtrip_and_offsets() {
        let ts = "2026-12-26T10:00:00.000Z";
        let ms = parse_rfc3339_epoch_ms(ts).unwrap();
        assert_eq!(format_epoch_ms_rfc3339(ms), ts);
        assert_eq!(format_epoch_ms_rfc3339(ms + 1), "2026-12-26T10:00:00.001Z");

        // Offset +07:00 equals 03:00:00.500Z.
        let with_offset = parse_rfc3339_epoch_ms("2026-12-26T10:00:00.500+07:00").unwrap();
        assert_eq!(
            format_epoch_ms_rfc3339(with_offset),
            "2026-12-26T03:00:00.500Z"
        );
    }

    #[test]
    fn normal_turn_order_passes_through_without_reordering() {
        let mut norm = TurnOrderNormalizer::new(TurnOrderConfig::default());
        let now = Instant::now();

        let user = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 10,
                "event": {
                    "turnId": "turn-1",
                    "item": {
                        "type": "user_message",
                        "createdAt": "2026-12-26T10:00:00.000Z",
                        "text": "hello"
                    }
                }
            }]
        }));
        let asst = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 11,
                "event": {
                    "turnId": "turn-1",
                    "item": {
                        "type": "assistant_message",
                        "createdAt": "2026-12-26T10:00:00.050Z",
                        "text": "hi"
                    }
                }
            }]
        }));

        let (out1, s1) = norm.process(user, now);
        assert_eq!(out1.len(), 1);
        assert_eq!(s1.reordered, 0);
        assert_eq!(s1.timestamps_adjusted, 0);

        let (out2, s2) = norm.process(asst, now);
        assert_eq!(out2.len(), 1);
        assert_eq!(s2.reordered, 0);
        assert_eq!(s2.timestamps_adjusted, 0);
        assert_eq!(
            parse_text(&out2[0])["values"][0]["event"]["item"]["createdAt"],
            "2026-12-26T10:00:00.050Z"
        );
    }

    #[test]
    fn steer_inversion_across_frames_buffers_and_bumps_timestamp() {
        let mut norm = TurnOrderNormalizer::new(TurnOrderConfig::default());
        let now = Instant::now();

        // Assistant arrives BEFORE user with an earlier/tied timestamp.
        let asst_tie = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 21,
                "event": {
                    "turnId": "turn-steer",
                    "item": {
                        "type": "assistant_message",
                        "createdAt": "2026-12-26T10:00:00.000Z",
                        "text": "reply"
                    }
                }
            }]
        }));
        let (out_early, s_early) = norm.process(asst_tie, now);
        assert!(out_early.is_empty(), "assistant must wait for user_message");
        assert_eq!(norm.buffered_frames(), 1);
        assert_eq!(s_early.reordered, 0);

        // User message arrives with same timestamp (tie).
        let user = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 22,
                "event": {
                    "turnId": "turn-steer",
                    "item": {
                        "type": "user_message",
                        "createdAt": "2026-12-26T10:00:00.000Z",
                        "text": "steer"
                    }
                }
            }]
        }));
        let (out_flush, s_flush) = norm.process(user, now);
        assert_eq!(out_flush.len(), 2);
        assert_eq!(s_flush.reordered, 1);
        assert_eq!(s_flush.timestamps_adjusted, 1);
        assert_eq!(norm.buffered_frames(), 0);

        let first = parse_text(&out_flush[0]);
        let second = parse_text(&out_flush[1]);
        assert_eq!(first["values"][0]["event"]["item"]["type"], "user_message");
        assert_eq!(
            second["values"][0]["event"]["item"]["type"],
            "assistant_message"
        );
        assert_eq!(
            second["values"][0]["event"]["item"]["createdAt"],
            "2026-12-26T10:00:00.001Z"
        );
    }

    #[test]
    fn steer_inversion_with_numeric_epoch_ms_timestamp() {
        let mut norm = TurnOrderNormalizer::new(TurnOrderConfig::default());
        let now = Instant::now();

        let asst = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 31,
                "event": {
                    "turnId": "turn-num",
                    "item": {
                        "type": "assistant_delta",
                        "createdAt": 1_700_000_000_000i64,
                        "text": "tok"
                    }
                }
            }]
        }));
        let user = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 32,
                "event": {
                    "turnId": "turn-num",
                    "item": {
                        "type": "user_message",
                        "createdAt": 1_700_000_000_005i64,
                        "text": "steer"
                    }
                }
            }]
        }));

        assert!(norm.process(asst, now).0.is_empty());
        let (out, stats) = norm.process(user, now);
        assert_eq!(out.len(), 2);
        assert_eq!(stats.reordered, 1);
        assert_eq!(stats.timestamps_adjusted, 1);
        assert_eq!(
            parse_text(&out[1])["values"][0]["event"]["item"]["createdAt"],
            1_700_000_000_006i64
        );
    }

    #[test]
    fn single_chunk_with_inverted_items_reorders_and_clamps() {
        let mut norm = TurnOrderNormalizer::new(TurnOrderConfig::default());
        let now = Instant::now();

        let chunk = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [
                {
                    "kind": "event",
                    "sequence": 41,
                    "event": {
                        "turnId": "turn-same",
                        "item": {
                            "type": "assistant_message",
                            "createdAt": "2026-12-26T10:00:00.000Z",
                            "text": "early"
                        }
                    }
                },
                {
                    "kind": "event",
                    "sequence": 42,
                    "event": {
                        "turnId": "turn-same",
                        "item": {
                            "type": "user_message",
                            "createdAt": "2026-12-26T10:00:00.002Z",
                            "text": "steer"
                        }
                    }
                }
            ]
        }));

        let (out, stats) = norm.process(chunk, now);
        assert_eq!(out.len(), 1);
        assert_eq!(stats.reordered, 1);
        assert_eq!(stats.timestamps_adjusted, 1);

        let parsed = parse_text(&out[0]);
        assert_eq!(parsed["values"][0]["event"]["item"]["type"], "user_message");
        assert_eq!(
            parsed["values"][1]["event"]["item"]["type"],
            "assistant_message"
        );
        assert_eq!(
            parsed["values"][1]["event"]["item"]["createdAt"],
            "2026-12-26T10:00:00.003Z"
        );
    }

    #[test]
    fn timeout_flushes_orphaned_assistant_frame_and_clears_state() {
        let cfg = TurnOrderConfig {
            hold_timeout: Duration::from_millis(50),
            ..TurnOrderConfig::default()
        };
        let mut norm = TurnOrderNormalizer::new(cfg);
        let t0 = Instant::now();

        let asst = text(json!({
            "_tag": "Chunk",
            "requestId": "sub-1",
            "values": [{
                "kind": "event",
                "sequence": 51,
                "event": {
                    "turnId": "turn-timeout",
                    "item": {
                        "type": "assistant_message",
                        "createdAt": "2026-12-26T10:00:00.000Z",
                        "text": "orphan"
                    }
                }
            }]
        }));

        assert!(norm.process(asst, t0).0.is_empty());
        assert_eq!(norm.buffered_frames(), 1);
        assert!(norm.next_deadline().is_some());

        let (none_yet, _) = norm.flush_expired(t0 + Duration::from_millis(10));
        assert!(none_yet.is_empty());

        let (flushed, stats) = norm.flush_expired(t0 + Duration::from_millis(60));
        assert_eq!(flushed.len(), 1);
        assert_eq!(stats.timeout_flushes, 1);
        assert_eq!(norm.buffered_frames(), 0);
        assert_eq!(norm.buffered_bytes(), 0);
        assert!(norm.next_deadline().is_none());
    }

    #[test]
    fn bounded_buffer_overflow_flushes_oldest_turn_without_dropping() {
        let cfg = TurnOrderConfig {
            max_buffered_frames: 2,
            max_turns: 2,
            ..TurnOrderConfig::default()
        };
        let mut norm = TurnOrderNormalizer::new(cfg);
        let now = Instant::now();

        let mk_asst = |turn: &str| {
            text(json!({
                "_tag": "Chunk",
                "requestId": "sub-1",
                "values": [{
                    "kind": "event",
                    "event": {
                        "turnId": turn,
                        "item": {
                            "type": "assistant_message",
                            "createdAt": "2026-12-26T10:00:00.000Z",
                            "text": turn
                        }
                    }
                }]
            }))
        };

        assert!(norm.process(mk_asst("t1"), now).0.is_empty());
        assert!(norm.process(mk_asst("t2"), now).0.is_empty());
        assert_eq!(norm.buffered_frames(), 2);

        let (out, stats) = norm.process(mk_asst("t3"), now);
        assert_eq!(out.len(), 1);
        assert_eq!(stats.overflow_flushes, 1);
        assert_eq!(parse_text(&out[0])["values"][0]["event"]["turnId"], "t1");
        assert!(norm.buffered_frames() <= 2);

        let (rest, _) = norm.flush_all();
        assert_eq!(rest.len(), 2);
        assert_eq!(norm.buffered_frames(), 0);
        assert_eq!(norm.buffered_bytes(), 0);
    }
}
