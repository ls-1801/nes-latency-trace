// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The segments of the slowest chains and a sample of the others as a trace for https://ui.perfetto.dev, one track per chain.

use std::path::Path;

use serde_json::{Value, json};

use crate::Result;
use crate::analyze::Chain;

/// Number of chains in the trace: half of them the slowest, half an even sample of the others.
const COUNT: usize = 100;

/// The trace events of `sorted`, chains sorted by latency. Each segment is a begin and an end event in µs since the start of the
/// earliest exported chain: absolute times (about 1.8e15 µs) lose sub-µs precision in the doubles that trace viewers parse, and a
/// complete event's start plus duration then overlaps the next segment. A segment's end and the next one's begin come from the same
/// nanosecond, so they are equal after parsing as well.
pub fn events(sorted: &[&Chain]) -> Vec<Value> {
    let half = COUNT / 2;
    let split = sorted.len().saturating_sub(half);
    let step = (sorted.len() / half).max(1);
    let picked: Vec<&&Chain> = sorted[split..]
        .iter()
        .chain(sorted[..split].iter().step_by(step))
        .collect();
    let origin = picked.iter().map(|chain| chain.start()).min().unwrap_or(0);
    let us = |ns: i64| (ns - origin) as f64 / 1000.0;
    let mut events = vec![json!({"ph": "M", "name": "process_name", "pid": 1,
        "args": {"name": format!("slowest and sampled buffers, µs since {origin} ns")}})];
    for (track, chain) in picked.iter().enumerate() {
        let name = format!(
            "{:.2} ms origin {} seq {} chunk {}",
            chain.total() as f64 / 1e6,
            chain.key.0,
            chain.key.1,
            chain.key.2
        );
        events.push(json!({"ph": "M", "name": "thread_name", "pid": 1, "tid": track, "args": {"name": name}}));
        for segment in &chain.segments {
            events.push(json!({"ph": "B", "name": segment.name, "pid": 1, "tid": track, "ts": us(segment.t0)}));
            events.push(json!({"ph": "E", "pid": 1, "tid": track, "ts": us(segment.t1)}));
        }
    }
    events
}

pub fn write(path: &Path, sorted: &[&Chain]) -> Result<()> {
    super::json::write(path, &json!({"traceEvents": events(sorted)}))
}
