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

/// The trace events of `sorted`, chains sorted by latency.
pub fn events(sorted: &[&Chain]) -> Vec<Value> {
    let half = COUNT / 2;
    let split = sorted.len().saturating_sub(half);
    let step = (sorted.len() / half).max(1);
    let picked = sorted[split..]
        .iter()
        .chain(sorted[..split].iter().step_by(step));
    let mut events = Vec::new();
    for (track, chain) in picked.enumerate() {
        let name = format!(
            "{:.2} ms origin {} seq {} chunk {}",
            chain.total() as f64 / 1e6,
            chain.key.0,
            chain.key.1,
            chain.key.2
        );
        events.push(json!({"ph": "M", "name": "thread_name", "pid": 1, "tid": track, "args": {"name": name}}));
        for segment in &chain.segments {
            events.push(json!({"ph": "X", "name": segment.name, "pid": 1, "tid": track, "ts": segment.t0 as f64 / 1000.0,
                               "dur": (segment.t1 - segment.t0) as f64 / 1000.0}));
        }
    }
    events
}

pub fn write(path: &Path, sorted: &[&Chain]) -> Result<()> {
    super::json::write(path, &json!({"traceEvents": events(sorted)}))
}
