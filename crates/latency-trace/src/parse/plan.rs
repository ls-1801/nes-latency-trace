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

//! The plan file the ring backend writes next to each trace file. One line each:
//!
//! - `query <QueryId>` starts the pipelines of a query instance (nes-runtime/src/Runtime/NodeEngine.cpp)
//! - `source <origin> <successors> <description>`, `pipeline <id> <successors or -> <description>`
//! - `counter <id> <name>`, `thread <trace thread> <OS thread id> <name>`
//! - `query-id <tag> <QueryId>`, `query-text <tag> <escaped text>` (nes-single-node-worker/src/EventTraceStatisticListener.cpp)

use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;

use crate::analyze::describe::query_name;
use crate::model::{PlanSource, Worker, channel_tag};

static NETWORK_SOURCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"NetworkSource\(([^)]+)\)").expect("valid regex"));
static PIPE_SOURCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"PipeSource\(pipe_name=([^)]+)\)").expect("valid regex"));
static CHANNEL_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"channelId: ([\w-]+)").expect("valid regex"));
static PIPE_SINK: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^PipeSink\(pipe_name=([^)]+)\)").expect("valid regex"));

fn successors(text: &str) -> Vec<u64> {
    if text == "-" {
        Vec::new()
    } else {
        text.split(',').filter_map(|id| id.parse().ok()).collect()
    }
}

/// Fills the plan of `worker`: its pipelines, sources, queries, counters and threads.
pub fn apply(text: &str, worker: &mut Worker) {
    let (mut query, mut instance) = ("?".to_string(), -1i64);
    for line in text.lines() {
        let (kind, rest) = line.split_once(' ').unwrap_or((line, ""));
        match kind {
            "query" => {
                query = query_name(rest).to_string();
                instance += 1;
            }
            "counter" => {
                if let Some((id, name)) = rest.split_once(' ')
                    && let Ok(id) = id.parse()
                {
                    worker.counter_names.insert(id, name.to_string());
                }
            }
            "thread" => {
                let mut parts = rest.splitn(3, ' ');
                if let (Some(Ok(thread)), Some(Ok(os_thread))) =
                    (parts.next().map(str::parse), parts.next().map(str::parse))
                {
                    worker
                        .thread_ids
                        .insert(thread, (os_thread, parts.next().unwrap_or("").to_string()));
                }
            }
            "source" | "pipeline" => {
                let mut parts = rest.splitn(3, ' ');
                let (Some(id), Some(next)) = (parts.next(), parts.next()) else {
                    continue;
                };
                let description = parts.next().unwrap_or("").to_string();
                let next = successors(next);
                if kind == "source" {
                    if let Some(&first) = next.first() {
                        worker.siblings.insert(first, next.clone());
                    }
                    let fed = if description.contains("NetworkSource") {
                        &mut worker.network_fed
                    } else {
                        &mut worker.source_fed
                    };
                    fed.extend(next.iter().copied());
                    if let Some(channel) = NETWORK_SOURCE.captures(&description) {
                        let tag = channel_tag(&channel[1]);
                        worker
                            .source_channels
                            .extend(next.iter().map(|&successor| (successor, tag)));
                    }
                    if let Some(pipe) = PIPE_SOURCE.captures(&description) {
                        worker.pipe_fed.extend(
                            next.iter()
                                .map(|&successor| (successor, pipe[1].to_string())),
                        );
                    }
                    worker.plan_sources.push(PlanSource {
                        successors: next,
                        description,
                        query: query.clone(),
                    });
                    continue;
                }
                let Ok(pipeline) = id.parse::<u64>() else {
                    continue;
                };
                if let Some(channel) = CHANNEL_ID.captures(&description) {
                    worker
                        .sink_channels
                        .insert(pipeline, channel_tag(&channel[1]));
                }
                if let Some(pipe) = PIPE_SINK.captures(&description) {
                    worker.pipe_sinks.insert(pipe[1].to_string(), pipeline);
                }
                worker.queries.insert(pipeline, query.clone());
                worker.instances.insert(pipeline, instance);
                for &successor in &next {
                    worker
                        .predecessors
                        .entry(successor)
                        .or_default()
                        .insert(pipeline);
                }
                worker.pipelines.insert(pipeline, (next, description));
            }
            _ => {}
        }
    }
}

/// The printed QueryId and the query text of each query tag that the statistic listener named.
pub fn query_names(text: &str) -> (HashMap<u64, String>, HashMap<u64, String>) {
    let (mut names, mut texts) = (HashMap::new(), HashMap::new());
    for line in text.lines() {
        let (kind, rest) = line.split_once(' ').unwrap_or((line, ""));
        match kind {
            "query" => {
                names
                    .entry(channel_tag(rest))
                    .or_insert_with(|| rest.to_string());
            }
            "query-id" | "query-text" => {
                let (tag, value) = rest.split_once(' ').unwrap_or((rest, ""));
                let Ok(tag) = tag.parse() else { continue };
                if kind == "query-id" {
                    names.insert(tag, value.to_string());
                } else {
                    texts.insert(tag, unescape_line(value));
                }
            }
            _ => {}
        }
    }
    (names, texts)
}

/// Reverses EventTraceStatisticListener's escapeLine: backslash, line feed and carriage return.
pub fn unescape_line(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(char) = chars.next() {
        if char != '\\' {
            out.push(char);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}
