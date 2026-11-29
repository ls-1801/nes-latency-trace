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

//! The statistic events of a trace file as a Chrome trace, in the format of the former GoogleEventTracePrinter
//! (--enable_event_trace): queries, pipelines and tasks as spans per worker thread, emits, expired tasks, and the submit, start and
//! stop requests of the worker. The statistic events are recorded for every query, whatever NES_LATENCY_TRACE_QUERY selects (see
//! nes-single-node-worker/src/EventTraceStatisticListener.cpp).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use crate::Result;
use crate::parse::plan::query_names;
use crate::parse::trace::TraceFile;
use crate::parse::{Inputs, TraceInput};

/// Thread id of the worker's system events (submit, start, stop), as in the former printer.
const SYSTEM_THREAD: u64 = 0;

/// The Chrome trace events of one trace file, ordered by time, and the `<host>_<pid>` it came from.
pub fn convert(input: &TraceInput) -> Result<(String, Vec<Value>)> {
    let file = TraceFile::parse(&input.name, &input.data)?;
    let (names, texts) = input.plan.as_deref().map(query_names).unwrap_or_default();
    // Event times are on the steady clock; the header has both clocks at the same moment, and the former printer used the system
    // clock.
    let clock_offset = file.system as i64 - file.steady as i64;
    let pid = file.pid;
    let query = |tag: u64| {
        names
            .get(&tag)
            .cloned()
            .unwrap_or_else(|| format!("#{tag:016x}"))
    };

    let mut events: Vec<(i64, Value)> = Vec::new();
    let mut query_threads: HashMap<u64, u64> = HashMap::new();
    let mut pipeline_threads: HashMap<u64, u64> = HashMap::new();
    let mut task_starts: HashMap<u64, i64> = HashMap::new();
    let mut add = |time: i64, fields: Value| {
        let ts = (time + clock_offset).div_euclid(1000);
        let mut event: Map<String, Value> = fields.as_object().cloned().unwrap_or_default();
        event.insert("pid".into(), json!(pid));
        event.insert("ts".into(), json!(ts));
        events.push((ts, Value::Object(event)));
    };

    for result in file.records() {
        let (_, event, r) = result?;
        let time = r.time as i64;
        match event.name.as_str() {
            "system submit query" => add(
                time,
                json!({"args": {"query": texts.get(&r.query).cloned().unwrap_or_default()}, "cat": "system",
                       "name": format!("Submit Query {}", query(r.query)), "ph": "i", "tid": SYSTEM_THREAD}),
            ),
            "system start query" => add(
                time,
                json!({"cat": "system", "name": format!("Start Query {}", query(r.query)), "ph": "i", "tid": SYSTEM_THREAD}),
            ),
            "system stop query" => add(
                time,
                json!({"cat": "system", "name": format!("Stop Query {}", query(r.query)), "ph": "i", "tid": SYSTEM_THREAD}),
            ),
            "query start" => {
                query_threads.insert(r.query, r.thread);
                add(
                    time,
                    json!({"cat": "query", "name": format!("Query {}", query(r.query)), "ph": "B", "tid": r.thread}),
                );
            }
            "query stop request" => add(
                time,
                json!({"cat": "query", "name": format!("QueryStopRequest {}", query(r.query)), "ph": "i", "tid": r.thread}),
            ),
            "query stop" => {
                // The end goes on the thread of the begin, so viewers pair them.
                let thread = query_threads.remove(&r.query).unwrap_or(r.thread);
                add(
                    time,
                    json!({"cat": "query", "name": format!("Query {}", query(r.query)), "ph": "E", "tid": thread}),
                );
            }
            "pipeline start" => {
                pipeline_threads.insert(r.pipeline, r.thread);
                add(
                    time,
                    json!({"args": {"pipeline_id": r.pipeline}, "cat": "pipeline",
                           "name": format!("Pipeline {} (Query {})", r.pipeline, query(r.query)), "ph": "B", "tid": r.thread}),
                );
            }
            "pipeline stop" => {
                let thread = pipeline_threads.remove(&r.pipeline).unwrap_or(r.thread);
                add(
                    time,
                    json!({"args": {"pipeline_id": r.pipeline}, "cat": "pipeline",
                           "name": format!("Pipeline {} (Query {})", r.pipeline, query(r.query)), "ph": "E", "tid": thread}),
                );
            }
            "task start" => {
                task_starts.insert(r.task, time);
                add(
                    time,
                    json!({"args": {"pipeline_id": r.pipeline, "task_id": r.task, "tuples": r.tuples}, "cat": "task",
                           "name": format!("Task {} (Pipeline {}, Query {})", r.task, r.pipeline, query(r.query)), "ph": "B",
                           "tid": r.thread}),
                );
            }
            "task complete" => {
                let duration = task_starts
                    .remove(&r.task)
                    .map_or(0, |start| (time - start).div_euclid(1000));
                add(
                    time,
                    json!({"args": {"pipeline_id": r.pipeline, "task_id": r.task}, "cat": "task", "dur": duration,
                           "name": format!("Task {} (Pipeline {}, Query {})", r.task, r.pipeline, query(r.query)), "ph": "E",
                           "tid": r.thread}),
                );
            }
            "task emit" => add(
                time,
                json!({"args": {"from_pipeline": r.from_pipeline, "task_id": r.task, "to_pipeline": r.to_pipeline,
                                "tuples": r.tuples}, "cat": "task",
                       "name": format!("Emit {}->{} (Task {}, Query {})", r.from_pipeline, r.to_pipeline, r.task, query(r.query)),
                       "ph": "i", "tid": r.thread}),
            ),
            "task expired" => {
                task_starts.remove(&r.task);
                add(
                    time,
                    json!({"args": {"pipeline_id": r.pipeline, "task_id": r.task}, "cat": "task",
                           "name": format!("Task Expired {} (Pipeline {}, Query {})", r.task, r.pipeline, query(r.query)),
                           "ph": "i", "tid": r.thread}),
                );
            }
            _ => {}
        }
    }
    // Records of different threads are interleaved in the file; viewers pair begins and ends in time order.
    events.sort_by_key(|(ts, _)| *ts);
    Ok((
        format!("{}_{}", file.host, file.pid),
        events.into_iter().map(|(_, event)| event).collect(),
    ))
}

/// The Chrome traces of all trace files: `trace_<host>_<pid>.json` with the events of each, or one `trace.json` with all of them with
/// `merge`. Each as (file name, {"traceEvents": [...]}).
pub fn traces(inputs: &Inputs, merge: bool) -> Result<Vec<(String, Value)>> {
    let mut traces = Vec::new();
    let mut merged: Vec<Value> = Vec::new();
    for input in &inputs.traces {
        let (name, events) = convert(input)?;
        if merge {
            merged.extend(events);
        } else {
            traces.push((format!("trace_{name}.json"), json!({"traceEvents": events})));
        }
    }
    if merge {
        merged.sort_by_key(|event| event["ts"].as_i64().unwrap_or(0));
        traces.push(("trace.json".to_string(), json!({"traceEvents": merged})));
    }
    Ok(traces)
}

/// Writes [`traces`] to `out`. Returns the written files and their number of events.
pub fn write(inputs: &Inputs, out: &Path, merge: bool) -> Result<Vec<(PathBuf, usize)>> {
    std::fs::create_dir_all(out)?;
    let mut written = Vec::new();
    for (name, trace) in traces(inputs, merge)? {
        let target = out.join(name);
        let count = trace["traceEvents"].as_array().map_or(0, Vec::len);
        super::json::write(&target, &trace)?;
        written.push((target, count));
    }
    Ok(written)
}
