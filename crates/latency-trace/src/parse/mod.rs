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

//! Reads the trace files, plan files and scheduling events of all workers into a [`Trace`].

pub mod clock;
pub mod input;
pub mod plan;
pub mod sched;
pub mod trace;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;

use crate::Result;
use crate::model::{Key, NetStep, OpenSpan, Span, Stages, Trace, Worker, names};
pub use input::{Inputs, SchedInput, TraceInput};
use trace::{Kind, Record, TraceFile};

/// The trace files of `input`: the file itself, the `*.bin` files of a directory, or the `<prefix>.*.bin` files of a prefix.
pub fn find_traces(input: &Path) -> Result<Vec<PathBuf>> {
    let mut paths: Vec<PathBuf> = if input.is_file() {
        vec![input.to_path_buf()]
    } else if input.is_dir() {
        std::fs::read_dir(input)?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.extension().is_some_and(|extension| extension == "bin"))
            .collect()
    } else {
        let parent = input
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let prefix = format!(
            "{}.",
            input
                .file_name()
                .map(|name| name.to_string_lossy())
                .unwrap_or_default()
        );
        std::fs::read_dir(parent)
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                    .filter(|path| {
                        path.file_name()
                            .map(|name| name.to_string_lossy())
                            .is_some_and(|name| name.starts_with(&prefix) && name.ends_with(".bin"))
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    paths.sort();
    if paths.is_empty() {
        return Err(format!("no traces found for {}", input.display()).into());
    }
    Ok(paths)
}

/// The files of the run at `input` (see [`find_traces`]): its trace files, their plans, and the scheduling events next to them.
pub fn read_traces(input: &Path) -> Result<Inputs> {
    Inputs::from_paths(&find_traces(input)?)
}

/// Reads the traces. With `correct_clocks`, the clocks of different hosts are aligned with the offsets that [`clock::corrections`]
/// estimates from the trace, and each worker's `clock_correction` says by how much.
pub fn load(inputs: &Inputs, correct_clocks: bool) -> Result<Trace> {
    let files = inputs
        .traces
        .iter()
        .map(|input| TraceFile::parse(&input.name, &input.data))
        .collect::<Result<Vec<_>>>()?;
    let trace = load_files(inputs, &files, &HashMap::new())?;
    if correct_clocks {
        let corrections = clock::corrections(&trace.workers);
        if !corrections.is_empty() {
            return load_files(inputs, &files, &corrections);
        }
    }
    Ok(trace)
}

fn load_files(
    inputs: &Inputs,
    files: &[TraceFile<'_>],
    corrections: &HashMap<String, i64>,
) -> Result<Trace> {
    let mut trace = Trace {
        files: files.len(),
        ..Trace::default()
    };
    for (input, file) in inputs.traces.iter().zip(files) {
        let mut worker = Worker {
            name: format!("{}:{}", file.host, file.pid),
            ..Worker::default()
        };
        if let Some(text) = &input.plan {
            plan::apply(text, &mut worker);
        }
        worker.clock_correction = corrections.get(worker.host()).copied().unwrap_or(0);
        worker.clock_offset = file.system as i64 - file.steady as i64 + worker.clock_correction;
        let index = trace.workers.len();
        load_events(&mut worker, index, file, &mut trace.sends)?;
        trace.workers.push(worker);
    }
    // OS thread ids are per host, so scheduling events are matched only with the workers of their host. sched.txt is for a trace
    // of a single host, and is applied first.
    let mut sched: Vec<&SchedInput> = inputs.sched.iter().collect();
    sched.sort_by_key(|input| input.host.clone());
    for input in sched {
        let mut workers: Vec<&mut Worker> = trace
            .workers
            .iter_mut()
            .filter(|worker| {
                input
                    .host
                    .as_deref()
                    .is_none_or(|host| worker.host() == host)
            })
            .collect();
        if workers.is_empty() {
            continue;
        }
        let skipped = sched::apply(&input.text, &mut workers);
        if skipped > 0 {
            trace.warnings.push(format!(
                "{}: skipped {skipped} unreadable scheduling records",
                input.name
            ));
        }
    }
    Ok(trace)
}

/// Pairs the begins and ends of each thread into spans. Spans of one type do not overlap on a thread, so an end closes the last
/// begin of its type.
fn load_events(
    worker: &mut Worker,
    index: usize,
    file: &TraceFile<'_>,
    sends: &mut HashMap<(Key, u64), Vec<(i64, usize)>>,
) -> Result<()> {
    let offset = worker.clock_offset;
    // (thread, event name) -> (begin, record), in the order the begins came; a repeated begin keeps its place.
    let mut opened: IndexMap<(u16, &str), (i64, Record, u8)> = IndexMap::new();
    for result in file.records() {
        let (thread, event, record) = result?;
        let time = record.time as i64 + offset;
        worker.end = worker.end.max(time);
        let name = event.name.as_str();
        match record.kind {
            Some(Kind::Begin) => {
                if opened
                    .insert((thread, name), (time, record, event.category))
                    .is_some()
                {
                    worker.unpaired += 1;
                }
                continue;
            }
            Some(Kind::End) => {
                let Some((t0, _, _)) = opened.shift_remove(&(thread, name)) else {
                    worker.unpaired += 1;
                    continue;
                };
                worker.spans.entry(thread).or_default().push(Span {
                    t0,
                    t1: time,
                    name: name.to_string(),
                    category: event.category,
                    key: record.key,
                    pipeline: record.pipeline,
                    tuples: record.tuples,
                });
                match name {
                    names::EXEC => worker
                        .execs
                        .entry((record.key, record.pipeline))
                        .or_default()
                        .push((t0, time, record.tuples)),
                    names::ENQUEUE => worker
                        .enqueues
                        .entry((record.key, record.pipeline))
                        .or_default()
                        .push((t0, time)),
                    names::SOURCE_IN_FLIGHT_WAIT => worker
                        .in_flight_waits
                        .entry((record.key, record.pipeline))
                        .or_default()
                        .push((t0, time)),
                    names::DISPATCH => worker
                        .dispatches
                        .entry((record.key, record.pipeline))
                        .or_default()
                        .push((t0, time)),
                    names::SOURCE_FILL if record.key != Key::NONE => {
                        let first_data = if record.first_data != 0 {
                            record.first_data as i64 + offset
                        } else {
                            0
                        };
                        let mut stages = Stages {
                            fill: Some((t0, time, first_data)),
                            ..Stages::default()
                        };
                        if record.arrived != 0 {
                            stages.arrived = Some(record.arrived as i64 + offset);
                        }
                        let successors = worker
                            .siblings
                            .get(&record.pipeline)
                            .cloned()
                            .unwrap_or_else(|| vec![record.pipeline]);
                        for successor in successors {
                            worker
                                .sources
                                .insert((record.key, successor), stages.clone());
                        }
                    }
                    _ => {}
                }
                continue;
            }
            _ => {}
        }
        match name {
            names::EMIT => worker.emits.entry(record.output).or_default().push((
                time,
                record.input,
                record.pipeline,
            )),
            names::NET_SEND => sends
                .entry((record.key, record.channel))
                .or_default()
                .push((time, index)),
            names::NET_RECV => {
                let received = if record.received != 0 {
                    record.received as i64 + offset
                } else {
                    time
                };
                worker
                    .receives
                    .insert((record.key, record.pipeline), received);
            }
            names::PIPE_RECV => {
                let received = if record.received != 0 {
                    record.received as i64 + offset
                } else {
                    time
                };
                worker
                    .pipe_receives
                    .insert((record.key, record.pipeline), (received, record.upstream));
            }
            names::COUNTER => worker
                .counters
                .entry(record.counter)
                .or_default()
                .push((time, record.value)),
            _ => {
                if let Some(step) = NetStep::from_name(name) {
                    worker
                        .net_steps
                        .entry((step, record.key, record.channel))
                        .or_default()
                        .push(time);
                }
            }
        }
    }
    for (&(thread, name), &(t0, record, category)) in &opened {
        worker.spans.entry(thread).or_default().push(Span {
            t0,
            t1: worker.end,
            name: name.to_string(),
            category,
            key: record.key,
            pipeline: record.pipeline,
            tuples: record.tuples,
        });
    }
    for spans in worker.spans.values_mut() {
        spans.sort();
    }
    // A worker that waits for its next task when the trace ends is idle, not stuck.
    worker.open_spans = opened
        .iter()
        .filter(|((_, name), _)| *name != names::TASK_QUEUE_WAIT)
        .map(|(&(thread, name), &(since, record, _))| OpenSpan {
            stage: name.to_string(),
            thread,
            key: record.key,
            pipeline: record.pipeline,
            since,
        })
        .collect();
    Ok(())
}
