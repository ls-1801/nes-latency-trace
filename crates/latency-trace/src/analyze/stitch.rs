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

//! Walks every buffer that reaches a sink back to the source buffer it came from, using the buffer key, the Emit links recorded by
//! the engine and the pipeline graph from the plan. Across a window, the walk follows the buffer that triggered the window, so the
//! time spent waiting for the trigger is not part of the latency. Across workers, NetSend and NetRecv with the same key and channel
//! are matched.

use std::collections::{HashMap, HashSet};

use crate::model::{Key, NetStep, Trace, Worker};

/// A source that reports first data within this many ns of starting the fill found the data already waiting, so the data also
/// waited through the preceding backpressure and buffer acquisition.
const DATA_WAS_WAITING_NS: i64 = 50_000;

/// A stage of a buffer's way: its name, begin and end, and the node of the report's graph it belongs to (a pipeline, a source, or a
/// network edge).
#[derive(Clone, Debug, PartialEq)]
pub struct Segment {
    pub name: String,
    pub t0: i64,
    pub t1: i64,
    pub node: String,
}

#[derive(Clone, Debug)]
pub struct Chain {
    pub key: Key,
    /// Sinks receive formatted output, so a sink buffer's tuple count is the number of bytes it holds.
    pub bytes: u64,
    /// Contiguous: each segment begins where the previous one ended.
    pub segments: Vec<Segment>,
    pub query: String,
    pub warmup: bool,
    /// (worker index, key, pipeline) of every task on the way.
    pub tasks: HashSet<(usize, Key, u64)>,
}

impl Chain {
    pub fn start(&self) -> i64 {
        self.segments[0].t0
    }

    pub fn end(&self) -> i64 {
        self.segments[self.segments.len() - 1].t1
    }

    /// The latency of the buffer in ns.
    pub fn total(&self) -> i64 {
        self.end() - self.start()
    }
}

/// The walk could not reach the source: an event of the chain is missing.
#[derive(Debug)]
struct Incomplete;

type Walk = Result<Vec<Segment>, Incomplete>;

/// The latest entry at or before `limit`; the first of several at the same time.
fn latest<T: Copy>(entries: &[T], limit: i64, time: impl Fn(&T) -> i64) -> Result<T, Incomplete> {
    let mut best: Option<T> = None;
    for entry in entries {
        if time(entry) <= limit && best.is_none_or(|current| time(entry) > time(&current)) {
            best = Some(*entry);
        }
    }
    best.ok_or(Incomplete)
}

pub fn pipeline_node(worker: &Worker, pipeline: u64) -> String {
    format!("{}/P{pipeline}", worker.name)
}

/// A source is drawn once per pipeline it feeds.
pub fn source_node(worker: &Worker, pipeline: u64) -> String {
    format!("{}/S{pipeline}", worker.name)
}

fn segment(name: impl Into<String>, t0: i64, t1: i64, node: &str) -> Segment {
    Segment {
        name: name.into(),
        t0,
        t1,
        node: node.to_string(),
    }
}

/// Segments from the source buffer of `key` until `pipeline` of worker `w` finished with it at `end`. Adds every task on the way to
/// `tasks`.
fn walk(
    trace: &Trace,
    w: usize,
    key: Key,
    pipeline: u64,
    end: i64,
    tasks: &mut HashSet<(usize, Key, u64)>,
) -> Walk {
    let worker = &trace.workers[w];
    tasks.insert((w, key, pipeline));
    let execs = worker
        .execs
        .get(&(key, pipeline))
        .map_or(&[][..], Vec::as_slice);
    let label = worker.label(pipeline);
    let (execution, name) = if worker.is_network_sink(pipeline) {
        // A full network channel repeats the sink task; the first execution is when the buffer reached the sink.
        let first = execs
            .iter()
            .filter(|e| e.0 <= end)
            .min()
            .copied()
            .ok_or(Incomplete)?;
        (first, format!("network sink + retries {label}"))
    } else {
        (latest(execs, end, |e| e.0)?, format!("exec {label}"))
    };
    let enqueues = worker
        .enqueues
        .get(&(key, pipeline))
        .map_or(&[][..], Vec::as_slice);
    let enqueue = latest(enqueues, execution.0, |e| e.0)?;
    let node = pipeline_node(worker, pipeline);
    // A worker can start the task before the enqueuing thread returns from the enqueue call, e.g. when the enqueuing thread loses
    // its CPU after waking the worker. The enqueue then ends where the execution begins.
    let queued = enqueue.1.min(execution.0);
    // The handoff starts where the previous segment ended, e.g. a statistic listener between emit and enqueue.
    let segments = vec![
        segment(format!("handoff {label}"), enqueue.0, enqueue.0, &node),
        segment(format!("enqueue {label}"), enqueue.0, queued, &node),
        segment(format!("queue {label}"), queued, execution.0, &node),
        segment(name, execution.0, end, &node),
    ];

    let empty = HashSet::new();
    let predecessors = worker.predecessors.get(&pipeline).unwrap_or(&empty);
    let emits: Vec<(i64, Key, u64)> = worker.emits.get(&key).map_or(Vec::new(), |emits| {
        emits
            .iter()
            .filter(|e| predecessors.contains(&e.2))
            .copied()
            .collect()
    });
    if !emits.is_empty() {
        let (emitted, input_key, from_pipeline) = latest(&emits, enqueue.0, |e| e.0)?;
        let mut before = walk(trace, w, input_key, from_pipeline, emitted, tasks)?;
        before.extend(segments);
        return Ok(before);
    }

    if worker.network_fed.contains(&pipeline)
        && let Some(&received) = worker.receives.get(&(key, pipeline))
    {
        // Buffers of different queries can have the same key, so the channel decides which send this buffer came from.
        let channel = worker.source_channels.get(&pipeline).copied().unwrap_or(0);
        let sends = trace
            .sends
            .get(&(key, channel))
            .map_or(&[][..], Vec::as_slice);
        let (sent, s) = latest(sends, received, |e| e.0)?;
        let sender = &trace.workers[s];
        let sink = sender
            .sink_channels
            .iter()
            .find(|&(_, &tag)| tag == channel)
            .map(|(&sink, _)| sink)
            .ok_or(Incomplete)?;
        let source = source_node(worker, pipeline);
        let edge = format!("{}>{source}", pipeline_node(sender, sink));
        let mut hop = network_hop(
            sender,
            worker,
            key,
            channel,
            sent,
            received,
            &edge,
            &sender.label(sink),
        );
        hop.push(segment(
            format!("network source to engine {label}"),
            received,
            enqueue.0,
            &source,
        ));
        let mut before = walk(trace, s, key, sink, sent, tasks)?;
        before.extend(hop);
        before.extend(segments);
        return Ok(before);
    }

    let stages = worker.sources.get(&(key, pipeline));
    if let Some(pipe) = worker.pipe_fed.get(&pipeline)
        && let Some(&(received, upstream)) = worker.pipe_receives.get(&(key, pipeline))
    {
        // The pipe source copied the buffer the pipe sink of the writing query handed over, so the chain continues there.
        let sink = worker.pipe_sinks.get(pipe).copied().ok_or(Incomplete)?;
        let (_, emitted, _) = stages.and_then(|stages| stages.fill).ok_or(Incomplete)?;
        // A full pipe holds the buffer in the pipe sink until a later execution of the sink delivers it.
        let sink_execs = worker
            .execs
            .get(&(upstream, sink))
            .map_or(&[][..], Vec::as_slice);
        let written = latest(sink_execs, received, |e| e.0)?.1.min(received);
        let node = source_node(worker, pipeline);
        let mut before = walk(trace, w, upstream, sink, written, tasks)?;
        before.extend([
            segment(format!("pipe {pipe}"), written, received, &node),
            segment(
                format!("pipe source copy {label}"),
                received,
                emitted,
                &node,
            ),
            segment("source in-flight limit", emitted, enqueue.0, &node),
        ]);
        before.extend(segments);
        return Ok(before);
    }

    // Without an Emit link the buffer was produced outside of a task, e.g. a window flushed at end of stream.
    let Some(stages) = stages.filter(|_| worker.source_fed.contains(&pipeline)) else {
        return Err(Incomplete);
    };
    let Some((fill_start, emitted, first_data)) = stages.fill else {
        return Err(Incomplete);
    };
    let node = source_node(worker, pipeline);
    let mut source = if first_data != 0 && first_data - fill_start > DATA_WAS_WAITING_NS {
        vec![segment(
            "source fill (batching)",
            first_data,
            emitted,
            &node,
        )]
    } else if first_data != 0 {
        let (Some(backpressure), Some(buffer)) = (stages.backpressure, stages.buffer_wait) else {
            return Err(Incomplete);
        };
        vec![
            segment("source backpressure", backpressure.0, backpressure.1, &node),
            segment("source buffer wait", backpressure.1, buffer.1, &node),
            segment("source fill (batching)", buffer.1, emitted, &node),
        ]
    } else {
        vec![segment(
            "source fill (batching)",
            fill_start,
            emitted,
            &node,
        )]
    };
    // Data that reached the host before the source got it waited for the source, e.g. in a driver's or the kernel's queue.
    if first_data != 0
        && let Some(arrived) = stages.arrived
        && arrived < source[0].t0
    {
        source.insert(0, segment("source receive", arrived, source[0].t0, &node));
    }
    source.push(segment("source in-flight limit", emitted, enqueue.0, &node));
    source.extend(segments);
    Ok(source)
}

/// Segments from NetSend on the sender to the network source taking the buffer on the receiver. Without the network layer's
/// steps, e.g. for untraced resends, the hop is a single segment. Named after the sending network sink, so the hops of a buffer
/// through several workers stay apart.
#[allow(clippy::too_many_arguments)]
fn network_hop(
    sender: &Worker,
    receiver: &Worker,
    key: Key,
    channel: u64,
    sent: i64,
    received: i64,
    edge: &str,
    sink_label: &str,
) -> Vec<Segment> {
    fn steps(worker: &Worker, step: NetStep, key: Key, channel: u64) -> &[i64] {
        worker
            .net_steps
            .get(&(step, key, channel))
            .map_or(&[][..], Vec::as_slice)
    }
    // The first step in [after, received]; a step at time 0 counts as missing, as in the Python stitcher this replaces.
    let first = |worker: &Worker, step, after: i64| {
        steps(worker, step, key, channel)
            .iter()
            .copied()
            .filter(|&t| after <= t && t <= received)
            .min()
            .filter(|&t| t != 0)
    };
    let last = |worker: &Worker, step, before: i64| {
        steps(worker, step, key, channel)
            .iter()
            .copied()
            .filter(|&t| t <= before)
            .max()
            .filter(|&t| t != 0)
    };
    let dequeued = first(sender, NetStep::Dequeue, sent);
    let encoded = dequeued.and_then(|dequeued| first(sender, NetStep::Encoded, dequeued));
    let queued = last(receiver, NetStep::Queued, received);
    let decoded = queued.and_then(|queued| last(receiver, NetStep::Decoded, queued));
    let (Some(dequeued), Some(encoded), Some(decoded), Some(queued)) =
        (dequeued, encoded, decoded, queued)
    else {
        return vec![segment(
            format!("network {sink_label}"),
            sent,
            received,
            edge,
        )];
    };
    vec![
        segment(
            format!("net sender queue {sink_label}"),
            sent,
            dequeued,
            edge,
        ),
        segment(format!("net encode {sink_label}"), dequeued, encoded, edge),
        segment(format!("net transfer {sink_label}"), encoded, decoded, edge),
        segment(
            format!("net receiver handoff {sink_label}"),
            decoded,
            queued,
            edge,
        ),
        segment(
            format!("net receiver queue {sink_label}"),
            queued,
            received,
            edge,
        ),
    ]
}

/// When the last pipeline finished its first execution. First executions pay one-time costs, such as faulting in the compiled code,
/// and buffers that arrive meanwhile queue up behind them.
pub fn warmup_end(trace: &Trace) -> i64 {
    let mut first: HashMap<(usize, u64), (i64, i64)> = HashMap::new();
    for (w, worker) in trace.workers.iter().enumerate() {
        for (&(_, pipeline), execs) in &worker.execs {
            let Some(&(start, end, _)) = execs.iter().min() else {
                continue;
            };
            let known = first
                .get(&(w, pipeline))
                .map_or(i64::MAX, |&(known, _)| known);
            if start < known {
                first.insert((w, pipeline), (start, end));
            }
        }
    }
    first.values().map(|&(_, end)| end).max().unwrap_or(0)
}

#[derive(Debug, Default)]
pub struct Stitched {
    pub chains: Vec<Chain>,
    /// Sink buffers whose walk missed an event.
    pub incomplete: usize,
    /// Chains dropped because they began during warm-up.
    pub warmup: usize,
}

/// Stitches the chain of every sink buffer. With `skip_warmup`, chains that began during warm-up are dropped; with `keep_warmup`,
/// they are kept and marked. A sink buffer without data, which only carries a watermark, ends no chain.
pub fn stitch(trace: &Trace, skip_warmup: bool, keep_warmup: bool) -> Stitched {
    let mut result = Stitched::default();
    let warm = if skip_warmup || keep_warmup {
        warmup_end(trace)
    } else {
        0
    };
    for (w, worker) in trace.workers.iter().enumerate() {
        let sinks: HashSet<u64> = worker
            .pipelines
            .iter()
            .filter(|&(&pipeline, (successors, _))| {
                successors.is_empty()
                    && !worker.is_network_sink(pipeline)
                    && !worker.is_pipe_sink(pipeline)
            })
            .map(|(&pipeline, _)| pipeline)
            .collect();
        for (&(key, pipeline), execs) in &worker.execs {
            if !sinks.contains(&pipeline) {
                continue;
            }
            for &(_, end, size) in execs {
                if size == 0 {
                    continue;
                }
                let mut tasks = HashSet::new();
                let Ok(segments) = walk(trace, w, key, pipeline, end, &mut tasks) else {
                    result.incomplete += 1;
                    continue;
                };
                let began = segments[0].t0;
                if began < warm && !keep_warmup {
                    result.warmup += 1;
                    continue;
                }
                // Consecutive segments share their boundary; rounding gaps go to the later segment.
                let mut previous = began;
                let stitched: Vec<Segment> = segments
                    .into_iter()
                    .map(|segment| {
                        let t0 = previous;
                        previous = previous.max(segment.t1);
                        Segment {
                            t0,
                            t1: previous,
                            ..segment
                        }
                    })
                    // Sub-microsecond handoffs and enqueues only clutter the charts.
                    .filter(|s| {
                        s.t1 - s.t0 >= 1000
                            || !(s.name.starts_with("handoff") || s.name.starts_with("enqueue"))
                    })
                    .collect();
                result.chains.push(Chain {
                    key,
                    bytes: size,
                    segments: stitched,
                    query: worker
                        .queries
                        .get(&pipeline)
                        .cloned()
                        .unwrap_or_else(|| "?".to_string()),
                    warmup: began < warm,
                    tasks,
                });
            }
        }
    }
    result
}
