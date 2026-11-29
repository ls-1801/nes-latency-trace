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

//! The analysis of one trace as the report page reads it: the stitched chains with interned stage and node names, the pipeline
//! graph, what the threads did around a selection of chains, open spans and counters. Times are relative to the first chain.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::Regex;
use serde::{Deserialize, Serialize};

use super::describe::{operators, short_description};
use super::stitch::{Chain, pipeline_node, source_node};
use crate::model::{CPU_STATES, Key, PlanSource, Span, Trace, UNTRACED, Worker, names};

/// Thread activity is exported for this many of the slowest chains and as many others, to bound the report's size.
const ACTIVITY_SLOWEST: usize = 200;
const ACTIVITY_SAMPLED: usize = 200;

static NETWORK_SOURCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"NetworkSource\(([^)]+)\)").expect("valid regex"));
static PIPE_SOURCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"PipeSource\(pipe_name=([^)]+)\)").expect("valid regex"));
static CHANNEL_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"channelId: ([\w-]+)").expect("valid regex"));

/// An analysis with the name it is shown under when several are compared in one report.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Analysis {
    pub label: String,
    pub data: AnalysisData,
}

/// A chain: query, start in ms since the first chain, output bytes, warm-up (0 or 1), key `origin/seq/chunk`, and its segments
/// as (stage, node, duration in us).
pub type ChainRow = (usize, f64, u64, u8, String, Vec<(usize, usize, i64)>);
/// A span of a thread lane: start and duration in us relative to the chain, span name, category, pipeline, key or "", tuples, and
/// whether it belongs to the chain (1) or not (0).
pub type LaneSpan = (i64, i64, usize, u8, u64, String, u64, u8);
/// A CPU state interval of a thread lane: start and duration in us, CPU state, waking thread.
pub type LaneCpu = (i64, i64, u8, String);
/// A thread: worker index, trace thread, name, spans, CPU states.
pub type Lane = (usize, u16, String, Vec<LaneSpan>, Vec<LaneCpu>);
/// A counter: name, worker, and its samples as (time, value).
pub type CounterSamples = (String, String, Vec<(i64, i64)>);
/// A span still open at the end of the trace: stage, pipeline label, `worker/thread`, key, open for ms.
pub type OpenRow = (String, String, String, String, f64);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnalysisData {
    pub stages: Vec<String>,
    pub nodes: Vec<String>,
    pub queries: Vec<String>,
    pub chains: Vec<ChainRow>,
    pub graph: Graph,
    pub workers: Vec<String>,
    /// Per worker: pipeline -> label, for the pipelines of traced queries.
    pub pipeline_labels: Vec<IndexMap<String, String>>,
    pub span_names: Vec<String>,
    /// Chain index -> what the threads did around it.
    pub activity: IndexMap<String, Activity>,
    pub cpu_states: Vec<String>,
    pub open: Vec<OpenRow>,
    pub counters: Vec<CounterSeries>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Activity {
    pub from: i64,
    pub to: i64,
    pub lanes: Vec<Lane>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CounterSeries {
    pub name: String,
    pub worker: String,
    /// ms since the first chain.
    pub t: Vec<f64>,
    pub v: Vec<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Graph {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphNode {
    pub id: String,
    pub label: String,
    pub what: String,
    pub detail: String,
    pub query: String,
    pub kind: String,
    pub worker: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphEdge {
    pub from: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<bool>,
}

/// Python's round(): to the nearest integer, ties to even.
fn round(value: f64) -> i64 {
    value.round_ties_even() as i64
}

/// Python's round(value, 3).
fn round3(value: f64) -> f64 {
    format!("{value:.3}").parse().unwrap_or(value)
}

fn interned(names: &mut IndexMap<String, usize>, name: &str) -> usize {
    if let Some(&index) = names.get(name) {
        return index;
    }
    let index = names.len();
    names.insert(name.to_string(), index);
    index
}

fn key_text(key: Key) -> String {
    if key == Key::NONE {
        String::new()
    } else {
        key.to_string()
    }
}

/// Builds the analysis of `chains`, which should include the warm-up chains (marked) so the page can show them on request.
pub fn analyze(trace: &Trace, chains: &[Chain]) -> AnalysisData {
    let mut stages = IndexMap::new();
    let mut nodes = IndexMap::new();
    let mut queries = IndexMap::new();
    let start = chains.iter().map(Chain::start).min().unwrap_or(0);
    let rows: Vec<ChainRow> = chains
        .iter()
        .map(|chain| {
            let segments = chain
                .segments
                .iter()
                .map(|s| {
                    (
                        interned(&mut stages, &s.name),
                        interned(&mut nodes, &s.node),
                        round((s.t1 - s.t0) as f64 / 1000.0),
                    )
                })
                .collect();
            (
                interned(&mut queries, &chain.query),
                round3((chain.start() - start) as f64 / 1e6),
                chain.bytes,
                u8::from(chain.warmup),
                chain.key.to_string(),
                segments,
            )
        })
        .collect();
    let traced: HashSet<&str> = chains.iter().map(|chain| chain.query.as_str()).collect();

    // Thread activity for the slowest chains and an even sample of the others.
    let mut by_total: Vec<usize> = (0..chains.len()).collect();
    by_total.sort_by_key(|&index| chains[index].total());
    let split = by_total.len().saturating_sub(ACTIVITY_SLOWEST);
    let (rest, slowest) = by_total.split_at(split);
    let step = (rest.len() / ACTIVITY_SAMPLED).max(1);
    let detail: BTreeSet<usize> = slowest
        .iter()
        .copied()
        .chain(rest.iter().copied().step_by(step))
        .collect();
    let mut span_names = IndexMap::new();
    let activity = detail
        .iter()
        .map(|&index| {
            (
                index.to_string(),
                thread_activity(&chains[index], trace, &mut span_names),
            )
        })
        .collect();

    AnalysisData {
        stages: stages.into_keys().collect(),
        nodes: nodes.into_keys().collect(),
        queries: queries.into_keys().collect(),
        chains: rows,
        graph: graph(trace, &chain_instances(chains, trace)),
        workers: trace
            .workers
            .iter()
            .map(|worker| worker.name.clone())
            .collect(),
        pipeline_labels: trace
            .workers
            .iter()
            .map(|worker| {
                worker
                    .pipelines
                    .keys()
                    .filter(|pipeline| {
                        worker
                            .queries
                            .get(pipeline)
                            .is_some_and(|query| traced.contains(query.as_str()))
                    })
                    .map(|&pipeline| {
                        (
                            pipeline.to_string(),
                            format!("{} · {}", worker.label(pipeline), worker.queries[&pipeline]),
                        )
                    })
                    .collect()
            })
            .collect(),
        span_names: span_names.into_keys().collect(),
        activity,
        cpu_states: CPU_STATES.iter().map(|state| state.to_string()).collect(),
        open: open_spans(trace),
        counters: counter_series(trace)
            .into_iter()
            .map(|(name, worker, samples)| CounterSeries {
                name,
                worker,
                t: samples
                    .iter()
                    .map(|&(t, _)| round3((t - start) as f64 / 1e6))
                    .collect(),
                v: samples.iter().map(|&(_, value)| value).collect(),
            })
            .collect(),
    }
}

/// The query instances, (worker, number in its plan file), that the chains passed through, including those that wrote the
/// chains' buffers into a pipe.
fn chain_instances(chains: &[Chain], trace: &Trace) -> HashSet<(usize, Option<i64>)> {
    chains
        .iter()
        .flat_map(|chain| {
            chain
                .tasks
                .iter()
                .map(|&(w, _, pipeline)| (w, trace.workers[w].instances.get(&pipeline).copied()))
        })
        .collect()
}

/// Sources, pipelines and sinks of the query `instances` (all of their pipelines, also the inputs of a join that the chains, which
/// follow the triggering buffer, did not take), with network edges between query fragments. The plan file lists every query the
/// worker ran, because tracing can be turned on while a query runs.
fn graph(trace: &Trace, instances: &HashSet<(usize, Option<i64>)>) -> Graph {
    let mut graph = Graph::default();
    let mut channels: HashMap<String, String> = HashMap::new();
    let mut pipes: HashMap<(usize, String), Vec<String>> = HashMap::new();
    let shown = |w: usize, worker: &Worker| -> HashSet<u64> {
        worker
            .pipelines
            .keys()
            .copied()
            .filter(|pipeline| instances.contains(&(w, worker.instances.get(pipeline).copied())))
            .collect()
    };
    for (w, worker) in trace.workers.iter().enumerate() {
        let shown = shown(w, worker);
        for (&pipeline, (successors, description)) in &worker.pipelines {
            if !shown.contains(&pipeline) {
                continue;
            }
            let kind = if worker.is_network_sink(pipeline) {
                "network sink"
            } else if successors.is_empty() {
                "sink"
            } else {
                "pipeline"
            };
            let detail: Vec<String> = operators(description)
                .into_iter()
                .map(|(name, what)| {
                    if what.is_empty() {
                        name
                    } else {
                        format!("{name}: {what}")
                    }
                })
                .collect();
            graph.nodes.push(GraphNode {
                id: pipeline_node(worker, pipeline),
                label: format!("P{pipeline}"),
                what: short_description(description).to_string(),
                detail: if detail.is_empty() {
                    description.clone()
                } else {
                    detail.join("\n")
                },
                query: worker.queries.get(&pipeline).cloned().unwrap_or_default(),
                kind: kind.to_string(),
                worker: worker.name.clone(),
            });
            graph
                .edges
                .extend(successors.iter().map(|&successor| GraphEdge {
                    from: pipeline_node(worker, pipeline),
                    to: pipeline_node(worker, successor),
                    id: None,
                    network: None,
                }));
        }
        for PlanSource {
            successors,
            description,
            query,
        } in &worker.plan_sources
        {
            if !successors.iter().any(|successor| shown.contains(successor)) {
                continue;
            }
            let network = NETWORK_SOURCE.captures(description);
            for &successor in successors {
                let node = source_node(worker, successor);
                graph.nodes.push(GraphNode {
                    id: node.clone(),
                    label: "source".to_string(),
                    what: short_description(description).to_string(),
                    detail: description.clone(),
                    query: query.clone(),
                    kind: if network.is_some() {
                        "network source"
                    } else {
                        "source"
                    }
                    .to_string(),
                    worker: worker.name.clone(),
                });
                graph.edges.push(GraphEdge {
                    from: node.clone(),
                    to: pipeline_node(worker, successor),
                    id: None,
                    network: None,
                });
                if let Some(channel) = &network {
                    channels.insert(channel[1].to_string(), node.clone());
                }
                if let Some(pipe) = PIPE_SOURCE.captures(description) {
                    pipes
                        .entry((w, pipe[1].to_string()))
                        .or_default()
                        .push(node.clone());
                }
            }
        }
    }
    for (w, worker) in trace.workers.iter().enumerate() {
        let shown = shown(w, worker);
        for (&pipeline, (_, description)) in &worker.pipelines {
            if !shown.contains(&pipeline) || !worker.is_network_sink(pipeline) {
                continue;
            }
            if let Some(channel) = CHANNEL_ID.captures(description)
                && let Some(source) = channels.get(&channel[1])
            {
                let sink = pipeline_node(worker, pipeline);
                graph.edges.push(GraphEdge {
                    id: Some(format!("{sink}>{source}")),
                    from: sink,
                    to: source.clone(),
                    network: Some(true),
                });
            }
        }
        for (name, &sink) in &worker.pipe_sinks {
            if shown.contains(&sink) {
                for source in pipes.get(&(w, name.clone())).map_or(&[][..], Vec::as_slice) {
                    graph.edges.push(GraphEdge {
                        from: pipeline_node(worker, sink),
                        to: source.clone(),
                        id: None,
                        network: None,
                    });
                }
            }
        }
    }
    graph
}

/// Begins without an end, oldest first.
pub fn open_spans(trace: &Trace) -> Vec<OpenRow> {
    let mut spans: Vec<OpenRow> = trace
        .workers
        .iter()
        .flat_map(|worker| {
            worker.open_spans.iter().map(move |span| {
                let label = if span.pipeline != 0 {
                    worker.label(span.pipeline)
                } else {
                    "-".to_string()
                };
                let key = if span.key == Key::NONE {
                    "-".to_string()
                } else {
                    span.key.to_string()
                };
                (
                    span.stage.clone(),
                    label,
                    format!("{}/{}", worker.name, span.thread),
                    key,
                    (worker.end - span.since) as f64 / 1e6,
                )
            })
        })
        .collect();
    spans.sort_by(|a, b| b.4.total_cmp(&a.4));
    spans
}

/// (name, worker, [(t, value)]) of every counter that recorded a sample. Values are only recorded when they change, so the last one
/// is repeated at the end of the trace.
pub fn counter_series(trace: &Trace) -> Vec<CounterSamples> {
    trace
        .workers
        .iter()
        .flat_map(|worker| {
            worker
                .counters
                .iter()
                .filter(|(_, samples)| !samples.is_empty())
                .map(|(id, samples)| {
                    let name = worker
                        .counter_names
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| format!("counter {id}"));
                    let mut samples = samples.clone();
                    samples.push((worker.end, samples[samples.len() - 1].1));
                    (name, worker.name.clone(), samples)
                })
        })
        .collect()
}

fn thread_role(spans: &[Span]) -> &'static str {
    if spans.iter().any(|span| span.name == names::TASK_QUEUE_WAIT) {
        "worker"
    } else if spans.iter().any(|span| {
        matches!(
            span.name.as_str(),
            names::SOURCE_BACKPRESSURE | names::SOURCE_BUFFER_WAIT | names::SOURCE_FILL
        )
    }) {
        "source"
    } else {
        "other"
    }
}

/// The workers a chain passed through, in order. Network nodes name both ends.
fn chain_workers(chain: &Chain, trace: &Trace) -> Vec<usize> {
    let mut involved = Vec::new();
    for segment in &chain.segments {
        for part in segment.node.split('>') {
            let name = part.split('/').next().unwrap_or("");
            if let Some(w) = trace.workers.iter().position(|worker| worker.name == name)
                && !involved.contains(&w)
            {
                involved.push(w);
            }
        }
    }
    involved
}

/// What the threads of the chain's workers did while the chain's buffer was on its way, in us relative to the chain's start. Gaps on
/// worker threads are untraced work; the CPU states need scripts/latency_sched.sh.
fn thread_activity(
    chain: &Chain,
    trace: &Trace,
    span_names: &mut IndexMap<String, usize>,
) -> Activity {
    let (start, end) = (chain.start(), chain.end());
    let pad = 500_000.max((end - start) / 10);
    let (low, high) = (start - pad, end + pad);
    let us = |t: i64| round((t - start) as f64 / 1000.0);
    let mut lanes = Vec::new();
    for w in chain_workers(chain, trace) {
        let worker = &trace.workers[w];
        // Threads can share a name, e.g. one DataSrc thread per source; their lanes must not collapse into one row.
        let mut name_counts: HashMap<&str, usize> = HashMap::new();
        for (_, name) in worker.thread_ids.values() {
            *name_counts.entry(name.as_str()).or_default() += 1;
        }
        let threads: BTreeSet<u16> = worker
            .spans
            .keys()
            .chain(worker.cpu.keys())
            .copied()
            .collect();
        for thread in threads {
            let spans = worker.spans.get(&thread).map_or(&[][..], Vec::as_slice);
            let role = thread_role(spans);
            // Steps back a few spans to catch spans that began before the window; spans of a thread barely overlap.
            let first = spans
                .partition_point(|span| span.t0 < low)
                .saturating_sub(4);
            let mut segments: Vec<LaneSpan> = Vec::new();
            let mut covered: Vec<(i64, i64)> = Vec::new();
            for span in &spans[first..] {
                if span.t0 >= high {
                    break;
                }
                if span.t1 <= low {
                    continue;
                }
                let (a, b) = (span.t0.max(low), span.t1.min(high));
                let relevant = u8::from(chain.tasks.contains(&(w, span.key, span.pipeline)));
                segments.push((
                    us(a),
                    round((b - a) as f64 / 1000.0),
                    interned(span_names, &span.name),
                    span.category,
                    span.pipeline,
                    key_text(span.key),
                    span.tuples,
                    relevant,
                ));
                covered.push((a, b));
            }
            if role == "worker" {
                covered.sort();
                covered.push((high, high));
                let mut position = low;
                for (a, b) in covered {
                    if a > position {
                        segments.push((
                            us(position),
                            round((a - position) as f64 / 1000.0),
                            interned(span_names, names::UNTRACED_WORK),
                            UNTRACED,
                            0,
                            String::new(),
                            0,
                            0,
                        ));
                    }
                    position = position.max(b);
                }
            }
            let cpu = worker.cpu.get(&thread).map_or(&[][..], Vec::as_slice);
            let first = cpu
                .partition_point(|interval| interval.t0 < low)
                .saturating_sub(1);
            let cpu_segments: Vec<LaneCpu> = cpu[first..]
                .iter()
                .filter(|interval| interval.t1 > low && interval.t0 < high)
                .map(|interval| {
                    let a = interval.t0.max(low);
                    (
                        us(a),
                        round((interval.t1.min(high) - a) as f64 / 1000.0),
                        interval.state as u8,
                        interval.waker.clone(),
                    )
                })
                .collect();
            if segments.is_empty() && cpu_segments.is_empty() {
                continue;
            }
            let known = worker
                .thread_ids
                .get(&thread)
                .map_or("", |(_, name)| name.as_str());
            let mut name = if known.is_empty() {
                format!("{role} thread {thread}")
            } else {
                known.to_string()
            };
            if name_counts.get(name.as_str()).copied().unwrap_or(0) > 1 {
                name = format!("{name} #{thread}");
            }
            lanes.push((w, thread, name, segments, cpu_segments));
        }
    }
    Activity {
        from: us(low),
        to: us(high),
        lanes,
    }
}
