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

//! What the parser reads from the trace files of all workers. Times are nanoseconds on the system clock of the first host, after
//! the clock offset (and the clock correction between hosts) is applied.

use std::collections::{HashMap, HashSet};
use std::fmt;

use indexmap::IndexMap;

use crate::analyze::describe::short_description;

/// Identifies a tuple buffer: origin id, sequence number, chunk number.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(pub u64, pub u64, pub u64);

impl Key {
    pub const NONE: Key = Key(0, 0, 0);
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.0, self.1, self.2)
    }
}

/// Event type names, see the structs in nes-common/include/Util/EventTrace.hpp.
pub mod names {
    pub const SOURCE_BACKPRESSURE: &str = "source backpressure";
    pub const SOURCE_BUFFER_WAIT: &str = "source buffer wait";
    pub const SOURCE_FILL: &str = "source fill";
    pub const SOURCE_IN_FLIGHT_WAIT: &str = "source in-flight wait";
    pub const ENQUEUE: &str = "enqueue";
    pub const DISPATCH: &str = "dispatch";
    pub const EXEC: &str = "exec";
    pub const TASK_QUEUE_WAIT: &str = "task queue wait";
    pub const EMIT: &str = "emit";
    pub const NET_SEND: &str = "net send";
    pub const NET_RECV: &str = "net recv";
    pub const PIPE_RECV: &str = "pipe recv";
    pub const COUNTER: &str = "counter";
    /// Gaps between the spans of a worker thread, which executes tasks of untraced queries or engine work in them.
    pub const UNTRACED_WORK: &str = "untraced work";
    /// Time of a chain between two recorded events that no event covers.
    pub const UNTRACED: &str = "untraced";
}

/// Category of the gaps of a worker thread in the report, after EventTrace::Category's work (0), wait (1) and other (2).
pub const UNTRACED: u8 = 3;

/// Steps of a traced buffer through the network layer; dequeue, encoded and acked happen on the sender, decoded and queued on the
/// receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NetStep {
    Dequeue,
    Encoded,
    Acked,
    Decoded,
    Queued,
}

impl NetStep {
    pub fn from_name(name: &str) -> Option<NetStep> {
        match name {
            "net dequeue" => Some(NetStep::Dequeue),
            "net encoded" => Some(NetStep::Encoded),
            "net acked" => Some(NetStep::Acked),
            "net decoded" => Some(NetStep::Decoded),
            "net queued" => Some(NetStep::Queued),
            _ => None,
        }
    }
}

/// A span of a thread. The field order is the sort order: by begin first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Span {
    pub t0: i64,
    pub t1: i64,
    pub name: String,
    pub category: u8,
    pub key: Key,
    pub pipeline: u64,
    pub tuples: u64,
}

/// What the OS scheduler did with a thread, from scripts/latency_sched.sh.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CpuState {
    Running = 0,
    Runnable = 1,
    WakeRequested = 2,
}

pub const CPU_STATES: [&str; 3] = ["running", "waiting for a CPU", "wake requested"];

/// An interval of a CPU state; the waking thread is set for wake requests. The field order is the sort order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CpuInterval {
    pub t0: i64,
    pub t1: i64,
    pub state: CpuState,
    pub waker: String,
}

/// Source stages of a buffer: the fill (begin, end, first data or 0), and when the data reached the host, if the source reports it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stages {
    pub fill: Option<(i64, i64, i64)>,
    pub arrived: Option<i64>,
}

/// An execution of a task: begin, end, and the tuples of its input buffer. The field order is the sort order.
pub type Execution = (i64, i64, u64);

/// A source of the plan: the pipelines it feeds, its description, and its query.
#[derive(Clone, Debug)]
pub struct PlanSource {
    pub successors: Vec<u64>,
    pub description: String,
    pub query: String,
}

/// A begin without an end when the trace ended.
#[derive(Clone, Debug)]
pub struct OpenSpan {
    pub stage: String,
    pub thread: u16,
    pub key: Key,
    pub pipeline: u64,
    pub since: i64,
}

#[derive(Debug, Default)]
pub struct Worker {
    /// `<hostname>:<pid>`.
    pub name: String,
    /// Pipeline id -> (successors, stage description), in the order of the plan.
    pub pipelines: IndexMap<u64, (Vec<u64>, String)>,
    pub predecessors: HashMap<u64, HashSet<u64>>,
    /// Pipelines fed directly by a source, and by a network source.
    pub source_fed: HashSet<u64>,
    pub network_fed: HashSet<u64>,
    /// Pipeline -> query name.
    pub queries: HashMap<u64, String>,
    /// Pipeline -> number of its query in the plan file, which lists every query the worker ran, also earlier instances of the
    /// same name.
    pub instances: HashMap<u64, i64>,
    pub plan_sources: Vec<PlanSource>,
    /// First successor of a source -> all its successors.
    pub siblings: HashMap<u64, Vec<u64>>,
    /// (key, pipeline) -> its executions.
    pub execs: IndexMap<(Key, u64), Vec<Execution>>,
    pub enqueues: HashMap<(Key, u64), Vec<(i64, i64)>>,
    /// (key, pipeline) -> [(begin, end)] of the source waiting for an in-flight slot before it enqueues the buffer.
    pub in_flight_waits: HashMap<(Key, u64), Vec<(i64, i64)>>,
    /// (key, pipeline) -> [(begin, end)] of a worker preparing the task after it took it from the queue.
    pub dispatches: HashMap<(Key, u64), Vec<(i64, i64)>>,
    /// Output key -> [(time, input key, pipeline)].
    pub emits: HashMap<Key, Vec<(i64, Key, u64)>>,
    pub sources: HashMap<(Key, u64), Stages>,
    /// (key, pipeline) -> when the network source received the buffer.
    pub receives: HashMap<(Key, u64), i64>,
    pub open_spans: Vec<OpenSpan>,
    /// Ends without a begin and begins without an end that a later begin superseded.
    pub unpaired: u64,
    /// The last event's time.
    pub end: i64,
    /// Trace thread -> its spans, sorted.
    pub spans: HashMap<u16, Vec<Span>>,
    pub net_steps: IndexMap<(NetStep, Key, u64), Vec<i64>>,
    /// Network sink pipeline -> channel tag.
    pub sink_channels: IndexMap<u64, u64>,
    /// Added to this host's event times to align its clock with the other hosts, see parse::clock.
    pub clock_correction: i64,
    /// System clock minus steady clock plus the clock correction, added to every event time.
    pub clock_offset: i64,
    /// Trace thread -> (OS thread id, thread name).
    pub thread_ids: IndexMap<u16, (u64, String)>,
    /// Trace thread -> its CPU states, sorted.
    pub cpu: HashMap<u16, Vec<CpuInterval>>,
    /// Pipeline fed by a network source -> channel tag.
    pub source_channels: HashMap<u64, u64>,
    /// Pipe name -> pipe sink pipeline.
    pub pipe_sinks: IndexMap<String, u64>,
    /// Pipeline fed by a pipe source -> pipe name.
    pub pipe_fed: HashMap<u64, String>,
    /// (key, pipeline) -> (when the pipe source received the buffer, key the buffer had in the writing query).
    pub pipe_receives: HashMap<(Key, u64), (i64, Key)>,
    pub counter_names: HashMap<u64, String>,
    /// Counter id -> [(time, value)], recorded on change.
    pub counters: IndexMap<u64, Vec<(i64, i64)>>,
}

impl Worker {
    pub fn description(&self, pipeline: u64) -> &str {
        self.pipelines
            .get(&pipeline)
            .map_or("?", |(_, description)| description.as_str())
    }

    pub fn label(&self, pipeline: u64) -> String {
        format!(
            "P{pipeline} {}",
            short_description(self.description(pipeline))
        )
    }

    pub fn is_network_sink(&self, pipeline: u64) -> bool {
        self.pipelines
            .get(&pipeline)
            .is_some_and(|(_, description)| description.starts_with("NetworkSink"))
    }

    pub fn is_pipe_sink(&self, pipeline: u64) -> bool {
        self.pipe_sinks.values().any(|&sink| sink == pipeline)
    }

    pub fn host(&self) -> &str {
        self.name
            .rsplit_once(':')
            .map_or(self.name.as_str(), |(host, _)| host)
    }
}

/// All workers of a trace, and the buffers handed to the network layer: (key, channel tag) -> [(time, sending worker)].
#[derive(Debug, Default)]
pub struct Trace {
    pub workers: Vec<Worker>,
    pub sends: HashMap<(Key, u64), Vec<(i64, usize)>>,
    /// Trace files read.
    pub files: usize,
    /// Problems with the input that did not stop the analysis, e.g. unreadable scheduling records.
    pub warnings: Vec<String>,
}

/// EventTrace::channelTag: FNV-1a of the channel id, never 0. Also EventTrace::queryTag of a printed QueryId.
pub fn channel_tag(channel_id: &str) -> u64 {
    let mut tag: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in channel_id.bytes() {
        tag = (tag ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    if tag == 0 { 1 } else { tag }
}
