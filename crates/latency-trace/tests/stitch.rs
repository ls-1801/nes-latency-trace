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

mod common;

use std::collections::HashMap;

use common::*;
use latency_trace::analyze::describe::{operators, short_description};
use latency_trace::analyze::report::{counter_series, open_spans};
use latency_trace::analyze::{analyze, stitch};
use latency_trace::model::{CpuInterval, CpuState, Key, NetStep, Trace, channel_tag};
use latency_trace::parse;

const SOURCE: u16 = 0;
const ENGINE: u16 = 1;
const RAW: Key = Key(1, 1, 1);
const FORMATTED: Key = Key(1, 1, 2);
const WINDOW: Key = Key(9, 1, 1);

fn load(dir: &std::path::Path) -> Trace {
    parse::load(&parse::read_traces(dir).expect("traces"), true).expect("trace loads")
}

fn us(t: i64) -> i64 {
    t / US as i64
}

/// Synthetic two-worker trace: source -> formatter -> network sink | network source -> window build -> probe -> sink.
fn two_workers(dir: &std::path::Path) {
    let c1 = channel_tag("c1");
    let mut a = vec![
        counter(5 * US, 1, 3),
        counter(9 * US, 1, -1),
        // The source spans only learn the key when the fill ends.
        begin_keyless(SOURCE_BACKPRESSURE, 0, SOURCE),
        end_keyless(SOURCE_BACKPRESSURE, 10 * US, SOURCE),
        begin_keyless(SOURCE_BUFFER_WAIT, 10 * US, SOURCE),
        end_keyless(SOURCE_BUFFER_WAIT, 20 * US, SOURCE),
        begin_keyless(SOURCE_FILL, 20 * US, SOURCE),
        end(SOURCE_FILL, 300 * US, SOURCE, RAW, 1, 100 * US),
    ];
    // The source thread returns from the enqueue only after the worker started the task.
    a.extend(span(ENQUEUE, RAW, 310 * US, 335 * US, 1, SOURCE, 0));
    // The formatter enqueues its output while it executes, so the enqueue nests inside the execution.
    a.push(begin(EXEC, 330 * US, ENGINE, RAW, 1));
    a.push(emit(FORMATTED, 350 * US, 1, RAW));
    a.extend(span(ENQUEUE, FORMATTED, 351 * US, 352 * US, 2, ENGINE, 0));
    a.push(end(EXEC, 360 * US, ENGINE, RAW, 1, 0));
    a.extend(span(EXEC, FORMATTED, 400 * US, 410 * US, 2, ENGINE, 0));
    // Waits for the next task belong to no buffer; the worker still waits when the trace ends.
    a.extend(span(
        TASK_QUEUE_WAIT,
        Key::NONE,
        365 * US,
        395 * US,
        0,
        ENGINE,
        0,
    ));
    a.push(begin_keyless(TASK_QUEUE_WAIT, 450 * US, ENGINE));
    a.push(point(NET_SEND, FORMATTED, 500 * US, 0));
    // Another query's sink sends a buffer with the same key on its own channel, after this one.
    a.push(net(NET_SEND, FORMATTED, 550 * US, channel_tag("other")));
    // The network layer takes the buffer from the sender queue and serializes it.
    a.push(net("net dequeue", FORMATTED, 520 * US, c1));
    a.push(net("net encoded", FORMATTED, 530 * US, c1));
    write(
        dir,
        1,
        0,
        0,
        "query q(distributed=Q1)\nsource 1 1 GeneratorSource\npipeline 1 2 InputFormatter\npipeline 2 - NetworkSink(connectionId: b:9090, channelId: c1)\n\
         query u(distributed=Untraced)\nsource 7 7 GeneratorSource\npipeline 7 - PrintSink\ncounter 1 task_queue_admission\n\
         thread 1 4402 WorkerThread-0\n",
        &a,
        "host",
    );
    // Worker B: its steady clock is 1000us ahead of the system clock.
    let mut b = vec![
        net("net decoded", FORMATTED, 1560 * US, c1),
        net("net queued", FORMATTED, 1580 * US, c1),
    ];
    b.push(point(NET_RECV, FORMATTED, 1600 * US, 3));
    // A source of another query with the same originId must not shadow the events above.
    b.extend(span(SOURCE_FILL, FORMATTED, 1000 * US, 1010 * US, 99, 5, 0));
    b.extend(span(ENQUEUE, FORMATTED, 1620 * US, 1630 * US, 3, SOURCE, 0));
    b.push(begin(EXEC, 1650 * US, ENGINE, FORMATTED, 3));
    b.push(emit(WINDOW, 1660 * US, 3, FORMATTED));
    b.extend(span(ENQUEUE, WINDOW, 1661 * US, 1661 * US, 4, ENGINE, 0));
    b.push(end(EXEC, 1670 * US, ENGINE, FORMATTED, 3, 0));
    b.push(begin(EXEC, 1680 * US, ENGINE, WINDOW, 4));
    b.push(emit(WINDOW, 1700 * US, 4, WINDOW));
    b.extend(span(ENQUEUE, WINDOW, 1701 * US, 1701 * US, 5, ENGINE, 0));
    b.push(end(EXEC, 1710 * US, ENGINE, WINDOW, 4, 0));
    b.extend(span(EXEC, WINDOW, 1750 * US, 1800 * US, 5, ENGINE, 280));
    // A sink buffer that only carries a watermark ends no chain.
    b.extend(span(EXEC, Key(9, 9, 9), 1782 * US, 1783 * US, 5, 2, 0));
    // Tracing was turned on while this buffer was in flight, so only its last execution was recorded.
    b.extend(span(ENQUEUE, Key(5, 5, 5), 1760 * US, 1761 * US, 5, 2, 0));
    b.extend(span(EXEC, Key(5, 5, 5), 1770 * US, 1780 * US, 5, 2, 28));
    // A probe that is still running when the trace ends, and an end whose begin was not recorded.
    b.push(begin(EXEC, 1790 * US, 3, Key(9, 2, 1), 4));
    b.push(end(EXEC, 1795 * US, 4, Key(9, 3, 1), 4, 0));
    write(
        dir,
        2,
        2000 * US,
        1000 * US,
        "query q2(distributed=Q1)\nsource 1 3 SourceThread(implementation:NetworkSource(c1))\npipeline 3 4 WindowBuild\npipeline 4 5 Probe\npipeline 5 - PrintSink\n",
        &b,
        "host",
    );
    // A thread of another process asks to wake the engine thread of worker A at 321us; it is woken at 325us, waits 5us for a CPU,
    // runs the formatter and sleeps from 362us.
    std::fs::write(
        dir.join("sched.txt"),
        "producer-77 [003] d.... 0.000321: sched_waking: comm=WorkerThread-0 pid=4402 prio=120 target_cpu=001\n\
         <idle>-0 [001] dNh.. 0.000325: sched_wakeup: comm=WorkerThread-0 pid=4402 prio=120 target_cpu=001\n\
         <idle>-0 [001] d.... 0.000330: sched_switch: prev_comm=swapper/1 prev_pid=0 prev_prio=120 prev_state=R ==> next_comm=WorkerThread-0 next_pid=4402 next_prio=120\n\
         WorkerThread-0-4402 [001] d.... 0.000340: sched_switch: prev_comm=WorkerThread-0 prev_pid=4402   other-9 [002] d.... 0.000341: sched_switch: prev_comm=other prev_pid=9 prev_prio=120 prev_state=S ==> next_comm=x next_pid=4402 next_prio=120\n\
         WorkerThread-0-4402 [001] d.... 0.000362: sched_switch: prev_comm=WorkerThread-0 prev_pid=4402 prev_prio=120 prev_state=S ==> next_comm=swapper/1 next_pid=0 next_prio=120\n",
    )
    .expect("sched written");
}

#[test]
fn a_buffer_is_followed_across_two_workers() {
    let dir = TempDir::new("two-workers");
    two_workers(dir.path());
    let trace = load(dir.path());
    let us_ = US as i64;

    // A record cut off and glued to the next one is skipped, so the thread runs from 330us until it sleeps at 362us.
    assert_eq!(
        trace.workers[0].cpu[&ENGINE],
        vec![
            CpuInterval {
                t0: 321 * us_,
                t1: 325 * us_,
                state: CpuState::WakeRequested,
                waker: "producer-77".into()
            },
            CpuInterval {
                t0: 325 * us_,
                t1: 330 * us_,
                state: CpuState::Runnable,
                waker: String::new()
            },
            CpuInterval {
                t0: 330 * us_,
                t1: 362 * us_,
                state: CpuState::Running,
                waker: String::new()
            },
        ]
    );
    // Every pipeline runs once here, so the only chain starts during warm-up.
    assert!(stitch(&trace, true, false).chains.is_empty());
    let stitched = stitch(&trace, false, false);
    assert_eq!(
        (stitched.incomplete, stitched.chains.len()),
        (1, 1),
        "the buffer in flight when tracing began is incomplete"
    );
    let chain = &stitched.chains[0];
    assert_eq!(chain.segments[0].name, "source fill");
    let durations: HashMap<&str, i64> = chain
        .segments
        .iter()
        .map(|s| (s.name.as_str(), us(s.t1 - s.t0)))
        .collect();
    assert_eq!(
        durations["enqueue P1 InputFormatter"], 20,
        "the enqueue ends where the execution begins"
    );
    assert_eq!(durations["exec P1 InputFormatter"], 20);
    assert_eq!((chain.query.as_str(), chain.bytes), ("Q1", 280));
    let network: HashMap<&str, i64> = chain
        .segments
        .iter()
        .filter(|s| s.name.starts_with("net "))
        .map(|s| (s.name.trim_end_matches(" P2 NetworkSink"), us(s.t1 - s.t0)))
        .collect();
    assert_eq!(
        network,
        HashMap::from([
            ("net sender queue", 20),
            ("net encode", 10),
            ("net transfer", 30),
            ("net receiver handoff", 20),
            ("net receiver queue", 20)
        ])
    );
    assert_eq!(chain.start(), 100 * us_, "latency starts at first data");
    assert_eq!(
        chain.end(),
        800 * us_,
        "sink exec end on worker B in system time"
    );
    assert!(
        chain
            .segments
            .windows(2)
            .all(|pair| pair[0].t1 == pair[1].t0),
        "segments are contiguous"
    );
    assert_eq!(chain.total(), 700 * us_);

    assert_eq!(
        counter_series(&trace),
        vec![(
            "task_queue_admission".to_string(),
            "host:1".to_string(),
            vec![(5 * us_, 3), (9 * us_, -1), (550 * us_, -1)]
        )]
    );
    let spans = open_spans(&trace);
    assert_eq!(
        spans
            .iter()
            .map(|s| (s.0.as_str(), s.3.as_str()))
            .collect::<Vec<_>>(),
        vec![("exec", "9/2/1")]
    );
    assert_eq!(
        spans[0].4,
        (1800.0 - 1790.0) / 1000.0,
        "open for the time until the last event"
    );
    assert_eq!(trace.workers.iter().map(|w| w.unpaired).sum::<u64>(), 1);

    let data = analyze(&trace, &stitched.chains);
    let json = serde_json::to_string(&data).expect("serializes");
    assert!(
        json.contains("\"network\":true"),
        "the network edge between the query fragments"
    );
    assert!(
        !json.contains("Untraced"),
        "the graph only shows traced queries"
    );
    let activity = &data.activity["0"];
    let lane = activity
        .lanes
        .iter()
        .find(|lane| lane.0 == 0 && lane.1 == ENGINE)
        .expect("engine lane of worker A");
    assert_eq!(lane.2, "WorkerThread-0");
    let spans: Vec<(&str, i64, i64, &str, u8)> = lane
        .3
        .iter()
        .map(|s| (data.span_names[s.2].as_str(), s.0, s.1, s.5.as_str(), s.7))
        .collect();
    assert!(
        spans.contains(&("task queue wait", 365 - 100, 30, "", 0)),
        "{spans:?}"
    );
    assert!(
        spans.contains(&("untraced work", 410 - 100, 40, "", 0)),
        "gaps between spans of a worker thread are untraced work"
    );
    let marked = |key: &str| {
        spans.iter().any(|&(name, _, _, span_key, relevant)| {
            name == "exec" && span_key == key && relevant == 1
        })
    };
    assert!(
        marked("1/1/1") && marked("1/1/2"),
        "the chain's executions are marked"
    );
    let cpu: Vec<(i64, i64, u8)> = lane.4.iter().map(|c| (c.0, c.1, c.2)).collect();
    assert_eq!(
        cpu,
        vec![(221, 4, 2), (225, 5, 1), (230, 32, 0)],
        "CPU states relative to the chain's start"
    );
}

#[test]
fn clocks_of_different_hosts_are_aligned() {
    // Host b's clock is 1000us ahead. Each direction of a hop takes 30us; the third buffer waited 200us more on its way out, so
    // its round trip is longer and it does not count.
    let dir = TempDir::new("clocks");
    let c9 = channel_tag("c9");
    let (mut sender, mut receiver) = (Vec::new(), Vec::new());
    for (seq, extra) in [(1u64, 0u64), (2, 0), (3, 200)] {
        let start = seq * 1000 * US;
        let key = Key(1, seq, 1);
        sender.extend(span(EXEC, key, start, start + 10 * US, 1, ENGINE, 0));
        sender.push(net("net encoded", key, start + 20 * US, c9));
        sender.push(net(
            "net acked",
            key,
            start + 20 * US + 30 * US + extra * US + 5 * US + 30 * US,
            c9,
        ));
        let decoded = start + 20 * US + 30 * US + extra * US + 1000 * US;
        receiver.push(net("net decoded", key, decoded, c9));
        receiver.push(net("net queued", key, decoded + 5 * US, c9));
    }
    write(
        dir.path(),
        1,
        0,
        0,
        "query q(distributed=Q2)\nsource 1 1 GeneratorSource\npipeline 1 - NetworkSink(connectionId: b:9090, channelId: c9)\nthread 1 7 WorkerThread-0\n",
        &sender,
        "a",
    );
    write(
        dir.path(),
        2,
        0,
        0,
        "query q2(distributed=Q2)\nsource 1 3 SourceThread(implementation:NetworkSource(c9))\npipeline 3 - PrintSink\nthread 1 7 WorkerThread-0\n",
        &receiver,
        "b",
    );
    // Each host has its own scheduling events, and the OS thread id 7 exists on both.
    std::fs::write(
        dir.path().join("sched.a.txt"),
        "WorkerThread-0-7 [001] d.... 0.001000: sched_switch: prev_comm=x prev_pid=7 prev_prio=120 prev_state=R ==> next_comm=y next_pid=8 next_prio=120\n\
         y-8 [001] d.... 0.001004: sched_switch: prev_comm=y prev_pid=8 prev_prio=120 prev_state=S ==> next_comm=x next_pid=7 next_prio=120\n",
    )
    .expect("sched written");
    let inputs = parse::read_traces(dir.path()).expect("traces");
    let uncorrected = parse::load(&inputs, false).expect("loads");
    assert_eq!(
        parse::clock::corrections(&uncorrected.workers),
        HashMap::from([("b".to_string(), -1000 * US as i64)])
    );
    let trace = parse::load(&inputs, true).expect("loads");
    let (a, b) = (&trace.workers[0], &trace.workers[1]);
    assert_eq!(
        (a.clock_correction, b.clock_correction),
        (0, -1000 * US as i64)
    );
    assert_eq!(
        b.net_steps[&(NetStep::Decoded, Key(1, 1, 1), c9)],
        vec![1050 * US as i64],
        "host b's events are on host a's clock"
    );
    assert_eq!(
        a.cpu[&1],
        vec![CpuInterval {
            t0: 1000 * US as i64,
            t1: 1004 * US as i64,
            state: CpuState::Runnable,
            waker: String::new()
        }]
    );
    assert!(
        b.cpu.is_empty(),
        "scheduling events belong to their host only"
    );
}

#[test]
fn a_chain_continues_through_a_pipe_into_the_writing_query() {
    // The pipe source gives the buffer a new key, the pipe recv links it to the key it had in the writing query. The pipe sink is
    // not an output, so the writing query adds no chain of its own.
    let dir = TempDir::new("pipe");
    const PIPE_SOURCE: u16 = 2;
    let (upstream, downstream) = (Key(1, 1, 1), Key(3, 1, 1));
    let mut events = Vec::new();
    events.extend(span(SOURCE_FILL, upstream, 0, 50 * US, 1, SOURCE, 0));
    events.extend(span(ENQUEUE, upstream, 60 * US, 61 * US, 1, SOURCE, 0));
    events.extend(span(EXEC, upstream, 100 * US, 150 * US, 1, ENGINE, 0));
    // The pipe source waits on the pipe from 20us and reads the buffer while the pipe sink still executes.
    events.push(begin_keyless(SOURCE_FILL, 20 * US, PIPE_SOURCE));
    events.push(ev(
        0,
        INSTANT,
        160 * US,
        "pipe recv",
        vec![
            ("key", V::K(downstream)),
            ("upstream", V::K(upstream)),
            ("pipeline", V::U(2)),
            ("received", V::U(140 * US)),
        ],
    ));
    events.push(end(
        SOURCE_FILL,
        160 * US,
        PIPE_SOURCE,
        downstream,
        2,
        140 * US,
    ));
    events.extend(span(
        SOURCE_IN_FLIGHT_WAIT,
        downstream,
        160 * US,
        170 * US,
        2,
        PIPE_SOURCE,
        0,
    ));
    events.extend(span(
        ENQUEUE,
        downstream,
        170 * US,
        171 * US,
        2,
        PIPE_SOURCE,
        0,
    ));
    events.extend(span(EXEC, downstream, 180 * US, 200 * US, 2, ENGINE, 28));
    write(
        dir.path(),
        1,
        0,
        0,
        "query up(distributed=Up)\nsource 1 1 GeneratorSource\npipeline 1 - PipeSink(pipe_name=p)\n\
         query down(distributed=Down)\nsource 2 2 SourceThread(implementation: PipeSource(pipe_name=p))\npipeline 2 - PrintSink\n",
        &events,
        "host",
    );
    let trace = load(dir.path());
    let stitched = stitch(&trace, false, false);
    assert_eq!((stitched.incomplete, stitched.chains.len()), (0, 1));
    let chain = &stitched.chains[0];
    let durations: HashMap<&str, i64> = chain
        .segments
        .iter()
        .map(|s| (s.name.as_str(), us(s.t1 - s.t0)))
        .collect();
    assert_eq!(
        durations["exec P1 PipeSink"], 40,
        "the pipe sink executes until the pipe source reads the buffer"
    );
    assert_eq!(
        (
            durations["pipe source copy P2 PrintSink"],
            durations["source in-flight wait"]
        ),
        (20, 10)
    );
    assert_eq!(
        (chain.start(), chain.end()),
        (0, 200 * US as i64),
        "from the writing query's source"
    );
    assert_eq!(chain.query, "Down");
    let json = serde_json::to_string(&analyze(&trace, &stitched.chains)).expect("serializes");
    assert!(
        json.contains(r#""from":"host:1/P1","to":"host:1/S2""#),
        "the pipe edge"
    );
}

#[test]
fn data_that_waited_before_the_source_got_it_is_source_receive() {
    // The data reached the host at 100us, as the source's driver reports, but the source only got it at 250us.
    let dir = TempDir::new("arrived");
    let frame = Key(1, 1, 1);
    let mut events = vec![
        begin_keyless(SOURCE_FILL, 20 * US, SOURCE),
        ev(
            SOURCE,
            END,
            300 * US,
            SOURCE_FILL,
            vec![
                ("key", V::K(frame)),
                ("pipeline", V::U(1)),
                ("firstData", V::U(250 * US)),
                ("arrived", V::U(100 * US)),
            ],
        ),
    ];
    events.extend(span(ENQUEUE, frame, 310 * US, 311 * US, 1, SOURCE, 0));
    events.extend(span(EXEC, frame, 320 * US, 330 * US, 1, ENGINE, 28));
    write(
        dir.path(),
        1,
        0,
        0,
        "query q(distributed=Q)\nsource 1 1 SourceThread(implementation: VideoSource)\npipeline 1 - PrintSink\n",
        &events,
        "host",
    );
    let stitched = stitch(&load(dir.path()), false, false);
    assert_eq!((stitched.incomplete, stitched.chains.len()), (0, 1));
    let chain = &stitched.chains[0];
    let durations: HashMap<&str, i64> = chain
        .segments
        .iter()
        .map(|s| (s.name.as_str(), us(s.t1 - s.t0)))
        .collect();
    assert_eq!(
        (durations["source receive"], durations["source fill"]),
        (150, 50)
    );
    assert_eq!(
        chain.start(),
        100 * US as i64,
        "latency starts when the data reached the host"
    );
}

#[test]
fn operators_and_what_they_compute_are_read_from_the_stage_description() {
    let stage = "CompiledExecutablePipelineStage(PhysicalOperator(NES::ScanPhysicalOperator)\tPhysicalOperator(NES::MapPhysicalOperator): \
                 MAP(opId: 7, FACE = f(A, B) -> x)\tPhysicalOperator(NES::AsOfJoinPhysicalOperator<false>)\tPhysicalOperator(NES::EmitPhysicalOperator))";
    let pairs = |list: &[(&str, &str)]| {
        list.iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        operators(stage),
        pairs(&[
            ("Scan", ""),
            ("Map", "MAP(opId: 7, FACE = f(A, B) -> x)"),
            ("AsOfJoin", ""),
            ("Emit", "")
        ])
    );
    assert_eq!(
        operators(
            "CompiledExecutablePipelineStage(PhysicalOperator(NES::ScanPhysicalOperator) -> PhysicalOperator(NES::EmitPhysicalOperator))"
        ),
        pairs(&[("Scan", ""), ("Emit", "")]),
        "traces of workers that did not describe operators"
    );
    assert_eq!(short_description(stage), "compiled pipeline");
    assert_eq!(
        short_description(
            "  SourceThread(   originId: 2   source implementation:NetworkSource(abc))"
        ),
        "NetworkSource"
    );
}

/// Segments of the only chain of a one-worker trace with one source feeding `pipeline 1 - PrintSink`, as (name, duration in us).
fn one_chain(name: &str, events: &[Ev]) -> Vec<(String, i64)> {
    let dir = TempDir::new(name);
    write(
        dir.path(),
        1,
        0,
        0,
        "query q(distributed=Q)\nsource 1 1 GeneratorSource\npipeline 1 - PrintSink\n",
        events,
        "host",
    );
    let stitched = stitch(&load(dir.path()), false, false);
    assert_eq!((stitched.incomplete, stitched.chains.len()), (0, 1));
    stitched.chains[0]
        .segments
        .iter()
        .map(|s| (s.name.clone(), us(s.t1 - s.t0)))
        .collect()
}

fn named(segments: &[(&str, i64)]) -> Vec<(String, i64)> {
    segments
        .iter()
        .map(|&(name, d)| (name.to_string(), d))
        .collect()
}

#[test]
fn time_that_no_event_covers_is_untraced() {
    // The source waits 100us for an in-flight slot, but this trace has no span for the wait.
    let key = Key(1, 1, 1);
    let mut events = vec![
        begin_keyless(SOURCE_FILL, 0, SOURCE),
        end(SOURCE_FILL, 10 * US, SOURCE, key, 1, 0),
    ];
    events.extend(span(ENQUEUE, key, 110 * US, 115 * US, 1, SOURCE, 0));
    events.extend(span(EXEC, key, 120 * US, 130 * US, 1, ENGINE, 28));
    assert_eq!(
        one_chain("untraced", &events),
        named(&[
            ("source fill", 10),
            ("untraced", 100),
            ("enqueue P1 PrintSink", 5),
            ("queue P1 PrintSink", 5),
            ("exec P1 PrintSink", 10),
        ])
    );

    // With the span, the wait is the source's.
    events.extend(span(
        SOURCE_IN_FLIGHT_WAIT,
        key,
        10 * US,
        110 * US,
        1,
        SOURCE,
        0,
    ));
    assert_eq!(
        one_chain("in-flight", &events),
        named(&[
            ("source fill", 10),
            ("source in-flight wait", 100),
            ("enqueue P1 PrintSink", 5),
            ("queue P1 PrintSink", 5),
            ("exec P1 PrintSink", 10),
        ])
    );
}

#[test]
fn a_dispatch_ends_the_queue() {
    let key = Key(1, 1, 1);
    let mut events = vec![
        begin_keyless(SOURCE_FILL, 0, SOURCE),
        end(SOURCE_FILL, 10 * US, SOURCE, key, 1, 0),
    ];
    events.extend(span(ENQUEUE, key, 10 * US, 15 * US, 1, SOURCE, 0));
    events.extend(span(DISPATCH, key, 40 * US, 45 * US, 1, ENGINE, 0));
    events.extend(span(EXEC, key, 47 * US, 60 * US, 1, ENGINE, 28));
    assert_eq!(
        one_chain("dispatch", &events),
        named(&[
            ("source fill", 10),
            ("enqueue P1 PrintSink", 5),
            ("queue P1 PrintSink", 25),
            ("dispatch P1 PrintSink", 5),
            ("untraced", 2),
            ("exec P1 PrintSink", 13),
        ])
    );
}

#[test]
fn a_full_channel_keeps_the_buffer_in_the_network_sink() {
    // The first execution finds the channel full, a later execution sends the buffer at 500us.
    let dir = TempDir::new("sink-backpressure");
    let c1 = channel_tag("c1");
    let key = Key(1, 1, 1);
    let mut a = vec![
        begin_keyless(SOURCE_FILL, 0, SOURCE),
        end(SOURCE_FILL, 10 * US, SOURCE, key, 1, 0),
    ];
    a.extend(span(ENQUEUE, key, 10 * US, 11 * US, 1, SOURCE, 0));
    a.extend(span(EXEC, key, 20 * US, 30 * US, 1, ENGINE, 0));
    a.extend(span(EXEC, Key(1, 2, 1), 490 * US, 510 * US, 1, ENGINE, 0));
    a.push(net(NET_SEND, key, 500 * US, c1));
    write(
        dir.path(),
        1,
        0,
        0,
        "query q(distributed=Q)\nsource 1 1 GeneratorSource\npipeline 1 - NetworkSink(connectionId: b:9090, channelId: c1)\n",
        &a,
        "a",
    );
    let mut b = vec![point(NET_RECV, key, 600 * US, 3)];
    b.extend(span(ENQUEUE, key, 600 * US, 601 * US, 3, SOURCE, 0));
    b.extend(span(EXEC, key, 610 * US, 620 * US, 3, ENGINE, 28));
    write(
        dir.path(),
        2,
        0,
        0,
        "query q(distributed=Q)\nsource 7 3 SourceThread(implementation:NetworkSource(c1))\npipeline 3 - PrintSink\n",
        &b,
        "b",
    );
    let stitched = stitch(&load(dir.path()), false, false);
    assert_eq!((stitched.incomplete, stitched.chains.len()), (0, 1));
    let names: Vec<(&str, i64)> = stitched.chains[0]
        .segments
        .iter()
        .map(|s| (s.name.as_str(), us(s.t1 - s.t0)))
        .collect();
    assert!(
        names.windows(2).any(|pair| pair
            == [
                ("exec P1 NetworkSink", 10),
                ("network sink backpressure P1 NetworkSink", 470)
            ]),
        "{names:?}"
    );
}
