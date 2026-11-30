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

//! Writes synthetic trace files in the format of the ring backend, with the event types as the C++ ring describes them.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use latency_trace::model::Key;

pub const US: u64 = 1000;
pub const BEGIN: u8 = 0;
pub const END: u8 = 1;
pub const INSTANT: u8 = 2;

pub const SOURCE_BACKPRESSURE: &str = "source backpressure";
pub const SOURCE_BUFFER_WAIT: &str = "source buffer wait";
pub const SOURCE_FILL: &str = "source fill";
pub const ENQUEUE: &str = "enqueue";
pub const SOURCE_IN_FLIGHT_WAIT: &str = "source in-flight wait";
pub const DISPATCH: &str = "dispatch";
pub const EXEC: &str = "exec";
pub const TASK_QUEUE_WAIT: &str = "task queue wait";
pub const EMIT: &str = "emit";
pub const NET_SEND: &str = "net send";
pub const NET_RECV: &str = "net recv";

/// Event type: name, id, category, fields in payload order with their kind (`k` key, `u` u64, `i` i64).
type EventType = (&'static str, u16, u8, &'static [(&'static str, char)]);
const TYPES: &[EventType] = &[
    ("source backpressure", 0, 1, &[]),
    ("source buffer wait", 1, 1, &[]),
    (
        "source fill",
        2,
        2,
        &[
            ("key", 'k'),
            ("pipeline", 'u'),
            ("firstData", 'u'),
            ("arrived", 'u'),
        ],
    ),
    ("enqueue", 3, 1, &[("key", 'k'), ("pipeline", 'u')]),
    (
        "exec",
        4,
        0,
        &[("key", 'k'), ("pipeline", 'u'), ("tuples", 'u')],
    ),
    ("task queue wait", 5, 1, &[]),
    (
        "emit",
        6,
        2,
        &[("output", 'k'), ("input", 'k'), ("pipeline", 'u')],
    ),
    ("net send", 7, 2, &[("key", 'k'), ("channel", 'u')]),
    (
        "net recv",
        8,
        2,
        &[("key", 'k'), ("pipeline", 'u'), ("received", 'u')],
    ),
    ("counter", 9, 2, &[("counter", 'u'), ("value", 'i')]),
    ("net dequeue", 10, 2, &[("key", 'k'), ("channel", 'u')]),
    ("net encoded", 11, 2, &[("key", 'k'), ("channel", 'u')]),
    ("net acked", 12, 2, &[("key", 'k'), ("channel", 'u')]),
    ("net decoded", 13, 2, &[("key", 'k'), ("channel", 'u')]),
    ("net queued", 14, 2, &[("key", 'k'), ("channel", 'u')]),
    (
        "pipe recv",
        15,
        2,
        &[
            ("key", 'k'),
            ("upstream", 'k'),
            ("pipeline", 'u'),
            ("received", 'u'),
        ],
    ),
    ("system submit query", 16, 2, &[("query", 'u')]),
    ("system start query", 17, 2, &[("query", 'u')]),
    ("system stop query", 18, 2, &[("query", 'u')]),
    ("query start", 19, 2, &[("query", 'u'), ("thread", 'u')]),
    (
        "query stop request",
        20,
        2,
        &[("query", 'u'), ("thread", 'u')],
    ),
    (
        "query stop",
        21,
        2,
        &[("query", 'u'), ("thread", 'u'), ("failed", 'u')],
    ),
    (
        "pipeline start",
        22,
        2,
        &[("query", 'u'), ("pipeline", 'u'), ("thread", 'u')],
    ),
    (
        "pipeline stop",
        23,
        2,
        &[("query", 'u'), ("pipeline", 'u'), ("thread", 'u')],
    ),
    (
        "task start",
        24,
        2,
        &[
            ("query", 'u'),
            ("pipeline", 'u'),
            ("task", 'u'),
            ("tuples", 'u'),
            ("thread", 'u'),
        ],
    ),
    (
        "task complete",
        25,
        2,
        &[
            ("query", 'u'),
            ("pipeline", 'u'),
            ("task", 'u'),
            ("thread", 'u'),
        ],
    ),
    (
        "task emit",
        26,
        2,
        &[
            ("query", 'u'),
            ("fromPipeline", 'u'),
            ("toPipeline", 'u'),
            ("task", 'u'),
            ("tuples", 'u'),
            ("thread", 'u'),
        ],
    ),
    (
        "task expired",
        27,
        2,
        &[
            ("query", 'u'),
            ("pipeline", 'u'),
            ("task", 'u'),
            ("thread", 'u'),
        ],
    ),
    (
        "source in-flight wait",
        28,
        1,
        &[("key", 'k'), ("pipeline", 'u')],
    ),
    ("dispatch", 29, 2, &[("key", 'k'), ("pipeline", 'u')]),
];

#[derive(Clone, Copy, Debug)]
pub enum V {
    K(Key),
    U(u64),
    I(i64),
}

/// A record: trace thread, kind, time, event type name, field values (absent fields are 0).
#[derive(Clone, Debug)]
pub struct Ev {
    pub thread: u16,
    pub kind: u8,
    pub time: u64,
    pub ty: &'static str,
    pub fields: Vec<(&'static str, V)>,
}

pub fn ev(
    thread: u16,
    kind: u8,
    time: u64,
    ty: &'static str,
    fields: Vec<(&'static str, V)>,
) -> Ev {
    Ev {
        thread,
        kind,
        time,
        ty,
        fields,
    }
}

fn name(text: &str) -> Vec<u8> {
    let mut out = (text.len() as u16).to_le_bytes().to_vec();
    out.extend(text.as_bytes());
    out
}

fn size(kind: char) -> usize {
    if kind == 'k' { 24 } else { 8 }
}

/// Writes `<dir>/t.<pid>.bin` with each record in its own chunk, and the plan next to it.
pub fn write(
    dir: &Path,
    pid: u64,
    steady: u64,
    system: u64,
    plan: &str,
    events: &[Ev],
    host: &str,
) -> PathBuf {
    let mut out = Vec::new();
    out.extend(b"NESLAT03");
    out.extend(pid.to_le_bytes());
    out.extend(steady.to_le_bytes());
    out.extend(system.to_le_bytes());
    let mut hostname = [0u8; 64];
    hostname[..host.len()].copy_from_slice(host.as_bytes());
    out.extend(hostname);
    out.extend((TYPES.len() as u16).to_le_bytes());
    for (type_name, id, category, fields) in TYPES {
        let payload: usize = fields.iter().map(|(_, kind)| size(*kind)).sum();
        out.extend(id.to_le_bytes());
        out.extend(name(type_name));
        out.push(*category);
        out.extend((payload as u32).to_le_bytes());
        out.extend((fields.len() as u16).to_le_bytes());
        let mut offset = 0u32;
        for (field, kind) in fields.iter() {
            out.extend(name(field));
            out.push(*kind as u8);
            out.extend(offset.to_le_bytes());
            offset += size(*kind) as u32;
        }
    }
    for event in events {
        let (_, id, _, fields) = TYPES
            .iter()
            .find(|(type_name, ..)| *type_name == event.ty)
            .expect("known event type");
        let mut record = id.to_le_bytes().to_vec();
        record.push(event.kind);
        record.extend(event.time.to_le_bytes());
        for (field, kind) in fields.iter() {
            let value = event
                .fields
                .iter()
                .find(|(name, _)| name == field)
                .map(|(_, value)| *value);
            match (kind, value) {
                ('k', Some(V::K(key))) => [key.0, key.1, key.2]
                    .iter()
                    .for_each(|part| record.extend(part.to_le_bytes())),
                ('k', _) => record.extend([0u8; 24]),
                (_, Some(V::U(value))) => record.extend(value.to_le_bytes()),
                (_, Some(V::I(value))) => record.extend(value.to_le_bytes()),
                _ => record.extend([0u8; 8]),
            }
        }
        out.extend(event.thread.to_le_bytes());
        out.extend((record.len() as u32).to_le_bytes());
        out.extend(record);
    }
    let path = dir.join(format!("t.{pid}.bin"));
    std::fs::write(&path, out).expect("trace file written");
    std::fs::write(path.with_extension("plan"), plan).expect("plan written");
    path
}

/// A fresh directory under the system temp directory, removed when dropped.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "latency-trace-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("temp dir created");
        TempDir(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn fields_of(stage: &str, key: Key, pipeline: u64, extra: u64) -> Vec<(&'static str, V)> {
    let mut fields = vec![("key", V::K(key)), ("pipeline", V::U(pipeline))];
    match stage {
        SOURCE_FILL => fields.push(("firstData", V::U(extra))),
        EXEC => fields.push(("tuples", V::U(extra))),
        _ => {}
    }
    fields
}

pub fn begin(stage: &'static str, t: u64, thread: u16, key: Key, pipeline: u64) -> Ev {
    ev(thread, BEGIN, t, stage, fields_of(stage, key, pipeline, 0))
}

pub fn begin_keyless(stage: &'static str, t: u64, thread: u16) -> Ev {
    begin(stage, t, thread, Key::NONE, 0)
}

pub fn end(stage: &'static str, t: u64, thread: u16, key: Key, pipeline: u64, extra: u64) -> Ev {
    ev(
        thread,
        END,
        t,
        stage,
        fields_of(stage, key, pipeline, extra),
    )
}

pub fn end_keyless(stage: &'static str, t: u64, thread: u16) -> Ev {
    end(stage, t, thread, Key::NONE, 0, 0)
}

pub fn span(
    stage: &'static str,
    key: Key,
    t0: u64,
    t1: u64,
    pipeline: u64,
    thread: u16,
    extra: u64,
) -> [Ev; 2] {
    [
        begin(stage, t0, thread, key, pipeline),
        end(stage, t1, thread, key, pipeline, extra),
    ]
}

pub fn emit(output: Key, t: u64, pipeline: u64, input: Key) -> Ev {
    ev(
        0,
        INSTANT,
        t,
        EMIT,
        vec![
            ("output", V::K(output)),
            ("input", V::K(input)),
            ("pipeline", V::U(pipeline)),
        ],
    )
}

/// A NetSend or NetRecv on channel `c1`.
pub fn point(stage: &'static str, key: Key, t: u64, pipeline: u64) -> Ev {
    ev(
        0,
        INSTANT,
        t,
        stage,
        vec![
            ("key", V::K(key)),
            ("pipeline", V::U(pipeline)),
            ("received", V::U(t)),
            ("channel", V::U(latency_trace::model::channel_tag("c1"))),
        ],
    )
}

pub fn net(step: &'static str, key: Key, t: u64, channel: u64) -> Ev {
    ev(
        8,
        INSTANT,
        t,
        step,
        vec![("key", V::K(key)), ("channel", V::U(channel))],
    )
}

pub fn counter(t: u64, id: u64, value: i64) -> Ev {
    ev(
        7,
        INSTANT,
        t,
        "counter",
        vec![("counter", V::U(id)), ("value", V::I(value))],
    )
}
