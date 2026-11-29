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

//! The self-describing `.bin` format of the ring backend, see nes-common/src/Util/EventTraceRing.cpp. All integers are little
//! endian:
//!
//! - header: magic `NESLAT03`, pid u64, steady clock u64, system clock u64 (both in ns at the same moment), hostname [u8; 64]
//! - schema: count u16, then per event type: id u16, name, category u8, payload size u32, field count u16, then per field:
//!   name, kind (`k` buffer key, `u` u64, `i` i64), offset u32. A name is a length u16 and that many bytes.
//! - chunks: trace thread u16, length u32, then records of that thread: type id u16, kind u8 (begin, end, instant), time u64,
//!   payload.

use std::collections::HashMap;

use crate::Result;
use crate::model::Key;

const MAGIC: &[u8; 8] = b"NESLAT03";
const HEADER_SIZE: usize = 8 + 8 + 8 + 8 + 64;
const CHUNK_SIZE: usize = 2 + 4;
const RECORD_SIZE: usize = 2 + 1 + 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Begin,
    End,
    Instant,
}

/// The payload fields any event type has. A field the event type does not have is 0, as for an absent field.
#[derive(Clone, Copy, Debug, Default)]
pub struct Record {
    pub kind: Option<Kind>,
    pub time: u64,
    pub key: Key,
    pub output: Key,
    pub input: Key,
    pub upstream: Key,
    pub pipeline: u64,
    pub tuples: u64,
    pub first_data: u64,
    pub arrived: u64,
    pub channel: u64,
    pub received: u64,
    pub counter: u64,
    pub value: i64,
    pub query: u64,
    pub thread: u64,
    pub failed: u64,
    pub task: u64,
    pub from_pipeline: u64,
    pub to_pipeline: u64,
}

#[derive(Clone, Copy, Debug)]
enum Slot {
    Key,
    Output,
    Input,
    Upstream,
    Pipeline,
    Tuples,
    FirstData,
    Arrived,
    Channel,
    Received,
    Counter,
    Value,
    Query,
    Thread,
    Failed,
    Task,
    FromPipeline,
    ToPipeline,
}

impl Slot {
    fn from_name(name: &str) -> Option<Slot> {
        Some(match name {
            "key" => Slot::Key,
            "output" => Slot::Output,
            "input" => Slot::Input,
            "upstream" => Slot::Upstream,
            "pipeline" => Slot::Pipeline,
            "tuples" => Slot::Tuples,
            "firstData" => Slot::FirstData,
            "arrived" => Slot::Arrived,
            "channel" => Slot::Channel,
            "received" => Slot::Received,
            "counter" => Slot::Counter,
            "value" => Slot::Value,
            "query" => Slot::Query,
            "thread" => Slot::Thread,
            "failed" => Slot::Failed,
            "task" => Slot::Task,
            "fromPipeline" => Slot::FromPipeline,
            "toPipeline" => Slot::ToPipeline,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug)]
pub struct EventType {
    pub name: String,
    /// EventTrace::Category: 0 work, 1 wait, 2 other.
    pub category: u8,
    pub size: usize,
    /// Fields the reader knows, with their offset in the payload. Others are skipped.
    fields: Vec<(Slot, usize)>,
}

pub struct TraceFile<'a> {
    pub pid: u64,
    pub steady: u64,
    pub system: u64,
    pub host: String,
    pub types: HashMap<u16, EventType>,
    data: &'a [u8],
    first_chunk: usize,
}

fn u16_at(data: &[u8], offset: usize) -> Result<u16> {
    let bytes = data
        .get(offset..offset + 2)
        .ok_or("trace file is truncated")?;
    Ok(u16::from_le_bytes(bytes.try_into().expect("two bytes")))
}

fn u32_at(data: &[u8], offset: usize) -> Result<u32> {
    let bytes = data
        .get(offset..offset + 4)
        .ok_or("trace file is truncated")?;
    Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
}

fn u64_at(data: &[u8], offset: usize) -> Result<u64> {
    let bytes = data
        .get(offset..offset + 8)
        .ok_or("trace file is truncated")?;
    Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
}

fn name_at(data: &[u8], offset: usize) -> Result<(String, usize)> {
    let length = usize::from(u16_at(data, offset)?);
    let bytes = data
        .get(offset + 2..offset + 2 + length)
        .ok_or("trace file is truncated")?;
    Ok((
        String::from_utf8_lossy(bytes).into_owned(),
        offset + 2 + length,
    ))
}

impl<'a> TraceFile<'a> {
    /// Reads the header and the schema of the trace file `data`; `name` names it in errors.
    pub fn parse(name: &str, data: &'a [u8]) -> Result<TraceFile<'a>> {
        if data.len() < HEADER_SIZE || &data[..8] != MAGIC {
            return Err(format!("{name}: not a latency trace").into());
        }
        let host_bytes = &data[32..HEADER_SIZE];
        let host_end = host_bytes
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(host_bytes.len());
        let mut file = TraceFile {
            pid: u64_at(data, 8)?,
            steady: u64_at(data, 16)?,
            system: u64_at(data, 24)?,
            host: String::from_utf8_lossy(&host_bytes[..host_end]).into_owned(),
            types: HashMap::new(),
            data,
            first_chunk: 0,
        };
        let mut offset = HEADER_SIZE;
        let count = u16_at(data, offset)?;
        offset += 2;
        for _ in 0..count {
            let id = u16_at(data, offset)?;
            let (name, next) = name_at(data, offset + 2)?;
            offset = next;
            let category = *data.get(offset).ok_or("trace file is truncated")?;
            let size = u32_at(data, offset + 1)? as usize;
            let field_count = u16_at(data, offset + 5)?;
            offset += 7;
            let mut fields = Vec::new();
            for _ in 0..field_count {
                let (field, next) = name_at(data, offset)?;
                let field_offset = u32_at(data, next + 1)? as usize;
                offset = next + 5;
                if let Some(slot) = Slot::from_name(&field) {
                    fields.push((slot, field_offset));
                }
            }
            file.types.insert(
                id,
                EventType {
                    name,
                    category,
                    size,
                    fields,
                },
            );
        }
        file.first_chunk = offset;
        Ok(file)
    }

    /// (trace thread, event type, record) of every record, in the order each thread recorded them. Stops at the first error.
    pub fn records(&self) -> Records<'_, 'a> {
        Records {
            file: self,
            offset: self.first_chunk,
            chunk_end: self.first_chunk,
            thread: 0,
        }
    }

    fn record_at(&self, offset: usize) -> Result<(&EventType, Record)> {
        let data = &self.data;
        let type_id = u16_at(data, offset)?;
        let event = self
            .types
            .get(&type_id)
            .ok_or_else(|| format!("unknown event type {type_id}"))?;
        let kind = match data.get(offset + 2) {
            Some(0) => Kind::Begin,
            Some(1) => Kind::End,
            Some(2) => Kind::Instant,
            _ => return Err("unknown record kind".into()),
        };
        let mut record = Record {
            kind: Some(kind),
            time: u64_at(data, offset + 3)?,
            ..Record::default()
        };
        let payload = offset + RECORD_SIZE;
        if payload + event.size > data.len() {
            return Err("trace file is truncated".into());
        }
        for &(slot, field_offset) in &event.fields {
            let at = payload + field_offset;
            match slot {
                Slot::Key | Slot::Output | Slot::Input | Slot::Upstream => {
                    let key = Key(
                        u64_at(data, at)?,
                        u64_at(data, at + 8)?,
                        u64_at(data, at + 16)?,
                    );
                    match slot {
                        Slot::Key => record.key = key,
                        Slot::Output => record.output = key,
                        Slot::Input => record.input = key,
                        _ => record.upstream = key,
                    }
                }
                Slot::Value => record.value = u64_at(data, at)? as i64,
                _ => {
                    let value = u64_at(data, at)?;
                    match slot {
                        Slot::Pipeline => record.pipeline = value,
                        Slot::Tuples => record.tuples = value,
                        Slot::FirstData => record.first_data = value,
                        Slot::Arrived => record.arrived = value,
                        Slot::Channel => record.channel = value,
                        Slot::Received => record.received = value,
                        Slot::Counter => record.counter = value,
                        Slot::Query => record.query = value,
                        Slot::Thread => record.thread = value,
                        Slot::Failed => record.failed = value,
                        Slot::Task => record.task = value,
                        Slot::FromPipeline => record.from_pipeline = value,
                        Slot::ToPipeline => record.to_pipeline = value,
                        _ => unreachable!("handled above"),
                    }
                }
            }
        }
        Ok((event, record))
    }
}

pub struct Records<'f, 'a> {
    file: &'f TraceFile<'a>,
    offset: usize,
    chunk_end: usize,
    thread: u16,
}

impl<'f, 'a> Iterator for Records<'f, 'a> {
    type Item = Result<(u16, &'f EventType, Record)>;

    fn next(&mut self) -> Option<Self::Item> {
        let data = &self.file.data;
        // A chunk can be empty, so the next record may be several chunk headers away.
        while self.offset >= self.chunk_end {
            if self.offset >= data.len() {
                return None;
            }
            let header = u16_at(data, self.offset)
                .and_then(|thread| Ok((thread, u32_at(data, self.offset + 2)?)));
            match header {
                Ok((thread, length)) => {
                    self.thread = thread;
                    self.offset += CHUNK_SIZE;
                    self.chunk_end = self.offset + length as usize;
                }
                Err(error) => {
                    self.offset = data.len();
                    self.chunk_end = self.offset;
                    return Some(Err(error));
                }
            }
        }
        match self.file.record_at(self.offset) {
            Ok((event, record)) => {
                self.offset += RECORD_SIZE + event.size;
                Some(Ok((self.thread, event, record)))
            }
            Err(error) => {
                self.offset = data.len();
                self.chunk_end = self.offset;
                Some(Err(error))
            }
        }
    }
}
