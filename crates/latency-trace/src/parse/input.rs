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

//! The files of one run, from disk or from memory (e.g. files dropped into the web app).
//!
//! A run has a trace file `<name>.bin` per worker process, its plan `<name>.plan`, and optionally scheduling events: `sched.txt`
//! for all workers of a single host, `sched.<hostname>.txt` for the workers of one host.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::Result;

/// A trace file and the plan written next to it.
pub struct TraceInput {
    /// The file name without `.bin`, e.g. `node1.4242`; also names the trace in errors.
    pub name: String,
    pub data: Vec<u8>,
    pub plan: Option<String>,
}

/// Scheduling events of scripts/latency_sched.sh.
pub struct SchedInput {
    pub name: String,
    /// `None` for `sched.txt`, which belongs to all workers; the hostname for `sched.<hostname>.txt`.
    pub host: Option<String>,
    pub text: String,
}

#[derive(Default)]
pub struct Inputs {
    /// Sorted by name.
    pub traces: Vec<TraceInput>,
    pub sched: Vec<SchedInput>,
    /// Files that are none of the above.
    pub ignored: Vec<String>,
}

fn base_name(name: &str) -> &str {
    name.rsplit(['/', '\\']).next().unwrap_or(name)
}

impl Inputs {
    /// Sorts named files into traces, plans and scheduling events. Names may contain directories: a plan belongs to the trace with
    /// the same path without extension, scheduling events are recognized by their file name.
    pub fn from_files(files: impl IntoIterator<Item = (String, Vec<u8>)>) -> Result<Inputs> {
        let mut inputs = Inputs::default();
        let mut traces: Vec<(String, Vec<u8>)> = Vec::new();
        let mut plans: HashMap<String, String> = HashMap::new();
        for (name, data) in files {
            let base = base_name(&name);
            if let Some(stem) = name.strip_suffix(".bin") {
                traces.push((stem.to_string(), data));
            } else if let Some(stem) = name.strip_suffix(".plan") {
                plans.insert(
                    stem.to_string(),
                    String::from_utf8_lossy(&data).into_owned(),
                );
            } else if base == "sched.txt" {
                inputs.sched.push(SchedInput {
                    name,
                    host: None,
                    text: String::from_utf8_lossy(&data).into_owned(),
                });
            } else if let Some(host) = base
                .strip_prefix("sched.")
                .and_then(|rest| rest.strip_suffix(".txt"))
            {
                let host = Some(host.to_string());
                inputs.sched.push(SchedInput {
                    name,
                    host,
                    text: String::from_utf8_lossy(&data).into_owned(),
                });
            } else {
                inputs.ignored.push(name);
            }
        }
        traces.sort_by(|a, b| a.0.cmp(&b.0));
        inputs.traces = traces
            .into_iter()
            .map(|(stem, data)| {
                let plan = plans.remove(&stem);
                TraceInput {
                    name: base_name(&stem).to_string(),
                    data,
                    plan,
                }
            })
            .collect();
        inputs
            .ignored
            .extend(plans.into_keys().map(|stem| format!("{stem}.plan")));
        inputs.sched.sort_by(|a, b| a.name.cmp(&b.name));
        if inputs.traces.is_empty() {
            return Err("no trace files (*.bin) among the files".into());
        }
        Ok(inputs)
    }

    /// Reads the trace files `paths`, their plans, and the scheduling events in the directory of the first one.
    pub fn from_paths(paths: &[PathBuf]) -> Result<Inputs> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))
        };
        let mut files = Vec::new();
        for path in paths {
            files.push((path.display().to_string(), read(path)?));
            let plan = path.with_extension("plan");
            if plan.exists() {
                files.push((plan.display().to_string(), read(&plan)?));
            }
        }
        if let Some(directory) = paths.first().and_then(|path| path.parent()) {
            let directory = if directory.as_os_str().is_empty() {
                Path::new(".")
            } else {
                directory
            };
            for entry in std::fs::read_dir(directory)?.filter_map(|entry| entry.ok()) {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with("sched.") && name.ends_with(".txt") {
                    files.push((entry.path().display().to_string(), read(&entry.path())?));
                }
            }
        }
        Inputs::from_files(files)
    }
}
