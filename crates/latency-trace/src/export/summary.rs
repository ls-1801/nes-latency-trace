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

//! The console summary of a trace: clock corrections, chains per query with p50 and p99, counters, open spans, and the breakdown
//! by percentile.

use std::collections::BTreeMap;
use std::fmt::Write;

use crate::analyze::report::{counter_series, open_spans};
use crate::analyze::stats::{by_latency, percentile};
use crate::analyze::{Chain, Stitched};
use crate::model::Trace;

/// Everything about the trace before the breakdown.
pub fn overview(trace: &Trace, stitched: &Stitched) -> String {
    let mut out = String::new();
    for warning in &trace.warnings {
        let _ = writeln!(out, "{warning}");
    }
    let mut corrections: Vec<(&str, i64)> = trace
        .workers
        .iter()
        .filter(|worker| worker.clock_correction != 0)
        .map(|worker| (worker.host(), worker.clock_correction))
        .collect();
    corrections.sort();
    corrections.dedup();
    for (host, correction) in corrections {
        let _ = writeln!(
            out,
            "clock of {host} corrected by {:+.1} us",
            correction as f64 / 1000.0
        );
    }
    let _ = writeln!(
        out,
        "{} trace files, {} complete chains, {} incomplete, {} skipped as warm-up",
        trace.files,
        stitched.chains.len(),
        stitched.incomplete,
        stitched.warmup
    );
    let mut by_query: BTreeMap<&str, Vec<Chain>> = BTreeMap::new();
    for chain in &stitched.chains {
        by_query
            .entry(chain.query.as_str())
            .or_default()
            .push(chain.clone());
    }
    for (query, own) in &by_query {
        let sorted = by_latency(own);
        let (p50, p99) = (
            percentile(&sorted, 50.0) as f64 / 1e6,
            percentile(&sorted, 99.0) as f64 / 1e6,
        );
        let _ = writeln!(
            out,
            "  {query}: {} buffers, p50 {p50:.2} ms, p99 {p99:.2} ms",
            own.len()
        );
    }
    for (name, worker, samples) in counter_series(trace) {
        let values = samples.iter().map(|&(_, value)| value);
        let (min, max) = (values.clone().min().unwrap_or(0), values.max().unwrap_or(0));
        let _ = writeln!(
            out,
            "counter {name} on {worker}: {} changes, min {min}, max {max}",
            samples.len()
        );
    }
    let spans = open_spans(trace);
    let unpaired: u64 = trace.workers.iter().map(|worker| worker.unpaired).sum();
    let _ = writeln!(
        out,
        "{} spans still open at the end of the trace, {unpaired} unpaired begins or ends",
        spans.len()
    );
    for (stage, pipeline, worker, key, age) in spans.iter().take(10) {
        let _ = writeln!(
            out,
            "  {age:10.1} ms  {stage} {pipeline} on {worker}, buffer {key}"
        );
    }
    out
}

/// The mean breakdown around each percentile, see analyze::stats::breakdown.
pub fn breakdown(rows: &[(String, Vec<(String, f64)>)]) -> String {
    let mut out = String::new();
    for (label, stages) in rows {
        let _ = writeln!(out, "\n{label}");
        for (name, ms) in stages {
            let _ = writeln!(out, "  {ms:10.3} ms  {name}");
        }
    }
    out
}
