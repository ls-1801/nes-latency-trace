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

//! Latency percentiles and per-stage breakdowns of stitched chains.

use indexmap::IndexMap;

use super::stitch::Chain;

/// The index of the chain at `percentile` of chains sorted by latency. Chains are weighted by the bytes of output they carry, which
/// approximates a per-tuple percentile.
pub fn percentile_index(sorted: &[&Chain], percentile: f64) -> usize {
    let total: u64 = sorted.iter().map(|chain| chain.bytes).sum();
    let target = percentile / 100.0 * total as f64;
    let mut running = 0u64;
    for (index, chain) in sorted.iter().enumerate() {
        running += chain.bytes;
        if running as f64 >= target {
            return index;
        }
    }
    sorted.len().saturating_sub(1)
}

/// The latency in ns at `percentile`, see [`percentile_index`].
pub fn percentile(sorted: &[&Chain], percentile: f64) -> i64 {
    sorted
        .get(percentile_index(sorted, percentile))
        .map_or(0, |chain| chain.total())
}

/// Mean ms per stage over `chains`, in the order the stages first appear.
pub fn mean_breakdown(chains: &[&Chain]) -> Vec<(String, f64)> {
    let mut sums: IndexMap<&str, f64> = IndexMap::new();
    for chain in chains {
        for segment in &chain.segments {
            *sums.entry(segment.name.as_str()).or_default() +=
                (segment.t1 - segment.t0) as f64 / 1e6;
        }
    }
    sums.into_iter()
        .map(|(name, sum)| (name.to_string(), sum / chains.len() as f64))
        .collect()
}

/// Sorts chains by latency, the first of equal latencies first.
pub fn by_latency(chains: &[Chain]) -> Vec<&Chain> {
    let mut sorted: Vec<&Chain> = chains.iter().collect();
    sorted.sort_by_key(|chain| chain.total());
    sorted
}

/// Mean breakdowns of the chains around p50, p90 and p99, and of the slowest chain, labeled with the latency there. Not a sum of
/// per-stage percentiles. `sorted` must not be empty.
pub fn breakdown(sorted: &[&Chain]) -> Vec<(String, Vec<(String, f64)>)> {
    let mut rows = Vec::new();
    for (label, at, low, high) in [
        ("p50", 50.0, 45.0, 55.0),
        ("p90", 90.0, 85.0, 95.0),
        ("p99", 99.0, 99.0, 100.0),
    ] {
        let value = percentile(sorted, at);
        let band = &sorted[percentile_index(sorted, low)..=percentile_index(sorted, high)];
        rows.push((
            format!("{label} ({:.2} ms)", value as f64 / 1e6),
            mean_breakdown(band),
        ));
    }
    let slowest = &sorted[sorted.len() - 1..];
    rows.push((
        format!("max ({:.2} ms)", slowest[0].total() as f64 / 1e6),
        mean_breakdown(slowest),
    ));
    rows
}
