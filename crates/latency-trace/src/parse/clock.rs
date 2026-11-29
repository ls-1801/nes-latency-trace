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

//! Aligns the system clocks of different hosts with the network layer's steps of traced buffers.

use std::collections::{BTreeSet, HashMap};

use indexmap::IndexMap;

use crate::model::{NetStep, Worker};

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len() % 2 == 1 {
        values[middle]
    } else {
        (values[middle - 1] + values[middle]) / 2.0
    }
}

/// Corrections in ns to add to the event times of each host, so all hosts share the clock of one of them. Workers on one host
/// share its clock. For a traced buffer encoded at t1 on the sender, decoded at t2 and queued (which sends the ack) at t3 on the
/// receiver, and acked at t4 on the sender, the receiver's clock is ahead by ((t2 - t1) + (t3 - t4)) / 2 if both directions take
/// equally long, as in NTP. Uses the tenth of the buffers with the shortest round trip (t4 - t1) - (t3 - t2), whose directions
/// are least likely to have waited differently, and the median of their offsets. Hosts without a correction are left out.
pub fn corrections(workers: &[Worker]) -> HashMap<String, i64> {
    let senders: HashMap<u64, &Worker> = workers
        .iter()
        .flat_map(|worker| worker.sink_channels.values().map(move |&tag| (tag, worker)))
        .collect();
    // (sender host, receiver host) -> [(round trip, offset)]
    let mut samples: IndexMap<(String, String), Vec<(i64, f64)>> = IndexMap::new();
    for receiver in workers {
        for (&(step, key, channel), decoded) in &receiver.net_steps {
            if step != NetStep::Decoded {
                continue;
            }
            let Some(sender) = senders.get(&channel) else {
                continue;
            };
            if sender.host() == receiver.host() {
                continue;
            }
            let first = |worker: &Worker, step| {
                worker
                    .net_steps
                    .get(&(step, key, channel))
                    .and_then(|times| times.first().copied())
            };
            let (Some(t1), Some(t4), Some(t3)) = (
                first(sender, NetStep::Encoded),
                first(sender, NetStep::Acked),
                first(receiver, NetStep::Queued),
            ) else {
                continue;
            };
            let t2 = decoded[0];
            samples
                .entry((sender.host().to_string(), receiver.host().to_string()))
                .or_default()
                .push(((t4 - t1) - (t3 - t2), ((t2 - t1) + (t3 - t4)) as f64 / 2.0));
        }
    }
    // (a, b) -> clock of b minus clock of a
    let mut offsets: IndexMap<(String, String), f64> = IndexMap::new();
    for (pair, values) in &mut samples {
        values.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
        let mut shortest: Vec<f64> = values[..(values.len() / 10).max(1)]
            .iter()
            .map(|&(_, offset)| offset)
            .collect();
        offsets.insert(pair.clone(), median(&mut shortest));
    }
    // Spanning tree over the hosts, starting at the host with the most samples.
    let hosts: BTreeSet<&String> = offsets.keys().flat_map(|(a, b)| [a, b]).collect();
    let involved = |host: &String| -> usize {
        samples
            .iter()
            .filter(|((a, b), _)| a == host || b == host)
            .map(|(_, values)| values.len())
            .sum()
    };
    let mut order: Vec<&String> = hosts.into_iter().collect();
    order.sort_by(|a, b| involved(b).cmp(&involved(a)).then(a.cmp(b)));
    let mut corrections: HashMap<String, f64> = HashMap::new();
    for start in order {
        if corrections.contains_key(start) {
            continue;
        }
        corrections.insert(start.clone(), 0.0);
        let mut pending = vec![start.clone()];
        while let Some(host) = pending.pop() {
            for ((a, b), offset) in &offsets {
                if *a == host && !corrections.contains_key(b) {
                    corrections.insert(b.clone(), corrections[a] - offset);
                    pending.push(b.clone());
                } else if *b == host && !corrections.contains_key(a) {
                    corrections.insert(a.clone(), corrections[b] + offset);
                    pending.push(a.clone());
                }
            }
        }
    }
    corrections
        .into_iter()
        .map(|(host, correction)| (host, correction.round_ties_even() as i64))
        .filter(|&(_, correction)| correction != 0)
        .collect()
}
