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

//! OS scheduling events that scripts/latency_sched.sh records next to a trace.

use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;

use crate::model::{CpuInterval, CpuState, Worker};

static LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*(.+)-(\d+)\s+\[\d+\]\s+\S+\s+(\d+\.\d+): (sched_switch|sched_waking|sched_wakeup): (.*)$").expect("valid regex")
});
static PID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r" pid=(\d+)").expect("valid regex"));
static PREV_PID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"prev_pid=(\d+)").expect("valid regex"));
static NEXT_PID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"next_pid=(\d+)").expect("valid regex"));
static PREV_STATE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"prev_state=(\S+)").expect("valid regex"));

fn number(pattern: &Regex, text: &str) -> Option<u64> {
    pattern.captures(text)?[1].parse().ok()
}

/// Adds when the traced threads of `workers` ran, waited for a CPU and were being woken. A sleeping thread is "wake requested"
/// from sched_waking, when another thread asks to wake it, until sched_wakeup, when it becomes runnable; a woken or preempted thread
/// waits for a CPU until it is switched in; a thread that switched out otherwise sleeps. Lines can be cut off and glued to the
/// next record, so such lines are skipped, and a transition that implies a lost record drops the interval instead of stretching it.
/// Returns the number of skipped lines.
pub fn apply(text: &str, workers: &mut [&mut Worker]) -> usize {
    // OS thread id -> (worker, trace thread); a later worker wins, as OS thread ids are per host.
    let mut threads: HashMap<u64, (usize, u16)> = HashMap::new();
    let mut names: HashMap<u64, String> = HashMap::new();
    for (index, worker) in workers.iter().enumerate() {
        for (&thread, (os_thread, name)) in &worker.thread_ids {
            threads.insert(*os_thread, (index, thread));
            names.insert(*os_thread, format!("{name} ({})", worker.name));
        }
    }
    // OS thread id -> (state, None for sleeping; since; waking thread).
    let mut state: HashMap<u64, (Option<CpuState>, i64, String)> = HashMap::new();
    let mut leave = |state: &HashMap<u64, (Option<CpuState>, i64, String)>,
                     os_thread: u64,
                     time: i64,
                     expected: CpuState| {
        let (current, since, waker) =
            state
                .get(&os_thread)
                .cloned()
                .unwrap_or((None, time, String::new()));
        if current == Some(expected)
            && let Some(&(index, thread)) = threads.get(&os_thread)
        {
            let worker = &mut workers[index];
            let offset = worker.clock_offset;
            worker.cpu.entry(thread).or_default().push(CpuInterval {
                t0: since + offset,
                t1: time + offset,
                state: expected,
                waker,
            });
        }
    };

    let mut skipped = 0;
    for line in text.lines() {
        let Some(found) = LINE
            .captures(line)
            .filter(|_| line.matches(": sched_").count() <= 1)
        else {
            skipped += 1;
            continue;
        };
        let comm = found[1].trim();
        let Ok(current) = found[2].parse::<u64>() else {
            skipped += 1;
            continue;
        };
        let time = (found[3].parse::<f64>().unwrap_or(0.0) * 1e9).round_ties_even() as i64;
        let fields = &found[5];
        if &found[4] != "sched_switch" {
            let Some(woken) = number(&PID, &format!(" {fields}")) else {
                skipped += 1;
                continue;
            };
            if &found[4] == "sched_waking" {
                if state
                    .get(&woken)
                    .is_none_or(|(current, _, _)| current.is_none())
                {
                    let waker = names
                        .get(&current)
                        .cloned()
                        .unwrap_or_else(|| format!("{comm}-{current}"));
                    state.insert(woken, (Some(CpuState::WakeRequested), time, waker));
                }
                continue;
            }
            leave(&state, woken, time, CpuState::WakeRequested);
            if state
                .get(&woken)
                .is_none_or(|(current, _, _)| *current != Some(CpuState::Runnable))
            {
                state.insert(woken, (Some(CpuState::Runnable), time, String::new()));
            }
            continue;
        }
        let (Some(previous), Some(next), Some(previous_state)) = (
            number(&PREV_PID, fields),
            number(&NEXT_PID, fields),
            PREV_STATE.captures(fields),
        ) else {
            skipped += 1;
            continue;
        };
        let preempted = previous_state[1].starts_with('R');
        leave(&state, previous, time, CpuState::Running);
        state.insert(
            previous,
            (preempted.then_some(CpuState::Runnable), time, String::new()),
        );
        leave(&state, next, time, CpuState::Runnable);
        leave(&state, next, time, CpuState::WakeRequested);
        state.insert(next, (Some(CpuState::Running), time, String::new()));
    }
    for worker in workers.iter_mut() {
        for intervals in worker.cpu.values_mut() {
            intervals.sort();
        }
    }
    skipped
}
