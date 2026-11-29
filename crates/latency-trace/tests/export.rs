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
use latency_trace::analyze::{Analysis, analyze, stitch};
use latency_trace::export::html::{self, PLOTLY_CDN, Plotly};
use latency_trace::export::{chrome, json};
use latency_trace::merge::{self, Report};
use latency_trace::model::{Key, channel_tag};
use latency_trace::parse;
use serde_json::Value;

const QUERY: &str = "QueryId(local=8a3f, distributed=demo)";

fn statistic(time: u64, ty: &'static str, ring: u16, fields: &[(&'static str, u64)]) -> Ev {
    let mut values: Vec<(&'static str, V)> = vec![("query", V::U(channel_tag(QUERY)))];
    values.extend(fields.iter().map(|&(name, value)| (name, V::U(value))));
    ev(ring, INSTANT, time, ty, values)
}

#[test]
fn the_chrome_trace_has_the_events_of_the_former_printer() {
    let dir = TempDir::new("chrome");
    let tag = channel_tag(QUERY);
    // The steady clock starts at 0 when the system clock is at 1 s.
    let events = vec![
        statistic(10 * US, "system submit query", 0, &[]),
        statistic(20 * US, "system start query", 0, &[]),
        statistic(30 * US, "query start", 0, &[("thread", 0)]),
        statistic(
            40 * US,
            "pipeline start",
            0,
            &[("pipeline", 2), ("thread", 1)],
        ),
        // The worker thread with WorkerThreadId 3 records into ring thread 1.
        statistic(
            50 * US,
            "task start",
            1,
            &[("pipeline", 2), ("task", 7), ("tuples", 64), ("thread", 3)],
        ),
        statistic(
            60 * US,
            "task emit",
            1,
            &[
                ("fromPipeline", 2),
                ("toPipeline", 3),
                ("task", 7),
                ("tuples", 32),
                ("thread", 3),
            ],
        ),
        statistic(
            75 * US,
            "task complete",
            1,
            &[("pipeline", 2), ("task", 7), ("thread", 3)],
        ),
        statistic(80 * US, "system stop query", 0, &[]),
        statistic(85 * US, "query stop request", 0, &[("thread", 2)]),
        statistic(
            90 * US,
            "pipeline stop",
            0,
            &[("pipeline", 2), ("thread", 4)],
        ),
        statistic(95 * US, "query stop", 0, &[("thread", 5), ("failed", 0)]),
    ];
    let plan = format!("query-id {tag} {QUERY}\nquery-text {tag} SELECT *\\nFROM s INTO k\n");
    let path = write(dir.path(), 42, 0, 1_000_000 * US, &plan, &events, "host");
    let inputs = parse::Inputs::from_paths(&[path]).expect("inputs");
    let (name, trace) = chrome::convert(&inputs.traces[0]).expect("converts");
    assert_eq!(name, "host_42");

    let by_name: HashMap<(String, String), &Value> = trace
        .iter()
        .map(|event| {
            (
                (
                    event["name"].as_str().unwrap().to_string(),
                    event["ph"].as_str().unwrap().to_string(),
                ),
                event,
            )
        })
        .collect();
    let get = |name: &str, ph: &str| by_name[&(name.to_string(), ph.to_string())];
    let submit = get(&format!("Submit Query {QUERY}"), "i");
    assert_eq!(submit["args"]["query"], "SELECT *\nFROM s INTO k");
    assert_eq!(
        (
            submit["ts"].as_i64(),
            submit["pid"].as_u64(),
            submit["tid"].as_u64()
        ),
        (Some(1_000_010), Some(42), Some(0))
    );
    assert!(by_name.contains_key(&(format!("Start Query {QUERY}"), "i".into())));
    assert!(by_name.contains_key(&(format!("Stop Query {QUERY}"), "i".into())));

    let task = format!("Task 7 (Pipeline 2, Query {QUERY})");
    let (task_begin, task_end) = (get(&task, "B"), get(&task, "E"));
    assert_eq!(
        (task_begin["tid"].as_u64(), task_end["tid"].as_u64()),
        (Some(3), Some(3))
    );
    assert_eq!(
        task_begin["args"],
        serde_json::json!({"pipeline_id": 2, "task_id": 7, "tuples": 64})
    );
    assert_eq!(task_end["dur"], 25);
    let emit = get(&format!("Emit 2->3 (Task 7, Query {QUERY})"), "i");
    assert_eq!(
        emit["args"],
        serde_json::json!({"from_pipeline": 2, "task_id": 7, "to_pipeline": 3, "tuples": 32})
    );

    // Pipeline and query spans end on the thread they began on.
    assert_eq!(get(&format!("Pipeline 2 (Query {QUERY})"), "E")["tid"], 1);
    assert_eq!(get(&format!("Query {QUERY}"), "E")["tid"], 0);
    assert!(by_name.contains_key(&(format!("QueryStopRequest {QUERY}"), "i".into())));
    let times: Vec<i64> = trace
        .iter()
        .map(|event| event["ts"].as_i64().unwrap())
        .collect();
    assert!(
        times.windows(2).all(|pair| pair[0] <= pair[1]),
        "events are ordered by time"
    );
}

/// An analysis of a one-worker trace with one chain of the given latency in us.
fn analysis(label: &str, latency: u64) -> Analysis {
    let dir = TempDir::new("analysis");
    let key = Key(1, 1, 1);
    let mut events = vec![
        begin_keyless(SOURCE_FILL, 0, 0),
        end(SOURCE_FILL, 10 * US, 0, key, 1, 0),
    ];
    events.extend(span(ENQUEUE, key, 10 * US, 11 * US, 1, 0, 0));
    events.extend(span(EXEC, key, 20 * US, latency * US, 1, 1, 28));
    write(
        dir.path(),
        1,
        0,
        0,
        "query q(distributed=Q</script>)\nsource 1 1 GeneratorSource\npipeline 1 - PrintSink\n",
        &events,
        "host",
    );
    let trace = parse::load(&parse::read_traces(dir.path()).unwrap(), true).unwrap();
    let stitched = stitch(&trace, false, true);
    Analysis {
        label: label.to_string(),
        data: analyze(&trace, &stitched.chains),
    }
}

#[test]
fn merged_reports_keep_every_run_and_its_label() {
    let dir = TempDir::new("merge");
    let (ring, itt) = (analysis("ring", 100), analysis("itt", 200));
    json::write(&dir.path().join("ring.json"), &ring).unwrap();
    json::write(&dir.path().join("itt.json"), &Report::from(itt)).unwrap();
    // An analysis file, a report file, and the same analysis again under a label that is then taken.
    let reports = ["ring.json", "itt.json", "ring.json"]
        .map(|name| merge::read(&dir.path().join(name)).unwrap());
    let merged = merge::merge(reports);
    let labels: Vec<&str> = merged
        .analyses
        .iter()
        .map(|analysis| analysis.label.as_str())
        .collect();
    assert_eq!(labels, ["ring", "itt", "ring (2)"]);
    assert_eq!(
        merged.analyses[1].data.chains[0]
            .5
            .iter()
            .map(|segment| segment.2)
            .sum::<i64>(),
        200,
        "the run keeps its chains"
    );
}

#[test]
fn the_report_page_embeds_the_report_and_plotly() {
    let report = merge::merge([
        Report::from(analysis("ring", 100)),
        Report::from(analysis("itt", 200)),
    ]);
    let page = html::render(&report, &Plotly::Cdn).unwrap();
    assert!(page.contains(&format!("<script src=\"{PLOTLY_CDN}\"></script>")));
    assert!(
        !page.contains("/*REPORT_DATA*/") && !page.contains("/*PLOTLY_JS*/"),
        "both placeholders are filled"
    );
    assert!(
        !page.contains("Q</script>"),
        "a query name cannot end the script element"
    );
    let start = page.find("const REPORT = ").unwrap() + "const REPORT = ".len();
    let end = start + page[start..].find(";\n").unwrap();
    let embedded: Value =
        serde_json::from_str(&page[start..end]).expect("the embedded report is JSON");
    assert_eq!(embedded["analyses"][1]["label"], "itt");
    assert_eq!(embedded["analyses"][0]["data"]["queries"][0], "Q</script>");

    let inline = html::render(&report, &Plotly::Inline("window.Plotly = {};".into())).unwrap();
    assert!(
        inline.contains("<script>window.Plotly = {};</script>") && !inline.contains(PLOTLY_CDN)
    );
}

#[test]
fn the_perfetto_trace_nests_without_overlaps() {
    let dir = TempDir::new("perfetto");
    let key = Key(1, 1, 1);
    let mut events = vec![
        begin_keyless(SOURCE_FILL, 0, 0),
        end(SOURCE_FILL, 10 * US, 0, key, 1, 0),
    ];
    events.extend(span(ENQUEUE, key, 10 * US, 11 * US, 1, 0, 0));
    events.extend(span(EXEC, key, 20 * US, 100 * US, 1, 1, 28));
    // System clock far from the steady clock, as on a real host: absolute times of about 1.8e18 ns.
    write(
        dir.path(),
        1,
        0,
        1_795_977_915_302_819_456,
        "query q(distributed=Q)\nsource 1 1 GeneratorSource\npipeline 1 - PrintSink\n",
        &events,
        "host",
    );
    let trace = parse::load(&parse::read_traces(dir.path()).unwrap(), true).unwrap();
    let stitched = stitch(&trace, false, true);
    let sorted = latency_trace::analyze::stats::by_latency(&stitched.chains);
    let trace_events = latency_trace::export::perfetto::events(&sorted);
    let slices: Vec<&Value> = trace_events
        .iter()
        .filter(|event| event["ph"] != "M")
        .collect();
    assert!(
        slices.len() >= 4 && slices.len().is_multiple_of(2),
        "a begin and an end per segment"
    );
    let times: Vec<f64> = slices
        .iter()
        .map(|event| event["ts"].as_f64().unwrap())
        .collect();
    assert_eq!(times[0], 0.0, "times start at the earliest chain");
    for pair in slices.chunks(2).collect::<Vec<_>>().windows(2) {
        assert_eq!(
            pair[0][1]["ts"], pair[1][0]["ts"],
            "a segment ends exactly where the next begins"
        );
    }
    assert!(
        times.windows(2).all(|pair| pair[0] <= pair[1]),
        "events are ordered by time"
    );
}
