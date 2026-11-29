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

//! The analyzer for the web app: the files of a run go in as bytes, the results come out as JSON strings, which the page's worker
//! hands to the page.

use latency_trace::analyze::{self, Analysis, stats};
use latency_trace::export::html::{self, PLOTLY_CDN, Plotly};
use latency_trace::export::{chrome, perfetto, summary};
use latency_trace::merge::{self, Report};
use latency_trace::parse::{self, Inputs};
use serde_json::json;
use wasm_bindgen::prelude::*;

fn error(error: impl std::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

/// The files of one run: trace files (`*.bin`), their plans (`*.plan`) and scheduling events (`sched*.txt`), from one or several
/// hosts. Names may contain directories; a plan belongs to the trace with the same path without extension.
#[wasm_bindgen]
#[derive(Default)]
pub struct Run {
    files: Vec<(String, Vec<u8>)>,
}

#[wasm_bindgen]
impl Run {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Run {
        Run::default()
    }

    /// Adds a file; `data` is copied.
    pub fn add_file(&mut self, name: String, data: Vec<u8>) {
        self.files.push((name, data));
    }

    fn inputs(&self) -> Result<Inputs, JsError> {
        Inputs::from_files(
            self.files
                .iter()
                .map(|(name, data)| (name.clone(), data.clone())),
        )
        .map_err(error)
    }

    /// Stitches the chains of the run. The analysis keeps the warm-up chains, marked; `keep_warmup` decides whether the summary and
    /// the Perfetto trace count them. `query` limits the summary's breakdown and the Perfetto trace to matching queries.
    pub fn analyze(
        &self,
        label: String,
        keep_warmup: bool,
        correct_clocks: bool,
        query: Option<String>,
    ) -> Result<AnalyzeResult, JsError> {
        let inputs = self.inputs()?;
        let trace = parse::load(&inputs, correct_clocks).map_err(error)?;
        let everything = analyze::stitch(&trace, true, true);
        let stitched = analyze::stitch(&trace, !keep_warmup, false);
        let mut summary = summary::overview(&trace, &stitched);
        let mut chains = stitched.chains;
        if let Some(query) = query.filter(|query| !query.is_empty()) {
            chains.retain(|chain| chain.query.contains(query.as_str()));
        }
        let sorted = stats::by_latency(&chains);
        let perfetto = if sorted.is_empty() {
            None
        } else {
            summary.push_str(&summary::breakdown(&stats::breakdown(&sorted)));
            Some(
                serde_json::to_string(&json!({"traceEvents": perfetto::events(&sorted)}))
                    .map_err(error)?,
            )
        };
        let analysis = if everything.chains.is_empty() {
            None
        } else {
            let analysis = Analysis {
                label,
                data: analyze::analyze(&trace, &everything.chains),
            };
            Some(serde_json::to_string(&analysis).map_err(error)?)
        };
        Ok(AnalyzeResult {
            summary,
            ignored: inputs.ignored,
            analysis,
            perfetto,
        })
    }

    /// The Chrome traces of the statistic events: JSON `[[file name, trace], ...]`, one per worker or one merged.
    pub fn chrome(&self, merge: bool) -> Result<String, JsError> {
        let traces = chrome::traces(&self.inputs()?, merge).map_err(error)?;
        serde_json::to_string(&traces).map_err(error)
    }
}

/// The result of [`Run::analyze`].
#[wasm_bindgen(getter_with_clone)]
pub struct AnalyzeResult {
    /// What the command line tool prints: chains per query, counters, open spans, breakdown by percentile.
    pub summary: String,
    /// Files that are no trace, plan or scheduling file.
    pub ignored: Vec<String>,
    /// The analysis as JSON, or none if no chain was complete.
    pub analysis: Option<String>,
    /// The Perfetto trace of the slowest and a sample of the other chains as JSON, or none without chains.
    pub perfetto: Option<String>,
}

/// Combines analyses or reports (JSON strings) into one report, see latency_trace::merge. A non-empty `labels[i]` renames the
/// analysis of `inputs[i]` (if it holds one analysis). Returns the report's JSON.
#[wasm_bindgen]
pub fn merge_reports(inputs: Vec<String>, labels: Vec<String>) -> Result<String, JsError> {
    let mut reports = Vec::new();
    for (index, text) in inputs.iter().enumerate() {
        let mut report: Report = merge::parse(text).map_err(error)?;
        let label = labels.get(index).filter(|label| !label.is_empty());
        if let (Some(label), [analysis]) = (label, report.analyses.as_mut_slice()) {
            analysis.label = label.clone();
        }
        reports.push(report);
    }
    serde_json::to_string(&merge::merge(reports)).map_err(error)
}

/// The report page for a report (JSON), with Plotly from the CDN, or embedded when `plotly_js` is given.
#[wasm_bindgen]
pub fn render_report(report: &str, plotly_js: Option<String>) -> Result<String, JsError> {
    let report = merge::parse(report).map_err(error)?;
    let plotly = plotly_js.map_or(Plotly::Cdn, Plotly::Inline);
    html::render(&report, &plotly).map_err(error)
}

/// Where report pages load Plotly from, for fetching a copy to embed.
#[wasm_bindgen]
pub fn plotly_cdn() -> String {
    PLOTLY_CDN.to_string()
}
