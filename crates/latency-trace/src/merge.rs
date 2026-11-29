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

//! Combines labeled analyses into one report, so runs (e.g. of different builds or configurations) can be compared on one page.

use std::collections::HashSet;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::Result;
use crate::analyze::Analysis;

/// What the report page embeds: one or more analyses, shown one at a time with a comparison of their percentiles.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Report {
    pub analyses: Vec<Analysis>,
}

impl From<Analysis> for Report {
    fn from(analysis: Analysis) -> Report {
        Report {
            analyses: vec![analysis],
        }
    }
}

/// A file written by `analyze` (one analysis) or by `merge` (a report).
#[derive(Deserialize)]
#[serde(untagged)]
enum Input {
    Report(Report),
    Analysis(Box<Analysis>),
}

/// Reads an analysis or a report file as a report.
pub fn read(path: &Path) -> Result<Report> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    parse(&text).map_err(|error| format!("{}: {error}", path.display()).into())
}

/// Parses an analysis or a report (JSON) as a report.
pub fn parse(text: &str) -> Result<Report> {
    let input: Input = serde_json::from_str(text)
        .map_err(|error| format!("not an analysis or report: {error}"))?;
    Ok(match input {
        Input::Report(report) => report,
        Input::Analysis(analysis) => (*analysis).into(),
    })
}

/// The analyses of all reports, in order. A label that is already taken gets a ` (2)`, ` (3)`, ... suffix, so every run stays
/// selectable.
pub fn merge(reports: impl IntoIterator<Item = Report>) -> Report {
    let mut merged = Report::default();
    let mut labels = HashSet::new();
    for analysis in reports.into_iter().flat_map(|report| report.analyses) {
        let mut label = analysis.label.clone();
        let mut suffix = 2;
        while !labels.insert(label.clone()) {
            label = format!("{} ({suffix})", analysis.label);
            suffix += 1;
        }
        merged.analyses.push(Analysis { label, ..analysis });
    }
    merged
}
