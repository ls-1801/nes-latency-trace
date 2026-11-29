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

//! The report page: templates/report.html with the report embedded as JSON.

use std::path::Path;

use super::json::to_script;
use crate::Result;
use crate::merge::Report;

const TEMPLATE: &str = include_str!("../../templates/report.html");
const PLOTLY_PLACEHOLDER: &str = "<script>/*PLOTLY_JS*/</script>";
const DATA_PLACEHOLDER: &str = "/*REPORT_DATA*/null";

/// The Plotly version the template is written against.
pub const PLOTLY_CDN: &str = "https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js";

/// Where the page gets Plotly from.
pub enum Plotly {
    /// Loaded from [`PLOTLY_CDN`] when the page opens; needs internet access.
    Cdn,
    /// Embedded in the page, from a local copy of plotly.min.js, so the page also opens offline.
    Inline(String),
}

impl Plotly {
    pub fn from_option(path: Option<&Path>) -> Result<Plotly> {
        match path {
            None => Ok(Plotly::Cdn),
            Some(path) => {
                let script = std::fs::read_to_string(path)
                    .map_err(|error| format!("{}: {error}", path.display()))?;
                Ok(Plotly::Inline(script))
            }
        }
    }
}

pub fn render(report: &Report, plotly: &Plotly) -> Result<String> {
    let script = match plotly {
        Plotly::Cdn => format!("<script src=\"{PLOTLY_CDN}\"></script>"),
        Plotly::Inline(script) => format!(
            "<script>{}</script>",
            script.replace("</script", "<\\/script")
        ),
    };
    Ok(TEMPLATE.replacen(PLOTLY_PLACEHOLDER, &script, 1).replacen(
        DATA_PLACEHOLDER,
        &to_script(report)?,
        1,
    ))
}

pub fn write(path: &Path, report: &Report, plotly: &Plotly) -> Result<()> {
    std::fs::write(path, render(report, plotly)?)
        .map_err(|error| format!("{}: {error}", path.display()).into())
}
