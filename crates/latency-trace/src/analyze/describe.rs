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

//! Short names for the queries, sources and pipeline stages of a plan.

use std::sync::LazyLock;

use regex::Regex;

static IMPLEMENTATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"implementation: ?(\w+)").expect("valid regex"));
static FIRST_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\w+").expect("valid regex"));
static OPERATOR: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^PhysicalOperator\((?:\w+::)*(\w+?)(?:PhysicalOperator)?(?:<[^()]*>)?\)(?:: (.*))?$",
    )
    .expect("valid regex")
});

/// The distributed name groups the fragments of one query, which have different local ids.
pub fn query_name(description: &str) -> &str {
    match description.split_once("distributed=") {
        Some((_, name)) => name.trim_end_matches(')'),
        None => description,
    }
}

/// `TCPSource` from the implementation inside a SourceThread description, else the first word of the stage description.
pub fn short_description(description: &str) -> &str {
    if let Some(implementation) = IMPLEMENTATION.captures(description) {
        return implementation.get(1).expect("group 1").as_str();
    }
    match FIRST_WORD.find(description.trim_start()) {
        Some(word) if word.as_str() != "CompiledExecutablePipelineStage" => word.as_str(),
        _ => "compiled pipeline",
    }
}

/// The operators a compiled pipeline stage lists, from the scan to the emit, as (name, what it computes or "") pairs, e.g.
/// ("Map", "MAP(...)"). Operators are separated by tabs, or by " -> " in traces of workers that did not describe them yet.
pub fn operators(description: &str) -> Vec<(String, String)> {
    let body = description.trim();
    let body = body
        .strip_prefix("CompiledExecutablePipelineStage(")
        .unwrap_or(body);
    let body = body.strip_suffix(')').unwrap_or(body);
    let parts: Vec<&str> = if body.contains('\t') {
        body.split('\t').collect()
    } else {
        body.split(" -> ").collect()
    };
    parts
        .into_iter()
        .filter_map(|part| {
            let found = OPERATOR.captures(part.trim())?;
            Some((
                found[1].to_string(),
                found
                    .get(2)
                    .map_or(String::new(), |what| what.as_str().to_string()),
            ))
        })
        .collect()
}
