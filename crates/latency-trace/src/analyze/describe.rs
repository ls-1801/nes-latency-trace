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

static IMPLEMENTATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"implementation: ?(\w+)|^source \d+: (\w+)").expect("valid regex")
});
static FIRST_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\w+").expect("valid regex"));
static OPERATOR_LIST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\w+:").expect("valid regex"));
static NAMED_OPERATOR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\w+)(?:: (.*))?$").expect("valid regex"));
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
        return implementation
            .get(1)
            .or_else(|| implementation.get(2))
            .expect("one group matches")
            .as_str();
    }
    let description = description.trim_start();
    match FIRST_WORD.find(description) {
        Some(word)
            if word.as_str() != "CompiledExecutablePipelineStage"
                && !is_operator_list(description) =>
        {
            word.as_str()
        }
        _ => "compiled pipeline",
    }
}

/// A compiled pipeline stage of current workers lists its operators as `Name: description`, separated by tabs.
fn is_operator_list(description: &str) -> bool {
    description.contains('\t') || OPERATOR_LIST.is_match(description)
}

/// The operators a compiled pipeline stage lists, from the scan to the emit, as (name, what it computes or "") pairs, e.g.
/// ("Map", "ID + 1 as ID"). Current workers write `Name: description` separated by tabs. Older ones wrapped the stage in
/// `CompiledExecutablePipelineStage(...)` and each operator in `PhysicalOperator(NES::...PhysicalOperator)`, separated by tabs
/// or, before they described operators, by " -> ".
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
            let part = part.trim();
            let found = if part.starts_with("PhysicalOperator(") {
                OPERATOR.captures(part)?
            } else {
                NAMED_OPERATOR.captures(part)?
            };
            Some((
                found[1].to_string(),
                found
                    .get(2)
                    .map_or(String::new(), |what| what.as_str().to_string()),
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operators_of_current_workers() {
        let stage = "Scan: CSV\tMap: ID + 1 as ID\tMap: TIMESTAMP\tEmit: NATIVE";
        assert_eq!(
            operators(stage),
            vec![
                ("Scan".to_string(), "CSV".to_string()),
                ("Map".to_string(), "ID + 1 as ID".to_string()),
                ("Map".to_string(), "TIMESTAMP".to_string()),
                ("Emit".to_string(), "NATIVE".to_string()),
            ]
        );
        assert_eq!(
            operators("AggregationProbe: WINDOW AGG(A_COUNT as Count())\tMap\tEmit: CSV"),
            vec![
                (
                    "AggregationProbe".to_string(),
                    "WINDOW AGG(A_COUNT as Count())".to_string()
                ),
                ("Map".to_string(), String::new()),
                ("Emit".to_string(), "CSV".to_string()),
            ]
        );
        assert_eq!(short_description(stage), "compiled pipeline");
        assert_eq!(short_description("Scan: NATIVE"), "compiled pipeline");
    }

    #[test]
    fn operators_of_older_workers() {
        let stage = "CompiledExecutablePipelineStage(PhysicalOperator(NES::ScanPhysicalOperator): CSV\tPhysicalOperator(NES::SelectionPhysicalOperator): SELECTION(ID = 1))";
        assert_eq!(
            operators(stage),
            vec![
                ("Scan".to_string(), "CSV".to_string()),
                ("Selection".to_string(), "SELECTION(ID = 1)".to_string()),
            ]
        );
        assert_eq!(short_description(stage), "compiled pipeline");
    }

    #[test]
    fn sources_and_sinks() {
        assert_eq!(
            short_description("source 2: FileSource(filepath: a.csv, totalNumBytesRead: 0)"),
            "FileSource"
        );
        assert_eq!(
            short_description(
                " SourceThread(  originId: 2  source implementation:TCPSource(host: x))"
            ),
            "TCPSource"
        );
        assert_eq!(
            short_description("NetworkSink(connectionId: sink-node:9090, channelId: c)"),
            "NetworkSink"
        );
    }
}
