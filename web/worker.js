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

/// Runs the analyzer (WebAssembly) off the page's thread. Messages from the page carry an `id` that the answer repeats:
///   {type: "analyze", id, files: [{file, name}], options: {label, keepWarmup, correctClocks, query}}
///     -> progress messages, then {type: "analyzed", summary, ignored, analysis, perfetto} (JSON strings)
///   {type: "chrome", id, run, merge} -> {type: "chrome", traces: "[[name, trace], ...]"}
///   {type: "report", id, inputs, labels, plotlyJs} -> {type: "report", report, html}
///   {type: "forget", run}
/// Errors answer {type: "error", message}. Once the WebAssembly module is loaded, the worker sends {type: "ready", plotlyCdn}.

import init, {Run, merge_reports, plotly_cdn, render_report} from "./pkg/latency_trace_web.js";
import {expand} from "./archive.js";

const ready = init().then(() => postMessage({type: "ready", plotlyCdn: plotly_cdn()}));
/// Runs whose files are kept for the Chrome traces, by the id of their analyze message.
const runs = new Map();

const progress = (id, text) => postMessage({type: "progress", id, text});
const megabytes = bytes => (bytes / 1e6).toFixed(1) + " MB";

async function analyze({id, files, options}) {
  await ready;
  const run = new Run();
  let total = 0;
  for (const [index, {file, name}] of files.entries()) {
    progress(id, `reading ${name} (${index + 1}/${files.length})`);
    for (const entry of await expand(file, name)) {
      run.add_file(entry.name, entry.bytes);
      total += entry.bytes.length;
    }
  }
  progress(id, `analyzing ${megabytes(total)}`);
  const result = run.analyze(options.label, options.keepWarmup, options.correctClocks, options.query || undefined);
  runs.set(id, run);
  const answer = {type: "analyzed", id, summary: result.summary, ignored: result.ignored, analysis: result.analysis ?? null,
    perfetto: result.perfetto ?? null, bytes: total};
  result.free();
  postMessage(answer);
}

onmessage = async ({data}) => {
  try {
    if (data.type === "analyze") await analyze(data);
    else if (data.type === "chrome") {
      await ready;
      const run = runs.get(data.run);
      if (!run) throw new Error("the files of this run are no longer loaded");
      postMessage({type: "chrome", id: data.id, traces: run.chrome(data.merge)});
    } else if (data.type === "report") {
      await ready;
      const report = merge_reports(data.inputs, data.labels);
      postMessage({type: "report", id: data.id, report, html: render_report(report, data.plotlyJs ?? undefined)});
    } else if (data.type === "forget") {
      runs.get(data.run)?.free();
      runs.delete(data.run);
    }
  } catch (error) {
    postMessage({type: "error", id: data.id, message: error instanceof Error ? error.message : String(error)});
  }
};
