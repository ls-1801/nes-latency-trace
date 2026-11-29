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

/// The page: loads the files of a run, has the worker analyze them, and offers the results. A run is either the trace files of one
/// load (analyzed in the worker) or an analysis.json / report.json loaded as is.

const worker = new Worker(new URL("./worker.js", import.meta.url), {type: "module"});
const $ = id => document.getElementById(id);
const runs = [];
let nextId = 1;
let plotlyCdn = null;
/// Answers of the worker by message id, for requests that wait for one.
const pending = new Map();

worker.onmessage = ({data}) => {
  if (data.type === "ready") {
    plotlyCdn = data.plotlyCdn;
    return;
  }
  const run = runs.find(r => r.id === data.id);
  if (data.type === "progress" && run) return setStatus(run, data.text, "working");
  if (data.type === "analyzed" && run) return analyzed(run, data);
  if (data.type === "error" && run && run.state === "analyzing") {
    run.state = "failed";
    return setStatus(run, data.message, "error");
  }
  const waiting = pending.get(data.id);
  if (waiting) {
    pending.delete(data.id);
    data.type === "error" ? waiting.reject(new Error(data.message)) : waiting.resolve(data);
  }
};
worker.onerror = event => {
  for (const run of runs.filter(r => r.state === "analyzing")) {
    run.state = "failed";
    setStatus(run, `The analyzer stopped: ${event.message || "out of memory?"}`, "error");
  }
};

function request(message) {
  const id = nextId++;
  return new Promise((resolve, reject) => {
    pending.set(id, {resolve, reject});
    worker.postMessage({...message, id});
  });
}

// --- Loading -------------------------------------------------------------------------------------------------------------------

/// All files below a dropped entry, with their path.
async function filesOf(entry, path = "") {
  if (entry.isFile) return [{file: await new Promise((resolve, reject) => entry.file(resolve, reject)), name: path + entry.name}];
  const reader = entry.createReader();
  const children = [];
  for (let batch; (batch = await new Promise((resolve, reject) => reader.readEntries(resolve, reject))).length;) children.push(...batch);
  return (await Promise.all(children.map(child => filesOf(child, `${path}${entry.name}/`)))).flat();
}

/// One trace run from the trace files, and one run per analysis.json or report.json.
async function load(files) {
  const json = files.filter(f => f.name.toLowerCase().endsWith(".json"));
  const traces = files.filter(f => !f.name.toLowerCase().endsWith(".json"));
  for (const {file, name} of json) addJsonRun(file, name);
  if (traces.length) addTraceRun(traces);
}

/// The common folder of the files, or the archive's name, or a counted name.
function defaultLabel(files) {
  const folders = new Set(files.map(f => (f.name.includes("/") ? f.name.split("/")[0] : "")));
  if (folders.size === 1 && !folders.has("")) return [...folders][0];
  if (files.length === 1) return files[0].name.replace(/\.(tar\.gz|tgz|tar|gz)$/i, "");
  return `run ${runs.length + 1}`;
}

function addTraceRun(files) {
  const run = createRun(defaultLabel(files), "traces");
  run.files = files;
  const bytes = files.reduce((sum, f) => sum + f.file.size, 0);
  run.element.querySelector(".meta").textContent = `${files.length} file${files.length === 1 ? "" : "s"}, ${(bytes / 1e6).toFixed(1)} MB`;
  run.state = "analyzing";
  setStatus(run, "starting", "working");
  worker.postMessage({type: "analyze", id: run.id, files, options: {
    label: run.label(), keepWarmup: $("keep-warmup").checked, correctClocks: $("correct-clocks").checked, query: $("query").value.trim(),
  }});
}

async function addJsonRun(file, name) {
  const run = createRun(name.replace(/\.json$/i, "").split("/").pop(), "json");
  run.element.querySelector(".meta").textContent = `${name}, ${(file.size / 1e6).toFixed(1)} MB`;
  try {
    const text = await file.text();
    const parsed = JSON.parse(text);
    const analyses = parsed.analyses ?? (parsed.data ? [parsed] : null);
    if (!analyses) throw new Error("not an analysis.json or report.json");
    run.analysis = text;
    run.state = "done";
    if (analyses.length === 1) run.element.querySelector(".label").value = analyses[0].label;
    else run.element.querySelector(".label").disabled = true;
    setStatus(run, analyses.length === 1 ? "Analysis loaded." : `Report with ${analyses.length} runs: ${analyses.map(a => a.label).join(", ")}.`);
    run.element.querySelector(".run-buttons").hidden = false;
    for (const button of [".download-perfetto", ".download-chrome"]) run.element.querySelector(button).hidden = true;
  } catch (error) {
    run.state = "failed";
    setStatus(run, `${name}: ${error.message}`, "error");
  }
  updateActions();
}

function createRun(label, source) {
  const element = $("run-template").content.firstElementChild.cloneNode(true);
  const run = {id: nextId++, source, element, state: "new", analysis: null, perfetto: null, files: []};
  run.label = () => element.querySelector(".label").value.trim() || "run";
  element.querySelector(".label").value = label;
  element.querySelector(".label").addEventListener("change", updateActions);
  element.querySelector(".remove").addEventListener("click", () => removeRun(run));
  element.querySelector(".download-analysis").addEventListener("click", () => download(`${slug(run.label())}.analysis.json`, run.analysis));
  element.querySelector(".download-perfetto").addEventListener("click", () => download(`${slug(run.label())}.perfetto.json`, run.perfetto));
  element.querySelector(".download-chrome").addEventListener("click", () => downloadChrome(run));
  $("runs").appendChild(element);
  runs.push(run);
  return run;
}

function removeRun(run) {
  runs.splice(runs.indexOf(run), 1);
  run.element.remove();
  if (run.source === "traces") worker.postMessage({type: "forget", run: run.id});
  updateActions();
}

function analyzed(run, result) {
  run.state = result.analysis ? "done" : "failed";
  run.analysis = result.analysis;
  run.perfetto = result.perfetto;
  const element = run.element;
  setStatus(run, result.analysis ? `Analyzed ${(result.bytes / 1e6).toFixed(1)} MB.` : "No buffer could be followed from a source to a sink: the run has no complete chain.",
    result.analysis ? "" : "error");
  element.querySelector(".summary pre").textContent = result.summary;
  element.querySelector(".summary").hidden = false;
  element.querySelector(".summary").open = runs.length === 1;
  if (result.ignored.length) {
    const ignored = element.querySelector(".ignored");
    ignored.hidden = false;
    ignored.textContent = `Not used: ${result.ignored.join(", ")}`;
  }
  element.querySelector(".run-buttons").hidden = false;
  element.querySelector(".download-analysis").disabled = !run.analysis;
  element.querySelector(".download-perfetto").disabled = !run.perfetto;
  updateActions();
}

function setStatus(run, text, kind = "") {
  const status = run.element.querySelector(".status");
  status.textContent = text;
  status.className = `status ${kind}`;
}

// --- Results -------------------------------------------------------------------------------------------------------------------

const slug = text => text.replace(/[^\w.+-]+/g, "_").replace(/^_+|_+$/g, "") || "run";

function download(name, content, type = "application/json") {
  const url = URL.createObjectURL(new Blob([content], {type}));
  const link = Object.assign(document.createElement("a"), {href: url, download: name});
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 60_000);
}

async function downloadChrome(run) {
  setStatus(run, "writing the Chrome trace", "working");
  try {
    const {traces} = await request({type: "chrome", run: run.id, merge: true});
    const [[, trace]] = JSON.parse(traces);
    download(`${slug(run.label())}.chrome.json`, JSON.stringify(trace));
    setStatus(run, "Chrome trace written: open it in ui.perfetto.dev or chrome://tracing.");
  } catch (error) {
    setStatus(run, error.message, "error");
  }
}

const analyzedRuns = () => runs.filter(run => run.state === "done" && run.analysis);

function updateActions() {
  const done = analyzedRuns();
  $("actions").hidden = !done.length;
  const busy = runs.some(run => run.state === "analyzing");
  $("actions-hint").textContent = done.length > 1
    ? `The report shows ${done.length} runs: a selector switches between them, and a card compares their latency percentiles.`
    : "Load another run to compare them in one report.";
  for (const id of ["open-report", "download-report", "download-offline", "download-report-json"]) $(id).disabled = busy || !done.length;
}

/// The report of all analyzed runs: its JSON and its page, with Plotly embedded when `plotlyJs` is given.
async function report(plotlyJs) {
  const done = analyzedRuns();
  return request({type: "report", inputs: done.map(run => run.analysis), labels: done.map(run => (run.source === "traces" || !run.element.querySelector(".label").disabled ? run.label() : "")), plotlyJs});
}

async function withReport(action, plotly = false) {
  const status = $("report-status");
  status.className = "status working";
  status.textContent = plotly ? "fetching Plotly and writing the report" : "writing the report";
  try {
    let plotlyJs = null;
    if (plotly) {
      const response = await fetch(plotlyCdn);
      if (!response.ok) throw new Error(`could not fetch Plotly from ${plotlyCdn}: ${response.status}`);
      plotlyJs = await response.text();
    }
    await action(await report(plotlyJs));
    status.className = "status";
    status.textContent = "";
  } catch (error) {
    status.className = "status error";
    status.textContent = error.message;
  }
}

$("open-report").addEventListener("click", () => {
  // Opened before the report exists, so the browser does not block it as a popup.
  const tab = window.open("", "_blank");
  withReport(async ({html}) => {
    const url = URL.createObjectURL(new Blob([html], {type: "text/html"}));
    if (tab) tab.location = url;
    else window.location = url;
  });
});
$("download-report").addEventListener("click", () => withReport(({html}) => download("report.html", html, "text/html")));
$("download-offline").addEventListener("click", () => withReport(({html}) => download("report.html", html, "text/html"), true));
$("download-report-json").addEventListener("click", () => withReport(({report}) => download("report.json", report)));

// --- Input ---------------------------------------------------------------------------------------------------------------------

const drop = $("drop");
for (const name of ["dragenter", "dragover"]) drop.addEventListener(name, event => { event.preventDefault(); drop.classList.add("over"); });
for (const name of ["dragleave", "drop"]) drop.addEventListener(name, () => drop.classList.remove("over"));
drop.addEventListener("drop", async event => {
  event.preventDefault();
  const entries = [...event.dataTransfer.items].map(item => item.webkitGetAsEntry?.()).filter(Boolean);
  const files = entries.length
    ? (await Promise.all(entries.map(entry => filesOf(entry)))).flat()
    : [...event.dataTransfer.files].map(file => ({file, name: file.name}));
  if (files.length) load(files);
});
$("pick-files").addEventListener("click", () => $("files").click());
$("pick-folder").addEventListener("click", () => $("folder").click());
for (const id of ["files", "folder"]) {
  $(id).addEventListener("change", event => {
    const files = [...event.target.files].map(file => ({file, name: file.webkitRelativePath || file.name}));
    event.target.value = "";
    if (files.length) load(files);
  });
}
// Files dropped outside the drop zone would replace the page.
for (const name of ["dragover", "drop"]) window.addEventListener(name, event => event.preventDefault());
