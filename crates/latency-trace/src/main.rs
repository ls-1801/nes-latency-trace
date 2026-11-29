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

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use latency_trace::analyze::{self, Analysis, stats};
use latency_trace::export::html::{self, Plotly};
use latency_trace::export::{chrome, json, perfetto, summary};
use latency_trace::{Result, merge, parse};

/// Analyzes the event trace files of NebulaStream workers built with -DNES_EVENT_TRACE_BACKENDS=ring.
#[derive(Parser)]
#[command(name = "latency-trace", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Stitches every buffer that reached a sink back to its source, prints a summary, and writes analysis.json, report.html and
    /// trace.json (for https://ui.perfetto.dev).
    Analyze(AnalyzeArgs),
    /// Combines analyses (or merged reports) into one report.json and report.html, to compare runs.
    Merge(MergeArgs),
    /// Writes the statistic events (queries, pipelines, tasks) as Chrome traces, for https://ui.perfetto.dev or chrome://tracing.
    Chrome(ChromeArgs),
}

#[derive(Args)]
struct AnalyzeArgs {
    /// A directory with *.bin files, a trace prefix such as /tmp/trace/node1, or one .bin file.
    traces: PathBuf,
    /// Output directory.
    #[arg(long, default_value = ".")]
    out: PathBuf,
    /// Name of the run in compared reports [default: the name of <TRACES>].
    #[arg(long)]
    label: Option<String>,
    /// Console breakdown and trace.json only for queries whose name contains this.
    #[arg(long)]
    query: Option<String>,
    /// Keep buffers that started before every pipeline ran once.
    #[arg(long)]
    keep_warmup: bool,
    /// Trust the system clocks of different hosts instead of aligning them with the network acks.
    #[arg(long)]
    no_clock_correction: bool,
    /// Embed this plotly.min.js, so the report opens offline [default: load Plotly from a CDN].
    #[arg(long, value_name = "FILE")]
    plotly_js: Option<PathBuf>,
}

#[derive(Args)]
struct MergeArgs {
    /// Files written by `analyze` (analysis.json) or `merge` (report.json).
    #[arg(required = true)]
    inputs: Vec<PathBuf>,
    /// Output directory.
    #[arg(long, default_value = ".")]
    out: PathBuf,
    /// Embed this plotly.min.js, so the report opens offline [default: load Plotly from a CDN].
    #[arg(long, value_name = "FILE")]
    plotly_js: Option<PathBuf>,
}

#[derive(Args)]
struct ChromeArgs {
    /// A directory with *.bin files, a trace prefix such as /tmp/trace/node1, or one .bin file.
    traces: PathBuf,
    /// Output directory.
    #[arg(long, default_value = ".")]
    out: PathBuf,
    /// Write all workers into one trace.json instead of trace_<host>_<pid>.json per worker.
    #[arg(long)]
    merge: bool,
}

fn create(out: &Path) -> Result<()> {
    std::fs::create_dir_all(out).map_err(|error| format!("{}: {error}", out.display()).into())
}

fn run_analyze(args: AnalyzeArgs) -> Result<ExitCode> {
    let trace = parse::load(
        &parse::read_traces(&args.traces)?,
        !args.no_clock_correction,
    )?;
    // The report keeps the warm-up chains, marked, so the page can show them on request.
    let everything = analyze::stitch(&trace, true, true);
    let stitched = analyze::stitch(&trace, !args.keep_warmup, false);
    print!("{}", summary::overview(&trace, &stitched));

    let mut chains = stitched.chains;
    if let Some(query) = &args.query {
        chains.retain(|chain| chain.query.contains(query.as_str()));
    }
    if chains.is_empty() {
        return Ok(ExitCode::FAILURE);
    }
    let sorted = stats::by_latency(&chains);
    print!("{}", summary::breakdown(&stats::breakdown(&sorted)));

    create(&args.out)?;
    let label = args.label.unwrap_or_else(|| {
        args.traces.file_name().map_or_else(
            || args.traces.display().to_string(),
            |name| name.to_string_lossy().into_owned(),
        )
    });
    let analysis = Analysis {
        label,
        data: analyze::analyze(&trace, &everything.chains),
    };
    let (analysis_path, trace_path, report_path) = (
        args.out.join("analysis.json"),
        args.out.join("trace.json"),
        args.out.join("report.html"),
    );
    json::write(&analysis_path, &analysis)?;
    perfetto::write(&trace_path, &sorted)?;
    html::write(
        &report_path,
        &analysis.into(),
        &Plotly::from_option(args.plotly_js.as_deref())?,
    )?;
    println!(
        "\nwrote {}, {}, {}",
        analysis_path.display(),
        trace_path.display(),
        report_path.display()
    );
    Ok(ExitCode::SUCCESS)
}

fn run_merge(args: MergeArgs) -> Result<ExitCode> {
    let reports = args
        .inputs
        .iter()
        .map(|path| merge::read(path))
        .collect::<Result<Vec<_>>>()?;
    let report = merge::merge(reports);
    create(&args.out)?;
    let (json_path, report_path) = (args.out.join("report.json"), args.out.join("report.html"));
    json::write(&json_path, &report)?;
    html::write(
        &report_path,
        &report,
        &Plotly::from_option(args.plotly_js.as_deref())?,
    )?;
    let labels: Vec<&str> = report
        .analyses
        .iter()
        .map(|analysis| analysis.label.as_str())
        .collect();
    println!(
        "merged {}: wrote {}, {}",
        labels.join(", "),
        json_path.display(),
        report_path.display()
    );
    Ok(ExitCode::SUCCESS)
}

fn run_chrome(args: ChromeArgs) -> Result<ExitCode> {
    for (path, events) in chrome::write(&parse::read_traces(&args.traces)?, &args.out, args.merge)?
    {
        println!("wrote {} ({events} events)", path.display());
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Analyze(args) => run_analyze(args),
        Command::Merge(args) => run_merge(args),
        Command::Chrome(args) => run_chrome(args),
    };
    result.unwrap_or_else(|error| {
        eprintln!("latency-trace: {error}");
        ExitCode::FAILURE
    })
}
