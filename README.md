# NES Latency Trace

Analyzes the event traces that [NebulaStream](https://github.com/nebulastream/nebulastream) workers record with the `ring` backend,
which builds include by default. It follows every buffer that reaches a sink back to the source buffer it came from, across
pipelines, windows, joins and network hops between workers, and splits its latency into stages.

**Web app: https://ls-1801.github.io/nes-latency-trace/**. Load the trace files of a run and the analysis runs in your browser
(WebAssembly); the files are not uploaded.

## Recording a trace

Workers record nothing until recording is turned on, either at startup with `--worker.event_trace.enabled=true` or while they
run with `nes-cli trace on` (`nes-cli trace off` stops it). `--worker.event_trace.prefix=/tmp/trace/node1` sets where a worker
writes its files, and `--worker.event_trace.query=<text>` traces the buffers of matching queries only. `nes-cli trace on|off
<query>` switches the tracing of one running query.

## What to load

The files of one run, from all of its workers, on one or several hosts:

- `<prefix>.<pid>.bin` and `<prefix>.<pid>.plan` of every worker (`worker.event_trace.prefix` sets the prefix),
- optionally the OS scheduling events of `scripts/latency_sched.sh` (in the NebulaStream repository): `sched.txt` for a run on
  one host, `sched.<hostname>.txt` per host.

In the web app, files can be loaded one by one, as a folder, gzipped (`.gz`), or packed in a `.tar`, `.tar.gz` or `.tgz`. Each load
is one run; load several runs to compare them in one report.

## Outputs

| Output | Content |
| --- | --- |
| Summary | Complete chains per query with p50 and p99, counters, spans still open at the end, mean breakdown around p50, p90, p99 and max |
| `report.html` | Interactive report: pipeline graph, latency over time, stage breakdowns and distributions, what every thread did while a buffer was on its way. With several runs, a selector and a comparison of their percentiles |
| `analysis.json` / `report.json` | The data of the report, to merge or reopen later |
| Chrome trace | Queries, pipelines and tasks per worker thread, as the former `--enable_event_trace` of the worker wrote them |

## Command line tool

```bash
cargo install --git https://github.com/ls-1801/nes-latency-trace latency-trace

latency-trace analyze /tmp/trace --label ring --out /tmp/report     # analysis.json, report.html
latency-trace merge /tmp/a/analysis.json /tmp/b/analysis.json --out /tmp/compare
latency-trace chrome /tmp/trace --out /tmp/chrome [--merge]
latency-trace --help
```

`<traces>` is a directory with `*.bin` files, a prefix such as `/tmp/trace/node1`, or one `.bin` file.

## Layout

| Path | Content |
| --- | --- |
| `crates/latency-trace` | The analyzer (library) and the `latency-trace` command line tool. `parse` reads trace, plan and scheduling files; `analyze` stitches the chains and builds the analysis; `merge` combines runs; `export` writes JSON, the report page, Chrome traces of the statistic events, and the summary |
| `crates/latency-trace/templates/report.html` | The report page, filled with the report's JSON |
| `crates/latency-trace-web` | The analyzer compiled to WebAssembly for the web app |
| `web/` | The web app: page, worker that runs the analyzer, archive reader |

## Development

```bash
cargo test --workspace --release
scripts/build-web.sh                      # needs: rustup target add wasm32-unknown-unknown
                                          #        cargo install wasm-bindgen-cli --version 0.2.100
python3 -m http.server -d dist 8000       # then open http://localhost:8000
```

The trace format is described in `nes-common/src/Util/EventTraceRing.cpp` of NebulaStream; the event types in
`nes-common/include/Util/EventTrace.hpp`. Pushes to `main` run the tests and publish the web app to GitHub Pages.

The analyzer was ported from `scripts/latency_trace.py` of NebulaStream and produces the same analysis.

## License

Apache License 2.0, like NebulaStream.
