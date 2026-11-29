#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds the web app into dist/: the analyzer compiled to WebAssembly, its JavaScript bindings, and the page in web/.
#
#   scripts/build-web.sh
#
# Needs the wasm32-unknown-unknown target (rustup target add wasm32-unknown-unknown) and the wasm-bindgen CLI in the version of
# the wasm-bindgen crate (cargo install wasm-bindgen-cli --version 0.2.100). Serve dist/ over HTTP to try it, e.g.
# python3 -m http.server -d dist; browsers do not load WebAssembly modules from file:// pages.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build -p latency-trace-web --profile web --target wasm32-unknown-unknown
rm -rf web/pkg dist
wasm-bindgen --target web --no-typescript --out-dir web/pkg target/wasm32-unknown-unknown/web/latency_trace_web.wasm
mkdir -p dist
cp -r web/. dist/
# The footer says when and from which commit the site was built; a commit with uncommitted changes is marked as such.
commit=$(git rev-parse --short HEAD 2> /dev/null || echo unknown)
git diff --quiet HEAD 2> /dev/null || commit="$commit (modified)"
built="Built $(date -u '+%Y-%m-%d %H:%M UTC') from <a href=\"https://github.com/ls-1801/nes-latency-trace/commit/${commit%% *}\">$commit</a>"
sed -i "s|<!--BUILD-->.*<!--/BUILD-->|$built|" dist/index.html
echo "built dist/ ($(du -sh dist | cut -f1))"
