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

/// Unpacks loaded files: `.gz` with the browser's DecompressionStream, `.tar` (and `.tar.gz`, `.tgz`) with a reader for the ustar
/// format, including GNU long names and pax paths. Everything else is passed through.

async function gunzip(blob) {
  return new Uint8Array(await new Response(blob.stream().pipeThrough(new DecompressionStream("gzip"))).arrayBuffer());
}

const text = new TextDecoder();
const field = (block, start, length) => {
  const bytes = block.subarray(start, start + length);
  const end = bytes.indexOf(0);
  return text.decode(end < 0 ? bytes : bytes.subarray(0, end));
};
const octal = (block, start, length) => parseInt(field(block, start, length).trim() || "0", 8);

/// The regular files of a tar archive as {name, bytes}.
export function untar(bytes) {
  const files = [];
  let offset = 0;
  let longName = null;
  while (offset + 512 <= bytes.length) {
    const header = bytes.subarray(offset, offset + 512);
    if (header.every(byte => byte === 0)) break;
    const size = octal(header, 124, 12);
    const type = String.fromCharCode(header[156] || 48);
    const prefix = field(header, 345, 155);
    let name = (prefix ? prefix + "/" : "") + field(header, 0, 100);
    const data = bytes.subarray(offset + 512, offset + 512 + size);
    offset += 512 + Math.ceil(size / 512) * 512;
    if (type === "L") {
      longName = field(data, 0, data.length);
      continue;
    }
    if (type === "x") {
      const path = text.decode(data).match(/\d+ path=([^\n]*)\n/);
      if (path) longName = path[1];
      continue;
    }
    if (longName !== null) {
      name = longName;
      longName = null;
    }
    if (type === "0" || type === "\0" || type === "7") files.push({name: name.replace(/^\.\//, ""), bytes: data});
  }
  return files;
}

/// The files in `file` as {name, bytes}; `name` is the path to report it under, e.g. its path in a dropped folder.
export async function expand(file, name) {
  const lower = name.toLowerCase();
  if (lower.endsWith(".tar.gz") || lower.endsWith(".tgz")) {
    return untar(await gunzip(file)).map(entry => ({name: entry.name, bytes: entry.bytes}));
  }
  if (lower.endsWith(".gz")) {
    const bytes = await gunzip(file);
    const inner = name.slice(0, -3);
    return inner.toLowerCase().endsWith(".tar") ? untar(bytes) : [{name: inner, bytes}];
  }
  if (lower.endsWith(".tar")) return untar(new Uint8Array(await file.arrayBuffer()));
  return [{name, bytes: new Uint8Array(await file.arrayBuffer())}];
}
