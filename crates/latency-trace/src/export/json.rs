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

//! Analyses and reports as JSON files, which `merge` reads back and the report page embeds.

use std::path::Path;

use serde::Serialize;

use crate::Result;

/// Writes `value` as compact JSON.
pub fn write(path: &Path, value: &impl Serialize) -> Result<()> {
    let file =
        std::fs::File::create(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::to_writer(std::io::BufWriter::new(file), value)?;
    Ok(())
}

/// `value` as JSON that can stand inside a <script> element: `</` is written as `<\/`, so a description containing `</script>`
/// cannot end the element.
pub fn to_script(value: &impl Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?.replace("</", "<\\/"))
}
