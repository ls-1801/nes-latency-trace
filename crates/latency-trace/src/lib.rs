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

//! Analyzes the event trace files that NebulaStream workers write with the ring backend (nes-common/include/Util/EventTrace.hpp).
//!
//! - [`parse`] reads trace, plan and scheduling files into a [`model::Trace`],
//! - [`analyze`] stitches every sink buffer back to its source and builds the [`analyze::Analysis`] the report shows,
//! - [`merge`] combines labeled analyses into one [`merge::Report`] to compare runs,
//! - [`export`] writes JSON, the report page, Chrome traces of the statistic events, and a console summary.

pub mod analyze;
pub mod export;
pub mod merge;
pub mod model;
pub mod parse;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
