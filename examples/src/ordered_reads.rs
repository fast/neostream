// Copyright 2026 FastLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! How do I read files concurrently and print line counts in argument order?
//!
//! `buffer_ordered(4)` polls up to four reads concurrently and delivers results in
//! path order. If a read fails, the loop prints the counts for earlier files
//! and `?` stops it before any later results are printed.

use std::env;
use std::io;
use std::path::PathBuf;

use neostream::StreamExt as _;
use neostream::TryStreamExt as _;
use neostream::from_iter;
use tokio::fs;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut paths: Vec<_> = env::args_os().skip(1).map(PathBuf::from).collect();
    if paths.is_empty() {
        paths = vec!["README.md".into(), "Cargo.toml".into()];
    }

    let mut counts = from_iter(paths).map(line_count).buffer_ordered(4);

    while let Some((path, lines)) = counts.try_next().await? {
        println!("{lines:>8} {}", path.display());
    }
    Ok(())
}

async fn line_count(path: PathBuf) -> io::Result<(PathBuf, usize)> {
    let text = fs::read_to_string(&path).await?;
    Ok((path, text.lines().count()))
}
