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

mod lint;

use std::io;
use std::process::Command;

use clap::Parser;

/// Develop and check the neostream workspace.
#[derive(Parser)]
#[command(bin_name = "cargo x")]
enum Task {
    /// Compile all workspace targets.
    Build {
        /// Require an up-to-date Cargo.lock.
        #[arg(long)]
        locked: bool,
    },
    /// Check all targets with nightly warnings denied.
    Check,
    /// Run the workspace tests and doctests.
    Test {
        /// Show test output as it is produced.
        #[arg(long)]
        no_capture: bool,
    },
    /// Check Rust, TOML, spelling, license headers and docs.rs documentation.
    Lint {
        /// Apply Clippy, rustfmt, Taplo and Hawkeye fixes.
        #[arg(long)]
        fix: bool,
    },
    /// Run library and integration tests under Miri.
    Miri,
    /// Run the fixed-workload benchmarks.
    Bench {
        /// Compile without running the benchmarks.
        #[arg(long)]
        no_run: bool,
        /// Arguments for the runner. Use -- --help to list them.
        #[arg(last = true, conflicts_with = "no_run")]
        args: Vec<String>,
    },
}

fn main() -> io::Result<()> {
    let mut cargo = Command::new("cargo");
    match Task::parse() {
        Task::Build { locked } => {
            cargo.args(["build", "--workspace", "--all-features", "--all-targets"]);
            if locked {
                cargo.arg("--locked");
            }
        }
        Task::Check => {
            cargo.env("RUSTFLAGS", "-Dwarnings").args([
                "+nightly",
                "check",
                "--workspace",
                "--all-targets",
                "--all-features",
            ]);
        }
        Task::Test { no_capture } => {
            cargo.args(["test", "--workspace", "--all-features"]);
            if no_capture {
                cargo.args(["--", "--nocapture"]);
            }
        }
        Task::Lint { fix } => return lint::run(fix),
        Task::Miri => {
            cargo.args([
                "+nightly",
                "miri",
                "test",
                "--all-features",
                "--tests",
                "-p",
                "neostream",
                "-p",
                "tests-integration",
            ]);
        }
        Task::Bench { no_run, args } => {
            cargo.args(["bench", "-p", "benchmarks", "--bench", "benchmarks"]);
            if no_run {
                cargo.arg("--no-run");
            }
            if !args.is_empty() {
                cargo.arg("--").args(args);
            }
        }
    }
    run_command(&mut cargo)
}

fn run_command(command: &mut Command) -> io::Result<()> {
    command.current_dir(env!("CARGO_WORKSPACE_DIR"));
    eprintln!("{command:?}");
    let status = command.status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "{command:?} failed with {status}"
        )));
    }
    Ok(())
}
