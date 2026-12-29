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
        Task::Lint { fix } => return lint(fix),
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
    run(&mut cargo)
}

fn lint(fix: bool) -> io::Result<()> {
    let mut clippy = Command::new("cargo");
    clippy.args([
        "+nightly",
        "clippy",
        "--workspace",
        "--all-targets",
        "--all-features",
    ]);
    let mut fmt = Command::new("cargo");
    fmt.args(["+nightly", "fmt", "--all"]);
    let mut taplo = Command::new("taplo");
    taplo.arg("format");
    if fix {
        clippy.args(["--fix", "--allow-dirty", "--allow-staged"]);
    } else {
        clippy.args(["--", "-Dwarnings"]);
        fmt.arg("--check");
        taplo.arg("--check");
    }
    run(&mut clippy)?;
    run(&mut fmt)?;
    run(&mut taplo)?;
    run(&mut Command::new("typos"))?;
    run(Command::new("hawkeye").arg(if fix { "format" } else { "check" }))?;
    run(Command::new("cargo")
        .env("RUSTDOCFLAGS", "-Dwarnings --cfg docsrs")
        .args([
            "+nightly",
            "doc",
            "-p",
            "neostream",
            "--all-features",
            "--no-deps",
        ]))
}

fn run(command: &mut Command) -> io::Result<()> {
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
