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

use crate::run_command;

pub(crate) fn run(fix: bool) -> io::Result<()> {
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
    if fix {
        clippy.args(["--fix", "--allow-dirty", "--allow-staged"]);
    } else {
        clippy.args(["--", "-Dwarnings"]);
        fmt.arg("--check");
    }
    run_command(&mut clippy)?;
    run_command(&mut fmt)?;

    ensure_installed("taplo", "taplo-cli")?;
    let mut taplo = Command::new("taplo");
    taplo.arg("format");
    if !fix {
        taplo.arg("--check");
    }
    run_command(&mut taplo)?;

    ensure_installed("typos", "typos-cli")?;
    run_command(&mut Command::new("typos"))?;

    ensure_installed("hawkeye", "hawkeye")?;
    run_command(Command::new("hawkeye").arg(if fix { "format" } else { "check" }))?;

    run_command(
        Command::new("cargo")
            .env("RUSTDOCFLAGS", "-Dwarnings --cfg docsrs")
            .args([
                "+nightly",
                "doc",
                "--workspace",
                "--all-features",
                "--no-deps",
            ]),
    )
}

fn ensure_installed(binary: &str, package: &str) -> io::Result<()> {
    if which::which(binary).is_ok() {
        return Ok(());
    }

    let mut cargo = Command::new("cargo");
    if which::which("cargo-binstall").is_ok() {
        cargo.args(["binstall", "--no-confirm", "--locked", package]);
    } else {
        cargo.args(["install", "--locked", package]);
    }
    run_command(&mut cargo)
}
