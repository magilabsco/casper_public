//! `casper-shim`: stands in for the `leviathan` binary (set the agent's
//! `LEVIATHAN_BIN` to it). `... mcp` runs through Casper's proxy; everything
//! else runs the real Leviathan (`CASPER_LEVIATHAN`, default `leviathan`).
//! After a successful `index`, `CASPER_DIGEST_ON_INDEX=1` builds the digest
//! and `CASPER_SELFPLAY_ON_INDEX=1` also trains on it.

use std::process::{Command, ExitCode};

use casper::state::State;
use casper::{Mode, Weights, digest::Digest, proxy, selfplay};

/// The Leviathan subcommand: the first word that is not an option or an
/// option's value.
fn subcommand(args: &[String]) -> Option<&str> {
    let mut skip = false;
    for a in args {
        if skip {
            skip = false;
            continue;
        }
        if a == "--index" || a == "-c" || a == "--config" || a == "--max-chars" {
            skip = true;
            continue;
        }
        if !a.starts_with('-') {
            return Some(a);
        }
    }
    None
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let leviathan = std::env::var("CASPER_LEVIATHAN").unwrap_or_else(|_| "leviathan".into());
    let on = |k: &str| std::env::var(k).is_ok_and(|v| v == "1");
    match subcommand(&args) {
        Some("mcp") => ExitCode::from(proxy::run(&leviathan, &args, State::from_env(), Mode::from_env()) as u8),
        sub => {
            let status = match Command::new(&leviathan).args(&args).status() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("casper: cannot run {leviathan}: {e}");
                    return ExitCode::from(1);
                }
            };
            if sub == Some("index")
                && status.success()
                && on("CASPER_DIGEST_ON_INDEX")
                && let Some(state) = State::from_env()
                && let Some(index) = args.windows(2).find(|w| w[0] == "--index").map(|w| w[1].clone())
            {
                match Digest::build(std::path::Path::new(&index)) {
                    Ok(d) => {
                        let _ = d.save(&state.digest_path());
                        if on("CASPER_SELFPLAY_ON_INDEX") {
                            let _ = state.with_policy_lock(|p| {
                                selfplay::train(&d, p, 300, 1, Default::default(), Weights::default())
                            });
                        }
                    }
                    Err(e) => eprintln!("casper: digest skipped: {e}"),
                }
            }
            ExitCode::from(status.code().unwrap_or(1) as u8)
        }
    }
}
