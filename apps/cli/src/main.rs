use std::io::{self, Write};
use std::process::ExitCode;

use pcode_cli::{parse_args, run_with_io};

fn main() -> ExitCode {
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let args = match parse_args(std::env::args_os().skip(1)) {
        Ok(parsed) => parsed,
        Err(err) => {
            let _ignored = writeln!(stderr, "error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ignored = writeln!(stderr, "error: failed to start runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run_with_io(&args, &mut stdout, &mut stderr)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ignored = writeln!(stderr, "error: {err}");
            ExitCode::FAILURE
        }
    }
}
