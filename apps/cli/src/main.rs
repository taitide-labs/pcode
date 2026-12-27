use std::io::{self, Read, Write};
use std::process::ExitCode;

use pcode_cli::{parse_args, run_with_io};

fn main() -> ExitCode {
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let mut args = match parse_args(std::env::args_os().skip(1)) {
        Ok(parsed) => parsed,
        Err(err) => {
            let _ignored = writeln!(stderr, "error: {err}");
            return ExitCode::FAILURE;
        }
    };
    if args.prompt.as_deref() == Some("-") {
        let mut buf = String::new();
        if let Err(err) = io::stdin().read_to_string(&mut buf) {
            let _ignored = writeln!(stderr, "error: failed to read prompt from stdin: {err}");
            return ExitCode::FAILURE;
        }
        args.prompt = Some(buf);
    }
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
