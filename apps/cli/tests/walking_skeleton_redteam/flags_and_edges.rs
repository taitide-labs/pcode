use crate::helpers::{run_cli, temp_dir};

fn assert_help(status: std::process::ExitStatus, stdout: &[u8]) {
    assert!(status.success(), "--help must exit 0");
    assert!(
        String::from_utf8_lossy(stdout).contains("Usage: pcode-cli"),
        "--help must print usage text"
    );
}

fn assert_missing_resume(status: std::process::ExitStatus, stderr: &[u8]) {
    assert!(
        !status.success(),
        "--resume with missing conversation id must exit non-zero"
    );
    let err = String::from_utf8_lossy(stderr);
    assert!(
        err.contains("999999") || err.contains("not found"),
        "--resume missing id stderr must be clear, got: {err}"
    );
}

fn assert_empty_continue(status: std::process::ExitStatus, stderr: &[u8]) {
    assert!(
        !status.success(),
        "--continue on empty DB must exit non-zero"
    );
    assert!(
        !String::from_utf8_lossy(stderr).trim().is_empty(),
        "--continue on empty DB must print clear error to stderr"
    );
}

fn assert_invalid_case(case: &[&str], status: std::process::ExitStatus) {
    assert!(
        !status.success(),
        "invalid CLI invocation {case:?} must exit non-zero"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_flag_validation_and_edge_attacks() -> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_dir("flags")?;
    let db_path = ws.join("empty.sqlite");
    let ws_str = ws.to_string_lossy().into_owned();
    let db_str = db_path.to_string_lossy().into_owned();
    let mock_url = Some("http://127.0.0.1:9/v1".to_owned());

    let help = run_cli(vec!["--help".to_owned()], None, None, Vec::new()).await?;
    assert_help(help.status, &help.stdout);

    let missing_resume = run_cli(
        vec![
            "--cwd".to_owned(),
            ws_str.clone(),
            "--db".to_owned(),
            db_str.clone(),
            "--resume".to_owned(),
            "999999".to_owned(),
            "-p".to_owned(),
            "hi".to_owned(),
        ],
        mock_url.clone(),
        None,
        Vec::new(),
    )
    .await?;
    assert_missing_resume(missing_resume.status, &missing_resume.stderr);

    let empty_continue = run_cli(
        vec![
            "--cwd".to_owned(),
            ws_str.clone(),
            "--db".to_owned(),
            db_str,
            "--continue".to_owned(),
            "-p".to_owned(),
            "hi".to_owned(),
        ],
        mock_url.clone(),
        None,
        Vec::new(),
    )
    .await?;
    assert_empty_continue(empty_continue.status, &empty_continue.stderr);

    let invalid_cases = [
        vec!["--no-session", "--continue", "-p", "hi"],
        vec!["--resume", "1", "--continue", "-p", "hi"],
        vec!["--temperature", "NaN", "-p", "hi"],
        vec!["--cwd", &ws_str],
    ];
    for case in invalid_cases {
        let args = case.iter().map(|s| (*s).to_owned()).collect();
        let out = run_cli(args, mock_url.clone(), None, Vec::new()).await?;
        assert_invalid_case(&case, out.status);
    }

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}
