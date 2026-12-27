use std::time::{Duration, Instant};

use pcode_coding_std::{
    CodingStdConfig, CodingStdExtension, ProjectTrustGate, READ_ONLY_TOOL_NAMES, is_secret_env_var,
    is_sensitive_path,
};
use pcode_delta::JsonValue;
use pcode_extension::{ExtensionBundle, ToolExecutionOutput};
use pcode_model::ToolResultContentBlock;

use crate::helpers::{
    StubToolCtx, exec_tool, make_ext, obj, prompt_input, temp_workspace, unpack_result,
};

fn assert_true(cond: bool, msg: &str) {
    assert!(cond, "{msg}");
}

fn assert_eq_usize(actual: usize, expected: usize, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_eq_u32(actual: u32, expected: u32, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_eq_opt_bool(actual: Option<bool>, expected: Option<bool>, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_eq_opt_u64(actual: Option<u64>, expected: Option<u64>, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_eq_str(actual: &str, expected: &str, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_read_only_tools(names: &[String]) {
    let expected: Vec<String> = READ_ONLY_TOOL_NAMES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    assert_eq!(
        names, expected,
        "read_only CodingStdConfig must expose only read, grep, find, ls"
    );
}

#[test]
fn sensitive_path_and_secret_env_hardening() {
    for blocked in [
        ".git/config",
        ".git/hooks/pre-commit",
        ".git/info/exclude",
        ".git/modules/sub/config",
        ".git/worktrees/wt/config",
        ".gitmodules",
        ".bashrc",
        ".zshrc",
        ".bash_profile",
        ".zprofile",
        ".mcp.json",
        ".env",
        ".env.local",
    ] {
        assert_true(
            is_sensitive_path(std::path::Path::new(blocked)),
            &format!("path `{blocked}` must be blocked as sensitive"),
        );
    }
    for allowed in [
        ".env.example",
        ".env.template",
        ".env.sample",
        ".gitignore",
        ".gitattributes",
    ] {
        assert_true(
            !is_sensitive_path(std::path::Path::new(allowed)),
            &format!("example env path `{allowed}` must be allowed"),
        );
    }
    for secret in [
        "CUSTOM_API_KEY",
        "MY_APP_SECRET",
        "MY_SECRET_VALUE",
        "SERVICE_TOKEN",
        "database_url",
        "DB_PASSWORD",
        "DEPLOY_PRIVATE_KEY",
    ] {
        assert_true(
            is_secret_env_var(secret),
            &format!("env var `{secret}` must be stripped as secret"),
        );
    }
    assert_true(
        !is_secret_env_var("PATH"),
        "PATH must not be stripped as secret",
    );
    assert_true(
        !is_secret_env_var("CARGO_HOME"),
        "CARGO_HOME must not be stripped as secret",
    );
}

#[cfg(unix)]
#[test]
fn trust_ledger_atomic_write_sets_0600_mode() -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let ws = temp_workspace("trust-mode")?;
    let ledger = ws.join("trust.json");
    let gate = ProjectTrustGate::new(Some(ledger.clone()), false);
    gate.record_trust(&ws)?;
    let mode = std::fs::metadata(&ledger)?.permissions().mode() & 0o777;
    assert_eq_u32(mode, 0o600, "trust ledger must be written with mode 0600");
    let leftover = std::fs::read_dir(&ws)?
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with(".trust-tmp-"))
        .count();
    assert_eq_usize(leftover, 0, "no temp trust ledger files may remain");

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn bash_invalid_utf8_streams_with_replacement_and_spills_large_output()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-bad-utf8")?;
    let max_bytes = 16 * 1024_usize;
    let payload_path = ws.join("bad.bin");
    let mut payload = vec![0xFF_u8];
    payload.resize(1_usize.saturating_add(256 * 1024), b'A');
    std::fs::write(&payload_path, &payload)?;

    let ext = CodingStdExtension::new(
        CodingStdConfig::new(&ws).with_bash_output_limits(max_bytes, 2_000),
    )?;
    let ctx = StubToolCtx::default();
    let (text, details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[("command", JsonValue::String("cat bad.bin".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_true(!is_error, "cat bad.bin must succeed");
    assert_true(
        !ctx.chunks().is_empty(),
        "0xFF prefix must NOT jam streaming output updates",
    );
    let combined = ctx.chunks().join("");
    assert_true(
        combined.contains('\u{FFFD}'),
        "invalid 0xFF byte must decode to U+FFFD",
    );
    let spill = details
        .as_ref()
        .and_then(|d| d.get("fullOutputPath"))
        .and_then(JsonValue::as_str);
    assert_true(
        spill.is_some() && text.contains("full output saved to"),
        "output exceeding max_bash_bytes must spill to a temp file and report its path",
    );
    if let Some(path) = spill {
        let _ignored = std::fs::remove_file(path);
    }

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn bash_timeout_kills_grandchild_and_background_fd_does_not_hang()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-pgid")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();
    let pid_file = ws.join("grandchild.pid");
    let cmd = format!("sleep 30 & echo $! > {}; wait", pid_file.display());
    let (text, _details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[
                ("command", JsonValue::String(cmd)),
                ("timeout_ms", JsonValue::from(80_u64)),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        is_error && text.contains("timed out"),
        "grandchild sleep command must time out",
    );
    if pid_file.exists() {
        let pid_str = std::fs::read_to_string(&pid_file)?.trim().to_owned();
        if !pid_str.is_empty() {
            let mut alive = true;
            for _ in 0..50 {
                let status = std::process::Command::new("kill")
                    .args(["-0", &pid_str])
                    .status()?;
                if !status.success() {
                    alive = false;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_true(
                !alive,
                &format!("grandchild PID {pid_str} must be killed after timeout"),
            );
        }
    }

    let bg_started = Instant::now();
    let (bg_text, _bg_details, bg_err) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[
                (
                    "command",
                    JsonValue::String("echo done; (sleep 10 &) >/dev/null 2>&1; exit 0".to_owned()),
                ),
                ("timeout_ms", JsonValue::from(5_000_u64)),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        !bg_err && bg_text.contains("done"),
        "command with detached background process must complete cleanly",
    );
    assert_true(
        bg_started.elapsed() < Duration::from_secs(2),
        "EXIT_STDIO_GRACE_MS must prevent hanging until full timeout",
    );

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn read_tool_handles_huge_line_binary_png_and_bad_offset()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("read-overhaul")?;
    let max_bytes = 4 * 1024_usize;
    let ext =
        CodingStdExtension::new(CodingStdConfig::new(&ws).with_read_limits(max_bytes, 2_000))?;
    let ctx = StubToolCtx::default();

    let huge = "x".repeat(256 * 1024);
    std::fs::write(ws.join("huge.txt"), &huge)?;
    let (huge_text, huge_details, huge_err) = unpack_result(
        exec_tool(
            &ext,
            "read",
            obj(&[("path", JsonValue::String("huge.txt".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_true(!huge_err, "huge single-line file must truncate safely");
    assert_true(
        huge_text.len() <= max_bytes && huge_text.contains("[truncated:"),
        "huge single-line output including truncation notice must fit within max_bytes",
    );
    assert_eq_opt_bool(
        huge_details
            .as_ref()
            .and_then(|d| d.get("truncated"))
            .and_then(JsonValue::as_bool),
        Some(true),
        "details.truncated must be true for oversized line 1",
    );

    std::fs::write(ws.join("bin.dat"), [b'a', 0_u8, b'b', 0_u8])?;
    let (bin_text, _d, bin_err) = unpack_result(
        exec_tool(
            &ext,
            "read",
            obj(&[("path", JsonValue::String("bin.dat".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        bin_err && bin_text.to_ascii_lowercase().contains("binary"),
        "non-image binary file containing NUL must return error",
    );

    let tiny_png: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
        0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    std::fs::write(ws.join("pixel.png"), tiny_png)?;
    let png_out = exec_tool(
        &ext,
        "read",
        obj(&[("path", JsonValue::String("pixel.png".to_owned()))]),
        &ctx,
    )
    .await?;
    let has_image_block = match png_out {
        ToolExecutionOutput::Result {
            output: Some(blocks),
            is_error: false,
            ..
        } => blocks.iter().any(|b| match b {
            ToolResultContentBlock::Image(img) => {
                img.mime_type == "image/png" && !img.data.is_empty()
            }
            ToolResultContentBlock::Text(_) | _ => false,
        }),
        ToolExecutionOutput::Result { .. } | ToolExecutionOutput::Park(_) => false,
    };
    assert_true(
        has_image_block,
        "valid PNG must return ToolResultContentBlock::Image",
    );

    std::fs::write(ws.join("short.txt"), "one\ntwo\n")?;
    let (off_text, _d, off_err) = unpack_result(
        exec_tool(
            &ext,
            "read",
            obj(&[
                ("path", JsonValue::String("short.txt".to_owned())),
                ("offset", JsonValue::from(50_u64)),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        off_err && off_text.contains('2'),
        "out-of-range offset must fail and report total line count (2)",
    );

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[cfg(unix)]
async fn verify_multihunk_and_overlap(
    ext: &CodingStdExtension,
    ws: &std::path::Path,
    ctx: &StubToolCtx,
) -> Result<(), Box<dyn std::error::Error>> {
    let edits_arg = JsonValue::Array(vec![
        JsonValue::Object(obj(&[
            ("old_text", JsonValue::String("lineA".to_owned())),
            ("new_text", JsonValue::String("HEAD".to_owned())),
        ])),
        JsonValue::Object(obj(&[
            ("old_text", JsonValue::String("third".to_owned())),
            ("new_text", JsonValue::String("TAIL".to_owned())),
        ])),
    ]);
    let (_mt, m_details, m_err) = unpack_result(
        exec_tool(
            ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("bom_crlf.txt".to_owned())),
                ("edits", edits_arg),
            ]),
            ctx,
        )
        .await?,
    );
    assert_true(!m_err, "atomic multi-hunk edit must succeed");
    assert_eq_str(
        &std::fs::read_to_string(ws.join("bom_crlf.txt"))?,
        "\u{FEFF}HEAD\r\nlineB\r\nsecond\r\nTAIL\r\n",
        "multi-hunk edit must apply both changes atomically",
    );
    assert_eq_opt_u64(
        m_details
            .as_ref()
            .and_then(|d| d.get("editsApplied"))
            .and_then(JsonValue::as_u64),
        Some(2),
        "details.editsApplied must be 2",
    );
    let overlap_arg = JsonValue::Array(vec![
        JsonValue::Object(obj(&[
            ("old_text", JsonValue::String("HEAD\r\nlineB".to_owned())),
            ("new_text", JsonValue::String("ONE".to_owned())),
        ])),
        JsonValue::Object(obj(&[
            ("old_text", JsonValue::String("lineB\r\nsecond".to_owned())),
            ("new_text", JsonValue::String("TWO".to_owned())),
        ])),
    ]);
    let (ov_text, _ov_d, ov_err) = unpack_result(
        exec_tool(
            ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("bom_crlf.txt".to_owned())),
                ("edits", overlap_arg),
            ]),
            ctx,
        )
        .await?,
    );
    assert_true(
        ov_err && ov_text.contains("overlap"),
        "overlapping multi-hunk edits must be rejected atomically",
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn write_preserves_exec_mode_and_edit_supports_bom_crlf_multihunk_diff()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let ws = temp_workspace("edit-overhaul")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    let script = ws.join("run.sh");
    std::fs::write(&script, "#!/bin/sh\necho old\n")?;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
    let (_t, _d, w_err) = unpack_result(
        exec_tool(
            &ext,
            "write",
            obj(&[
                ("path", JsonValue::String("run.sh".to_owned())),
                (
                    "content",
                    JsonValue::String("#!/bin/sh\necho new\n".to_owned()),
                ),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_true(!w_err, "write to existing script must succeed");
    let mode = std::fs::metadata(&script)?.permissions().mode() & 0o777;
    assert_eq_u32(
        mode,
        0o755,
        "atomic write must preserve executable 0755 mode",
    );

    std::fs::write(
        ws.join("bom_crlf.txt"),
        "\u{FEFF}first\r\nsecond\r\nthird\r\n",
    )?;
    let (edit_text, edit_details, edit_err) = unpack_result(
        exec_tool(
            &ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("bom_crlf.txt".to_owned())),
                ("old_text", JsonValue::String("first".to_owned())),
                ("new_text", JsonValue::String("lineA\nlineB".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        !edit_err,
        "single-line -> multi-line LF edit on BOM+CRLF must succeed",
    );
    assert_eq_str(
        &std::fs::read_to_string(ws.join("bom_crlf.txt"))?,
        "\u{FEFF}lineA\r\nlineB\r\nsecond\r\nthird\r\n",
        "BOM and CRLF must both be preserved unconditionally",
    );
    assert_true(
        edit_text.contains("--- a/bom_crlf.txt") && edit_text.contains("+lineA"),
        "edit output must include unified diff",
    );
    assert_eq_opt_u64(
        edit_details
            .as_ref()
            .and_then(|d| d.get("firstChangedLine"))
            .and_then(JsonValue::as_u64),
        Some(1),
        "details.firstChangedLine must be 1",
    );

    verify_multihunk_and_overlap(&ext, &ws, &ctx).await?;
    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn grep_find_ls_and_read_only_subset_and_agents_budget()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("search-tools")?;
    std::fs::create_dir_all(ws.join("src"))?;
    std::fs::create_dir_all(ws.join("node_modules/pkg"))?;
    std::fs::write(
        ws.join("src/main.rs"),
        "fn main() { println!(\"needle\"); }\n",
    )?;
    std::fs::write(ws.join("node_modules/pkg/skip.js"), "needle\n")?;
    std::fs::write(ws.join(".env"), "needle=secret\n")?;
    std::fs::write(ws.join("README.md"), "hello\n")?;

    let ro_ext = CodingStdExtension::new(CodingStdConfig::new(&ws).with_read_only(true))?;
    let ro_names: Vec<String> = ro_ext
        .tools()
        .into_iter()
        .map(|t| t.descriptor().name)
        .collect();
    assert_read_only_tools(&ro_names);

    let ctx = StubToolCtx::default();
    let (grep_text, _gd, grep_err) = unpack_result(
        exec_tool(
            &ro_ext,
            "grep",
            obj(&[("pattern", JsonValue::String("needle".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        !grep_err
            && grep_text.contains("src/main.rs:1:")
            && !grep_text.contains("node_modules")
            && !grep_text.contains(".env"),
        "grep must find src/main.rs while skipping node_modules and .env",
    );

    let (find_text, _fd, find_err) = unpack_result(
        exec_tool(
            &ro_ext,
            "find",
            obj(&[("pattern", JsonValue::String("*.rs".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_true(
        !find_err && find_text.contains("src/main.rs") && !find_text.contains("README.md"),
        "find must match *.rs only",
    );

    let (ls_text, _ld, ls_err) = unpack_result(exec_tool(&ro_ext, "ls", obj(&[]), &ctx).await?);
    assert_true(
        !ls_err
            && ls_text.contains("src/")
            && ls_text.contains("README.md")
            && !ls_text.contains(".env"),
        "ls must list src/ and README.md and hide sensitive .env",
    );

    let agents_path = ws.join("AGENTS.md");
    std::fs::write(&agents_path, "R".repeat(512))?;
    let canonical_agents = std::fs::canonicalize(&agents_path)?;
    let header_len = format!("## Context: {}\n\n", canonical_agents.display()).len();
    let budget = header_len.saturating_add(48);
    let budgeted_ext =
        CodingStdExtension::new(CodingStdConfig::new(&ws).with_context_limits(budget, 8))?;
    let rendered = match budgeted_ext.sections().first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    }
    .unwrap_or_default();
    assert_true(
        !rendered.is_empty() && rendered.len() <= budget,
        "AgentsMdSectionHandler must count header bytes inside max_bytes budget",
    );
    let tiny_ext = CodingStdExtension::new(
        CodingStdConfig::new(&ws).with_context_limits(header_len.saturating_sub(1), 8),
    )?;
    let tiny_rendered = match tiny_ext.sections().first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    };
    assert_true(
        tiny_rendered.is_none(),
        "AgentsMdSectionHandler must skip section when budget cannot fit header",
    );

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}
