use std::sync::Arc;

use pcode_coding_std::{
    CodingStdConfig, CodingStdExtension, DEFAULT_MAX_CONTEXT_BYTES, ProjectTrustGate, TrustDecision,
};
use pcode_delta::JsonValue;
use pcode_extension::ExtensionBundle;

use crate::helpers::{
    StubToolCtx, exec_tool, make_ext, obj, prompt_input, temp_workspace, unpack_result,
};

fn assert_write_pair_ok(errs: (bool, bool)) {
    assert!(!errs.0, "concurrent shared write must not fail");
    assert!(!errs.1, "concurrent distinct write must not fail");
}

fn assert_concurrent_final_state(
    final_shared: &str,
    distinct_contents: &[String],
    leftover_tmp: usize,
) {
    assert!(
        final_shared.starts_with("writer-")
            && final_shared.ends_with('\n')
            && final_shared.lines().count() == 1,
        "shared file must contain one intact atomic write, got: {final_shared:?}"
    );
    for (idx, content) in distinct_contents.iter().enumerate() {
        assert_eq!(
            content,
            &format!("ok-{idx:02}"),
            "distinct file {idx} must be intact"
        );
    }
    assert_eq!(leftover_tmp, 0, "no temp files must remain after writes");
}

fn assert_flag(cond: bool, msg: &str) {
    assert!(cond, "{msg}");
}

fn assert_eq_str(actual: &str, expected: &str, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_agents_md(section_count: usize, text: &str, disabled_empty: bool) {
    assert_eq!(section_count, 1, "expected agents-md section when enabled");
    assert!(
        text.contains("PARENT_RULE_MARKER"),
        "ancestor AGENTS.md must be included"
    );
    assert_eq!(
        text.matches("PARENT_RULE_MARKER").count(),
        1,
        "identical AGENTS.md and CLAUDE.md must be deduplicated"
    );
    let parent_pos = text.find("PARENT_RULE_MARKER").unwrap_or(usize::MAX);
    let child_pos = text.find('界').unwrap_or(0);
    assert!(
        parent_pos < child_pos,
        "ancestor AGENTS.md must appear before workspace AGENTS.md"
    );
    assert!(
        text.contains("[context truncated]"),
        "oversized AGENTS.md must include truncation marker"
    );
    assert!(
        !text.contains('\u{FFFD}'),
        "UTF-8 truncation must not emit replacement characters"
    );
    assert!(
        disabled_empty,
        "include_context_files = false must omit agents-md section"
    );
}

fn assert_trust_matrix(decisions: &[(&str, TrustDecision, TrustDecision)]) {
    for (label, actual, expected) in decisions {
        assert_eq!(actual, expected, "{label}");
    }
}

#[tokio::test]
async fn concurrent_writes_and_edits_serialize_without_corruption()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("concurrency")?;
    std::fs::write(ws.join("shared.txt"), "counter=0\n")?;
    let ext = Arc::new(make_ext(&ws)?);

    let mut handles = Vec::new();
    for idx in 0_usize..20 {
        let ext_task = Arc::clone(&ext);
        let task = tokio::spawn(async move {
            let ctx = StubToolCtx::default();
            let path = if idx.is_multiple_of(2) {
                "shared.txt"
            } else {
                "./shared.txt"
            };
            let content = format!("writer-{idx:02}-payload-{}\n", "X".repeat(64));
            let (_, _, write_err) = unpack_result(
                exec_tool(
                    &ext_task,
                    "write",
                    obj(&[
                        ("path", JsonValue::String(path.to_owned())),
                        ("content", JsonValue::String(content)),
                    ]),
                    &ctx,
                )
                .await?,
            );
            let distinct = format!("distinct/file-{idx:02}.txt");
            let (_, _, distinct_err) = unpack_result(
                exec_tool(
                    &ext_task,
                    "write",
                    obj(&[
                        ("path", JsonValue::String(distinct)),
                        ("content", JsonValue::String(format!("ok-{idx:02}"))),
                    ]),
                    &ctx,
                )
                .await?,
            );
            Ok::<(bool, bool), pcode_extension::ExtensionError>((write_err, distinct_err))
        });
        handles.push(task);
    }

    for handle in handles {
        let (write_err, distinct_err) = handle.await??;
        assert_write_pair_ok((write_err, distinct_err));
    }

    let final_shared = std::fs::read_to_string(ws.join("shared.txt"))?;
    let mut distinct_contents = Vec::new();
    for idx in 0_usize..10 {
        distinct_contents.push(std::fs::read_to_string(
            ws.join(format!("distinct/file-{idx:02}.txt")),
        )?);
    }
    let leftover_tmp = std::fs::read_dir(&ws)?
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".pcode-tmp-")
        })
        .count();
    assert_concurrent_final_state(&final_shared, &distinct_contents, leftover_tmp);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn edit_crlf_preservation_mixed_endings_and_error_cases()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("edit-edges")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    std::fs::write(ws.join("crlf.txt"), "alpha\r\nbeta\r\ngamma\r\n")?;
    let (_, _, err) = unpack_result(
        exec_tool(
            &ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("crlf.txt".to_owned())),
                ("old_text", JsonValue::String("alpha\nbeta".to_owned())),
                ("new_text", JsonValue::String("one\ntwo 🚀".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_flag(!err, "LF needle must match CRLF file");
    assert_eq_str(
        &std::fs::read_to_string(ws.join("crlf.txt"))?,
        "one\r\ntwo 🚀\r\ngamma\r\n",
        "CRLF line endings must be preserved when replacing with LF replacement",
    );

    std::fs::write(ws.join("mixed.txt"), "a\nb\r\nc\nd\n")?;
    let (_, _, mixed_err) = unpack_result(
        exec_tool(
            &ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("mixed.txt".to_owned())),
                ("old_text", JsonValue::String("c\nd".to_owned())),
                ("new_text", JsonValue::String("C\nD".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_flag(
        !mixed_err,
        "direct LF match inside mixed-ending file must succeed",
    );
    assert_eq_str(
        &std::fs::read_to_string(ws.join("mixed.txt"))?,
        "a\nb\r\nC\nD\n",
        "mixed-ending file must keep untouched CRLF and edited LF",
    );

    std::fs::write(ws.join("crlf_mixed_new.txt"), "a\r\nb\r\nc\r\n")?;
    let (_, _, mixed_new_err) = unpack_result(
        exec_tool(
            &ext,
            "edit",
            obj(&[
                ("path", JsonValue::String("crlf_mixed_new.txt".to_owned())),
                ("old_text", JsonValue::String("a\r\nb".to_owned())),
                ("new_text", JsonValue::String("X\r\nY\nZ".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );
    assert_flag(
        !mixed_new_err,
        "CRLF match with mixed newline replacement must succeed",
    );
    assert_eq_str(
        &std::fs::read_to_string(ws.join("crlf_mixed_new.txt"))?,
        "X\r\nY\r\nZ\r\nc\r\n",
        "lone LF inside mixed CRLF/LF replacement must normalize to CRLF",
    );

    std::fs::write(ws.join("dup.txt"), "foo\nbar\nfoo\n")?;
    for (needle, label) in [
        ("", "empty"),
        ("missing", "zero matches"),
        ("foo", "ambiguous"),
    ] {
        let (_, _, is_err) = unpack_result(
            exec_tool(
                &ext,
                "edit",
                obj(&[
                    ("path", JsonValue::String("dup.txt".to_owned())),
                    ("old_text", JsonValue::String(needle.to_owned())),
                    ("new_text", JsonValue::String("baz".to_owned())),
                ]),
                &ctx,
            )
            .await?,
        );
        assert_flag(is_err, &format!("edit must reject {label} old_text"));
    }

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn agents_md_ordering_dedup_utf8_truncation_and_disable()
-> Result<(), Box<dyn std::error::Error>> {
    let base = temp_workspace("agents-md")?;
    let child = base.join("sub");
    std::fs::create_dir_all(&child)?;
    std::fs::write(base.join("AGENTS.md"), "PARENT_RULE_MARKER")?;
    std::fs::write(base.join("CLAUDE.md"), "PARENT_RULE_MARKER")?;
    let huge_utf8 = "界".repeat(DEFAULT_MAX_CONTEXT_BYTES / 2);
    std::fs::write(child.join("AGENTS.md"), &huge_utf8)?;

    let ext = CodingStdExtension::new(CodingStdConfig::new(&child).with_trust_root(&base))?;
    let ctx = StubToolCtx::default();
    let sections = ext.sections();
    let rendered = match sections.first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    };
    let text = rendered.unwrap_or_default();

    let strict_ext = make_ext(&child)?;
    let strict_rendered = match strict_ext.sections().first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    };
    let strict_text = strict_rendered.unwrap_or_default();
    assert_flag(
        !strict_text.contains("PARENT_RULE_MARKER"),
        "AgentsMdSectionHandler must NOT walk past default workspace trust root",
    );

    let disabled_ext =
        CodingStdExtension::new(CodingStdConfig::new(&child).with_include_context_files(false))?;
    assert_agents_md(sections.len(), &text, disabled_ext.sections().is_empty());

    let _ignored = std::fs::remove_dir_all(&base);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn agents_md_rejects_escaping_and_sensitive_symlinks()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;

    let base = temp_workspace("agents-md-sym")?;
    let outside = base.join("outside");
    let ws = base.join("ws");
    std::fs::create_dir_all(&outside)?;
    std::fs::create_dir_all(ws.join("docs"))?;

    let outside_secret = outside.join("secret.md");
    std::fs::write(&outside_secret, "ESCAPED_SECRET_MARKER")?;
    let env_file = ws.join(".env");
    std::fs::write(&env_file, "ENV_SECRET_MARKER=1")?;
    let safe_rules = ws.join("docs/rules.md");
    std::fs::write(&safe_rules, "SAFE_IN_DIR_MARKER")?;

    symlink(&outside_secret, ws.join("AGENTS.md"))?;
    symlink(&env_file, ws.join("CLAUDE.md"))?;

    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();
    let blocked_rendered = match ext.sections().first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    };
    let blocked_text = blocked_rendered.unwrap_or_default();
    assert_flag(
        !blocked_text.contains("ESCAPED_SECRET_MARKER"),
        "symlinked AGENTS.md escaping containing directory must be rejected",
    );
    assert_flag(
        !blocked_text.contains("ENV_SECRET_MARKER"),
        "symlinked CLAUDE.md targeting sensitive .env must be rejected",
    );

    std::fs::remove_file(ws.join("AGENTS.md"))?;
    symlink(&safe_rules, ws.join("AGENTS.md"))?;
    let safe_rendered = match ext.sections().first() {
        Some(sec) => sec.render(&prompt_input(), &ctx).await,
        None => None,
    };
    let safe_text = safe_rendered.unwrap_or_default();
    assert_flag(
        safe_text.contains("SAFE_IN_DIR_MARKER"),
        "intra-directory non-sensitive AGENTS.md symlink should remain allowed",
    );

    let _ignored = std::fs::remove_dir_all(&base);
    Ok(())
}

#[test]
fn project_trust_gate_fails_closed_on_all_invalid_ledgers() -> Result<(), Box<dyn std::error::Error>>
{
    let ws = temp_workspace("trust")?;
    let other = temp_workspace("trust-other")?;

    let missing = ws.join("missing.json");
    let malformed = ws.join("malformed.json");
    std::fs::write(&malformed, "{not valid json")?;

    let wrong_ver = ws.join("wrong_ver.json");
    let canonical = std::fs::canonicalize(&ws)?;
    std::fs::write(
        &wrong_ver,
        format!(
            "{{\"version\":2,\"trustedPaths\":[{}]}}",
            serde_json::to_string(&canonical.to_string_lossy())?
        ),
    )?;

    let valid_ledger = ws.join("valid.json");
    let gate = ProjectTrustGate::new(Some(valid_ledger), false);
    gate.record_trust(&ws)?;

    assert_trust_matrix(&[
        (
            "missing ledger must fail closed",
            ProjectTrustGate::new(Some(missing), false).evaluate(&ws),
            TrustDecision::Untrusted,
        ),
        (
            "malformed ledger JSON must fail closed",
            ProjectTrustGate::new(Some(malformed), false).evaluate(&ws),
            TrustDecision::Untrusted,
        ),
        (
            "wrong ledger version must fail closed",
            ProjectTrustGate::new(Some(wrong_ver), false).evaluate(&ws),
            TrustDecision::Untrusted,
        ),
        (
            "unlisted directory must remain Untrusted",
            gate.evaluate(&other),
            TrustDecision::Untrusted,
        ),
        (
            "recorded directory must evaluate as Trusted",
            gate.evaluate(&ws),
            TrustDecision::Trusted,
        ),
        (
            "explicit trust override must return Trusted",
            ProjectTrustGate::new(None, true).evaluate(&other),
            TrustDecision::Trusted,
        ),
    ]);

    let _ignored = std::fs::remove_dir_all(&ws);
    let _ignored2 = std::fs::remove_dir_all(&other);
    Ok(())
}
