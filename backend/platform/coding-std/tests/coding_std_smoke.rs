use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pcode_coding_std::{
    CodingStdConfig, CodingStdExtension, FileMutationQueue, ProjectTrustGate, TrustDecision,
    coding_std_bundle,
};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_workspace(label: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("pcode-coding-std-{label}-{pid}-{seq}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

#[derive(Clone, Copy)]
struct EnvChecks {
    allowed_ok: bool,
    escape_rejected: bool,
    env_rejected: bool,
}

fn assert_bundle_and_env(
    tool_names: &[String],
    section_keys: &[String],
    checks: EnvChecks,
    decisions: (TrustDecision, TrustDecision, TrustDecision),
) {
    assert_eq!(
        tool_names,
        &["read", "write", "edit", "bash", "grep", "find", "ls"],
        "coding-std bundle must expose read, write, edit, bash, grep, find, ls"
    );
    assert_eq!(
        section_keys,
        &["agents-md"],
        "coding-std bundle must expose agents-md section when enabled"
    );
    assert!(
        checks.allowed_ok,
        "resolved non-existent leaf must remain inside workspace root"
    );
    assert!(
        checks.escape_rejected,
        "parent traversal escaping workspace must be rejected"
    );
    assert!(checks.env_rejected, "sensitive .env file must be rejected");
    assert_eq!(
        decisions.0,
        TrustDecision::Untrusted,
        "missing trust ledger must fail closed"
    );
    assert_eq!(
        decisions.1,
        TrustDecision::Trusted,
        "recorded workspace path must evaluate as trusted"
    );
    assert_eq!(
        decisions.2,
        TrustDecision::Trusted,
        "explicit trust override must allow execution"
    );
}

#[tokio::test]
async fn bundle_registers_tools_sections_and_enforces_env_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let root = temp_workspace("smoke")?;
    let bundle = coding_std_bundle(CodingStdConfig::new(&root))?;
    let tool_names: Vec<String> = bundle
        .tools()
        .into_iter()
        .map(|tool| tool.descriptor().name)
        .collect();
    let section_keys: Vec<String> = bundle
        .sections()
        .into_iter()
        .map(|sec| sec.key().to_owned())
        .collect();

    let ext = CodingStdExtension::new(CodingStdConfig::new(&root))?;
    let allowed = ext.env().resolve_path("src/new_file.rs")?;
    let checks = EnvChecks {
        allowed_ok: allowed.starts_with(ext.env().root()),
        escape_rejected: ext.env().resolve_path("../escape.txt").is_err(),
        env_rejected: ext.env().resolve_path(".env").is_err(),
    };

    let queue = Arc::new(FileMutationQueue::new());
    let g1 = queue.lock(&allowed).await;
    drop(g1);

    let ledger_path = root.join("trust.json");
    let gate = ProjectTrustGate::new(Some(ledger_path), false);
    let initial = gate.evaluate(&root);
    gate.record_trust(&root)?;
    let recorded = gate.evaluate(&root);
    let explicit = ProjectTrustGate::new(None, true).evaluate(&root);

    assert_bundle_and_env(
        &tool_names,
        &section_keys,
        checks,
        (initial, recorded, explicit),
    );

    let _ignored = std::fs::remove_dir_all(&root);
    Ok(())
}
