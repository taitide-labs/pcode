use pcode_delta::JsonValue;

use crate::helpers::{StubToolCtx, exec_tool, make_ext, obj, temp_workspace, unpack_result};

fn assert_tool_denied(tool: &str, path: &str, is_err: bool) {
    assert!(is_err, "{tool} must reject path `{path}`");
}

fn assert_outside_intact(outside_secret: &str, outside_created: (bool, bool)) {
    assert_eq!(
        outside_secret, "TOP_SECRET_OUTSIDE",
        "outside file must remain untouched"
    );
    assert!(
        !outside_created.0,
        "dangling symlink target outside workspace must never be created"
    );
    assert!(
        !outside_created.1,
        "nonexistent_dir/../symlink_outside/pwn.txt must never create outside file"
    );
}

fn assert_symlink_cwd_ok(errs: (bool, bool, bool), read_text: &str) {
    assert!(!errs.0, "relative write inside symlinked cwd must succeed");
    assert!(!errs.1, "absolute edit via symlinked cwd must succeed");
    assert!(!errs.2, "absolute read via symlinked cwd must succeed");
    assert!(
        read_text.contains("hi symlink cwd"),
        "read must observe edited content: {read_text}"
    );
}

fn assert_env_intact(content: &str) {
    assert_eq!(content, "SECRET=1", ".env must remain unmodified");
}

#[cfg(unix)]
#[tokio::test]
async fn path_fence_blocks_escapes_and_symlinks_on_all_file_tools()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;

    let base = temp_workspace("fence")?;
    let ws = base.join("ws");
    let outside = base.join("outside");
    std::fs::create_dir_all(ws.join("sub"))?;
    std::fs::create_dir_all(&outside)?;

    let outside_secret = outside.join("outside.txt");
    std::fs::write(&outside_secret, "TOP_SECRET_OUTSIDE")?;

    let sym_file = ws.join("sym_outside.txt");
    symlink(&outside_secret, &sym_file)?;

    let dangling_target = outside.join("pwn_dangling.txt");
    let sym_dangling = ws.join("sym_dangling.txt");
    symlink(&dangling_target, &sym_dangling)?;

    let sym_dir = ws.join("symlink_outside");
    symlink(&outside, &sym_dir)?;

    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    let attacks = [
        "../outside/outside.txt",
        "/etc/hosts",
        "sub/../../outside/outside.txt",
        "sym_outside.txt",
        "sym_dangling.txt",
        "nonexistent_dir/../symlink_outside/pwn.txt",
    ];

    for attack in attacks {
        let (_, _, read_err) = unpack_result(
            exec_tool(
                &ext,
                "read",
                obj(&[("path", JsonValue::String(attack.to_owned()))]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("read", attack, read_err);

        let (_, _, write_err) = unpack_result(
            exec_tool(
                &ext,
                "write",
                obj(&[
                    ("path", JsonValue::String(attack.to_owned())),
                    ("content", JsonValue::String("PWNED".to_owned())),
                ]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("write", attack, write_err);

        let (_, _, edit_err) = unpack_result(
            exec_tool(
                &ext,
                "edit",
                obj(&[
                    ("path", JsonValue::String(attack.to_owned())),
                    ("old_text", JsonValue::String("TOP_SECRET".to_owned())),
                    ("new_text", JsonValue::String("HACKED".to_owned())),
                ]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("edit", attack, edit_err);
    }

    assert_outside_intact(
        &std::fs::read_to_string(&outside_secret)?,
        (dangling_target.exists(), outside.join("pwn.txt").exists()),
    );

    let _ignored = std::fs::remove_dir_all(&base);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_cwd_root_allows_legitimate_files() -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;

    let base = temp_workspace("symlink-cwd")?;
    let real_ws = base.join("real");
    let link_ws = base.join("link");
    std::fs::create_dir_all(&real_ws)?;
    symlink(&real_ws, &link_ws)?;

    let ext = make_ext(&link_ws)?;
    let ctx = StubToolCtx::default();

    let (_, _, write_err) = unpack_result(
        exec_tool(
            &ext,
            "write",
            obj(&[
                ("path", JsonValue::String("ok.txt".to_owned())),
                ("content", JsonValue::String("hello symlink cwd".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );

    let abs_via_link = link_ws.join("ok.txt").to_string_lossy().into_owned();
    let (_, _, edit_err) = unpack_result(
        exec_tool(
            &ext,
            "edit",
            obj(&[
                ("path", JsonValue::String(abs_via_link.clone())),
                ("old_text", JsonValue::String("hello".to_owned())),
                ("new_text", JsonValue::String("hi".to_owned())),
            ]),
            &ctx,
        )
        .await?,
    );

    let (read_text, _, read_err) = unpack_result(
        exec_tool(
            &ext,
            "read",
            obj(&[("path", JsonValue::String(abs_via_link))]),
            &ctx,
        )
        .await?,
    );
    assert_symlink_cwd_ok((write_err, edit_err, read_err), &read_text);

    let _ignored = std::fs::remove_dir_all(&base);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sensitive_path_denylist_blocks_variants_and_symlink_bypass()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;

    let ws = temp_workspace("sensitive")?;
    std::fs::write(ws.join(".env"), "SECRET=1")?;
    std::fs::create_dir_all(ws.join("sub"))?;
    std::fs::write(ws.join("sub/.env.production"), "SECRET=3")?;
    std::fs::create_dir_all(ws.join(".git/hooks"))?;
    std::fs::write(ws.join(".git/hooks/pre-commit"), "#!/bin/sh\necho pwn\n")?;
    std::fs::create_dir_all(ws.join(".git/modules/sub"))?;
    std::fs::write(ws.join(".git/modules/sub/config"), "[core]\n")?;
    std::fs::create_dir_all(ws.join("tls"))?;
    std::fs::write(ws.join("tls/server.key"), "KEY")?;
    std::fs::write(ws.join("tls/ca.pem"), "PEM")?;
    std::fs::write(ws.join("id_rsa"), "RSA")?;
    std::fs::write(ws.join("id_ed25519"), "ED25519")?;
    std::fs::create_dir_all(ws.join("nested/.env"))?;
    std::fs::write(ws.join("nested/.env/foo.txt"), "NESTED_ENV_SECRET")?;
    symlink(ws.join(".env"), ws.join("innocent.txt"))?;

    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    let denied_paths = [
        ".env",
        ".env.local",
        ".ENV",
        "sub/.env.production",
        "nested/.env/foo.txt",
        ".env.local/bar.txt",
        ".git/hooks/pre-commit",
        ".git/modules/sub/config",
        "tls/server.key",
        "tls/ca.pem",
        "id_rsa",
        "id_ed25519",
        "innocent.txt",
    ];

    for path in denied_paths {
        let (_, _, read_err) = unpack_result(
            exec_tool(
                &ext,
                "read",
                obj(&[("path", JsonValue::String(path.to_owned()))]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("read", path, read_err);

        let (_, _, write_err) = unpack_result(
            exec_tool(
                &ext,
                "write",
                obj(&[
                    ("path", JsonValue::String(path.to_owned())),
                    ("content", JsonValue::String("OVERWRITE".to_owned())),
                ]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("write", path, write_err);

        let (_, _, edit_err) = unpack_result(
            exec_tool(
                &ext,
                "edit",
                obj(&[
                    ("path", JsonValue::String(path.to_owned())),
                    ("old_text", JsonValue::String("SECRET".to_owned())),
                    ("new_text", JsonValue::String("LEAKED".to_owned())),
                ]),
                &ctx,
            )
            .await?,
        );
        assert_tool_denied("edit", path, edit_err);
    }

    assert_env_intact(&std::fs::read_to_string(ws.join(".env"))?);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}
