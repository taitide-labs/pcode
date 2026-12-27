use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::process::{Child, Command};

#[cfg(unix)]
pub(crate) fn build_shell_command(command: &str) -> Command {
    let shell = detect_unix_shell();
    let mut cmd = Command::new(shell);
    cmd.arg("-c").arg(command);
    cmd.process_group(0);
    cmd
}

#[cfg(windows)]
pub(crate) fn build_shell_command(command: &str) -> Command {
    let mut cmd = Command::new("cmd");
    cmd.arg("/C").arg(command);
    cmd
}

#[cfg(unix)]
fn detect_unix_shell() -> PathBuf {
    for candidate in ["/bin/bash", "/usr/bin/bash"] {
        let path = Path::new(candidate);
        if is_executable_file(path) {
            return path.to_path_buf();
        }
    }
    if let Some(found) = find_executable_on_path("bash") {
        return found;
    }
    PathBuf::from("/bin/sh")
}

#[cfg(unix)]
fn find_executable_on_path(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

#[cfg(unix)]
fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;

    std::fs::metadata(path)
        .is_ok_and(|meta| meta.is_file() && (meta.permissions().mode() & 0o111 != 0))
}

pub(crate) async fn terminate_child(child: &mut Child) {
    let pid = child.id();
    if let Some(process_id) = pid {
        kill_process_group(process_id).await;
    }
    let _ignored = child.kill().await;
    let _ignored = child.wait().await;
}

#[cfg(unix)]
async fn kill_process_group(pgid: u32) {
    let group_arg = format!("-{pgid}");
    let killer = if Path::new("/bin/kill").is_file() {
        "/bin/kill"
    } else {
        "kill"
    };
    let mut cmd = Command::new(killer);
    cmd.args(["-KILL", "--", &group_arg])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Ok(mut kill_child) = cmd.spawn() {
        let _ignored = kill_child.wait().await;
    }
}

#[cfg(windows)]
async fn kill_process_group(pid: u32) {
    let pid_arg = pid.to_string();
    let mut cmd = Command::new("taskkill");
    cmd.args(["/F", "/T", "/PID", &pid_arg])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Ok(mut kill_child) = cmd.spawn() {
        let _ignored = kill_child.wait().await;
    }
}
