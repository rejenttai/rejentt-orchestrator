//! Shared child-process sandboxing helpers.
//!
//! Provides an explicit environment allowlist, process-group creation, and
//! process-group termination for supervised child processes. Safe Rust only.

use std::ffi::OsString;
use std::process::{Command, Stdio};

/// Environment variables forwarded to supervised worker child processes.
pub(crate) const WORKER_ENV_ALLOWLIST: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TERM",
];

/// Filters environment pairs down to the explicit worker allowlist.
pub(crate) fn sanitized_env_from<I>(vars: I) -> Vec<(OsString, OsString)>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    vars.into_iter()
        .filter(|(key, _)| {
            key.to_str()
                .is_some_and(|name| WORKER_ENV_ALLOWLIST.contains(&name))
        })
        .collect()
}

/// Clears the child environment and applies only allowlisted variables.
pub(crate) fn apply_sanitized_env(command: &mut Command) {
    command
        .env_clear()
        .envs(sanitized_env_from(std::env::vars_os()));
}

/// Starts the command in its own process group (pgid equals child pid).
pub(crate) fn start_process_group(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

/// Sends SIGKILL to the process group led by `pid`.
///
/// Returns true when the signal command reported success.
pub(crate) fn kill_process_group(pid: u32) -> bool {
    let target = format!("-{pid}");
    Command::new("kill")
        .args(["-KILL", "--", &target])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_env_from_keeps_allowlist_and_drops_secrets() {
        let vars = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (OsString::from("HOME"), OsString::from("/home/worker")),
            (OsString::from("GITHUB_TOKEN"), OsString::from("secret")),
            (OsString::from("GH_PAT"), OsString::from("secret")),
            (
                OsString::from("DATABASE_URL"),
                OsString::from("postgres://pass"),
            ),
            (OsString::from("AWS_ACCESS_KEY_ID"), OsString::from("key")),
            (OsString::from("SSH_AUTH_SOCK"), OsString::from("/tmp/sock")),
        ];

        let filtered = sanitized_env_from(vars);
        assert_eq!(
            filtered,
            vec![
                (OsString::from("PATH"), OsString::from("/usr/bin")),
                (OsString::from("HOME"), OsString::from("/home/worker")),
            ]
        );
    }

    #[test]
    fn sanitized_environment_reaches_subprocess_without_secrets() {
        let vars = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (
                OsString::from("GITHUB_TOKEN"),
                OsString::from("secret-token"),
            ),
            (OsString::from("GH_PAT"), OsString::from("secret-pat")),
        ];
        let output = Command::new("/bin/sh")
            .args([
                "-c",
                "printf '%s|%s|%s' \"$GITHUB_TOKEN\" \"$GH_PAT\" \"$PATH\"",
            ])
            .env_clear()
            .envs(sanitized_env_from(vars))
            .output()
            .expect("shell should start");
        assert!(output.status.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout), "||/usr/bin");
    }

    #[test]
    fn sanitized_env_from_handles_non_unicode_keys() {
        use std::os::unix::ffi::OsStringExt;
        let vars = vec![
            (
                OsString::from_vec(vec![0xff, 0xfe]),
                OsString::from("secret"),
            ),
            (OsString::from("PATH"), OsString::from("/usr/bin")),
        ];
        let filtered = sanitized_env_from(vars);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].0, OsString::from("PATH"));
    }
}
