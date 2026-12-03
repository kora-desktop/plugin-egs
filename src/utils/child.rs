use super::strings::regex_capture;
use crate::{plugin::errors::PluginError, types::results::ResultWithError};

use futures::Future;
use lazy_static::lazy_static;
// use nix::unistd::dup;
use crate::{
    // models::errors::{ApiError, ResultWithError, StringResult},
    // tools::common::get_tools_dir,
    utils::strings::StringUtils,
};
use parking_lot::Mutex;
use regex::Regex;
use serde::de::DeserializeOwned;
use std::{
    // fs::Permissions,,
    ffi::OsStr,
    pin::Pin,
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    // fs,
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::{ChildStderr, ChildStdout, Command},
    sync::mpsc,
};

lazy_static! {
    /// Json match regex
    static ref JSON_REGEX: Regex = Regex::new(r"(?s)\{.*\}").unwrap();

    /// Json array match regex
    static ref JSON_ARRAY_REGEX: Regex = Regex::new(r"(?s)\[.*\]").unwrap();
}

#[derive(Debug, Clone, Copy)]
pub enum Sig {
    Int = 2,
    Kill = 9,
}

/// Signals a child process by name using the OS `pkill` command
async fn terminate_inner(pid: &str, sig: Sig) {
    let sig = sig as usize;
    let sig = format!("-{sig}");

    match command("kill", [&sig, pid]).await {
        Err(err) => {
            log::error!(
                "Error signaling {} process with signal {}, error:{}",
                pid,
                sig,
                err.to_string()
            );
        }
        Ok(_) => {
            log::debug!("Signalled process pid:{} with signal:{}", pid, sig);
        }
    }
}

/// Terminates a child process forcefully
pub fn sig_kill(pid: String) -> Pin<Box<dyn Future<Output = ()> + Send + Sync>> {
    Box::pin(async move {
        terminate_inner(&pid, Sig::Kill).await;
    })
}

pub fn sig_int(pid: String) -> Pin<Box<dyn Future<Output = ()> + Send + Sync>> {
    Box::pin(async move {
        terminate_inner(&pid, Sig::Int).await;
    })
}

/// Deserializes a json string into a struct
pub fn deserialize_json<R>(string: String) -> ResultWithError<R>
where
    R: DeserializeOwned,
{
    let regex = match string.trim_start().starts_with('[') {
        true => JSON_ARRAY_REGEX.to_owned(),
        false => JSON_REGEX.to_owned(),
    };
    let capture = regex_capture(regex, string);
    if capture.is_empty() {
        return Err("Error executing command".into());
    }

    let response: R = serde_json::from_str(capture.as_str())?;

    Ok(response)
}

/// Generic function to run a new command with some arguments
/// Returns stdout and stderr
pub async fn command<I, S, Z>(cmd: Z, args: I) -> ResultWithError<(String, String, i32)>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
    Z: AsRef<OsStr>,
{
    let output = Command::new(cmd)
        .args(args)
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .stdin(Stdio::piped())
        .env("LANG", "C")
        .output()
        .await?;
    let stdout = std::str::from_utf8(&output.stdout)?;
    let stderr = std::str::from_utf8(&output.stderr)?;

    Ok((
        stdout.to_owned(),
        stderr.to_owned(),
        output.status.code().unwrap_or(1),
    ))
}

/// Whether a child's stdout and stderr lines may be written to the log
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Output {
    Logged,
    /// The output holds tokens or session data: log only the exit status and byte counts
    Secret,
}

/// Generic function to run a new command with some arguments and returns a parsed JSON response
/// Accepts a callback parameter that is called on every line received from the process, and if an error is returned, the process will terminate
pub async fn command_with_callback_json<I, S, R>(
    cmd: String,
    args: I,
    callback: fn(&str) -> Result<(), PluginError>,
    log_output: Output,
) -> ResultWithError<R>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
    R: DeserializeOwned,
{
    let (output, _) = command_with_callback(cmd, args, callback, log_output).await?;
    deserialize_json::<R>(output)
}

/// Generic function to run a new command with some arguments and returns the output string
/// Accepts a callback parameter that is called on every line received from the process, and if an error is returned, the process will terminate
pub async fn command_with_callback<I, S>(
    cmd: String,
    args: I,
    callback: fn(&str) -> Result<(), PluginError>,
    log_output: Output,
) -> ResultWithError<(String, String)>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut child = Command::new(&cmd)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::piped())
        .spawn()?;

    let cmd_clone = cmd.clone();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    let stderr = BufReader::new(child.stderr.take().unwrap());
    let mut output = String::new();
    let err_output = Arc::new(Mutex::new("".to_owned()));
    let err_output_clone = err_output.clone();
    let pid = child.id();
    let pid_clone = pid;
    let (tx, mut rc) = mpsc::channel::<Option<PluginError>>(128);

    tokio::spawn(async move {
        let mut stderr_lines = stderr.lines();
        while let Ok(Some(line)) = stderr_lines.next_line().await {
            let line = line.as_str();

            if log_output == Output::Logged {
                log::debug!("{} stderr: {}", cmd_clone, line);
            }
            *err_output_clone.lock() += line;

            if let Err(err) = callback(line) {
                if let Some(pid) = pid_clone {
                    sig_kill(pid.to_string()).await;
                }
                tx.send(Some(err)).await.unwrap_or_default();
                return;
            }
        }

        tx.send(None).await.unwrap_or_default();
    });

    let mut stdout_lines = stdout.lines();
    while let Ok(Some(line)) = stdout_lines.next_line().await {
        if log_output == Output::Logged {
            log::debug!("{} stdout: {}", cmd, line.substring(0, 10000));
        }

        output += "\n";
        output += line.as_str();

        if let Err(err) = callback(line.as_str()) {
            if let Some(pid) = pid {
                sig_kill(pid.to_string()).await;
            }
            child.wait().await?;
            return Err(err.into());
        }
    }

    let status = child.wait().await?;

    if let Ok(Some(Some(err))) = tokio::time::timeout(Duration::from_secs(5), rc.recv()).await {
        return Err(err.into());
    }

    let err_output = err_output.lock();
    if log_output == Output::Secret {
        log::debug!(
            "{} exited with {}, stdout: {} bytes, stderr: {} bytes (not logged)",
            cmd,
            status,
            output.trim().len(),
            err_output.trim().len()
        );
    }

    Ok((output.trim().to_owned(), err_output.trim().to_owned()))
}

/// Run sync OS command to sync cached file system changes
pub async fn command_sync() {
    match command("sync", Vec::<String>::new()).await {
        Ok((_, _, status)) => log::debug!("Sync command ran with status:{status}"),
        Err(err) => log::error!("Sync command failed with err:{err:?}"),
    };
}

// Enum to distinguish between stdout and stderr lines
#[derive(Debug)]
pub enum OutputLine {
    Stdout(String),
    Stderr(String),
}

/// Spawns tasks to read stdout and stderr byte-by-byte and sends lines to a single receiver.
/// Returns the receiver for processing the combined output.
pub fn stream_process_output(
    stdout: ChildStdout,
    stderr: ChildStderr,
) -> mpsc::Receiver<OutputLine> {
    let (tx, rx) = mpsc::channel(100); // Buffer size of 100 lines

    // Task for stdout
    tokio::spawn({
        let tx = tx.clone();
        async move {
            let mut stdout = BufReader::new(stdout);
            let mut buffer = [0; 1];
            let mut line = Vec::new();
            let mut last_line = "".to_owned();

            loop {
                match stdout.read(&mut buffer).await {
                    Ok(0) => {
                        // EOF
                        if !line.is_empty() {
                            let new_line = String::from_utf8_lossy(&line).into_owned();
                            let _ = tx.send(OutputLine::Stdout(new_line.clone())).await;
                        }
                        log::trace!("stdout closed");
                        break;
                    }
                    Ok(_) => {
                        if buffer[0] == b'\r' || buffer[0] == b'\n' {
                            let output = String::from_utf8_lossy(&line).into_owned();
                            if !output.is_empty() && last_line != output {
                                last_line = output.clone();
                                let _ = tx.send(OutputLine::Stdout(output)).await;
                            }
                            line.clear();
                        } else {
                            line.push(buffer[0]);
                        }
                    }
                    Err(e) => {
                        log::error!("Error reading stdout: {}", e);
                        break;
                    }
                }
            }
        }
    });

    // Task for stderr
    tokio::spawn({
        let tx = tx.clone();
        async move {
            let mut stderr = BufReader::new(stderr);
            let mut buffer = [0; 1];
            let mut line = Vec::new();
            let mut last_line = "".to_owned();

            loop {
                match stderr.read(&mut buffer).await {
                    Ok(0) => {
                        // EOF
                        if !line.is_empty() {
                            let _ = tx
                                .send(OutputLine::Stderr(
                                    String::from_utf8_lossy(&line).into_owned(),
                                ))
                                .await;
                        }
                        log::trace!("stderr closed");
                        break;
                    }
                    Ok(_) => {
                        if buffer[0] == b'\r' || buffer[0] == b'\n' {
                            let output = String::from_utf8_lossy(&line).into_owned();
                            if !output.is_empty() && last_line != output {
                                last_line = output.clone();
                                let _ = tx.send(OutputLine::Stderr(output)).await;
                            }
                            line.clear();
                        } else {
                            line.push(buffer[0]);
                        }
                    }
                    Err(e) => {
                        log::error!("Error reading stderr: {}", e);
                        break;
                    }
                }
            }
        }
    });

    rx
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::test_support::{capture_logs, fake_program, logged};

    fn accept(_: &str) -> Result<(), PluginError> {
        Ok(())
    }

    async fn run(token: &str, log_output: Output) -> (String, String) {
        let program = fake_program(
            "legendary",
            &format!("echo '{token}'\necho 'stderr-{token}' >&2"),
        );
        let result = command_with_callback(
            program.to_string_lossy().into_owned(),
            ["get-token", "--bearer"],
            accept,
            log_output,
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(program.parent().unwrap()).unwrap();
        result
    }

    #[tokio::test]
    async fn secret_output_reaches_the_caller_but_not_the_log() {
        capture_logs();
        let token = "fake-secret-token-for-tests-1";
        let (stdout, stderr) = run(token, Output::Secret).await;

        assert_eq!(stdout, token);
        assert_eq!(stderr, format!("stderr-{token}"));
        let logs = logged();
        assert!(!logs.contains(token), "token logged:\n{logs}");
        assert!(logs.contains(&format!(
            "exited with exit status: 0, stdout: {} bytes, stderr: {} bytes (not logged)",
            token.len(),
            token.len() + "stderr-".len()
        )));
    }

    #[tokio::test]
    async fn logged_output_is_logged() {
        capture_logs();
        let token = "fake-public-output-for-tests-2";
        let (stdout, _) = run(token, Output::Logged).await;

        assert_eq!(stdout, token);
        let logs = logged();
        assert!(logs.contains(&format!("stdout: {token}")));
        assert!(logs.contains(&format!("stderr: stderr-{token}")));
    }
}
