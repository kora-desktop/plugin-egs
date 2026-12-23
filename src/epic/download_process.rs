//! The one running legendary download, and how it ends.
//!
//! Legendary downloads in processes of their own, below the one we start. Only they can write
//! down what is finished, so a stop has to reach all of them: they share a process group.

use std::{
    io,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use tokio::{
    io::AsyncWriteExt,
    process::{Child, ChildStderr, ChildStdout, Command},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use super::leftover_downloads;

/// How often to look whether the last process of a group has gone.
const LOOK_AGAIN: Duration = Duration::from_millis(50);

/// Waits for this plugin to go away without having ended the download, then ends it. Stdin says how
/// far a stop has got, and ends with the plugin. Legendary gets one SIGINT only: a second one
/// would interrupt it while it cleans up.
const GUARD: &str = r#"
while read -r said; do
    [ "$said" != ended ] || exit 0
    stopping=1
done
[ -n "$stopping" ] || kill -INT "-$1" 2>/dev/null || exit 0
for _ in 1 2 3 4 5 6 7 8 9 10; do
    sleep 1
    kill -0 "-$1" 2>/dev/null || exit 0
done
kill -TERM "-$1" 2>/dev/null
sleep 1
kill -KILL "-$1" 2>/dev/null
"#;

#[derive(Debug, Clone, Copy)]
pub struct StopLimits {
    /// For legendary to finish the files it writes and note them for the next start
    pub finish: Duration,
    /// For what is left to go after each harder signal
    pub force: Duration,
}

impl Default for StopLimits {
    fn default() -> Self {
        Self {
            finish: Duration::from_secs(45),
            force: Duration::from_secs(3),
        }
    }
}

/// A started download, for the task that reads its output.
#[derive(Debug, Clone)]
pub struct Download {
    stopped: Arc<AtomicBool>,
}

impl Download {
    /// Whether it was told to stop, so what its output says from here on is no result.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.stopped, &other.stopped)
    }
}

#[derive(Debug, Clone)]
struct Current {
    app_id: String,
    download: Download,
    /// Ends the wait for legendary to finish by itself
    cut_short: CancellationToken,
}

#[derive(Debug)]
struct Running {
    current: Current,
    child: Child,
    group: i32,
    guard: Option<Child>,
}

/// Holds the one download that runs. The lock is held while it stops, so whoever starts the next
/// one waits until nothing writes to the game's files any more.
#[derive(Debug)]
pub struct DownloadProcess {
    limits: StopLimits,
    running: tokio::sync::Mutex<Option<Running>>,
    current: parking_lot::Mutex<Option<Current>>,
}

impl DownloadProcess {
    pub fn new(limits: StopLimits) -> Self {
        Self {
            limits,
            running: tokio::sync::Mutex::new(None),
            current: parking_lot::Mutex::new(None),
        }
    }

    /// Starts `command` once the download before it has ended.
    pub async fn start(
        &self,
        app_id: &str,
        command: &mut Command,
    ) -> io::Result<(ChildStdout, ChildStderr, Download)> {
        let mut running = self.running.lock().await;
        if let Some(previous) = running.take() {
            log::info!("Ending the download before this one");
            previous.stop(self.limits).await;
            *self.current.lock() = None;
        }
        leftover_downloads::end(self.limits.force).await;

        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()?;
        let group = child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .ok_or_else(|| io::Error::other("legendary ended as it started"))?;
        let guard = start_guard(group)
            .inspect_err(|err| log::error!("Nothing ends the download if we crash, err:{err}"))
            .ok();
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(io::Error::other("legendary has no output"));
        };

        let current = Current {
            app_id: app_id.to_owned(),
            download: Download {
                stopped: Arc::default(),
            },
            cut_short: CancellationToken::new(),
        };
        let download = current.download.clone();
        *self.current.lock() = Some(current.clone());
        *running = Some(Running {
            current,
            child,
            group,
            guard,
        });
        Ok((stdout, stderr, download))
    }

    /// Stops the running download, giving it the time to keep what it has. `false` when none ran.
    pub async fn stop(&self) -> bool {
        let mut running = self.running.lock().await;
        let Some(download) = running.take() else {
            return false;
        };
        download.stop(self.limits).await;
        *self.current.lock() = None;
        true
    }

    /// Ends the download of `app_id`, if one runs or is stopping, waiting no longer than `patience`
    /// for it to finish its files.
    pub async fn end(&self, app_id: &str, patience: Duration) {
        let current = self.current.lock().clone();
        let Some(current) = current.filter(|current| current.app_id == app_id) else {
            return;
        };
        let mut stop = std::pin::pin!(self.stop_app(app_id));
        if timeout(patience, &mut stop).await.is_err() {
            current.cut_short.cancel();
            stop.await;
        }
    }

    /// Lets go of `download`, whose output has told its result. Legendary ends by itself then, or
    /// is stopped when it does not.
    pub async fn finish(&self, download: &Download) {
        let mut running = self.running.lock().await;
        let is_this = |running: &mut Running| running.current.download.is(download);
        let Some(mut ending) = running.take_if(is_this) else {
            return;
        };
        if ending.ended_within(self.limits.force).await {
            ending.release_guard().await;
        } else {
            ending.stop(self.limits).await;
        }
        *self.current.lock() = None;
    }

    async fn stop_app(&self, app_id: &str) {
        let mut running = self.running.lock().await;
        if let Some(download) = running.take_if(|running| running.current.app_id == app_id) {
            download.stop(self.limits).await;
            *self.current.lock() = None;
        }
    }
}

impl Running {
    async fn stop(mut self, limits: StopLimits) {
        self.current.download.stopped.store(true, Ordering::SeqCst);
        let cut_short = self.current.cut_short.clone();

        self.tell_guard("stopping").await;
        signal_group(self.group, libc::SIGINT);
        let finished = tokio::select! {
            finished = self.ended_within(limits.finish) => finished,
            _ = cut_short.cancelled() => false,
        };
        if !finished {
            // Python's helper that frees legendary's shared memory outlives a SIGTERM, so it
            // still gets to do that before the SIGKILL.
            log::error!("legendary did not stop by itself, ending it");
            signal_group(self.group, libc::SIGTERM);
            if !self.ended_within(limits.force).await {
                signal_group(self.group, libc::SIGKILL);
                if !self.ended_within(limits.force).await {
                    log::error!("legendary still runs after a SIGKILL");
                }
            }
        }
        self.release_guard().await;
    }

    async fn ended_within(&mut self, limit: Duration) -> bool {
        timeout(limit, async {
            let _ = self.child.wait().await;
            while signal_group(self.group, 0) {
                sleep(LOOK_AGAIN).await;
            }
        })
        .await
        .is_ok()
    }

    async fn tell_guard(&mut self, how_far: &str) {
        if let Some(stdin) = self.guard.as_mut().and_then(|guard| guard.stdin.as_mut()) {
            let _ = stdin.write_all(format!("{how_far}\n").as_bytes()).await;
        }
    }

    async fn release_guard(&mut self) {
        self.tell_guard("ended").await;
        if let Some(mut guard) = self.guard.take() {
            let _ = timeout(Duration::from_secs(1), guard.wait()).await;
        }
    }
}

fn start_guard(group: i32) -> io::Result<Child> {
    Command::new("sh")
        .args(["-c", GUARD, "download-guard", &group.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
}

/// Sends `signal` to every process of `group`; 0 only looks. Whether any was there.
fn signal_group(group: i32, signal: i32) -> bool {
    // SAFETY: killpg only takes numbers, and `group` is one we made, never 0 or 1.
    unsafe { libc::killpg(group, signal) == 0 }
}

#[cfg(test)]
#[path = "download_process_tests.rs"]
mod tests;
