//! Stops stand-ins with the shape of legendary: a first process that only waits for a second one,
//! which loads, writes and keeps the state.

use super::*;
use crate::utils::test_support::fake_program;
use std::{path::PathBuf, time::Instant};

/// Appends to `log` while it runs, and on SIGINT takes `stopping` seconds to write `state`.
struct StandIn {
    program: PathBuf,
}

impl StandIn {
    fn new(stopping: u32) -> Self {
        Self::with_trap(&format!(
            "trap 'sleep {stopping}; echo kept > \"$dir/state\"; exit 0' INT"
        ))
    }

    fn that_never_stops() -> Self {
        Self::with_trap("trap '' INT TERM")
    }

    fn with_trap(trap: &str) -> Self {
        let program = fake_program("legendary", r#"sh "$(dirname "$0")/manager""#);
        let manager = format!(
            "dir=$(dirname \"$0\")\n{trap}\nwhile :; do echo \"$$\" >> \"$dir/log\"; sleep 0.1; done\n"
        );
        std::fs::write(program.with_file_name("manager"), manager).unwrap();
        Self { program }
    }

    fn command(&self) -> Command {
        Command::new(&self.program)
    }

    fn state(&self) -> Option<String> {
        std::fs::read_to_string(self.program.with_file_name("state")).ok()
    }

    fn written(&self) -> usize {
        std::fs::read(self.program.with_file_name("log")).map_or(0, |log| log.len())
    }

    async fn has_started(&self) {
        wait_until(|| self.written() > 0).await;
    }

    /// Whether nothing writes any more.
    async fn is_quiet(&self) -> bool {
        let before = self.written();
        sleep(Duration::from_millis(500)).await;
        self.written() == before
    }
}

impl Drop for StandIn {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.program.parent().unwrap());
    }
}

async fn wait_until(mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(30), "waited too long");
        sleep(Duration::from_millis(20)).await;
    }
}

fn quick() -> StopLimits {
    StopLimits {
        finish: Duration::from_secs(1),
        force: Duration::from_secs(1),
    }
}

async fn started(process: &DownloadProcess, app_id: &str, stand_in: &StandIn) -> Download {
    let (_, _, download) = process
        .start(app_id, &mut stand_in.command())
        .await
        .unwrap();
    stand_in.has_started().await;
    download
}

#[tokio::test]
async fn a_download_that_needs_20_s_to_stop_keeps_its_state() {
    let stand_in = StandIn::new(20);
    let process = DownloadProcess::new(StopLimits::default());
    let download = started(&process, "game", &stand_in).await;

    assert!(process.stop().await);

    assert_eq!(stand_in.state().as_deref(), Some("kept\n"));
    assert!(download.is_stopped());
    assert!(stand_in.is_quiet().await);
    assert!(!process.stop().await, "it has already ended");
}

#[tokio::test]
async fn a_download_that_never_stops_is_killed_with_all_its_processes() {
    let stand_in = StandIn::that_never_stops();
    let process = DownloadProcess::new(quick());
    started(&process, "game", &stand_in).await;

    let start = Instant::now();
    process.stop().await;

    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(stand_in.is_quiet().await);
}

#[tokio::test]
async fn the_next_download_starts_once_the_one_before_has_stopped() {
    let first = StandIn::new(2);
    let second = StandIn::new(0);
    let process = Arc::new(DownloadProcess::new(StopLimits::default()));
    started(&process, "game", &first).await;

    let stopping = tokio::spawn({
        let process = process.clone();
        async move { process.stop().await }
    });
    sleep(Duration::from_millis(300)).await;
    process.start("game", &mut second.command()).await.unwrap();

    assert_eq!(first.state().as_deref(), Some("kept\n"));
    assert!(stopping.await.unwrap());
    process.stop().await;
}

#[tokio::test]
async fn uninstalling_or_moving_a_game_cuts_its_stop_short() {
    let stand_in = StandIn::new(30);
    let process = Arc::new(DownloadProcess::new(StopLimits::default()));
    started(&process, "game", &stand_in).await;
    let stopping = tokio::spawn({
        let process = process.clone();
        async move { process.stop().await }
    });
    sleep(Duration::from_millis(300)).await;

    let another = timeout(
        Duration::from_millis(100),
        process.end("another game", Duration::ZERO),
    );
    another
        .await
        .expect("another game's stop is not its matter");
    assert!(!stopping.is_finished());

    let start = Instant::now();
    process.end("game", Duration::from_millis(200)).await;

    assert!(start.elapsed() < Duration::from_secs(8));
    assert!(stopping.await.unwrap());
    assert!(stand_in.is_quiet().await);
}

#[tokio::test]
async fn a_finished_download_is_let_go_and_the_next_one_is_not() {
    let done = fake_program("legendary", "exit 0");
    let next = StandIn::new(0);
    let process = DownloadProcess::new(quick());
    let (_, _, finished) = process
        .start("game", &mut Command::new(&done))
        .await
        .unwrap();
    process.finish(&finished).await;
    assert!(!finished.is_stopped());

    started(&process, "game", &next).await;
    process.finish(&finished).await;

    assert!(!next.is_quiet().await);
    assert!(process.stop().await);
    std::fs::remove_dir_all(done.parent().unwrap()).unwrap();
}

const CRASHES: &str = "EGS_TEST_CRASHES_WITH";
const STOPS_FIRST: &str = "EGS_TEST_STOPS_FIRST";

/// Runs in a process of its own, which the test below kills.
#[tokio::test]
async fn a_plugin_that_crashes() {
    let Ok(program) = std::env::var(CRASHES) else {
        return;
    };
    let process = DownloadProcess::new(StopLimits::default());
    let _output = process.start("game", &mut Command::new(program)).await;
    if std::env::var_os(STOPS_FIRST).is_some() {
        sleep(Duration::from_millis(500)).await;
        process.stop().await;
    }
    std::future::pending::<()>().await;
}

async fn crashing_plugin(stand_in: &StandIn, stops_first: bool) -> Child {
    let test = "epic::download_process::tests::a_plugin_that_crashes";
    let mut plugin = Command::new(std::env::current_exe().unwrap());
    if stops_first {
        plugin.env(STOPS_FIRST, "1");
    }
    let plugin = plugin
        .args(["--exact", test])
        .env(CRASHES, &stand_in.program)
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    stand_in.has_started().await;
    plugin
}

#[tokio::test]
async fn a_download_ends_with_a_plugin_that_crashes() {
    let stand_in = StandIn::new(1);
    let mut plugin = crashing_plugin(&stand_in, false).await;

    plugin.kill().await.unwrap();

    wait_until(|| stand_in.state().is_some()).await;
    assert!(stand_in.is_quiet().await);
}

#[tokio::test]
async fn a_plugin_that_crashes_during_a_stop_leaves_it_to_finish() {
    let stand_in =
        StandIn::with_trap(r#"trap 'echo interrupted >> "$dir/state"; sleep 3; exit 0' INT"#);
    let mut plugin = crashing_plugin(&stand_in, true).await;
    wait_until(|| stand_in.state().is_some()).await;

    plugin.kill().await.unwrap();
    sleep(Duration::from_secs(4)).await;

    assert_eq!(stand_in.state().as_deref(), Some("interrupted\n"));
    assert!(stand_in.is_quiet().await);
}
