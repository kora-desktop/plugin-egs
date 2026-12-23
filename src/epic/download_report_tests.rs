//! What a download tells Playserve when it ends.

use super::*;
use crate::utils::test_support::fake_program;
use futures::StreamExt;
use tokio::net::UnixStream;
use zbus::{connection::Builder, message::Type, MessageStream};

const GAME: &str = r#"{"game": {"app_name": "game-1", "title": "Game", "version": "1",
"platform_versions": {}, "cloud_saves_supported": false, "is_dlc": false, "launch_options": []}}"#;
const LOADED_HALF: &str = "echo '[DLManager] INFO: - Downloaded: 5.00 MiB, Written: 5.00 MiB'";

/// Runs `script` as legendary and returns the signals that tell its end, a failure with its
/// reason. With `stop`, it is stopped once it runs.
async fn signals_of(script: &str, stop: bool) -> Vec<String> {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let server = Builder::unix_stream(ours).p2p();
    let server = server.server(zbus::Guid::generate()).unwrap();
    let client = Builder::unix_stream(theirs).p2p();
    let (server, client) = tokio::try_join!(server.build(), client.build()).unwrap();
    let mut messages = MessageStream::from(&client);

    let program = fake_program("legendary", script);
    let process = DownloadProcess::new(StopLimits::default());
    let (stdout, stderr, download) = process
        .start("game-1", &mut Command::new(&program))
        .await
        .unwrap();
    if stop {
        tokio::time::sleep(Duration::from_millis(300)).await;
        process.stop().await;
    }
    let game: LegendaryGameInfo = serde_json::from_str(GAME).unwrap();
    let emitter = SignalEmitter::new(&server, "/fixture").unwrap();
    let rx = stream_process_output(stdout, stderr);
    let _ = report_download(&game, rx, emitter.clone(), &download).await;
    process.stop().await;
    std::fs::remove_dir_all(program.parent().unwrap()).unwrap();

    // The last signal, so nothing after it is missed
    LibraryProviderSignals::launch_ready(&emitter, "end")
        .await
        .unwrap();
    let mut names = vec![];
    while let Some(message) = messages.next().await {
        let message = message.unwrap();
        let name = message.header().member().map(ToString::to_string);
        match name.as_deref() {
            Some("LaunchReady") => break,
            Some("InstallProgressed") | None => {}
            Some(name @ "InstallFailed") => {
                let (_, reason): (String, String) = message.body().deserialize().unwrap();
                names.push(format!("{name}: {reason}"));
            }
            Some(name) if message.message_type() == Type::Signal => names.push(name.to_owned()),
            Some(_) => {}
        }
    }
    names
}

#[tokio::test]
async fn a_stopped_download_tells_no_result() {
    let script = format!("{LOADED_HALF}\nwhile :; do sleep 0.1; done");
    assert!(signals_of(&script, true).await.is_empty());
}

const FINISHED: &str = "echo '[cli] INFO: Finished installation process in 1.00 seconds.'";

#[tokio::test]
async fn a_download_is_complete_only_when_legendary_says_so() {
    let finished = format!("{LOADED_HALF}\n{FINISHED}");
    assert_eq!(signals_of(&finished, false).await, ["InstallCompleted"]);

    let nothing_new = "echo 'the game is either already up to date or has not changed. Exiting...'";
    assert_eq!(signals_of(nothing_new, false).await, ["InstallCompleted"]);

    let crashed = format!("{LOADED_HALF}\nexit 1");
    assert_eq!(
        signals_of(&crashed, false).await,
        ["InstallFailed: Unexpected server response"]
    );
}

#[tokio::test]
async fn a_download_that_writes_nothing_any_more_is_not_complete() {
    // Legendary reports its progress between the warnings, and it runs on after them
    let script = format!(
        "{LOADED_HALF}\nfor i in 1 2 3; do
            echo '[FileWorker] WARNING: Writer queue empty!'
            echo \"[DLManager] INFO: = Progress: 5.00% (5/100), Running for 00:00:0$i\"
        done\nwhile :; do sleep 0.1; done"
    );
    let failed = format!("InstallFailed: {}", PluginError::NetworkRequired.name());
    assert_eq!(signals_of(&script, false).await, [failed]);
}

#[tokio::test]
async fn a_game_is_complete_once_its_last_dlc_is() {
    let script = format!("{FINISHED}\nsleep 0.2\n{LOADED_HALF}\nexit 1");
    // The first DLC finished; what comes after it does not take that back, but is waited for
    let start = Instant::now();
    assert_eq!(signals_of(&script, false).await, ["InstallCompleted"]);
    assert!(start.elapsed() >= Duration::from_millis(200));
}

#[tokio::test]
async fn a_dlc_that_can_not_be_loaded_leaves_the_game_complete() {
    let dlc = "echo 'The following DLCs are available for this game:'\necho ' - A DLC'";
    let script =
        format!("{LOADED_HALF}\n{dlc}\necho 'Installation cannot proceed, exiting.'\nexit 1");
    assert_eq!(signals_of(&script, false).await, ["InstallCompleted"]);
}
