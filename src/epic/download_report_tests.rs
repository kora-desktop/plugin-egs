//! What a download tells Playserve when it ends.

use super::*;
use crate::utils::test_support::fake_program;
use futures::StreamExt;
use tokio::net::UnixStream;
use zbus::{connection::Builder, message::Type, MessageStream};

const GAME: &str = r#"{"game": {"app_name": "game-1", "title": "Game", "version": "1",
"platform_versions": {}, "cloud_saves_supported": false, "is_dlc": false, "launch_options": []}}"#;
const LOADED_HALF: &str = "echo '[DLManager] INFO: - Downloaded: 5.00 MiB, Written: 5.00 MiB'";

/// Runs `script` as legendary and returns the names of the signals that tell its end. With
/// `stop`, it is stopped once it runs.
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
