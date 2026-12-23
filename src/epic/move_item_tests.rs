//! Moves a game between two temporary folders: whatever goes wrong, one whole copy stays.

use super::*;
use std::os::unix::fs::PermissionsExt;
use tempfile::TempDir;
use tokio::net::UnixStream;
use zbus::{connection::Builder, Connection};

// Keeps the install path in a file beside it, as Legendary does in its installed.json.
const FAKE_LEGENDARY: &str = r#"dir=$(dirname "$0")
case "$1" in
list-installed) case "$*" in *--check-updates*) [ ! -e "$dir/offline" ] ||
    { echo "[cli] ERROR: Login failed! Not checking for updates." >&2; exit 1; } ;; esac
  # A folder that arrives comes with the second question, after the copy
  if [ -e "$dir/arriving" ]; then
    to=$(cat "$dir/arriving"); mkdir -p "$to"; echo "another game" > "$to/other.bin"
    mv "$dir/arriving" "$dir/$(cat "$dir/arrives-as" 2>/dev/null || echo other)"
  fi
  [ ! -e "$dir/arrives" ] || mv "$dir/arrives" "$dir/arriving"
  other=$(cat "$dir/other" 2>/dev/null)
  printf '[%s%s]' "$(sed "s|PATH|$(cat "$dir/path")|" "$dir/game.json")" \
    "${other:+,$(sed "s|PATH|$other|; s|game-1|game-2|" "$dir/game.json")}" ;;
move) [ ! -e "$dir/saves-the-old-folder" ] ||
        { rm "$dir/saves-the-old-folder"; cp -a "$(cat "$dir/path")" "$dir/as-it-was"; }
      if [ -e "$dir/fails" ]; then echo "[cli] ERROR: no space left" >&2; exit 1; fi
      printf '%s/Game' "$3" > "$dir/path"
      [ ! -e "$dir/goes-offline" ] || mv "$dir/goes-offline" "$dir/offline"
      [ ! -e "$dir/syncs" ] || echo "written for the new folder" > "$3/Game/.egstore/1.mancpn" ;;
esac"#;

const GAME: &str = r#"{"app_name": "game-1", "base_urls": [], "can_run_offline": true,
"egl_guid": "", "executable": "game.bin", "install_path": "PATH", "install_size": 1,
"install_tags": [], "is_dlc": false, "launch_parameters": "", "needs_verification": false,
"platform": "Windows", "requires_ot": false, "title": "Game", "version": "1"}"#;

// One move at a time is possible in a process
static MOVES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn write(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn assert_game_in(folder: &Path) {
    let read = |file: &str| std::fs::read_to_string(folder.join(file)).unwrap();
    assert_eq!(read("game.bin"), "the whole game");
    assert_eq!(read("saves/slot1.dat"), "the newest save");
}

/// A folder with the names of the game's files, but older and with other contents.
fn write_own_folder(folder: &Path) {
    for file in ["game.bin", "saves/slot1.dat"] {
        write_older(&folder.join(file), "my own");
    }
}

fn write_older(path: &Path, content: &str) {
    write(path, content);
    let file = std::fs::File::options().write(true).open(path).unwrap();
    let written = std::time::SystemTime::now() - std::time::Duration::from_secs(86_400);
    file.set_modified(written).unwrap();
}

fn assert_own_folder(folder: &Path) {
    for file in ["game.bin", "saves/slot1.dat"] {
        let content = std::fs::read_to_string(folder.join(file)).unwrap();
        assert_eq!(content, "my own");
    }
}

fn entries(folder: &Path) -> usize {
    std::fs::read_dir(folder).map_or(0, |entries| entries.count())
}

/// Two ends of a private connection, without a bus.
async fn connect() -> (Connection, Connection) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let server = Builder::unix_stream(ours).p2p();
    let server = server.server(zbus::Guid::generate()).unwrap();
    let client = Builder::unix_stream(theirs).p2p();
    tokio::try_join!(server.build(), client.build()).unwrap()
}

struct Setup {
    service: EpicService,
    legendary: TempDir,
    _games: TempDir,
    from: PathBuf,
    base: PathBuf,
    to: PathBuf,
    connections: (Connection, Connection),
}

async fn setup() -> Setup {
    let legendary = tempfile::tempdir().unwrap();
    let program = legendary.path().join("legendary");
    write(&program, &format!("#!/bin/sh\n{FAKE_LEGENDARY}\n"));
    set_mode(&program, 0o755);
    write(&legendary.path().join("game.json"), GAME);

    let games = tempfile::tempdir().unwrap();
    let from = games.path().join("first/Game");
    let base = games.path().join("second");
    write(&from.join("game.bin"), "the whole game");
    write(&from.join("saves/slot1.dat"), "the newest save");
    write(&legendary.path().join("path"), from.to_str().unwrap());

    let config = LegendaryConfig {
        legendary_command: program.to_str().unwrap().to_owned(),
    };
    Setup {
        service: EpicService {
            config: config.clone(),
            legendary: Legendary::new(Some(config)),
            user_data: Arc::default(),
        },
        legendary,
        _games: games,
        from,
        to: base.join("Game"),
        base,
        connections: connect().await,
    }
}

impl Setup {
    async fn move_to(&self, base: &Path) -> Result<String, String> {
        let emitter = SignalEmitter::new(&self.connections.0, "/test").unwrap();
        let base = base.to_str().unwrap().to_owned();
        let moved = self.service.move_item("game-1".into(), base, &emitter);
        moved.await.map_err(|err| err.to_string())
    }

    fn legendary_path(&self) -> PathBuf {
        let path = std::fs::read_to_string(self.legendary.path().join("path"));
        path.unwrap().into()
    }

    fn assert_not_moved(&self) {
        assert_game_in(&self.from);
        assert_eq!(self.legendary_path(), self.from);
        assert_eq!(entries(self.from.parent().unwrap()), 1);
    }
}

#[tokio::test]
async fn a_move_takes_the_whole_game() {
    let _one = MOVES.lock().await;
    let test = setup().await;

    let moved = test.move_to(&test.base).await;

    assert_eq!(moved.as_deref(), Ok(test.to.to_str().unwrap()));
    assert_game_in(&test.to);
    assert_eq!(test.legendary_path(), test.to);
    assert_eq!(entries(test.from.parent().unwrap()), 0);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn a_move_ends_well_if_epics_servers_go_away_meanwhile() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.legendary.path().join("goes-offline"), "");

    let moved = test.move_to(&test.base).await;

    assert!(test.legendary.path().join("offline").exists());
    assert_eq!(moved.as_deref(), Ok(test.to.to_str().unwrap()));
    assert_game_in(&test.to);
    assert_eq!(test.legendary_path(), test.to);
    assert_eq!(entries(test.from.parent().unwrap()), 0);
}

#[tokio::test]
async fn files_written_for_epics_launcher_do_not_keep_the_old_folder() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.from.join(".egstore/1.mancpn"), "for the old folder");
    write(&test.legendary.path().join("syncs"), "");

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_ok(), "{moved:?}");
    assert_game_in(&test.to);
    let launcher = std::fs::read_to_string(test.to.join(".egstore/1.mancpn")).unwrap();
    assert_eq!(launcher, "written for the new folder\n");
    assert_eq!(entries(test.from.parent().unwrap()), 0);
}

#[tokio::test]
async fn a_failed_copy_keeps_the_old_game() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.to.join("notes.txt"), "not ours");
    write(
        &test.to.join(".egstore/1.mancpn"),
        r#"{"AppName": "game-1"}"#,
    );
    set_mode(&test.from.join("game.bin"), 0);

    let moved = test.move_to(&test.base).await;

    set_mode(&test.from.join("game.bin"), 0o644);
    assert!(moved.is_err());
    test.assert_not_moved();
    assert!(test.to.join("notes.txt").exists());
    assert_eq!(entries(&test.to), 2);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn a_legendary_that_fails_keeps_the_old_game() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.legendary.path().join("fails"), "");

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_err());
    test.assert_not_moved();
    assert_eq!(entries(&test.base), 0);
}

#[tokio::test]
async fn an_old_folder_that_cannot_be_removed_is_no_failure() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    let first = test.from.parent().unwrap();
    set_mode(first, 0o555);

    let moved = test.move_to(&test.base).await;

    set_mode(first, 0o755);
    assert!(moved.is_ok());
    assert_game_in(&test.to);
    assert_eq!(test.legendary_path(), test.to);
}

#[tokio::test]
async fn a_file_that_only_another_copy_of_the_game_has_is_kept() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.to.join("notes.txt"), "not ours");
    write(
        &test.to.join(".egstore/1.mancpn"),
        r#"{"AppName": "game-1"}"#,
    );

    test.move_to(&test.base).await.unwrap();

    assert_game_in(&test.to);
    let kept = std::fs::read_dir(&test.base).unwrap();
    let kept = kept.filter(|entry| entry.as_ref().unwrap().path().join("notes.txt").exists());
    assert_eq!(kept.count(), 1);
}

#[tokio::test]
async fn a_move_to_the_same_folder_keeps_the_game() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    std::os::unix::fs::symlink(test.from.parent().unwrap(), &test.base).unwrap();

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_ok());
    test.assert_not_moved();
}

#[tokio::test]
async fn a_cancelled_move_keeps_the_old_game_and_allows_another() {
    let _one = MOVES.lock().await;
    let test = setup().await;

    let (moved, _) = tokio::join!(test.move_to(&test.base), test.service.cancel_move("game-1"));

    assert_eq!(moved, Err(PluginError::MoveItemCancelled.to_string()));
    test.assert_not_moved();
    assert_eq!(entries(&test.base), 0);
    assert!(test.move_to(&test.base).await.is_ok());
}

#[tokio::test]
async fn a_cancel_has_its_bare_name_in_the_signal_and_in_the_reply() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    let (server, client) = &test.connections;
    let service = test.service.clone();
    let provider = crate::plugin::library_provider::LibraryProvider { service };
    server.object_server().at("/test", provider).await.unwrap();
    let mut messages = zbus::MessageStream::from(client);

    let interface = Some("inc.kora.plugin.LibraryProvider");
    let arguments = ("game-1", test.base.to_str().unwrap());
    let moved = client.call_method(None::<&str>, "/test", interface, "MoveItem", &arguments);
    let cancel = async {
        loop {
            test.service.cancel_move("game-1").await;
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    };
    let moved = tokio::select! { moved = moved => moved, () = cancel => unreachable!() };

    let cancelled = "inc.kora.Error.MoveItemCancelled";
    match moved {
        Err(zbus::Error::MethodError(name, ..)) => assert_eq!(name.as_str(), cancelled),
        moved => panic!("{moved:?}"),
    }
    let failed = async {
        while let Some(message) = messages.next().await {
            let message = message.unwrap();
            let member = message.header().member().map(|member| member.to_string());
            if member.as_deref() == Some("MoveItemFailed") {
                return message.body().deserialize::<(String, String)>().unwrap();
            }
        }
        panic!("the connection has ended");
    };
    let limit = std::time::Duration::from_secs(20);
    let (_, error) = tokio::time::timeout(limit, failed).await.unwrap();
    assert_eq!(error, cancelled);
    test.assert_not_moved();
}

#[tokio::test]
async fn a_second_move_is_refused() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    let third = test.base.with_file_name("third");

    let (first, second) = tokio::join!(test.move_to(&test.base), test.move_to(&third));

    assert!(first.is_ok());
    let second = second.unwrap_err();
    assert!(second.starts_with("inc.kora.Error.DownloadInProgress"));
    assert_game_in(&test.to);
    assert!(!third.exists());
}

#[tokio::test]
async fn another_game_at_the_destination_is_left_alone() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(&test.to.join("other.bin"), "another game");
    write(
        &test.legendary.path().join("other"),
        test.to.to_str().unwrap(),
    );

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_err());
    test.assert_not_moved();
    assert!(test.to.join("other.bin").exists());
    assert_eq!(entries(&test.to), 1);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn another_game_that_arrives_during_the_copy_is_left_alone() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(
        &test.legendary.path().join("arrives"),
        test.to.to_str().unwrap(),
    );

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_err());
    test.assert_not_moved();
    assert!(test.to.join("other.bin").exists());
    assert_eq!(entries(&test.to), 1);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn an_old_folder_that_another_game_uses_stays() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write(
        &test.legendary.path().join("other"),
        test.from.to_str().unwrap(),
    );

    test.move_to(&test.base).await.unwrap();

    assert_game_in(&test.to);
    assert_game_in(&test.from);
    assert_eq!(test.legendary_path(), test.to);
}

#[tokio::test]
async fn a_folder_of_the_person_is_left_alone() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    write_own_folder(&test.to);

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_err());
    test.assert_not_moved();
    assert_own_folder(&test.to);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn a_folder_of_the_person_that_arrives_during_the_copy_is_left_alone() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    let arrives = test.legendary.path().join("arrives");
    write(&arrives, test.to.to_str().unwrap());
    write(&test.legendary.path().join("arrives-as"), "own-folder");

    let moved = test.move_to(&test.base).await;

    assert!(moved.is_err());
    test.assert_not_moved();
    assert!(test.to.join("other.bin").exists());
    assert_eq!(entries(&test.to), 1);
    assert_eq!(entries(&test.base), 1);
}

#[tokio::test]
async fn another_copy_of_the_game_with_an_older_save_is_kept() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    // The same game, played on another computer
    let mark = r#"{"AppName": "game-1"}"#;
    write(&test.from.join(".egstore/1.mancpn"), mark);
    write_own_folder(&test.to);
    write_older(&test.to.join(".egstore/1.mancpn"), mark);

    test.move_to(&test.base).await.unwrap();

    assert_game_in(&test.to);
    let folders = std::fs::read_dir(&test.base).unwrap();
    let mut folders = folders.map(|entry| entry.unwrap().path());
    let kept = folders.find(|folder| *folder != test.to);
    assert_own_folder(&kept.expect("the other copy is gone"));
}

#[tokio::test]
async fn a_folder_that_a_power_cut_left_is_known_as_the_games() {
    let _one = MOVES.lock().await;
    let test = setup().await;
    let as_it_was = test.legendary.path().join("as-it-was");
    write(&test.legendary.path().join("saves-the-old-folder"), "");
    test.move_to(&test.base).await.unwrap();
    assert!(!test.to.join(".egstore").exists());

    // The power went right after Legendary knew the new folder. The game was played since
    std::fs::rename(&as_it_was, &test.from).unwrap();
    write(&test.to.join("saves/slot1.dat"), "a later save");
    let moved = test.move_to(test.from.parent().unwrap()).await;

    assert!(moved.is_ok(), "{moved:?}");
    let save = std::fs::read_to_string(test.from.join("saves/slot1.dat"));
    assert_eq!(save.unwrap(), "a later save");
    // With the older save
    assert_eq!(entries(test.from.parent().unwrap()), 2);
}
