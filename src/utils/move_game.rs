//! Moves a game's folder to another drive. Until the new copy is complete and on its drive, the
//! old one is not touched. The steps, in this order:
//!
//! 1. `copy_folder_with_progress` copies into a folder of our own beside the destination.
//! 2. `put_in_place` gives that copy the name of the destination.
//! 3. The switch, which makes the new copy the game. If it fails, `undo_put_in_place`.
//! 4. `remove_replaced` removes what the new copy replaces, unless something in it is only there.

use std::{
    io::{Error, ErrorKind, Result as IoResult},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    time::{SystemTime, UNIX_EPOCH},
};

use async_stream::{stream, try_stream};
use futures::{Stream, StreamExt};
use regex::Regex;
use tokio::{fs, io::AsyncReadExt, process::Command, task::spawn_blocking};
use tokio_util::sync::CancellationToken;

use crate::{
    plugin::errors::PluginError,
    types::results::{ResultWithError, U8Result},
};

/// Starts the names of the folders a move works in, beside the game's own.
const MOVE_PREFIX: &str = ".playtron-move-";

/// When Legendary syncs with Epic's launcher, it writes these files anew for the new folder. They
/// come from its own data and hold nothing of the person's, so the old ones are not compared.
const NOT_LAUNCHER_FILES: &str = "--exclude=/.egstore";

/// A folder beside `game` that only a move uses.
fn beside(game: &Path, what: &str) -> PathBuf {
    let name = game.file_name().unwrap_or_default().to_string_lossy();
    game.with_file_name(format!("{MOVE_PREFIX}{what}-{name}"))
}

/// Gives `game` such a name, in one step.
pub async fn set_aside(game: &Path, what: &str) -> IoResult<PathBuf> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let aside = beside(game, &format!("{what}-{}", now.as_millis()));
    fs::rename(game, &aside).await?;
    Ok(aside)
}

/// Whether both paths lead to the same folder, through a link for example.
pub async fn is_same_folder(from: &Path, to: &Path) -> bool {
    match (fs::metadata(from).await, fs::metadata(to).await) {
        (Ok(from), Ok(to)) => (from.dev(), from.ino()) == (to.dev(), to.ino()),
        _ => false,
    }
}

/// Fails if there is a folder at `to` that can be the person's own. It is not if `is_this_game`, or if
/// the game has everything in it.
pub async fn check_destination(from: &Path, to: &Path, is_this_game: bool) -> IoResult<()> {
    let is_free = fs::symlink_metadata(to).await.is_err();
    if is_free || is_this_game || matches!(find_difference(to, from, &[]).await, Ok(None)) {
        return Ok(());
    }
    let text = format!("There is already another folder at {to:?}");
    Err(Error::new(ErrorKind::AlreadyExists, text))
}

/// Copies the game to a folder beside `to`, for `put_in_place`. A failure or a cancel removes it.
pub fn copy_folder_with_progress(
    from: &Path,
    to: &Path,
    cancellation: CancellationToken,
) -> Pin<Box<impl Stream<Item = U8Result>>> {
    log::info!("Copying folder from: {from:?} to: {to:?}");
    let staging = beside(to, "new");
    let from = from.to_owned();

    Box::pin(stream! {
        let mut copying = Box::pin(copy_into(from, staging.clone(), cancellation));
        while let Some(progress) = copying.next().await {
            if progress.is_err() {
                remove_folder(&staging).await;
            }
            yield progress;
        }
    })
}

/// If a crash came between the two renames of `put_in_place`, what was there before gets its name
/// back. Logs what else earlier moves left beside `game`. For before `check_destination`, while no
/// other move goes there.
pub async fn handle_leftovers(game: &Path) {
    if let Err(err) = try_handle_leftovers(game).await {
        log::error!("Could not look at what earlier moves left of {game:?}: {err}");
    }
}

async fn try_handle_leftovers(game: &Path) -> IoResult<()> {
    let name = game.file_name().unwrap_or_default().to_string_lossy();
    let Ok(mut entries) = fs::read_dir(game.with_file_name("")).await else {
        return Ok(());
    };
    let (mut old, mut replaced) = (Vec::new(), Vec::new());
    while let Some(entry) = entries.next_entry().await? {
        let entry_name = entry.file_name().to_string_lossy().into_owned();
        let mut parts = entry_name
            .strip_prefix(MOVE_PREFIX)
            .unwrap_or_default()
            .splitn(3, '-');
        match (parts.next(), parts.nth(1)) {
            (Some("old"), Some(of)) if of == name => old.push(entry.path()),
            (Some("replaced"), Some(of)) if of == name => replaced.push(entry.path()),
            _ => {}
        }
    }
    if replaced.len() == 1 && fs::symlink_metadata(game).await.is_err() {
        fs::rename(&replaced[0], game).await?;
        log::warn!("{:?} is {game:?} again, a move was cut off", replaced[0]);
        replaced.clear();
    }
    for left in old.iter().chain(&replaced) {
        let size = Command::new("du").arg("-sh").arg(left).output().await?;
        let size = String::from_utf8_lossy(&size.stdout).trim().to_owned();
        log::warn!("Left by an earlier move: {size}");
    }
    Ok(())
}

fn copy_into(
    from: PathBuf,
    staging: PathBuf,
    cancellation: CancellationToken,
) -> impl Stream<Item = U8Result> {
    try_stream! {
        // What an earlier copy left here is not trusted: after a power cut a file can have the right
        // size and time, and nothing in it
        if fs::symlink_metadata(&staging).await.is_ok() {
            fs::remove_dir_all(&staging).await?;
        }
        if let Err(err) = fs::create_dir_all(&staging).await {
            check_space(&err.to_string())?;
            Err(err)?;
        }

        // Du+w: files in a read-only folder of the copy could not be removed again
        let mut command = Command::new("rsync")
            .args(["-a", "--chmod=Du+w", "--info=progress2"])
            .arg(from.join(""))
            .arg(&staging)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdout = command.stdout.take().unwrap();
        let mut stderr = command.stderr.take().unwrap();
        let errors = tokio::spawn(async move {
            let mut errors = Vec::new();
            stderr.read_to_end(&mut errors).await.ok();
            String::from_utf8_lossy(&errors).into_owned()
        });
        let progress_regex = Regex::new(r"\s(\d+)%\s").unwrap();
        let mut buffer = [0; 1];
        let mut line = Vec::new();
        let mut last_progress = 0;

        loop {
            let read = tokio::select! {
                read = stdout.read(&mut buffer) => Some(read),
                _ = cancellation.cancelled() => None,
            };
            let Some(read) = read else {
                command.kill().await?;
                Err(PluginError::MoveItemCancelled)?;
                break;
            };
            if read? == 0 {
                break;
            }
            if buffer[0] != b'\r' && buffer[0] != b'\n' {
                line.push(buffer[0]);
                continue;
            }
            let progress = progress_regex
                .captures(&String::from_utf8_lossy(&line))
                .and_then(|captures| captures[1].parse::<u8>().ok());
            line.clear();
            if let Some(progress) = progress.filter(|progress| *progress != last_progress) {
                last_progress = progress;
                yield progress;
            }
        }

        let status = command.wait().await?;
        if !status.success() {
            check_space(&errors.await?)?;
            Err(format!("rsync could not copy {from:?}: {status}"))?;
        }

        if let Err(err) = flush(&staging).await {
            check_space(&err.to_string())?;
            Err(err)?;
        }
        if let Some(change) = find_difference(&from, &staging, &["--delete"]).await? {
            Err(format!("{from:?} changed during the move: {change}"))?;
        }
        if cancellation.is_cancelled() {
            Err(PluginError::MoveItemCancelled)?;
        }
    }
}

/// Fails with the error a client knows if `errors` say that the drive is full.
fn check_space(errors: &str) -> ResultWithError<()> {
    log::error!("Could not copy: {errors}");
    if errors.contains("No space left on device") {
        return Err(PluginError::NotEnoughSpace.into());
    }
    Ok(())
}

/// Removes the finished copy, when it cannot be put in place.
pub async fn discard_copy(to: &Path) {
    remove_folder(&beside(to, "new")).await;
}

/// Gives the finished copy the name `to`. Returns where the folder is that was there before.
pub async fn put_in_place(to: &Path) -> IoResult<Option<PathBuf>> {
    let replaced = match fs::symlink_metadata(to).await {
        Ok(_) => match set_aside(to, "replaced").await {
            Ok(replaced) => Some(replaced),
            Err(err) => {
                log::error!("Could not rename what is at {to:?}, removing the copy: {err}");
                discard_copy(to).await;
                return Err(err);
            }
        },
        Err(_) => None,
    };
    let placed = match fs::rename(beside(to, "new"), to).await {
        Ok(()) => flush(to).await,
        Err(err) => Err(err),
    };
    if let Err(err) = placed {
        undo_put_in_place(to, replaced).await;
        return Err(err);
    }
    Ok(replaced)
}

/// Removes the new copy again, and puts back what was there before.
pub async fn undo_put_in_place(to: &Path, replaced: Option<PathBuf>) {
    let staging = beside(to, "new");
    if let Err(err) = fs::rename(to, &staging).await {
        log::error!("Could not take back {to:?}: {err}");
    }
    if let Some(replaced) = replaced {
        if let Err(err) = fs::rename(&replaced, to).await {
            log::error!("Could not put {replaced:?} back to {to:?}: {err}");
        }
    }
    remove_folder(&staging).await;
}

/// Removes the old folder of the game that is now at `to`, and the folder that was there before.
/// One that has something the new copy lacks stays, and is logged.
pub async fn remove_replaced(old: &Path, replaced: Option<PathBuf>, to: &Path) {
    if let Err(err) = remove_old(old, to).await {
        log::error!("Keeping {old:?}: {err}");
    }
    if let Some(replaced) = replaced {
        if let Err(err) = remove_if_in(to, &replaced, &[NOT_LAUNCHER_FILES]).await {
            log::error!("Keeping {replaced:?}: {err}");
        }
    }
}

async fn remove_old(old: &Path, to: &Path) -> IoResult<()> {
    if let Some(change) = find_difference(old, to, &[NOT_LAUNCHER_FILES]).await? {
        log::warn!("Bringing over what was written to {old:?} during the move: {change}");
        let late = beside(to, "late");
        let brought = bring_over(old, &late, to).await;
        remove_folder(&late).await;
        brought?;
    }
    // Without this a power cut could bring back the old folder's name, but not its files
    flush(old).await?;
    remove_if_in(to, old, &[NOT_LAUNCHER_FILES]).await
}

/// Copies what differs to a folder of its own first: a file that is still being written must not
/// replace a whole one.
async fn bring_over(old: &Path, late: &Path, to: &Path) -> IoResult<()> {
    remove_folder(late).await;
    let compare_dest = format!("--compare-dest={}", to.display());
    let options = [NOT_LAUNCHER_FILES, &compare_dest];
    rsync(old, late, &[&["--chmod=Du+w"][..], &options].concat()).await?;
    flush(late).await?;
    if let Some(change) = find_difference(old, late, &options).await? {
        return Err(Error::other(format!("still being written: {change}")));
    }
    rsync(late, to, &["--update"]).await?;
    flush(to).await
}

async fn remove_if_in(copy: &Path, folder: &Path, options: &[&str]) -> IoResult<()> {
    match find_difference(folder, copy, options).await? {
        Some(change) => Err(Error::other(format!("{copy:?} lacks {change}"))),
        None => fs::remove_dir_all(folder).await,
    }
}

/// Waits until the drive of `folder` has stored everything written to it.
pub async fn flush(folder: &Path) -> IoResult<()> {
    let folder = std::fs::File::open(folder)?;
    spawn_blocking(move || match unsafe { libc::syncfs(folder.as_raw_fd()) } {
        0 => Ok(()),
        _ => Err(Error::last_os_error()),
    })
    .await?
}

/// The first file that is missing in `copy` or has another size or write time there.
async fn find_difference(folder: &Path, copy: &Path, options: &[&str]) -> IoResult<Option<String>> {
    let options = [&["--dry-run", "--itemize-changes"][..], options].concat();
    let output = rsync(folder, copy, &options).await?;
    // With a dot in front only the attributes differ, which some drives cannot store
    let change = output.lines().find(|line| !line.starts_with('.'));
    Ok(change.map(str::to_owned))
}

async fn rsync(from: &Path, to: &Path, options: &[&str]) -> IoResult<String> {
    // The window is for drives that store write times less exactly
    let output = Command::new("rsync")
        .args(["-a", "--modify-window=1"])
        .args(options)
        .arg(from.join(""))
        .arg(to)
        .output()
        .await?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(Error::other(format!("rsync: {}: {error}", output.status)));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Removes a folder of ours. What cannot be removed stays, and is logged.
async fn remove_folder(folder: &Path) {
    match fs::remove_dir_all(folder).await {
        Err(err) if err.kind() != ErrorKind::NotFound => {
            log::error!("Could not remove all of {folder:?}: {err}")
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, content: &str, days: u64) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
        let written = UNIX_EPOCH + std::time::Duration::from_secs((20_000 + days) * 86_400);
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(written).unwrap();
    }

    fn game() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let from = dir.path().join("first/Game");
        let to = dir.path().join("second/Game");
        write(&from.join("game.bin"), "the whole game", 1);
        write(&from.join("saves/slot1.dat"), "the newest save", 1);
        (dir, from, to)
    }

    async fn copy(from: &Path, to: &Path, cancellation: CancellationToken) -> Result<(), String> {
        let mut progress = copy_folder_with_progress(from, to, cancellation);
        while let Some(progress) = progress.next().await {
            progress.map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    fn names(folder: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(folder).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_cancelled_copy_leaves_nothing() {
        let (_dir, from, to) = game();
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        assert!(copy(&from, &to, cancellation).await.is_err());

        assert!(from.join("saves/slot1.dat").exists());
        assert!(names(to.parent().unwrap()).is_empty());
    }

    #[tokio::test]
    async fn a_copy_of_an_earlier_move_is_not_trusted() {
        let (_dir, from, to) = game();
        let staging = beside(&to, "new");
        // The size and time are right, as they can be after a power cut
        write(&staging.join("game.bin"), &"\0".repeat(14), 1);
        write(&staging.join("removed.bin"), "no longer in the game", 1);

        copy(&from, &to, CancellationToken::new()).await.unwrap();
        put_in_place(&to).await.unwrap();

        let game = std::fs::read_to_string(to.join("game.bin")).unwrap();
        assert_eq!(game, "the whole game");
        assert_eq!(names(&to), ["game.bin", "saves"]);
        assert_eq!(names(to.parent().unwrap()), ["Game"]);
    }

    #[tokio::test]
    async fn a_copy_of_a_read_only_folder_can_be_removed() {
        let (_dir, from, to) = game();
        let mode = |mode| std::os::unix::fs::PermissionsExt::from_mode(mode);
        std::fs::set_permissions(from.join("saves"), mode(0o555)).unwrap();

        let copied = copy(&from, &to, CancellationToken::new()).await;

        std::fs::set_permissions(from.join("saves"), mode(0o755)).unwrap();
        copied.unwrap();
        remove_folder(&beside(&to, "new")).await;
        assert!(names(to.parent().unwrap()).is_empty());
    }

    #[tokio::test]
    async fn undoing_puts_back_what_was_there() {
        let (_dir, from, to) = game();
        write(&to.join("notes.txt"), "not ours", 1);

        copy(&from, &to, CancellationToken::new()).await.unwrap();
        let replaced = put_in_place(&to).await.unwrap();
        assert!(to.join("game.bin").exists());
        undo_put_in_place(&to, replaced).await;

        assert_eq!(names(&to), ["notes.txt"]);
        assert_eq!(names(to.parent().unwrap()), ["Game"]);
    }

    #[tokio::test]
    async fn a_copy_that_is_missing_changes_nothing_at_the_destination() {
        let (_dir, _from, to) = game();
        write(&to.join("notes.txt"), "not ours", 1);

        assert!(put_in_place(&to).await.is_err());

        assert_eq!(names(&to), ["notes.txt"]);
        assert_eq!(names(to.parent().unwrap()), ["Game"]);
    }

    #[tokio::test]
    async fn a_destination_that_cannot_be_set_aside_keeps_what_it_has() {
        let (_dir, from, to) = game();
        // The names a move uses are longer: the copy's still fits on a drive, the other does not
        let to = to.with_file_name("G".repeat(230));
        write(&to.join("notes.txt"), "not ours", 1);

        copy(&from, &to, CancellationToken::new()).await.unwrap();
        assert!(put_in_place(&to).await.is_err());

        assert_eq!(names(&to), ["notes.txt"]);
        assert_eq!(names(to.parent().unwrap()).len(), 1);
    }

    #[tokio::test]
    async fn only_a_folder_of_the_game_is_no_other_folder() {
        let (_dir, from, to) = game();
        assert!(check_destination(&from, &to, false).await.is_ok());
        std::fs::create_dir_all(&to).unwrap();
        assert!(check_destination(&from, &to, false).await.is_ok());

        copy(&from, &to, CancellationToken::new()).await.unwrap();
        put_in_place(&to).await.unwrap();
        assert!(check_destination(&from, &to, false).await.is_ok());

        write(&to.join("game.bin"), "an older file", 0);
        assert!(check_destination(&from, &to, false).await.is_err());
        assert!(check_destination(&from, &to, true).await.is_ok());
    }

    #[test]
    fn a_full_drive_has_an_error_of_its_own() {
        // What rsync 3.5 says
        let full = r#"rsync: [receiver] write failed on "/d/game.bin": No space left on device (28)
rsync error: error in file IO (code 11) at receiver.c(644) [receiver=3.5.0]"#;
        let error = check_space(full).unwrap_err();
        let error = error.downcast_ref::<PluginError>();
        assert!(matches!(error, Some(PluginError::NotEnoughSpace)));
        let no_folder = Error::from_raw_os_error(libc::ENOSPC).to_string();
        assert!(check_space(&no_folder).is_err());
        assert!(check_space("rsync: Permission denied (13)").is_ok());
    }

    #[tokio::test]
    async fn only_what_the_new_copy_has_is_removed() {
        for (file, days, kept) in [
            ("saves/slot1.dat", 0, true),
            ("saves/slot1.dat", 2, true),
            ("notes.txt", 0, true),
            (".egstore/1.mancpn", 0, false),
        ] {
            let (_dir, from, to) = game();
            write(&to.join(file), "another file", days);

            copy(&from, &to, CancellationToken::new()).await.unwrap();
            let replaced = put_in_place(&to).await.unwrap();
            let old = set_aside(&from, "old").await.unwrap();
            remove_replaced(&old, replaced.clone(), &to).await;

            assert!(!old.exists());
            assert_eq!(replaced.unwrap().join(file).exists(), kept, "{file} {days}");
        }
    }

    #[tokio::test]
    async fn a_file_written_after_the_copy_is_brought_over() {
        let (_dir, from, to) = game();
        copy(&from, &to, CancellationToken::new()).await.unwrap();
        let replaced = put_in_place(&to).await.unwrap();
        write(&from.join("saves/slot1.dat"), "a later save", 2);
        write(&from.join("saves/slot2.dat"), "a new save", 2);

        let old = set_aside(&from, "old").await.unwrap();
        remove_replaced(&old, replaced, &to).await;

        let read = |file: &str| std::fs::read_to_string(to.join(file)).unwrap();
        assert_eq!(read("saves/slot1.dat"), "a later save");
        assert_eq!(read("saves/slot2.dat"), "a new save");
        assert!(!old.exists());
    }

    #[tokio::test]
    async fn only_what_differs_is_brought_over() {
        let (dir, from, to) = game();
        let late = dir.path().join("late");
        copy(&from, &to, CancellationToken::new()).await.unwrap();
        put_in_place(&to).await.unwrap();
        write(&from.join("saves/slot2.dat"), "a new save", 2);

        bring_over(&from, &late, &to).await.unwrap();

        assert_eq!(names(&late), ["saves"]);
        assert_eq!(names(&late.join("saves")), ["slot2.dat"]);
        assert_eq!(names(&to.join("saves")), ["slot1.dat", "slot2.dat"]);
        // What has changed since is noticed
        write(&from.join("saves/slot2.dat"), "a new save, longer", 3);
        let compare_dest = format!("--compare-dest={}", to.display());
        let change = find_difference(&from, &late, &[&compare_dest]).await;
        assert!(change.unwrap().is_some());
    }

    #[tokio::test]
    async fn what_a_crash_left_set_aside_comes_back_only_if_it_is_clear() {
        for leftovers in [1, 2] {
            let (_dir, _from, to) = game();
            for i in 0..leftovers {
                let replaced = beside(&to, &format!("replaced-{i}"));
                write(&replaced.join("notes.txt"), "not ours", 1);
            }
            let other = beside(&to.with_file_name("Other-Game"), "replaced-5");
            write(&other.join("notes.txt"), "another game", 1);

            handle_leftovers(&to).await;

            assert_eq!(to.join("notes.txt").exists(), leftovers == 1);
            assert!(other.exists());
            assert_eq!(names(to.parent().unwrap()).len(), leftovers + 1);
        }
    }

    #[tokio::test]
    async fn an_old_folder_with_another_state_of_a_file_is_kept() {
        let (_dir, from, to) = game();
        copy(&from, &to, CancellationToken::new()).await.unwrap();
        let replaced = put_in_place(&to).await.unwrap();
        write(&from.join("saves/slot1.dat"), "a later save", 0);

        let old = set_aside(&from, "old").await.unwrap();
        remove_replaced(&old, replaced, &to).await;

        let save = std::fs::read_to_string(old.join("saves/slot1.dat")).unwrap();
        assert_eq!(save, "a later save");
    }

    #[tokio::test]
    async fn a_file_written_during_the_copy_is_noticed() {
        let (_dir, from, to) = game();
        copy(&from, &to, CancellationToken::new()).await.unwrap();
        let staging = beside(&to, "new");
        let changed = || find_difference(&from, &staging, &["--delete"]);
        assert_eq!(changed().await.unwrap(), None);

        write(&from.join("saves/slot2.dat"), "a late save", 1);
        assert!(changed().await.unwrap().is_some());

        std::fs::remove_file(from.join("saves/slot2.dat")).unwrap();
        std::fs::remove_file(from.join("saves/slot1.dat")).unwrap();
        assert!(changed().await.unwrap().is_some());
    }
}
