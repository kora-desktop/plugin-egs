//! Downloads that run on although nothing holds them any more.
//!
//! Earlier versions of this plugin ended a download by killing legendary's first process alone,
//! which left the ones that load and write running. They would write to the same files as the
//! next download of that game.

use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::MetadataExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

const LOOK_AGAIN: Duration = Duration::from_millis(100);
/// What Python calls the program that a legendary download's processes come from
const HELPER: &str = "multiprocessing.forkserver";

#[derive(Debug, Clone, PartialEq, Eq)]
struct Process {
    pid: i32,
    parent: i32,
    /// With the pid, names one process for good
    started: u64,
    command: String,
    is_ours: bool,
}

impl Process {
    /// `None` when it is gone or not readable, so not ours either.
    fn read(pid: i32, owner: &Owner) -> Option<Self> {
        let dir = Path::new("/proc").join(pid.to_string());
        let stat = fs::read_to_string(dir.join("stat")).ok()?;
        // The name before the last bracket may hold anything
        let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
        if fields.first()? == &"Z" {
            return None;
        }
        let command = fs::read(dir.join("cmdline")).ok()?;
        let user = fs::metadata(&dir).ok()?.uid();
        let group = fs::read_to_string(dir.join("cgroup")).ok()?;
        Some(Self {
            pid,
            parent: fields.get(1)?.parse().ok()?,
            started: fields.get(19)?.parse().ok()?,
            command: String::from_utf8_lossy(&command).replace('\0', " "),
            is_ours: user == owner.user && group == owner.group,
        })
    }

    fn is_download_helper(&self) -> bool {
        self.is_ours && self.command.contains(HELPER) && self.command.contains("legendary")
    }
}

/// What tells our processes from everybody else's: the service they run in and its user.
struct Owner {
    group: String,
    user: u32,
}

impl Owner {
    fn this_plugin() -> io::Result<Self> {
        Ok(Self {
            group: fs::read_to_string("/proc/self/cgroup")?,
            user: fs::metadata("/proc/self")?.uid(),
        })
    }
}

fn processes(owner: &Owner) -> io::Result<Vec<Process>> {
    Ok(fs::read_dir("/proc")?
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
        .filter_map(|pid| Process::read(pid, owner))
        .collect())
}

/// Legendary's download processes of our own service whose first process is gone. One that still
/// has it is somebody's running download, and one of another service is never ours.
fn leftovers(processes: &[Process]) -> Vec<Process> {
    let by_pid: HashMap<i32, &Process> = processes.iter().map(|p| (p.pid, p)).collect();
    processes
        .iter()
        .filter(|process| process.is_download_helper())
        .filter(|process| {
            let mut top: &Process = process;
            // Bounded: the list was not read in one go, so its parents could form a ring
            for _ in 0..processes.len() {
                match by_pid.get(&top.parent) {
                    Some(parent) if parent.is_download_helper() => top = parent,
                    Some(parent) => return !parent.command.contains("legendary"),
                    None => return true,
                }
            }
            false
        })
        .cloned()
        .collect()
}

fn signal(process: &Process, owner: &Owner, signal: i32) {
    if Process::read(process.pid, owner).is_some_and(|now| now.started == process.started) {
        // SAFETY: kill only takes numbers, and the pid is a process we just looked at.
        unsafe { libc::kill(process.pid, signal) };
    }
}

/// Ends the downloads left running, each signal getting `limit` to work.
pub async fn end(limit: Duration) {
    let Ok(owner) = Owner::this_plugin().map(Arc::new) else {
        return;
    };
    for step in [libc::SIGINT, libc::SIGTERM, libc::SIGKILL] {
        let left = find(&owner).await;
        if left.is_empty() {
            return;
        }
        log::warn!(
            "Ending {} processes of an earlier download that still run",
            left.len()
        );
        for process in &left {
            signal(process, &owner, step);
        }
        let start = Instant::now();
        while start.elapsed() < limit && !find(&owner).await.is_empty() {
            tokio::time::sleep(LOOK_AGAIN).await;
        }
    }
}

async fn find(owner: &Arc<Owner>) -> Vec<Process> {
    let owner = owner.clone();
    tokio::task::spawn_blocking(move || processes(&owner).map(|all| leftovers(&all)))
        .await
        .map(Result::unwrap_or_default)
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "leftover_downloads_tests.rs"]
mod tests;
