use super::*;
use crate::utils::test_support::fake_program;

fn process(pid: i32, parent: i32, command: &str) -> Process {
    Process {
        pid,
        parent,
        started: 1,
        command: command.to_owned(),
        is_ours: true,
    }
}

const FIRST: &str = "python3 /bin/legendary install game";
const DOWNLOADS: &str = "python3 -c from multiprocessing.forkserver import main; /bin/legendary";

fn pids(found: Vec<Process>) -> Vec<i32> {
    found.into_iter().map(|process| process.pid).collect()
}

#[test]
fn a_download_whose_first_process_is_gone_is_left_over() {
    let all = [
        process(1, 0, "init"),
        process(20, 1, DOWNLOADS),
        process(21, 20, DOWNLOADS),
    ];
    assert_eq!(pids(leftovers(&all)), [20, 21]);
}

#[test]
fn only_what_is_provably_a_leftover_of_ours_is_one() {
    let running = [
        process(10, 1, FIRST),
        process(20, 10, DOWNLOADS),
        process(21, 20, DOWNLOADS),
    ];
    assert!(leftovers(&running).is_empty(), "its first process is there");

    let mut elsewhere = process(20, 1, DOWNLOADS);
    elsewhere.is_ours = false;
    assert!(leftovers(&[elsewhere]).is_empty(), "of another service");

    let other = "python3 -c from multiprocessing.forkserver import main; /bin/a-game";
    assert!(leftovers(&[process(20, 1, other)]).is_empty());
    assert!(leftovers(&[process(20, 1, FIRST)]).is_empty());
}

/// Starts `program` from a shell that ends at once, and returns its pid.
fn start_orphan(program: &Path) -> i32 {
    let output = std::process::Command::new("sh")
        .args(["-c", r#""$0" "$1" > /dev/null 2>&1 & echo $!"#])
        .args([program.to_str().unwrap(), HELPER])
        .output()
        .unwrap();
    let pid = String::from_utf8(output.stdout).unwrap();
    pid.trim().parse().unwrap()
}

#[tokio::test]
async fn a_leftover_ends_before_the_next_download() {
    // Its name and argument make its command line that of legendary's download processes
    let program = fake_program("legendary", "while :; do sleep 0.1; done");
    let pid = start_orphan(&program);
    let owner = Owner::this_plugin().unwrap();
    assert!(Process::read(pid, &owner).is_some_and(|orphan| orphan.is_download_helper()));

    end(Duration::from_secs(2)).await;

    assert!(Process::read(pid, &owner).is_none());
    std::fs::remove_dir_all(program.parent().unwrap()).unwrap();
}
