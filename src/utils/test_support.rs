//! Helpers shared by tests: a logger that records every message, and fake programs.

use std::{os::unix::fs::PermissionsExt, path::PathBuf, sync::OnceLock};

use parking_lot::Mutex;

struct CaptureLogger;

static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

impl log::Log for CaptureLogger {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        LINES.lock().push(format!("{}", record.args()));
    }

    fn flush(&self) {}
}

/// Records every log message at every level from here on, for all tests in this process.
pub fn capture_logs() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        log::set_boxed_logger(Box::new(CaptureLogger)).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
    });
}

/// Every message logged so far by any test.
pub fn logged() -> String {
    LINES.lock().join("\n")
}

/// Writes an executable shell script into a new scratch directory and returns its path.
pub fn fake_program(name: &str, body: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "egs-test-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}
