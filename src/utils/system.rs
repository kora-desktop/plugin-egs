use log::trace;
use std::{env, path::PathBuf};
use tokio::fs;

/// Verifies if a program is in the PATH
pub async fn is_program_in_path(program: &str) -> bool {
    if program.starts_with('/') {
        return PathBuf::from(program).exists();
    }

    if let Ok(path) = env::var("PATH") {
        for p in path.split(':') {
            let p_str = format!("{}/{}", p, program);
            trace!("Checking if {} exists", p_str);
            if fs::metadata(p_str).await.is_ok() {
                return true;
            }
        }
    }
    false
}

pub fn bytes_to_megabytes(bytes: u64) -> f32 {
    bytes as f32 / (1024.0 * 1024.0)
}

pub fn megabytes_to_bytes(megabytes: f32) -> u64 {
    (megabytes * 1024.0 * 1024.0) as u64
}
