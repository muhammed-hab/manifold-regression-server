use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::tempdir;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout};
use crate::window_capture::{capture_window, find_window_by_pid};

#[derive(Error, Debug)]
pub enum UniversalSoftwareRunError {
    #[error("Could not create temporary directory to trash result.")]
    TempDirCreationFailed,

    #[error("Could not convert the temporary file to a path string")]
    TempFilePathConversionFailed,

    #[error("Could not write ply {0}")]
    FailedToWritePly(#[from] std::io::Error),

    #[error("The process died before its output could be captured. Exit code {0:?}")]
    PrematureProcessDeath(Option<i32>),

    #[error("The R program did not exit with code 0, but rather {0:?}")]
    ChildProcessFailed(Option<i32>),
    #[error("The R program failed to complete in the specified time {0:?}.")]
    ChildTimeout(Duration),

    #[error("Failed to take stdout")]
    FailedToTakeSTDOUT,

    #[error("Failed to get child process ID")]
    CouldNotGetPID,

    #[error("Failed to capture window: {0}")]
    WindowCaptureFail(String),
}

pub async fn run_universal_software_fig(
    universal_software_batch_executable: &str,
    ply_input: Vec<u8>,
    timeout_duration: Duration,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {

    let dir = tempdir().map_err(|_| UniversalSoftwareRunError::TempDirCreationFailed)?;
    let out_trash = dir.path().join(Path::new("result.fig"));
    let out_trash_path = out_trash.to_str().ok_or_else(|| UniversalSoftwareRunError::TempFilePathConversionFailed)?;
    let input_ply = dir.path().join(Path::new("input.ply"));
    tokio::fs::write(&input_ply, ply_input).await.map_err(UniversalSoftwareRunError::from)?;
    let input_ply_path = input_ply.to_str().ok_or(UniversalSoftwareRunError::TempFilePathConversionFailed)?;

    let args = [
        out_trash_path,
        input_ply_path,
        "STEP_LANDMARK_DETECTION"
    ];

    let mut cmd = Command::new(universal_software_batch_executable)
        .args(args)
        .stdout(Stdio::piped())
        .stdin(Stdio::piped())
        .spawn()?;

    let done = Arc::new(Mutex::new(false));

    let mut stdout_reader = BufReader::new(cmd.stdout.take().ok_or(UniversalSoftwareRunError::FailedToTakeSTDOUT)?);
    let mut stdout_lines = stdout_reader.lines();
    let done_copy = Arc::clone(&done);
    tokio::spawn(async move {
        while let Ok(Some(line)) = stdout_lines.next_line().await {
            if line.contains("<SUCCESS/>") {
                *done_copy.lock().await = true;
            }
        }
    });

    let pid = cmd.id().ok_or(UniversalSoftwareRunError::CouldNotGetPID)?;

    let start = SystemTime::now();

    let window_bytes = loop {
        if *done.lock().await {
            let window = find_window_by_pid(pid).ok_or_else(|| UniversalSoftwareRunError::WindowCaptureFail("Failed to find subprocess window".into()))?;
            let window = capture_window(window)?;

            cmd.kill().await?;
            break window;
        }

        if start.elapsed().expect("Time went backwards") > timeout_duration {
            cmd.kill().await?;
            Err(UniversalSoftwareRunError::ChildTimeout(timeout_duration))?;
        }

        sleep(Duration::from_millis(100)).await;
    };

    Ok(window_bytes)
}

pub async fn run_universal_software_results(
    universal_software_batch_executable: &str,
    ply_input: Vec<u8>,
    timeout_duration: Duration,
) -> Result<String, Box<dyn std::error::Error>> {

    let dir = tempdir().map_err(|_| UniversalSoftwareRunError::TempDirCreationFailed)?;
    let input_ply = dir.path().join(Path::new("input.ply"));
    tokio::fs::write(&input_ply, ply_input).await.map_err(UniversalSoftwareRunError::from)?;
    let input_ply_path = input_ply.to_str().ok_or(UniversalSoftwareRunError::TempFilePathConversionFailed)?;

    let args = [
        "results",
        input_ply_path,
        "STEP_LANDMARK_DETECTION,CALC_VOL_SA"
    ];

    let mut cmd = Command::new(universal_software_batch_executable)
        .args(args)
        .stdout(Stdio::piped())
        .stdin(Stdio::piped())
        .spawn()?;

    let output = Arc::new(Mutex::new(None));

    let mut stdout_reader = BufReader::new(cmd.stdout.take().ok_or(UniversalSoftwareRunError::FailedToTakeSTDOUT)?);
    let mut stdout_lines = stdout_reader.lines();
    let output_copy = Arc::clone(&output);
    tokio::spawn(async move {
        while let Ok(Some(line)) = stdout_lines.next_line().await {
            const OUTPUT_START_SEQ: &str = "<OUTPUT>";
            const OUTPUT_END_SEQ: &str = "</OUTPUT>";
            let start = line.find(OUTPUT_START_SEQ);
            let end = line.find(OUTPUT_END_SEQ);
            if let (Some(start), Some(end)) = (start, end) && end > start {
                *output_copy.lock().await = Some(line[start + OUTPUT_START_SEQ.len()..end].to_string());
            }
        }
    });

    let start = SystemTime::now();

    loop {
        if let Some(output) = output.lock().await.take() {
            break Ok(output);
        }

        if start.elapsed().expect("Time went backwards") > timeout_duration {
            cmd.kill().await?;
            Err(UniversalSoftwareRunError::ChildTimeout(timeout_duration))?;
        }

        sleep(Duration::from_millis(100)).await;
    }
}