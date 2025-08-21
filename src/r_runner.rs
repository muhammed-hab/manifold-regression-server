use crate::demographics::{Demographics, Sex};
use std::fmt::{Display, Formatter};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::{tempdir, NamedTempFile, TempDir};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;
use uuid::Uuid;

#[derive(Debug)]
pub enum RunRError {
    /// Temporary directory could not be created
    TempDirCreationFailed,
    /// Temporary file path could not be converted to a string
    TempFilePathConversionFailed,
    /// STDOUT or STDERR could not be read after running R
    OutputReadFailed,
    /// The temporary file that the R program should have written to could not be read
    TempFileReadFailed,
    /// The R program did not output the specific message indicating success
    SuccessMessageNotFound {stdout: String, stderr: String},
    /// The R program did not exit with code 0. Code included if available
    ChildProcessFailed(Option<i32>),
    /// The R program failed to complete in the specified duration
    ChildTimeout(Duration),
}
impl Display for RunRError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            RunRError::TempDirCreationFailed => write!(f, "Failed to create the temporary directory"),
            RunRError::TempFilePathConversionFailed => write!(f, "Failed to convert temp file path"),
            RunRError::OutputReadFailed => write!(f, "Failed to read stdout or stderr"),
            RunRError::TempFileReadFailed => write!(f, "Failed to read temp file containing result"),
            RunRError::SuccessMessageNotFound { stdout, stderr } => write!(f, "R program exited successfully, but no success message was in output. stdout: {}\nstderr: {}", stdout, stderr),
            RunRError::ChildProcessFailed(code) => write!(f, "R program did not exit with code 0. Code: {:?}", code),
            RunRError::ChildTimeout(_) => write!(f, "R program failed to exit in the allotted time"),
        }
    }
}
impl std::error::Error for RunRError {}

pub async fn run_r_manifold_regression(r_script_path: &str,
                                       manifold_regression_path: &str,
                                       timeout_duration: Duration,
                                       demographics: Demographics) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let sex = if demographics.sex == Sex::Male { "male" } else { "female" };
    let age = demographics.age.to_string();
    let weight = demographics.weight.to_string();
    let height = demographics.height.to_string();
    let waist_circumference = demographics.waist_circumference.to_string();

    let dir = tempdir().map_err(|_| RunRError::TempDirCreationFailed)?;
    let mut file = dir.path().join(Path::new("result.ply"));
    let file_path = file.to_str().ok_or_else(|| RunRError::TempFilePathConversionFailed)?;

    let args = [
        manifold_regression_path, sex, &*age, &*weight, &*height, &*waist_circumference, file_path,
    ];
    let mut cmd = Command::new(r_script_path)
        .args(args)
        .stdout(Stdio::piped())
        .stdin(Stdio::piped())
        .spawn()?;

    /*let mut stdout = BufReader::new(cmd.stdout.take().expect("no stdout")).into_inner();
    let mut stderr = BufReader::new(cmd.stderr.take().expect("no stderr")).into_inner();*/

    /*let stdout = tokio::spawn(async move {
        let mut out = Vec::new();
        stdout.read_to_end(&mut out).await.map(|_| out)
    });

    let stderr = tokio::spawn(async move {
        let mut out = Vec::new();
        stderr.read_to_end(&mut out).await.map(|_| out)
    });

    match timeout(timeout_duration, cmd.wait()).await {
        Ok(status) => {
            match status {
                Ok(status) if status.success() => {
                    let stdout = stdout.await??;
                    let stderr = stderr.await??;

                    const START_PLY_SEQ: &[u8; 13] = b">>START_PLY<<";
                    const END_PLY_SEQ: &[u8; 11] = b">>END_PLY<<";

                    let start_ply = stdout.windows(START_PLY_SEQ.len()).position(|window| window == START_PLY_SEQ).map(|idx| idx + START_PLY_SEQ.len());
                    let end_ply = stdout.windows(END_PLY_SEQ.len()).position(|window| window == END_PLY_SEQ);

                    match (start_ply, end_ply) {
                        (Some(start_ply), Some(end_ply)) if end_ply > start_ply => {
                            Ok(stdout[start_ply..end_ply].to_vec())
                        },
                        _ => {
                            let stdout = String::from_utf8_lossy(&stdout);
                            let stderr = String::from_utf8_lossy(&stderr);
                            Err(RunRError(format!("Could not find ply in success output. STDOUT: {}\nSTDERR: {}", stdout, stderr)).into())
                        }
                    }
                },
                err_status => Err(RunRError(format!("Child failed with {:?}", err_status)).into())
            }
        },
        Err(_) => {
            let _ = cmd.kill().await;
            Err(RunRError(format!("Child failed to complete in {:?}", timeout_duration)).into())
        }
    }*/

    match timeout(timeout_duration, cmd.wait()).await {
        Ok(Ok(output)) if output.success() => {
            const SUCCESS_SEQ: &[u8; 15] = b">>PLY_SUCCESS<<";
            let mut stdout = vec![];
            cmd.stdout.take().unwrap().read_to_end(&mut stdout).await.map_err(|_| RunRError::OutputReadFailed)?;
            let success_msg = stdout.windows(SUCCESS_SEQ.len()).position(|window| window == SUCCESS_SEQ);

            match success_msg {
                Some(_) => {
                    let bytes = fs::read(&file).map_err(|_| RunRError::TempFileReadFailed)?;
                    Ok(bytes)
                },
                None => {
                    let mut stderr = vec![];
                    cmd.stderr.take().unwrap().read_to_end(&mut stderr).await.map_err(|_| RunRError::OutputReadFailed)?;
                    Err(RunRError::SuccessMessageNotFound {stderr: String::from_utf8_lossy(&stderr).to_string(), stdout: String::from_utf8_lossy(&stdout).to_string()}.into())
                }
            }
        }
        Ok(err_status) => Err(RunRError::ChildProcessFailed(err_status.ok().map(|e| e.code()).flatten()).into()),
        Err(_) => {
            let _ = cmd.kill().await;
            Err(RunRError::ChildTimeout(timeout_duration).into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_run_r_manifold_regression() {
        let rscript = std::env::var("RSCRIPT").expect("RSCRIPT env var not set");
        let manifold_script = std::env::var("MANIFOLD").expect("MANIFOLD env var not set");

        let result = run_r_manifold_regression(&rscript, &manifold_script, Duration::from_secs(30), Demographics {
            sex: Sex::Male,
            age: 20.,
            weight: 80.,
            height: 170.,
            waist_circumference: 70.,
        }).await.expect("Failed to run r_manifold_regression");

        let mut result_slice = &result[..];

        let parser = ply_rs::parser::Parser::<ply_rs::ply::DefaultElement>::new();
        parser.read_ply(&mut result_slice).expect("Failed to parse resulting ply file");
    }

    #[tokio::test]
    async fn test_timeout() {
        let rscript = std::env::var("RSCRIPT").expect("RSCRIPT env var not set");
        let manifold_script = std::env::var("MANIFOLD").expect("MANIFOLD env var not set");

        let result = run_r_manifold_regression(&rscript, &manifold_script, Duration::from_millis(3), Demographics {
            sex: Sex::Male,
            age: 20.,
            weight: 80.,
            height: 170.,
            waist_circumference: 70.,
        }).await.expect_err("Should have timed out");

        let r_err: RunRError = *result.downcast().expect("Is not proper error type for timeout");

        assert!(matches!(r_err, RunRError::ChildTimeout(_)));
    }

}