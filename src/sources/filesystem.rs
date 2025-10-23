// src/sources/filesystem.rs

use super::prelude::{Source, SourceError};
use async_trait::async_trait;
use glob::{glob, Pattern};
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::fs;
use tokio::sync::mpsc::Sender;
use tokio::time::sleep;

pub struct FileSystemSource {
    path: PathBuf,
    glob_filter: Option<Pattern>,
}

impl FileSystemSource {
    pub fn new(path: PathBuf, glob_filter: Option<String>) -> Result<Self, SourceError> {
        let glob_pattern = glob_filter
            .map(|f| Pattern::new(&f).map_err(|e| SourceError::Config(e.to_string())))
            .transpose()?;

        Ok(Self {
            path,
            glob_filter: glob_pattern,
        })
    }
}

/// Waits for a file to be unlocked by attempting to open it with write access.
/// Uses exponential backoff for retries.
async fn wait_for_file_unlock(path: &Path) -> bool {
    const MAX_ATTEMPTS: u32 = 10;
    let mut delay = Duration::from_millis(500);

    for attempt in 1..=MAX_ATTEMPTS {
        match fs::OpenOptions::new().write(true).open(path).await {
            Ok(_) => {
                println!(
                    "File {:?} is unlocked.",
                    path.file_name().unwrap_or_default()
                );
                return true;
            }
            Err(e) => {
                // If the file is not found, it was likely deleted after being detected.
                // This is a permanent failure for this path, so we abort immediately.
                if e.kind() == std::io::ErrorKind::NotFound {
                    eprintln!(
                        "File {:?} not found while waiting for unlock. It may have been moved or deleted.",
                        path.file_name().unwrap_or_default()
                    );
                    return false;
                }

                // For any other I/O error, we assume it might be a transient lock or permissions issue
                // and retry after a delay.
                if attempt < MAX_ATTEMPTS {
                    println!(
                        "File {:?} is not ready ({:?}). Retrying in {:?}... (Attempt {}/{})",
                        path.file_name().unwrap_or_default(),
                        e.kind(),
                        delay,
                        attempt,
                        MAX_ATTEMPTS
                    );
                    sleep(delay).await;
                    delay *= 2;
                } else {
                    // All retry attempts have been exhausted.
                    eprintln!(
                        "Error opening file {:?} after {} attempts: {}. Aborting check.",
                        path.file_name().unwrap_or_default(),
                        MAX_ATTEMPTS,
                        e
                    );
                    return false;
                }
            }
        }
    }

    eprintln!(
        "File {:?} remained locked after {} attempts.",
        path.file_name().unwrap_or_default(),
        MAX_ATTEMPTS
    );
    false
}

/// Scans a directory for existing files using a glob pattern and sends them for processing.
async fn scan_and_process_existing_files(
    path: &Path,
    glob_filter: &Option<Pattern>,
    tx: &Sender<PathBuf>,
) -> Result<(), SourceError> {
    println!("[{path:?}] Scanning for existing files at startup...");

    let pattern_str = glob_filter.as_ref().map(|p| p.as_str()).unwrap_or("*");
    let pattern_path = Path::new(pattern_str);
    let full_pattern = if pattern_path.is_absolute() {
        pattern_path.to_path_buf()
    } else {
        path.join(pattern_path)
    };

    let full_pattern_str = full_pattern.to_str().ok_or_else(|| {
        SourceError::Config(format!("Invalid path for glob scan: {full_pattern:?}"))
    })?;
    let pattern_for_task = full_pattern_str.to_string();
    let found_paths = tokio::task::spawn_blocking(move || {
        glob(&pattern_for_task)
            .map(|paths| paths.filter_map(Result::ok).collect::<Vec<_>>())
            .map_err(|e| SourceError::Config(format!("Invalid glob pattern during scan: {e}")))
    })
    .await
    .map_err(|e| SourceError::Other(format!("Failed to execute glob scan task: {e}")))??;
    for file_path in found_paths {
        if file_path.is_file() {
            println!(
                "Found existing file to process: {:?}",
                file_path.file_name().unwrap_or_default()
            );

            let tx_clone = tx.clone();
            tokio::spawn(async move {
                if wait_for_file_unlock(&file_path).await {
                    if let Err(e) = tx_clone.send(file_path).await {
                        eprintln!("Failed to queue existing file for processing: {e}");
                    }
                }
            });
        }
    }
    println!("[{path:?}] Initial scan complete.");
    Ok(())
}

#[async_trait]
impl Source for FileSystemSource {
    async fn watch(&self, tx: Sender<PathBuf>) -> Result<(), SourceError> {
        fs::create_dir_all(&self.path)
            .await
            .map_err(|e| SourceError::Other(format!("Could not create source directory: {e}")))?;

        // Perform the initial scan for existing files before starting the watcher.
        scan_and_process_existing_files(&self.path, &self.glob_filter, &tx).await?;

        println!("Watching directory: {:?}", self.path);

        let (watcher_tx, mut watcher_rx) = tokio::sync::mpsc::channel(100);

        let mut watcher = RecommendedWatcher::new(
            move |res| {
                if let Ok(event) = res {
                    watcher_tx.blocking_send(event).ok();
                }
            },
            Config::default(),
        )?;

        watcher.watch(&self.path, RecursiveMode::NonRecursive)?;

        while let Some(event) = watcher_rx.recv().await {
            if let Event {
                kind: notify::EventKind::Create(_),
                paths,
                ..
            } = event
            {
                for path in paths {
                    if path.is_file() {
                        // Apply glob filter if it exists
                        if let Some(pattern) = &self.glob_filter {
                            if !pattern.matches_path(&path) {
                                continue;
                            }
                        }

                        let tx_clone = tx.clone();
                        // Spawn a dedicated task to wait for this specific file to be unlocked.
                        // This prevents blocking the main watch loop.
                        tokio::spawn(async move {
                            if wait_for_file_unlock(&path).await {
                                if let Err(e) = tx_clone.send(path).await {
                                    eprintln!("Failed to send file path for processing: {e}");
                                }
                            }
                        });
                    }
                }
            }
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use tempfile::tempdir;
    use tokio::sync::mpsc;
    use tokio::time::{self, Duration, timeout};
    // Helper function to create a dummy file for tests
    fn create_dummy_file(dir: &Path, name: &str) {
        let file_path = dir.join(name);
        let mut file = File::create(file_path).unwrap();
        writeln!(file, "dummy content").unwrap();
    }

    #[tokio::test]
    async fn test_scan_and_process_with_glob_filter() {
        // Setup: Create a temporary directory with files that both match and don't match the glob pattern.
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        create_dummy_file(path, "test1.log");
        create_dummy_file(path, "test2.log");
        create_dummy_file(path, "test3.txt");

        let glob_filter = Some(Pattern::new("*.log").unwrap());
        let (tx, mut rx) = mpsc::channel(10);

        // Execution: Run the function to be tested.
        scan_and_process_existing_files(path, &glob_filter, &tx)
            .await
            .unwrap();

        // Assertion: Verify that only the files matching the glob pattern were sent through the channel.
        let mut received_paths = Vec::new();
        // Use a timeout to ensure the test doesn't hang.
        let _ = time::timeout(Duration::from_secs(2), async {
            while let Some(path) = rx.recv().await {
                received_paths.push(path);
            }
        })
        .await;
        
        received_paths.sort();

        assert_eq!(received_paths.len(), 2, "Should have received two .log files");
        assert!(received_paths[0].ends_with("test1.log"));
        assert!(received_paths[1].ends_with("test2.log"));
    }

    #[tokio::test]
    async fn test_scan_and_process_no_glob_filter() {
        // Setup: Create files and a subdirectory. No glob filter is used.
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        create_dummy_file(path, "file_a");
        create_dummy_file(path, "file_b.log");
        
        let sub_dir = path.join("subdir");
        fs::create_dir(&sub_dir).await.unwrap();
        create_dummy_file(&sub_dir, "sub_file.txt"); // This should be ignored.

        let glob_filter = None;
        let (tx, mut rx) = mpsc::channel(10);

        // Execution
        scan_and_process_existing_files(path, &glob_filter, &tx)
            .await
            .unwrap();

        // Assertion: Verify all files in the root directory are processed, but not in subdirectories.
        let mut received_paths = Vec::new();
        let _ = time::timeout(Duration::from_secs(2), async {
            while let Some(path) = rx.recv().await {
                received_paths.push(path);
            }
        }).await;
        
        assert_eq!(received_paths.len(), 2, "Should have received all files from the root directory");
        assert!(!received_paths.iter().any(|p| p.ends_with("sub_file.txt")), "Should not find files in subdirectories");
    }

    #[tokio::test]
    async fn test_scan_and_process_empty_directory() {
        // Setup: Create an empty directory.
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let glob_filter = None;
        let (tx, mut rx) = mpsc::channel(10);

        // Execution
        scan_and_process_existing_files(path, &glob_filter, &tx)
            .await
            .unwrap();

        // Assertion: Verify that no files are sent through the channel.
        let result = time::timeout(Duration::from_millis(100), rx.recv()).await;
        assert!(result.is_err(), "Should not receive any files from an empty directory");
    }
    
    // Helper function to set file readonly attribute
    async fn set_readonly(path: &Path, readonly: bool) {
        let mut perms = fs::metadata(path).await.unwrap().permissions();
        perms.set_readonly(readonly);
        fs::set_permissions(path, perms).await.unwrap();
    }

    #[tokio::test]
    async fn test_scan_and_process_waits_for_locked_file() {
        // 1. Setup a temporary directory and channel.
        let dir = tempdir().unwrap();
        let file_path = dir.path().join("test_file.txt");
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);

        // 2. Create the file and immediately make it read-only. This is our "lock".
        File::create(&file_path).unwrap();
        set_readonly(&file_path, true).await;
        println!("Test: File created and set to read-only.");

        // 3. Spawn the function we are testing in a separate task.
        // This allows the test to continue its execution and "unlock" the file later.
        let dir_path_clone = dir.path().to_path_buf();
        let scan_task = tokio::spawn(async move {
            scan_and_process_existing_files(&dir_path_clone, &None, &tx).await
        });

        // 4. Give the scanner task a moment to start and attempt to open the read-only file.
        // This is crucial to ensure it enters the retry loop.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // 5. Make the file writable again. This is our "unlock".
        println!("Test: Setting file back to writable.");
        set_readonly(&file_path, false).await;

        // 6. Assert that we receive the file path within a reasonable timeout.
        // The timeout proves the function waited correctly.
        match timeout(Duration::from_secs(5), rx.recv()).await {
            Ok(Some(received_path)) => {
                assert_eq!(received_path, file_path);
            }
            Ok(None) => panic!("Channel closed unexpectedly."),
            Err(_) => panic!("Test timed out waiting for the file path. The unlock/retry mechanism failed."),
        }

        // Ensure the spawned task completes successfully.
        scan_task.await.unwrap().unwrap();
    }
}