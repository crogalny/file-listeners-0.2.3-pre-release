// src/pipeline.rs

use crate::destinations::prelude::{Destination, DestinationError};
use crate::sources::prelude::{Source, SourceError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs;
use tokio::sync::mpsc;

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("Source error in pipeline: {0}")]
    Source(#[from] SourceError),
    #[error("Destination error in pipeline: {0}")]
    Destination(#[from] DestinationError),
    #[error("File system error in pipeline: {0}")]
    Io(#[from] std::io::Error),
}

/// Runs a single pipeline, connecting one source to one destination.
pub async fn run(
    name: String,
    source: Arc<dyn Source>,
    destination: Arc<dyn Destination>,
    errors_dir: PathBuf,
) {
    println!("[{name}] Pipeline starting...");
    if let Err(e) = fs::create_dir_all(&errors_dir).await {
        eprintln!(
            "[{name}] CRITICAL: Could not create error directory {errors_dir:?}: {e}"
        );
        return;
    }

    let (tx, mut rx) = mpsc::channel(100);
    let source_name = name.clone();
    tokio::spawn(async move {
        if let Err(e) = source.watch(tx).await {
            eprintln!("[{source_name}] Source watcher failed: {e}");
        }
    });
    while let Some(file_path) = rx.recv().await {
        println!(
            "[{}] Processing file: {:?}",
            name,
            file_path.file_name().unwrap_or_default()
        );
        let dest = destination.clone();
        let pipeline_name = name.clone();
        let errors_path = errors_dir.clone();

        tokio::spawn(async move {
            match dest.handle_file(&file_path).await {
                Ok(_) => {
                    if let Err(e) = fs::remove_file(&file_path).await {
                        eprintln!(
                            "[{pipeline_name}] Failed to delete processed file {file_path:?}: {e}"
                        );
                    } else {
                        println!(
                            "[{}] Successfully processed and deleted {:?}",
                            pipeline_name,
                            file_path.file_name().unwrap_or_default()
                        );
                    }
                }
                Err(e) => {
                    eprintln!(
                        "[{}] Error processing file {:?}: {}",
                        pipeline_name,
                        file_path.file_name().unwrap_or_default(),
                        e
                    );
                    move_to_errors_folder(&pipeline_name, &file_path, &errors_path).await;
                }
            }
        });
    }
}

async fn move_to_errors_folder(pipeline_name: &str, file_path: &Path, errors_dir: &Path) {
    if let Some(file_name) = file_path.file_name() {
        let dest_path = errors_dir.join(file_name);
        eprintln!(
            "[{pipeline_name}] Moving failed file {file_name:?} to {errors_dir:?}"
        );
        if let Err(e) = fs::rename(file_path, &dest_path).await {
            eprintln!(
                "[{pipeline_name}] CRITICAL: Failed to move file {file_name:?} to error directory: {e}"
            );
        }
    }
}