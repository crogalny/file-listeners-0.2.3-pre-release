// src/sources/prelude.rs

use async_trait::async_trait;
use std::path::PathBuf;
use tokio::sync::mpsc::Sender;

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("Configuration error: {0}")]
    Config(String),
    #[error("Failed to start watcher: {0}")]
    Watcher(#[from] notify::Error),
    #[error("An unexpected error occurred: {0}")]
    Other(String),
}

/// A trait for any source that can watch for files.
#[async_trait]
pub trait Source: Send + Sync {
    async fn watch(&self, tx: Sender<PathBuf>) -> Result<(), SourceError>;
}