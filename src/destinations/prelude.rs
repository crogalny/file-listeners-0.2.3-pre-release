// src/destinations/prelude.rs

use crate::utils::ResolveError;
use async_trait::async_trait;
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DestinationError {
    #[error("Configuration error: {0}")]
    Config(String),
    #[error("File read error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Network error: {0}")]
    Network(#[from] reqwest::Error),
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("MSSQL driver error: {0}")]
    Mssql(#[from] tiberius::error::Error),
    #[error("CSV processing error: {0}")]
    Csv(#[from] csv::Error),
    #[error("API error: status {status} - {body}")]
    Api { status: u16, body: String },
    #[error("An unexpected error occurred: {0}")]
    Other(String),
}

impl From<ResolveError> for DestinationError {
    fn from(err: ResolveError) -> Self {
        DestinationError::Config(err.to_string())
    }
}

/// A trait for any destination that can handle a file.
#[async_trait]
pub trait Destination: Send + Sync {
    async fn handle_file(&self, file_path: &Path) -> Result<(), DestinationError>;
}