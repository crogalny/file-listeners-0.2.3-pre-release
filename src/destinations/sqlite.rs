// src/destinations/sqlite.rs

use super::prelude::{Destination, DestinationError};
use crate::utils::prepare_csv_content;
use async_trait::async_trait;
use csv::ReaderBuilder;
use rusqlite::Connection;
use std::path::{Path, PathBuf};
use tokio::fs as async_fs;
use tokio::task;

pub struct SQLiteDestination {
    db_path: PathBuf,
    table_name: String,
    delimiter: String,
}

/// This function contains all synchronous database logic. It's designed to be
/// run within `tokio::task::spawn_blocking`.
fn insert_records_sync(
    db_path: PathBuf,
    table_name: String,
    delimiter: String,
    file_content: String,
) -> Result<usize, DestinationError> {
    // 1. Establish connection and transaction inside the synchronous context.
    let mut conn = Connection::open(db_path)?;
    let tx = conn.transaction()?;

    // 2. Prepare the content for parsing using the shared utility.
    let (content_to_parse, delimiter_byte) = prepare_csv_content(file_content, &delimiter)
        .map_err(|err| DestinationError::Config(err.to_string()))?;

    // 3. Create the CSV reader from the prepared in-memory content.
    let mut rdr = ReaderBuilder::new()
        .has_headers(true)
        .delimiter(delimiter_byte)
        .from_reader(content_to_parse.as_bytes());

    // 4. Prepare the SQL statement and insert records in a loop.
    let mut stmt = tx.prepare(&format!(
        "INSERT OR IGNORE INTO {table_name} (name, email, phone) VALUES (?1, ?2, ?3)"
    ))?;

    let mut count = 0;
    for result in rdr.records() {
        let record = result?;
        // This assumes a fixed 3-column structure and handles the clippy warning.
        if record.len() >= 3 && stmt.execute((&record[0], &record[1], &record[2]))? > 0 {
            count += 1;
        }
    }
    drop(stmt);

    // 5. Commit the transaction.
    tx.commit()?;

    Ok(count)
}

impl SQLiteDestination {
    pub fn new(
        db_path: PathBuf,
        table_name: String,
        delimiter: String,
    ) -> Result<Self, DestinationError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Open and close a connection just to initialize the database table.
        let conn = Connection::open(&db_path)?;
        conn.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS {table_name} (
                    id    INTEGER PRIMARY KEY,
                    name  TEXT NOT NULL,
                    email TEXT NOT NULL UNIQUE,
                    phone TEXT
                )"
            ),
            [],
        )?;
        Ok(Self {
            db_path,
            table_name,
            delimiter,
        })
    }
}

#[async_trait]
impl Destination for SQLiteDestination {
    async fn handle_file(&self, file_path: &Path) -> Result<(), DestinationError> {
        // First, perform any async operations, like reading the file.
        let file_content = async_fs::read_to_string(file_path).await?;

        // Clone the necessary data to move into the blocking task.
        let db_path = self.db_path.clone();
        let table_name = self.table_name.clone();
        let delimiter = self.delimiter.clone();

        // Move all synchronous, blocking database operations to a dedicated thread.
        let count = task::spawn_blocking(move || {
            insert_records_sync(db_path, table_name, delimiter, file_content)
        })
        .await
        .map_err(|e| DestinationError::Other(format!("Task join error: {e}")))??; // Unwrap JoinError then the inner Result

        println!(
            "[SQLite] Successfully inserted {} new records from {:?}.",
            count,
            file_path.file_name().unwrap_or_default()
        );

        Ok(())
    }
}
