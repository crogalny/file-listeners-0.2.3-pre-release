// src/main.rs

mod config;
mod destinations;
mod pipeline;
mod sources;
mod utils;

use clap::Parser;
use config::{AppConfig, DestinationConfig, SourceConfig};
use destinations::mssql::MssqlDestination;
use destinations::prelude::Destination;
use destinations::{sharepoint::SharePointDestination, sqlite::SQLiteDestination};
use futures::future::join_all;
use sources::filesystem::FileSystemSource;
use sources::prelude::Source;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

/// A modular listener application for processing files from various sources to various destinations.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[arg(long, short, value_name = "FILE_PATH", default_value = "config.toml")]
    config_file: PathBuf,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    match dotenvy::dotenv() {
        Ok(path) => println!("Loaded .env file from: {path:?}"),
        Err(e) => {
            println!("Could not load .env file, relying on system environment. Error: {e}")
        }
    }

    println!("Starting modular listener application...");
    println!("Using configuration from: {:?}", cli.config_file);

    let config_str = fs::read_to_string(&cli.config_file)
        .unwrap_or_else(|e| panic!("Failed to read config file at {:?}: {}", cli.config_file, e));

    let app_config: AppConfig = toml::from_str(&config_str)
        .unwrap_or_else(|e| panic!("Failed to parse config file at {:?}: {}", cli.config_file, e));

    let mut pipeline_handles = vec![];

    for pipeline_config in app_config.pipelines {
        if !pipeline_config.enabled {
            println!("[{}] Pipeline is disabled, skipping.", pipeline_config.name);
            continue;
        }

        let pipeline_name = pipeline_config.name.clone();

        let (source, errors_dir): (Arc<dyn Source>, _) = match pipeline_config.source {
            SourceConfig::FileSystem {
                path,
                errors_dir,
                glob_filter,
            } => {
                let fs_source =
                    FileSystemSource::new(path, glob_filter).expect("Failed to create FS source");
                (Arc::new(fs_source), errors_dir)
            }
        };

        let destination: Arc<dyn Destination> = match pipeline_config.destination {
            DestinationConfig::SharePoint {
                tenant_id,
                client_id,
                client_secret,
                drive_id,
                target_folder,
                metadata_mappings,
                metadata_rules,
            } => {
                let sp_dest = SharePointDestination::new(
                    &tenant_id,
                    &client_id,
                    &client_secret,
                    &drive_id,
                    target_folder,
                    metadata_mappings,
                    metadata_rules,
                )
                .await
                .expect("Failed to create SharePoint destination");
                Arc::new(sp_dest)
            }
            DestinationConfig::SQLite {
                db_path,
                table_name,
                delimiter,
            } => {
                let sqlite_dest = SQLiteDestination::new(db_path, table_name, delimiter)
                    .expect("Failed to create SQLite destination");
                Arc::new(sqlite_dest)
            }
            DestinationConfig::Mssql {
                connection,
                table_mappings,
                default_table,
                default_has_header,
                default_delimiter,
            } => {
                let mssql_dest = MssqlDestination::new(
                    &connection,
                    table_mappings,
                    default_table,
                    default_has_header,
                    default_delimiter,
                )
                .expect("Failed to create MSSQL destination");
                Arc::new(mssql_dest)
            }
        };

        let handle = tokio::spawn(async move {
            pipeline::run(pipeline_name, source, destination, errors_dir).await;
        });
        pipeline_handles.push(handle);
    }

    if pipeline_handles.is_empty() {
        println!("No enabled pipelines found. Exiting.");
    } else {
        println!("{} pipelines are now running.", pipeline_handles.len());
        join_all(pipeline_handles).await;
    }
}