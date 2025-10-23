// src/destinations/mssql/mod.rs

use super::prelude::{Destination, DestinationError};
use crate::config::{MssqlConnectionDetails, MssqlTableMapping};
use crate::utils::resolve_value;
use async_trait::async_trait;
use std::path::Path;
use tiberius::{AuthMethod, Config};

use csv_processing::{
    build_insertion_plan, get_effective_table_settings, get_extra_columns_for_file,
    parse_csv_file_content,
};
use db::{connect, execute_insert_batches, fetch_table_schema};
use types::MssqlTableMappingInternal;

mod csv_processing;
mod db;
mod types;

/// Main struct for the MSSQL destination, holding configuration and table mappings.
pub struct MssqlDestination {
    config: Config,
    table_mappings: Vec<MssqlTableMappingInternal>,
    default_table: String,
    default_has_header: bool,
    default_delimiter: String,
}

impl MssqlDestination {
    /// Creates a new `MssqlDestination` instance, configuring it with connection details
    /// and file-to-table mappings.
    pub fn new(
        connection: &MssqlConnectionDetails,
        table_mappings: Vec<MssqlTableMapping>,
        default_table: String,
        default_has_header: bool,
        default_delimiter: String,
    ) -> Result<Self, DestinationError> {
        let mut config = Config::new();

        config.host(resolve_value(&connection.server)?);
        config.database(resolve_value(&connection.database)?);
        config.authentication(AuthMethod::sql_server(
            resolve_value(&connection.login)?,
            resolve_value(&connection.password)?,
        ));
        config.trust_cert();

        let internal_mappings = table_mappings
            .into_iter()
            .map(|mapping| {
                let pattern = glob::Pattern::new(&mapping.glob).map_err(|e| {
                    DestinationError::Config(format!(
                        "Invalid glob pattern '{}': {}",
                        mapping.glob, e
                    ))
                })?;

                let filename_regex = if let Some(fm) = mapping.filename_regex {
                    let re = regex::Regex::new(&fm.regex).map_err(|e| {
                        DestinationError::Config(format!("Invalid regex '{}': {}", fm.regex, e))
                    })?;
                    Some((re, fm.columns))
                } else {
                    None
                };

                Ok(MssqlTableMappingInternal {
                    pattern,
                    table_name: mapping.table_name,
                    has_header: mapping.has_header,
                    delimiter: mapping
                        .delimiter
                        .unwrap_or_else(|| default_delimiter.clone()),
                    filename_regex,
                    as_of_column: mapping.as_of_column,
                    truncate_before_insert: mapping.truncate_before_insert,
                })
            })
            .collect::<Result<Vec<_>, DestinationError>>()?;

        Ok(Self {
            config,
            table_mappings: internal_mappings,
            default_table,
            default_has_header,
            default_delimiter,
        })
    }
}

#[async_trait]
impl Destination for MssqlDestination {
    /// Handles the processing of a single file, from parsing to database insertion.
    async fn handle_file(&self, file_path: &Path) -> Result<(), DestinationError> {
        let file_name_display = file_path.file_name().unwrap_or_default();

        let (table_name, has_header, delimiter, mapping) =
            get_effective_table_settings(self, file_path);

        if !has_header {
            return Err(DestinationError::Config(
                "Headerless files are not supported, as headers are required for column mapping."
                    .to_string(),
            ));
        }

        let mut client = connect(&self.config).await?;

        // --- PRE-INSERT OPERATIONS ---

        // transactions were not working due to a weird @@TRANCOUNT mismatch
        // talked to matt and it is fine to not have a transaction
        // if truncate works but insert fails, no data is deleted and its moved to errors dir
        if let Some(m) = mapping {
            if m.truncate_before_insert {
                println!("[MSSQL] Truncating table '{table_name}'.");
                let truncate_sql = format!("TRUNCATE TABLE [{table_name}]");
                client.execute(truncate_sql, &[]).await?;
            }
        }

        // --- INSERT OPERATION ---
        let (db_columns_in_order, db_cols_set, db_column_types) =
            fetch_table_schema(&mut client, table_name).await?;

        let (csv_headers, all_records) =
            parse_csv_file_content(file_path, has_header, delimiter).await?;

        if all_records.is_empty() {
            println!("[MSSQL] File {file_name_display:?} is empty. Nothing to insert.");
            client.close().await?;
            return Ok(());
        }

        let (extra_cols_from_file, extra_vals_from_file) = if let Some(m) = mapping {
            get_extra_columns_for_file(file_path, m)?
        } else {
            (Vec::new(), Vec::new())
        };

        let columns_and_sources = build_insertion_plan(
            &csv_headers,
            &db_columns_in_order,
            &db_cols_set,
            &extra_cols_from_file,
            &extra_vals_from_file,
            file_path,
            table_name,
        )?;

        let final_columns_to_insert: Vec<String> = columns_and_sources
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        println!(
            "[MSSQL] Inserting {} records from {:?} into table '{}' using columns: {:?}",
            all_records.len(),
            file_name_display,
            table_name,
            final_columns_to_insert
        );

        execute_insert_batches(
            &mut client,
            &all_records,
            &columns_and_sources,
            &db_column_types,
            &final_columns_to_insert,
            table_name,
            file_path,
        )
        .await?;

        client.close().await?;
        Ok(())
    }
}
