// src/destinations/mssql/csv_processing.rs

use super::super::prelude::DestinationError;
use super::MssqlDestination;
use super::types::{DataSource, MssqlTableMappingInternal};
use crate::utils::prepare_csv_content;
use chrono::Utc;
use csv::{ReaderBuilder, StringRecord};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::fs as async_fs;

/// Finds the appropriate table mapping for a given file path by checking against glob patterns.
pub fn find_mapping_for_file<'a>(
    table_mappings: &'a [MssqlTableMappingInternal],
    file_path: &Path,
) -> Option<&'a MssqlTableMappingInternal> {
    if let Some(file_name) = file_path.file_name().and_then(|n| n.to_str()) {
        for mapping in table_mappings {
            if mapping.pattern.matches(file_name) {
                return Some(mapping);
            }
        }
    }
    None
}

/// Determines the target table's settings (name, header presence, delimiter)
/// by first checking file-specific mappings, then falling back to defaults.
pub fn get_effective_table_settings<'a>(
    dest: &'a MssqlDestination,
    file_path: &Path,
) -> (
    &'a str,
    bool,
    &'a str,
    Option<&'a MssqlTableMappingInternal>,
) {
    let mapping = find_mapping_for_file(&dest.table_mappings, file_path);
    if let Some(m) = mapping {
        (&m.table_name, m.has_header, &m.delimiter, Some(m))
    } else {
        (
            &dest.default_table,
            dest.default_has_header,
            &dest.default_delimiter,
            None,
        )
    }
}

/// Generates additional columns and their values based on filename regex capture groups
/// and an "as-of" timestamp configuration.
pub fn get_extra_columns_for_file(
    file_path: &Path,
    mapping: &MssqlTableMappingInternal,
) -> Result<(Vec<String>, Vec<String>), DestinationError> {
    let mut extra_columns = Vec::new();
    let mut extra_values = Vec::new();
    let file_name = file_path.file_name().and_then(|n| n.to_str()).unwrap_or("");

    if let Some((regex, columns)) = &mapping.filename_regex {
        if let Some(captures) = regex.captures(file_name) {
            if columns.len() != captures.len() - 1 {
                return Err(DestinationError::Config(format!(
                    "Regex for glob '{}' requires {} capture groups, but found {}. File: {}",
                    mapping.pattern.as_str(),
                    columns.len(),
                    captures.len() - 1,
                    file_name
                )));
            }
            for (i, col_name) in columns.iter().enumerate() {
                let value = captures.get(i + 1).map_or("", |m| m.as_str()).to_string();
                extra_columns.push(col_name.clone());
                extra_values.push(value);
            }
        } else {
            println!(
                "[MSSQL] Warning: Regex for glob '{}' did not match filename '{}'.",
                mapping.pattern.as_str(),
                file_name
            );
        }
    }

    if let Some(as_of_config) = &mapping.as_of_column {
        let now = Utc::now();
        let timestamp_str = match as_of_config.format {
            crate::config::AsOfFormat::Date => now.format("%Y-%m-%d").to_string(),
            crate::config::AsOfFormat::Datetime => now.format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
        };
        extra_columns.push(as_of_config.name.clone());
        extra_values.push(timestamp_str);
    }

    Ok((extra_columns, extra_values))
}

/// Reads the content of a CSV file and parses it, handling custom delimiters.
pub async fn parse_csv_file_content(
    file_path: &Path,
    has_header: bool,
    delimiter: &str,
) -> Result<(StringRecord, Vec<Vec<Option<String>>>), DestinationError> {
    let file_content = async_fs::read_to_string(file_path).await?;
    let (content_to_parse, delimiter_byte) = prepare_csv_content(file_content, delimiter)
        .map_err(|err| DestinationError::Config(err.to_string()))?;

    let mut rdr = ReaderBuilder::new()
        .has_headers(has_header)
        .delimiter(delimiter_byte)
        .from_reader(content_to_parse.as_bytes());

    let headers = rdr.headers()?.clone();
    let records = rdr
        .records()
        .map(|result| {
            result.map(|record| {
                record
                    .iter()
                    .map(|field| {
                        if field.is_empty() {
                            None
                        } else {
                            Some(field.to_string())
                        }
                    })
                    .collect()
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((headers, records))
}

/// Constructs the insertion plan by mapping CSV headers and generated extra columns
/// to the columns available in the database table.
#[allow(clippy::too_many_arguments)]
pub fn build_insertion_plan(
    csv_headers: &StringRecord,
    db_columns_in_order: &[String],
    db_cols_set: &HashSet<String>,
    extra_cols_from_file: &[String],
    extra_vals_from_file: &[String],
    file_name_display: &Path,
    table_name: &str,
) -> Result<Vec<(String, DataSource)>, DestinationError> {
    let csv_header_map: HashMap<&str, usize> = csv_headers
        .iter()
        .enumerate()
        .map(|(i, h)| (h, i))
        .collect();

    let mut columns_and_sources: Vec<(String, DataSource)> = Vec::new();
    let mut inserted_cols_set: HashSet<String> = HashSet::new();

    for db_col in db_columns_in_order {
        if let Some(&csv_index) = csv_header_map.get(db_col.as_str()) {
            columns_and_sources.push((db_col.clone(), DataSource::Csv(csv_index)));
            inserted_cols_set.insert(db_col.clone());
        }
    }

    for (i, extra_col_name) in extra_cols_from_file.iter().enumerate() {
        if db_cols_set.contains(extra_col_name) && !inserted_cols_set.contains(extra_col_name) {
            let value = extra_vals_from_file[i].clone();
            columns_and_sources.push((extra_col_name.clone(), DataSource::Static(value)));
            inserted_cols_set.insert(extra_col_name.clone());
        } else if !db_cols_set.contains(extra_col_name) {
            println!(
                "[MSSQL] Warning: Extra column '{extra_col_name}' from config is not in destination table '{table_name}'."
            );
        }
    }

    if columns_and_sources.is_empty() {
        return Err(DestinationError::Config(format!(
            "No matching columns found between the CSV file {:?}, config, and the database table '{}'.",
            file_name_display.file_name().unwrap_or_default(),
            table_name
        )));
    }
    Ok(columns_and_sources)
}