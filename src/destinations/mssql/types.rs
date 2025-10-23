// src/destinations/mssql/types.rs

use crate::config::AsOfColumn;
use glob::Pattern;
use regex::Regex;

/// Internal representation of an MSSQL table mapping, optimized for use within the destination.
pub struct MssqlTableMappingInternal {
    pub pattern: Pattern,
    pub table_name: String,
    pub has_header: bool,
    pub delimiter: String,
    pub truncate_before_insert: bool,
    pub filename_regex: Option<(Regex, Vec<String>)>,
    pub as_of_column: Option<AsOfColumn>,
}

/// Defines where a column's data comes from for the insert.
pub enum DataSource {
    /// Data comes from a column in the CSV file, specified by its index.
    Csv(usize),
    /// Data is a static value, derived from the filename or a timestamp.
    Static(String),
}