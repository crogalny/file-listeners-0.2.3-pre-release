// src/config.rs

use serde::Deserialize;
use std::collections::HashMap;
use std::path::PathBuf;

// New struct for filename regex extraction configuration
#[derive(Debug, Deserialize, Clone)]
pub struct FilenameRegexMapping {
    pub regex: String,
    pub columns: Vec<String>,
}

// New enum for as_of column format
#[derive(Debug, Deserialize, Clone, Default)]
#[serde(rename_all = "lowercase")]
pub enum AsOfFormat {
    Date,
    #[default]
    Datetime,
}

// New struct for as_of column configuration
#[derive(Debug, Deserialize, Clone)]
pub struct AsOfColumn {
    #[serde(default = "default_as_of_name")]
    pub name: String,
    #[serde(default)] // Defaults to AsOfFormat::Datetime
    pub format: AsOfFormat,
}

// Function to provide the default name for the as_of column.
fn default_as_of_name() -> String {
    "as_of".to_string()
}

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    #[serde(rename = "pipeline")]
    pub pipelines: Vec<PipelineConfig>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct SharePointMetadataMapping {
    pub glob: String,
    #[serde(default)]
    pub fields: HashMap<String, String>,
    #[serde(default)]
    pub filename_regex: Option<FilenameRegexMapping>,
}

// New struct for filename-based metadata rules.
#[derive(Debug, Deserialize, Clone)]
pub struct SharePointMetadataRule {
    pub contains: String,
    pub fields: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct PipelineConfig {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub source: SourceConfig,
    pub destination: DestinationConfig,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum SourceConfig {
    FileSystem {
        path: PathBuf,
        errors_dir: PathBuf,
        #[serde(default)]
        glob_filter: Option<String>,
    },
}

#[derive(Debug, Deserialize, Clone)]
pub struct MssqlTableMapping {
    pub glob: String,
    pub table_name: String,
    #[serde(default = "default_true")]
    pub has_header: bool,
    pub delimiter: Option<String>,
    // New optional fields for filename extraction, truncate before insert, and as_of column
    #[serde(default)]
    pub truncate_before_insert: bool,
    #[serde(default)]
    pub filename_regex: Option<FilenameRegexMapping>,
    #[serde(default)]
    pub as_of_column: Option<AsOfColumn>,
}

// New struct to group related connection fields.
#[derive(Debug, Deserialize)]
pub struct MssqlConnectionDetails {
    pub server: String,
    pub database: String,
    pub login: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum DestinationConfig {
    SharePoint {
        tenant_id: String,
        client_id: String,
        client_secret: String,
        drive_id: String,
        target_folder: String,
        #[serde(default, rename = "metadata")]
        metadata_mappings: Vec<SharePointMetadataMapping>,
        // New field for configurable metadata rules based on filename contents.
        #[serde(default, rename = "metadata_rules")]
        metadata_rules: Vec<SharePointMetadataRule>,
    },
    SQLite {
        db_path: PathBuf,
        table_name: String,
        #[serde(default = "default_delimiter")]
        delimiter: String,
    },
    Mssql {
        #[serde(flatten)]
        connection: MssqlConnectionDetails,
        table_mappings: Vec<MssqlTableMapping>,
        default_table: String,
        #[serde(default = "default_true")]
        default_has_header: bool,
        #[serde(default = "default_delimiter")]
        default_delimiter: String,
    },
}

fn default_true() -> bool {
    true
}

fn default_delimiter() -> String {
    ",".to_string()
}