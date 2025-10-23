// src/utils.rs
use std::env;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ResolveError {
    #[error("Missing environment variable '{var}': {err}")]
    MissingEnvVar {
        var: String,
        err: std::env::VarError,
    },
}

/// Resolves a value that can either be a literal string
/// or an environment variable prefixed with '$'.
pub fn resolve_value(value_or_env_var: &str) -> Result<String, ResolveError> {
    if let Some(env_var_name) = value_or_env_var.strip_prefix('$') {
        env::var(env_var_name).map_err(|e| ResolveError::MissingEnvVar {
            var: env_var_name.to_string(),
            err: e,
        })
    } else {
        Ok(value_or_env_var.to_string())
    }
}

/// Prepares CSV content for parsing by handling multi-byte delimiters.
/// It replaces a multi-byte delimiter with a single-byte unit separator (0x1f)
/// and returns the modified content along with the delimiter byte to be used by the CSV parser.
/// Returns an error if the content already contains the unit separator character.
pub fn prepare_csv_content(
    file_content: String,
    delimiter: &str,
) -> Result<(String, u8), &'static str> {
    const REPLACEMENT_DELIMITER: u8 = 0x1f; // ASCII Unit Separator
    const REPLACEMENT_CHAR: char = REPLACEMENT_DELIMITER as char;

    if delimiter.len() > 1 {
        if file_content.contains(REPLACEMENT_CHAR) {
            return Err(
                "File contains the reserved unit separator character (0x1f), which conflicts with multi-byte delimiter parsing.",
            );
        }
        let replaced_content = file_content.replace(delimiter, &REPLACEMENT_CHAR.to_string());
        Ok((replaced_content, REPLACEMENT_DELIMITER))
    } else {
        let delimiter_byte = delimiter.as_bytes().first().cloned().unwrap_or(b',');
        Ok((file_content, delimiter_byte))
    }
}