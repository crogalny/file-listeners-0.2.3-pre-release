// src/destinations/mssql/db.rs

use super::super::prelude::DestinationError;
use super::types::DataSource;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tiberius::{Client, Config, Query, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

/// Establishes a new connection to the database using the provided configuration.
pub async fn connect(config: &Config) -> Result<Client<Compat<TcpStream>>, tiberius::error::Error> {
    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;
    Client::connect(config.clone(), tcp.compat_write()).await
}

/// Fetches the column names and data types from the target SQL Server table.
pub async fn fetch_table_schema(
    client: &mut Client<Compat<TcpStream>>,
    table_name: &str,
) -> Result<(Vec<String>, HashSet<String>, HashMap<String, String>), DestinationError> {
    let mut query = Query::new(
        "
        SELECT COLUMN_NAME, DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = @P1
        ORDER BY ORDINAL_POSITION
    ",
    );
    query.bind(table_name);
    let stream = query.query(client).await?;
    let rows = stream.into_first_result().await?;

    let mut db_columns_in_order = Vec::new();
    let mut db_column_types = HashMap::new();

    for row in rows {
        if let (Some(col_name), Some(col_type)) = (row.get::<&str, _>(0), row.get::<&str, _>(1)) {
            let col_name_str = col_name.to_string();
            db_columns_in_order.push(col_name_str.clone());
            db_column_types.insert(col_name_str, col_type.to_string());
        }
    }

    if db_columns_in_order.is_empty() {
        return Err(DestinationError::Config(format!(
            "Table '{table_name}' not found or has no columns in the 'dbo' schema."
        )));
    }

    let db_cols_set: HashSet<String> = db_columns_in_order.iter().cloned().collect();
    Ok((db_columns_in_order, db_cols_set, db_column_types))
}

/// Checks if a SQL data type name corresponds to a numeric type that might need cleaning.
fn is_numeric_sql_type(sql_type: &str) -> bool {
    matches!(
        sql_type.to_lowercase().as_str(),
        "int"
            | "bigint"
            | "smallint"
            | "tinyint"
            | "decimal"
            | "numeric"
            | "float"
            | "real"
            | "money"
            | "smallmoney"
    )
}

/// Executes records in batches as `INSERT` statements, cleaning numeric data just-in-time.
#[allow(clippy::too_many_arguments)]
pub async fn execute_insert_batches(
    client: &mut Client<Compat<TcpStream>>,
    all_records: &[Vec<Option<String>>],
    columns_and_sources: &[(String, DataSource)],
    db_column_types: &HashMap<String, String>,
    final_columns_to_insert: &[String],
    table_name: &str,
    file_name_display: &Path,
) -> Result<(), DestinationError> {
    let batch_size_rows = (2000 / final_columns_to_insert.len()).max(1);

    let sql_prefix = format!(
        "INSERT INTO [{}] ({}) VALUES",
        table_name,
        final_columns_to_insert
            .iter()
            .map(|c| format!("[{c}]"))
            .collect::<Vec<String>>()
            .join(", ")
    );

    let mut total_rows_affected: u64 = 0;

    for batch in all_records.chunks(batch_size_rows) {
        let mut values_clauses: Vec<String> = Vec::with_capacity(batch.len());
        let mut params_data: Vec<Option<String>> =
            Vec::with_capacity(batch.len() * final_columns_to_insert.len());
        let mut param_idx = 1;

        for record in batch {
            let placeholders: String = (param_idx..param_idx + final_columns_to_insert.len())
                .map(|i| format!("@P{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            values_clauses.push(format!("({placeholders})"));
            param_idx += final_columns_to_insert.len();

            for (db_col_name, source) in columns_and_sources {
                match source {
                    DataSource::Csv(csv_index) => {
                        let value = record.get(*csv_index).cloned().flatten();
                        if let Some(db_type) = db_column_types.get(db_col_name) {
                            if is_numeric_sql_type(db_type) {
                                params_data.push(value.map(|s| s.replace(['$', ','], "")));
                            } else {
                                params_data.push(value);
                            }
                        } else {
                            params_data.push(value);
                        }
                    }
                    DataSource::Static(value) => {
                        params_data.push(Some(value.clone()));
                    }
                }
            }
        }
        let params_for_sql: Vec<&dyn ToSql> =
            params_data.iter().map(|s| s as &dyn ToSql).collect();

        let final_sql = format!("{} {}", sql_prefix, values_clauses.join(", "));
        let result = client.execute(final_sql, &params_for_sql[..]).await?;
        total_rows_affected += result.total();
    }

    println!(
        "[MSSQL] Attempted to insert {} records into '{}'. Rows affected: {}. Source: {:?}",
        all_records.len(),
        table_name,
        total_rows_affected,
        file_name_display.file_name().unwrap_or_default()
    );
    Ok(())
}