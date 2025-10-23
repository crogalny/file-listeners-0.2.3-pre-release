# File Listener Service

This is a modular Rust application designed to monitor a source for new files, process them, and send them to a configured destination. It's built to be extensible, allowing for new sources and destinations to be added with minimal changes to the core logic.

The core of the application is the concept of a "pipeline," which connects a single `source` to a single `destination`. You can define multiple pipelines in a single configuration file, and the application will run them all concurrently.

## Quick start
The Quick Start guide shows how to set up the pipeline for Q2, TOM, and BIC.
1. Download the latest [release](https://github.com/northernbank/file-listeners/releases/latest)
2. Place the `general-listener.exe` and `config.toml` in a designated, permanent directory.
3. Create a `.env` file in that directory with the following fields
   ```env
    SHAREPOINT_TENANT_ID="nbtc0.onmicrosoft.com"
    SHAREPOINT_CLIENT_ID=[SharePoint Client ID]
    SHAREPOINT_CLIENT_SECRET=[SharePoint Client Secret]
    SHAREPOINT_SITE_ID=[EDM Resources Site ID]
    SHAREPOINT_DRIVE_ID=[BIC Library Drive ID]

    DB_HOST="sv-sbits-sql.nbtc.local" 
    DB_USER=[EDM SQL SERVER USERNAME]
    DB_PASSWORD=[EDM SQL SERVER PASSWORD]
   ```
   *Note: Consult fellow EDM team members or IT to obtain unknown environment variables.*
4. The setup is complete! You may double click on `general-listener.exe` to start the application, or configure it to start on its own with Windows Task Scheduler.

---


## Project Structure

The codebase is organized to clearly separate concerns:

-   `src/main.rs`: The application entry point. It handles command-line argument parsing, configuration loading, and spawning a task for each enabled pipeline.
-   `src/pipeline.rs`: Contains the logic for running a single pipeline. It receives file paths from a source, passes them to a destination for handling, and manages post-processing actions like deleting the original file or moving it to an error directory.
-   `src/config.rs`: Defines all the configuration structures that are deserialized from the `config.toml` file.
-   `src/utils.rs`: Contains helper functions used across the application, such as resolving environment variables.
-   `src/sources/`: This module defines different file sources.
    -   `filesystem.rs`: A source that watches a local directory for new files.
-   `src/destinations/`: This module defines different file destinations.
    -   `sharepoint.rs`: A destination that uploads files to a SharePoint document library and applies metadata.
    -   `sqlite.rs`: A destination that parses CSV files and inserts the data into a local SQLite database.
    -   `mssql/`: A sub-module for the MSSQL destination, which parses CSVs and performs bulk inserts into a SQL Server table.

## How to Run

1.  **Environment Variables**: The application can pull sensitive values (like passwords or API keys) from environment variables. Create a `.env` file in the project root to store these.
    ```.env
    # Example for SharePoint
    SP_CLIENT_SECRET="your-sharepoint-client-secret"

    # Example for MSSQL
    DB_PASSWORD="your-database-password"
    ```

2.  **Configuration**: Create a `config.toml` file (or use another name and specify it with the `--config-file` argument). See the detailed configuration guide below.

3.  **Run the Application**:
    ```bash
    cargo run -- --config-file config.toml
    ```

---

## Configuration (`config.toml`) Guide

The application is configured using a single TOML file. The root of the configuration is an array of `[[pipeline]]` tables.

### Top-Level Pipeline Configuration

Each `[[pipeline]]` block defines one independent workflow from a source to a destination.

```toml
[[pipeline]]
# A descriptive name for the pipeline, used in logging.
name = "Daily CSV to MSSQL"

# (Optional) Set to `false` to disable this pipeline from running. Defaults to `true`.
enabled = true

# Defines where to get files from. See `[pipeline.source]` below.
source = { type = "FileSystem", path = "/path/to/watch", errors_dir = "/path/for/errors" }

# Defines where to send files. See `[pipeline.destination]` below.
destination = { type = "Mssql", ... }
```

### `[pipeline.source]`

Currently, only the `FileSystem` source is supported.

#### `FileSystem` Source

Watches a directory on the local filesystem.

```toml
[pipeline.source]
type = "FileSystem"

# The directory to watch for new files.
path = "/var/data/incoming"

# A directory where files will be moved if processing fails.
errors_dir = "/var/data/failed"

# (Optional) A glob pattern to filter which files are processed.
# If omitted, all new files in the directory will be processed.
glob_filter = "*.csv"
```

### `[pipeline.destination]`

This defines where the files are sent and how they are processed.

**Note on Environment Variables**: Any string value in the configuration can be replaced with an environment variable by prefixing the variable name with a `$` dollar sign. For example, `password = "$DB_PASSWORD"`.

#### `Mssql` Destination

Parses CSV files and inserts their contents into a Microsoft SQL Server database. It matches columns from the CSV header to columns in the destination table.

```toml
[pipeline.destination]
type = "Mssql"

# --- Connection Details ---
server = "your-server.database.windows.net"
database = "YourDB"
login = "your_user"
password = "$DB_PASSWORD" # Example of using an environment variable

# --- Default Settings ---
# These settings are used for any file that doesn't match a specific `table_mappings` glob.
default_table = "DefaultLandingTable"
default_has_header = true # Note: Headers are currently required for column mapping.
default_delimiter = ","

# --- File-Specific Mappings ---
# An array of rules to direct files to specific tables with specific options.
[[pipeline.destination.table_mappings]]
# A glob pattern to match against the filename.
glob = "customers_*.csv"

# The database table to insert data into.
table_name = "dbo.Customers"

# (Optional) CSV parsing options for files matching this glob.
has_header = true
delimiter = "|"

# (Optional) If true, the destination table will be truncated before new data is inserted.
truncate_before_insert = true

# (Optional) Adds an "as of" timestamp column to each inserted row.
[pipeline.destination.table_mappings.as_of_column]
name = "loaded_at" # The name of the column in the SQL table.
format = "datetime" # "datetime" (e.g., 2025-08-27 12:30:00.123) or "date" (e.g., 2025-08-27)

# (Optional) Extracts values from the filename using regex and inserts them into specified columns.
[pipeline.destination.table_mappings.filename_regex]
# A regex with capture groups.
regex = "customers_(\\d{8})_([A-Z]{2}).csv" # Example: customers_20250827_US.csv
# The column names to map the capture groups to, in order.
columns = ["file_date", "country_code"]
```

#### `SharePoint` Destination

Uploads files to a SharePoint document library and can optionally set metadata fields based on the filename.

```toml
[pipeline.destination]
type = "SharePoint"

# --- MS Graph API Credentials ---
tenant_id = "your-tenant-id"
client_id = "your-client-id"
client_secret = "$SP_CLIENT_SECRET"
drive_id = "your-drive-id" # The ID of the SharePoint Document Library

# The destination folder within the drive. Use "root:" for the root folder.
target_folder = "ProcessedFiles"

# --- Metadata Mappings ---
# An array of rules to apply metadata based on the filename.
[[pipeline.destination.metadata]]
glob = "doc_*.pdf"

# A map of static "FieldName" = "Value" pairs to apply.
[pipeline.destination.metadata.fields]
Status = "Processed"
Category = "Documentation"

# (Optional) Extracts values from the filename using regex and applies them to metadata fields.
[pipeline.destination.metadata.filename_regex]
regex = "doc_(\\d+)_([^_]+).pdf" # Example: doc_12345_ProjectName.pdf
columns = ["DocumentID", "Project"]
```

#### `SQLite` Destination

Parses CSV files and inserts their content into a local SQLite database file. This is useful for simpler use cases or testing.

```toml
[pipeline.destination]
type = "SQLite"

# Path to the SQLite database file. It will be created if it doesn't exist.
db_path = "./data/app.db"

# The name of the table to insert data into.
# The table (id, name, email, phone) will be created if it doesn't exist.
table_name = "contacts"

# The delimiter used in the CSV files.
delimiter = ","
```
