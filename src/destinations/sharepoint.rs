// src/destinations/sharepoint.rs

use super::prelude::{Destination, DestinationError};
use crate::config::{FilenameRegexMapping, SharePointMetadataMapping, SharePointMetadataRule};
use crate::utils::resolve_value;
use async_trait::async_trait;
use glob::Pattern;
use regex::Regex;
use reqwest::Client;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::fs;

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct DriveItem {
    id: String,
    list_item: Option<ListItemInfo>,
}

#[derive(Deserialize, Debug)]
struct ListItemInfo {}

#[derive(Deserialize)]
struct ColumnListResponse {
    value: Vec<Column>,
}

#[derive(Deserialize)]
struct Column {
    name: String,
}

/// Internal representation of a SharePoint metadata mapping
pub struct SharePointMetadataMappingInternal {
    pub pattern: Pattern,
    pub fields: HashMap<String, String>,
    pub filename_regex: Option<(Regex, Vec<String>)>,
}

pub struct SharePointDestination {
    http_client: Client,
    tenant_id: String,
    client_id: String,
    client_secret: String,
    drive_id: String,
    target_folder: String,
    metadata_mappings: Vec<SharePointMetadataMappingInternal>,
    metadata_rules: Vec<SharePointMetadataRule>,
}

impl SharePointDestination {
    /// Creates a new SharePointDestination instance.
    pub async fn new(
        tenant_id: &str,
        client_id: &str,
        client_secret: &str,
        drive_id: &str,
        target_folder: String,
        metadata_mappings: Vec<SharePointMetadataMapping>,
        metadata_rules: Vec<SharePointMetadataRule>,
    ) -> Result<Self, DestinationError> {
        let http_client = Client::new();
        let resolved_tenant_id = resolve_value(tenant_id)?;
        let resolved_client_id = resolve_value(client_id)?;
        let resolved_client_secret = resolve_value(client_secret)?;
        let resolved_drive_id = resolve_value(drive_id)?;

        if !metadata_mappings.is_empty() || !metadata_rules.is_empty() {
            println!("[SharePoint] Validating configured metadata columns against SharePoint...");

            let access_token = get_access_token(
                &http_client,
                &resolved_tenant_id,
                &resolved_client_id,
                &resolved_client_secret,
            )
            .await?;

            let available_columns =
                fetch_sharepoint_columns(&http_client, &resolved_drive_id, &access_token).await?;
            let available_columns_set: HashSet<String> =
                available_columns.into_iter().map(|c| c.name).collect();

            let mut configured_columns = HashSet::new();
            for mapping in &metadata_mappings {
                for key in mapping.fields.keys() {
                    configured_columns.insert(key.clone());
                }
                if let Some(fm) = &mapping.filename_regex {
                    for col in &fm.columns {
                        configured_columns.insert(col.clone());
                    }
                }
            }
            for rule in &metadata_rules {
                for key in rule.fields.keys() {
                    configured_columns.insert(key.clone());
                }
            }

            let missing_columns: Vec<_> = configured_columns
                .difference(&available_columns_set)
                .cloned()
                .collect();

            if !missing_columns.is_empty() {
                let mut available_cols_sorted: Vec<String> =
                    available_columns_set.into_iter().collect();
                available_cols_sorted.sort();

                return Err(DestinationError::Config(format!(
                    "STARTUP FAILED: The following metadata columns configured in config.toml are missing from the SharePoint library: {missing_columns:?}.\n\nTo help, here are all the available columns found in SharePoint: {available_cols_sorted:?}"
                )));
            }
            println!("[SharePoint] Metadata validation successful.");
        }

        let internal_mappings = metadata_mappings
            .into_iter()
            .map(Self::process_mapping)
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            http_client,
            tenant_id: resolved_tenant_id,
            client_id: resolved_client_id,
            client_secret: resolved_client_secret,
            drive_id: resolved_drive_id,
            target_folder,
            metadata_mappings: internal_mappings,
            metadata_rules,
        })
    }

    fn process_mapping(
        mapping: SharePointMetadataMapping,
    ) -> Result<SharePointMetadataMappingInternal, DestinationError> {
        let pattern = Pattern::new(&mapping.glob)
            .map_err(|e| DestinationError::Config(format!("Invalid glob pattern: {e}")))?;

        let filename_regex = mapping
            .filename_regex
            .map(|fm: FilenameRegexMapping| {
                Regex::new(&fm.regex)
                    .map(|re| (re, fm.columns))
                    .map_err(|e| DestinationError::Config(format!("Invalid regex: {e}")))
            })
            .transpose()?;

        Ok(SharePointMetadataMappingInternal {
            pattern,
            fields: mapping.fields,
            filename_regex,
        })
    }

    fn prepare_metadata_for_file(
        &self,
        file_path: &Path,
    ) -> Result<HashMap<String, String>, DestinationError> {
        let mut metadata = HashMap::new();
        let file_name = file_path.file_name().and_then(|n| n.to_str()).unwrap_or("");

        let mapping = self
            .metadata_mappings
            .iter()
            .find(|m| m.pattern.matches(file_name));

        if let Some(m) = mapping {
            metadata.extend(m.fields.clone());
            if let Some((regex, columns)) = &m.filename_regex {
                if let Some(captures) = regex.captures(file_name) {
                    for (i, col_name) in columns.iter().enumerate() {
                        if let Some(value) = captures.get(i + 1) {
                            metadata.insert(col_name.clone(), value.as_str().to_string());
                        }
                    }
                } else {
                    return Err(DestinationError::Config(format!(
                        "Regex pattern '{}' defined for glob '{}' did not match the filename '{}'. Processing stopped to prevent incomplete metadata.",
                        regex.as_str(),
                        m.pattern.as_str(),
                        file_name
                    )));
                }
            }
        }

        // Apply all matching rules from the configuration.
        let lower_file_name = file_name.to_lowercase();
        for rule in &self.metadata_rules {
            if lower_file_name.contains(&rule.contains.to_lowercase()) {
                metadata.extend(rule.fields.clone());
            }
        }

        Ok(metadata)
    }
}
#[async_trait]
impl Destination for SharePointDestination {
    async fn handle_file(&self, file_path: &Path) -> Result<(), DestinationError> {
        let file_name = file_path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| DestinationError::Other("Could not get file name".into()))?;

        let access_token = get_access_token(
            &self.http_client,
            &self.tenant_id,
            &self.client_id,
            &self.client_secret,
        )
        .await?;
        let file_contents = fs::read(file_path).await?;

        let upload_url = if self.target_folder == "root:" {
            format!(
                "https://graph.microsoft.com/v1.0/drives/{}/root:/{}:/content?@microsoft.graph.conflictBehavior=replace&expand=listItem",
                self.drive_id, file_name
            )
        } else {
            format!(
                "https://graph.microsoft.com/v1.0/drives/{}/root:/{}/{}:/content?@microsoft.graph.conflictBehavior=replace&expand=listItem",
                self.drive_id, self.target_folder, file_name
            )
        };

        println!("[SharePoint] Uploading '{}'...", file_name);
        let res = self
            .http_client
            .put(&upload_url)
            .bearer_auth(access_token.clone())
            .header("Accept", "application/json")
            .body(file_contents)
            .send()
            .await?;

        if !res.status().is_success() {
            let status = res.status().as_u16();
            let body = res.text().await.unwrap_or_default();
            return Err(DestinationError::Api { status, body });
        }

        println!("[SharePoint] Successfully uploaded '{file_name}'.");
        let uploaded_item = res.json::<DriveItem>().await?;

        let metadata_to_apply = self.prepare_metadata_for_file(file_path)?;
        if metadata_to_apply.is_empty() {
            return Ok(());
        }

        if uploaded_item.list_item.is_some() {
            let item_id = uploaded_item.id;
            let metadata_update_url = format!(
                "https://graph.microsoft.com/v1.0/drives/{}/items/{}/listitem/fields",
                self.drive_id, item_id
            );

            println!("[SharePoint] Applying metadata to '{file_name}'...");
            let patch_res = self
                .http_client
                .patch(&metadata_update_url)
                .bearer_auth(access_token)
                .json(&metadata_to_apply)
                .send()
                .await?;

            if !patch_res.status().is_success() {
                let status = patch_res.status().as_u16();
                let body = patch_res.text().await.unwrap_or_default();
                return Err(DestinationError::Api { status, body });
            }
            println!("[SharePoint] Successfully applied metadata to '{file_name}'.");
        } else {
            let error_message = format!(
                "METADATA SKIPPED for file '{file_name}'. The SharePoint API did not return the necessary list item information after upload. This is likely due to an incorrect 'drive_id' in your configuration, which points to a location that does not support column metadata. API Response from upload: {uploaded_item:?}"
            );
            return Err(DestinationError::Config(error_message));
        }
        Ok(())
    }
}

/// Fetches an OAuth2 access token from Microsoft Identity Platform.
async fn get_access_token(
    http_client: &Client,
    tenant_id: &str,
    client_id: &str,
    client_secret: &str,
) -> Result<String, DestinationError> {
    let token_url = format!("https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token");
    let params = [
        ("client_id", client_id),
        ("scope", "https://graph.microsoft.com/.default"),
        ("client_secret", client_secret),
        ("grant_type", "client_credentials"),
    ];

    let res = http_client.post(&token_url).form(&params).send().await?;
    if !res.status().is_success() {
        let status = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        return Err(DestinationError::Api { status, body });
    }
    let token_response = res.json::<TokenResponse>().await?;
    Ok(token_response.access_token)
}

/// Fetches all column definitions for a given SharePoint drive (document library).
async fn fetch_sharepoint_columns(
    http_client: &Client,
    drive_id: &str,
    access_token: &str,
) -> Result<Vec<Column>, DestinationError> {
    let columns_url = format!("https://graph.microsoft.com/v1.0/drives/{drive_id}/list/columns");
    let res = http_client
        .get(&columns_url)
        .bearer_auth(access_token)
        .send()
        .await?;

    if !res.status().is_success() {
        let status = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        return Err(DestinationError::Api { status, body });
    }

    let response_data = res.json::<ColumnListResponse>().await?;
    Ok(response_data.value)
}