use crate::endpoint_auth::{self, AuthConfig, Credentials};
use std::path::Path;
use twelf::config;
use twelf::reexports::serde::{Deserialize, Serialize};

#[config]
#[derive(Debug, Default)]
pub struct Config {
    endpoints: Vec<Endpoint>,
    indices: Vec<Index>,
    audit: Option<Audit>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Endpoint {
    name: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    basic_auth: Option<AuthConfig>,
    #[serde(default)]
    auth_file: Option<String>,
    #[serde(skip)]
    credentials: Option<Credentials>,
    #[serde(default)]
    root_certificates: Option<String>,
    #[serde(default)]
    insecure: bool,
    #[serde(default = "default_timeout")]
    timeout: u64,
    #[serde(default)]
    backup_dir: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Audit {
    file_name: String,
    #[serde(default)]
    enabled: bool,
}

fn default_shards() -> u64 {
    1
}
fn default_replicas() -> u64 {
    1
}
fn default_keep_alive() -> String {
    "5m".to_string()
}
fn default_timeout() -> u64 {
    90
}
fn default_pre_create_doc_ids() -> bool {
    true
}

fn default_scroll_mode() -> ScrollMode {
    ScrollMode::ScrollApi
}

fn default_pre_create_doc_source() -> String {
    "{}".to_string()
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ScrollMode {
    ScrollApi,
    ScrollingSearch,
    Auto,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Index {
    from: String,
    to: String,
    #[serde(deserialize_with = "number_or_string")]
    buffer_size: u64,
    #[serde(default = "default_keep_alive")]
    keep_alive: String,
    #[serde(default)]
    routing_field: Option<String>,
    #[serde(default)]
    backup_quantile_field: Option<String>,
    #[serde(default = "default_pre_create_doc_ids")]
    pre_create_doc_ids: bool,
    #[serde(default = "default_pre_create_doc_source")]
    pre_create_doc_source: String,
    #[serde(default)]
    custom: Option<Custom>,
    #[serde(default = "default_scroll_mode")]
    scroll_mode: ScrollMode,
    name: String,
    #[serde(default)]
    multiple: bool, // Multiple source indices, for example "example-logs-*".
    name_of_copy: Option<String>,
    #[serde(default)]
    delete_if_exists: bool,
    #[serde(default)]
    alias: Option<Alias>,
    #[serde(default)]
    aliases: Vec<Alias>,
    #[serde(default = "default_shards")]
    #[serde(deserialize_with = "number_or_string")]
    number_of_shards: u64,
    #[serde(default = "default_replicas")]
    #[serde(deserialize_with = "number_or_string")]
    number_of_replicas: u64,
    copy_mapping: bool,
    copy_content: bool,
    #[serde(default)]
    existing_index_copy: Option<ExistingIndexCopy>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct ExistingIndexCopy {
    pub(crate) source_uuid: String,
    pub(crate) destination_uuid: String,
    pub(crate) require_routing: bool,
}

pub(crate) fn is_concrete_index_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with(['-', '_', '+'])
        && !matches!(name, "." | "..")
        && name.len() <= 255
        && name.chars().all(|c| {
            !c.is_control()
                && !c.is_whitespace()
                && !c.is_uppercase()
                && !r#"\/*?"<>|,#:%[]{}"#.contains(c)
        })
}

pub(crate) fn matches_index_uuid(settings: &serde_json::Value, index: &str, uuid: &str) -> bool {
    !uuid.is_empty()
        && settings
            .get(index)
            .and_then(|value| value.pointer("/settings/index/uuid"))
            .and_then(serde_json::Value::as_str)
            == Some(uuid)
}

pub(crate) fn validate_content_destination_settings(
    settings: &serde_json::Value,
    name: &str,
) -> Result<(), String> {
    let index = &settings[name]["settings"]["index"];
    if ["write", "read_only", "read_only_allow_delete"]
        .iter()
        .any(|key| {
            let value = &index["blocks"][key];
            value.as_bool() == Some(true) || value.as_str() == Some("true")
        })
    {
        return Err(format!("target index '{name}' is write-blocked"));
    }
    if index["final_pipeline"]
        .as_str()
        .is_some_and(|value| !matches!(value, "" | "_none"))
    {
        return Err(format!(
            "target index '{name}' has a final ingest pipeline that cannot be bypassed"
        ));
    }
    Ok(())
}

fn number_or_string<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Number {
        Integer(u64),
        Text(String),
    }

    match Number::deserialize(deserializer)? {
        Number::Integer(value) => Ok(value),
        Number::Text(value) => value.parse().map_err(serde::de::Error::custom),
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Alias {
    name: String,
    #[serde(default)]
    remove_if_exists: bool,
    #[serde(default)]
    is_write_index: Option<bool>,
}

impl Default for Alias {
    fn default() -> Self {
        Self {
            name: String::default(),
            remove_if_exists: false,
            is_write_index: None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Custom {
    query: Option<String>,
    sort: Option<String>,
    doc_type: Option<String>,
    mapping: Option<String>,
}

impl Default for Custom {
    fn default() -> Self {
        Self {
            query: None,
            sort: None,
            doc_type: None,
            mapping: None,
        }
    }
}

impl Config {
    pub(crate) fn resolve_endpoint_auth(&mut self, config_path: &Path) -> Result<(), String> {
        for endpoint in &mut self.endpoints {
            endpoint.credentials = endpoint_auth::resolve(
                endpoint.basic_auth.as_ref(),
                endpoint.auth_file.as_deref(),
                config_path,
            )
            .map_err(|err| format!("endpoint {:?}: {err}", endpoint.name))?;
        }
        Ok(())
    }

    pub(crate) fn credential_env_names(&self) -> impl Iterator<Item = &str> {
        self.endpoints
            .iter()
            .filter_map(|endpoint| endpoint.basic_auth.as_ref())
            .flat_map(AuthConfig::env_names)
    }

    pub fn get_indices(&self) -> &Vec<Index> {
        &self.indices
    }
    pub fn get_endpoints(&self) -> &Vec<Endpoint> {
        &self.endpoints
    }
    pub fn get_audit(&self) -> &Option<Audit> {
        &self.audit
    }
}

impl Endpoint {
    pub fn get_name(&self) -> &String {
        &self.name
    }
    pub fn get_url(&self) -> &String {
        &self.url
    }
    pub fn get_root_certificates(&self) -> &Option<String> {
        &self.root_certificates
    }
    pub fn get_insecure(&self) -> bool {
        self.insecure
    }
    pub fn get_backup_dir(&self) -> &Option<String> {
        &self.backup_dir
    }
    pub fn has_backup_dir(&self) -> bool {
        self.backup_dir.is_some()
    }
    pub fn is_basic_auth(&self) -> bool {
        self.credentials
            .as_ref()
            .is_some_and(|auth| auth.password.is_some())
    }
    pub fn get_username(&self) -> String {
        self.credentials
            .as_ref()
            .map(|auth| auth.username.clone())
            .unwrap_or_default()
    }
    pub fn get_password(&self) -> Option<String> {
        self.credentials
            .as_ref()
            .and_then(|auth| auth.password.clone())
    }
    pub fn get_timeout(&self) -> &u64 {
        &self.timeout
    }
}

impl Audit {
    pub fn get_file_name(&self) -> &String {
        &self.file_name
    }
    pub fn is_enabled(&self) -> bool {
        *&self.enabled
    }
}

impl Index {
    pub(crate) fn existing_index_copy(&self) -> Option<&ExistingIndexCopy> {
        self.existing_index_copy.as_ref()
    }

    pub(crate) fn validate_existing_index_copy(&self) -> Result<(), String> {
        let destination = self.name_of_copy.as_deref().unwrap_or_default();
        if !is_concrete_index_name(&self.name) || !is_concrete_index_name(destination) {
            return Err(
                "content-only copy requires concrete source and destination index names".into(),
            );
        }
        if !self.copy_content
            || self.copy_mapping
            || self.delete_if_exists
            || self.multiple
            || self.alias.is_some()
            || !self.aliases.is_empty()
            || self.is_custom_mapping()
            || self.get_custom_doc_type().is_some()
            || self.buffer_size == 0
        {
            return Err("content-only copy requires a positive buffer size and does not allow mapping, deletion, alias changes, wildcards or document types".into());
        }
        Ok(())
    }
    pub fn get_from(&self) -> &String {
        &self.from
    }
    pub fn get_to(&self) -> &String {
        &self.to
    }
    pub fn get_name(&self) -> &String {
        &self.name
    }
    pub fn get_name_of_copy(&self) -> &Option<String> {
        &self.name_of_copy
    }
    pub fn get_alias_name(&self) -> Option<String> {
        self.get_aliases().first().map(|alias| alias.name.clone())
    }
    pub fn get_aliases(&self) -> Vec<&Alias> {
        self.alias
            .iter()
            .chain(self.aliases.iter())
            .filter(|alias| !alias.name.is_empty())
            .collect()
    }
    pub fn has_legacy_and_multiple_aliases(&self) -> bool {
        self.alias.is_some() && !self.aliases.is_empty()
    }
    pub fn has_legacy_alias(&self) -> bool {
        self.alias.is_some()
    }
    pub fn is_alias(&self) -> bool {
        !self.get_aliases().is_empty()
    }
    pub fn is_alias_remove_if_exists(&self) -> bool {
        self.get_aliases()
            .first()
            .map(|alias| alias.remove_if_exists)
            .unwrap_or(false)
    }
    pub fn get_number_of_shards(&self) -> u64 {
        *&self.number_of_shards
    }
    pub fn get_number_of_replicas(&self) -> u64 {
        *&self.number_of_replicas
    }
    pub fn get_buffer_size(&self) -> u64 {
        *&self.buffer_size
    }
    pub fn get_keep_alive(&self) -> &String {
        &self.keep_alive
    }
    pub fn is_custom(&self) -> bool {
        match &self.custom {
            Some(_) => true,
            _ => false,
        }
    }
    pub fn get_scroll_mode(&self) -> &ScrollMode {
        &self.scroll_mode
    }
    pub fn is_custom_doc_type(&self) -> bool {
        match &self.custom {
            Some(custom) => match custom.doc_type {
                Some(_) => true,
                _ => false,
            },
            _ => false,
        }
    }
    pub fn is_custom_mapping(&self) -> bool {
        match &self.custom {
            Some(custom) => match custom.mapping {
                Some(_) => true,
                _ => false,
            },
            _ => false,
        }
    }
    pub fn get_custom(&self) -> &Option<Custom> {
        &self.custom
    }
    pub fn is_routing_field(&self) -> bool {
        match &self.routing_field {
            Some(_) => true,
            _ => false,
        }
    }
    pub fn is_pre_create_doc_ids(&self) -> bool {
        *&self.pre_create_doc_ids
    }
    pub fn get_pre_create_doc_source(&self) -> &String {
        &self.pre_create_doc_source
    }
    pub fn get_custom_doc_type(&self) -> &Option<String> {
        match &self.custom {
            Some(custom) => &custom.doc_type,
            _ => &None,
        }
    }
    pub fn get_custom_mapping(&self) -> &Option<String> {
        match &self.custom {
            Some(custom) => &custom.mapping,
            _ => &None,
        }
    }
    pub fn get_routing_field(&self) -> &Option<String> {
        &self.routing_field
    }
    pub fn get_backup_quantile_field(&self) -> &Option<String> {
        &self.backup_quantile_field
    }
    pub fn is_copy_mapping(&self) -> bool {
        *&self.copy_mapping
    }
    pub fn is_copy_content(&self) -> bool {
        *&self.copy_content
    }
    pub fn is_delete_if_exists(&self) -> bool {
        *&self.delete_if_exists
    }
    pub fn is_multiple(&self) -> bool {
        *&self.multiple
    }
}

impl Alias {
    pub fn get_name(&self) -> &str {
        &self.name
    }

    pub fn is_remove_if_exists(&self) -> bool {
        self.remove_if_exists
    }

    pub fn get_is_write_index(&self) -> Option<bool> {
        self.is_write_index
    }
}

impl Custom {
    pub fn get_query(&self) -> &Option<String> {
        &self.query
    }
    pub fn get_sort(&self) -> &Option<String> {
        &self.sort
    }
    pub fn get_doc_type(&self) -> &Option<String> {
        &self.doc_type
    }
    pub fn get_mapping(&self) -> &Option<String> {
        &self.mapping
    }
}

#[cfg(test)]
mod tests {
    use super::Config;

    const INDEX_BASE: &str = r#"
[[endpoints]]
name = "source"
url = "http://localhost:9200"

[[endpoints]]
name = "destination"
url = "http://localhost:9201"

[[indices]]
from = "source"
to = "destination"
name = "orders-000001"
name_of_copy = "orders-000001"
buffer_size = 500
copy_mapping = true
copy_content = true
"#;

    #[test]
    fn parses_legacy_single_alias_config() {
        let config: Config = toml::from_str(&format!(
            "{}\n[indices.alias]\nname = \"orders\"\nremove_if_exists = false\n",
            INDEX_BASE
        ))
        .expect("legacy alias config must remain valid");

        let index = &config.indices[0];
        let aliases = index.get_aliases();
        assert_eq!(aliases.len(), 1);
        assert_eq!(aliases[0].get_name(), "orders");
        assert_eq!(aliases[0].get_is_write_index(), None);
    }

    #[test]
    fn parses_multiple_alias_config_with_write_indices() {
        let config: Config = toml::from_str(&format!(
            "{}\n[[indices.aliases]]\nname = \"orders\"\nis_write_index = true\n\n[[indices.aliases]]\nname = \"orders-active\"\nis_write_index = false\n",
            INDEX_BASE
        ))
        .expect("multiple aliases config must be valid");

        let aliases = config.indices[0].get_aliases();
        assert_eq!(aliases.len(), 2);
        assert_eq!(aliases[0].get_name(), "orders");
        assert_eq!(aliases[0].get_is_write_index(), Some(true));
        assert_eq!(aliases[1].get_name(), "orders-active");
        assert_eq!(aliases[1].get_is_write_index(), Some(false));
    }
}
