#![allow(dead_code)]

mod audit_builder;
mod backup;
mod conf;
mod endpoint_auth;
mod es_client;
mod models;
mod timestamp;
mod utils;

// use std::thread;
// use std::time::Duration;

use audit_builder::AuditBuilder;
use clap::{Arg, command, value_parser};
use tracing::{error, info, warn};
use tracing_subscriber;
use tracing_subscriber::EnvFilter;
// use env_logger::Env;
// use log::{error, info, warn};
use crate::backup::{BackupChunkWriter, BackupDoc, BackupIndexEntry, BackupMetadata};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use twelf::Layer;

async fn flush_restore_batch(
    docs: &mut Vec<BackupDoc>,
    dest_name: &str,
    index: &conf::Index,
    destination_es_client: &mut es_client::EsClient,
    server_major_version: u64,
    pre_created_ids: &mut HashSet<String>,
) {
    if docs.is_empty() {
        return;
    }
    let is_routing_field = index.is_routing_field();
    let routing_field = index.get_routing_field().clone();
    let mut bulk_body_pre_create = String::new();
    let mut bulk_body = String::new();

    for doc in docs.drain(..) {
        let mut add_routing_to_bulk: Option<String> = None;
        if is_routing_field {
            if let Some(pointer) = &routing_field {
                if let Some(value) = doc.source.pointer(pointer) {
                    if let Some(id) = value.as_str() {
                        add_routing_to_bulk = Some(id.to_string());
                        if index.is_pre_create_doc_ids() && !pre_created_ids.contains(id) {
                            pre_created_ids.insert(id.to_string());
                            if server_major_version <= 7 {
                                bulk_body_pre_create.push_str(&format!(
                                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_type\" : \"{}\", \"_id\" : \"{}\" }} }}",
                                    "create", dest_name, "_doc", id));
                            } else {
                                bulk_body_pre_create.push_str(&format!(
                                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_id\" : \"{}\" }} }}",
                                    "create", dest_name, id
                                ));
                            }
                            bulk_body_pre_create.push_str("\n");
                            bulk_body_pre_create.push_str(index.get_pre_create_doc_source());
                            bulk_body_pre_create.push_str("\n");
                        }
                    }
                }
            }
        }
        let id = doc.id;
        let doc_type = doc.doc_type;
        if server_major_version <= 7 {
            if let Some(id_routing) = add_routing_to_bulk {
                bulk_body.push_str(&format!(
                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_type\" : \"{}\", \"_id\" : \"{}\", \"routing\": \"{}\" }} }}",
                    "index", dest_name, doc_type, id, id_routing));
            } else {
                bulk_body.push_str(&format!(
                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_type\" : \"{}\", \"_id\" : \"{}\" }} }}",
                    "index", dest_name, doc_type, id));
            }
        } else {
            if let Some(id_routing) = add_routing_to_bulk {
                bulk_body.push_str(&format!(
                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_id\" : \"{}\", \"routing\": \"{}\" }} }}",
                    "index", dest_name, id, id_routing
                ));
            } else {
                bulk_body.push_str(&format!(
                    "{{ \"{}\" : {{ \"_index\" : \"{}\", \"_id\" : \"{}\" }} }}",
                    "index", dest_name, id
                ));
            }
        }
        bulk_body.push_str("\n");
        bulk_body.push_str(&serde_json::to_string(&doc.source).unwrap());
        bulk_body.push_str("\n");
    }

    if !bulk_body_pre_create.is_empty() {
        let _ = destination_es_client
            .post_bulk(dest_name, &bulk_body_pre_create)
            .await;
    }

    let _ = destination_es_client.post_bulk(dest_name, &bulk_body).await;
}

fn resolve_backup_dir(config_path: &Path, dir: &str) -> PathBuf {
    let dir_path = PathBuf::from(dir);
    if dir_path.is_absolute() {
        dir_path
    } else {
        config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(dir)
    }
}

fn is_run_id_component(value: &str) -> bool {
    if value.len() != 20 {
        return false;
    }
    let bytes = value.as_bytes();
    if bytes[8] != b'-' || bytes[15] != b'-' {
        return false;
    }
    for (idx, byte) in bytes.iter().enumerate() {
        if idx == 8 || idx == 15 {
            continue;
        }
        if !byte.is_ascii_digit() {
            return false;
        }
    }
    true
}

#[derive(Debug)]
struct RestoreFilter {
    range_field: Option<String>,
    gte: Option<f64>,
    lt: Option<f64>,
    must_not_exists_field: Option<String>,
}

fn parse_restore_filter(query: &str) -> Option<RestoreFilter> {
    let value: serde_json::Value = serde_json::from_str(query).ok()?;
    let bool = value.get("bool")?;

    let mut range_field = None;
    let mut gte = None;
    let mut lt = None;

    if let Some(filters) = bool.get("filter").and_then(|v| v.as_array()) {
        for filter in filters {
            if let Some(range) = filter.get("range").and_then(|v| v.as_object()) {
                for (field, spec) in range {
                    range_field = Some(field.clone());
                    if let Some(spec) = spec.as_object() {
                        if let Some(value) = spec.get("gte") {
                            gte = parse_range_bound(value);
                        }
                        if let Some(value) = spec.get("lt") {
                            lt = parse_range_bound(value);
                        }
                    }
                }
            }
        }
    }

    let mut must_not_exists_field = None;
    if let Some(must_not) = bool.get("must_not") {
        let list = if must_not.is_array() {
            must_not.as_array().cloned().unwrap_or_default()
        } else {
            vec![must_not.clone()]
        };
        for entry in list {
            if let Some(exists) = entry.get("exists").and_then(|v| v.as_object()) {
                if let Some(field) = exists.get("field").and_then(|v| v.as_str()) {
                    must_not_exists_field = Some(field.to_string());
                }
            }
        }
    }

    if range_field.is_none() && must_not_exists_field.is_none() {
        return None;
    }

    Some(RestoreFilter {
        range_field,
        gte,
        lt,
        must_not_exists_field,
    })
}

fn parse_range_bound(value: &serde_json::Value) -> Option<f64> {
    match value {
        serde_json::Value::Number(number) => number.as_f64(),
        serde_json::Value::String(text) => timestamp::parse_number_or_timestamp(text),
        _ => None,
    }
}

fn build_expanded_index_name(
    source_alias_name: &str,
    source_index_name: &str,
    target_base: &str,
    expansion_ordinal: usize,
) -> String {
    if let Some(remainder) = source_index_name.strip_prefix(source_alias_name) {
        format!("{}{}", target_base, remainder)
    } else {
        warn!(
            "Expanded source index {} does not start with alias base {}; using fallback target name",
            source_index_name, source_alias_name
        );
        format!("{}__expanded_{:06}", target_base, expansion_ordinal + 1)
    }
}

fn doc_has_field(source: &serde_json::Value, field: &str) -> bool {
    if field.starts_with('/') {
        return source
            .pointer(field)
            .map(|value| !value.is_null())
            .unwrap_or(false);
    }
    if field.contains('.') {
        let mut current = source;
        for part in field.split('.') {
            match current.get(part) {
                Some(next) => current = next,
                None => return false,
            }
        }
        return !current.is_null();
    }
    source
        .get(field)
        .map(|value| !value.is_null())
        .unwrap_or(false)
}

fn doc_matches_filter(doc: &BackupDoc, filter: &RestoreFilter) -> bool {
    if let Some(field) = &filter.must_not_exists_field {
        if doc_has_field(&doc.source, field) {
            return false;
        }
    }
    if let Some(field) = &filter.range_field {
        let value = backup::extract_quantile_value(&doc.source, field);
        let Some(value) = value else {
            return false;
        };
        if let Some(gte) = filter.gte {
            if value < gte {
                return false;
            }
        }
        if let Some(lt) = filter.lt {
            if value >= lt {
                return false;
            }
        }
    }
    true
}

fn validate_endpoint_for_backup(endpoint: &conf::Endpoint) -> Result<(), String> {
    if endpoint.has_backup_dir() {
        if !endpoint.get_url().is_empty() {
            return Err(format!(
                "endpoint '{}' has backup_dir and url set; remove url for backup endpoints",
                endpoint.get_name()
            ));
        }
        if endpoint.is_basic_auth() {
            return Err(format!(
                "endpoint '{}' has backup_dir and basic_auth set; remove auth for backup endpoints",
                endpoint.get_name()
            ));
        }
    } else if endpoint.get_url().is_empty() {
        return Err(format!(
            "endpoint '{}' missing url (required for ES endpoints)",
            endpoint.get_name()
        ));
    }
    Ok(())
}

fn get_endpoint<'a>(
    endpoints: &'a Vec<conf::Endpoint>,
    name: &String,
) -> Option<&'a conf::Endpoint> {
    endpoints
        .iter()
        .find(|endpoint| endpoint.get_name() == name)
}

fn apply_settings_overrides(settings_value: &mut serde_json::Value, index: &conf::Index) {
    if let Some(settings_val) = settings_value.get_mut("settings") {
        if let Some(index_val) = settings_val.get_mut("index") {
            index_val.as_object_mut().unwrap().insert(
                "number_of_shards".to_string(),
                index.get_number_of_shards().into(),
            );
            index_val.as_object_mut().unwrap().insert(
                "number_of_replicas".to_string(),
                index.get_number_of_replicas().into(),
            );
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_file(true)
        .with_line_number(true)
        .init();

    let matches = command!()
        .arg(
            Arg::new("config")
                .short('c')
                .long("config")
                .help("Sets a config file")
                .value_parser(value_parser!(PathBuf))
                .required(true),
        )
        .get_matches();

    info!("Application started!");

    let config_path = if let Some(value) = matches.get_one::<PathBuf>("config") {
        value.to_owned()
    } else {
        panic!("config path must be set!")
    };

    info!("Args config_path={:?}", config_path);

    let mut config: conf::Config;

    match conf::Config::with_layers(&[Layer::Toml(config_path.clone())]) {
        Ok(value) => {
            config = value;
        }
        Err(e) => {
            error!("Error loading config {:?}, error: {:?}", config_path, e);
            panic!("Failed to load config file with name {:?}!", config_path)
        }
    }

    if let Err(message) = config.resolve_endpoint_auth(&config_path) {
        panic!("Invalid endpoint configuration: {message}");
    }

    for endpoint in config.get_endpoints() {
        if let Err(message) = validate_endpoint_for_backup(endpoint) {
            error!("Invalid endpoint configuration: {}", message);
            panic!("Invalid endpoint configuration!");
        }
    }
    for index in config.get_indices() {
        if index.has_legacy_and_multiple_aliases() {
            error!(
                "Invalid index configuration for '{}': use either [indices.alias] or [[indices.aliases]], not both",
                index.get_name()
            );
            panic!("Invalid index alias configuration!");
        }
    }

    let backup_run_tag = format!(
        "{}-{:06}",
        timestamp::compact_micros_now(),
        std::process::id()
    );
    let mut backup_run_roots: HashMap<String, PathBuf> = HashMap::new();

    for index in config.get_indices() {
        let mut indices_names: Vec<String> = vec![];
        let mut alias_expanded = false;
        let mut alias_write_indices: HashMap<String, bool> = HashMap::new();
        // if index.is_multiple() {
        //     index_names.push(index.get_name().clone());
        //     info!("Copy multiple indices! ({:?})", index_names);
        // } else {
        //     index_names.push(index.get_name().clone());
        // }
        // for index_name in &index_names {
        // let index_name = index.get_name();
        let from = index.get_from();
        let to = index.get_to();

        let from_endpoint = get_endpoint(config.get_endpoints(), from)
            .unwrap_or_else(|| panic!("Missing endpoint '{}'", from));
        let to_endpoint = get_endpoint(config.get_endpoints(), to)
            .unwrap_or_else(|| panic!("Missing endpoint '{}'", to));

        if index.existing_index_copy().is_some() {
            if from_endpoint.has_backup_dir() || to_endpoint.has_backup_dir() {
                panic!("Content-only copy requires two Elasticsearch endpoints");
            }
            let source = utils::create_es_client(config.get_endpoints(), from)
                .await
                .expect("Create source Elasticsearch client failed");
            let destination = utils::create_es_client(config.get_endpoints(), to)
                .await
                .expect("Create destination Elasticsearch client failed");
            if let Err(err) = source.copy_into_existing(&destination, index).await {
                error!("Content-only copy failed: {err}");
                std::process::exit(1);
            }
            continue;
        }

        let from_backup = from_endpoint.has_backup_dir();
        let to_backup = to_endpoint.has_backup_dir();

        if from_backup && to_backup {
            panic!(
                "Both source and destination endpoints have backup_dir for index '{}'",
                index.get_name()
            );
        }

        let mut source_es_client = if !from_backup {
            let mut client = utils::create_es_client(config.get_endpoints(), from)
                .await
                .expect("Create source elastic client failed!");
            client.print_server_info(from);
            Some(client)
        } else {
            None
        };

        let mut destination_es_client = if !to_backup {
            let mut client = utils::create_es_client(config.get_endpoints(), to)
                .await
                .expect("Create destination elastic client failed!");
            client.print_server_info(to);
            Some(client)
        } else {
            None
        };

        let mut index_name_of_copy = match index.get_name_of_copy() {
            Some(name) => name.clone(),
            None => index.get_name().clone(),
        };

        if index.is_multiple() {
            if from_backup {
                panic!("Multiple index backup patterns are not supported from backup_dir");
            }
            indices_names = source_es_client
                .as_mut()
                .unwrap()
                .get_indices_names(&index.get_name())
                .await;
            info!(
                "Copying multiple indices ... {:?} ...",
                indices_names.iter().take(5).collect::<Vec<_>>()
            );
            // thread::sleep(Duration::from_secs(120));
        } else if !from_backup {
            if let Some(alias_indices) = source_es_client
                .as_mut()
                .unwrap()
                .resolve_alias_indices(&index.get_name())
                .await
            {
                alias_write_indices = source_es_client
                    .as_mut()
                    .unwrap()
                    .resolve_alias_write_indices(index.get_name())
                    .await
                    .unwrap_or_default();
                if alias_indices.len() > 1 {
                    alias_expanded = true;
                    indices_names = alias_indices;
                    info!(
                        "Alias {} expands to indices ... {:?} ...",
                        index.get_name(),
                        indices_names.iter().take(5).collect::<Vec<_>>()
                    );
                } else {
                    indices_names.push(index.get_name().clone());
                }
            } else {
                indices_names.push(index.get_name().clone());
            }
        } else {
            indices_names.push(index.get_name().clone());
        }

        let alias_target_base = index_name_of_copy.clone();
        let alias_expanded_total_docs = if alias_expanded && index.is_copy_content() {
            let mut total_docs = 0u64;
            for index_name in &indices_names {
                let count = source_es_client
                    .as_mut()
                    .unwrap()
                    .count_docs(index, index_name)
                    .await
                    .unwrap_or(0);
                total_docs = total_docs.saturating_add(count);
            }
            Some(total_docs)
        } else {
            None
        };
        let mut alias_expanded_processed_docs = 0u64;

        for (expanded_idx, index_name) in indices_names.iter().enumerate() {
            if index.is_multiple() {
                index_name_of_copy = index_name.clone();
            } else if alias_expanded {
                index_name_of_copy = build_expanded_index_name(
                    index.get_name(),
                    index_name,
                    &alias_target_base,
                    expanded_idx,
                );
            }

            if to_backup {
                let backup_dir = if let Some(existing) = backup_run_roots.get(to) {
                    existing.clone()
                } else {
                    let base = resolve_backup_dir(
                        config_path.as_path(),
                        to_endpoint.get_backup_dir().as_ref().unwrap(),
                    );
                    let run_root = match base.file_name().and_then(|name| name.to_str()) {
                        Some(name) if is_run_id_component(name) => base.clone(),
                        _ => base.join(&backup_run_tag),
                    };
                    backup_run_roots.insert(to.to_string(), run_root.clone());
                    run_root
                };
                let index_dir = backup_dir.join(index_name);
                let data_dir = index_dir.join("data");
                if let Err(err) = backup::ensure_dir(&data_dir) {
                    panic!("Failed to create backup directories: {:?}", err);
                }

                let backup_catalog_path = backup_dir.join("indices.json");

                let mapping = source_es_client
                    .as_mut()
                    .unwrap()
                    .fetch_mappings(index_name)
                    .await
                    .expect("Failed to fetch mappings");
                let (settings, original_shards, original_replicas) = source_es_client
                    .as_mut()
                    .unwrap()
                    .fetch_settings(index_name)
                    .await
                    .expect("Failed to fetch settings");

                let metadata_aliases = index
                    .get_aliases()
                    .iter()
                    .enumerate()
                    .map(|(alias_index, alias)| backup::BackupAlias {
                        name: alias.get_name().to_string(),
                        is_write_index: alias.get_is_write_index().or_else(|| {
                            if index.has_legacy_alias() && alias_index == 0 {
                                alias_write_indices.get(index_name).copied()
                            } else {
                                None
                            }
                        }),
                        remove_if_exists: alias.is_remove_if_exists(),
                    })
                    .collect::<Vec<_>>();
                let primary_alias = metadata_aliases.first();
                let mut metadata = BackupMetadata {
                    created_at: timestamp::now_rfc3339(),
                    from_endpoint: from.to_string(),
                    to_endpoint: to.to_string(),
                    index_name: index_name.to_string(),
                    name_of_copy: index.get_name_of_copy().clone(),
                    alias_name: primary_alias.map(|alias| alias.name.clone()),
                    alias_is_write_index: primary_alias.and_then(|alias| alias.is_write_index),
                    alias_remove_if_exists: primary_alias
                        .map(|alias| alias.remove_if_exists)
                        .unwrap_or(false),
                    aliases: metadata_aliases,
                    routing_field: index.get_routing_field().clone(),
                    pre_create_doc_ids: index.is_pre_create_doc_ids(),
                    pre_create_doc_source: index.get_pre_create_doc_source().to_string(),
                    scroll_mode: index.get_scroll_mode().clone(),
                    buffer_size: index.get_buffer_size(),
                    copy_mapping: index.is_copy_mapping(),
                    copy_content: index.is_copy_content(),
                    delete_if_exists: index.is_delete_if_exists(),
                    custom: index.get_custom().clone(),
                    original_number_of_shards: original_shards,
                    original_number_of_replicas: original_replicas,
                    docs_total: None,
                    quantile_field: None,
                    quantile_digest: None,
                };

                if let Err(err) =
                    backup::write_json_file(&index_dir.join("mappings.json"), &mapping)
                {
                    panic!("Failed to write mappings.json: {:?}", err);
                }
                if let Err(err) =
                    backup::write_json_file(&index_dir.join("settings.json"), &settings)
                {
                    panic!("Failed to write settings.json: {:?}", err);
                }

                if index.is_copy_content() {
                    let max_docs = index.get_buffer_size().max(1);
                    let mut writer = BackupChunkWriter::new(data_dir.clone(), max_docs);
                    let mut quantile_digest = index
                        .get_backup_quantile_field()
                        .as_ref()
                        .map(|field| (field.clone(), backup::QuantileDigest::new(200)));
                    source_es_client
                        .as_mut()
                        .unwrap()
                        .scroll_start(index, index_name)
                        .await;
                    while source_es_client.as_mut().unwrap().has_docs() {
                        let total = source_es_client.as_mut().unwrap().get_total_size();
                        let counter = source_es_client.as_mut().unwrap().get_docs_counter();
                        let (display_name, display_counter, display_total, percent) =
                            if let Some(expanded_total) = alias_expanded_total_docs {
                                let overall_counter =
                                    alias_expanded_processed_docs.saturating_add(counter);
                                let percent = if expanded_total > 0 {
                                    (overall_counter as f64 / expanded_total as f64) * 100.00
                                } else {
                                    0.00
                                };
                                (
                                    index.get_name().as_str(),
                                    overall_counter,
                                    expanded_total,
                                    percent,
                                )
                            } else {
                                let percent = if total > 0 {
                                    (counter as f64 / total as f64) * 100.00
                                } else {
                                    0.00
                                };
                                (index_name.as_str(), counter, total, percent)
                            };
                        info!(
                            "Iterate {} - docs {}/{} ({:.2} %)",
                            display_name, display_counter, display_total, percent
                        );
                        if let Some(docs) = source_es_client.as_mut().unwrap().get_docs() {
                            for doc in docs {
                                let source_value: serde_json::Value =
                                    serde_json::from_str(doc.get_source()).unwrap_or_default();
                                if let Some((field, digest)) = quantile_digest.as_mut() {
                                    if let Some(value) =
                                        backup::extract_quantile_value(&source_value, field)
                                    {
                                        digest.add(value);
                                    }
                                }
                                let backup_doc = BackupDoc {
                                    id: doc.get_id().to_string(),
                                    doc_type: doc.get_doc_type().to_string(),
                                    source: source_value,
                                };
                                if let Err(err) = writer.write_doc(&backup_doc) {
                                    panic!("Failed to write backup chunk: {:?}", err);
                                }
                            }
                        }
                        source_es_client.as_mut().unwrap().scroll_next(index).await;
                    }
                    let current_total = source_es_client.as_mut().unwrap().get_total_size();
                    alias_expanded_processed_docs =
                        alias_expanded_processed_docs.saturating_add(current_total);
                    metadata.docs_total = Some(current_total);
                    source_es_client.as_mut().unwrap().scroll_stop().await;
                    if let Err(err) = writer.finish() {
                        panic!("Failed to finish backup chunk: {:?}", err);
                    }
                    if let Some((field, digest)) = quantile_digest {
                        let centroids = digest.into_centroids();
                        if !centroids.is_empty() {
                            metadata.quantile_field = Some(field);
                            metadata.quantile_digest = Some(centroids);
                        }
                    }
                }

                let metadata = match backup::write_metadata_with_lock(
                    &index_dir.join("metadata.json"),
                    metadata,
                ) {
                    Ok(value) => value,
                    Err(err) => panic!("Failed to write metadata.json: {:?}", err),
                };

                let entry = BackupIndexEntry {
                    name: index_name.to_string(),
                    dir: index_name.to_string(),
                    created_at: timestamp::now_rfc3339(),
                    alias_name: metadata.alias_name.clone(),
                    docs_total: metadata.docs_total,
                };
                if let Err(err) =
                    backup::update_catalog_entry_with_lock(&backup_catalog_path, entry)
                {
                    warn!("Failed to update indices.json: {:?}", err);
                }

                info!("Backup completed for {}", index_name);
                continue;
            }

            if from_backup {
                let backup_dir = resolve_backup_dir(
                    config_path.as_path(),
                    from_endpoint.get_backup_dir().as_ref().unwrap(),
                );
                let index_dir = match backup::resolve_index_dir(&backup_dir, index_name) {
                    Ok(path) => path,
                    Err(err) => panic!("Failed to resolve backup index directory: {}", err),
                };
                let data_dir = index_dir.join("data");

                let metadata: backup::BackupMetadata =
                    backup::read_json_file(&index_dir.join("metadata.json"))
                        .expect("Failed to read metadata.json");
                let mapping: serde_json::Value =
                    backup::read_json_file(&index_dir.join("mappings.json"))
                        .expect("Failed to read mappings.json");
                let mut settings: serde_json::Value =
                    backup::read_json_file(&index_dir.join("settings.json"))
                        .expect("Failed to read settings.json");

                apply_settings_overrides(&mut settings, index);

                let mappings_value = mapping
                    .get("mappings")
                    .cloned()
                    .unwrap_or_else(|| mapping.clone());
                let settings_value = settings
                    .get("settings")
                    .cloned()
                    .unwrap_or_else(|| settings.clone());

                let dest_name = match index.get_name_of_copy() {
                    Some(name) => name,
                    None => index.get_name(),
                };

                if index.is_copy_mapping() {
                    let resp = destination_es_client
                        .as_mut()
                        .unwrap()
                        .create_index_with_mapping_settings(
                            dest_name,
                            &settings_value,
                            &mappings_value,
                        )
                        .await;
                    if let Some(value) = resp {
                        info!("Index mappings and settings (response: {})", value);
                    }
                } else if index.is_custom_mapping() {
                    let _ = destination_es_client
                        .as_mut()
                        .unwrap()
                        .apply_custom_mappings(index, &dest_name.to_string())
                        .await;
                }

                if index.is_copy_content() {
                    let files = backup::list_data_files(&data_dir)
                        .expect("Failed to list backup data files");
                    let max_docs = index.get_buffer_size().max(1) as usize;
                    let server_major_version = destination_es_client
                        .as_ref()
                        .unwrap()
                        .get_server_major_version();
                    let mut batch: Vec<backup::BackupDoc> = Vec::new();
                    let mut pre_created_ids: HashSet<String> = HashSet::new();
                    let restore_filter = index
                        .get_custom()
                        .as_ref()
                        .and_then(|custom| custom.get_query().as_ref())
                        .and_then(|query| parse_restore_filter(query.as_str()));

                    let mut total_docs = metadata.docs_total.unwrap_or(0);
                    if restore_filter.is_some() {
                        total_docs = 0;
                        for file in &files {
                            let docs = backup::read_backup_docs(file)
                                .expect("Failed to read backup data file");
                            for doc in docs {
                                if let Some(filter) = &restore_filter {
                                    if !doc_matches_filter(&doc, filter) {
                                        continue;
                                    }
                                }
                                total_docs += 1;
                            }
                        }
                    }

                    let mut processed_docs = 0u64;
                    for file in files {
                        let docs = backup::read_backup_docs(&file)
                            .expect("Failed to read backup data file");
                        for doc in docs {
                            if let Some(filter) = &restore_filter {
                                if !doc_matches_filter(&doc, filter) {
                                    continue;
                                }
                            }
                            batch.push(doc);
                            processed_docs += 1;
                            if batch.len() >= max_docs {
                                flush_restore_batch(
                                    &mut batch,
                                    dest_name,
                                    index,
                                    destination_es_client.as_mut().unwrap(),
                                    server_major_version,
                                    &mut pre_created_ids,
                                )
                                .await;
                                if total_docs > 0 {
                                    let percent =
                                        (processed_docs as f64 / total_docs as f64) * 100.0;
                                    info!(
                                        "Iterate {} - docs {}/{} ({:.2} %)",
                                        index_name, processed_docs, total_docs, percent
                                    );
                                } else {
                                    info!("Iterate {} - docs {}", index_name, processed_docs);
                                }
                            }
                        }
                    }
                    if !batch.is_empty() {
                        flush_restore_batch(
                            &mut batch,
                            dest_name,
                            index,
                            destination_es_client.as_mut().unwrap(),
                            server_major_version,
                            &mut pre_created_ids,
                        )
                        .await;
                    }
                    if total_docs > 0 {
                        let percent = (processed_docs as f64 / total_docs as f64) * 100.0;
                        info!(
                            "Iterate {} - docs {}/{} ({:.2} %)",
                            index_name, processed_docs, total_docs, percent
                        );
                    } else {
                        info!("Iterate {} - docs {}", index_name, processed_docs);
                    }
                }

                destination_es_client
                    .as_mut()
                    .unwrap()
                    .create_alias(index, dest_name, metadata.alias_is_write_index)
                    .await;

                info!("Restore completed for {}", index_name);
                continue;
            }

            if !index.is_multiple() {
                if index.is_copy_mapping() {
                    info!(
                        "Copying mapping for {} (from: {}, to: {})",
                        index_name, from, to
                    );
                    source_es_client
                        .as_mut()
                        .unwrap()
                        .copy_mappings_to(
                            destination_es_client.as_mut().unwrap(),
                            &index,
                            index_name,
                            &index_name_of_copy,
                        )
                        .await;
                } else if index.is_custom_mapping() {
                    info!(
                        "Copying custom mapping for {} (from: {}, to: {})",
                        index_name, from, to
                    );
                    source_es_client
                        .as_mut()
                        .unwrap()
                        .copy_custom_mappings_to(
                            destination_es_client.as_mut().unwrap(),
                            &index,
                            &index_name_of_copy,
                        )
                        .await;
                }
            }

            if index.is_copy_content() {
                info!(
                    "Copying index content {} (from: {}, to: {})",
                    index_name, from, to
                );

                let mut audit_builder: Option<AuditBuilder> = None;
                if let Some(conf_audit) = config.get_audit() {
                    let audit_file = conf_audit.get_file_name();
                    audit_builder = Some(AuditBuilder::new(audit_file).await);
                }

                source_es_client
                    .as_mut()
                    .unwrap()
                    .scroll_start(index, index_name)
                    .await;

                memory_stats!();

                while source_es_client.as_mut().unwrap().has_docs() {
                    let total = source_es_client.as_mut().unwrap().get_total_size();
                    let counter = source_es_client.as_mut().unwrap().get_docs_counter();
                    let (display_name, display_counter, display_total, display_percent) =
                        if let Some(expanded_total) = alias_expanded_total_docs {
                            let overall_counter =
                                alias_expanded_processed_docs.saturating_add(counter);
                            let percent = if expanded_total > 0 {
                                (overall_counter as f64 / expanded_total as f64) * 100.00
                            } else {
                                0.00
                            };
                            (
                                index.get_name().as_str(),
                                overall_counter,
                                expanded_total,
                                percent,
                            )
                        } else {
                            (
                                index_name.as_str(),
                                counter,
                                total,
                                (counter as f64 / total as f64) * 100.00,
                            )
                        };

                    info!(
                        "Iterate {} - docs {}/{} ({:.2} %)",
                        display_name, display_counter, display_total, display_percent
                    );

                    // pre create parent->child docs and post bulk insert docs
                    source_es_client
                        .as_mut()
                        .unwrap()
                        .copy_content_to(
                            destination_es_client.as_mut().unwrap(),
                            &index,
                            &index_name_of_copy,
                            &mut audit_builder,
                        )
                        .await;

                    // next docs?
                    source_es_client.as_mut().unwrap().scroll_next(index).await;

                    memory_stats!();
                }
                let current_total = source_es_client.as_mut().unwrap().get_total_size();
                alias_expanded_processed_docs =
                    alias_expanded_processed_docs.saturating_add(current_total);
                source_es_client.as_mut().unwrap().scroll_stop().await;
            } else {
                warn!(
                    "Copying index content for {} is disabled by config!",
                    index_name
                );
            }

            destination_es_client
                .as_mut()
                .unwrap()
                .create_alias(
                    index,
                    &index_name_of_copy,
                    alias_write_indices.get(index_name).copied(),
                )
                .await;

            memory_stats!();

            info!(
                "Copying index {} => {} done!",
                index_name, index_name_of_copy
            );
        }
    }

    info!("Application completed!");

    // Copy indices
}
