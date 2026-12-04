use super::*;
use crate::conf::{ExistingIndexCopy, is_concrete_index_name, matches_index_uuid};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

type WizardError = (StatusCode, String);

#[derive(Template)]
#[template(path = "server/content_copy.html")]
struct ContentTemplate {
    base_path: String,
    version: &'static str,
    active_nav: &'static str,
    endpoints: Vec<EndpointView>,
    from_run: String,
    source: String,
    destination: String,
}

#[derive(Deserialize)]
pub(super) struct FromRun {
    from_run: Option<String>,
}

pub(super) async fn view(
    State(state): State<Arc<AppState>>,
    Query(query): Query<FromRun>,
) -> Result<Html<String>, WizardError> {
    let (source, destination) = if let Some(id) = &query.from_run {
        let runs = state.runs.read().await;
        let run = runs
            .runs
            .get(id)
            .filter(|run| run.run_mode == RunMode::Copy)
            .ok_or_else(|| bad("Previous copy run not found"))?;
        (run.src_endpoint.id.clone(), run.dst_endpoint.id.clone())
    } else {
        (String::new(), String::new())
    };
    Ok(Html(render_template(&ContentTemplate {
        base_path: template_base_path(&state),
        version: env!("CARGO_PKG_VERSION"),
        active_nav: "dashboard",
        endpoints: build_endpoint_views(&state)
            .into_iter()
            .filter(|endpoint| {
                state
                    .endpoints
                    .iter()
                    .any(|e| e.id == endpoint.id && e.backup_dir.is_none() && !e.prefix.is_empty())
            })
            .collect(),
        from_run: query.from_run.unwrap_or_default(),
        source,
        destination,
    })))
}

#[derive(Deserialize)]
pub(super) struct Selection {
    src_endpoint_id: String,
    dst_endpoint_id: String,
    from_run: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct CreateContentRun {
    #[serde(flatten)]
    endpoints: Selection,
    rows: Vec<SelectedPair>,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Deserialize)]
struct SelectedPair {
    source: String,
    source_uuid: String,
    destination: String,
    destination_uuid: String,
    allow_populated: bool,
    split_field: Option<String>,
    split_parts: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
struct IndexMetadata {
    #[serde(rename(deserialize = "index"))]
    name: String,
    uuid: String,
    #[serde(
        default,
        rename(deserialize = "docs.count"),
        deserialize_with = "doc_count"
    )]
    docs: Option<u64>,
    #[serde(skip_deserializing)]
    aliases: BTreeMap<String, AliasMember>,
}

fn doc_count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.and_then(|value| value.parse().ok()))
}

#[derive(Clone, Deserialize, Serialize)]
struct AliasMember {
    #[serde(default)]
    is_write_index: Option<bool>,
    #[serde(skip_deserializing)]
    implicit_write: bool,
}

#[derive(Deserialize)]
struct IndexAliases {
    aliases: BTreeMap<String, AliasMember>,
}

struct Inventory {
    indices: BTreeMap<String, IndexMetadata>,
    aliases: BTreeMap<String, BTreeMap<String, AliasMember>>,
}

#[derive(Serialize)]
pub(super) struct Preview {
    rows: Vec<PreviewRow>,
    destinations: Vec<IndexMetadata>,
    alias_groups: Vec<AliasGroup>,
}

#[derive(Serialize)]
struct AliasGroup {
    source: String,
    destination: String,
    source_members: usize,
    destination_members: usize,
    source_write: Option<String>,
    destination_write: Option<String>,
}

fn alias_write_index(members: &BTreeMap<String, AliasMember>) -> Option<String> {
    members.iter().find_map(|(name, role)| {
        (role.is_write_index == Some(true) || role.implicit_write).then(|| name.clone())
    })
}

#[derive(Serialize)]
struct PreviewRow {
    source: IndexMetadata,
    aliases: BTreeMap<String, AliasMember>,
    candidates: Vec<String>,
    generation_matches: BTreeSet<String>,
    suggested: Option<String>,
    reason: &'static str,
}

fn bad(message: impl Into<String>) -> WizardError {
    (StatusCode::BAD_REQUEST, message.into())
}

fn upstream(message: impl Into<String>) -> WizardError {
    (StatusCode::BAD_GATEWAY, message.into())
}

fn endpoint_pair<'a>(
    state: &'a AppState,
    selection: &Selection,
) -> Result<(&'a EndpointConfig, &'a EndpointConfig), WizardError> {
    let get_endpoint = |id: &str| {
        endpoint_by_id(state, id)
            .filter(|endpoint| {
                endpoint.backup_dir.is_none() && is_concrete_index_name(&endpoint.prefix)
            })
            .ok_or_else(|| bad("Choose an Elasticsearch endpoint with a concrete index prefix"))
    };
    let source = get_endpoint(&selection.src_endpoint_id)?;
    let destination = get_endpoint(&selection.dst_endpoint_id)?;
    if source.id == destination.id {
        return Err(bad("Source and destination must be different endpoints"));
    }
    if !source
        .tenants
        .iter()
        .any(|tenant| destination.tenants.contains(tenant))
    {
        return Err(bad("Source and destination must share a tenant"));
    }
    Ok((source, destination))
}

fn endpoint_get(
    state: &AppState,
    endpoint: &EndpointConfig,
    path: &str,
) -> reqwest::RequestBuilder {
    let mut request = state
        .client
        .get(format!("{}/{}", endpoint.url, path))
        .timeout(Duration::from_secs(30));
    if let Some(auth) = &endpoint.auth {
        request = request.basic_auth(&auth.username, auth.password.as_ref());
    }
    request
}

async fn get_json<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
    context: &str,
) -> Result<T, WizardError> {
    let response = request
        .send()
        .await
        .map_err(|err| upstream(format!("{context}: {err}")))?;
    if !response.status().is_success() {
        return Err(upstream(format!("{context}: HTTP {}", response.status())));
    }
    response
        .json()
        .await
        .map_err(|_| upstream(format!("{context}: invalid JSON response")))
}

async fn inventory(state: &AppState, endpoint: &EndpointConfig) -> Result<Inventory, WizardError> {
    let scope = format!("{}*", endpoint.prefix);
    let indices = endpoint_get(state, endpoint, &format!("_cat/indices/{scope}"))
        .query(&[("format", "json"), ("h", "index,uuid,docs.count")]);
    let aliases = endpoint_get(state, endpoint, &format!("{scope}/_alias"))
        .query(&[("allow_no_indices", "true")]);
    let (indices, aliases): (Vec<IndexMetadata>, BTreeMap<String, IndexAliases>) = tokio::try_join!(
        get_json(indices, "index inventory"),
        get_json(aliases, "alias inventory")
    )?;
    let mut indices: BTreeMap<_, _> = indices
        .into_iter()
        .filter(|index| {
            index.name.starts_with(&endpoint.prefix) && is_concrete_index_name(&index.name)
        })
        .map(|index| (index.name.clone(), index))
        .collect();
    for (index, collection) in aliases {
        if let Some(metadata) = indices.get_mut(&index) {
            metadata.aliases = collection.aliases;
        }
    }
    // Reuse the index catalogue for choices, but fetch aliases by name so a member
    // outside the endpoint prefix cannot make a multi-index alias appear single.
    let mut counts = HashMap::<String, usize>::new();
    if indices.values().any(|index| {
        index
            .aliases
            .keys()
            .any(|alias| alias.starts_with(&endpoint.prefix))
    }) {
        let request = endpoint_get(state, endpoint, &format!("_alias/{scope}"));
        let all: BTreeMap<String, IndexAliases> = get_json(request, "alias membership").await?;
        for member in all.into_values() {
            for alias in member.aliases.into_keys() {
                *counts.entry(alias).or_default() += 1;
            }
        }
    }
    let mut by_alias: BTreeMap<String, BTreeMap<String, AliasMember>> = BTreeMap::new();
    for (index, metadata) in &mut indices {
        for (alias, member) in &mut metadata.aliases {
            member.implicit_write =
                member.is_write_index.is_none() && counts.get(alias) == Some(&1);
            if alias.starts_with(&endpoint.prefix) {
                by_alias
                    .entry(alias.clone())
                    .or_default()
                    .insert(index.clone(), member.clone());
            }
        }
    }
    Ok(Inventory {
        indices,
        aliases: by_alias,
    })
}

fn migration_suffix<'a>(name: &'a str, alias: &str) -> Option<&'a str> {
    let remainder = name.strip_prefix(alias)?;
    let Some(stamp) = remainder.get(..16) else {
        return Some(remainder);
    };
    let bytes = stamp.as_bytes();
    if bytes[0] == b'-'
        && bytes[9] == b'-'
        && bytes[1..9]
            .iter()
            .chain(&bytes[10..])
            .all(u8::is_ascii_digit)
        && remainder
            .get(16..)
            .is_some_and(|tail| tail.is_empty() || tail.starts_with(['_', '-']))
    {
        return remainder.get(16..);
    }
    Some(remainder)
}

fn build_preview(
    source: Inventory,
    destination: Inventory,
    source_prefix: &str,
    destination_prefix: &str,
    prior: &BTreeSet<(String, String)>,
) -> Preview {
    let destination_alias = |alias: &str| {
        format!(
            "{destination_prefix}{}",
            alias.strip_prefix(source_prefix).unwrap_or(alias)
        )
    };
    let alias_groups = source
        .aliases
        .iter()
        .map(|(alias, members)| {
            let other_alias = destination_alias(alias);
            let targets = destination.aliases.get(&other_alias);
            AliasGroup {
                source: alias.clone(),
                destination: other_alias,
                source_members: members.len(),
                destination_members: targets.map_or(0, BTreeMap::len),
                source_write: alias_write_index(members),
                destination_write: targets.and_then(alias_write_index),
            }
        })
        .collect();
    let rows = source
        .indices
        .into_values()
        .map(|index| {
            let mut aliases = BTreeMap::new();
            let mut candidates = BTreeSet::new();
            let mut exact = BTreeSet::new();
            let mut suffix = BTreeSet::new();
            for (alias, members) in &source.aliases {
                let Some(role) = members.get(&index.name) else {
                    continue;
                };
                aliases.insert(alias.clone(), role.clone());
                let other_alias = destination_alias(alias);
                let Some(targets) = destination.aliases.get(&other_alias) else {
                    continue;
                };
                for name in targets.keys() {
                    candidates.insert(name.clone());
                    if index.name == *name {
                        exact.insert(name.clone());
                    }
                    if migration_suffix(&index.name, alias)
                        .is_some_and(|source| migration_suffix(name, &other_alias) == Some(source))
                    {
                        suffix.insert(name.clone());
                    }
                }
            }
            let from_run: BTreeSet<_> = prior
                .iter()
                .filter_map(|(name, target)| {
                    let same_member = name == &index.name
                        || source.aliases.get(name).is_some_and(|members| {
                            members.len() == 1 && members.contains_key(&index.name)
                        });
                    (same_member && candidates.contains(target)).then(|| target.clone())
                })
                .collect();
            let generation_matches: BTreeSet<_> = exact.union(&suffix).cloned().collect();
            let (suggested, reason) = if from_run.len() == 1 {
                (from_run.into_iter().next(), "Previous run")
            } else if from_run.len() > 1 {
                (None, "Ambiguous run history")
            } else if exact.len() == 1 {
                (exact.into_iter().next(), "Exact index name")
            } else if suffix.len() == 1 {
                (suffix.into_iter().next(), "Matching generation")
            } else if generation_matches.len() > 1 {
                (None, "Multiple generation matches")
            } else if candidates.is_empty() {
                (None, "No alias-linked target")
            } else {
                (None, "Alias match only")
            };
            PreviewRow {
                source: index,
                aliases,
                candidates: candidates.into_iter().collect(),
                generation_matches,
                suggested,
                reason,
            }
        })
        .collect();
    Preview {
        rows,
        destinations: destination.indices.into_values().collect(),
        alias_groups,
    }
}

async fn prior_pairs(
    state: &AppState,
    selection: &Selection,
) -> Result<BTreeSet<(String, String)>, WizardError> {
    let Some(id) = &selection.from_run else {
        return Ok(BTreeSet::new());
    };
    let paths = {
        let runs = state.runs.read().await;
        let run = runs
            .runs
            .get(id)
            .filter(|run| {
                run.run_mode == RunMode::Copy
                    && run.src_endpoint.id == selection.src_endpoint_id
                    && run.dst_endpoint.id == selection.dst_endpoint_id
            })
            .ok_or_else(|| bad("Previous run does not match these endpoints"))?;
        run.jobs
            .values()
            .filter(|job| matches!(job.status, JobStatus::Succeeded))
            .map(|job| (job.config_path.clone(), job.stdout_path.clone()))
            .collect::<Vec<_>>()
    };
    let mut pairs = BTreeSet::new();
    for (config, log) in paths {
        let Ok(text) = tokio::fs::read_to_string(config).await else {
            continue;
        };
        let Ok(value) = toml::from_str::<toml::Value>(&text) else {
            continue;
        };
        let skipped = value
            .get("indices")
            .and_then(toml::Value::as_array)
            .is_some_and(|items| {
                items.len() == 1
                    && items[0].get("copy_content").and_then(toml::Value::as_bool) == Some(false)
            });
        if !skipped {
            continue;
        }
        let Ok(file) = tokio::fs::File::open(log).await else {
            continue;
        };
        let mut lines = BufReader::new(file).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let line = strip_ansi_codes(&line);
            let Some((_, pair)) = line.split_once("Copying index ") else {
                continue;
            };
            let Some((src, dst)) = pair
                .strip_suffix(" done!")
                .and_then(|p| p.split_once(" => "))
            else {
                continue;
            };
            if is_concrete_index_name(src) && is_concrete_index_name(dst) {
                pairs.insert((src.to_owned(), dst.to_owned()));
            }
        }
    }
    Ok(pairs)
}

pub(super) async fn preview(
    State(state): State<Arc<AppState>>,
    Query(selection): Query<Selection>,
) -> Result<Json<Preview>, WizardError> {
    let (source, destination) = endpoint_pair(&state, &selection)?;
    let (sources, destinations, prior) = tokio::try_join!(
        inventory(&state, source),
        inventory(&state, destination),
        prior_pairs(&state, &selection),
    )?;
    Ok(Json(build_preview(
        sources,
        destinations,
        &source.prefix,
        &destination.prefix,
        &prior,
    )))
}

fn validate_name(endpoint: &EndpointConfig, name: &str) -> Result<(), WizardError> {
    if !is_concrete_index_name(name) || !name.starts_with(&endpoint.prefix) {
        return Err(bad(format!(
            "'{name}' is not a concrete index within the configured prefix"
        )));
    }
    Ok(())
}

async fn checked_mapping(
    state: &AppState,
    endpoint: &EndpointConfig,
    index: &str,
    uuid: &str,
    destination: bool,
) -> Result<Value, WizardError> {
    let settings = endpoint_get(state, endpoint, &format!("{index}/_settings")).query(&[(
        "filter_path",
        "*.settings.index.uuid,*.settings.index.blocks,*.settings.index.final_pipeline",
    )]);
    let mapping = endpoint_get(state, endpoint, &format!("{index}/_mapping"));
    let (settings, mapping): (Value, Value) = tokio::try_join!(
        get_json(settings, "index identity"),
        get_json(mapping, "index mapping")
    )?;
    if !matches_index_uuid(&settings, index, uuid) {
        return Err(bad(format!(
            "'{index}' no longer resolves to the selected concrete index"
        )));
    }
    if destination {
        crate::conf::validate_content_destination_settings(&settings, index).map_err(bad)?;
    }
    mapping
        .get(index)
        .and_then(|value| value.get("mappings"))
        .cloned()
        .filter(Value::is_object)
        .ok_or_else(|| upstream(format!("mapping missing for '{index}'")))
}

fn join_definition<'a>(mapping: &'a Value, routing: &str) -> Option<&'a Value> {
    let path = routing.strip_prefix('/')?.strip_suffix("/parent")?;
    let mut field = mapping;
    for part in path.split('/') {
        field = field.get("properties")?.get(part)?;
    }
    field.get("relations")
}

async fn verify_pair(
    state: &AppState,
    source: &EndpointConfig,
    destination: &EndpointConfig,
    row: SelectedPair,
) -> Result<InputIndex, WizardError> {
    validate_name(source, &row.source)?;
    validate_name(destination, &row.destination)?;
    if row.source_uuid == row.destination_uuid {
        return Err(bad("Source and destination cannot be the same index"));
    }
    let count = endpoint_get(state, destination, &format!("{}/_count", row.destination));
    let (source_mapping, destination_mapping, count): (Value, Value, Value) = tokio::try_join!(
        checked_mapping(state, source, &row.source, &row.source_uuid, false),
        checked_mapping(
            state,
            destination,
            &row.destination,
            &row.destination_uuid,
            true
        ),
        get_json(count, "destination document count"),
    )?;
    if count.pointer("/_shards/failed").and_then(Value::as_u64) != Some(0) {
        return Err(upstream("Destination count has failed shards"));
    }
    let docs = count["count"]
        .as_u64()
        .ok_or_else(|| upstream("Destination count is missing"))?;
    if docs > 0 && !row.allow_populated {
        return Err(bad(format!(
            "'{}' contains {docs} documents; confirm this populated target",
            row.destination
        )));
    }
    if source_mapping
        .pointer("/_source/enabled")
        .and_then(Value::as_bool)
        == Some(false)
    {
        return Err(bad(format!("'{}' does not store _source", row.source)));
    }
    let mut source_routing = None;
    let mut destination_routing = None;
    let mut date_fields = Vec::new();
    inspect_wizard_mapping(&source_mapping, "", &mut source_routing, &mut date_fields);
    inspect_wizard_mapping(
        &destination_mapping,
        "",
        &mut destination_routing,
        &mut Vec::new(),
    );
    if source_routing != destination_routing
        || source_routing.as_deref().is_some_and(|field| {
            join_definition(&source_mapping, field) != join_definition(&destination_mapping, field)
        })
    {
        return Err(bad(format!(
            "Join mappings differ for '{}' and '{}'",
            row.source, row.destination
        )));
    }
    let require_routing = [&source_mapping, &destination_mapping]
        .into_iter()
        .any(|mapping| {
            mapping
                .pointer("/_routing/required")
                .and_then(Value::as_bool)
                == Some(true)
        });
    let split = match (row.split_field, row.split_parts) {
        (None, None) => None,
        (Some(field_name), Some(number_of_parts))
            if (2..=20).contains(&number_of_parts)
                && date_fields
                    .iter()
                    .any(|field| field.replace('/', ".") == field_name) =>
        {
            Some(SplitConfig {
                field_name,
                number_of_parts,
            })
        }
        _ => {
            return Err(bad(format!(
                "'{}' needs a detected date field and 2–20 split parts",
                row.source
            )));
        }
    };
    Ok(InputIndex {
        name: row.source,
        buffer_size: 500,
        copy_content: true,
        copy_mapping: false,
        delete_if_exists: false,
        routing_field: source_routing,
        number_of_shards: None,
        number_of_replicas: None,
        dest_name: Some(row.destination),
        alias_name: None,
        aliases: Vec::new(),
        use_dest_name_as_is: true,
        use_alias_name_as_is: false,
        alias_enabled: false,
        alias_remove_if_exists: None,
        use_src_prefix: false,
        use_dst_prefix: false,
        use_from_suffix: false,
        split,
        custom: None,
        existing_index_copy: Some(ExistingIndexCopy {
            source_uuid: row.source_uuid,
            destination_uuid: row.destination_uuid,
            require_routing,
        }),
    })
}

pub(super) async fn create(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CreateContentRun>,
) -> Result<Redirect, WizardError> {
    let (source, destination) = endpoint_pair(&state, &payload.endpoints)?;
    if payload.rows.is_empty() {
        return Err(bad("Select at least one source and destination pair"));
    }
    let mut sources = HashSet::new();
    let mut destinations = HashSet::new();
    for row in &payload.rows {
        if !sources.insert(&row.source) || !destinations.insert(&row.destination) {
            return Err(bad(
                "Each source and target can appear only once in the run",
            ));
        }
    }
    let mut indices = Vec::new();
    for row in payload.rows {
        indices.push(verify_pair(&state, source, destination, row).await?);
    }
    let template = TemplateConfig {
        id: "content-copy".to_string(),
        name: "Copy content into existing indices".to_string(),
        path: PathBuf::new(),
        number_of_replicas: None,
        indices,
        tenants: source.tenants.clone(),
    };
    let id = create_run_state_with_filter(
        &state,
        &template,
        source,
        destination,
        payload.dry_run,
        Some(String::new()),
        Some(String::new()),
        None,
        RunMode::Content,
    )
    .await
    .map_err(bad)?;
    Ok(Redirect::to(&with_base(&state, &format!("/runs/{id}"))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_inventory(alias: &str, names: &[&str]) -> Inventory {
        let role = AliasMember {
            is_write_index: Some(false),
            implicit_write: false,
        };
        let indices = names
            .iter()
            .map(|name| {
                (
                    name.to_string(),
                    IndexMetadata {
                        name: name.to_string(),
                        uuid: format!("uuid-{name}"),
                        docs: Some(0),
                        aliases: BTreeMap::from([(alias.into(), role.clone())]),
                    },
                )
            })
            .collect();
        let members = names
            .iter()
            .map(|name| (name.to_string(), role.clone()))
            .collect();
        Inventory {
            indices,
            aliases: BTreeMap::from([(alias.into(), members)]),
        }
    }

    #[test]
    fn migration_suffix_keeps_generation_and_ignores_only_copy_timestamp() {
        for (name, suffix) in [
            ("prodorder-20261203-223505_warm_202602", "_warm_202602"),
            (
                "prodorder-20261203-223505_20251111_095300",
                "_20251111_095300",
            ),
            ("prodorder_warm_202602", "_warm_202602"),
            ("prodorder-20261203-223505", ""),
            ("prodorder-20261203-223505x", "-20261203-223505x"),
        ] {
            assert_eq!(migration_suffix(name, "prodorder"), Some(suffix));
        }
    }

    #[test]
    fn previous_run_disambiguates_only_a_current_shared_alias_member() {
        let sources = || test_inventory("src-order", &["src-order_warm_202602"]);
        let targets = || {
            test_inventory(
                "dst-order",
                &[
                    "dst-order-20261203-223505_warm_202602",
                    "dst-order-20261204-110000_warm_202602",
                ],
            )
        };
        let preview = build_preview(sources(), targets(), "src", "dst", &BTreeSet::new());
        assert!(preview.rows[0].suggested.is_none());
        assert_eq!(preview.rows[0].reason, "Multiple generation matches");
        let history = BTreeSet::from([
            (
                "src-order".to_string(),
                "dst-order-20261203-223505_warm_202602".to_string(),
            ),
            ("src-order".to_string(), "dst-order-removed".to_string()),
        ]);
        let preview = build_preview(sources(), targets(), "src", "dst", &history);
        assert_eq!(preview.rows[0].reason, "Previous run");
        assert_eq!(
            preview.rows[0].suggested.as_deref(),
            Some("dst-order-20261203-223505_warm_202602")
        );
        assert_eq!(
            preview.destinations[0].aliases["dst-order"].is_write_index,
            Some(false)
        );
    }

    #[test]
    fn alias_groups_expose_collapsed_membership_without_suggesting_a_false_match() {
        let historical = "src-history-000001";
        let writer = "src-history-000002";
        let recovered = "dst-history-recovered-000001";
        let mut source = test_inventory("src-history", &[historical, writer]);
        let mut destination = test_inventory("dst-history", &[recovered]);
        source
            .aliases
            .get_mut("src-history")
            .unwrap()
            .get_mut(writer)
            .unwrap()
            .is_write_index = Some(true);
        destination
            .aliases
            .get_mut("dst-history")
            .unwrap()
            .get_mut(recovered)
            .unwrap()
            .is_write_index = Some(true);
        source.aliases.insert(
            "src-history-active".into(),
            BTreeMap::from([(writer.into(), source.aliases["src-history"][writer].clone())]),
        );

        let preview = build_preview(source, destination, "src", "dst", &BTreeSet::new());
        let group = &preview.alias_groups[0];
        assert_eq!(group.destination, "dst-history");
        assert_eq!((group.source_members, group.destination_members), (2, 1));
        assert_eq!(group.source_write.as_deref(), Some(writer));
        assert_eq!(group.destination_write.as_deref(), Some(recovered));
        assert_eq!(preview.alias_groups[1].destination_members, 0);
        assert_eq!(preview.rows.len(), 2);
        assert_eq!(preview.rows[1].aliases.len(), 2);
        for row in &preview.rows {
            assert_eq!(row.candidates, [recovered]);
            assert!(row.generation_matches.is_empty());
            assert!(row.suggested.is_none());
            assert_eq!(row.reason, "Alias match only");
        }
    }
}
