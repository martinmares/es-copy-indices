use super::{EsClient, inject_auth};
use crate::conf::{Index, matches_index_uuid, validate_content_destination_settings};
use reqwest::{Method, RequestBuilder};
use serde_json::{Value, json};
use tracing::{info, warn};

#[derive(Default)]
struct CopyTotals {
    created: u64,
    conflicts: u64,
    failed: u64,
}

impl EsClient {
    fn content_request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}{}", self.endpoint.get_url().trim_end_matches('/'), path);
        inject_auth(self.http_client.request(method, url), self.endpoint.clone())
    }

    async fn check_content_index(
        &self,
        name: &str,
        uuid: &str,
        destination: bool,
    ) -> Result<(), String> {
        let response = response_json(
            self.content_request(Method::GET, &format!("/{name}/_settings"))
                .query(&[(
                    "filter_path",
                    "*.settings.index.uuid,*.settings.index.blocks,*.settings.index.final_pipeline",
                )]),
            "index identity check",
        )
        .await?;
        if !matches_index_uuid(&response, name, uuid) {
            return Err(format!("index '{name}' is missing or its UUID changed"));
        }
        if destination {
            validate_content_destination_settings(&response, name)?;
        }
        Ok(())
    }

    pub(crate) async fn copy_into_existing(
        &self,
        destination: &EsClient,
        index: &Index,
    ) -> Result<(), String> {
        index.validate_existing_index_copy()?;
        let guard = index
            .existing_index_copy()
            .expect("content-only configuration");
        if guard.source_uuid == guard.destination_uuid {
            return Err("source and destination resolve to the same index".into());
        }
        let source = index.get_name();
        let target = index
            .get_name_of_copy()
            .as_deref()
            .expect("validated destination");
        self.check_content_index(source, &guard.source_uuid, false)
            .await?;
        destination
            .check_content_index(target, &guard.destination_uuid, true)
            .await?;

        let query = index
            .get_custom()
            .as_ref()
            .and_then(|custom| custom.get_query().as_deref())
            .map(serde_json::from_str::<Value>)
            .transpose()
            .map_err(|_| "invalid content-only source query".to_string())?
            .map(|body| {
                body.is_object()
                    .then_some(body)
                    .ok_or("source query must be an object")
            })
            .transpose()?
            .unwrap_or_else(|| json!({"match_all": {}}));
        let keep_alive = index.get_keep_alive();
        let mut page = response_json(
            self.content_request(Method::POST, &format!("/{source}/_search"))
                .query(&[
                    ("scroll", keep_alive.as_str()),
                    ("allow_partial_search_results", "false"),
                ])
                .json(&json!({
                    "size": index.get_buffer_size(),
                    "query": query,
                    "sort": ["_doc"],
                    "stored_fields": ["_routing"],
                    "_source": true,
                    "track_total_hits": true,
                })),
            "open source scroll",
        )
        .await?;
        let mut scroll_id = String::new();
        let mut totals = CopyTotals::default();
        let result = async {
            let expected = exact_hit_count(&page);
            loop {
                if let Some(id) = page["_scroll_id"].as_str().filter(|id| !id.is_empty()) {
                    scroll_id = id.to_owned();
                }
                if page["timed_out"].as_bool() != Some(false)
                    || page.pointer("/_shards/failed").and_then(Value::as_u64) != Some(0)
                    || page["terminated_early"].as_bool() == Some(true)
                {
                    return Err("source returned incomplete search results".to_string());
                }
                let expected = expected.ok_or("source did not provide an exact hit count")?;
                let hits = page
                    .pointer("/hits/hits")
                    .and_then(Value::as_array)
                    .ok_or("source scroll response has no hit list")?;
                if hits.is_empty() {
                    if totals.created + totals.conflicts != expected {
                        return Err(
                            "source scroll ended before all expected documents were processed"
                                .into(),
                        );
                    }
                    return Ok(());
                }
                if scroll_id.is_empty() {
                    return Err("source search did not return a scroll ID".into());
                }
                let body = create_bulk_body(
                    hits,
                    source,
                    index.get_routing_field().as_deref(),
                    guard.require_routing,
                )?;
                let bulk = response_json(
                    destination
                        .content_request(Method::POST, &format!("/{target}/_bulk"))
                        .query(&[
                            ("filter_path", "items.*.status,items.*.error.type"),
                            ("pipeline", "_none"),
                        ])
                        .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
                        .body(body),
                    "destination bulk create",
                )
                .await?;
                count_bulk_items(&bulk, hits.len(), &mut totals)?;
                let processed = totals.created + totals.conflicts;
                let percent = if expected == 0 {
                    0.0
                } else {
                    processed as f64 * 100.0 / expected as f64
                };
                info!("Iterate {source} - docs {processed}/{expected} ({percent:.2} %)");
                page = response_json(
                    self.content_request(Method::POST, "/_search/scroll")
                        .json(&json!({"scroll":keep_alive, "scroll_id":scroll_id})),
                    "read source scroll",
                )
                .await?;
            }
        }
        .await;

        if !scroll_id.is_empty() {
            if let Err(err) = response_json(
                self.content_request(Method::DELETE, "/_search/scroll")
                    .json(&json!({"scroll_id":[scroll_id]})),
                "close source scroll",
            )
            .await
            {
                warn!("{err}");
            }
        }
        info!(
            created = totals.created,
            conflicts = totals.conflicts,
            failed = totals.failed,
            "Content-only copy result for {source} => {target}"
        );
        result?;
        destination
            .check_content_index(target, &guard.destination_uuid, true)
            .await
    }
}

async fn response_json(request: RequestBuilder, operation: &str) -> Result<Value, String> {
    let response = request
        .send()
        .await
        .map_err(|err| format!("{operation}: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("{operation}: HTTP {}", response.status()));
    }
    response
        .json()
        .await
        .map_err(|_| format!("{operation}: invalid JSON response"))
}

fn exact_hit_count(page: &Value) -> Option<u64> {
    let total = page.pointer("/hits/total")?;
    if total.get("relation").and_then(Value::as_str) == Some("eq") {
        total["value"].as_u64()
    } else {
        total.as_u64()
    }
}

fn create_bulk_body(
    hits: &[Value],
    source: &str,
    routing_field: Option<&str>,
    require_routing: bool,
) -> Result<String, String> {
    let mut body = String::new();
    for hit in hits {
        if hit["_index"].as_str() != Some(source) {
            return Err("source scroll returned a document from a different index".into());
        }
        let id = hit["_id"].as_str().ok_or("source hit has no _id")?;
        let doc = hit
            .get("_source")
            .filter(|value| value.is_object())
            .ok_or("source hit has no usable _source")?;
        let routing = hit["_routing"]
            .as_str()
            .or_else(|| hit.pointer("/fields/_routing/0").and_then(Value::as_str));
        let child = routing_field.is_some_and(|field| doc.pointer(field).is_some());
        if (child || require_routing) && routing.is_none() {
            return Err("source hit requires routing but did not return _routing".into());
        }
        let mut meta = json!({"_id":id});
        if let Some(routing) = routing {
            meta["routing"] = json!(routing);
        }
        body.push_str(&json!({"create":meta}).to_string());
        body.push('\n');
        body.push_str(&doc.to_string());
        body.push('\n');
    }
    Ok(body)
}

fn count_bulk_items(response: &Value, size: usize, totals: &mut CopyTotals) -> Result<(), String> {
    let items = response["items"]
        .as_array()
        .filter(|items| items.len() == size)
        .ok_or("destination bulk reply does not account for every sent document")?;
    let mut first_error = None;
    for item in items {
        match item.pointer("/create/status").and_then(Value::as_u64) {
            Some(201) => totals.created += 1,
            Some(409)
                if item.pointer("/create/error/type").and_then(Value::as_str)
                    == Some("version_conflict_engine_exception") =>
            {
                totals.conflicts += 1
            }
            status => {
                totals.failed += 1;
                first_error.get_or_insert_with(|| {
                    format!(
                        "destination rejected a document (status {status:?}, type {})",
                        item.pointer("/create/error/type")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown")
                    )
                });
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_creates_preserve_routing_and_do_not_create_placeholders() {
        let hit = json!({"_index":"source", "_id":"child", "fields":{"_routing":["root"]},
                         "_source":{"join":{"name":"child","parent":"parent"}}});
        let body = create_bulk_body(&[hit.clone()], "source", Some("/join/parent"), false).unwrap();
        let lines: Vec<Value> = body
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            lines,
            [
                json!({"create":{"_id":"child","routing":"root"}}),
                hit["_source"].clone()
            ]
        );
        let mut without_routing = hit;
        without_routing.as_object_mut().unwrap().remove("fields");
        assert!(
            create_bulk_body(&[without_routing], "source", Some("/join/parent"), false).is_err()
        );
    }

    #[test]
    fn bulk_conflicts_are_distinct_from_failures() {
        let mut totals = CopyTotals::default();
        let reply = json!({"items":[{"create":{"status":201}},
            {"create":{"status":409,"error":{"type":"version_conflict_engine_exception"}}},
            {"create":{"status":400,"error":{"type":"document_parsing_exception"}}}]});
        assert!(count_bulk_items(&reply, 3, &mut totals).is_err());
        assert_eq!((totals.created, totals.conflicts, totals.failed), (1, 1, 1));
        assert!(count_bulk_items(&reply, 4, &mut totals).is_err());
    }
}
