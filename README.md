# es-copy-indices

CLI utility for copying Elasticsearch indices between clusters, including mappings, settings, aliases, and documents. It supports both the classic scroll API and the newer PIT-based "scrolling search" (PIT + `search_after`).

## Features
- Copy mappings and settings to the destination index (or use a custom JSON file).
- Copy documents with scroll API or scrolling search; optional auto-fallback.
- Optional alias creation/removal.
- Supports wildcard index patterns (`multiple = true`).
- Basic auth and custom root certificates for HTTPS.
- Audit log for bulk requests and responses.

## Requirements
- Rust toolchain (stable).
- Access to source and destination Elasticsearch clusters.

## Build

```bash
cargo build --release
```

Cross-platform release builds are available through `just`:

```bash
just build-macos        # aarch64-apple-darwin
just build-linux        # x86_64-unknown-linux-musl via cargo-zigbuild
just build-linux-arm64  # aarch64-unknown-linux-musl via cargo-zigbuild
just build-windows      # x86_64-pc-windows-gnu
```

`just build-all` builds all four targets. The Linux recipes require `zig` and
`cargo-zigbuild`; the relevant Rust targets and cross-linkers must be installed.

## Integration Test (Docker)
This repo includes a minimal docker-compose based integration test for ES 7.x.

```bash
./integration/run.sh
```

It will:
1) start two local ES nodes (source/destination),
2) seed a test index,
3) run a copy,
4) run backup to disk,
5) restore into a new index,
6) verify doc counts (including a routing parent/child test), then shut everything down.

There is also a server-side Wizard Mode E2E test:

```bash
./integration/run-wizard-e2e.sh
```

It starts the web server against the same local ES nodes, creates a Wizard run through
the HTTP API, verifies generated split TOML configs for `routing_field` and
`write_existing`, starts the generated split stage, and checks that documents are
copied into an existing destination write alias. It also verifies that overlapping
source aliases are expanded into a deduplicated set of physical indices, split jobs do
not copy an index twice, and alias membership plus `is_write_index` are preserved. If
the Wizard shard count is left on `inherit`, each expanded physical index keeps its
source `number_of_shards`; an explicit global or per-index Wizard override still wins.

## Usage
```bash
RUST_LOG=info ./target/release/es-copy-indices -c ./conf/main.toml
```

## Backup/Restore Mode (CLI)
`es-copy-indices` can back up indices to disk or restore them back to Elasticsearch without running a proxy. The mode is detected by `backup_dir` on the endpoint:

- **Backup**: destination endpoint has `backup_dir`.
- **Restore**: source endpoint has `backup_dir`.
- Both endpoints with `backup_dir` is invalid.

Backup endpoints must omit `url` and `auth`. TLS settings are ignored for backup endpoints.

When running **backup**, the tool creates a unique subdirectory under `backup_dir` (timestamp + pid) and writes all index backups there. When running **restore**, point `backup_dir` to the specific backup subdirectory you want to restore.

### Backup layout
```
<backup_root>/
  indices.json
  <index_name>/
    metadata.json
    mappings.json
    settings.json
    data/
      000000-YYYYMMDD-HHMMSS-ffffff.jsonl.zst
      000001-YYYYMMDD-HHMMSS-ffffff.jsonl.zst
```

Each `data/*.jsonl.zst` contains NDJSON documents (one JSON per line), compressed with zstd.  
`metadata.json` includes routing settings, alias settings, and other useful fields for audit/restore. When `backup_quantile_field` is set, it also stores a compact digest (as a JSON array) for approximate percentile calculations during restore.

### Backup example
```toml
[[endpoints]]
name = "es-source"
url = "https://source-es:9200"
root_certificates = "./certs"

[[endpoints]]
name = "backup"
backup_dir = "./backups"

[[indices]]
from = "es-source"
to = "backup"
name = "my-index-*"
multiple = true
buffer_size = 50 # docs per backup chunk
copy_mapping = true
copy_content = true
```

### Restore example
```toml
[[endpoints]]
name = "backup"
backup_dir = "./backups"

[[endpoints]]
name = "es-destination"
url = "https://dest-es:9200"
root_certificates = "./certs"

[[indices]]
from = "backup"
to = "es-destination"
name = "my-index-2025-09"
name_of_copy = "my-index-2025-09-restore"
number_of_shards = 1
number_of_replicas = 0
copy_mapping = true
copy_content = true
```

Notes:
- In backup/restore mode, `buffer_size` is treated as **documents per backup chunk**.
- Restore re-chunks the backup data to match the **destination** `buffer_size` (it may differ from the backup chunk size).
- `name_of_copy` is ignored during backup (the backup directory uses the source index name).
- Restore uses `number_of_shards`/`number_of_replicas` from the config, not the backup settings.
- `backup_quantile_field` (optional) records a compact digest in `metadata.json` for approximate percentiles. The field can be a JSON Pointer (e.g. `/joinField/parent`) or a dotted path (e.g. `@timestamp` or `payload.timestamp`).
- When an index has `split`, backup runs create multiple split jobs, but all chunks are written into the same index backup directory (so the backup stays a single index).

## Server Mode (`es-copy-indices-server`)
The server wraps `es-copy-indices` with a web UI for running many jobs in parallel, splitting large indices by date, and tracking logs/progress. It reads endpoints from a main config file and index templates from a directory.

### Build
```bash
cargo build --bin es-copy-indices-server
```

### Run
```bash
./target/debug/es-copy-indices-server \
  --main-config ./conf/main-server.toml \
  --env-templates ./conf/templates \
  --root-certificates ./certs \
  --runs-dir ./runs \
  --bind 127.0.0.1:8080
```

### main-server.toml
```toml
[[endpoints]]
  name = "Reference environment"
  url = "https://es-ref.example.com:9200"
  prefix = "example-ref-"
  keep_alive = "10m"
  auth = { username = "empty", password = "empty" }

[[endpoints]]
  name = "Test environment"
  url = "https://es-test.example.com:9200"
  prefix = "example-test-"
  keep_alive = "10m"
  auth = { username = "empty", password = "empty" }
```

Notes:
- Endpoints without `auth` or `auth_file` use no basic auth.
- `prefix` is concatenated directly (`prefix + index_name`) to match legacy index naming.
- `keep_alive` is a per-endpoint default used when generating the final TOML for jobs.
- `number_of_replicas` is defined in templates (see below). If a template does not set it, the server falls back to the endpoint default (0 unless specified).

#### Elasticsearch credentials

Choose one of these forms for an endpoint:

```toml
# Inline values (legacy configuration)
auth = { username = "elastic", password = "example-password" }

# Separate UTF-8 files with one value each
auth = { username_file = "secrets/es-user", password_file = "secrets/es-password" }

# Environment variable names (set in the server's environment)
auth = { username_env_name = "NAC_ES_USERNAME", password_env_name = "NAC_ES_PASSWORD" }

# One TOML file containing both credentials
auth_file = "secrets/nac-es.toml"
```

For `auth_file`, the file contains top-level fields:

```toml
username = "elastic"
password = "example-password"
```

Each value in `auth` can come from its own source. For example, use
`auth = { username = "elastic", password_file = "/run/secrets/es-password" }`
to keep only the password in a separate file. Configure exactly one username
source and at most one password source. An endpoint with `auth_file` cannot
also have `auth`. From each single-value file, one trailing LF or CRLF is removed
if present. Other characters, including spaces, are preserved.

In the server's main TOML file, paths such as `secrets/es-user` or
`.secrets/es-user` are relative to the working directory from which the
server starts. Use `./secrets/es-user` or `../secrets/es-user` to resolve
relative to the main TOML file's directory. Absolute paths are unchanged.
If an existing config relied on a bare path relative to the TOML file, prefix
that path with `./`.

The server validates and reads credentials at startup. When a job is generated,
external credentials remain file paths or environment variable names, including
in the run export.
File references use absolute paths. Jobs load the values at startup and inherit
the server's environment. To run an exported job elsewhere, make the referenced
files and variables available there, or update the references. Restart the
server after rotating credentials so its own requests use the new values too.
Keep credential files outside version control and readable by the server
account. Inline credentials are still stored in the generated job TOML.

HTTPS example with self-signed certs:
```toml
[[endpoints]]
  name = "PROD TLS"
  url = "https://es-prod.example.com:9200"
  prefix = "example-prod-"
  keep_alive = "10m"
  auth = { username = "elastic", password = "secret" }
```

Run with CA bundle:
```bash
./target/debug/es-copy-indices-server \
  --main-config ./conf/main-server.toml \
  --env-templates ./conf/templates \
  --root-certificates ./certs
```

If you must bypass TLS validation for percentile queries and generated jobs:
```bash
./target/debug/es-copy-indices-server \
  --main-config ./conf/main-server.toml \
  --env-templates ./conf/templates \
  --insecure
```

### Templates directory (`--env-templates`)
Each template file contains only `[[indices]]` (no `[env]`). Optional metadata lives under `[global]`.

Example `./conf/templates/normal.toml`:
```toml
[global]
  name = "Zero replicas"
  number_of_replicas = 0

[[indices]]
  name = "ticket"
  buffer_size = 2500
  number_of_shards = 10
  routing_field = "/joinField/parent"

  [indices.split]
    field_name = "whenInserted"
    number_of_parts = 10
```

The template name shown in UI is:
- `global.name` if present,
- otherwise the file name.

Template replica defaults:
- `global.number_of_replicas` sets a default for every index in the template.
- `indices.number_of_replicas` overrides the global default per index.

### UI flow
- Dashboard (home) lists runs and updates via SSE (no page refresh).
- Create New Run opens a modal where you select:
  - source endpoint
  - destination endpoint
  - template
- Optional per-run overrides:
  - `index_copy_suffix` (empty disables the suffix)
  - `alias_suffix` (empty disables the suffix)
- Optional Dry run skips `es-copy-indices` execution and marks jobs succeeded (for testing).
- If source == destination, a warning is shown (allowed).
- Dashboard concurrency controls let you adjust the live queue limit (up/down). Running and queued totals are always visible.
- Run details show `SRC → DST + template`, suffixes, and per-stage tables for jobs.
- Each run card has a Remove button (with confirmation) and optional Stop All Jobs (stops running + queued).
- Run page actions: Export run ZIP (configs/logs/metadata) and Retry Failed jobs.
- Logs stream via SSE with ANSI color support, per-stream filtering, and copy-to-clipboard.
- Exported ZIP strips ANSI escape codes from `runs/<id>/logs/*.log` for readability.
- Status page shows CPU/memory and load graphs for host + process.
- Jobs page lists all jobs across all runs with filters (run dropdown, name substring, status OR checkboxes).

### Status page metrics (overview)
The `/status` page shows live host + application resource usage. Values update via SSE.

Top cards:
- **Host CPU**: total CPU utilization of the entire machine (percent).
- **Server CPU**: CPU used by the `es-copy-indices-server` process only (percent).
- **Child processes CPU**: combined CPU of all spawned `es-copy-indices` jobs (percent).
- **Total CPU**: Server CPU + Child processes CPU (percent).
- **Host Memory**: host memory used / total (MB).
- **Server Memory**: memory used by the server process (MB).
- **Child processes Memory**: combined memory of all job processes (MB).
- **Total Memory**: server + child processes (MB).
- **Running Jobs / Queued Jobs**: current job counts.
- **Load 1/5/15**: system load averages (compare to CPU core count).

Charts:
- **CPU Usage (last 10 min)**: Server CPU, Child processes CPU, Total CPU (percent).
- **Total vs Host CPU (last 10 min)**: Host CPU vs Total CPU (percent).
- **Memory Usage (last 10 min)**: Server/Child/Total memory (MB).
- **Load Average (last 10 min)**: 1/5/15 minute load averages (not percent).

### Support helpers
- Export run ZIP to share configs/logs/metadata with L2 support.
- Retry Failed to re-run only the failed jobs without rebuilding the run.
- Dry run to validate pipelines without touching Elasticsearch.
- Log filter + copy to clipboard for fast diagnostics.
- Dry run redacts secrets in the config/env output by default. Even with
  `--no-redact-logs`, variables referenced by `username_env_name` or
  `password_env_name` stay masked.

### Copy content into existing indices

Open **Content only** in the dashboard's **Copy Run** group, or **Copy content**
from a previous Copy run to use its recorded pairs as matching hints. Both
endpoints must have a configured index prefix and share a tenant.

Compare the endpoints, select concrete source and destination pairs, and create
a run. The matrix suggests pairs behind a shared alias using run history, exact
names or matching index generations. Empty matches can be selected in bulk.
Other pairs can be entered manually, and a populated destination needs explicit
confirmation. Run creation validates the destination count and the UUIDs of both
indices. Each job checks the expected UUIDs again before copying.

Jobs use Bulk `create` with the original document ID and Elasticsearch routing.
Version conflicts leave existing documents in place and appear separately in
the job log. Other Bulk item failures fail the job. The runner issues no index,
mapping, settings or alias management operations in this mode. It bypasses the
default ingest pipeline and rejects a destination with a final pipeline. For
production, a destination account with `create_doc` plus the read privileges
needed for preview is sufficient. Exclude `auto_configure` and index-creation
privileges to prevent automatic index creation or mapping updates.

Optional date splits create jobs for the date ranges and for documents without
a date. All jobs in the split write to the same selected destination. A source
with active writes should be quiesced if the count must represent a fixed
migration snapshot across separate split jobs.

### Routes
- `/` (Dashboard), plus aliases `/dashboard` and `/runs`.
- `/runs/<id>` Run detail page (per-stage job tables).
- `/runs/<id>/jobs/<job_id>` Job logs (breadcrumbs + live status/progress).
- `/wizard/content` Compare index pairs and create a content-only run (Editor).
- `/jobs` Global job list with filters.
- `/status` Host/process metrics and charts.
- `/config` Read-only view of main config and templates.
- `/settings` Admin-only runtime settings, including per-destination concurrency.
- `/healthz` Unauthenticated health check at the server root, outside `BASE_PATH`.

### Reverse proxy authentication

Trusted-proxy authentication is enabled by default. The server expects identity headers
from `simple-idm-ad-proxy` or `simple-idm-oauth2-proxy` and denies requests without an
authorized application group. The default listener is `127.0.0.1:8080` so the service can
stay behind a same-host reverse proxy.

Recommended production invocation:

```bash
BASE_PATH=/es-copy-indices \
LOGOUT_URL=/oauth2/sign_out \
es-copy-indices-server \
  --main-config ./conf/main-server.toml \
  --env-templates ./conf/templates \
  --bind 127.0.0.1:8181
```

The application accepts the canonical `X-Auth-*` headers and the compatible
`X-WEBAUTH-*` aliases. The proxy must remove client-supplied identity headers before
setting trusted values, and the application listener must not be reachable directly
from untrusted networks. Authorization is derived only from `X-Auth-Groups` or
`X-WEBAUTH-Groups`; generic role headers are ignored.

Default role groups:

- `es-copy-indices:viewer`: read-only UI, status, sanitized configuration and logs.
- `es-copy-indices:editor`: Viewer access plus creating, starting and stopping runs/jobs.
- `es-copy-indices:admin`: Editor access plus deleting and exporting runs, reading/editing
  generated configs and changing runtime settings.

The group names can be changed with `AUTH_GROUP_VIEWER`, `AUTH_GROUP_EDITOR` and
`AUTH_GROUP_ADMIN`. `X-Auth-Subject` is displayed as the durable identity when supplied;
`X-Auth-User` is required as the login/display name.

For an explicitly isolated development environment, authentication can be disabled with
either `--allow-unauthenticated` or `ALLOW_UNAUTHENTICATED=true`. Every request then has
local Admin privileges and the UI displays a warning banner. Never expose this mode to an
untrusted network. The legacy `--trusted-proxy-auth` / `TRUSTED_PROXY_AUTH=true` switch is
accepted temporarily but is redundant because trusted proxy authentication is the default.

`BASE_PATH` is normalized, so `/es-copy-indices` and `/es-copy-indices/` are equivalent.
All UI links, API calls, SSE streams and embedded Tabler assets use the configured prefix.

### Server CLI reference (selected)
Most flags are strict CLI-only. Reverse-proxy and authentication settings also support
the environment variables documented below.

- `--main-config PATH`: main config with endpoints.
- `--env-templates DIR`: templates directory.
- `--es-copy-indices-path PATH`: explicit path to the `es-copy-indices` binary (default resolves from `PATH`).
- `--from-index-name-suffix SUFFIX`: adds `-SUFFIX` to source index name.
- `--index-copy-suffix SUFFIX`: adds `-SUFFIX` to destination index name.
- `--alias-suffix SUFFIX`: adds `-SUFFIX` to alias name.
- `--alias-remove-if-exists`: if set, alias removal is enabled (default false).
- `--audit`: if set, audit logging is enabled (default false).
- `--no-redact-logs`: show raw dry-run config and environment values while
  still masking explicitly referenced credential variables.
- `--timestamp STRING`: override timestamp used in `name_of_copy`.
- `--root-certificates DIR`: PEM directory for HTTPS (alias: `--ca-path`).
- `--insecure`: disable TLS verify for percentile queries and generated jobs (useful with self-signed or non-compliant certs).
- `--runs-dir DIR`: store run history/logs (default `./runs`).
- `--base-path PATH` / `BASE_PATH`: reverse-proxy base path (e.g. `/es-copy-indices`).
- `--logout-url URL` / `LOGOUT_URL`: logout endpoint exposed by the authentication proxy.
- `--allow-unauthenticated` / `ALLOW_UNAUTHENTICATED`: explicitly disable authentication
  and grant local Admin privileges (default false).
- `--trusted-proxy-auth` / `TRUSTED_PROXY_AUTH`: deprecated compatibility switch; trusted
  proxy authentication is already enabled by default.
- `--auth-group-viewer` / `AUTH_GROUP_VIEWER`: group granting Viewer access.
- `--auth-group-editor` / `AUTH_GROUP_EDITOR`: group granting Editor access.
- `--auth-group-admin` / `AUTH_GROUP_ADMIN`: group granting Admin access.
- `--max-concurrent-jobs COUNT`: limit concurrent jobs; additional jobs stay queued.
- `--refresh-seconds N`: UI SSE refresh interval for run/job pages (default 5).
- `--metrics-seconds N`: status metrics sampling interval (default 5).

### Troubleshooting
- `percentile request failed: 404` usually means the source index name is wrong:
  - wrong endpoint,
  - wrong prefix,
  - or `--from-index-name-suffix` is set incorrectly.
- If templates directory is empty or invalid, the server will refuse to start.
- If `--base-path` is set, open `http://host:port/<base-path>` (no trailing slash).

## How It Works
1) Detects server info for both source and destination clusters.
2) Optionally creates the destination index with mappings and settings.
3) Reads documents from the source index (scroll API or PIT-based search).
4) Writes documents to the destination index in bulk.
5) Optionally updates aliases.

## Configuration (TOML)
The config is loaded from a TOML file passed via `-c/--config`.

### Minimal Example
```toml
[[endpoints]]
name = "source"
url = "https://source-es:9200"

[[endpoints]]
name = "dest"
url = "https://dest-es:9200"

[[indices]]
name = "my-index"
from = "source"
to = "dest"
buffer_size = 1000
copy_mapping = true
copy_content = true
```

### Full Example
```toml
[[endpoints]]
name = "source"
url = "https://source-es:9200"
timeout = 90

[endpoints.basic_auth]
username = "elastic"
password = "changeme"

# Optional: directory with PEM certificates
# root_certificates = "/path/to/certs"

[[endpoints]]
name = "dest"
url = "https://dest-es:9200"

[[indices]]
name = "my-index"
from = "source"
to = "dest"
buffer_size = 1000
keep_alive = "5m"
copy_mapping = true
copy_content = true
scroll_mode = "scroll_api" # scroll_api | scrolling_search | auto

# Optional: name for the destination index
name_of_copy = "my-index-copy"

# Optional: copy multiple indices by pattern
# multiple = true

# Optional: alias management
[indices.alias]
name = "my-index-alias"
remove_if_exists = true

# Optional alternative for a physical index that belongs to multiple aliases.
# Do not combine this form with [indices.alias] on the same index.
# [[indices.aliases]]
# name = "my-index-alias"
# remove_if_exists = false
# is_write_index = true
#
# [[indices.aliases]]
# name = "my-index-active"
# remove_if_exists = false
# is_write_index = false

# Optional: custom query/sort/doc_type/mapping
[indices.custom]
query = "{ \"match_all\": {} }"
sort = "{ \"_doc\": \"asc\" }"
doc_type = "_doc"
mapping = "conf/custom-mapping.json"

# Optional: routing-based pre-create
# routing_field = "/parent/id"
# pre_create_doc_ids = true
# pre_create_doc_source = "{ \"esCopyIndicesPreCreatedParent\": true }"

# Optional: override shard/replica settings for the destination
# number_of_shards = 1
# number_of_replicas = 1

[audit]
file_name = "audit/es-copy-indices.log"
enabled = true
```

## Configuration Reference

### endpoints
- `name` (string, required): Identifier used by indices (`from`/`to`).
- `url` (string, required unless `backup_dir` is set): Elasticsearch base URL.
- `backup_dir` (string, optional): Local backup root directory (enables backup/restore mode).
- `timeout` (number, optional, default 90): HTTP timeout in seconds.
- `basic_auth` (object, optional). Uses the same credential fields as server
  `auth`. Select one of `username`, `username_file`, or `username_env_name`,
  and at most one of `password`, `password_file`, or `password_env_name`.
- `auth_file` (string, optional). Path to a TOML file with `username` and
  `password`. Use either `basic_auth` or `auth_file`. Relative credential file
  paths in standalone CLI configs are relative to the file passed to `--config`.
- `root_certificates` (string, optional): Directory with PEM files to trust.
- `insecure` (bool, optional, default false): Disable TLS verification for this endpoint.

### indices
- `name` (string, required): Source index name or pattern.
- `from` (string, required): Endpoint name of the source cluster.
- `to` (string, required): Endpoint name of the destination cluster.
- `name_of_copy` (string, optional): Destination index name.
- `multiple` (bool, optional, default false): Treat `name` as a wildcard pattern and copy all matches.
- `buffer_size` (number, required): Batch size per request (backup/restore treats this as docs per backup chunk).
- `keep_alive` (string, optional, default `5m`): Scroll or PIT keep-alive.
- `copy_mapping` (bool, required): Copy mappings and settings.
- `copy_content` (bool, required): Copy documents.
- `scroll_mode` (string, optional, default `scroll_api`): `scroll_api`, `scrolling_search`, or `auto`.
- `routing_field` (string, optional): JSON Pointer to routing id (RFC 6901).
- `backup_quantile_field` (string, optional): Field to build a compact quantile digest during backup (JSON Pointer or dotted path).
- `pre_create_doc_ids` (bool, optional, default true): Pre-create routed parent docs.
- `pre_create_doc_source` (string, optional, default `{}`): Source JSON for pre-created docs.
- `number_of_shards` (number, optional, default 1): Override shard count in destination settings.
- `number_of_replicas` (number, optional, default 1): Override replica count in destination settings.
- `custom` (object, optional):
  - `query` (string, optional): JSON string used as query.
  - `sort` (string, optional): JSON string used as sort.
  - `doc_type` (string, optional): Legacy doc type for ES <= 7.
  - `mapping` (string, optional): Path to a JSON file containing `settings` and `mappings`.
- `alias` (object, optional):
  - `name` (string, required): Alias name.
  - `remove_if_exists` (bool, optional, default false): Remove alias from other indices first.
- `aliases` (array, optional): Multiple alias relationships for one physical index. This is
  mutually exclusive with `alias`; existing single-alias configurations remain unchanged.
  - `name` (string, required): Alias name.
  - `remove_if_exists` (bool, optional, default false): Remove alias from other indices first.
  - `is_write_index` (bool, optional): Preserve the alias write-index relationship.
- `delete_if_exists` (bool, optional): Defined in config, not currently used in code.

### audit
- `file_name` (string, required): Path to the audit log file.
- `enabled` (bool, optional, default false): Defined in config but not currently enforced in code.

## Scroll Modes
- `scroll_api`: Classic Elasticsearch scroll API (default).
- `scrolling_search`: PIT + `search_after` ("scrolling search").
- `auto`: Tries scrolling search first, falls back to scroll API when PIT is not supported.

The selected mode is logged at startup for each index copy.

## Custom Mapping File
`indices.custom.mapping` must point to a JSON file that includes `settings` and `mappings`, for example:
```json
{
  "settings": {
    "index": {
      "number_of_shards": 1,
      "number_of_replicas": 1
    }
  },
  "mappings": {
    "properties": {
      "message": { "type": "text" }
    }
  }
}
```

## Examples

### Copy a single index
```toml
[[indices]]
name = "logs-2024-05"
from = "source"
to = "dest"
buffer_size = 2000
copy_mapping = true
copy_content = true
```

### Copy multiple indices by pattern
```toml
[[indices]]
name = "logs-*"
multiple = true
from = "source"
to = "dest"
buffer_size = 1000
copy_mapping = true
copy_content = true
```

### Use PIT-based scrolling search
```toml
[[indices]]
name = "events"
from = "source"
to = "dest"
buffer_size = 5000
copy_mapping = true
copy_content = true
scroll_mode = "scrolling_search"
```

## Logging and Troubleshooting
- Use `RUST_LOG=info` or `RUST_LOG=debug` for more detail.
- Audit log captures bulk requests and responses when `[audit]` is present.

## Built With
This project includes server UI and workflow improvements built with the help of CatGPT codex.

The server UI uses [uPlot](https://github.com/leeoniya/uPlot) for its Canvas-based
time-series charts. uPlot is distributed under the MIT License; its license text
is included with the vendored browser assets.

## License

This project, including both `es-copy-indices` and
`es-copy-indices-server`, is licensed under the MIT License.

See [LICENSE](LICENSE) for details.

## Support

This repository is provided as-is and is not maintained as a
community-supported project.

GitHub Issues and free community support are not provided.

Commercial support, including technical assistance, verified releases,
bug fixes, updates, deployment assistance, and long-term maintenance,
is available from [DataLite, spol. s r.o.](https://datalite.cz/).

Pull request review and acceptance are entirely at the discretion of
the project maintainer.
