# rust-runtime-emitter

`rust-runtime-emitter` (`certavia-emitter`) is a tiny Rust dev-crate for builder-owned Certavia runtime events.

It is intentionally narrow:

- reads Certavia runtime env injected by the CLI
- writes `certavia-runtime-event.v1` NDJSON spool files
- stays out of product runtime code
- no async runtime, no OTel, no SQLite, no network callbacks

## Frozen v0 Contract

This emitter is a port of the Go reference implementation.
The frozen cross-language contract is:

- schema: `certavia-runtime-event.v1`
- required correlation ids: `story_run_id`, `trace_id`, `b_run_id`, `builder_run_id`, `artifact_instance_id`, `service_call_id`
- timestamps: UTC RFC3339 strings with nanosecond precision
- artifact ids: `<artifact_type>:<story_run_id>:<business_key>`
- declared service-call metadata: `source=builder_emitted`, `observation_mode=declared`

Golden fixtures live under `fixtures/` and must stay compatible as new emitters are added.

## Install

Add to `Cargo.toml` in your test seam:

```toml
[dev-dependencies]
certavia-emitter = { path = "../rust-runtime-emitter" }
```

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `CERTAVIA_RUNTIME_GRAPH_ENABLED` | Yes | Set to `1`, `true`, `yes`, or `on` to enable emission |
| `CERTAVIA_STORY_RUN_ID` | Yes | Story run ID injected by the CLI |
| `CERTAVIA_TRACE_ID` | Yes | Trace ID injected by the CLI |
| `CERTAVIA_EVENT_SPOOL_DIR` | Yes | Directory where `events.ndjson` is written |
| `CERTAVIA_REPO_ID` | Optional | Repo identifier stamped on every event |
| `CERTAVIA_SERVICE_NAME` | Optional | Service name stamped on every event |

When any required variable is absent, the emitter becomes a clean no-op — no errors, no file writes.

## Builder Usage

```rust
use certavia_emitter::session_from_env;

fn run_builder() {
    let session = session_from_env();
    let b_run = session.start_b("host_create_event", "Host creates event");
    let builder = b_run.start_builder("event", "Host creates event", "rust-backend");

    let call = builder.declare_service_call(
        "rust-backend",
        "api-gateway",
        "create_event",
        "http",
        None,
    );
    let artifact_id = builder.produce_artifact("event", "42", "created", None);
    builder.consume_artifact(&artifact_id, "event", "checkout_input", None);
    call.complete(None);
    builder.complete(None);
    b_run.complete(None);
}
```

With error reporting:

```rust
builder.complete(Some("validation failed"));
b_run.complete(Some("b_run failed"));
```

When the Certavia runtime env is absent, the crate becomes a clean no-op.

## Target Seams

- test harnesses
- builder/test support code in provinces
- explicitly approved runtime-adjacent wrappers only if they remain outside product hot paths

Do **not** import this crate into product runtime paths.

## Development

```bash
cargo test
cargo clippy -- -D warnings
```
