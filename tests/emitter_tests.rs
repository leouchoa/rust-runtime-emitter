use certavia_emitter::{session_from_env, artifact_instance_id};
use certavia_emitter::contract::{
    EVENT_TYPE_B_RUN_STARTED, EVENT_TYPE_B_RUN_COMPLETED, EVENT_TYPE_B_RUN_FAILED,
    EVENT_TYPE_BUILDER_RUN_STARTED, EVENT_TYPE_BUILDER_RUN_COMPLETED, EVENT_TYPE_BUILDER_RUN_FAILED,
    EVENT_TYPE_SERVICE_CALL_STARTED, EVENT_TYPE_SERVICE_CALL_COMPLETED,
    EVENT_TYPE_ARTIFACT_PRODUCED, EVENT_TYPE_ARTIFACT_CONSUMED,
    SERVICE_CALL_METADATA_SOURCE_KEY, SERVICE_CALL_METADATA_SOURCE_BUILDER_EMITTED,
    SERVICE_CALL_METADATA_OBSERVATION_MODE_KEY, SERVICE_CALL_METADATA_OBSERVATION_DECLARED,
};

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::sync::{Mutex, OnceLock};
use serde_json::Value;
use tempfile::tempdir;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn set_enabled_env(spool_dir: &str) {
    std::env::set_var("CERTAVIA_RUNTIME_GRAPH_ENABLED", "1");
    std::env::set_var("CERTAVIA_STORY_RUN_ID", "sr_test");
    std::env::set_var("CERTAVIA_TRACE_ID", "trace_test");
    std::env::set_var("CERTAVIA_EVENT_SPOOL_DIR", spool_dir);
    std::env::set_var("CERTAVIA_REPO_ID", "backend");
    std::env::set_var("CERTAVIA_SERVICE_NAME", "go-backend");
}

fn clear_env() {
    for key in &[
        "CERTAVIA_RUNTIME_GRAPH_ENABLED",
        "CERTAVIA_STORY_RUN_ID",
        "CERTAVIA_TRACE_ID",
        "CERTAVIA_EVENT_SPOOL_DIR",
        "CERTAVIA_REPO_ID",
        "CERTAVIA_SERVICE_NAME",
    ] {
        std::env::remove_var(key);
    }
}

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .expect("env test lock")
}

fn read_events(spool_path: &str) -> Vec<Value> {
    let file = fs::File::open(spool_path).expect("open spool file");
    let reader = BufReader::new(file);
    reader
        .lines()
        .filter_map(|l| l.ok())
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(&l).expect("parse ndjson line"))
        .collect()
}

fn event_type(event: &Value) -> &str {
    event["event_type"].as_str().unwrap_or("")
}

fn normalize_events_for_golden(events: &[Value]) -> Vec<Value> {
    let mut id_map: HashMap<String, String> = HashMap::new();
    let mut next: HashMap<String, usize> = HashMap::new();

    let mut normalize_id = |prefix: &str, raw: &str| -> String {
        if raw.is_empty() {
            return String::new();
        }
        if let Some(mapped) = id_map.get(raw) {
            return mapped.clone();
        }
        let n = next.entry(prefix.to_string()).or_insert(0);
        *n += 1;
        let mapped = format!("<{}_{}>", prefix, n);
        id_map.insert(raw.to_string(), mapped.clone());
        mapped
    };

    events
        .iter()
        .enumerate()
        .map(|(idx, event)| {
            let mut cloned: serde_json::Map<String, Value> = event
                .as_object()
                .cloned()
                .unwrap_or_default();

            cloned.insert("occurred_at".to_string(), Value::String(format!("<ts_{}>", idx + 1)));

            if let Some(Value::String(v)) = cloned.get("b_run_id").cloned() {
                let normalized = normalize_id("b_run", &v);
                cloned.insert("b_run_id".to_string(), Value::String(normalized));
            }
            if let Some(Value::String(v)) = cloned.get("builder_run_id").cloned() {
                let normalized = normalize_id("builder_run", &v);
                cloned.insert("builder_run_id".to_string(), Value::String(normalized));
            }
            if let Some(Value::String(v)) = cloned.get("service_call_id").cloned() {
                let normalized = normalize_id("service_call", &v);
                cloned.insert("service_call_id".to_string(), Value::String(normalized));
            }

            Value::Object(cloned)
        })
        .collect()
}

fn read_golden_fixture() -> Vec<Value> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/builder_lifecycle.golden.json");
    let raw = fs::read_to_string(path).expect("read golden fixture");
    serde_json::from_str::<Vec<Value>>(&raw).expect("parse golden fixture")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn session_from_env_noop_when_disabled() {
    let _guard = env_lock();
    clear_env();
    let session = session_from_env();
    assert!(!session.enabled(), "expected disabled session when env is absent");

    // Full lifecycle — must not panic and must not write any file.
    let b_run = session.start_b("host_seed", "Host seed");
    let builder = b_run.start_builder("host", "Host seed", "rust-backend");
    builder.produce_artifact("host", "123", "created", None);
    builder.consume_artifact("host:123", "host", "used", None);
    let call = builder.declare_service_call("rust-backend", "rust-media-svc", "verify", "http", None);
    call.complete(None);
    builder.complete(None);
    b_run.complete(None);
}

#[test]
fn builder_lifecycle_writes_stable_ndjson() {
    let _guard = env_lock();
    clear_env();
    let dir = tempdir().expect("tempdir");
    set_enabled_env(dir.path().to_str().unwrap());

    let session = session_from_env();
    assert!(session.enabled(), "expected enabled session");

    let b_run = session.start_b("host_create_event", "Host creates event");
    let builder = b_run.start_builder("event", "Host creates event", "go-backend");

    let mut sc_meta = HashMap::new();
    sc_meta.insert("story".to_string(), Value::String("runtime_graph_smoke".to_string()));
    let service_call = builder.declare_service_call(
        "go-backend",
        "rust-media-svc",
        "verify_event_assets",
        "http",
        Some(sc_meta),
    );

    let mut art_meta = HashMap::new();
    art_meta.insert("host_profile_id".to_string(), Value::Number(7.into()));
    let artifact_id = builder.produce_artifact("event", "42", "created", Some(art_meta));

    assert_eq!(artifact_id, "event:sr_test:42", "expected story-scoped artifact id");

    let mut consume_meta = HashMap::new();
    consume_meta.insert("business_key".to_string(), Value::String("42".to_string()));
    builder.consume_artifact(&artifact_id, "event", "checkout_input", Some(consume_meta));

    service_call.complete(None);
    builder.complete(None);
    b_run.complete(None);

    let spool_path = format!("{}/events.ndjson", dir.path().to_str().unwrap());
    let events = read_events(&spool_path);

    assert_eq!(events.len(), 8, "expected 8 events, got {}", events.len());
    assert_eq!(event_type(&events[0]), EVENT_TYPE_B_RUN_STARTED);
    assert_eq!(event_type(&events[1]), EVENT_TYPE_BUILDER_RUN_STARTED);
    assert_eq!(event_type(&events[2]), EVENT_TYPE_SERVICE_CALL_STARTED);
    assert_eq!(event_type(&events[3]), EVENT_TYPE_ARTIFACT_PRODUCED);
    assert_eq!(event_type(&events[4]), EVENT_TYPE_ARTIFACT_CONSUMED);
    assert_eq!(event_type(&events[5]), EVENT_TYPE_SERVICE_CALL_COMPLETED);
    assert_eq!(event_type(&events[6]), EVENT_TYPE_BUILDER_RUN_COMPLETED);
    assert_eq!(event_type(&events[7]), EVENT_TYPE_B_RUN_COMPLETED);

    // Frozen service-call metadata keys.
    let sc_payload = events[2]["payload"].as_object().unwrap();
    let meta = sc_payload["metadata"].as_object().unwrap();
    assert_eq!(
        meta[SERVICE_CALL_METADATA_SOURCE_KEY].as_str().unwrap(),
        SERVICE_CALL_METADATA_SOURCE_BUILDER_EMITTED,
    );
    assert_eq!(
        meta[SERVICE_CALL_METADATA_OBSERVATION_MODE_KEY].as_str().unwrap(),
        SERVICE_CALL_METADATA_OBSERVATION_DECLARED,
    );

    // Golden fixture comparison.
    let normalized = normalize_events_for_golden(&events);
    let golden = read_golden_fixture();
    assert_eq!(normalized, golden, "golden fixture mismatch");
}

#[test]
fn complete_with_error_marks_failed() {
    let _guard = env_lock();
    clear_env();
    let dir = tempdir().expect("tempdir");
    set_enabled_env(dir.path().to_str().unwrap());

    let session = session_from_env();
    let b_run = session.start_b("qr_scan_validation", "QR scan validation");
    let builder = b_run.start_builder("qr_validation", "QR scan validation", "rust-backend");
    builder.complete(Some("builder failed"));
    b_run.complete(Some("b failed"));

    let spool_path = format!("{}/events.ndjson", dir.path().to_str().unwrap());
    let events = read_events(&spool_path);
    let n = events.len();
    assert_eq!(event_type(&events[n - 2]), EVENT_TYPE_BUILDER_RUN_FAILED);
    assert_eq!(event_type(&events[n - 1]), EVENT_TYPE_B_RUN_FAILED);

    clear_env();
}

#[test]
fn artifact_instance_id_is_story_scoped() {
    assert_eq!(artifact_instance_id("sr_demo", "event", "42"), "event:sr_demo:42");
    assert_eq!(artifact_instance_id("", "event", "42"), "event:42");
}
