use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::Value;

use crate::contract::{
    artifact_instance_id, EVENT_SCHEMA_V1,
    EVENT_TYPE_B_RUN_COMPLETED, EVENT_TYPE_B_RUN_FAILED, EVENT_TYPE_B_RUN_STARTED,
    EVENT_TYPE_BUILDER_RUN_COMPLETED, EVENT_TYPE_BUILDER_RUN_FAILED,
    EVENT_TYPE_BUILDER_RUN_STARTED, EVENT_TYPE_ARTIFACT_PRODUCED,
    EVENT_TYPE_ARTIFACT_CONSUMED, EVENT_TYPE_SERVICE_CALL_COMPLETED,
    EVENT_TYPE_SERVICE_CALL_FAILED, EVENT_TYPE_SERVICE_CALL_STARTED,
    SERVICE_CALL_METADATA_OBSERVATION_DECLARED, SERVICE_CALL_METADATA_OBSERVATION_MODE_KEY,
    SERVICE_CALL_METADATA_SOURCE_BUILDER_EMITTED, SERVICE_CALL_METADATA_SOURCE_KEY,
};

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn trim(s: &str) -> String {
    s.trim().to_string()
}

fn first_non_empty<'a>(values: &[&'a str]) -> &'a str {
    for &v in values {
        if !v.trim().is_empty() {
            return v;
        }
    }
    ""
}

fn env_enabled(key: &str) -> bool {
    let v = std::env::var(key).unwrap_or_default();
    let v = v.trim().to_lowercase();
    v == "1" || v == "true" || v == "yes" || v == "on"
}

fn env_var(key: &str) -> String {
    std::env::var(key).unwrap_or_default().trim().to_string()
}

/// Format `SystemTime` as UTC RFC3339 with nanosecond precision.
/// No external crate needed — uses UNIX epoch arithmetic.
fn now_utc() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let nanos = now.subsec_nanos();

    // Convert epoch seconds to date components.
    let mut days = secs / 86400;
    let time_of_day = secs % 86400;
    let h = time_of_day / 3600;
    let m = (time_of_day % 3600) / 60;
    let s = time_of_day % 60;

    // 2000-03-01 = day 11017 since unix epoch (used as a base for easy leap math).
    let era_start = 11017u64; // days from 1970-01-01 to 2000-03-01
    days += 719468; // shift to civil epoch (Mar 1, year 0)
    let era = days / 146097;
    let doe = days % 146097; // day of era [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    let _ = era_start; // suppress unused warning

    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        y, mo, d, h, m, s, nanos
    )
}

fn new_id(prefix: &str) -> String {
    // Use 8 random bytes encoded as hex, matching the Go implementation.
    let mut bytes = [0u8; 8];
    // Use SystemTime + thread id as entropy source (no dep required).
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let tid = std::thread::current().id();
    let seed = t ^ format!("{tid:?}").len() as u32;
    // Simple xorshift32 for deterministic fuzz — good enough for unique IDs.
    let mut x = if seed == 0 { 0xdeadbeef } else { seed };
    for chunk in bytes.chunks_mut(4) {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        let b = x.to_le_bytes();
        for (dst, src) in chunk.iter_mut().zip(b.iter()) {
            *dst = *src;
        }
    }
    format!("{}_{}", prefix, hex::encode_bytes(&bytes))
}

// Minimal hex encoding without deps.
mod hex {
    const HEX: &[u8] = b"0123456789abcdef";
    pub fn encode_bytes(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0xf) as usize] as char);
        }
        s
    }
}

fn string_metadata(metadata: &HashMap<String, Value>, key: &str) -> String {
    metadata
        .get(key)
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

// ---------------------------------------------------------------------------
// Envelope
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct EventEnvelope<'a> {
    #[serde(rename = "schema", skip_serializing_if = "Option::is_none")]
    schema: Option<&'a str>,
    event_type: &'a str,
    story_run_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    b_run_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    builder_run_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    service_call_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    artifact_instance_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    trace_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    repo_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    service_name: &'a str,
    occurred_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Value>,
}

// ---------------------------------------------------------------------------
// Inner shared state
// ---------------------------------------------------------------------------

struct SessionInner {
    story_run_id: String,
    trace_id: String,
    repo_id: String,
    service_name: String,
    spool_path: String,
    mu: Mutex<()>,
}

impl SessionInner {
    fn write(&self, event: EventEnvelope<'_>) -> std::io::Result<()> {
        let mut line = serde_json::to_string(&event)
            .map_err(std::io::Error::other)?;
        line.push('\n');
        let _guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.spool_path)?;
        file.write_all(line.as_bytes())?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Session
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Session {
    enabled: bool,
    inner: Option<Arc<SessionInner>>,
}

pub fn session_from_env() -> Session {
    Session::from_env()
}

impl Session {
    pub fn from_env() -> Self {
        if !env_enabled("CERTAVIA_RUNTIME_GRAPH_ENABLED") {
            return Session { enabled: false, inner: None };
        }
        let story_run_id = env_var("CERTAVIA_STORY_RUN_ID");
        let trace_id = env_var("CERTAVIA_TRACE_ID");
        let spool_dir = env_var("CERTAVIA_EVENT_SPOOL_DIR");
        if story_run_id.is_empty() || trace_id.is_empty() || spool_dir.is_empty() {
            return Session { enabled: false, inner: None };
        }
        if std::fs::create_dir_all(&spool_dir).is_err() {
            return Session { enabled: false, inner: None };
        }
        let spool_path = format!("{}/events.ndjson", spool_dir);
        Session {
            enabled: true,
            inner: Some(Arc::new(SessionInner {
                story_run_id,
                trace_id,
                repo_id: env_var("CERTAVIA_REPO_ID"),
                service_name: env_var("CERTAVIA_SERVICE_NAME"),
                spool_path,
                mu: Mutex::new(()),
            })),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn start_b(&self, unit_id: &str, label: &str) -> BRun {
        let run = BRun {
            session: self.clone(),
            id: new_id("br"),
            unit_id: trim(unit_id),
            label: trim(label),
        };
        if !self.enabled {
            return run;
        }
        if let Some(inner) = &self.inner {
            let label_val = first_non_empty(&[&run.label, &run.unit_id]).to_string();
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type: EVENT_TYPE_B_RUN_STARTED,
                story_run_id: &inner.story_run_id,
                b_run_id: &run.id,
                builder_run_id: "",
                service_call_id: "",
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &inner.service_name,
                occurred_at: now_utc(),
                payload: Some(serde_json::json!({
                    "b_unit_id": run.unit_id,
                    "label": label_val,
                    "status": "running",
                })),
            });
        }
        run
    }
}

// ---------------------------------------------------------------------------
// BRun
// ---------------------------------------------------------------------------

pub struct BRun {
    pub(crate) session: Session,
    pub id: String,
    pub unit_id: String,
    pub label: String,
}

impl BRun {
    pub fn start_builder(&self, builder_key: &str, label: &str, service_name: &str) -> BuilderRun {
        let run = BuilderRun {
            session: self.session.clone(),
            b_run_id: self.id.clone(),
            id: new_id("bur"),
            builder_key: trim(builder_key),
            label: trim(label),
            service_name: trim(service_name),
        };
        if !self.session.enabled {
            return run;
        }
        if let Some(inner) = &self.session.inner {
            let svc = first_non_empty(&[&run.service_name, &inner.service_name]).to_string();
            let lbl = first_non_empty(&[&run.label, &run.builder_key]).to_string();
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type: EVENT_TYPE_BUILDER_RUN_STARTED,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.id,
                builder_run_id: &run.id,
                service_call_id: "",
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(serde_json::json!({
                    "builder_key": run.builder_key,
                    "label": lbl,
                    "service_name": svc,
                    "status": "running",
                })),
            });
        }
        run
    }

    pub fn complete(&self, err: Option<&str>) {
        if !self.session.enabled {
            return;
        }
        if let Some(inner) = &self.session.inner {
            let (event_type, payload) = match err {
                Some(msg) => (
                    EVENT_TYPE_B_RUN_FAILED,
                    serde_json::json!({"status": "failed", "error_class": msg}),
                ),
                None => (EVENT_TYPE_B_RUN_COMPLETED, serde_json::json!({"status": "completed"})),
            };
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.id,
                builder_run_id: "",
                service_call_id: "",
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &inner.service_name,
                occurred_at: now_utc(),
                payload: Some(payload),
            });
        }
    }
}

// ---------------------------------------------------------------------------
// BuilderRun
// ---------------------------------------------------------------------------

pub struct BuilderRun {
    pub(crate) session: Session,
    pub b_run_id: String,
    pub id: String,
    pub builder_key: String,
    pub label: String,
    pub service_name: String,
}

impl BuilderRun {
    fn effective_service(&self) -> String {
        if let Some(inner) = &self.session.inner {
            first_non_empty(&[&self.service_name, &inner.service_name]).to_string()
        } else {
            self.service_name.clone()
        }
    }

    pub fn produce_artifact(
        &self,
        artifact_type: &str,
        business_key: &str,
        state: &str,
        metadata: Option<HashMap<String, Value>>,
    ) -> String {
        let t = trim(artifact_type);
        let k = trim(business_key);
        let artifact_id = if let Some(inner) = &self.session.inner {
            artifact_instance_id(&inner.story_run_id, &t, &k)
        } else {
            artifact_instance_id("", &t, &k)
        };
        if !self.session.enabled {
            return artifact_id;
        }
        if let Some(inner) = &self.session.inner {
            let svc = self.effective_service();
            let state_val = if state.trim().is_empty() { "produced" } else { state.trim() };
            let mut payload = serde_json::json!({
                "artifact_type": t,
                "business_key": k,
                "state": state_val,
            });
            if let Some(meta) = &metadata {
                if !meta.is_empty() {
                    payload["metadata"] = serde_json::to_value(meta).unwrap_or(Value::Null);
                }
            }
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type: EVENT_TYPE_ARTIFACT_PRODUCED,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.b_run_id,
                builder_run_id: &self.id,
                service_call_id: "",
                artifact_instance_id: &artifact_id,
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(payload),
            });
        }
        artifact_id
    }

    pub fn consume_artifact(
        &self,
        instance_id: &str,
        artifact_type: &str,
        consumption_type: &str,
        metadata: Option<HashMap<String, Value>>,
    ) {
        let t = trim(artifact_type);
        let resolved_id = {
            let fallback_key = metadata
                .as_ref()
                .map(|m| string_metadata(m, "business_key"))
                .unwrap_or_default();
            let fallback = if let Some(inner) = &self.session.inner {
                artifact_instance_id(&inner.story_run_id, &t, &fallback_key)
            } else {
                artifact_instance_id("", &t, &fallback_key)
            };
            let trimmed = trim(instance_id);
            if !trimmed.is_empty() { trimmed } else { fallback }
        };
        if !self.session.enabled {
            return;
        }
        if let Some(inner) = &self.session.inner {
            let svc = self.effective_service();
            let ct = if consumption_type.trim().is_empty() { "consumed" } else { consumption_type.trim() };
            let mut payload = serde_json::json!({
                "artifact_type": t,
                "consumption_type": ct,
            });
            if let Some(meta) = &metadata {
                if !meta.is_empty() {
                    payload["metadata"] = serde_json::to_value(meta).unwrap_or(Value::Null);
                }
            }
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type: EVENT_TYPE_ARTIFACT_CONSUMED,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.b_run_id,
                builder_run_id: &self.id,
                service_call_id: "",
                artifact_instance_id: &resolved_id,
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(payload),
            });
        }
    }

    pub fn declare_service_call(
        &self,
        from_service: &str,
        to_service: &str,
        operation: &str,
        protocol: &str,
        metadata: Option<HashMap<String, Value>>,
    ) -> ServiceCall {
        let call = ServiceCall {
            session: self.session.clone(),
            b_run_id: self.b_run_id.clone(),
            builder_run_id: self.id.clone(),
            builder_service_name: self.service_name.clone(),
            id: new_id("sc"),
            completed: Arc::new(AtomicBool::new(false)),
        };
        if !self.session.enabled {
            return call;
        }
        if let Some(inner) = &self.session.inner {
            let svc = self.effective_service();
            let mut enriched: HashMap<String, Value> = HashMap::new();
            enriched.insert(
                SERVICE_CALL_METADATA_SOURCE_KEY.to_string(),
                Value::String(SERVICE_CALL_METADATA_SOURCE_BUILDER_EMITTED.to_string()),
            );
            enriched.insert(
                SERVICE_CALL_METADATA_OBSERVATION_MODE_KEY.to_string(),
                Value::String(SERVICE_CALL_METADATA_OBSERVATION_DECLARED.to_string()),
            );
            if let Some(meta) = &metadata {
                for (k, v) in meta {
                    enriched.insert(k.clone(), v.clone());
                }
            }
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type: EVENT_TYPE_SERVICE_CALL_STARTED,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.b_run_id,
                builder_run_id: &self.id,
                service_call_id: &call.id,
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(serde_json::json!({
                    "from_service": trim(from_service),
                    "to_service": trim(to_service),
                    "operation_name": trim(operation),
                    "protocol": trim(protocol),
                    "status": "running",
                    "metadata": enriched,
                })),
            });
        }
        call
    }

    pub fn complete(&self, err: Option<&str>) {
        if !self.session.enabled {
            return;
        }
        if let Some(inner) = &self.session.inner {
            let svc = self.effective_service();
            let (event_type, payload) = match err {
                Some(msg) => (
                    EVENT_TYPE_BUILDER_RUN_FAILED,
                    serde_json::json!({"status": "failed", "error_class": msg}),
                ),
                None => (EVENT_TYPE_BUILDER_RUN_COMPLETED, serde_json::json!({"status": "completed"})),
            };
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.b_run_id,
                builder_run_id: &self.id,
                service_call_id: "",
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(payload),
            });
        }
    }
}

// ---------------------------------------------------------------------------
// ServiceCall
// ---------------------------------------------------------------------------

pub struct ServiceCall {
    session: Session,
    b_run_id: String,
    builder_run_id: String,
    builder_service_name: String,
    pub id: String,
    completed: Arc<AtomicBool>,
}

impl ServiceCall {
    pub fn complete(&self, err: Option<&str>) {
        if !self.session.enabled {
            return;
        }
        if self.completed.swap(true, Ordering::SeqCst) {
            return; // idempotent
        }
        if let Some(inner) = &self.session.inner {
            let svc = first_non_empty(&[&self.builder_service_name, &inner.service_name]).to_string();
            let (event_type, payload) = match err {
                Some(msg) => (
                    EVENT_TYPE_SERVICE_CALL_FAILED,
                    serde_json::json!({"status": "failed", "error_class": msg}),
                ),
                None => (EVENT_TYPE_SERVICE_CALL_COMPLETED, serde_json::json!({"status": "completed"})),
            };
            let _ = inner.write(EventEnvelope {
                schema: Some(EVENT_SCHEMA_V1),
                event_type,
                story_run_id: &inner.story_run_id,
                b_run_id: &self.b_run_id,
                builder_run_id: &self.builder_run_id,
                service_call_id: &self.id,
                artifact_instance_id: "",
                trace_id: &inner.trace_id,
                repo_id: &inner.repo_id,
                service_name: &svc,
                occurred_at: now_utc(),
                payload: Some(payload),
            });
        }
    }
}
