//! Frozen v0 NDJSON envelope schema shared across all language emitters.
//!
//! Do not change event names, metadata keys, or artifact-id derivation logic.
//! The Go emitter is the canonical reference implementation.

/// Schema tag stamped on every envelope.
pub const EVENT_SCHEMA_V1: &str = "certavia-runtime-event.v1";

// ---------------------------------------------------------------------------
// Event types
// ---------------------------------------------------------------------------

pub const EVENT_TYPE_B_RUN_STARTED: &str = "b_run_started";
pub const EVENT_TYPE_B_RUN_COMPLETED: &str = "b_run_completed";
pub const EVENT_TYPE_B_RUN_FAILED: &str = "b_run_failed";
pub const EVENT_TYPE_BUILDER_RUN_STARTED: &str = "builder_run_started";
pub const EVENT_TYPE_BUILDER_RUN_COMPLETED: &str = "builder_run_completed";
pub const EVENT_TYPE_BUILDER_RUN_FAILED: &str = "builder_run_failed";
pub const EVENT_TYPE_ARTIFACT_PRODUCED: &str = "artifact_produced";
pub const EVENT_TYPE_ARTIFACT_CONSUMED: &str = "artifact_consumed";
pub const EVENT_TYPE_SERVICE_CALL_STARTED: &str = "service_call_started";
pub const EVENT_TYPE_SERVICE_CALL_COMPLETED: &str = "service_call_completed";
pub const EVENT_TYPE_SERVICE_CALL_FAILED: &str = "service_call_failed";

// ---------------------------------------------------------------------------
// Service-call metadata keys (frozen)
// ---------------------------------------------------------------------------

pub const SERVICE_CALL_METADATA_SOURCE_KEY: &str = "source";
pub const SERVICE_CALL_METADATA_SOURCE_BUILDER_EMITTED: &str = "builder_emitted";
pub const SERVICE_CALL_METADATA_OBSERVATION_MODE_KEY: &str = "observation_mode";
pub const SERVICE_CALL_METADATA_OBSERVATION_DECLARED: &str = "declared";

// ---------------------------------------------------------------------------
// Artifact instance ID derivation
// ---------------------------------------------------------------------------

/// Derives the canonical story-scoped artifact identifier.
///
/// Format: `<artifact_type>:<story_run_id>:<business_key>`
/// Fallback (no story_run_id): `<artifact_type>:<business_key>`
pub fn artifact_instance_id(story_run_id: &str, artifact_type: &str, business_key: &str) -> String {
    let t = artifact_type.trim();
    let k = business_key.trim();
    let s = story_run_id.trim();
    if !t.is_empty() && !k.is_empty() && !s.is_empty() {
        return format!("{t}:{s}:{k}");
    }
    if !t.is_empty() && !k.is_empty() {
        return format!("{t}:{k}");
    }
    // Degenerate: missing type or key — callers should always supply both.
    String::new()
}
