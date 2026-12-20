//! Local web UI: one HTML page baked into the binary, plus a tiny JSON API.

use crate::span::Span;
use crate::store;
use axum::{
    Json, Router,
    extract::{Path as AxPath, Query, State},
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

const PAGE: &str = include_str!("ui.html");

pub fn router(dir: PathBuf) -> Router {
    Router::new()
        .route("/", get(|| async { Html(PAGE) }))
        .route("/api/runs", get(runs))
        .route("/api/runs/:id", get(run))
        .with_state(Arc::new(dir))
}

fn load(dir: &PathBuf) -> Result<Vec<Span>, Response> {
    store::read_all(dir)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response())
}

/// One summary per trace, newest first. Shared by the CLI `ls` and the UI.
pub fn summarize(spans: &[Span]) -> Vec<Value> {
    let mut by_trace: HashMap<&str, Vec<&Span>> = HashMap::new();
    for s in spans {
        by_trace.entry(&s.trace_id).or_default().push(s);
    }
    let mut rows: Vec<(i64, Value)> = by_trace
        .into_iter()
        .map(|(id, ss)| {
            let start = ss.iter().map(|s| s.start_ns).min().unwrap_or(0);
            let end = ss.iter().map(|s| s.end_ns).max().unwrap_or(0);
            let root = ss
                .iter()
                .find(|s| s.parent_span_id.is_empty())
                .or_else(|| ss.iter().min_by_key(|s| s.start_ns))
                .map(|s| (s.name.clone(), s.service_name.clone()))
                .unwrap_or_default();
            let models: BTreeSet<&str> = ss.iter().filter_map(|s| s.gen_ai_model.as_deref()).collect();
            let v = json!({
                "trace_id": id,
                "start_ns": start,
                "duration_ms": (end - start) as f64 / 1e6,
                "root": root.0,
                "service": root.1,
                "spans": ss.len(),
                "llm_calls": ss.iter().filter(|s| s.gen_ai_model.is_some() || s.input_tokens.is_some()).count(),
                "tool_calls": ss.iter().filter(|s| s.gen_ai_tool.is_some()).count(),
                "input_tokens": ss.iter().map(|s| s.input_tokens.unwrap_or(0)).sum::<i64>(),
                "output_tokens": ss.iter().map(|s| s.output_tokens.unwrap_or(0)).sum::<i64>(),
                "errors": ss.iter().filter(|s| s.status_code == "error").count(),
                "models": models.into_iter().collect::<Vec<_>>(),
            });
            (start, v)
        })
        .collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.0));
    rows.into_iter().map(|r| r.1).collect()
}

async fn runs(
    State(dir): State<Arc<PathBuf>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let limit: usize = q.get("limit").and_then(|v| v.parse().ok()).unwrap_or(500);
    let spans = match load(&dir) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let all = summarize(&spans);
    let total = all.len();
    let rows: Vec<Value> = all.into_iter().take(limit).collect();
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "total": total, "runs": rows })),
    )
        .into_response()
}

async fn run(State(dir): State<Arc<PathBuf>>, AxPath(id): AxPath<String>) -> Response {
    let spans = match load(&dir) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let mut ss: Vec<&Span> = spans.iter().filter(|s| s.trace_id == id).collect();
    if ss.is_empty() {
        return (StatusCode::NOT_FOUND, "no such trace").into_response();
    }
    ss.sort_by_key(|s| s.start_ns);
    let parse = |t: &str| serde_json::from_str::<Value>(t).unwrap_or(Value::Null);
    let out: Vec<Value> = ss
        .iter()
        .map(|s| {
            json!({
                "span_id": s.span_id, "parent_span_id": s.parent_span_id, "name": s.name,
                "kind": s.kind, "service": s.service_name, "start_ns": s.start_ns, "end_ns": s.end_ns,
                "duration_ms": s.duration_ms, "status": s.status_code, "status_message": s.status_message,
                "system": s.gen_ai_system, "operation": s.gen_ai_operation, "model": s.gen_ai_model,
                "tool": s.gen_ai_tool, "input_tokens": s.input_tokens, "output_tokens": s.output_tokens,
                "attributes": parse(&s.attributes), "resource": parse(&s.resource_attributes),
                "events": parse(&s.events),
            })
        })
        .collect();
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "trace_id": id, "spans": out })),
    )
        .into_response()
}
