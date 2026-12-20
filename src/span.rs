//! One flat row per span, plus the conversions from OTLP protobuf and OTLP JSON.

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Default)]
pub struct Span {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub name: String,
    pub kind: String,
    pub service_name: String,
    pub start_ns: i64,
    pub end_ns: i64,
    pub duration_ms: f64,
    pub status_code: String,
    pub status_message: String,
    // Agent / LLM fields, pulled out of attributes so they are easy to query.
    pub gen_ai_system: Option<String>,
    pub gen_ai_operation: Option<String>,
    pub gen_ai_model: Option<String>,
    pub gen_ai_tool: Option<String>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    // Everything else, as JSON text. DuckDB can query it with json_extract.
    pub attributes: String,
    pub resource_attributes: String,
    pub events: String,
}

fn kind_name(k: i64) -> &'static str {
    match k {
        1 => "internal",
        2 => "server",
        3 => "client",
        4 => "producer",
        5 => "consumer",
        _ => "unspecified",
    }
}

fn status_name(c: i64) -> &'static str {
    match c {
        1 => "ok",
        2 => "error",
        _ => "unset",
    }
}

fn first_str(attrs: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| match attrs.get(*k) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    })
}

fn first_int(attrs: &Map<String, Value>, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|k| match attrs.get(*k) {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) => s.parse().ok(),
        _ => None,
    })
}

#[allow(clippy::too_many_arguments)]
fn build(
    trace_id: String,
    span_id: String,
    parent_span_id: String,
    name: String,
    kind: i64,
    start_ns: i64,
    end_ns: i64,
    status_code: i64,
    status_message: String,
    attrs: Map<String, Value>,
    resource: &Map<String, Value>,
    events: Vec<Value>,
) -> Span {
    let service_name = resource
        .get("service.name")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    Span {
        trace_id,
        span_id,
        parent_span_id,
        name,
        kind: kind_name(kind).into(),
        service_name,
        start_ns,
        end_ns,
        duration_ms: (end_ns - start_ns).max(0) as f64 / 1_000_000.0,
        status_code: status_name(status_code).into(),
        status_message,
        // OpenTelemetry GenAI conventions first, OpenInference names as fallback.
        gen_ai_system: first_str(
            &attrs,
            &[
                "gen_ai.system",
                "gen_ai.provider.name",
                "llm.provider",
                "llm.system",
            ],
        ),
        gen_ai_operation: first_str(
            &attrs,
            &["gen_ai.operation.name", "openinference.span.kind"],
        ),
        gen_ai_model: first_str(
            &attrs,
            &[
                "gen_ai.request.model",
                "gen_ai.response.model",
                "llm.model_name",
            ],
        ),
        gen_ai_tool: first_str(&attrs, &["gen_ai.tool.name", "tool.name"]),
        input_tokens: first_int(
            &attrs,
            &[
                "gen_ai.usage.input_tokens",
                "gen_ai.usage.prompt_tokens",
                "llm.token_count.prompt",
            ],
        ),
        output_tokens: first_int(
            &attrs,
            &[
                "gen_ai.usage.output_tokens",
                "gen_ai.usage.completion_tokens",
                "llm.token_count.completion",
            ],
        ),
        attributes: Value::Object(attrs).to_string(),
        resource_attributes: Value::Object(resource.clone()).to_string(),
        events: Value::Array(events).to_string(),
    }
}

// ---------- protobuf ----------

fn any_to_json(v: &AnyValue) -> Value {
    use any_value::Value as V;
    match &v.value {
        Some(V::StringValue(s)) => Value::String(s.clone()),
        Some(V::BoolValue(b)) => Value::Bool(*b),
        Some(V::IntValue(i)) => Value::from(*i),
        Some(V::DoubleValue(d)) => serde_json::Number::from_f64(*d)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Some(V::ArrayValue(a)) => Value::Array(a.values.iter().map(any_to_json).collect()),
        Some(V::KvlistValue(kv)) => Value::Object(kvs_to_map(&kv.values)),
        Some(V::BytesValue(b)) => Value::String(hex::encode(b)),
        #[allow(unreachable_patterns)]
        _ => Value::Null,
    }
}

fn kvs_to_map(kvs: &[KeyValue]) -> Map<String, Value> {
    kvs.iter()
        .map(|kv| {
            (
                kv.key.clone(),
                kv.value.as_ref().map(any_to_json).unwrap_or(Value::Null),
            )
        })
        .collect()
}

pub fn from_proto(req: ExportTraceServiceRequest) -> Vec<Span> {
    let mut out = Vec::new();
    for rs in req.resource_spans {
        let resource = rs
            .resource
            .as_ref()
            .map(|r| kvs_to_map(&r.attributes))
            .unwrap_or_default();
        for ss in rs.scope_spans {
            for s in ss.spans {
                let events = s
                    .events
                    .iter()
                    .map(|e| {
                        serde_json::json!({
                            "name": e.name,
                            "time_ns": e.time_unix_nano,
                            "attributes": kvs_to_map(&e.attributes),
                        })
                    })
                    .collect();
                let (code, msg) = s
                    .status
                    .as_ref()
                    .map(|st| (st.code as i64, st.message.clone()))
                    .unwrap_or_default();
                out.push(build(
                    hex::encode(&s.trace_id),
                    hex::encode(&s.span_id),
                    hex::encode(&s.parent_span_id),
                    s.name.clone(),
                    s.kind as i64,
                    s.start_time_unix_nano as i64,
                    s.end_time_unix_nano as i64,
                    code,
                    msg,
                    kvs_to_map(&s.attributes),
                    &resource,
                    events,
                ));
            }
        }
    }
    out
}

// ---------- JSON (OTLP/HTTP JSON encoding) ----------

fn json_any(v: &Value) -> Value {
    let Some(o) = v.as_object() else {
        return Value::Null;
    };
    if let Some(s) = o.get("stringValue") {
        return s.clone();
    }
    if let Some(b) = o.get("boolValue") {
        return b.clone();
    }
    if let Some(i) = o.get("intValue") {
        // int64 arrives as a string in OTLP JSON
        return match i {
            Value::String(s) => s.parse::<i64>().map(Value::from).unwrap_or(i.clone()),
            _ => i.clone(),
        };
    }
    if let Some(d) = o.get("doubleValue") {
        return d.clone();
    }
    if let Some(a) = o.get("arrayValue") {
        let vals = a
            .get("values")
            .and_then(|x| x.as_array())
            .cloned()
            .unwrap_or_default();
        return Value::Array(vals.iter().map(json_any).collect());
    }
    if let Some(kv) = o.get("kvlistValue") {
        return Value::Object(json_kvs(kv.get("values").unwrap_or(&Value::Null)));
    }
    if let Some(b) = o.get("bytesValue") {
        return b.clone();
    }
    Value::Null
}

fn json_kvs(v: &Value) -> Map<String, Value> {
    v.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|kv| {
                    let k = kv.get("key")?.as_str()?.to_string();
                    Some((k, kv.get("value").map(json_any).unwrap_or(Value::Null)))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn json_i64(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::String(s)) => s.parse().unwrap_or(0),
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
        _ => 0,
    }
}

fn json_kind(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::String(s)) => match s.as_str() {
            "SPAN_KIND_INTERNAL" => 1,
            "SPAN_KIND_SERVER" => 2,
            "SPAN_KIND_CLIENT" => 3,
            "SPAN_KIND_PRODUCER" => 4,
            "SPAN_KIND_CONSUMER" => 5,
            _ => 0,
        },
        other => json_i64(other),
    }
}

fn json_status(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::String(s)) => match s.as_str() {
            "STATUS_CODE_OK" => 1,
            "STATUS_CODE_ERROR" => 2,
            _ => 0,
        },
        other => json_i64(other),
    }
}

fn s(v: Option<&Value>) -> String {
    v.and_then(|x| x.as_str()).unwrap_or("").to_lowercase()
}

pub fn from_json(body: &Value) -> Vec<Span> {
    let mut out = Vec::new();
    let empty = vec![];
    for rs in body
        .get("resourceSpans")
        .and_then(|v| v.as_array())
        .unwrap_or(&empty)
    {
        let resource = rs
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .map(json_kvs)
            .unwrap_or_default();
        for ss in rs
            .get("scopeSpans")
            .and_then(|v| v.as_array())
            .unwrap_or(&empty)
        {
            for sp in ss.get("spans").and_then(|v| v.as_array()).unwrap_or(&empty) {
                let events = sp
                    .get("events")
                    .and_then(|v| v.as_array())
                    .unwrap_or(&empty)
                    .iter()
                    .map(|e| {
                        serde_json::json!({
                            "name": e.get("name").cloned().unwrap_or(Value::Null),
                            "time_ns": json_i64(e.get("timeUnixNano")),
                            "attributes": json_kvs(e.get("attributes").unwrap_or(&Value::Null)),
                        })
                    })
                    .collect();
                let status = sp.get("status");
                out.push(build(
                    s(sp.get("traceId")),
                    s(sp.get("spanId")),
                    s(sp.get("parentSpanId")),
                    sp.get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    json_kind(sp.get("kind")),
                    json_i64(sp.get("startTimeUnixNano")),
                    json_i64(sp.get("endTimeUnixNano")),
                    json_status(status.and_then(|st| st.get("code"))),
                    status
                        .and_then(|st| st.get("message"))
                        .and_then(|m| m.as_str())
                        .unwrap_or("")
                        .to_string(),
                    json_kvs(sp.get("attributes").unwrap_or(&Value::Null)),
                    &resource,
                    events,
                ));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_otlp_json_with_gen_ai_fields() {
        let body: Value = serde_json::from_str(
            r#"{"resourceSpans":[{"resource":{"attributes":[
            {"key":"service.name","value":{"stringValue":"agent"}}]},
            "scopeSpans":[{"spans":[{"traceId":"AB01","spanId":"CD02","name":"chat",
            "kind":"SPAN_KIND_CLIENT","startTimeUnixNano":"1000000","endTimeUnixNano":"3000000",
            "attributes":[{"key":"gen_ai.request.model","value":{"stringValue":"claude"}},
                          {"key":"gen_ai.usage.input_tokens","value":{"intValue":"42"}}],
            "status":{"code":"STATUS_CODE_ERROR","message":"x"}}]}]}]}"#,
        )
        .unwrap();
        let s = &from_json(&body)[0];
        assert_eq!(s.trace_id, "ab01");
        assert_eq!(s.kind, "client");
        assert_eq!(s.service_name, "agent");
        assert_eq!(s.duration_ms, 2.0);
        assert_eq!(s.gen_ai_model.as_deref(), Some("claude"));
        assert_eq!(s.input_tokens, Some(42));
        assert_eq!(s.status_code, "error");
    }

    #[test]
    fn round_trips_through_parquet() {
        let dir = std::env::temp_dir().join(format!("spanlake-test-{}", std::process::id()));
        let span = Span {
            trace_id: "t".into(),
            span_id: "s".into(),
            name: "n".into(),
            input_tokens: Some(7),
            attributes: "{}".into(),
            resource_attributes: "{}".into(),
            events: "[]".into(),
            ..Default::default()
        };
        crate::store::write_file(&dir, &[span]).unwrap();
        let back = crate::store::read_all(&dir).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].input_tokens, Some(7));
        std::fs::remove_dir_all(dir).ok();
    }
}
