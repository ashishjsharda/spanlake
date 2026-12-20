//! Parquet on disk. Files are written to a hidden temp name and renamed when
//! complete, so DuckDB (or anything else) never sees a half-written file.

use crate::span::Span;
use anyhow::{Context, Result};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub fn schema() -> Arc<Schema> {
    let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("parent_span_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("start_time", ts.clone(), false),
        Field::new("end_time", ts, false),
        Field::new("duration_ms", DataType::Float64, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("status_message", DataType::Utf8, false),
        Field::new("gen_ai_system", DataType::Utf8, true),
        Field::new("gen_ai_operation", DataType::Utf8, true),
        Field::new("gen_ai_model", DataType::Utf8, true),
        Field::new("gen_ai_tool", DataType::Utf8, true),
        Field::new("input_tokens", DataType::Int64, true),
        Field::new("output_tokens", DataType::Int64, true),
        Field::new("attributes", DataType::Utf8, false),
        Field::new("resource_attributes", DataType::Utf8, false),
        Field::new("events", DataType::Utf8, false),
    ]))
}

fn to_batch(spans: &[Span]) -> Result<RecordBatch> {
    macro_rules! strs {
        ($f:ident) => {
            Arc::new(StringArray::from_iter_values(
                spans.iter().map(|s| s.$f.as_str()),
            )) as ArrayRef
        };
    }
    macro_rules! opt_strs {
        ($f:ident) => {
            Arc::new(
                spans
                    .iter()
                    .map(|s| s.$f.as_deref())
                    .collect::<StringArray>(),
            ) as ArrayRef
        };
    }
    let cols: Vec<ArrayRef> = vec![
        strs!(trace_id),
        strs!(span_id),
        strs!(parent_span_id),
        strs!(name),
        strs!(kind),
        strs!(service_name),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(spans.iter().map(|s| s.start_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(spans.iter().map(|s| s.end_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(Float64Array::from_iter_values(
            spans.iter().map(|s| s.duration_ms),
        )),
        strs!(status_code),
        strs!(status_message),
        opt_strs!(gen_ai_system),
        opt_strs!(gen_ai_operation),
        opt_strs!(gen_ai_model),
        opt_strs!(gen_ai_tool),
        Arc::new(spans.iter().map(|s| s.input_tokens).collect::<Int64Array>()),
        Arc::new(
            spans
                .iter()
                .map(|s| s.output_tokens)
                .collect::<Int64Array>(),
        ),
        strs!(attributes),
        strs!(resource_attributes),
        strs!(events),
    ];
    Ok(RecordBatch::try_new(schema(), cols)?)
}

static SEQ: AtomicU64 = AtomicU64::new(0);

/// Write one Parquet file under `<dir>/date=YYYY-MM-DD/`. Returns its path.
pub fn write_file(dir: &Path, spans: &[Span]) -> Result<PathBuf> {
    let now = chrono::Utc::now();
    let part = dir.join(format!("date={}", now.format("%Y-%m-%d")));
    std::fs::create_dir_all(&part).with_context(|| format!("creating {}", part.display()))?;
    let base = format!(
        "spans-{}-{}-{}.parquet",
        now.timestamp_millis(),
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    );
    let tmp = part.join(format!(".{base}.tmp"));
    let fin = part.join(&base);

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let file = File::create(&tmp)?;
    let mut w = ArrowWriter::try_new(file, schema(), Some(props))?;
    w.write(&to_batch(spans)?)?;
    w.close()?;
    std::fs::rename(&tmp, &fin)?;
    Ok(fin)
}

fn parquet_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        let hidden = p
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with('.'));
        if hidden {
            continue;
        }
        if p.is_dir() {
            parquet_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "parquet") {
            out.push(p);
        }
    }
}

/// Read every span back (used by `ls` and `show`).
pub fn read_all(dir: &Path) -> Result<Vec<Span>> {
    let mut files = vec![];
    parquet_files(dir, &mut files);
    let mut out = vec![];
    for f in files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&f)?)?.build()?;
        for batch in reader {
            let b = batch?;
            let st = |n: &str| {
                b.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let i64c = |n: &str| {
                b.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone()
            };
            let tsc = |n: &str| {
                b.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .clone()
            };
            let (tid, sid, pid, name, kind, svc) = (
                st("trace_id"),
                st("span_id"),
                st("parent_span_id"),
                st("name"),
                st("kind"),
                st("service_name"),
            );
            let (start, end) = (tsc("start_time"), tsc("end_time"));
            let dur = b
                .column_by_name("duration_ms")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            let (code, msg) = (st("status_code"), st("status_message"));
            let (sys, op, model, tool) = (
                st("gen_ai_system"),
                st("gen_ai_operation"),
                st("gen_ai_model"),
                st("gen_ai_tool"),
            );
            let (inp, outp) = (i64c("input_tokens"), i64c("output_tokens"));
            let (attrs, rattrs, events) =
                (st("attributes"), st("resource_attributes"), st("events"));
            let opt_s = |a: &StringArray, i| (!a.is_null(i)).then(|| a.value(i).to_string());
            let opt_i = |a: &Int64Array, i| (!a.is_null(i)).then(|| a.value(i));
            for i in 0..b.num_rows() {
                out.push(Span {
                    trace_id: tid.value(i).into(),
                    span_id: sid.value(i).into(),
                    parent_span_id: pid.value(i).into(),
                    name: name.value(i).into(),
                    kind: kind.value(i).into(),
                    service_name: svc.value(i).into(),
                    start_ns: start.value(i),
                    end_ns: end.value(i),
                    duration_ms: dur.value(i),
                    status_code: code.value(i).into(),
                    status_message: msg.value(i).into(),
                    gen_ai_system: opt_s(&sys, i),
                    gen_ai_operation: opt_s(&op, i),
                    gen_ai_model: opt_s(&model, i),
                    gen_ai_tool: opt_s(&tool, i),
                    input_tokens: opt_i(&inp, i),
                    output_tokens: opt_i(&outp, i),
                    attributes: attrs.value(i).into(),
                    resource_attributes: rattrs.value(i).into(),
                    events: events.value(i).into(),
                });
            }
        }
    }
    Ok(out)
}
