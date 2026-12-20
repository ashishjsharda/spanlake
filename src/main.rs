mod span;
mod store;
mod ui;

use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use clap::{Parser, Subcommand};
use prost::Message;
use span::Span;
use std::collections::{BTreeSet, HashMap};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(
    name = "spanlake",
    version,
    about = "See every AI agent run. One binary. Traces land in local Parquet."
)]
struct Cli {
    /// Where Parquet files are stored
    #[arg(
        long,
        global = true,
        default_value = "./spanlake-data",
        env = "SPANLAKE_DIR"
    )]
    dir: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the OTLP/HTTP receiver (point your agent's exporter here)
    Serve {
        /// Address to listen on. Localhost by default: your traces never leave the machine.
        #[arg(long, default_value = "127.0.0.1:4318")]
        addr: String,
        /// Flush buffered spans to Parquet at least this often (seconds)
        #[arg(long, default_value_t = 2)]
        flush_secs: u64,
        /// Flush early once this many spans are buffered
        #[arg(long, default_value_t = 10_000)]
        batch: usize,
    },
    /// List recent agent runs (one row per trace)
    Ls {
        #[arg(short = 'n', long, default_value_t = 20)]
        limit: usize,
    },
    /// Show one run as a tree (trace id or a unique prefix)
    Show { trace_id: String },
    /// Open the web UI only (no receiver). `serve` already includes the UI.
    Ui {
        #[arg(long, default_value = "127.0.0.1:4319")]
        addr: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve {
            addr,
            flush_secs,
            batch,
        } => serve(cli.dir, addr, flush_secs, batch).await,
        Cmd::Ls { limit } => ls(&cli.dir, limit),
        Cmd::Show { trace_id } => show(&cli.dir, &trace_id),
        Cmd::Ui { addr } => {
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            tracing::info!(
                "spanlake UI on http://{addr}/  (reading {})",
                cli.dir.display()
            );
            axum::serve(listener, ui::router(cli.dir)).await?;
            Ok(())
        }
    }
}

// ---------------- serve ----------------

async fn serve(dir: PathBuf, addr: String, flush_secs: u64, batch: usize) -> Result<()> {
    let (tx, rx) = mpsc::channel::<Vec<Span>>(1024);
    let writer = tokio::spawn(writer_loop(
        dir.clone(),
        rx,
        Duration::from_secs(flush_secs),
        batch,
    ));

    let app = Router::new()
        .route("/v1/traces", post(ingest))
        .route("/health", get(|| async { "ok" }))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(tx)
        .merge(ui::router(dir.clone()));

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("spanlake listening on http://{addr}/v1/traces  (OTLP/HTTP, protobuf or JSON)");
    tracing::info!("web UI at http://{addr}/");
    tracing::info!("writing Parquet to {}", dir.display());
    tracing::info!(
        "query: duckdb -c \"SELECT * FROM '{}/**/*.parquet' LIMIT 10\"",
        dir.display()
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutting down, flushing buffered spans…");
        })
        .await?;
    // Router (and its sender) is dropped here, so the writer drains and exits.
    writer.await??;
    Ok(())
}

async fn writer_loop(
    dir: PathBuf,
    mut rx: mpsc::Receiver<Vec<Span>>,
    every: Duration,
    batch: usize,
) -> Result<()> {
    let mut buf: Vec<Span> = Vec::new();
    let mut tick = tokio::time::interval(every);
    loop {
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(spans) => {
                    buf.extend(spans);
                    if buf.len() >= batch { flush(&dir, &mut buf).await; }
                }
                None => { flush(&dir, &mut buf).await; return Ok(()); }
            },
            _ = tick.tick() => flush(&dir, &mut buf).await,
        }
    }
}

async fn flush(dir: &Path, buf: &mut Vec<Span>) {
    if buf.is_empty() {
        return;
    }
    let spans = std::mem::take(buf);
    let n = spans.len();
    let d = dir.to_path_buf();
    match tokio::task::spawn_blocking(move || store::write_file(&d, &spans)).await {
        Ok(Ok(p)) => tracing::info!("wrote {n} spans → {}", p.display()),
        Ok(Err(e)) => tracing::error!("write failed, {n} spans dropped: {e:#}"),
        Err(e) => tracing::error!("writer task panicked: {e}"),
    }
}

fn bad(msg: String) -> Response {
    (StatusCode::BAD_REQUEST, msg).into_response()
}

async fn ingest(
    State(tx): State<mpsc::Sender<Vec<Span>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let gz = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("gzip"));
    let body: Vec<u8> = if gz {
        let mut out = Vec::new();
        if let Err(e) = flate2::read::GzDecoder::new(&body[..]).read_to_end(&mut out) {
            return bad(format!("bad gzip: {e}"));
        }
        out
    } else {
        body.to_vec()
    };

    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("json"));

    let spans = if is_json {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(v) => span::from_json(&v),
            Err(e) => return bad(format!("bad json: {e}")),
        }
    } else {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        match ExportTraceServiceRequest::decode(&body[..]) {
            Ok(req) => span::from_proto(req),
            Err(e) => return bad(format!("bad protobuf: {e}")),
        }
    };

    if !spans.is_empty() && tx.send(spans).await.is_err() {
        return (StatusCode::SERVICE_UNAVAILABLE, "writer stopped").into_response();
    }
    // An empty ExportTraceServiceResponse is zero bytes in protobuf, `{}` in JSON.
    if is_json {
        ([(header::CONTENT_TYPE, "application/json")], "{}").into_response()
    } else {
        (
            [(header::CONTENT_TYPE, "application/x-protobuf")],
            Vec::<u8>::new(),
        )
            .into_response()
    }
}

// ---------------- ls / show ----------------

fn fmt_ms(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{:.2}s", ms / 1000.0)
    } else {
        format!("{ms:.0}ms")
    }
}

fn fmt_time(ns: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(ns)
        .with_timezone(&chrono::Local)
        .format("%m-%d %H:%M:%S")
        .to_string()
}

fn ls(dir: &Path, limit: usize) -> Result<()> {
    let spans = store::read_all(dir)?;
    if spans.is_empty() {
        println!(
            "No traces yet in {}. Run `spanlake serve` and point your agent at it.",
            dir.display()
        );
        return Ok(());
    }
    let mut by_trace: HashMap<&str, Vec<&Span>> = HashMap::new();
    for s in &spans {
        by_trace.entry(&s.trace_id).or_default().push(s);
    }
    struct Row {
        id: String,
        start: i64,
        dur: f64,
        root: String,
        n: usize,
        llm: usize,
        tools: usize,
        tokens: i64,
        errors: usize,
        models: String,
    }
    let mut rows: Vec<Row> = by_trace
        .into_iter()
        .map(|(id, ss)| {
            let start = ss.iter().map(|s| s.start_ns).min().unwrap();
            let end = ss.iter().map(|s| s.end_ns).max().unwrap();
            let root = ss
                .iter()
                .find(|s| s.parent_span_id.is_empty())
                .or_else(|| ss.iter().min_by_key(|s| s.start_ns))
                .map(|s| s.name.clone())
                .unwrap_or_default();
            let models: BTreeSet<&str> = ss
                .iter()
                .filter_map(|s| s.gen_ai_model.as_deref())
                .collect();
            Row {
                id: id.to_string(),
                start,
                dur: (end - start) as f64 / 1e6,
                root,
                n: ss.len(),
                llm: ss
                    .iter()
                    .filter(|s| s.gen_ai_model.is_some() || s.input_tokens.is_some())
                    .count(),
                tools: ss.iter().filter(|s| s.gen_ai_tool.is_some()).count(),
                tokens: ss
                    .iter()
                    .map(|s| s.input_tokens.unwrap_or(0) + s.output_tokens.unwrap_or(0))
                    .sum(),
                errors: ss.iter().filter(|s| s.status_code == "error").count(),
                models: models.into_iter().collect::<Vec<_>>().join(","),
            }
        })
        .collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.start));

    println!(
        "{:<12} {:<14} {:>8} {:>5} {:>4} {:>5} {:>8} {:>4}  {:<28} {}",
        "TRACE", "STARTED", "DURATION", "SPANS", "LLM", "TOOLS", "TOKENS", "ERR", "ROOT", "MODELS"
    );
    for r in rows.iter().take(limit) {
        let err = if r.errors > 0 {
            format!("{}!", r.errors)
        } else {
            "0".into()
        };
        let root: String = r.root.chars().take(28).collect();
        println!(
            "{:<12} {:<14} {:>8} {:>5} {:>4} {:>5} {:>8} {:>4}  {:<28} {}",
            &r.id[..r.id.len().min(12)],
            fmt_time(r.start),
            fmt_ms(r.dur),
            r.n,
            r.llm,
            r.tools,
            r.tokens,
            err,
            root,
            r.models
        );
    }
    if rows.len() > limit {
        println!("… {} more (use -n)", rows.len() - limit);
    }
    Ok(())
}

fn show(dir: &Path, prefix: &str) -> Result<()> {
    let spans = store::read_all(dir)?;
    let ids: BTreeSet<&str> = spans
        .iter()
        .map(|s| s.trace_id.as_str())
        .filter(|t| t.starts_with(prefix))
        .collect();
    let tid = match ids.len() {
        0 => anyhow::bail!("no trace matches '{prefix}'"),
        1 => *ids.iter().next().unwrap(),
        n => anyhow::bail!("'{prefix}' matches {n} traces; use a longer prefix"),
    };
    let mut ss: Vec<&Span> = spans.iter().filter(|s| s.trace_id == tid).collect();
    ss.sort_by_key(|s| s.start_ns);
    let ids_in: BTreeSet<&str> = ss.iter().map(|s| s.span_id.as_str()).collect();
    let mut children: HashMap<&str, Vec<&Span>> = HashMap::new();
    let mut roots = vec![];
    for s in &ss {
        if s.parent_span_id.is_empty() || !ids_in.contains(s.parent_span_id.as_str()) {
            roots.push(*s);
        } else {
            children.entry(&s.parent_span_id).or_default().push(*s);
        }
    }
    let t0 = ss.first().map(|s| s.start_ns).unwrap_or(0);
    println!("trace {tid}  ({} spans)\n", ss.len());

    fn walk(s: &Span, depth: usize, t0: i64, children: &HashMap<&str, Vec<&Span>>) {
        let mut extra = vec![];
        if let Some(m) = &s.gen_ai_model {
            extra.push(m.clone());
        }
        if let Some(t) = &s.gen_ai_tool {
            extra.push(format!("tool={t}"));
        }
        if s.input_tokens.is_some() || s.output_tokens.is_some() {
            extra.push(format!(
                "tokens {}→{}",
                s.input_tokens.unwrap_or(0),
                s.output_tokens.unwrap_or(0)
            ));
        }
        if s.status_code == "error" {
            let m = if s.status_message.is_empty() {
                String::new()
            } else {
                format!(": {}", s.status_message)
            };
            extra.push(format!("ERROR{m}"));
        }
        println!(
            "+{:>8}  {:>8}  {}{}{}",
            fmt_ms((s.start_ns - t0) as f64 / 1e6),
            fmt_ms(s.duration_ms),
            "  ".repeat(depth),
            s.name,
            if extra.is_empty() {
                String::new()
            } else {
                format!("  [{}]", extra.join(" · "))
            }
        );
        if let Some(kids) = children.get(s.span_id.as_str()) {
            for k in kids {
                walk(k, depth + 1, t0, children);
            }
        }
    }
    for r in roots {
        walk(r, 0, t0, &children);
    }
    Ok(())
}
