# spanlake

**See every AI agent run. One binary. Your traces stay on your machine.**

spanlake is a tiny OpenTelemetry receiver for AI agents. Point your agent's OTLP exporter at it, and every run lands as Parquet files on your disk. Browse runs in the terminal, or query them with DuckDB.

No Docker. No Postgres. No ClickHouse. No account. ~10 MB binary, ~9 MB RAM.

![spanlake web UI](https://raw.githubusercontent.com/ashishjsharda/spanlake/main/docs/ui.png)

```
$ spanlake ls
TRACE        STARTED        DURATION SPANS  LLM TOOLS   TOKENS  ERR  ROOT                         MODELS
2f195923d373 12-20 10:55:40    339ms     6    3     2     4080    0  invoke_agent where is my pac claude-haiku-4-5,claude-sonnet-4-5
d635afe704ca 12-20 10:55:40    388ms     6    3     2     4080   2!  invoke_agent refund order #4 claude-haiku-4-5,claude-sonnet-4-5

$ spanlake show d635
trace d635afe704caaa45d3515d33d081785a  (6 spans)

+     0ms     388ms  invoke_agent refund order #4413  [ERROR: tool failed]
+     0ms      78ms    chat claude-sonnet-4-5  [claude-sonnet-4-5 · tokens 1200→180]
+    78ms      52ms    execute_tool search_orders  [tool=search_orders]
+   131ms     102ms    chat claude-sonnet-4-5  [claude-sonnet-4-5 · tokens 1650→90]
+   234ms      26ms    execute_tool refund_payment  [tool=refund_payment · ERROR: refund_payment: timeout after 30s]
+   260ms     128ms    chat claude-haiku-4-5  [claude-haiku-4-5 · tokens 900→60]
```

## Why

Agent observability tools are great, until you have to self-host one. Most need a database, a queue, and a Docker Compose file. spanlake is the opposite: one process, plain files, standard formats. If you stop using it, your data is still just Parquet.

## Install

```bash
cargo install spanlake
```

Or grab a prebuilt binary from [Releases](https://github.com/ashishjsharda/spanlake/releases) (Linux, macOS, Windows).

## Use

**1. Start it**

```bash
spanlake serve
# listening on http://127.0.0.1:4318/v1/traces
```

**2. Point your agent at it.** Anything that speaks OpenTelemetry over HTTP works. Usually it's one env var:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
```

Try it with the included fake agent:

```bash
pip install opentelemetry-sdk opentelemetry-exporter-otlp-proto-http
python examples/fake_agent.py
```

**3. Look at runs**

Open **http://127.0.0.1:4318/** for the web UI: every run, a timeline of LLM and tool calls, failed steps in red, full attributes on click. It refreshes live. (`spanlake ui` opens it without the receiver.)

Or stay in the terminal:

```bash
spanlake ls            # recent runs: duration, LLM calls, tool calls, tokens, errors
spanlake show d635     # one run as a tree (any unique trace-id prefix)
```

**4. Ask anything with SQL**

```sql
-- duckdb
SELECT gen_ai_model, count(*) AS calls, sum(input_tokens) AS in_tok, sum(output_tokens) AS out_tok
FROM './spanlake-data/**/*.parquet'
WHERE gen_ai_model IS NOT NULL
GROUP BY 1 ORDER BY 2 DESC;

-- which tools fail, and why
SELECT gen_ai_tool, status_message, count(*)
FROM './spanlake-data/**/*.parquet'
WHERE status_code = 'error' AND gen_ai_tool IS NOT NULL
GROUP BY ALL;
```

Works the same from Python (`duckdb`, `polars`, `pandas`), Jupyter, or any tool that reads Parquet.

## What gets stored

One row per span, partitioned by day: `spanlake-data/date=YYYY-MM-DD/*.parquet`.

| column | notes |
|---|---|
| `trace_id`, `span_id`, `parent_span_id` | hex |
| `name`, `kind`, `service_name` | |
| `start_time`, `end_time`, `duration_ms` | UTC timestamps (ns) |
| `status_code`, `status_message` | `ok` / `error` / `unset` |
| `gen_ai_system`, `gen_ai_operation`, `gen_ai_model`, `gen_ai_tool` | pulled from attributes |
| `input_tokens`, `output_tokens` | pulled from attributes |
| `attributes`, `resource_attributes`, `events` | full JSON, query with `json_extract` |

Agent fields follow the [OpenTelemetry GenAI conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/) (`gen_ai.*`), with OpenInference names (`llm.model_name`, `llm.token_count.*`) as fallback. Any instrumentation that emits those attributes (OpenLLMetry, OpenInference instrumentors, plain OTel) fills these columns. Anything else still lands, with its attributes in the JSON column.

Files are written to a temp name and renamed when complete, so readers never see half-written files.

## Options

```
spanlake serve --addr 127.0.0.1:4318   # bind address (localhost by default)
               --flush-secs 2           # flush to Parquet at least this often
               --batch 10000            # or once this many spans are buffered
spanlake --dir ./spanlake-data ...      # data folder (or SPANLAKE_DIR)
```

Accepts OTLP/HTTP with protobuf or JSON bodies, gzip or not.

## Roadmap

- [ ] OTLP/gRPC (port 4317)
- [x] Local web UI
- [ ] Cost per run (token prices per model)
- [ ] Retention / compaction of small files
- [ ] Failed run → reproducible test case

Ideas and PRs welcome.

## License

MIT
