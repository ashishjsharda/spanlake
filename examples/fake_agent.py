"""Simulates a few AI agent runs and exports them to spanlake over OTLP/HTTP.

pip install opentelemetry-sdk opentelemetry-exporter-otlp-proto-http
python examples/fake_agent.py
"""
import random
import time

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode

ENDPOINT = "http://127.0.0.1:4318/v1/traces"
providers = {}


def tracer_for(service):
    if service not in providers:
        p = TracerProvider(resource=Resource.create({"service.name": service}))
        p.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=ENDPOINT)))
        providers[service] = p
    return providers[service].get_tracer("fake-agent")


def llm(t, model, tin, tout, prompt="", reply=""):
    with t.start_as_current_span(f"chat {model}") as s:
        s.set_attribute("gen_ai.operation.name", "chat")
        s.set_attribute("gen_ai.system", "anthropic" if "claude" in model else "openai")
        s.set_attribute("gen_ai.request.model", model)
        s.set_attribute("gen_ai.usage.input_tokens", tin)
        s.set_attribute("gen_ai.usage.output_tokens", tout)
        if prompt:
            s.set_attribute("gen_ai.prompt", prompt)
        if reply:
            s.set_attribute("gen_ai.completion", reply)
        time.sleep(random.uniform(0.06, 0.18))


def tool(t, name, args="{}", error=None):
    with t.start_as_current_span(f"execute_tool {name}") as s:
        s.set_attribute("gen_ai.operation.name", "execute_tool")
        s.set_attribute("gen_ai.tool.name", name)
        s.set_attribute("gen_ai.tool.call.arguments", args)
        time.sleep(random.uniform(0.02, 0.09))
        if error:
            s.set_status(Status(StatusCode.ERROR, error))
            s.add_event("exception", {"exception.type": "TimeoutError", "exception.message": error})


def support_refund(order, fail=False):
    t = tracer_for("support-agent")
    with t.start_as_current_span(f"invoke_agent refund order #{order}") as root:
        root.set_attribute("gen_ai.operation.name", "invoke_agent")
        llm(t, "claude-sonnet-4-5", 1200, 180, f"Customer wants a refund for order #{order}", "I'll look up the order.")
        tool(t, "search_orders", f'{{"order_id": {order}}}')
        llm(t, "claude-sonnet-4-5", 1650, 90)
        tool(t, "refund_payment", f'{{"order_id": {order}, "amount": 49.0}}',
             error="refund_payment: payments API timeout after 30s" if fail else None)
        llm(t, "claude-haiku-4-5", 900, 60)
        if fail:
            root.set_status(Status(StatusCode.ERROR, "tool refund_payment failed"))


def research(topic):
    t = tracer_for("research-agent")
    with t.start_as_current_span(f"invoke_agent research: {topic}") as root:
        root.set_attribute("gen_ai.operation.name", "invoke_agent")
        with t.start_as_current_span("plan"):
            llm(t, "claude-opus-4-5", 2400, 520, f"Research: {topic}", "1. search 2. read top 3 3. summarize")
        with t.start_as_current_span("gather sources"):
            tool(t, "web_search", f'{{"q": "{topic}"}}')
            for i in range(3):
                tool(t, "fetch_url", f'{{"url": "https://example.com/{i}"}}')
        with t.start_as_current_span("summarize"):
            llm(t, "claude-sonnet-4-5", 9800, 1100)
            llm(t, "claude-haiku-4-5", 1400, 220)


def coding(task):
    t = tracer_for("coding-agent")
    with t.start_as_current_span(f"invoke_agent {task}") as root:
        root.set_attribute("gen_ai.operation.name", "invoke_agent")
        llm(t, "gpt-5", 3100, 400)
        tool(t, "read_file", '{"path": "src/auth.rs"}')
        tool(t, "run_tests", '{"cmd": "cargo test"}')
        llm(t, "gpt-5", 5200, 950)
        tool(t, "apply_patch", '{"files": 2}')
        tool(t, "run_tests", '{"cmd": "cargo test"}')


if __name__ == "__main__":
    support_refund(4412)
    research("drone traffic rules in the EU")
    support_refund(4413, fail=True)
    coding("fix login redirect bug")
    support_refund(4415)
    research("OTel GenAI conventions")
    for p in providers.values():
        p.shutdown()
    print("sent 6 agent runs")
