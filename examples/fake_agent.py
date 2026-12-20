"""Simulates an AI agent run and exports it to spanlake over OTLP/HTTP.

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

provider = TracerProvider(resource=Resource.create({"service.name": "support-agent"}))
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint="http://127.0.0.1:4318/v1/traces")))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("fake-agent")


def llm_call(model, prompt_tokens, completion_tokens):
    with tracer.start_as_current_span(f"chat {model}") as s:
        s.set_attribute("gen_ai.operation.name", "chat")
        s.set_attribute("gen_ai.system", "anthropic")
        s.set_attribute("gen_ai.request.model", model)
        s.set_attribute("gen_ai.usage.input_tokens", prompt_tokens)
        s.set_attribute("gen_ai.usage.output_tokens", completion_tokens)
        time.sleep(random.uniform(0.05, 0.15))


def tool_call(name, fail=False):
    with tracer.start_as_current_span(f"execute_tool {name}") as s:
        s.set_attribute("gen_ai.operation.name", "execute_tool")
        s.set_attribute("gen_ai.tool.name", name)
        time.sleep(random.uniform(0.02, 0.08))
        if fail:
            s.set_status(Status(StatusCode.ERROR, f"{name}: timeout after 30s"))
            s.add_event("exception", {"exception.message": "upstream timeout"})


def run(task, fail_tool=False):
    with tracer.start_as_current_span(f"invoke_agent {task}") as root:
        root.set_attribute("gen_ai.operation.name", "invoke_agent")
        llm_call("claude-sonnet-4-5", 1200, 180)
        tool_call("search_orders")
        llm_call("claude-sonnet-4-5", 1650, 90)
        tool_call("refund_payment", fail=fail_tool)
        llm_call("claude-haiku-4-5", 900, 60)
        if fail_tool:
            root.set_status(Status(StatusCode.ERROR, "tool failed"))


if __name__ == "__main__":
    run("refund order #4412")
    run("refund order #4413", fail_tool=True)
    run("where is my package")
    provider.shutdown()
    print("sent 3 agent runs")
