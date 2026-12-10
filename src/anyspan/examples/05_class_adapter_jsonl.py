"""Shows: A JSONL adapter and failure isolation between adapters.
Code: blocking
Run: uv run --frozen python examples/05_class_adapter_jsonl.py
"""

import logging
import sys
import anyspan as telemetry


class JsonlAdapter:
    def __init__(self, out):
        self.out = out

    def on_span_start(self, span):
        pass

    def on_span_event(self, span, event):
        pass

    def on_span_end(self, span):
        self.out.write(span.model_dump_json() + "\n")


class BrokenAdapter(JsonlAdapter):
    def on_span_end(self, span):
        raise RuntimeError("demo export failure")


def main():
    logging.basicConfig(
        level=logging.ERROR, format="%(levelname)s: %(message)s"
    )
    broken, jsonl = BrokenAdapter(sys.stdout), JsonlAdapter(sys.stdout)
    telemetry.register(broken)
    telemetry.register(jsonl)
    try:
        with telemetry.span("invoice") as span:
            span.set_attrs(invoice_id="inv_123", total=42)
            span.add_event("approved")
        telemetry.flush()
        print(
            "The exporter raised; the invoice and the JSONL adapter still finished."
        )
    finally:
        telemetry.unregister(jsonl)
        telemetry.unregister(broken)


if __name__ == "__main__":
    main()
