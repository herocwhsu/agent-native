#!/usr/bin/env python3
"""Unit tests for scripts/eval/export-langfuse.py."""

import importlib.util
import json
import pathlib
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent.parent / "eval" / "export-langfuse.py"


def load_module():
    spec = importlib.util.spec_from_file_location("export_langfuse", SCRIPT_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


PRICING_RULES = [
    {"match": "sonnet-5.5", "matchType": "substring", "input": 2.0, "output": 10.0, "cacheRead": 0.1, "cacheWrite": 2.5},
]

SAMPLE_RECORD = {
    "run": {
        "run_id": "run-abc-123",
        "workflow_name": "repo-crud-pipeline",
        "status": "completed",
        "started_at": "2026-12-15T00:00:00Z",
        "finished_at": "2026-12-15T00:01:00Z",
    },
    "nodes": [
        {
            "node_id": "plan",
            "agent_id": "planner",
            "status": "completed",
            "attempt": 1,
            "started_at": "2026-12-15T00:00:01Z",
            "finished_at": "2026-12-15T00:00:20Z",
            "rendered_prompt": "Plan with token sk-lf-1234567890abcdef, sk-proj-abc1234567890xyz, sk-ant-api03-abcdef123456, and Bearer secret_token_12345678",
            "output": {
                "output": "Plan complete",
                "usage": {"input_tokens": 1000, "output_tokens": 200},
                "metadata": {
                    "model": "claude-sonnet-5.5",
                    "cache_read_input_tokens": 3000,
                    "cache_creation_input_tokens": 0,
                },
            },
        },
        {
            "node_id": "verify",
            "agent_id": "tester",
            "status": "completed",
            "attempt": 1,
            "started_at": "2026-12-15T00:00:21Z",
            "finished_at": "2026-12-15T00:00:22Z",
            "rendered_prompt": "run tests",
            "output": {"output": "Ran 5 tests\nOK"},
        },
    ],
}


class TestExportLangfuse(unittest.TestCase):
    def setUp(self):
        self.mod = load_module()

    def test_builds_deterministic_batch_with_redaction_pricing_and_scores(self):
        batch1 = self.mod.build_langfuse_batch(SAMPLE_RECORD, pricing_rules=PRICING_RULES)
        batch2 = self.mod.build_langfuse_batch(SAMPLE_RECORD, pricing_rules=PRICING_RULES)
        self.assertEqual([e["id"] for e in batch1], [e["id"] for e in batch2])

        traces = [e for e in batch1 if e["type"] == "trace-create"]
        gens = [e for e in batch1 if e["type"] == "generation-create"]
        spans = [e for e in batch1 if e["type"] == "span-create"]
        scores = {e["body"]["name"]: e["body"]["value"] for e in batch1 if e["type"] == "score-create"}

        self.assertEqual(len(traces), 1)
        self.assertEqual(len(gens), 1)
        self.assertEqual(len(spans), 1)

        # Redaction
        self.assertNotIn("sk-lf-1234567890abcdef", gens[0]["body"]["input"])
        self.assertNotIn("sk-proj-abc1234567890xyz", gens[0]["body"]["input"])
        self.assertNotIn("sk-ant-api03-abcdef123456", gens[0]["body"]["input"])
        self.assertNotIn("secret_token_12345678", gens[0]["body"]["input"])
        self.assertIn("[REDACTED]", gens[0]["body"]["input"])

        # Catalog pricing fallback: (1000*2 + 200*10 + 3000*0.1) / 1e6 = 0.0043
        self.assertAlmostEqual(gens[0]["body"]["usage"]["totalCost"], 0.0043)
        self.assertAlmostEqual(traces[0]["body"]["metadata"]["cost_usd"], 0.0043)

        # Scores
        self.assertEqual(scores["workflow_success"], 1.0)
        self.assertEqual(scores["node_success_rate"], 1.0)
        self.assertEqual(scores["verify_passed"], 1.0)
        # cache_read=3000 / (1000+3000+0) = 0.75
        self.assertAlmostEqual(scores["cache_hit_rate"], 0.75)

    def test_dry_run_on_bundle_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = pathlib.Path(tmp)
            (bundle / "record.json").write_text(json.dumps(SAMPLE_RECORD), encoding="utf-8")
            (bundle / "manifest.json").write_text(json.dumps({"label": "demo", "host_label": "mac"}), encoding="utf-8")
            rc = self.mod.main([str(bundle), "--catalog", str(bundle / "missing.json")])
            self.assertEqual(rc, 0)

    def test_resolves_agent_id_from_run_graph_json_and_redacts_generic_secrets(self):
        jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abc123def456ghi789"
        rec = {
            "run": {
                "run_id": "run-graph-1",
                "workflow_name": "demo",
                "status": "completed",
                "graph_json": {"nodes": [{"node_id": "static-analysis", "agent_id": "reviewer"}]},
            },
            "nodes": [
                {
                    "node_id": "static-analysis",
                    "status": "completed",
                    "rendered_prompt": (
                        f"OPENAPI_KEY=my_openapi_secret_123 OPENAI_API_KEY=other_secret_456 "
                        f"DB_PASSWORD=supersecret99 postgres://admin:dbpass123@db.local/app {jwt}"
                    ),
                    "output": {"output": "ok", "usage": {"input_tokens": 10, "output_tokens": 5}},
                }
            ],
        }
        batch = self.mod.build_langfuse_batch(rec)
        gen = [e for e in batch if e["type"] == "generation-create"][0]
        self.assertEqual(gen["body"]["name"], "static-analysis:reviewer")
        self.assertEqual(gen["body"]["metadata"]["agent_id"], "reviewer")
        prompt = gen["body"]["input"]
        for leaked in ("my_openapi_secret_123", "other_secret_456", "supersecret99", "dbpass123", jwt):
            self.assertNotIn(leaked, prompt)

        meta_batch = self.mod.build_langfuse_batch(rec, capture="metadata")
        meta_gen = [e for e in meta_batch if e["type"] == "generation-create"][0]
        self.assertIsNone(meta_gen["body"]["input"])
        self.assertIsNone(meta_gen["body"]["output"])

    def test_cf_access_headers_optional(self):
        h_no_cf = self.mod.build_push_headers("pk-lf-1", "sk-lf-1")
        self.assertNotIn("CF-Access-Client-Id", h_no_cf)
        h_cf = self.mod.build_push_headers("pk-lf-1", "sk-lf-1", "cf-id", "cf-secret")
        self.assertEqual(h_cf["CF-Access-Client-Id"], "cf-id")
        self.assertEqual(h_cf["CF-Access-Client-Secret"], "cf-secret")

    def test_batch_to_otlp_payload_converts_trace_and_nodes(self):
        batch = self.mod.build_langfuse_batch(SAMPLE_RECORD, pricing_rules=PRICING_RULES)
        otlp = self.mod.batch_to_otlp_payload(batch)
        spans = otlp["resourceSpans"][0]["scopeSpans"][0]["spans"]
        # 1 root trace span + 1 generation (plan) + 1 span (verify)
        self.assertEqual(len(spans), 3)
        self.assertEqual(len(spans[0]["traceId"]), 32)
        self.assertEqual(spans[1]["parentSpanId"], spans[0]["spanId"])


class TestDefaultCatalog(unittest.TestCase):
    def _home(self, td, *rels):
        home = pathlib.Path(td)
        for rel in rels:
            p = home / rel / "catalog.json"
            p.parent.mkdir(parents=True)
            p.write_text("{}", encoding="utf-8")
        return home

    def test_prefers_project_checkout(self):
        with tempfile.TemporaryDirectory() as td:
            home = self._home(td, "Project/h2-workflow", ".pi/agent/git/github.com/herocwhsu/h2-workflow")
            self.assertEqual(load_module().default_catalog(home), home / "Project/h2-workflow/catalog.json")

    def test_falls_back_to_pi_installed_clone(self):
        with tempfile.TemporaryDirectory() as td:
            home = self._home(td, ".pi/agent/git/github.com/herocwhsu/h2-workflow")
            self.assertEqual(
                load_module().default_catalog(home),
                home / ".pi/agent/git/github.com/herocwhsu/h2-workflow/catalog.json",
            )

    def test_neither_present_keeps_project_path(self):
        with tempfile.TemporaryDirectory() as td:
            home = pathlib.Path(td)
            self.assertEqual(load_module().default_catalog(home), home / "Project/h2-workflow/catalog.json")


if __name__ == "__main__":
    unittest.main()
