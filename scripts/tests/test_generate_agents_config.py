#!/usr/bin/env python3
"""Unit tests for scripts/generate-agents-config.py."""

import importlib.util
import json
import pathlib
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent.parent / "generate-agents-config.py"


def load_module():
    spec = importlib.util.spec_from_file_location("generate_agents_config", SCRIPT_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


SAMPLE_CATALOG = {
    "schemaVersion": 1,
    "outsideAgents": {
        "kiro-gw:claude": {"better": "cat-claude-better", "normal": "cat-claude-normal"},
        "kiro-gw:gpt": {"better": "cat-gpt-better", "normal": "cat-gpt-normal"},
        "direct:claude": {"better": "cat-direct-claude-better", "normal": "cat-direct-claude-normal"},
        "direct:gpt": {"better": "cat-direct-gpt-better", "normal": "cat-direct-gpt-normal"},
        "agy:gemini": {"better": "cat-agy-better", "normal": "cat-agy-normal"},
    },
}


class TestGenerateAgentsConfig(unittest.TestCase):
    def setUp(self):
        self.mod = load_module()

    def test_kiro_backend_uses_catalog_models_and_allowed_schema_keys(self):
        cfg = self.mod.build_agents_config(SAMPLE_CATALOG, backend="kiro")
        by_id = {a["agent_id"]: a for a in cfg["agents"]}
        self.assertEqual(set(by_id.keys()), {"planner", "coder", "reviewer", "tester"})
        self.assertEqual(by_id["planner"]["env"]["MODEL"], "cat-claude-better")
        self.assertEqual(by_id["planner"]["output_format"], "claude_stream_json")
        self.assertTrue(by_id["planner"]["fail_on_permission_denial"])
        self.assertEqual(by_id["coder"]["env"]["MODEL"], "cat-claude-normal")
        self.assertEqual(by_id["reviewer"]["env"]["MODEL"], "cat-gpt-better")
        for agent in cfg["agents"]:
            self.assertTrue(set(agent.keys()).issubset(self.mod.ALLOWED_KEYS))

    def test_agy_and_direct_backends_and_cli_atomic_write(self):
        agy_cfg = self.mod.build_agents_config(SAMPLE_CATALOG, backend="agy")
        by_id = {a["agent_id"]: a for a in agy_cfg["agents"]}
        self.assertEqual(by_id["planner"]["output_format"], "agy_json")
        self.assertEqual(by_id["coder"]["env"]["MODEL"], "cat-agy-normal")

        with tempfile.TemporaryDirectory() as tmp:
            cat_path = pathlib.Path(tmp) / "catalog.json"
            out_path = pathlib.Path(tmp) / "agents.json"
            cat_path.write_text(json.dumps(SAMPLE_CATALOG), encoding="utf-8")
            rc = self.mod.main(["--catalog", str(cat_path), "--backend", "direct", "--out", str(out_path)])
            self.assertEqual(rc, 0)
            written = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(len(written["agents"]), 4)
            self.assertEqual(written["agents"][0]["env"]["MODEL"], "cat-direct-claude-better")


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
