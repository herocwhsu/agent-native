#!/usr/bin/env python3
"""Generate an agent-native agents.json roster from h2-workflow/catalog.json.

Single source of truth: reads model names from h2-workflow's catalog.json
(`outsideAgents`) and emits a SubprocessAgentDefinition-compatible agents.json
matching apps/worker/src/lib.rs (#[serde(deny_unknown_fields)]).
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
from typing import Any

CATALOG_CANDIDATES = (
    pathlib.Path("Project") / "h2-workflow" / "catalog.json",
    pathlib.Path(".pi") / "agent" / "git" / "github.com" / "herocwhsu" / "h2-workflow" / "catalog.json",
)


def default_catalog(home: pathlib.Path) -> pathlib.Path:
    # Hosts differ: a ~/Project checkout, or only the clone `pi install git:...` made.
    for rel in CATALOG_CANDIDATES:
        if os.path.isfile(home / rel):
            return home / rel
    return home / CATALOG_CANDIDATES[0]


DEFAULT_CATALOG = default_catalog(pathlib.Path.home())

ALLOWED_KEYS = frozenset({
    "kind",
    "agent_id",
    "name",
    "program",
    "args",
    "env",
    "pass_prompt_via_stdin",
    "output_format",
    "fail_on_permission_denial",
    "tags",
})


def load_catalog(path: pathlib.Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("outsideAgents"), dict):
        raise ValueError(f"Invalid catalog.json (missing outsideAgents object): {path}")
    return data


def _model(outside: dict[str, Any], key: str, tier: str, fallback: str) -> str:
    entry = outside.get(key)
    if isinstance(entry, dict) and isinstance(entry.get(tier), str) and entry[tier].strip():
        return entry[tier].strip()
    return fallback


def build_agents_config(
    catalog: dict[str, Any],
    *,
    backend: str = "kiro",
    scripts_dir: str = "./examples/repo-crud/scripts",
) -> dict[str, Any]:
    outside = catalog.get("outsideAgents") or {}
    sd = scripts_dir.rstrip("/")

    if backend == "kiro":
        planner_model = _model(outside, "kiro-gw:claude", "better", "claude-opus-5.5")
        coder_model = _model(outside, "kiro-gw:claude", "normal", "claude-sonnet-5.5")
        reviewer_model = _model(outside, "kiro-gw:gpt", "better", "gpt-5.6-terra")
        agents = [
            {
                "kind": "subprocess",
                "agent_id": "planner",
                "name": f"Claude-Kiro Planner ({planner_model})",
                "program": f"{sd}/claude-kiro-plan.sh",
                "env": {"MODEL": planner_model},
                "pass_prompt_via_stdin": True,
                "output_format": "claude_stream_json",
                "fail_on_permission_denial": True,
                "tags": ["plan", "architecture"],
            },
            {
                "kind": "subprocess",
                "agent_id": "coder",
                "name": f"Claude-Kiro Coder ({coder_model})",
                "program": f"{sd}/claude-kiro-code.sh",
                "env": {"MODEL": coder_model},
                "pass_prompt_via_stdin": True,
                "output_format": "claude_stream_json",
                "fail_on_permission_denial": True,
                "tags": ["code", "crud"],
            },
            {
                "kind": "subprocess",
                "agent_id": "reviewer",
                "name": f"Codex-Kiro Reviewer ({reviewer_model})",
                "program": f"{sd}/codex-kiro-review.sh",
                "env": {"MODEL": reviewer_model},
                "pass_prompt_via_stdin": True,
                "tags": ["review", "security", "correctness"],
            },
        ]
    elif backend == "agy":
        planner_model = _model(outside, "agy:gemini", "better", "gemini-4-neon-medium")
        coder_model = _model(outside, "agy:gemini", "normal", "gemini-4-hydrogen-medium")
        reviewer_model = _model(outside, "agy:gemini", "better", "gemini-4-neon-medium")
        agents = [
            {
                "kind": "subprocess",
                "agent_id": "planner",
                "name": f"Agy Planner ({planner_model})",
                "program": f"{sd}/agy-plan.sh",
                "env": {"MODEL": planner_model},
                "pass_prompt_via_stdin": True,
                "output_format": "agy_json",
                "fail_on_permission_denial": True,
                "tags": ["plan", "architecture"],
            },
            {
                "kind": "subprocess",
                "agent_id": "coder",
                "name": f"Agy Coder ({coder_model})",
                "program": f"{sd}/agy-code.sh",
                "env": {"MODEL": coder_model},
                "pass_prompt_via_stdin": True,
                "output_format": "agy_json",
                "fail_on_permission_denial": True,
                "tags": ["code", "crud"],
            },
            {
                "kind": "subprocess",
                "agent_id": "reviewer",
                "name": f"Agy Reviewer ({reviewer_model})",
                "program": f"{sd}/agy-review.sh",
                "env": {"MODEL": reviewer_model},
                "pass_prompt_via_stdin": True,
                "output_format": "agy_json",
                "fail_on_permission_denial": True,
                "tags": ["review", "security", "correctness"],
            },
        ]
    elif backend == "direct":
        planner_model = _model(outside, "direct:claude", "better", "opus")
        coder_model = _model(outside, "direct:claude", "normal", "sonnet")
        reviewer_model = _model(outside, "direct:gpt", "better", "gpt-5.6-terra")
        agents = [
            {
                "kind": "subprocess",
                "agent_id": "planner",
                "name": f"Claude Planner ({planner_model})",
                "program": f"{sd}/plan.sh",
                "env": {"MODEL": planner_model},
                "pass_prompt_via_stdin": True,
                "output_format": "claude_stream_json",
                "fail_on_permission_denial": True,
                "tags": ["plan", "architecture"],
            },
            {
                "kind": "subprocess",
                "agent_id": "coder",
                "name": f"Claude Coder ({coder_model})",
                "program": f"{sd}/code.sh",
                "env": {"MODEL": coder_model},
                "pass_prompt_via_stdin": True,
                "output_format": "claude_stream_json",
                "fail_on_permission_denial": True,
                "tags": ["code", "crud"],
            },
            {
                "kind": "subprocess",
                "agent_id": "reviewer",
                "name": f"Codex Reviewer ({reviewer_model})",
                "program": f"{sd}/review.sh",
                "env": {"MODEL": reviewer_model},
                "pass_prompt_via_stdin": True,
                "tags": ["review", "security", "correctness"],
            },
        ]
    else:
        raise ValueError(f"Unsupported backend: {backend!r}")

    agents.append({
        "kind": "subprocess",
        "agent_id": "tester",
        "name": "Deterministic Test Runner",
        "program": f"{sd}/test.sh",
        "pass_prompt_via_stdin": True,
        "tags": ["test", "deterministic"],
    })

    for agent in agents:
        extra = set(agent.keys()) - ALLOWED_KEYS
        if extra:
            raise ValueError(f"Unknown SubprocessAgentDefinition keys: {sorted(extra)}")

    return {"agents": agents}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate agent-native agents.json from h2-workflow/catalog.json")
    parser.add_argument(
        "--catalog",
        type=pathlib.Path,
        default=pathlib.Path(os.environ.get("H2_WORKFLOW_CATALOG", os.environ.get("PI_WORKFLOW_CATALOG", str(DEFAULT_CATALOG)))),
        help="Path to h2-workflow/catalog.json",
    )
    parser.add_argument("--backend", choices=("kiro", "agy", "direct"), default="kiro")
    parser.add_argument("--scripts-dir", default="./examples/repo-crud/scripts")
    parser.add_argument("--out", default="-", help="Output path or '-' for stdout")
    args = parser.parse_args(argv)

    catalog = load_catalog(args.catalog)
    rendered = json.dumps(build_agents_config(catalog, backend=args.backend, scripts_dir=args.scripts_dir), indent=2) + "\n"

    if args.out == "-":
        sys.stdout.write(rendered)
    else:
        out_path = pathlib.Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = out_path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(rendered, encoding="utf-8")
        os.replace(tmp, out_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
