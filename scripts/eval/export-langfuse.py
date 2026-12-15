#!/usr/bin/env python3
"""Export an agent-native workflow record (or eval bundle) to Langfuse.

Uses deterministic uuid5 event IDs (idempotent re-runs), redacts common secret
patterns before export, and falls back to pi-workflow/catalog.json pricing when
a node reports tokens without agent-reported cost_usd.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import pathlib
import re
import sys
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any

NAMESPACE = uuid.UUID("8b2d9a40-6f3e-4c1b-9a2d-5e1f7c8a9b01")
DEFAULT_CATALOG = pathlib.Path.home() / "Project" / "pi-workflow" / "catalog.json"
DEFAULT_LANGFUSE_ENV = pathlib.Path.home() / ".pi" / "agent" / "langfuse.env"
MAX_CHARS = 8000

SECRET_PATTERNS = (
    re.compile(r"\b(?:sk|pk)-lf-[A-Za-z0-9_-]{8,}\b"),
    re.compile(r"\bsk-(?:ant|proj)-[A-Za-z0-9_-]{12,}\b"),
    re.compile(r"\bsk-[A-Za-z0-9]{20,}\b"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\badgp_[A-Za-z0-9_-]{12,}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"),
    re.compile(r"(://[^/\s:@]+:)[^/\s@]+(@)"),
    re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._-]{16,}\b"),
    re.compile(
        r"(?i)\b([A-Z0-9_]*(?:KEY|SECRET|TOKEN|PASSWORD|PASSWD)\s*[=:]\s*[\"']?)[^\s\"'\n,;]{6,}"
    ),
)


def det_uuid(key: str) -> str:
    return str(uuid.uuid5(NAMESPACE, key))


def redact_text(text: str | None, *, truncate: bool = True) -> str | None:
    if text is None:
        return None
    out = str(text)
    for pat in SECRET_PATTERNS:
        if pat.groups == 2:
            out = pat.sub(r"\1[REDACTED]\2", out)
        elif pat.groups == 1:
            out = pat.sub(r"\1[REDACTED]", out)
        else:
            out = pat.sub("[REDACTED]", out)
    if truncate and len(out) > MAX_CHARS:
        out = out[:MAX_CHARS] + "...[truncated]"
    return out


def format_payload(text: str | None, capture: str) -> str | None:
    if capture == "metadata" or text is None:
        return None
    return redact_text(text, truncate=(capture != "full"))


def _strip_model_base(model: str) -> str:
    m = model.strip().lower()
    if "/" in m:
        m = m.rsplit("/", 1)[-1]
    m = re.sub(r"-(?:low|medium|high|xhigh|max|l|m|h)$", "", m)
    return m


def load_pricing_rules(catalog_path: pathlib.Path | None) -> list[dict[str, Any]]:
    if not catalog_path or not catalog_path.is_file():
        return []
    try:
        data = json.loads(catalog_path.read_text(encoding="utf-8"))
        rules = data.get("pricing")
        return rules if isinstance(rules, list) else []
    except (OSError, ValueError):
        return []


def estimate_cost_usd(
    model: str,
    inp: int,
    out: int,
    cache_read: int,
    cache_write: int,
    rules: list[dict[str, Any]],
) -> float:
    if not model or (inp + out + cache_read + cache_write) <= 0:
        return 0.0
    low = model.strip().lower()
    base = _strip_model_base(model)
    for rule in rules:
        if not isinstance(rule, dict):
            continue
        match = str(rule.get("match") or "")
        mtype = str(rule.get("matchType") or "substring")
        if not match:
            continue
        matched = False
        try:
            if mtype == "baseRegex":
                matched = bool(re.search(match, base))
            else:
                matched = any(tok and tok in low for tok in match.lower().split("|"))
        except re.error:
            continue
        if matched:
            try:
                cost = (
                    (inp * float(rule.get("input", 0.0)))
                    + (out * float(rule.get("output", 0.0)))
                    + (cache_read * float(rule.get("cacheRead", 0.0)))
                    + (cache_write * float(rule.get("cacheWrite", 0.0)))
                ) / 1_000_000.0
                return round(max(0.0, cost), 8)
            except (TypeError, ValueError):
                return 0.0
    return 0.0


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_langfuse_batch(
    record: dict[str, Any],
    *,
    manifest: dict[str, Any] | None = None,
    pricing_rules: list[dict[str, Any]] | None = None,
    capture: str = "sanitized",
) -> list[dict[str, Any]]:
    rules = pricing_rules or []
    run = record.get("run") or {}
    nodes = record.get("nodes") or []
    run_id = str(run.get("run_id") or run.get("id") or det_uuid(json.dumps(record, sort_keys=True)))
    workflow_name = str(run.get("workflow_name") or run.get("name") or (manifest or {}).get("label") or "workflow")
    run_status = str(run.get("status") or "unknown")
    trace_id = det_uuid(f"agent-native:trace:{run_id}")

    start_ts = run.get("started_at") or run.get("created_at") or _iso_now()
    end_ts = run.get("finished_at") or run.get("updated_at") or start_ts

    total_in = 0
    total_out = 0
    total_cr = 0
    total_cw = 0
    total_cost = 0.0
    nodes_ok = 0
    verify_status: str | None = None
    obs_events: list[dict[str, Any]] = []

    graph_obj = run.get("graph_json") or record.get("graph") or run.get("graph") or {}
    if isinstance(graph_obj, str):
        try:
            graph_obj = json.loads(graph_obj)
        except ValueError:
            graph_obj = {}
    graph_nodes = graph_obj.get("nodes") if isinstance(graph_obj, dict) else []
    agent_by_node: dict[str, str] = {}
    if isinstance(graph_nodes, list):
        for gn in graph_nodes:
            if isinstance(gn, dict) and gn.get("node_id") and gn.get("agent_id"):
                agent_by_node[str(gn["node_id"])] = str(gn["agent_id"])

    for node in nodes:
        nid = str(node.get("node_id") or "node")
        agent_id = str(node.get("agent_id") or agent_by_node.get(nid) or nid)
        status = str(node.get("status") or "unknown")
        if status == "completed":
            nodes_ok += 1
        if nid == "verify":
            verify_status = status

        n_start = node.get("started_at") or start_ts
        n_end = node.get("finished_at") or n_start
        output_obj = node.get("output") or {}
        meta = output_obj.get("metadata") or {}
        usage = output_obj.get("usage") or {}

        inp = int(usage.get("input_tokens") or 0)
        out = int(usage.get("output_tokens") or 0)
        cr = int(meta.get("cache_read_input_tokens") or 0)
        cw = int(meta.get("cache_creation_input_tokens") or 0)
        model = str(meta.get("model") or output_obj.get("model") or "")

        reported_cost = meta.get("cost_usd")
        if isinstance(reported_cost, (int, float)) and reported_cost > 0:
            cost = round(float(reported_cost), 8)
            cost_source = str(meta.get("usage_source") or "agent_reported")
        else:
            cost = estimate_cost_usd(model, inp, out, cr, cw, rules)
            cost_source = "catalog_estimated" if cost > 0 else "none"

        total_in += inp
        total_out += out
        total_cr += cr
        total_cw += cw
        total_cost += cost

        level = "ERROR" if status not in ("completed", "skipped") or node.get("error") else "DEFAULT"
        prompt_text = format_payload(node.get("rendered_prompt"), capture)
        out_text = format_payload(output_obj.get("output"), capture)

        has_llm_usage = bool(model or inp or out or cr or cw or cost > 0)
        if has_llm_usage:
            usage_body: dict[str, Any] = {
                "input": inp,
                "output": out,
                "total": inp + out,
                "unit": "TOKENS",
            }
            if cost > 0:
                usage_body["totalCost"] = cost
            obs_events.append({
                "id": det_uuid(f"ev:agent-native:gen:{run_id}:{nid}"),
                "type": "generation-create",
                "timestamp": n_end,
                "body": {
                    "id": det_uuid(f"agent-native:gen:{run_id}:{nid}"),
                    "traceId": trace_id,
                    "name": f"{nid}:{agent_id}",
                    "model": model or f"agent-native/{agent_id}",
                    "startTime": n_start,
                    "endTime": n_end,
                    "level": level,
                    "input": prompt_text,
                    "output": out_text,
                    "usage": usage_body,
                    "usageDetails": {
                        "input": inp,
                        "output": out,
                        "cache_read_input_tokens": cr,
                        "cache_creation_input_tokens": cw,
                    },
                    "metadata": {
                        "node_id": nid,
                        "agent_id": agent_id,
                        "status": status,
                        "attempt": node.get("attempt"),
                        "cost_source": cost_source,
                        **({"error": redact_text(node.get("error"))} if node.get("error") else {}),
                    },
                },
            })
        else:
            obs_events.append({
                "id": det_uuid(f"ev:agent-native:span:{run_id}:{nid}"),
                "type": "span-create",
                "timestamp": n_end,
                "body": {
                    "id": det_uuid(f"agent-native:span:{run_id}:{nid}"),
                    "traceId": trace_id,
                    "name": f"{nid}:{agent_id}",
                    "startTime": n_start,
                    "endTime": n_end,
                    "level": level,
                    "input": prompt_text,
                    "output": out_text,
                    "metadata": {
                        "node_id": nid,
                        "agent_id": agent_id,
                        "status": status,
                        "attempt": node.get("attempt"),
                        **({"error": redact_text(node.get("error"))} if node.get("error") else {}),
                    },
                },
            })

    tags = ["agent-native", f"status:{run_status}"]
    if manifest and manifest.get("host_label"):
        tags.append(f"host:{manifest['host_label']}")

    events: list[dict[str, Any]] = [
        {
            "id": det_uuid(f"ev:agent-native:trace:{run_id}"),
            "type": "trace-create",
            "timestamp": start_ts,
            "body": {
                "id": trace_id,
                "timestamp": start_ts,
                "name": f"agent-native:{workflow_name}",
                "sessionId": run_id,
                "tags": tags,
                "metadata": {
                    "source": "agent-native",
                    "run_id": run_id,
                    "workflow_name": workflow_name,
                    "status": run_status,
                    "nodes_total": len(nodes),
                    "nodes_completed": nodes_ok,
                    "input_tokens": total_in,
                    "output_tokens": total_out,
                    "cache_read": total_cr,
                    "cache_creation": total_cw,
                    "cost_usd": round(total_cost, 8),
                },
            },
        }
    ]
    events.extend(obs_events)

    # Deterministic scores
    events.append({
        "id": det_uuid(f"ev:agent-native:score:workflow_success:{run_id}"),
        "type": "score-create",
        "timestamp": end_ts,
        "body": {
            "id": det_uuid(f"agent-native:score:workflow_success:{run_id}"),
            "traceId": trace_id,
            "name": "workflow_success",
            "value": 1.0 if run_status == "completed" else 0.0,
            "comment": f"status={run_status}",
        },
    })
    if nodes:
        events.append({
            "id": det_uuid(f"ev:agent-native:score:node_success_rate:{run_id}"),
            "type": "score-create",
            "timestamp": end_ts,
            "body": {
                "id": det_uuid(f"agent-native:score:node_success_rate:{run_id}"),
                "traceId": trace_id,
                "name": "node_success_rate",
                "value": round(nodes_ok / len(nodes), 4),
                "comment": f"{nodes_ok}/{len(nodes)} nodes completed",
            },
        })
    if verify_status is not None:
        events.append({
            "id": det_uuid(f"ev:agent-native:score:verify_passed:{run_id}"),
            "type": "score-create",
            "timestamp": end_ts,
            "body": {
                "id": det_uuid(f"agent-native:score:verify_passed:{run_id}"),
                "traceId": trace_id,
                "name": "verify_passed",
                "value": 1.0 if verify_status == "completed" else 0.0,
                "comment": f"verify={verify_status}",
            },
        })
    prompt_tokens = total_in + total_cr + total_cw
    if prompt_tokens > 0:
        events.append({
            "id": det_uuid(f"ev:agent-native:score:cache_hit_rate:{run_id}"),
            "type": "score-create",
            "timestamp": end_ts,
            "body": {
                "id": det_uuid(f"agent-native:score:cache_hit_rate:{run_id}"),
                "traceId": trace_id,
                "name": "cache_hit_rate",
                "value": round(min(1.0, max(0.0, total_cr / prompt_tokens)), 4),
                "comment": f"{total_cr}/{prompt_tokens} prompt tokens cached",
            },
        })

    return events


def load_langfuse_creds(env_file: pathlib.Path) -> tuple[str, str, str, str, str]:
    vals: dict[str, str] = {}
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            vals[k.strip()] = v.strip().strip('"').strip("'")
    host = (os.environ.get("LANGFUSE_HOST") or os.environ.get("LANGFUSE_BASE_URL") or vals.get("LANGFUSE_HOST") or vals.get("LANGFUSE_BASE_URL") or "").strip().rstrip("/")
    pk = (os.environ.get("LANGFUSE_PUBLIC_KEY") or vals.get("LANGFUSE_PUBLIC_KEY") or "").strip()
    sk = (os.environ.get("LANGFUSE_SECRET_KEY") or vals.get("LANGFUSE_SECRET_KEY") or "").strip()
    cf_id = (os.environ.get("CF_ACCESS_CLIENT_ID") or vals.get("CF_ACCESS_CLIENT_ID") or "").strip()
    cf_secret = (os.environ.get("CF_ACCESS_CLIENT_SECRET") or vals.get("CF_ACCESS_CLIENT_SECRET") or "").strip()
    return host, pk, sk, cf_id, cf_secret


def build_push_headers(pk: str, sk: str, cf_id: str = "", cf_secret: str = "") -> dict[str, str]:
    auth = base64.b64encode(f"{pk}:{sk}".encode("utf-8")).decode("ascii")
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Basic {auth}",
        "User-Agent": "agent-native/1.0",
    }
    if cf_id and cf_secret:
        headers["CF-Access-Client-Id"] = cf_id
        headers["CF-Access-Client-Secret"] = cf_secret
    return headers


def push_batch(
    host: str,
    pk: str,
    sk: str,
    batch: list[dict[str, Any]],
    *,
    cf_id: str = "",
    cf_secret: str = "",
    timeout: float = 10.0,
) -> int:
    payload = json.dumps({"batch": batch}).encode("utf-8")
    req = urllib.request.Request(
        f"{host}/api/public/ingestion",
        data=payload,
        headers=build_push_headers(pk, sk, cf_id, cf_secret),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return int(resp.status)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export an agent-native workflow record to Langfuse")
    parser.add_argument("target", type=pathlib.Path, help="Path to record.json or a record-run.sh bundle directory")
    parser.add_argument(
        "--catalog",
        type=pathlib.Path,
        default=pathlib.Path(os.environ.get("PI_WORKFLOW_CATALOG", str(DEFAULT_CATALOG))),
    )
    parser.add_argument(
        "--langfuse-env",
        type=pathlib.Path,
        default=pathlib.Path(os.environ.get("LANGFUSE_ENV_FILE", str(DEFAULT_LANGFUSE_ENV))),
    )
    parser.add_argument(
        "--capture",
        choices=("metadata", "sanitized", "full"),
        default="sanitized",
        help="Payload capture mode (default: sanitized)",
    )
    parser.add_argument("--push", action="store_true", help="Send batch to Langfuse (default is dry-run)")
    args = parser.parse_args(argv)

    target = args.target
    manifest: dict[str, Any] | None = None
    if target.is_dir():
        rec_path = target / "record.json"
        man_path = target / "manifest.json"
        if man_path.is_file():
            manifest = json.loads(man_path.read_text(encoding="utf-8"))
    else:
        rec_path = target

    record = json.loads(rec_path.read_text(encoding="utf-8"))
    rules = load_pricing_rules(args.catalog)
    batch = build_langfuse_batch(record, manifest=manifest, pricing_rules=rules, capture=args.capture)

    if not args.push:
        summary = {
            "dry_run": True,
            "events": len(batch),
            "trace_name": batch[0]["body"]["name"],
            "cost_usd": batch[0]["body"]["metadata"]["cost_usd"],
            "scores": {e["body"]["name"]: e["body"]["value"] for e in batch if e["type"] == "score-create"},
        }
        print(json.dumps(summary, indent=2))
        return 0

    host, pk, sk, cf_id, cf_secret = load_langfuse_creds(args.langfuse_env)
    if not host or not pk.startswith("pk-lf-") or not sk.startswith("sk-lf-"):
        print("error: Langfuse credentials not configured", file=sys.stderr)
        return 2
    status = push_batch(host, pk, sk, batch, cf_id=cf_id, cf_secret=cf_secret)
    print(f"pushed {len(batch)} events to {host} (HTTP {status})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
