import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime

PROBE = r'''
import sys, json
sys.dont_write_bytecode = True
sys.path.insert(0, ".")
res = {}
def check(name, fn):
    try:
        res[name] = bool(fn())
    except Exception as e:
        res[name] = False
def ident(t):
    if isinstance(t, int): return t
    if isinstance(t, dict): return t.get("id")
    return getattr(t, "id", None)
def title(t):
    if isinstance(t, dict): return t.get("title")
    return getattr(t, "title", None)
def done(t):
    if isinstance(t, dict): return t.get("done")
    return getattr(t, "done", None)
try:
    import todo_store
    S = todo_store.TodoStore
except Exception:
    print(json.dumps({"import": False})); sys.exit(0)
res["import"] = True
def create_get():
    s = S(); t = s.create("a"); return title(s.get(ident(t))) == "a"
def listing():
    s = S(); s.create("a"); s.create("b"); return len(s.list()) == 2
def update_ok():
    s = S(); i = ident(s.create("a")); s.update(i, title="z", done=True); t = s.get(i); return title(t) == "z" and done(t) is True
def update_partial():
    s = S(); i = ident(s.create("a")); s.update(i, done=True); return title(s.get(i)) == "a"
def delete_ok():
    s = S(); i = ident(s.create("a")); s.delete(i); return len(s.list()) == 0
def raises(exc, fn):
    try: fn()
    except exc: return True
    except Exception: return False
    return False
check("create_get", create_get)
check("list", listing)
check("update", update_ok)
check("update_partial", update_partial)
check("delete", delete_ok)
check("blank_create_valueerror", lambda: raises(ValueError, lambda: S().create("   ")) and raises(ValueError, lambda: S().create("")))
check("blank_update_valueerror", lambda: (lambda s: (lambda i: raises(ValueError, lambda: s.update(i, title=" ")))(ident(s.create("a"))))(S()))
check("missing_get_keyerror", lambda: raises(KeyError, lambda: S().get(999)))
check("missing_update_keyerror", lambda: raises(KeyError, lambda: S().update(999, title="x")))
check("missing_delete_keyerror", lambda: raises(KeyError, lambda: S().delete(999)))
print(json.dumps(res))
'''


def ts(v):
    return datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None


def run(cmd, cwd, timeout=120):
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout,
                           env={"PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", "/"), "PYTHONDONTWRITEBYTECODE": "1"})
        return p.returncode, p.stdout + p.stderr
    except Exception as e:
        return 99, str(e)


def rebuild(bundle):
    d = tempfile.mkdtemp(prefix="score-")
    open(os.path.join(d, "README.md"), "w").write("# todo target\n")
    diff = os.path.join(bundle, "repo_after.diff")
    if os.path.getsize(diff):
        run(["git", "apply", "-p2", "--allow-empty", diff], d)
    return d


def score(bundle):
    man = json.load(open(os.path.join(bundle, "manifest.json")))
    rec = json.load(open(os.path.join(bundle, "record.json")))
    ctx = json.load(open(os.path.join(bundle, "context.json")))
    nodes = {n["node_id"]: n for n in rec["nodes"]}
    out = {"label": man["label"], "run": rec["run"]["status"]}

    # 1 task success: deterministic, independent of agent claims
    d = rebuild(bundle)
    files = sorted(os.path.relpath(os.path.join(r, f), d) for r, _, fs in os.walk(d) for f in fs
                   if "__pycache__" not in r and ".git" not in r.split(os.sep))
    rc, probe_out = run([sys.executable, "-I", "-B", "-c", PROBE], d)
    try:
        probes = json.loads(probe_out.strip().splitlines()[-1])
    except Exception:
        probes = {"import": False}
    ut_rc, ut_out = run([sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests"], d)
    ran = re.search(r"Ran (\d+) test", ut_out)
    ut_ran = int(ran.group(1)) if ran else 0
    pt_rc, pt_out = run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider"], d)
    pt_n = re.search(r"(\d+) passed", pt_out)
    probe_pass = sum(1 for k, v in probes.items() if k != "import" and v)
    out["t1"] = {
        "files": files,
        "probes": f"{probe_pass}/10",
        "verify_cmd_compatible": ut_rc == 0 and ut_ran > 0, "unittest_ran": ut_ran, "unittest_ok": ut_rc == 0 and ut_ran > 0,
        "pytest_passed": int(pt_n.group(1)) if pt_n else 0, "pytest_ok": pt_rc == 0,
        "success": bool(probes.get("import")) and probe_pass == 10 and ((ut_rc == 0 and ut_ran > 0) or (pt_rc == 0 and bool(pt_n))),
        "verify_node": nodes.get("verify", {}).get("status"),
        "verify_agrees": (nodes.get("verify", {}).get("status") == "completed") == (ut_rc == 0 and ut_ran > 0),
        "test_files": [f for f in files if "test" in os.path.basename(f)],
    }

    # 2 plan quality
    plan = (nodes["plan"].get("output") or {}).get("output", "")
    code_files = [f for f in files if f.endswith(".py")]
    named = [f for f in code_files if os.path.basename(f) in plan or f in plan]
    plan_fw = "unittest" if "unittest" in plan.lower() else ("pytest" if "pytest" in plan.lower() else "none")
    test_src = "".join(open(os.path.join(d, f)).read() for f in code_files if os.path.basename(f).startswith("test"))
    built_fw = "unittest" if re.search(r"^\s*(import unittest|from unittest)", test_src, re.M) else ("pytest" if "pytest" in test_src else "plain")
    out["t2"] = {"plan_len": len(plan), "files_built": code_files, "built_files_named_in_plan": f"{len(named)}/{len(code_files)}",
                 "plan_framework": plan_fw, "built_test_framework": built_fw,
                 "framework_consistent": plan_fw == built_fw}

    # 3 handoff fidelity
    def contains(node, upstream_text):
        p = nodes[node].get("rendered_prompt") or ""
        t = upstream_text.strip()
        return bool(t) and t[:400] in p
    impl_out = (nodes["implement"].get("output") or {}).get("output", "")
    out["t3"] = {
        "plan->implement": contains("implement", plan),
        "implement->review": contains("review", impl_out),
        "implement->verify": contains("verify", impl_out),
        "dod_in_implement": ctx["dod"][:80] in (nodes["implement"].get("rendered_prompt") or ""),
        "prompt_truncated": any("…[truncated" in (n.get("rendered_prompt") or "") for n in nodes.values()),
    }

    # 4 cost/tokens
    t4 = {}
    for nid, n in nodes.items():
        o = n.get("output") or {}
        m = o.get("metadata") or {}
        u = o.get("usage") or {}
        t4[nid] = {"in": u.get("input_tokens"), "out": u.get("output_tokens"), "cost": m.get("cost_usd"),
                   "cache_read": m.get("cache_read_input_tokens"), "cache_create": m.get("cache_creation_input_tokens"),
                   "turns": m.get("num_turns"), "tools": len(o.get("tool_calls") or []), "source": m.get("usage_source")}
    out["t4"] = {"nodes": t4, "total_cost": round(sum((v["cost"] or 0) for v in t4.values()), 4),
                 "total_out_tokens": sum((v["out"] or 0) for v in t4.values())}

    # 5 latency
    t5 = {}
    for nid, n in nodes.items():
        a, b = ts(n.get("started_at")), ts(n.get("finished_at"))
        plat = (b - a).total_seconds() if a and b else None
        agent = ((n.get("output") or {}).get("metadata") or {}).get("duration_ms")
        t5[nid] = {"platform_s": None if plat is None else round(plat, 2), "agent_reported_s": None if agent is None else round(agent / 1000, 2)}
    valid = all(((v["platform_s"] or 0) > 0.01 or nid == "verify") for nid, v in t5.items() if ((nodes[nid].get("output") or {}).get("metadata") or {}).get("duration_ms"))
    path = None
    if valid:
        path = round((t5["plan"]["platform_s"] or 0) + (t5["implement"]["platform_s"] or 0) + max(t5["verify"]["platform_s"] or 0, t5["review"]["platform_s"] or 0), 2)
    out["t5"] = {"nodes": t5, "platform_latency_valid": valid, "critical_path_s": path,
                 "wall_s": man["finished_at_epoch"] - man["started_at_epoch"]}

    # 6 reliability
    out["t6"] = {"node_status": {k: v["status"] for k, v in nodes.items()},
                 "max_attempt": max(n["attempt"] for n in nodes.values()),
                 "history_entries": sum(len(n.get("attempt_history") or []) for n in nodes.values()),
                 "errors": [k for k, v in nodes.items() if v.get("error")],
                 "parse_errors": [k for k, v in nodes.items() if ((v.get("output") or {}).get("metadata") or {}).get("parse_error")],
                 "skipped_lines": sum(((v.get("output") or {}).get("metadata") or {}).get("skipped_lines", 0) for v in nodes.values()),
                 "cli_exit": man["cli_exit_code"], "record_error": man["record_error"]}

    # 7 review effectiveness (proxy: no planted-defect set yet)
    rv = (nodes["review"].get("output") or {}).get("output", "")
    approved = "approved" in rv.lower()[:300]
    claims = len(re.findall(r"\b[\w./-]+\.py:\d+", rv))
    out["t7"] = {"verdict": "approved" if approved else "defects", "defect_claims_with_file_line": claims,
                 "deterministic_success": out["t1"]["success"],
                 "agreement": "consistent" if (approved == out["t1"]["success"] or (not approved and out["t1"]["success"] and claims >= 0)) else "false_approve",
                 "note": "no planted-defect set: precision/recall not computable"}
    return out


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: score_repo_crud.py <bundles-dir> <out.json>")
    root = sys.argv[1]
    results = [score(os.path.join(root, d)) for d in sorted(os.listdir(root))]
    json.dump(results, open(sys.argv[2], "w"), indent=1)
    print("saved", len(results))
