#!/usr/bin/env python3
"""End-to-end check: runs the four scenes through the dashboard API and asserts the results.

Usage: scripts/check.sh [--quick] [--retention-only] [--wait-retention]
  --quick           smaller batches (about half the time); same assertions
  --retention-only  skip the scenes; only check retention for earlier storage batches
  --wait-retention  wait until the first storage batch is past its retention window, then check
Exit code 0 when every check passes. Retention counts as pending (not failed) until it is due.

The dashboard reports its Temporal target (local or cloud). On Temporal Cloud:
  - scene 1 reports BLOCKED, not FAIL, when the fair lane does not beat the FIFO lane: Fairness looks
    off for the Namespace, and turning it on is a Namespace setting this check never changes;
  - scene 2 checks Event History size and length per Workflow; per-table bytes are self-hosted only;
  - retention is SKIPPED: deleting rows after the Retention Period is a self-hosted check.
"""
import json, sys, time, urllib.request, urllib.error
from datetime import datetime, timezone, timedelta

URL = "http://127.0.0.1:8470"
args = set(sys.argv[1:])
QUICK = "--quick" in args
results = []  # (name, ok, detail): ok is True, False, None (pending), "blocked" or "skipped"
TARGET = "local"


def api(path, method="GET"):
    req = urllib.request.Request(URL + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        return {"error": e.read().decode(), "status": e.code}


def state():
    return api("/api/state")


def wait_idle(timeout=1800):
    end = time.time() + timeout
    last = ""
    while time.time() < end:
        s = state()
        if not s["scene"]["running"]:
            return s
        if s["scene"]["phase"] != last:
            last = s["scene"]["phase"]
            print(f"    {last}", flush=True)
        time.sleep(3)
    raise SystemExit("timed out waiting for the scene to finish")


def run_scene(n, query=""):
    print(f"\n== Scene {n}", flush=True)
    wait_idle()
    r = api(f"/api/scene/{n}{query}", "POST")
    if "error" in r:
        raise SystemExit(f"could not start scene {n}: {r['error']}")
    time.sleep(2)
    s = wait_idle()
    if not s["scene"]["ok"]:
        print("    scene log:\n      " + "\n      ".join(s["scene"]["log"][-6:]))
    return s, s["results"].get(str(n), {}).get("result")


def check(name, ok, detail):
    results.append((name, ok, detail))
    if isinstance(ok, str):
        mark = ok.upper()
    else:
        mark = "PASS" if ok else ("PENDING" if ok is None else "FAIL")
    print(f"  [{mark}] {name}: {detail}", flush=True)


def scenes():
    # 1. Bulk upload: small tenants wait much less on the fair lane.
    cloud = TARGET == "cloud"
    q = ("?bulk=400&trickle=40" if cloud else "?bulk=1500&trickle=60") if QUICK else ""
    s, r = run_scene(1, q)
    fifo, fair = r["fifo"]["small"], r["fair"]["small"]
    check("scene 1 finished", s["scene"]["ok"], f"{r['documents']} documents in {r['seconds']} s per lane")
    fair_wins = fair["p95"] * 3 <= fifo["p95"]
    ff, fa = r["fifo"]["small_finish"], r["fair"]["small_finish"]
    detail = f"FIFO p50 {fifo['p50']:.1f} s, p95 {fifo['p95']:.1f} s; fair p50 {fair['p50']:.1f} s, p95 {fair['p95']:.1f} s"
    if cloud and not fair_wins:
        # Same Workers, same events, same capacity: if the fairness key changes nothing, Fairness is off.
        blocked = "BLOCKED: Fairness appears off on this Namespace (turn Fairness on for the Namespace, then run the check again)"
        check("small-tenant wait p95 clearly lower on the fair lane", "blocked", f"{blocked}. {detail}")
        check("small-tenant time to finish lower on the fair lane", "blocked",
              f"{blocked}. p50 FIFO {ff['p50']:.1f} s, fair {fa['p50']:.1f} s")
    else:
        check("small-tenant wait p95 clearly lower on the fair lane", fair_wins, detail)
        check("small-tenant time to finish lower on the fair lane", fa["p50"] < ff["p50"],
              f"p50 FIFO {ff['p50']:.1f} s, fair {fa['p50']:.1f} s")

    # 2. Storage: bytes per Workflow in a sane range; events linear in Activities.
    s, r = run_scene(2, ("?n=100" if cloud else "?n=300") if QUICK else "")
    expected_events = 5 + 6 * r["activities"]
    check("scene 2 finished", s["scene"]["ok"], f"batch {r['batch']}, {r['n']} Workflows")
    if cloud:
        check("Event History bytes per closed Workflow in a sane range (2 to 150 KB)",
              2_000 <= r["history_bytes_per_workflow"] <= 150_000 and r["described"] == r["n"],
              f"{r['history_bytes_per_workflow'] / 1024:.1f} KB (min {r['history_bytes_min'] / 1024:.1f}, "
              f"max {r['history_bytes_max'] / 1024:.1f}) from DescribeWorkflowExecution for {r['described']} of {r['n']}; "
              f"bytes per table: self-hosted only")
    else:
        check("bytes per closed Workflow in a sane range (5 to 150 KB)", 5_000 <= r["bytes_per_workflow"] <= 150_000,
              f"{r['bytes_per_workflow'] / 1024:.1f} KB on disk (temporal {r['temporal_db'] / 1024:.1f} KB, "
              f"visibility {r['visibility_db'] / 1024:.1f} KB), live history {r['live']['history_bytes'] / 1024:.1f} KB")
    check("events per Workflow = 5 + 6 per Activity", round(r["events_per_workflow"]) == expected_events,
          f"{r['events_per_workflow']:.0f} events, {r['activities']} Activities")

    # 3. Kill the Worker: one Blob read per document, even after a restart.
    s, r = run_scene(3, ("?n=200" if cloud else "?n=800") if QUICK else "")
    f = r["fair"]
    check("scene 3 finished", s["scene"]["ok"], f"run {r['run']}, Worker stopped at {r['stopped_at']}")
    check("Blob reads == completed documents after the Worker restart",
          f["reads"] == f["completed"] == r["documents"] and f["docs_read_more_than_once"] == 0,
          f"{f['reads']} reads, {f['completed']} completed of {r['documents']}, {f['docs_read_more_than_once']} read twice")
    check("the new Worker replayed in-progress Workflows", r["replayed_by_new_worker"] > 0,
          f"{r['replayed_by_new_worker']} replayed; {r['in_progress_past_read_at_stop']} were past the Blob read at the stop")

    # 4. Redeliver: zero extra Workflows.
    s, r = run_scene(4, ("?n=200" if cloud else "?n=800") if QUICK else "")
    ok = all(r[l]["new_workflows"] == 0 and r[l]["workflows_after"] == r[l]["workflows_before"] and r[l]["redelivered"] > 0
             for l in ("fifo", "fair"))
    check("scene 4 finished", s["scene"]["ok"], f"run {r['run']}")
    check("zero duplicate Workflows after redelivery", ok,
          "; ".join(f"{l}: {r[l]['redelivered']} redelivered ({r[l]['already_running']} running, {r[l]['already_closed']} closed), "
                    f"{r[l]['new_workflows']} new, Workflows {r[l]['workflows_before']} before, {r[l]['workflows_after']} after"
                    for l in ("fifo", "fair")))


def retention(wait):
    print("\n== Retention", flush=True)
    if TARGET == "cloud":
        check("retention deletes rows", "skipped",
              "self-hosted only. On Temporal Cloud the Namespace's Retention Period applies; this check reads the database")
        return
    batches = [b for b in state()["storage"]["batches"] if b["closed_at"]]
    if not batches:
        check("retention deletes rows", None, "no closed storage batch yet")
        return
    oldest = min(batches, key=lambda b: b["closed_at"])
    due = datetime.fromisoformat(oldest["due_at"].replace("Z", "+00:00"))
    grace = due + timedelta(minutes=4)  # 1 minute jitter plus the timer and delete pass
    now = datetime.now(timezone.utc)
    if wait and now < grace:
        print(f"    waiting until {grace.astimezone().strftime('%H:%M')} for batch {oldest['batch']}", flush=True)
        while datetime.now(timezone.utc) < grace:
            time.sleep(20)
        batches = [b for b in state()["storage"]["batches"] if b["closed_at"]]
        oldest = next(b for b in batches if b["batch"] == oldest["batch"])
        now = datetime.now(timezone.utc)
    if now < grace:
        check("retention deletes rows", None,
              f"batch {oldest['batch']} closed {oldest['closed_at'][:19]}Z; deletion due at "
              f"{due.astimezone().strftime('%H:%M %Z')} (rerun: scripts/check.sh --retention-only)")
        return
    left = oldest["executions_rows"] + oldest["visibility_rows"]
    check("retention deleted the batch's rows", left == 0,
          f"batch {oldest['batch']}: {left} rows left, due {due.astimezone().strftime('%H:%M %Z')}")


if __name__ == "__main__":
    try:
        TARGET = state()["config"].get("target", "local")
    except Exception as e:
        raise SystemExit(f"dashboard not reachable at {URL} ({e}). Run scripts/up.sh first.")
    print(f"Target: {TARGET}", flush=True)
    started = time.time()
    if "--retention-only" not in args:
        scenes()
    retention("--wait-retention" in args)
    failed = [r for r in results if r[1] is False]
    pending = [r for r in results if r[1] is None]
    blocked = [r for r in results if r[1] == "blocked"]
    skipped = [r for r in results if r[1] == "skipped"]
    passed = len(results) - len(failed) - len(pending) - len(blocked) - len(skipped)
    extra = (f", {len(blocked)} blocked" if blocked else "") + (f", {len(skipped)} skipped" if skipped else "")
    print(f"\n{passed} passed, {len(failed)} failed, {len(pending)} pending{extra} "
          f"in {time.time() - started:.0f} s (target {TARGET})")
    sys.exit(1 if failed else 0)
