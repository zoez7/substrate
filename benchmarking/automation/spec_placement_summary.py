# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Summarizes the ateapi_spec_placement runs.

Usage: spec_placement_summary.py DIR

DIR holds one directory per run with its orchestrator.log, and
results/<run>/stats.jsonl as the orchestrator uploaded it. The run
directories are named in ARMS. Writes DIR/summary.json and prints one table
per ladder step.
"""

import json
import sys
from pathlib import Path

BASE = Path(sys.argv[1])

ARMS = [
    ("1. single table, shared template (run 1)", "arm1-run1", "shared_template"),
    ("1. single table, shared template (run 2)", "arm1-run2", "shared_template"),
    ("2. split, shared template",                "arm2-shared", "shared_template"),
    ("3. split, template per actor",             "arm3-per_actor", "per_actor_template"),
    ("4. split, self-contained",                 "arm4-self_contained", "self_contained"),
]


def parse_seed(log_path: Path) -> dict | None:
    if not log_path.exists():
        return None
    for line in log_path.read_text(errors="replace").splitlines():
        line = line.strip()
        if line.startswith("{") and '"split_status"' in line:
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                pass
    return None


def main() -> None:
    out = {}
    for label, run_dir, mode in ARMS:
        stats_path = BASE / "results" / run_dir / "stats.jsonl"
        log_path = BASE / run_dir / "orchestrator.log"
        seed = parse_seed(log_path)
        if not stats_path.exists():
            if seed is not None:
                out[label] = {"status": "seed_only", "seed": seed}
            continue
        rows = [json.loads(l) for l in stats_path.read_text().splitlines() if l.strip()]
        steps = {r["metric"]: r["measurements"] for r in rows if str(r.get("metric", "")).startswith("ladder_step_")}
        grpc = {r["metric"][5:]: r["measurements"] for r in rows if str(r.get("metric", "")).startswith("grpc_")}
        total_bytes = None
        bytes_per_actor = None
        if seed and seed.get("tables"):
            total_bytes = sum(t["heap_bytes"] + t["toast_bytes"] + t["index_bytes"] for t in seed["tables"].values())
            bytes_per_actor = total_bytes / seed["actors"]
        out[label] = {
            "status": "complete",
            "tag": rows[0].get("tag") if rows else None,
            "steps": steps,
            "grpc": {
                k: {x: v.get(x) for x in ("request_count", "failure_count", "average_response_time")}
                for k, v in grpc.items()
            },
            "seed": seed,
            "bytes_per_actor": bytes_per_actor,
        }

    (BASE / "summary.json").write_text(json.dumps(out, indent=2))

    def fmt(v, nd=1):
        return "n/a" if v is None else f"{v:.{nd}f}"

    cols = [
        ("target", "target_rps", 0),
        ("act rps", "resume_rps", 1),
        ("dorm rps", "dormant_resume_rps", 1),
        ("res act ms", "resume_server_mean_ms", 2),
        ("res dorm ms", "dormant_resume_server_mean_ms", 2),
        ("susp ms", "pause_server_mean_ms", 2),
        ("susp dorm", "dormant_pause_server_mean_ms", 2),
        ("WAL/cy", "pg_wal_bytes_per_cycle", 0),
        ("act upd/s", "pg_actors_row_updates_per_s", 1),
        ("st upd/s", "pg_actor_statuses_row_updates_per_s", 1),
        ("api cpu", "ateapi_cores", 2),
        ("pg cpu", "postgres_cores", 2),
        ("pg ws MiB", "postgres_mem_ws_mib", 0),
        ("blks rd/s", "pg_blks_read_per_s", 1),
        ("hit%", "pg_cache_hit_ratio", 4),
    ]

    for step in ("ladder_step_001", "ladder_step_002", "ladder_step_003", "ladder_step_004"):
        print(f"\n##### {step}")
        print(" | ".join(["arm".ljust(42)] + [c[0] for c in cols] + ["failures"]))
        for label, v in out.items():
            if v.get("status") != "complete":
                print(f"{label.ljust(42)} | {v.get('status')}")
                continue
            m = v["steps"].get(step, {})
            fails = {k: m[k] for k in m if k.startswith("failures_")}
            print(" | ".join(
                [label.ljust(42)]
                + [fmt(m.get(k), nd).rjust(len(h)) for h, k, nd in cols]
                + [str(fails or 0)]
            ))

    print("\n##### per arm")
    for label, v in out.items():
        s = v.get("seed") or {}
        g = v.get("grpc") or {}
        bpa = v.get("bytes_per_actor")
        print(
            label,
            "| status", v.get("status"),
            "| tag", (v.get("tag") or "")[:9],
            "| split", s.get("split_status"),
            "| seed", s.get("elapsed"),
            "| B/actor", None if bpa is None else round(bpa),
            "| distinct", s.get("distinct_specs"),
            "| ratio", None if s.get("stored_to_raw_ratio") is None else round(s["stored_to_raw_ratio"], 3),
            "| CreateActor ms", g.get("CreateActor", {}).get("average_response_time"),
            "| fails", sum(int(x.get("failure_count") or 0) for x in g.values()),
        )


if __name__ == "__main__":
    main()
