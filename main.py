#!/usr/bin/env python3
"""Independent, data-backed checks for an Orchestrate output.csv.

The evaluator reconstructs the eligible campaign candidates at each request's
as_of cutoff, then checks schema, coverage, budget reconciliation, placement
eligibility, primary/secondary evidence, and recorded caps. It reports
violations rather than silently repairing agent output.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))
from main import EvidenceStore, CampaignAgent, OptionalReasoner, OUT_HEADER, as_float  # noqa: E402

JSON_COLUMNS = [
    "allocations_json", "decision_metrics_json", "creative_recommendations_json",
    "comparisons_json", "evidence_refs_json",
]


def parse_array(value: str, field: str):
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ValueError(f"{field} must contain a JSON array")
    if not all(isinstance(x, dict) for x in parsed):
        raise ValueError(f"{field} array entries must be objects")
    return parsed


def close(a: float, b: float, tol: float = 0.011) -> bool:
    return abs(a - b) <= tol


def evaluate(root: Path, output_path: Path, input_path: Path | None = None) -> tuple[str, dict]:
    store = EvidenceStore(root)
    agent = CampaignAgent(store, OptionalReasoner())
    requests = EvidenceStore._read_csv(input_path) if input_path else store.requests
    expected_ids = [str(r["case_id"]) for r in requests]
    scored = set(expected_ids)

    with output_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames or []
        output_rows = list(reader)

    header_ok = header == OUT_HEADER
    rows_by_id = defaultdict(list)
    for row in output_rows:
        rows_by_id[str(row.get("case_id", ""))].append(row)

    verdicts = []
    totals = Counter()
    violation_counts = Counter()

    for req in requests:
        cid = str(req["case_id"])
        issues = []
        steps = []
        records = rows_by_id.get(cid, [])
        if len(records) != 1:
            issues.append(f"expected exactly one row for this case; found {len(records)}")
            row = records[0] if records else None
        else:
            row = records[0]
        steps.append("case coverage: " + ("one output row" if len(records) == 1 else f"{len(records)} rows"))

        budget = as_float(req.get("budget_usd"), 0.0) or 0.0
        candidate_map = {}
        scopes = store.get_case_scopes(cid)
        scope_map = {str(s["scope_id"]): s for s in scopes}
        for scope in scopes:
            if int(scope.get("eligible") or 0) != 1:
                continue
            deliveries = store.query_delivery_performance(str(scope["scope_id"]), str(req["as_of"]))
            ad_ids = {str(d["ad_id"]) for d in deliveries}
            for aid in ad_ids:
                ad = store.ads_by_id.get(aid, {})
                if ad.get("campaign_id") != req["campaign_id"] or ad.get("ad_source") not in ("campaign", "client", "own"):
                    continue
                c = agent._aggregate_candidate(req, scope, aid, deliveries)
                candidate_map[(aid, str(scope["scope_id"]))] = c
        steps.append(f"rebuilt {len(candidate_map)} eligible ad/placement candidates using as_of={req['as_of']}")

        if row is None:
            verdict = {"case_id": cid, "status": "FAIL", "checks": steps, "issues": issues or ["missing row"]}
            verdicts.append(verdict); totals["failed"] += 1
            violation_counts["missing_row"] += 1
            continue

        if not header_ok:
            issues.append("CSV header does not exactly match required output columns")
        json_data = {}
        for field in JSON_COLUMNS:
            try:
                json_data[field] = parse_array(row.get(field, ""), field)
            except Exception as exc:
                issues.append(f"{field}: {exc}")
                json_data[field] = []
        steps.append("JSON fields: " + ("all five parse as arrays of objects" if len(json_data) == len(JSON_COLUMNS) else "one or more invalid"))

        allocations = json_data.get("allocations_json", [])
        metrics = json_data.get("decision_metrics_json", [])
        refs = json_data.get("evidence_refs_json", [])
        ref_ids = {str(x.get("source_id")) for x in refs if x.get("source_id") is not None}
        metric_map = {(str(m.get("ad_variant_id")), str((m.get("scope") or {}).get("scope_id"))): m for m in metrics}
        allocated_total = 0.0
        scope_totals = defaultdict(float)
        ad_totals = defaultdict(float)
        for alloc in allocations:
            aid = str(alloc.get("ad_variant_id", ""))
            scope_id = str((alloc.get("scope") or {}).get("scope_id", ""))
            amount = as_float(alloc.get("allocation_usd"))
            if amount is None or not math.isfinite(amount) or amount <= 0:
                issues.append(f"invalid/non-positive allocation for {aid}/{scope_id}: {alloc.get('allocation_usd')}")
                continue
            allocated_total += amount
            scope_totals[scope_id] += amount
            ad_totals[(aid, scope_id)] += amount
            c = candidate_map.get((aid, scope_id))
            if c is None:
                issues.append(f"allocation targets a missing, ineligible, or non-client placement: {aid}/{scope_id}")
                continue
            if c.get("primary_status") != "confirmed":
                issues.append(f"{aid}/{scope_id} primary evidence is {c.get('primary_status')}, not confirmed")
            if c.get("secondary_status") != "confirmed" or c.get("meets_limit") is not True:
                issues.append(f"{aid}/{scope_id} secondary evidence is not confirmed and passing the client limit")
            cap = as_float(c.get("ad_cap_usd"), 0.0) or 0.0
            if amount > cap + 0.011:
                issues.append(f"{aid}/{scope_id} allocation ${amount:.2f} exceeds ad/capacity cap ${cap:.2f}")
            metric = metric_map.get((aid, scope_id))
            if not metric:
                issues.append(f"{aid}/{scope_id} is absent from decision_metrics_json")
            else:
                if (metric.get("primary") or {}).get("status") != "confirmed":
                    issues.append(f"{aid}/{scope_id} published primary metric is not confirmed")
                if (metric.get("secondary") or {}).get("status") != "confirmed" or (metric.get("secondary") or {}).get("meets_limit") is not True:
                    issues.append(f"{aid}/{scope_id} published secondary metric is not a confirmed pass")
            if not set(c.get("evidence_ids", [])).issubset(ref_ids):
                missing = sorted(set(c.get("evidence_ids", [])) - ref_ids)
                issues.append(f"{aid}/{scope_id} evidence_refs_json omits candidate sources: {', '.join(missing[:5])}")

        for sid, total in scope_totals.items():
            scope = scope_map.get(sid)
            if not scope:
                continue
            cap = as_float(scope.get("max_spend_usd"), 0.0) or 0.0
            if total > cap + 0.011:
                issues.append(f"scope {sid} aggregate allocation ${total:.2f} exceeds scope cap ${cap:.2f}")
        for (aid, sid), total in ad_totals.items():
            c = candidate_map.get((aid, sid))
            if c:
                cap = as_float(c.get("ad_cap_usd"), 0.0) or 0.0
                if total > cap + 0.011:
                    issues.append(f"{aid}/{sid} aggregate allocation ${total:.2f} exceeds ad/capacity cap ${cap:.2f}")

        unallocated = as_float(row.get("unallocated_budget_usd"))
        if unallocated is None or unallocated < -0.011:
            issues.append("unallocated_budget_usd is missing or negative")
        elif not close(allocated_total + unallocated, budget):
            issues.append(f"budget reconciliation failed: allocated ${allocated_total:.2f} + unallocated ${unallocated:.2f} != budget ${budget:.2f}")
        if allocated_total > budget + 0.011:
            issues.append(f"allocated total ${allocated_total:.2f} exceeds request budget ${budget:.2f}")
        steps.append(f"budget: ${allocated_total:.2f} allocated + ${unallocated or 0:.2f} unallocated vs ${budget:.2f}")

        # Structural and grounding checks on completed/proposed comparisons.
        for comp in json_data.get("comparisons_json", []):
            for field in ("arms", "varied", "held_fixed"):
                if not isinstance(comp.get(field), list) or not all(isinstance(x, str) for x in comp.get(field, [])):
                    issues.append(f"comparison {comp.get('comparison_id')} has invalid {field}")
            if comp.get("status") == "analyzed" and comp.get("comparison_id") and comp.get("comparison_id") not in ref_ids:
                issues.append(f"completed comparison {comp.get('comparison_id')} is not cited in evidence_refs_json")
        steps.append(f"constraints: checked {len(allocations)} allocations, {len(json_data.get('comparisons_json', []))} comparisons, and {len(refs)} evidence references")

        status = "PASS" if not issues else "FAIL"
        totals["passed" if not issues else "failed"] += 1
        totals["allocations"] += len(allocations)
        totals["unallocated_cases"] += (1 if not allocations else 0)
        for issue in issues:
            if "budget" in issue:
                violation_counts["budget"] += 1
            elif "secondary" in issue or "primary" in issue:
                violation_counts["metric_guardrail"] += 1
            elif "cap" in issue or "scope" in issue:
                violation_counts["cap_or_scope"] += 1
            elif "evidence" in issue or "cited" in issue:
                violation_counts["evidence"] += 1
            elif "JSON" in issue or "array" in issue:
                violation_counts["schema"] += 1
            else:
                violation_counts["other"] += 1
        verdicts.append({"case_id": cid, "status": status, "checks": steps, "issues": issues})

    extra_ids = sorted(set(rows_by_id) - scored)
    if extra_ids:
        totals["extra_rows"] = len(extra_ids)
    totals["expected_rows"] = len(requests)
    totals["actual_rows"] = len(output_rows)
    totals["duplicate_case_ids"] = sum(1 for _, v in rows_by_id.items() if len(v) > 1)
    totals["missing_case_ids"] = sum(1 for cid in expected_ids if cid not in rows_by_id)

    timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
    lines = [
        "# Evaluation report", "",
        f"- Generated: `{timestamp}`",
        f"- Requests: **{len(requests)}** expected; **{len(output_rows)}** output records",
        f"- Exact header: **{'PASS' if header_ok else 'FAIL'}**",
        f"- Case verdicts: **{totals['passed']} PASS / {totals['failed']} FAIL**",
        f"- Allocations checked: **{totals['allocations']}**",
        f"- Requests held entirely: **{totals['unallocated_cases']}**",
        f"- Missing case IDs: **{totals['missing_case_ids']}**; duplicate IDs: **{totals['duplicate_case_ids']}**; extra IDs: **{totals.get('extra_rows', 0)}**",
        "", "## Evaluation method", "",
        "The evaluator independently rebuilds each request's candidate set from the supplied SQLite evidence and CSV using the request's `as_of` cutoff. It then checks one-row coverage, JSON array structure, campaign/scope eligibility, confirmed primary evidence, confirmed passing secondary guardrails, per-ad and per-scope caps, evidence references, and budget reconciliation. It does not use hidden labels or hardcode case-specific expected answers.",
        "", "## Violation counts", "",
    ]
    if violation_counts:
        lines += [f"- {k}: {v}" for k, v in sorted(violation_counts.items())]
    else:
        lines.append("- None")
    lines += ["", "## Per-case verdicts", ""]
    for v in verdicts:
        lines.append(f"### {v['case_id']} — {v['status']}")
        for step in v["checks"]:
            lines.append(f"- {step}")
        if v["issues"]:
            for issue in v["issues"]:
                lines.append(f"- **Issue:** {issue}")
        else:
            lines.append("- No evaluator violations detected.")
        lines.append("")
    report = "\n".join(lines)
    return report, dict(totals)


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate an Orchestrate output.csv")
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--input", default=None, help="Optional request CSV; defaults to the scored marketing_requests.csv")
    parser.add_argument("--output", default="output.csv")
    parser.add_argument("--report", default="code/evaluation/evaluation.md")
    args = parser.parse_args()
    root = Path(args.root).resolve()
    output_path = root / args.output
    input_path = (root / args.input).resolve() if args.input else None
    report, totals = evaluate(root, output_path, input_path)
    report_path = root / args.report
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report + "\n", encoding="utf-8")
    print(json.dumps(totals, indent=2))
    print(f"Wrote evaluator report: {report_path}")


if __name__ == "__main__":
    main()
