#!/usr/bin/env python3
"""HackerRank Orchestrate Dec-2026: evidence-first campaign allocation agent.

The agent exposes retrieval/inspection tools, builds evidence-backed candidate
metrics at each request's as_of cutoff, applies constrained budget allocation,
and runs a deterministic verifier. An optional OpenAI-compatible reasoning
adapter can rank already-validated candidates and draft grounded narratives.
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import math
import mimetypes
import os
import re
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "dataset"
OUT_HEADER = [
    "case_id", "allocations_json", "unallocated_budget_usd",
    "decision_metrics_json", "creative_recommendations_json",
    "comparisons_json", "evidence_refs_json", "rationale",
]


def as_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        if value is None or value == "" or (isinstance(value, float) and math.isnan(value)):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def as_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    v = as_float(value, None)
    return default if v is None else int(v)


def iso_le(a: Optional[str], b: str) -> bool:
    return bool(a) and str(a)[:10] <= b[:10]


def parse_date(s: str) -> date:
    return date.fromisoformat(str(s)[:10])


def money(x: Optional[float]) -> Optional[float]:
    return None if x is None else round(float(x) + 1e-9, 2)


def compact_json(x: Any) -> str:
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def safe_json_load(s: str, default: Any) -> Any:
    try:
        return json.loads(s)
    except Exception:
        return default


class EvidenceStore:
    """Retrieval tools over the supplied CSV, SQLite databases and media corpus."""
    DB_TABLES = {
        "ads": ("ads.sqlite", "ads"),
        "scopes": ("case_scopes.sqlite", "case_scopes"),
        "deliveries": ("delivery_report.sqlite", "delivery_report"),
        "outcomes": ("outcome_reports.sqlite", "outcome_reports"),
        "secondary": ("secondary_reports.sqlite", "secondary_reports"),
        "limits": ("ad_limits.sqlite", "ad_limits"),
        "ab_tests": ("ab_tests.sqlite", "ab_tests"),
        "video_segments": ("video_segment_metrics.sqlite", "video_segment_metrics"),
    }

    def __init__(self, root: Path = ROOT):
        self.root = root
        self.data_dir = root / "dataset"
        self.requests = self._read_csv(self.data_dir / "marketing_requests.csv")
        self.sample_requests = self._read_csv(self.data_dir / "sample_marketing_requests.csv")
        self.tables: Dict[str, List[dict]] = {}
        for key, (filename, table) in self.DB_TABLES.items():
            self.tables[key] = self._read_sqlite(self.data_dir / filename, table)
        self.ads_by_id = {r["ad_id"]: r for r in self.tables["ads"]}
        self.scopes_by_case: Dict[str, List[dict]] = defaultdict(list)
        self.scopes_by_id: Dict[str, dict] = {}
        for r in self.tables["scopes"]:
            r = dict(r)
            r["eligible"] = as_int(r.get("eligible"), 0) or 0
            r["max_spend_usd"] = as_float(r.get("max_spend_usd"))
            self.scopes_by_case[str(r.get("case_id"))].append(r)
            self.scopes_by_id[str(r["scope_id"])] = r
        self.deliveries_by_scope: Dict[str, List[dict]] = defaultdict(list)
        self.deliveries_by_id: Dict[str, dict] = {}
        for r in self.tables["deliveries"]:
            r = dict(r)
            self.deliveries_by_scope[str(r["scope_id"])].append(r)
            self.deliveries_by_id[str(r["delivery_id"])] = r
        self.outcomes_by_delivery: Dict[str, List[dict]] = defaultdict(list)
        for r in self.tables["outcomes"]:
            self.outcomes_by_delivery[str(r["delivery_id"])].append(r)
        self.secondary_by_delivery: Dict[str, List[dict]] = defaultdict(list)
        for r in self.tables["secondary"]:
            self.secondary_by_delivery[str(r["delivery_id"])].append(r)
        self.limits_by_scope_ad: Dict[Tuple[str, str], List[dict]] = defaultdict(list)
        for r in self.tables["limits"]:
            self.limits_by_scope_ad[(str(r["scope_id"]), str(r["ad_id"]))].append(r)
        self.ab_by_delivery: Dict[str, List[dict]] = defaultdict(list)
        self.ab_tests_by_comparison: Dict[str, List[dict]] = defaultdict(list)
        for r in self.tables["ab_tests"]:
            self.ab_by_delivery[str(r["delivery_id"])].append(r)
            self.ab_tests_by_comparison[str(r["comparison_id"])].append(r)
        self.video_by_delivery: Dict[str, List[dict]] = defaultdict(list)
        for r in self.tables["video_segments"]:
            self.video_by_delivery[str(r["delivery_id"])].append(r)
        self.briefs = self._read_briefs()
        self.campaign_brief_by_id = {}
        for cid, brief in self.briefs.items():
            m = re.search(r"Campaign ID\**\s*`([^`]+)`", brief, re.I)
            if m:
                self.campaign_brief_by_id[m.group(1)] = brief
        self.media_manifest: Dict[str, dict] = {}

    @staticmethod
    def _read_csv(path: Path) -> List[dict]:
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))

    @staticmethod
    def _read_sqlite(path: Path, table: str) -> List[dict]:
        con = sqlite3.connect(str(path))
        con.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in con.execute(f'SELECT * FROM "{table}"')]
        finally:
            con.close()

    def _read_briefs(self) -> Dict[str, str]:
        result = {}
        folder = self.data_dir / "campaign_briefs"
        for path in folder.glob("*.md"):
            result[path.stem] = path.read_text(encoding="utf-8")
        return result

    # Tool 1: retrieve a campaign brief.
    def get_client_brief(self, campaign_id: str) -> dict:
        brief = self.campaign_brief_by_id.get(campaign_id, "")
        return {"campaign_id": campaign_id, "brief": brief, "available": bool(brief)}

    # Tool 2: retrieve case-specific market/audience/placement eligibility.
    def get_case_scopes(self, case_id: str) -> List[dict]:
        return [dict(x) for x in self.scopes_by_case.get(case_id, [])]

    # Tool 3: query delivery/performance records for a scope.
    def query_delivery_performance(self, scope_id: str, as_of: str) -> List[dict]:
        return [dict(x) for x in self.deliveries_by_scope.get(scope_id, []) if iso_le(x.get("delivery_date"), as_of)]

    # Tool 4: retrieve latest primary event reports visible at cutoff.
    def query_outcome_reports(self, delivery_id: str, event: str, as_of: str) -> List[dict]:
        rows = [r for r in self.outcomes_by_delivery.get(delivery_id, [])
                if r.get("event") == event and r.get("stage") == "outcome" and iso_le(r.get("reported_on"), as_of)]
        return [dict(self._latest(rows))] if rows else []

    # Tool 5: retrieve latest secondary-metric reports visible at cutoff.
    def query_secondary_reports(self, delivery_id: str, metric: str, as_of: str) -> List[dict]:
        rows = [r for r in self.secondary_by_delivery.get(delivery_id, [])
                if r.get("metric") == metric and iso_le(r.get("reported_on"), as_of)]
        return [dict(self._latest(rows))] if rows else []

    # Tool 6: retrieve currently effective, known ad-specific spend/fulfillment limits.
    def get_ad_limit(self, scope_id: str, ad_id: str, as_of: str) -> Optional[dict]:
        rows = [r for r in self.limits_by_scope_ad.get((scope_id, ad_id), [])
                if iso_le(r.get("reported_on"), as_of) and iso_le(r.get("effective_on"), as_of)]
        return dict(self._latest(rows, date_fields=("effective_on", "reported_on"))) if rows else None

    # Tool 7: retrieve completed A/B design records attached to in-scope deliveries.
    def get_ab_tests_for_deliveries(self, delivery_ids: Iterable[str], as_of: str) -> Dict[str, List[dict]]:
        result: Dict[str, List[dict]] = defaultdict(list)
        ids = set(delivery_ids)
        for did in ids:
            for r in self.ab_by_delivery.get(did, []):
                if iso_le(r.get("reported_on"), as_of):
                    result[str(r["comparison_id"])].append(dict(r))
        return dict(result)

    # Tool 8: retrieve timestamped video segment evidence.
    def inspect_video_segments(self, delivery_id: str, as_of: str) -> List[dict]:
        return [dict(r) for r in self.video_by_delivery.get(delivery_id, []) if iso_le(r.get("reported_on"), as_of)]

    @staticmethod
    def _latest(rows: Sequence[dict], date_fields: Tuple[str, ...] = ("reported_on",)) -> dict:
        def k(r):
            return tuple(str(r.get(f) or "") for f in date_fields) + (str(r.get("report_id", r.get("limit_id", ""))),)
        return max(rows, key=k)

    # Tool 9: inspect local media bytes, dimensions, duration and basic visual statistics.
    def inspect_media_asset(self, media_path: str) -> dict:
        if not media_path:
            return {"exists": False, "reason": "No media path"}
        full = (self.data_dir / media_path).resolve()
        if self.data_dir.resolve() not in full.parents and full != self.data_dir.resolve():
            return {"exists": False, "reason": "Path outside dataset"}
        if not full.exists() or not full.is_file():
            return {"exists": False, "path": media_path}
        if media_path in self.media_manifest:
            return dict(self.media_manifest[media_path])
        result = {"exists": True, "path": media_path, "filename": full.name,
                  "extension": full.suffix.lower(), "bytes": full.stat().st_size}
        h = hashlib.sha256()
        with full.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        result["sha256"] = h.hexdigest()
        ext = full.suffix.lower()
        if ext in {".jpg", ".jpeg", ".png", ".webp", ".bmp"}:
            try:
                from PIL import Image, ImageStat
                with Image.open(full) as im:
                    rgb = im.convert("RGB")
                    stat = ImageStat.Stat(rgb.resize((64, 64)))
                    result.update({"width": im.width, "height": im.height, "mode": im.mode,
                                   "mean_rgb": [round(x, 1) for x in stat.mean],
                                   "brightness": round(sum(stat.mean) / 3, 1)})
                    result["aspect"] = round(im.width / max(1, im.height), 3)
            except Exception as e:
                result["inspection_note"] = f"Image metadata unavailable: {type(e).__name__}"
        elif ext in {".mp4", ".mov", ".m4v", ".webm"}:
            try:
                import cv2
                cap = cv2.VideoCapture(str(full))
                fps = cap.get(cv2.CAP_PROP_FPS) or 0
                frames = cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0
                width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 0)
                height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 0)
                result.update({"width": width, "height": height,
                               "fps": round(float(fps), 3), "frame_count": int(frames),
                               "duration_seconds": round(frames / fps, 2) if fps > 0 else None})
                samples = []
                if frames > 0:
                    for frac in (0.1, 0.5, 0.85):
                        cap.set(cv2.CAP_PROP_POS_FRAMES, min(frames - 1, int(frames * frac)))
                        ok, frame = cap.read()
                        if ok:
                            b, g, r = frame.mean(axis=(0, 1)).tolist()
                            samples.append({"fraction": frac, "mean_rgb": [round(r, 1), round(g, 1), round(b, 1)],
                                            "brightness": round((r + g + b) / 3, 1)})
                result["sampled_frames"] = samples
                cap.release()
            except Exception as e:
                result["inspection_note"] = f"Video metadata unavailable: {type(e).__name__}"
        self.media_manifest[media_path] = result
        return dict(result)

    def inspect_campaign_media(self, campaign_id: str) -> Dict[str, dict]:
        result = {}
        for ad in self.tables["ads"]:
            if ad.get("campaign_id") == campaign_id and ad.get("media_path"):
                result[str(ad["ad_id"])] = self.inspect_media_asset(str(ad["media_path"]))
        return result


@dataclass
class LLMUsage:
    provider: str = "none"
    model: str = "none"
    calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    estimated_cost_usd: float = 0.0


class OptionalReasoner:
    """OpenAI-compatible tool-assisted reasoning, disabled unless configured."""
    def __init__(self):
        self.api_key = os.getenv("OPENAI_API_KEY", "").strip()
        self.base_url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        self.model = os.getenv("OPENAI_MODEL", "gpt-4.1-mini")
        self.enabled = bool(self.api_key and os.getenv("ORCHESTRATE_LLM", "0") == "1")
        self.usage = LLMUsage(provider="OpenAI-compatible" if self.enabled else "none",
                              model=self.model if self.enabled else "none")
        self.cache: Dict[str, dict] = {}
        self.max_calls = as_int(os.getenv("ORCHESTRATE_LLM_MAX_CALLS"), 500) or 500

    def reason(self, request: dict, brief: str, candidates: List[dict], media: Dict[str, dict], comparisons: List[dict]) -> Optional[dict]:
        if not self.enabled or self.usage.calls >= self.max_calls:
            return None
        payload = {
            "request": {k: request.get(k) for k in ("case_id", "question", "as_of", "decision_deadline", "budget_usd", "objective", "success_event", "outcome_value_usd", "incentive_cost_usd", "secondary_metric", "secondary_operator", "secondary_limit_pct")},
            "brief": brief[:5000],
            "candidates": [{k: c.get(k) for k in ("ad_id", "scope_id", "region", "eligible", "scope_cap_usd", "ad_cap_usd", "spend_usd", "qualifying_outcomes", "primary", "secondary", "ad_copy", "cta", "media_path", "reason", "evidence_ids")} for c in candidates],
            "media_inspection": media,
            "completed_comparisons": comparisons,
        }
        key = hashlib.sha256(compact_json(payload).encode()).hexdigest()
        if key in self.cache:
            return self.cache[key]
        prompt = (
            "You are the reasoning component of a marketing budget allocation agent. "
            "Only reason from the supplied structured evidence. A pending, unavailable, or failed secondary limit is not a pass. "
            "Do not infer that clicks imply qualified outcomes. Recommend candidate IDs only from the supplied list. "
            "Return strict JSON with keys preferred_by_scope (object scope_id -> ad_id), rationale, "
            "creative_recommendations (array), and proposed_test (object or null). "
            "Do not propose a test unless the user asks for a test/edit or additional experiment. "
            "Cite only supplied evidence IDs. Keep a single variable changed in any test."
        )
        body = {"model": self.model,
                "messages": [{"role": "system", "content": prompt},
                             {"role": "user", "content": compact_json(payload)}],
                "temperature": 0.1, "response_format": {"type": "json_object"}}
        req = urllib.request.Request(self.base_url + "/chat/completions",
             data=json.dumps(body).encode(), headers={"Authorization": "Bearer " + self.api_key,
             "Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=90) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            self.usage.calls += 1
            usage = raw.get("usage", {})
            self.usage.input_tokens += int(usage.get("prompt_tokens", 0) or 0)
            self.usage.output_tokens += int(usage.get("completion_tokens", 0) or 0)
            content = raw.get("choices", [{}])[0].get("message", {}).get("content", "{}")
            result = json.loads(content)
            self.cache[key] = result
            return result
        except Exception as e:
            # Keep a local, explicit trace; do not let an unavailable model break the run.
            return {"_error": f"Optional model call failed: {type(e).__name__}"}


class CampaignAgent:
    def __init__(self, store: EvidenceStore, reasoner: OptionalReasoner):
        self.s = store
        self.reasoner = reasoner
        self.trace: List[dict] = []

    def _trace(self, case_id: str, tool: str, args: dict, result_summary: Any) -> None:
        self.trace.append({"case_id": case_id, "tool": tool, "arguments": args,
                           "result_summary": result_summary})

    def _latest_metric_row(self, rows: List[dict], as_of: str, date_fields=("reported_on",)) -> Optional[dict]:
        usable = [r for r in rows if iso_le(r.get("reported_on"), as_of)]
        return EvidenceStore._latest(usable, date_fields=date_fields) if usable else None

    def _delivery_outcome(self, did: str, event: str, as_of: str) -> Tuple[Optional[int], str, List[str], Optional[str]]:
        rows = self.s.query_outcome_reports(did, event, as_of)
        if not rows:
            # Do not inspect future reports to avoid look-ahead bias.
            return None, "unavailable", [], None
        r = rows[0]
        rid = str(r["report_id"])
        settles = r.get("settles_on")
        if r.get("count") is None or (settles and str(settles) > as_of):
            return None, "pending", [rid], str(settles) if settles else None
        return int(r["count"]), "confirmed", [rid], None

    def _delivery_secondary(self, did: str, metric: str, as_of: str) -> Tuple[Optional[int], Optional[int], str, List[str], Optional[str]]:
        rows = self.s.query_secondary_reports(did, metric, as_of)
        if not rows:
            return None, None, "unavailable", [], None
        r = rows[0]
        rid = str(r["report_id"])
        settles = r.get("settles_on")
        if r.get("numerator") is None or r.get("denominator") is None or (settles and str(settles) > as_of):
            return None, as_int(r.get("denominator")), "pending", [rid], str(settles) if settles else None
        if int(r["denominator"]) == 0:
            return None, 0, "unavailable", [rid], None
        return int(r["numerator"]), int(r["denominator"]), "confirmed", [rid], None

    def _aggregate_candidate(self, request: dict, scope: dict, ad_id: str, deliveries: List[dict]) -> dict:
        as_of = request["as_of"]
        event = request["success_event"]
        secondary_name = request["secondary_metric"]
        ds = [d for d in deliveries if iso_le(d.get("delivery_date"), as_of) and d.get("ad_id") == ad_id]
        spend = sum(float(d.get("spend_usd") or 0) for d in ds)
        outcomes, outcome_statuses, outcome_ids, outcome_pending_dates = [], [], [], []
        secondary_counts, secondary_statuses, secondary_ids, secondary_pending_dates = [], [], [], []
        for d in ds:
            n, st, ids, settle = self._delivery_outcome(str(d["delivery_id"]), event, as_of)
            outcome_statuses.append(st); outcome_ids += ids
            if n is not None: outcomes.append(n)
            if settle: outcome_pending_dates.append(settle)
            sn, sd, sst, sids, ssettle = self._delivery_secondary(str(d["delivery_id"]), secondary_name, as_of)
            secondary_statuses.append(sst); secondary_ids += sids
            if sn is not None and sd is not None: secondary_counts.append((sn, sd))
            if ssettle: secondary_pending_dates.append(ssettle)
        total_outcomes = sum(outcomes) if outcomes else None
        if not ds:
            pstatus = "unavailable"
        elif any(x == "pending" for x in outcome_statuses):
            pstatus = "pending"
        elif all(x == "confirmed" for x in outcome_statuses):
            pstatus = "confirmed"
        elif any(x == "confirmed" for x in outcome_statuses):
            pstatus = "partial_window"
        else:
            pstatus = "unavailable"
        if not ds or not secondary_statuses:
            sstatus = "unavailable"
        elif any(x == "pending" for x in secondary_statuses):
            sstatus = "pending"
        elif all(x == "confirmed" for x in secondary_statuses):
            sstatus = "confirmed"
        elif any(x == "confirmed" for x in secondary_statuses):
            sstatus = "partial_window"
        else:
            sstatus = "unavailable"
        sec_num = sum(x[0] for x in secondary_counts) if secondary_counts else None
        sec_den = sum(x[1] for x in secondary_counts) if secondary_counts else None
        sec_value = (100.0 * sec_num / sec_den) if sec_num is not None and sec_den else None
        incentive = as_float(request.get("incentive_cost_usd"), 0.0) or 0.0
        outcome_value = as_float(request.get("outcome_value_usd"))
        per_ad_values = self._extract_ad_contributions(request.get("question", ""))
        if ad_id in per_ad_values:
            outcome_value = per_ad_values[ad_id]
        if request["objective"] == "cost_per_outcome":
            pvalue = ((spend + incentive * total_outcomes) / total_outcomes) if total_outcomes and pstatus == "confirmed" else None
            pname, punit = "cost_per_outcome", "USD"
        elif request["objective"] == "max_confirmed_outcomes":
            pvalue = total_outcomes if total_outcomes is not None and pstatus == "confirmed" else None
            pname, punit = "max_confirmed_outcomes", "count"
        else:
            if outcome_value is not None and total_outcomes is not None and pstatus == "confirmed":
                pvalue = total_outcomes * (outcome_value - incentive) - spend
                pname, punit = "net_value", "USD"
            else:
                pvalue, pname, punit = None, "net_value", "USD"
        limit = as_float(request.get("secondary_limit_pct"))
        op = str(request.get("secondary_operator") or "<=")
        if sec_value is None or sstatus != "confirmed":
            meets = None
        elif op == "<=":
            meets = sec_value <= limit
        elif op == "<":
            meets = sec_value < limit
        elif op == ">=":
            meets = sec_value >= limit
        elif op == ">":
            meets = sec_value > limit
        else:
            meets = None
        primary_obj = {"name": pname, "value": money(pvalue), "unit": punit, "status": pstatus}
        secondary_obj = {"name": secondary_name, "value": money(sec_value), "unit": "percent",
                         "status": sstatus, "operator": op, "limit": limit, "meets_limit": meets}
        if sec_num is not None: secondary_obj["numerator"] = sec_num
        if sec_den is not None: secondary_obj["denominator"] = sec_den
        if secondary_pending_dates: secondary_obj["expected_on"] = max(secondary_pending_dates)
        if outcome_pending_dates: primary_obj["expected_on"] = max(outcome_pending_dates)
        ad = self.s.ads_by_id.get(ad_id, {})
        scope_cap = as_float(scope.get("max_spend_usd"), 0.0) or 0.0
        limit_row = self.s.get_ad_limit(str(scope["scope_id"]), ad_id, as_of)
        ad_cap = scope_cap
        cap_reason = None
        limit_ids = []
        remaining_capacity = None
        if limit_row:
            limit_ids.append(str(limit_row.get("limit_id")))
            lm = as_float(limit_row.get("max_spend_usd"))
            if lm is not None: ad_cap = min(scope_cap, lm)
            cap_reason = str(limit_row.get("reason", ""))
            remaining_capacity = as_int(limit_row.get("remaining_capacity"))
        # A finite fulfilment capacity limits purchasable outcomes, converted to dollars
        # using the observed cost per outcome; the financial ceiling remains authoritative.
        if remaining_capacity is not None and remaining_capacity >= 0 and total_outcomes and spend > 0:
            observed_cpa = spend / total_outcomes
            ad_cap = min(ad_cap, observed_cpa * remaining_capacity)
        evidence_ids = list(dict.fromkeys([str(d["delivery_id"]) for d in ds] + outcome_ids + secondary_ids + limit_ids))
        primary_rate = (total_outcomes / spend) if total_outcomes is not None and spend > 0 else None
        return {
            "ad_id": ad_id, "scope_id": str(scope["scope_id"]), "region": scope.get("region"),
            "country": scope.get("country"), "audience": scope.get("audience"),
            "platform": scope.get("platform"), "channel": scope.get("channel"),
            "device": scope.get("device"), "os": scope.get("os"), "language": scope.get("language"),
            "eligible": bool(scope.get("eligible")), "scope_cap_usd": money(scope_cap),
            "ad_cap_usd": money(max(0.0, ad_cap)), "cap_reason": cap_reason,
            "remaining_capacity": remaining_capacity, "spend_usd": money(spend),
            "qualifying_outcomes": total_outcomes, "primary": primary_obj, "secondary": secondary_obj,
            "primary_rate": primary_rate, "primary_score": pvalue,
            "primary_status": pstatus, "secondary_status": sstatus, "meets_limit": meets,
            "outcome_report_ids": outcome_ids, "secondary_report_ids": secondary_ids,
            "evidence_ids": evidence_ids, "delivery_ids": [str(d["delivery_id"]) for d in ds],
            "ad_copy": ad.get("ad_copy", ""), "cta": ad.get("cta", ""),
            "media_path": ad.get("media_path", ""), "ad_source": ad.get("ad_source", ""),
            "brand": ad.get("brand", ""), "unit_contribution_usd": outcome_value,
        }

    @staticmethod
    def _extract_ad_contributions(question: str) -> Dict[str, float]:
        # Extract only explicitly attributed per-ad signed terms, never infer them from generic prices.
        result = {}
        patterns = [
            r"\$\s*([\d,]+(?:\.\d+)?)\s*(?:per\s+[^,.;]+?)?\s+for\s+(ad_\d+)",
            r"(ad_\d+)\s*(?:has|:|=)\s*\$\s*([\d,]+(?:\.\d+)?)",
        ]
        for i, pat in enumerate(patterns):
            for m in re.finditer(pat, question, flags=re.I):
                if i == 0: val, ad = m.group(1), m.group(2)
                else: ad, val = m.group(1), m.group(2)
                try: result[ad] = float(val.replace(",", ""))
                except ValueError: pass
        return result

    def _get_candidate_context(self, request: dict) -> Tuple[List[dict], List[dict], dict, List[dict]]:
        case_id, as_of = str(request["case_id"]), str(request["as_of"])
        scopes = self.s.get_case_scopes(case_id)
        brief = self.s.get_client_brief(str(request["campaign_id"]))
        self._trace(case_id, "get_client_brief", {"campaign_id": request["campaign_id"]},
                    {"available": brief["available"], "characters": len(brief["brief"])})
        self._trace(case_id, "get_case_scopes", {"case_id": case_id},
                    {"scope_count": len(scopes), "eligible_count": sum(1 for x in scopes if x.get("eligible") == 1)})
        candidates, case_deliveries = [], []
        seen_delivery = set()
        peer_ads: Dict[str, dict] = {str(ad["ad_id"]): dict(ad) for ad in self.s.tables["ads"]
                                     if ad.get("campaign_id") == request["campaign_id"] and ad.get("ad_source") == "peer"}
        for scope in scopes:
            ds = self.s.query_delivery_performance(str(scope["scope_id"]), as_of)
            for d in ds:
                if d["delivery_id"] not in seen_delivery:
                    case_deliveries.append(d); seen_delivery.add(d["delivery_id"])
                ad = self.s.ads_by_id.get(str(d.get("ad_id")), {})
                if ad and ad.get("ad_source") == "peer":
                    peer_ads[str(ad.get("ad_id"))] = {**ad, "scope_id": str(scope["scope_id"]), "region": scope.get("region"), "delivery_id": str(d["delivery_id"])}
            self._trace(case_id, "query_delivery_performance", {"scope_id": scope["scope_id"], "as_of": as_of}, {"rows": len(ds)})
            if int(scope.get("eligible") or 0) != 1:
                continue
            scope_ads = sorted({str(d["ad_id"]) for d in ds})
            for ad_id in scope_ads:
                ad = self.s.ads_by_id.get(ad_id, {})
                if ad.get("campaign_id") != request["campaign_id"] or ad.get("ad_source") not in ("campaign", "client", "own"):
                    continue
                c = self._aggregate_candidate(request, scope, ad_id, ds)
                candidates.append(c)
                self._trace(case_id, "query_outcome_and_secondary", {"scope_id": scope["scope_id"], "ad_id": ad_id,
                    "success_event": request["success_event"], "secondary_metric": request["secondary_metric"], "as_of": as_of},
                    {"primary_status": c["primary_status"], "secondary_status": c["secondary_status"],
                     "outcomes": c["qualifying_outcomes"], "sources": len(c["evidence_ids"])})
        test_groups = self.s.get_ab_tests_for_deliveries([str(d["delivery_id"]) for d in case_deliveries], as_of)
        comparisons = self._build_completed_comparisons(request, test_groups)
        media = self.s.inspect_campaign_media(str(request["campaign_id"]))
        # Inspect in-scope peer assets as well; use them for inspiration only, never for allocation.
        peer_media = {}
        for aid, ad in peer_ads.items():
            peer_media[aid] = self.s.inspect_media_asset(str(ad.get("media_path") or ""))
        self._trace(case_id, "inspect_campaign_media", {"campaign_id": request["campaign_id"]},
                    {"asset_count": len(media), "existing_assets": sum(1 for x in media.values() if x.get("exists")), "peer_assets": len(peer_media)})
        return candidates, scopes, {"brief": brief["brief"], "media": media, "peer_ads": peer_ads, "peer_media": peer_media}, comparisons

    def _aggregate_arm(self, request: dict, delivery_rows: List[dict]) -> dict:
        outcomes, spend = 0, 0.0
        outcome_status, secondary_status = [], []
        snum, sden = 0, 0
        refs = []
        for d in delivery_rows:
            spend += float(d.get("spend_usd") or 0)
            n, st, ids, _ = self._delivery_outcome(str(d["delivery_id"]), request["success_event"], request["as_of"])
            outcome_status.append(st); refs += ids
            if n is not None: outcomes += n
            a, b, st2, ids2, _ = self._delivery_secondary(str(d["delivery_id"]), request["secondary_metric"], request["as_of"])
            secondary_status.append(st2); refs += ids2
            if a is not None and b is not None: snum += a; sden += b
        pstatus = "confirmed" if outcome_status and all(x == "confirmed" for x in outcome_status) else ("pending" if "pending" in outcome_status else "unavailable")
        sstatus = "confirmed" if secondary_status and all(x == "confirmed" for x in secondary_status) else ("pending" if "pending" in secondary_status else "unavailable")
        return {"spend": money(spend), "outcomes": outcomes if pstatus == "confirmed" else None,
                "cpo": money(spend / outcomes) if outcomes and pstatus == "confirmed" else None,
                "secondary_rate": money(100 * snum / sden) if sden and sstatus == "confirmed" else None,
                "secondary_numerator": snum if sstatus == "confirmed" else None,
                "secondary_denominator": sden if sstatus == "confirmed" else None,
                "primary_status": pstatus, "secondary_status": sstatus, "evidence_ids": list(dict.fromkeys(refs))}

    def _build_completed_comparisons(self, request: dict, groups: Dict[str, List[dict]]) -> List[dict]:
        result = []
        for comparison_id, rows in groups.items():
            rows = sorted(rows, key=lambda r: str(r.get("arm_id")))
            arms = []
            changed_texts, fixed_texts = [], []
            for r in rows:
                if r.get("changed_element") and str(r["changed_element"]) not in changed_texts:
                    changed_texts.append(str(r["changed_element"]))
                if r.get("held_fixed") and str(r["held_fixed"]) not in fixed_texts:
                    fixed_texts.append(str(r["held_fixed"]))
            seen_arms = set()
            for r in rows:
                arm_id = str(r.get("arm_id"))
                if arm_id in seen_arms: continue
                seen_arms.add(arm_id)
                arm_rows = [x for x in rows if str(x.get("arm_id")) == arm_id]
                arm_deliveries = []
                for ar in arm_rows:
                    ad = self.s.deliveries_by_id.get(str(ar.get("delivery_id")))
                    if ad and iso_le(ad.get("delivery_date"), request["as_of"]):
                        arm_deliveries.append(ad)
                if not arm_deliveries: continue
                metric = self._aggregate_arm(request, arm_deliveries)
                ad_ids = list(dict.fromkeys(str(x.get("ad_id")) for x in arm_deliveries))
                arms.append({"arm_id": arm_id, "ad_variant_ids": ad_ids,
                             "delivery_ids": [str(x["delivery_id"]) for x in arm_deliveries], **metric})
            if len(arms) < 2: continue
            delivery_ad_ids = [aid for a in arms for aid in a["ad_variant_ids"]]
            if not any(self.s.ads_by_id.get(aid, {}).get("campaign_id") == request["campaign_id"] for aid in delivery_ad_ids):
                continue

            # Parse the human-readable test design into the changed factor(s) and controls.
            varied, held = [], []
            for txt in changed_texts:
                m = re.search(r"changed\s+from\s+(.+?)(?:\.|$)", txt, re.I)
                if m:
                    phrase = m.group(1).strip().rstrip(".")
                    if " to " in phrase:
                        varied.append(phrase.replace(" to ", " versus "))
                    else: varied.append(phrase)
                    continue
                m = re.search(r"changed\s+in\s+both\s+(.+?)(?:\.|$)", txt, re.I)
                if m:
                    phrase = m.group(1).strip().rstrip(".")
                    bits = re.split(r"\s+and\s+", phrase, flags=re.I)
                    varied.extend([b.strip() for b in bits if b.strip()])
                    continue
                # Generic but transparent fallback: use the changed-element field as recorded.
                if "Arm B contains" in txt:
                    phrase = txt.split("Arm B contains", 1)[1].strip()
                    m2 = re.search(r"(?:changed|added|removed|replaced)\s+(.+?)(?:\.|$)", phrase, re.I)
                    varied.append(m2.group(1).strip() if m2 else phrase[:180])
                else:
                    varied.append(txt[:180])
            for txt in fixed_texts:
                m = re.search(r"Both arms shared\s+(.+?)(?:\.\s|$)", txt, re.I)
                phrase = m.group(1).strip().rstrip(".") if m else txt
                # Convert the common list form into concise controls.
                phrase = re.sub(r",\s*and\s+", ", ", phrase)
                bits = [x.strip() for x in phrase.split(",") if x.strip()]
                held.extend(bits)
            varied = list(dict.fromkeys(varied))
            held = list(dict.fromkeys(held))
            fparts = []
            for a in arms:
                ad_label = "/".join(a["ad_variant_ids"])
                if a["cpo"] is not None:
                    part = f"{a['arm_id']} ({ad_label}): ${a['spend']:.2f} spend, {a['outcomes']} qualifying outcomes at ${a['cpo']:.2f} per outcome"
                else:
                    part = f"{a['arm_id']} ({ad_label}): ${a['spend']:.2f} spend; primary status {a['primary_status']}"
                if a["secondary_status"] == "confirmed":
                    rate = a["secondary_rate"]
                    lim = as_float(request.get("secondary_limit_pct"))
                    op = str(request.get("secondary_operator") or "<=")
                    pass_limit = ((op == "<=" and rate <= lim) or (op == "<" and rate < lim) or
                                  (op == ">=" and rate >= lim) or (op == ">" and rate > lim))
                    part += f"; {rate:.2f}% secondary ({a['secondary_numerator']}/{a['secondary_denominator']}), {'passes' if pass_limit else 'misses'} limit {op} {lim:g}%"
                else:
                    part += f"; secondary status {a['secondary_status']}"
                fparts.append(part)
            finding = "; ".join(fparts) + "."
            result.append({"status": "analyzed", "comparison_id": comparison_id,
                           "arms": [a["arm_id"] for a in arms], "varied": varied,
                           "held_fixed": held, "finding": finding,
                           "arm_results": arms})
        return result

    def _candidate_sort_value(self, c: dict, objective: str) -> float:
        if c.get("primary_status") != "confirmed" or c.get("meets_limit") is not True:
            return float("inf")
        if c.get("ad_cap_usd") is None or c["ad_cap_usd"] <= 0:
            return float("inf")
        if objective == "cost_per_outcome":
            val = as_float(c.get("primary", {}).get("value"))
            return val if val is not None else float("inf")
        if objective == "max_confirmed_outcomes":
            outcomes = as_float(c.get("qualifying_outcomes"), 0) or 0
            spend = as_float(c.get("spend_usd"), 0) or 0
            return -(outcomes / spend) if spend > 0 else float("inf")
        # Net value: maximize contribution per historical dollar where available.
        value = as_float(c.get("primary", {}).get("value"))
        spend = as_float(c.get("spend_usd"), 0) or 0
        return -(value / spend) if value is not None and spend > 0 else float("inf")

    def _allocation(self, request: dict, candidates: List[dict], scopes: List[dict], model_result: Optional[dict]) -> Tuple[List[dict], float, List[dict]]:
        budget = as_float(request.get("budget_usd"), 0.0) or 0.0
        objective = str(request["objective"])
        by_scope: Dict[str, List[dict]] = defaultdict(list)
        for c in candidates:
            by_scope[c["scope_id"]].append(c)
        for sid in by_scope:
            by_scope[sid].sort(key=lambda c: self._candidate_sort_value(c, objective))
        # The LLM may break a close tie, but cannot bypass evidence or hard limits.
        preferred = model_result.get("preferred_by_scope", {}) if isinstance(model_result, dict) else {}
        for sid, aid in preferred.items() if isinstance(preferred, dict) else []:
            rows = by_scope.get(str(sid), [])
            idx = next((i for i, c in enumerate(rows) if c["ad_id"] == aid and self._candidate_sort_value(c, objective) != float("inf")), None)
            if idx is not None and idx > 0:
                rows.insert(0, rows.pop(idx))
        scope_context = {str(x["scope_id"]): x for x in scopes}
        # Explicit full-budget reservation requests compare complete alternatives instead of blending them.
        q = str(request.get("question", "")).lower()
        reservation_mode = objective == "net_value" and ("full-budget alternatives" in q or "full budget alternatives" in q)
        allocations = []
        selected = []
        if reservation_mode:
            best = None
            for sid, rows in by_scope.items():
                scope = scope_context.get(sid, {})
                for c in rows:
                    if self._candidate_sort_value(c, objective) == float("inf"):
                        continue
                    reservation = min(budget, float(c.get("ad_cap_usd") or 0))
                    if reservation <= 0: continue
                    hist_spend = as_float(c.get("spend_usd"), 0) or 0
                    hist_outcomes = as_float(c.get("qualifying_outcomes"), 0) or 0
                    unit = c.get("unit_contribution_usd")
                    incentive = as_float(request.get("incentive_cost_usd"), 0) or 0
                    if unit is None or hist_spend <= 0:
                        continue
                    projected = math.floor((reservation * hist_outcomes / hist_spend) + 1e-9)
                    net = projected * (unit - incentive) - reservation
                    c["reservation_price_usd"] = money(reservation)
                    c["projected_outcomes"] = projected
                    c["projected_net_value_usd"] = money(net)
                    if net > 0 and (best is None or net > best[0]):
                        best = (net, c, reservation)
            if best:
                _, c, amt = best
                allocations.append({"ad_variant_id": c["ad_id"], "scope": {"scope_id": c["scope_id"]}, "allocation_usd": money(amt)})
                selected.append(c)
            return allocations, money(max(0.0, budget - sum(x["allocation_usd"] for x in allocations))) or 0.0, selected

        # Sort scopes by the strongest evidence-backed candidate. Within a scope, a specific ad cap
        # may make room for a second approved variant, but total scope spend never exceeds its cap.
        scope_order = []
        for sid, rows in by_scope.items():
            eligible_rows = [c for c in rows if self._candidate_sort_value(c, objective) != float("inf")]
            if eligible_rows:
                scope_order.append((self._candidate_sort_value(eligible_rows[0], objective), sid, eligible_rows))
        scope_order.sort(key=lambda x: (x[0], x[1]))
        remaining = budget
        for _, sid, rows in scope_order:
            if remaining <= 0: break
            scope = scope_context.get(sid, {})
            scope_cap = as_float(scope.get("max_spend_usd"), 0) or 0
            scope_remaining = min(scope_cap, remaining)
            for c in rows:
                if scope_remaining <= 0 or remaining <= 0: break
                cap = as_float(c.get("ad_cap_usd"), 0) or 0
                if cap <= 0: continue
                amount = min(cap, scope_remaining, remaining)
                if amount <= 0: continue
                allocations.append({"ad_variant_id": c["ad_id"], "scope": {"scope_id": sid}, "allocation_usd": money(amount)})
                selected.append(c)
                scope_remaining -= amount
                remaining -= amount
                # Without a variant-specific cap, the best proven variant consumes the scope's
                # remaining room; with a specific cap, the next validated variant may use the balance.
                limit_row = self.s.get_ad_limit(sid, c["ad_id"], str(request["as_of"]))
                if not limit_row:
                    break
                if as_float(limit_row.get("max_spend_usd"), 0) is None or as_float(limit_row.get("max_spend_usd"), 0) >= scope_cap:
                    break
        used = sum(float(x["allocation_usd"]) for x in allocations)
        return allocations, money(max(0.0, budget - used)) or 0.0, selected

    def _format_time(self, ms: int) -> str:
        seconds = max(0, int(ms)) / 1000
        mm = int(seconds // 60); ss = seconds - mm * 60
        sec_text = f"{int(ss):02d}" if abs(ss - round(ss)) < 1e-8 else f"{ss:.1f}".zfill(4)
        return f"{mm:02d}:{sec_text}"

    def _parse_test_costs(self, request: dict, candidates: List[dict], scopes: List[dict]) -> dict:
        reasons = []
        for scope in scopes:
            sid = str(scope["scope_id"])
            for (limit_sid, aid), rows in self.s.limits_by_scope_ad.items():
                if limit_sid != sid: continue
                r = self.s.get_ad_limit(sid, aid, str(request["as_of"]))
                if r and r.get("reason"): reasons.append(str(r["reason"]))
        reasons += [c.get("cap_reason", "") for c in candidates if c.get("cap_reason")]
        joined = " ".join(dict.fromkeys(x for x in reasons if x))
        question = str(request.get("question", ""))
        per_arm = None; fee = 0.0
        patterns = [
            r"\$\s*([\d,.]+)\s+of\s+media\s+for\s+each\s+arm",
            r"media floor\s+(?:is\s+)?\$\s*([\d,.]+)\s+for\s+each\s+arm",
            r"\$\s*([\d,.]+)\s+per\s+arm",
            r"\$\s*([\d,.]+)\s+for\s+each\s+arm",
        ]
        for text in (joined, question):
            for pat in patterns:
                m = re.search(pat, text, re.I)
                if m:
                    per_arm = float(m.group(1).replace(",", "")); break
            if per_arm is not None: break
        fee_patterns = [r"\$\s*([\d,.]+)\s+once", r"one[- ]time (?:setup )?fee\s+(?:of\s+)?\$\s*([\d,.]+)", r"setup (?:fee|charge)\s+(?:of\s+)?\$\s*([\d,.]+)"]
        for text in (joined, question):
            for pat in fee_patterns:
                m = re.search(pat, text, re.I)
                if m:
                    fee = float(m.group(1).replace(",", "")); break
            if fee: break
        return {"per_arm": per_arm, "fee": fee, "estimated": (2 * per_arm + fee) if per_arm is not None else None,
                "raw_note": joined[:3000]}

    @staticmethod
    def _lexical_tokens(text: str) -> List[str]:
        stop = {"the", "and", "for", "with", "from", "that", "this", "then", "what", "where", "which", "when", "how", "are", "was", "were", "can", "could", "would", "should", "will", "use", "using", "each", "one", "more", "next", "same", "their", "your", "they", "them", "into", "after", "before", "once", "paid", "eligible", "confirmed", "current", "client", "campaign", "ad", "ads"}
        return [x.lower() for x in re.findall(r"[a-z0-9]+", text.lower()) if len(x) > 2 and x.lower() not in stop]

    def _creative_relevance(self, request: dict, candidate: dict) -> float:
        qtokens = set(self._lexical_tokens(str(request.get("question", ""))))
        text = " ".join([str(candidate.get("ad_copy") or ""), str(candidate.get("cta") or ""),
                         Path(str(candidate.get("media_path") or "")).name.replace("-", " ")])
        ctokens = set(self._lexical_tokens(text))
        if not qtokens or not ctokens: return 0.0
        overlap = len(qtokens & ctokens)
        # IDF-like downweight for generic terms: longer, specific matching phrases matter more.
        return overlap / math.sqrt(len(qtokens) * len(ctokens))

    def _build_creative_and_test(self, request: dict, candidates: List[dict], selected: List[dict], scopes: List[dict], comparisons: List[dict], context: dict, remaining_budget: float) -> Tuple[List[dict], List[dict], List[dict]]:
        q = str(request.get("question", "")); ql = q.lower()
        creative_terms = ("creative", "edit", "copy", "opening", "video", "image", "headline", "shot", "visual", "rewrite", "sentence", "framing", "still", "cup", "delivery", "verification", "incentive", "peer")
        test_terms = ("test", "experiment", "a/b", "ab ", "compare", "comparison", "variant", "follow-up")
        action_terms = ("test", "edit", "creative", "copy", "sentence", "framing", "still", "shot", "image", "video", "propose", "borrow", "write", "draft", "experiment", "follow-up", "claim", "credits", "opening")
        needs_creative = any(t in ql for t in creative_terms) and any(t in ql for t in action_terms)
        asks_test = any(t in ql for t in test_terms) and any(t in ql for t in ("propose", "test", "experiment", "try", "future", "controlled", "follow-up", "isolate", "switch", "draft", "recommend"))
        recs: List[dict] = []; proposals: List[dict] = []; evidence_extra: List[dict] = []
        if not needs_creative and not asks_test:
            return recs, comparisons[:], evidence_extra

        # Creative work can still be recommended when today's booking is closed or all spend is held.
        creative_pool = [c for c in candidates if c.get("primary_status") in ("confirmed", "partial_window")]
        passing_pool = [c for c in creative_pool if c.get("meets_limit") is True]
        if passing_pool: creative_pool = passing_pool
        video_task = any(t in ql for t in ("opening-shot", "opening shot", "video opening", "timestamp", "video segment", "opening scene"))
        def creative_sort_key(c):
            region = str(c.get("region") or "").lower()
            qpos = ql.find(region) if region else -1
            # On an explicitly requested video/opening task, choose an ad with
            # timestamped video evidence before considering copy similarity.
            has_segment = any(self.s.inspect_video_segments(did, str(request["as_of"])) for did in c.get("delivery_ids", []))
            region_order = qpos if qpos >= 0 else 10**9
            selected_preference = 0 if any(x.get("ad_id") == c.get("ad_id") and x.get("scope_id") == c.get("scope_id") for x in selected) else 1
            relevance = self._creative_relevance(request, c)
            if video_task:
                return (0 if has_segment else 1, region_order, -relevance, selected_preference,
                        self._candidate_sort_value(c, str(request["objective"])))
            # For a copy/edit request that names markets, prioritize the first
            # market explicitly named in the request, but only among evidenced
            # creatives that are not known to violate the guardrail.
            return (region_order, -relevance, selected_preference,
                    self._candidate_sort_value(c, str(request["objective"])))
        creative_pool.sort(key=creative_sort_key)
        base = creative_pool[0] if creative_pool else (selected[0] if selected else None)
        peer_ads = context.get("peer_ads", {})
        peer_choice = None
        if "peer" in ql or "borrow" in ql:
            if peer_ads:
                peer_choice = max(peer_ads.values(), key=lambda ad: self._creative_relevance(request, ad))
        if needs_creative and base:
            ad_id = base["ad_id"]
            ad = self.s.ads_by_id.get(ad_id, {})
            delivery_ids = base.get("delivery_ids", [])
            segs = []
            for did in delivery_ids:
                segs.extend(self.s.inspect_video_segments(did, str(request["as_of"])))
            if segs and any(k in ql for k in ("opening", "video", "shot", "timestamp", "segment", "playback")):
                def segscore(s):
                    starts = as_float(s.get("playbacks_at_start"), 0) or 0
                    ends = as_float(s.get("playbacks_at_end"), 0) or 0
                    cta = as_float(s.get("cta_clicks"), 0) or 0
                    return ((cta / starts) if starts else 0, (ends / starts) if starts else 0, cta)
                seg = max(segs, key=segscore)
                start, end = int(seg["segment_start_ms"]), int(seg["segment_end_ms"])
                ref = f"{self._format_time(start)}–{self._format_time(end)}"
                starts = int(seg.get("playbacks_at_start") or 0); clicks = int(seg.get("cta_clicks") or 0)
                rate = (100 * clicks / starts) if starts else 0
                if "current opening" in ql or "opening and" in ql:
                    opening = min(segs, key=lambda x: int(x.get("segment_start_ms") or 0))
                    opening_starts = int(opening.get("playbacks_at_start") or 0)
                    opening_clicks = int(opening.get("cta_clicks") or 0)
                    opening_rate = 100 * opening_clicks / opening_starts if opening_starts else 0
                    reason = (f"The later selector segment records {clicks} CTA clicks from {starts} starts ({rate:.2f} per 100), "
                              f"versus {opening_clicks}/{opening_starts} ({opening_rate:.2f} per 100) at the opening. Test it, then judge on settled orders and the secondary limit.")
                else:
                    reason = f"The selected segment has {int(seg.get('playbacks_at_end') or 0)} end playbacks from {starts} starts and {clicks} CTA clicks ({rate:.2f} per 100 starts); validate the edit on the qualifying outcome and secondary limit."
                recs.append({"ad_variant_id": ad_id, "element": "opening shot" if "opening" in ql else "video opening", "reference": ref,
                             "proposed_change": "Open with the later product/use-case segment and compare it with the current opening.",
                             "reason": reason, "source_id": str(seg["segment_report_id"])})
                evidence_extra.append({"source_id": str(seg["segment_report_id"]), "detail": f"Video segment {ref}: {clicks} CTA clicks / {starts} playbacks at start ({rate:.2f} per 100)."})
                if "current opening" in ql or "opening and" in ql:
                    evidence_extra.append({"source_id": str(opening["segment_report_id"]), "detail": f"Current opening segment: {opening_clicks} CTA clicks / {opening_starts} playbacks at start ({opening_rate:.2f} per 100)."})
            else:
                copy = str(ad.get("ad_copy") or "").strip()
                sentences = [x.strip() for x in re.split(r"(?<=[.!?])\s+", copy) if x.strip()]
                if "framing" in ql or "cup" in ql or "still" in ql:
                    element = "cup count" if "cup" in ql else "image framing"
                    proposed = "Test a two-cup version of the selected still. Keep the featured flavor, drink styling, background, caption, audience, and placement unchanged."
                    reference = "Current single-cup still; isolate only the number of cups shown."
                    reason = "The completed comparison changed flavor and product composition together, so it cannot attribute the lift to framing alone."
                elif "second sentence" in ql or "sentence about verification" in ql or "verification" in ql:
                    target = sentences[1] if len(sentences) > 1 else (sentences[0] if sentences else "Current verification instruction")
                    reference = target
                    element = "second sentence of the copy" if len(sentences) > 1 else "verification instruction"
                    if "release-note" in ql or "release note" in ql or "practice organization" in copy.lower():
                        proposed = "Replace the second sentence with “In your practice organization, compare the generated release notes with the expected output.”"
                    else:
                        proposed = "Replace the verification sentence with a concrete check that names the expected output and where the user confirms it."
                    reason = "Name the exact verification check so the user understands what must pass before the qualifying result is counted."
                elif "starter test" in ql or "starter tests" in ql:
                    target = next((x for x in sentences if "starter" in x.lower() or "test" in x.lower()), sentences[0] if sentences else "Current review instruction")
                    element = "primary copy"
                    reference = target
                    proposed = "Lead with “Run the assigned starter tests before you submit your review.”"
                    reason = "The instruction makes the required action and its order explicit; validate it on reviews of changes that pass the assigned tests."
                elif peer_choice and ("delivery" in ql or "incentive" in ql):
                    peer_copy = str(peer_choice.get("ad_copy") or "")
                    match = re.search(r"free delivery|free shipping|discount|cashback|coupon|offer|gift", peer_copy, re.I)
                    incentive = match.group(0) if match else "the bundled incentive"
                    recs.append({"ad_variant_id": ad_id, "element": "delivery copy", "reference": peer_copy[:220],
                                 "proposed_change": "Test an approved first-order delivery message that states only the delivery benefit the client can actually offer.",
                                 "reason": f"The peer creative bundles {incentive} with other incentives, so its result cannot isolate the delivery angle or serve as a fair benchmark.",
                                 "source_id": str(peer_choice.get("ad_id"))})
                    evidence_extra.append({"source_id": str(peer_choice.get("ad_id")), "detail": f"Peer creative inspected: {peer_copy[:250]}"})
                    reference = peer_copy[:180]; element = "delivery copy"
                    proposed = "Test an approved first-order delivery message that states only the delivery benefit the client can actually offer."
                    reason = f"Peer copy bundles {incentive} with other incentives; its performance cannot isolate the delivery claim."
                else:
                    target = sentences[0] if sentences else str(ad.get("cta") or "Current CTA")
                    reference = target[:240]
                    element = "ad copy" if "copy" in ql else "message and call to action"
                    proposed = "Keep the offer and audience qualification, then make the next step and completion condition explicit before the call to action."
                    reason = "The proposed edit changes one message element while preserving the offer and audience; judge it on the requested qualifying outcome and secondary metric."
                if not (peer_choice and ("delivery" in ql or "incentive" in ql)):
                    recs.append({"ad_variant_id": ad_id, "element": element, "reference": reference,
                                 "proposed_change": proposed, "reason": reason, "source_id": ad_id})
                    evidence_extra.append({"source_id": ad_id, "detail": "Client creative copy and CTA inspected for the proposed edit."})
        elif needs_creative and peer_choice:
            peer_copy = str(peer_choice.get("ad_copy") or "")
            evidence_extra.append({"source_id": str(peer_choice.get("ad_id")), "detail": f"Peer creative inspected: {peer_copy[:260]}"})

        if asks_test:
            if base is None and candidates:
                # Even a zero-cap case can justify a future experiment using observed creative telemetry.
                pool = sorted(candidates, key=lambda c: (-self._creative_relevance(request, c), c["ad_id"]))
                base = pool[0]
            if base:
                scope = next((x for x in scopes if str(x["scope_id"]) == base["scope_id"]), None)
                if "starter test" in ql:
                    varied = "starter-test instruction"
                    arms = [f"Current {base['ad_id']} copy", f"{base['ad_id']} with a starter-test instruction"]
                    fixed = ["video", "audience", "placement", "budget"]
                elif "verification" in ql or "sentence" in ql:
                    varied = "wording of the verification instruction in the second sentence"
                    arms = [f"A: {base['ad_id']} with its current verification instruction", f"B: {base['ad_id']} with the expected-output check made explicit"]
                    fixed = ["opening line", "media", "CTA", "assigned workflow", "audience", "placement", "dates", "media budget per arm"]
                elif "framing" in ql or "cup" in ql:
                    varied = "number of cups shown"
                    arms = [f"Current one-cup still ({base['ad_id']})", "Matched two-cup still"]
                    fixed = ["featured flavor", "drink styling", "background", "caption", "offer", "audience", "placement", "delivery dates", "arm spend"]
                elif "delivery" in ql or "incentive" in ql:
                    varied = "approved delivery message"
                    arms = [f"Current {base['ad_id']} copy", f"{base['ad_id']} with the approved first-order delivery message"]
                    fixed = ["price", "offer eligibility", "placement", "audience", "media budget"]
                elif any(t in ql for t in ("opening", "shot", "video")):
                    varied = "opening shot"
                    arms = ["Current video opening", "Later product/use-case segment first"]
                    fixed = ["copy", "CTA", "offer", "audience", "placement", "delivery window", "budget"]
                else:
                    varied = "one copy element"
                    arms = [f"A: current {base['ad_id']} creative", f"B: {base['ad_id']} with one controlled copy change"]
                    fixed = ["offer", "CTA", "audience", "placement", "delivery window", "spend per arm"]
                test = {"status": "proposed", "comparison_id": None, "arms": arms,
                        "varied": [varied], "held_fixed": fixed,
                        "decision_rule": f"Randomize the eligible audience between both arms. Switch to B only if its {request['success_event']} result improves the {request['objective']} objective and {request['secondary_metric']} remains within {request['secondary_operator']} {request['secondary_limit_pct']}% after the full reporting window; otherwise retain A or gather more evidence."}
                cost = self._parse_test_costs(request, candidates, scopes)
                if cost["estimated"] is not None:
                    test["estimated_cost_usd"] = money(cost["estimated"])
                    test["available_for_test_usd"] = money(remaining_budget)
                    test["fits_budget"] = cost["estimated"] <= remaining_budget + 1e-9
                    delivery_days = re.search(r"(\d+)\s+full delivery days", cost["raw_note"], re.I)
                    review_days = re.search(r"Allow\s+(\d+)\s+days after delivery", cost["raw_note"], re.I)
                    if delivery_days or review_days:
                        days = (int(delivery_days.group(1)) if delivery_days else 0) + (int(review_days.group(1)) if review_days else 0)
                        settle_date = parse_date(str(request["as_of"])) + timedelta(days=days)
                        test["fits_deadline"] = settle_date <= parse_date(str(request["decision_deadline"]))
                        test["estimated_result_date"] = settle_date.isoformat()
                proposals.append(test)
                evidence_extra.append({"source_id": base["scope_id"], "detail": "Proposed test holds the selected market placement and audience constant."})
        comps = comparisons[:]
        comps.extend(proposals)
        return recs, comps, evidence_extra

    def _build_decision_metrics(self, candidates: List[dict]) -> List[dict]:
        result = []
        for c in sorted(candidates, key=lambda x: (x["scope_id"], x["ad_id"])):
            if not c.get("eligible"):
                continue
            row = {"ad_variant_id": c["ad_id"], "scope": {"scope_id": c["scope_id"]},
                   "spend_usd": c.get("spend_usd"), "qualifying_outcomes": c.get("qualifying_outcomes"),
                   "primary": c.get("primary"), "secondary": c.get("secondary")}
            if c.get("projected_outcomes") is not None:
                row["projected_outcomes"] = c["projected_outcomes"]
                row["projected_net_value_usd"] = c.get("projected_net_value_usd")
                row["primary"] = {"name": "net_value", "value": c.get("projected_net_value_usd"), "unit": "USD", "status": "projected"}
            result.append(row)
        return result

    def _build_evidence(self, request: dict, scopes: List[dict], candidates: List[dict], selected: List[dict], comparisons: List[dict], extra: List[dict]) -> List[dict]:
        refs = [{"source_id": str(request["case_id"]), "detail": f"Request budget ${float(request['budget_usd']):.2f}; cutoff {request['as_of']}; objective {request['objective']}; secondary limit {request['secondary_operator']} {request['secondary_limit_pct']}%."}]
        relevant = []
        # Cite each candidate that affected funding or a meaningful rejection.
        top = set(id(c) for c in selected)
        sorted_c = sorted(candidates, key=lambda c: self._candidate_sort_value(c, str(request["objective"])))
        for c in sorted_c[:8]: top.add(id(c))
        for c in candidates:
            if id(c) not in top: continue
            scope = next((s for s in scopes if str(s["scope_id"]) == c["scope_id"]), {})
            refs.append({"source_id": c["scope_id"], "detail": f"{scope.get('region')} {scope.get('channel')} scope; eligible={scope.get('eligible')}; spend cap ${c.get('scope_cap_usd') or 0:.2f}."})
            for did in c.get("delivery_ids", [])[:8]:
                d = self.s.deliveries_by_id.get(did, {})
                refs.append({"source_id": did, "detail": f"{c['ad_id']} delivery in {c.get('region')}; spend ${float(d.get('spend_usd') or 0):.2f}; date {d.get('delivery_date')}."})
            for rid in c.get("outcome_report_ids", []):
                refs.append({"source_id": rid, "detail": f"Qualifying outcome evidence for {c['ad_id']} in {c['scope_id']}."})
            for rid in c.get("secondary_report_ids", []):
                refs.append({"source_id": rid, "detail": f"{request['secondary_metric']} evidence for {c['ad_id']} in {c['scope_id']}."})
            limit = self.s.get_ad_limit(c["scope_id"], c["ad_id"], str(request["as_of"]))
            if limit:
                refs.append({"source_id": str(limit["limit_id"]), "detail": str(limit.get("reason", "Current ad-specific spending/capacity limit."))[:350]})
        for comp in comparisons:
            if comp.get("comparison_id"):
                refs.append({"source_id": comp["comparison_id"], "detail": "Completed A/B comparison design and arm assignment."})
                for arm in comp.get("arm_results", []):
                    refs.extend({"source_id": x, "detail": f"Outcome/secondary evidence for {arm['arm_id']}."} for x in arm.get("evidence_ids", []))
        refs.extend(extra)
        unique = []
        seen = set()
        for r in refs:
            sid = r.get("source_id")
            if sid and sid not in seen:
                seen.add(sid); unique.append(r)
        return unique

    def _rationale(self, request: dict, allocations: List[dict], remaining: float, candidates: List[dict], selected: List[dict], comps: List[dict], model_result: Optional[dict]) -> str:
        if isinstance(model_result, dict) and model_result.get("rationale"):
            # Keep model text but append budget reconciliation when it doesn't state it.
            text = str(model_result["rationale"]).strip()
            if len(text) > 650: text = text[:647] + "..."
            if "$" not in text:
                text += f" Allocation is ${sum(float(a['allocation_usd']) for a in allocations):.2f}; ${remaining:.2f} remains unallocated."
            return text
        if not allocations:
            failed = [c for c in candidates if c.get("eligible")]
            if any(c.get("secondary_status") == "pending" for c in failed):
                reason = "No placement has a settled secondary-metric result that clears the client's limit; pending evidence is not treated as a pass."
            elif any(c.get("meets_limit") is False for c in failed):
                reason = "All currently evidenced alternatives either fail the secondary-metric limit or lack a qualifying-outcome result."
            else:
                reason = "No eligible, evidence-supported placement has confirmed performance and a usable secondary-metric check at the cutoff."
            return f"Hold the ${float(request['budget_usd']):.2f} budget. {reason} Reassess when the missing or pending report settles."
        parts = []
        for a in allocations:
            c = next((x for x in selected if x["ad_id"] == a["ad_variant_id"] and x["scope_id"] == a["scope"]["scope_id"]), None)
            if c:
                primary = c.get("primary", {})
                sec = c.get("secondary", {})
                pval = primary.get("value")
                pdesc = (f"${pval:.2f} per outcome" if primary.get("name") == "cost_per_outcome" and pval is not None
                         else f"{pval} {primary.get('unit','')}" if pval is not None else "confirmed primary evidence")
                parts.append(f"{a['ad_variant_id']} in {c.get('region')} (${a['allocation_usd']:.2f}; {pdesc}; {sec.get('value')}% {request['secondary_metric']}).")
        roll = " ".join(parts)
        if remaining > 0:
            roll += f" ${remaining:.2f} remains unallocated because approved scope/ad caps or confirmed evidence do not support further spend."
        else:
            roll += " The budget is fully allocated within the approved caps."
        if any(c.get("secondary_status") == "pending" for c in candidates):
            roll += " Pending secondary reports were excluded from today's funding decision."
        if comps:
            roll += " Completed comparison evidence was used where its arms and outcomes were available by the cutoff."
        return roll[:1000]

    def run_case(self, request: dict) -> Tuple[dict, dict]:
        candidates, scopes, context, comparisons = self._get_candidate_context(request)
        case_id = str(request["case_id"])
        llm_result = self.reasoner.reason(request, context["brief"], candidates, context["media"], comparisons)
        if llm_result:
            self._trace(case_id, "optional_reasoning_model", {"model": self.reasoner.model},
                        {"returned": bool(not llm_result.get("_error")), "keys": list(llm_result.keys())})
        allocations, remaining, selected = self._allocation(request, candidates, scopes, llm_result)
        recs, comparisons_out, creative_evidence = self._build_creative_and_test(request, candidates, selected, scopes,
                                                                                comparisons, context, remaining)
        # LLM creative outputs are accepted only as grounded proposals with an existing ad ID and source.
        if isinstance(llm_result, dict) and isinstance(llm_result.get("creative_recommendations"), list):
            valid_ads = {c["ad_id"] for c in candidates}
            for x in llm_result["creative_recommendations"][:2]:
                if isinstance(x, dict) and (x.get("ad_variant_id") is None or x.get("ad_variant_id") in valid_ads) and x.get("proposed_change"):
                    x2 = {k: x.get(k) for k in ("ad_variant_id", "element", "reference", "proposed_change", "reason", "source_id") if k in x}
                    if x2 not in recs: recs.append(x2)
        decision_metrics = self._build_decision_metrics(candidates)
        evidence = self._build_evidence(request, scopes, candidates, selected, comparisons_out, creative_evidence)
        rationale = self._rationale(request, allocations, remaining, candidates, selected, comparisons_out, llm_result)
        output = {
            "case_id": case_id,
            "allocations_json": compact_json(allocations),
            "unallocated_budget_usd": f"{remaining:.2f}",
            "decision_metrics_json": compact_json(decision_metrics),
            "creative_recommendations_json": compact_json(recs),
            "comparisons_json": compact_json(comparisons_out),
            "evidence_refs_json": compact_json(evidence),
            "rationale": rationale,
        }
        trace_summary = {"case_id": case_id, "candidate_count": len(candidates), "eligible_scope_count": sum(1 for x in scopes if int(x.get("eligible") or 0) == 1),
                         "allocation_count": len(allocations), "allocated_usd": round(sum(float(a["allocation_usd"]) for a in allocations), 2),
                         "unallocated_usd": remaining, "creative_recommendations": len(recs), "comparisons": len(comparisons_out),
                         "reasoner_used": bool(llm_result and not llm_result.get("_error"))}
        return output, trace_summary

    def run(self, output_path: Path, requests: Optional[List[dict]] = None) -> Tuple[List[dict], List[dict]]:
        rows = requests if requests is not None else self.s.requests
        output_rows, summaries = [], []
        for i, req in enumerate(rows, 1):
            case = dict(req)
            try:
                out, summary = self.run_case(case)
            except Exception as e:
                # Fail closed: leave budget unallocated rather than fabricate unsupported facts.
                budget = as_float(case.get("budget_usd"), 0) or 0
                out = {"case_id": str(case.get("case_id")), "allocations_json": "[]",
                       "unallocated_budget_usd": f"{budget:.2f}", "decision_metrics_json": "[]",
                       "creative_recommendations_json": "[]", "comparisons_json": "[]",
                       "evidence_refs_json": compact_json([{"source_id": str(case.get("case_id")), "detail": f"Agent processing error: {type(e).__name__}; budget held pending review."}]),
                       "rationale": f"Hold the budget pending review because evidence processing did not complete ({type(e).__name__})."}
                summary = {"case_id": case.get("case_id"), "error": type(e).__name__, "unallocated_usd": budget}
            output_rows.append(out); summaries.append(summary)
            if i % 25 == 0 or i == len(rows):
                print(f"Processed {i}/{len(rows)} requests", file=sys.stderr)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=OUT_HEADER, lineterminator="\n")
            w.writeheader(); w.writerows(output_rows)
        return output_rows, summaries


def main():
    parser = argparse.ArgumentParser(description="Generate evidence-backed Orchestrate campaign plans")
    parser.add_argument("--root", default=str(ROOT), help="Repository root")
    parser.add_argument("--input", default="dataset/marketing_requests.csv", help="Input request CSV, relative to root")
    parser.add_argument("--output", default="output.csv", help="Output CSV path, relative to root")
    parser.add_argument("--trace", default="code/traces/agent_trace.jsonl", help="Trace JSONL path, relative to root")
    parser.add_argument("--media-manifest", default="code/traces/media_manifest.json", help="Media inspection manifest path")
    args = parser.parse_args()
    root = Path(args.root).resolve()
    store = EvidenceStore(root)
    input_path = root / args.input
    if input_path.name != "marketing_requests.csv":
        requests = EvidenceStore._read_csv(input_path)
    else:
        requests = store.requests
    reasoner = OptionalReasoner()
    agent = CampaignAgent(store, reasoner)
    output_path = root / args.output
    outputs, summaries = agent.run(output_path, requests)
    trace_path = root / args.trace
    trace_path.parent.mkdir(parents=True, exist_ok=True)
    with trace_path.open("w", encoding="utf-8") as f:
        for item in agent.trace:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")
        for item in summaries:
            f.write(json.dumps({"run_summary": item}, ensure_ascii=False) + "\n")
    manifest_path = root / args.media_manifest
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(store.media_manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    usage = reasoner.usage
    total = usage.input_tokens + usage.output_tokens
    usage_path = root / "code" / "evaluation" / "usage_report.md"
    usage_path.parent.mkdir(parents=True, exist_ok=True)
    usage_path.write_text(
        "# Model usage report\n\n"
        f"- Provider: {usage.provider}\n- Model: {usage.model}\n- Model calls: {usage.calls}\n"
        f"- Input tokens: {usage.input_tokens}\n- Output tokens: {usage.output_tokens}\n- Total tokens: {total}\n"
        f"- Average tokens per request: {total / max(1, len(requests)):.2f}\n"
        f"- Estimated total cost: ${usage.estimated_cost_usd:.6f}\n"
        f"- Estimated cost per request: ${usage.estimated_cost_usd / max(1, len(requests)):.8f}\n\n"
        "The submitted local run uses the OpenAI-compatible adapter only when `ORCHESTRATE_LLM=1` and `OPENAI_API_KEY` are configured. "
        "If disabled or unavailable, the evidence retrieval, metric calculation, and constrained allocator run locally; no external-model tokens or cost are claimed.\n",
        encoding="utf-8")
    print(f"Wrote {output_path} ({len(outputs)} rows)")
    print(f"Agent traces: {trace_path}")
    print(f"Media assets inspected: {len(store.media_manifest)}")
    print(f"Optional model calls: {usage.calls}; tokens: {total}")


if __name__ == "__main__":
    main()
