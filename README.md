# AI Campaign Decision Agent

A Python agent that recommends which ads to fund, where to run them and how much budget to hold back. Built for [Are the Campaigns Working?](https://github.com/interviewstreet/hackerrank-orchestrate-december26/blob/main/problem_statement.md), the December 2026 HackerRank Orchestrate challenge.

The agent uses campaign briefs, SQLite reports and local media across 30 campaigns. It runs locally with Python 3.10+ and needs no API key by default.

## Example decision

For `case_37`, the client had **$130** available. The agent recommended two placements for `ad_98`.

| Market | Cost per outcome | Seven-day uninstall rate | Recommended spend |
| --- | ---: | ---: | ---: |
| Colorado | $6.79 | 7.91% | $65 |
| Texas | $20.19 | 6.25% | $35 |

The agent held back **$30** because the available evidence and spending limits supported only $100 in additional spend. The output includes the decision rationale and references to the records behind it.

## How it works

1. **Retrieve evidence.** For each request, the agent reads the campaign brief and uses the decision date (`as_of`) to exclude later performance reports.
2. **Check eligibility.** A placement needs a confirmed primary result and a confirmed secondary metric within the client's limit. For example, a low cost per order alone cannot justify spending if the return rate is still unknown.
3. **Allocate the budget.** The agent ranks eligible placements against the client's objective, applies placement and ad spending caps, and records any unallocated balance.
4. **Review creative options.** Where relevant, the agent uses completed A/B comparisons, ad copy and video engagement data to recommend an edit or propose a test.
5. **Validate the plan.** The evaluator checks case coverage, JSON structure, eligibility, evidence references, spending limits and budget totals.

## Quick start

Download the [official starter ZIP](https://github.com/interviewstreet/hackerrank-orchestrate-december26/archive/44cc3a7d4938176de59dc28420d9ce95839f380a.zip). Extract it and copy only the `dataset` folder into this repository alongside `code` and `README.md`. Keep this repository's solution code. Skip this step if `dataset/marketing_requests.csv` and the rest of the dataset are already present.

Open a terminal in the repository root. Run the agent first, then the evaluator.

```bash
python code/main.py
python code/evaluation/main.py
```

On Windows, use `py` if `python` is unavailable. Each run replaces the previously generated files.

| Generated file | Contents |
| --- | --- |
| `output.csv` | One plan per request, including allocations, comparisons, recommendations and supporting evidence |
| `code/evaluation/evaluation.md` | Summary and per-case verdicts |
| `code/evaluation/usage_report.md` | Model calls, tokens and estimated cost |
| `code/traces/agent_trace.jsonl` | Retrieval steps and case summaries |
| `code/traces/media_manifest.json` | Local media inspection results |

## Local evaluation

On 18 December 2026, the project evaluator checked the original submission and a fresh run against the [official dataset](https://github.com/interviewstreet/hackerrank-orchestrate-december26/tree/44cc3a7d4938176de59dc28420d9ce95839f380a/dataset).

| Check | Result for each run |
| --- | ---: |
| Cases passing local checks | 500 / 500 |
| Allocations checked | 517 |
| Missing or duplicate case IDs | 0 |
| Cases with the entire budget held back | 62 |

All 517 allocations matched the original submission. Six cases differed only in the ordering of lists within the comparison field. The rerun used no language model calls. OpenCV was unavailable, so the rerun skipped optional video frame sampling.

The evaluator shares candidate selection logic with the agent. These results show consistency with local checks. They do not establish that every decision is optimal or represent HackerRank's leaderboard score.

## Optional features

**Media inspection.** Install Pillow for image statistics and OpenCV for video metadata and sampled frames before running the agent.

```bash
python -m pip install -r code/requirements.txt
```

**Language model assistance.** To rank eligible candidates and draft suggestions, set `ORCHESTRATE_LLM=1` and `OPENAI_API_KEY` in your environment. The default model is `gpt-4.1-mini`. Override it with `ORCHESTRATE_MODEL`. This mode sends selected inputs to the configured provider and may incur charges. The allocator rechecks proposed choices against local constraints. Keep credentials out of Git.

## Source files

- [Campaign agent](code/main.py) implements retrieval, comparisons, budget allocation and optional model assistance.
- [Evaluator](code/evaluation/main.py) checks generated plans and writes the evaluation report.
- [Optional dependencies](code/requirements.txt) enable additional media inspection.
