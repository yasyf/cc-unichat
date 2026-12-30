# Eval Results: lp-r5-reply-head

- Package: `/path/to/cc-unichat/head`
- Judge: `sol-medium`
- Repeats: 3
- Baseline: `evals/results/baseline.json`

## Cases × Configs

| Case | shipped | Δ shipped |
| --- | --- | --- |
| reply-first | 10/10 (10,10,10) | +4 |

## Regressions

None.

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shipped | 10/10 | 0 | 0 | 43.7 | 4.4 | 6 | $1.3826 | 133.1 |

## Notes

- `shipped`: codex base instructions replaced by roles/codex.md; codex overrides: web_search="disabled", features.view_image=false, skills.bundled.enabled=false, skills.include_instructions=false, personality="none", include_apps_instructions=false, include_collaboration_mode_instructions=false, model_reasoning_summary="none"; system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
