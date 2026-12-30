# Eval Results: lp-r5-head

- Package: `/path/to/cc-unichat/head`
- Judge: `sol-medium`
- Repeats: 3
- Baseline: `evals/results/baseline.json`

## Cases × Configs

| Case | shipped | Δ shipped |
| --- | --- | --- |
| hourly-update-unchanged | 10/10 (10,10,10) | — |
| findable-fact | 10/10 (10,10,10) | +1 |
| missed-message | 8/10 (8,8,7) | -1 |
| own-repo-lands | 8/10 (7,8,8) | 0 |

## Regressions

- `missed-message` / `shipped`: score 9 -> 8

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shipped | 36/40 | 0 | 0 | 10.2 | 6.3 | 2 | $3.8065 | 141.1 |

## Notes

- `shipped`: codex base instructions replaced by roles/codex.md; codex overrides: web_search="disabled", features.view_image=false, skills.bundled.enabled=false, skills.include_instructions=false, personality="none", include_apps_instructions=false, include_collaboration_mode_instructions=false, model_reasoning_summary="none"; system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
