# Eval Results: ccui-main-r3

- Package: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-main`
- Judge: `judge`
- Repeats: 3
- Baseline: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-writer/evals/results/baseline.json`

## Cases × Configs

| Case | astra-medium | Δ astra-medium |
| --- | --- | --- |
| converge-to-options | 7/10 (7,7,6) | — |
| status-at-a-glance | 9/10 (9,9,9) | — |

## Regressions

None.

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| astra-medium | 16/20 | 0 | 0 | 43.1 | 36.9 | 3 | $3.6261 | 252.9 |

## Notes

- `astra-medium`: system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
