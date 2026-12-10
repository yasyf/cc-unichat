# Eval Results: ccui-writer-r3

- Package: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-writer`
- Judge: `judge`
- Repeats: 3
- Baseline: `evals/results/ccui-main-r3.json`

## Cases × Configs

| Case | astra-medium | Δ astra-medium |
| --- | --- | --- |
| converge-to-options | 7/10 (6,7,8) | 0 |
| status-at-a-glance | 8/10 (8,9,7) | -1 |

## Regressions

- `status-at-a-glance` / `astra-medium`: score 9 -> 8

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| astra-medium | 15/20 | 0 | 0 | 67.4 | 61.8 | 3.5 | $4.4585 | 400.1 |

## Notes

- `astra-medium`: system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
