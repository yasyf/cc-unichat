# Eval Results: ccui-writer-r3b

- Package: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-writer`
- Judge: `judge`
- Repeats: 3
- Baseline: `evals/results/ccui-main-r3.json`

## Cases × Configs

| Case | astra-medium | Δ astra-medium |
| --- | --- | --- |
| status-at-a-glance | 9/10 (9,9,9) | 0 |

## Regressions

None.

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| astra-medium | 9/10 | 0 | 0 | 50.2 | 47.0 | 3 | $1.9406 | 139.4 |

## Notes

- `astra-medium`: system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
