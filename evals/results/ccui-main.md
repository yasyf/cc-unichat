# Eval Results: ccui-main

- Package: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-main`
- Judge: `judge`
- Repeats: 1
- Baseline: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-writer/evals/results/baseline.json`

## Cases × Configs

| Case | astra-medium | Δ astra-medium |
| --- | --- | --- |
| visual-results | 9/10 | — |
| status-at-a-glance | 9/10 | — |
| converge-to-options | 8/10 | — |
| reply-first | 9/10 | — |
| quiet-wake | 9/10 | — |
| side-voice | 8/10 | — |

## Regressions

None.

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| astra-medium | 52/60 | 0 | 0 | 22.4 | 19.1 | 2 | $3.0198 | 217.5 |

## Notes

- `astra-medium`: system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
