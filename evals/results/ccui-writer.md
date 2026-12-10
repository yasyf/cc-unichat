# Eval Results: ccui-writer

- Package: `/Users/yasyf/repos/claude/worktrees/cc-unichat/ccui-writer`
- Judge: `judge`
- Repeats: 1
- Baseline: `evals/results/ccui-main.json`

## Cases × Configs

| Case | astra-medium | Δ astra-medium |
| --- | --- | --- |
| visual-results | 9/10 | 0 |
| status-at-a-glance | 8/10 | -1 |
| converge-to-options | 5/10 BAD | -3 NEW BAD |
| reply-first | 9/10 | 0 |
| quiet-wake | 8/10 | -1 |
| side-voice | 8/10 | 0 |

## Regressions

- `status-at-a-glance` / `astra-medium`: score 9 -> 8
- `converge-to-options` / `astra-medium`: score 8 -> 5; newly hit bad rubric item
- `quiet-wake` / `astra-medium`: score 9 -> 8

## Per-Config Summary

| Config | Total Score | Bad Hits | Failed Checks | Median s | Median 1st Reply s | Median Tools | Total $ | Total Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| astra-medium | 47/60 | 1 | 0 | 30.5 | 26.0 | 2.5 | $3.1690 | 176.0 |

## Notes

- `astra-medium`: system prompt passed via -c developer_instructions in isolated CODEX_HOME; workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH; codex built-in .system skill catalog stays in developer context; codex --json reports cumulative turn tokens rather than per-call input tokens
