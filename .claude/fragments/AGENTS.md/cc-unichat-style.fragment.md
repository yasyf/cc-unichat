## Python Style

Target Python 3.13+. Run `uv sync --extra dev` and `uv build`; CI runs `uv run pytest` (ground rule 11).

**Docstrings on the public API only.** User-facing surfaces carry Google-style docstrings. Internal helpers get none. No comments except TODOs, non-obvious workarounds, or disabled code.

**Async-native from day 1.** Anything that touches the network or a child process is `async def` on a native async API. The one exception is the event log: the daemon is its only writer and calls stdlib `sqlite3` inline, since a WAL commit with `synchronous=NORMAL` measured about 10 µs on this Mac and a thread hop would reorder writes. Concurrency and tests run through `anyio`. See STYLEGUIDE.md § Async.

@STYLEGUIDE.md

## General Rules

**Minimal changes.** Fix what a run showed, then stop. Start from what went wrong and where it was seen; every block in the diff should be something that defect needs. When you cannot say which run needs a block, leave it out and name it in your report as seen and not built. A brief or a review that lists further cases (a restart, a retry, a wrong input, a race) describes what its author thought of, not what happened: build the ones a run hit and say which you left. Stewardship, below, tidies and deletes in the lines you touch; it does not widen what the change fixes. Three changes from one day:

- A lane was stopped and two reviews still started a few seconds later. The first candidate cancelled pending starts in the daemon, deduplicated releases, cleaned checkouts, settled claims and reconciled late receipts, with a test for each. What merged (#228) is a launch re-reading its lane's stop just before it starts a process. The other blocks answered sequences no run had produced.
- A Cursor worker's check ran at the default head instead of the commit it pushed. The first candidate validated the agent's branch metadata, matched repositories and reported no push, several branches and ambiguous evidence as distinct errors. What merged (#232) asks the remote for the tip of the branch the agent names and fills the field other workers already fill; with nothing to read it stays empty and the check runs where it did before.
- A local job whose child keeps its output pipe open could hang. No installed run had. The change built for it (#225) replaced a short read loop, introduced a truncation on Linux that needed more code and tests, and was closed. With no run to point at, the right size was a tally line.

**Match surrounding code.** Follow the conventions of the file you're in, then the module.

**No defensive coding.** No fallbacks, shims, or backwards-compat layers; no guards against impossible states. If unused, delete it. Crash on the unexpected.

**Search before writing.** Before creating a helper, query the codebase via `ccx code search` (intent or symbol queries both work). Sibling modules and base classes win over re-implementation.

**Code stewardship.** When you touch a file, fix nearby bugs, style violations, and broken tests; don't wave them off as pre-existing or out of scope. Trivial type-checker noise is the exception (see § Python Style).

**Observe, don't infer.** Inspect actual data — read fixtures, dump objects, run the code — before reasoning from assumption.

**Don't use external failures as an excuse to stop.** API quota, rate-limit, and outage errors rarely block the whole task; trace the catch sites and confirm a failure actually stops you before claiming it does.

**Say what you observed.** Report something as working, fixed, blocked or impossible from what you saw, and say where you saw it: CI's result on the head you pushed, a log line, a row. For a code change in this repo that observation is CI on its pull request (ground rule 11), not a run of your own.

**Demos.** When watching a change work would show its reviewer something the diff and its example cannot, record a demo once the PR is open, never holding the PR for it, and keep the project's live cc-ui demo page current; the `demo` skill says when a video earns its place and where it goes.

**Reproduce before fixing.** When something breaks, isolate the smallest failing case before editing or re-running. Re-running the whole command while changing code between runs hides the root cause; narrow to the one failing call, payload, or test first.

**Research after repeated failure.** After ~2 failed approaches, stop guessing and gather evidence — search the web, read the docs and source — before a third attempt.

**Get a second opinion on a plateau.** On a debugging plateau (2 failed attempts before a 3rd), a non-trivial architectural decision, or algorithmic/security-sensitive code, get an outside check (e.g. `/codex`) before committing to the approach.

**Don't contort code to satisfy a checker.** The type checker and linter serve the code, not the other way around. Don't reshape a data model, widen a type, or bolt on a `cast(...)` / narrowing-only `assert isinstance(...)` / blanket ignore just to silence a diagnostic. If a clean fix isn't obvious, leave the diagnostic — a visible diagnostic is preferable to scar tissue. (Most checker noise isn't worth acting on at all; act only when it flags a real bug.)

**Mechanical linting.** Running `ruff` is fine, and encouraged — the pre-commit hooks (prek: ruff + ty) also auto-format, fix import order, and print whole-project type warnings on every `git commit` (ty never blocks a commit); run `uvx prek install` once to activate them, or `uvx prek run --all-files` to clean everything up-front. Fix what needs human judgment and let the tooling own the mechanical churn. When reviewing code, don't flag mechanical lint violations (line length, whitespace, import order, trailing commas).

**Testing.** The suite lives in `tests/` and CI grades it (ground rule 11). A change carries the test that fails without it and passes with it, written as the sequence the run showed. A test per case a brief or reviewer listed, a repeat of the same test, or coverage of behaviour the change did not alter costs lines, slows CI and has to be rewritten the next time that function changes. The first head of the checkout change (#223) arrived with three tests whose names repeated its brief's list; the head that merged had a single test covering the two behaviours the change added. When you touch a test file, cut the tests that no longer fail without the code they name. Assert specific values on decisions and state transitions, not wiring. The log is tested against a real SQLite file, never a mock.

**Writing docs.** When writing or revising docs, a README, a tutorial, a how-to, or reference, use the `writing-docs` skill (Diataxis modes, voice rules, and runnable code-sample rules) and run `slop-cop check <file> --lang=markdown` before you finish.
