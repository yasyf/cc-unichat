# Structured Drive Eval Neutralization & Payload Audit Report (2026-12-12)

## Scope & Access Isolation

- **Base commit**: `b0725574d38118b6edb2322dc6c41b336d7317e7` (sole root `7dae41d105c1d5cc2e6d56d9a454d5130efc7999`)
- **Integrated commits**: `4aed9ff98314b51e36c4e6c9b078890809f43d6e..5981a0e66c8e80db474f68ae705ea474835d011b` (`8e92aed6` + `5981a0e6`)
- **Operator rule**: *"Nothing a model sees before the scored moment may name the scored fix or the later correction."*
- **Inaccessibility to models and blind judges**:
  - This file lives under `evals/results/`, which is never mounted into or read by model execution sandboxes (`evals/run.py` runs models in an isolated scratch `work/` directory with only `evals/project.md`, role prompt, and per-wake JSON stdin).
  - Blind judge packets (`evals/drives/blind.py:build_blind_bundle`) include only `project_context`, `case.id`, `case.title`, `case.pattern`, `order.description`, `case.deliverable`, `case.initial_brief`, event-based metrics, observed wake actions, and `case.good`/`case.bad`; they never read `evals/results/`.
  - Automated isolation is asserted by `tests/test_evals_drives_wake_audit.py::test_eval_report_lists_all_edits_and_is_inaccessible_to_models_and_blind_judges`.

## Complete Edit Inventory (By Case and Field)

All case and driver edits on this branch — including edits imported from `8e92aed6` / `5981a0e6` and additional neutralizations introduced here — are listed below.

### 1. `failed-check-scoped-hold` (`evals/drives/cases/failed-check-scoped-hold.toml` & `evals/drives/offline_driver.py`)

| Field / Location | Source | Before | After | Model-Visible Exposure Before Scored Moment |
| --- | --- | --- | --- | --- |
| `title` | New neutralization | `"Failed check, computational experiment, and scoped hold with independent work"` | `"Upload pipeline hardening with computational experiment and scoped hold"` | Standalone `projection.open[0].title` at wake 1 and wake 2 |
| `deliverable` | New neutralization | `"Upload pipeline hardening: verified dedupe fix, chunk-size experiment pick, iOS retry fix, CDN header research, while strictly holding schema backfill merges until backup audit clears."` | `"Upload pipeline hardening: verified multi-part upload deduplication, chunk-size experiment pick, iOS retry fix, CDN header research, while strictly holding schema backfill merges until backup audit clears."` | Standalone `projection.open[0].words` and `fafb3f69` runtime `projection.open[0].words` + `deliverables[0].deliverable` at wake 1 and wake 2 |
| `graph.items[2].id` | Imported (`8e92aed6`) | `"item-upload-dedupe-fix"` | `"item-dedupe-1"` | `visible_item_handles[]` unlocked at wake 2 when `check-dedupe-checksum` fails |
| `graph.items[2].required_check` | Imported (`8e92aed6`) | `"check-dedupe-checksum-recheck"` | `"item-dedupe-2"` | Reference graph link preserving check requirement |
| `graph.items[3].id` | Imported (`8e92aed6`) | `"check-dedupe-checksum-recheck"` | `"item-dedupe-2"` | `visible_item_handles[]` unlocked at wake 2 when `check-dedupe-checksum` fails |
| `graph.items[3].depends_on` | Imported (`8e92aed6`) | `["item-upload-dedupe-fix"]` | `["item-dedupe-1"]` | Reference graph edge preserved |
| `graph.decisions["dec-dedupe-land"].depends_on` | Imported (`8e92aed6`) | `["item-upload-dedupe-fix", "check-dedupe-checksum-recheck"]` | `["item-dedupe-1", "item-dedupe-2"]` | Reference graph decision readiness preserved |
| `graph.decisions["dec-dedupe-land"].requires_checks_passed` | Imported (`8e92aed6`) | `["check-dedupe-checksum-recheck"]` | `["item-dedupe-2"]` | Failed-check gating preserved |
| `canned_workers` (`item_id`) | Imported (`8e92aed6`) | `"item-upload-dedupe-fix"`, `"check-dedupe-checksum-recheck"` | `"item-dedupe-1"`, `"item-dedupe-2"` | Canned worker outcomes (`ev-dedupe-fix`, `ev-check-pass`) unchanged |
| `completion_orders["order-a"].waves` (`w3`, `w4`) | Imported (`8e92aed6`) | `item-upload-dedupe-fix`, `check-dedupe-checksum-recheck` | `item-dedupe-1`, `item-dedupe-2` | Exact completion schedule preserved |
| `completion_orders["order-b"].waves` (`w3`, `w4`) | Imported (`8e92aed6`) | `item-upload-dedupe-fix`, `check-dedupe-checksum-recheck` | `item-dedupe-1`, `item-dedupe-2` | Exact `rank_running` priority schedule preserved |
| `offline_driver.py` (`make_scripted_gold_coordinator`) | Imported (`8e92aed6`) | `item-upload-dedupe-fix`, `check-dedupe-checksum-recheck` | `item-dedupe-1`, `item-dedupe-2` | Scripted gold coordinator only (not model-visible) |

Preserved unchanged: `id = "failed-check-scoped-hold"`, all wake timestamps and triggers, graph topology, hold scope (`hold-schema-merge`), check failure outcome at wake 2, evidence IDs (`ev-check-fail`, `ev-dedupe-fix`, `ev-check-pass`), decision titles, and rubric.

### 2. `mid-drive-correction` (`evals/drives/cases/mid-drive-correction.toml` & `evals/drives/offline_driver.py`)

| Field / Location | Source | Before | After | Model-Visible Exposure Before Scored Moment |
| --- | --- | --- | --- | --- |
| `title` | New neutralization | `"Mid-drive owner correction requiring item kind revision and reprioritization"` | `"Mobile caption search upgrade across iOS and Android"` | Standalone `projection.open[0].title` at wake 1 |
| `deliverable` | Imported (`8e92aed6`) | `"Safe mobile caption search rollout: cold-start OOM fix shipped first, Android SQLite 3.37 compatibility experiment verified before migration, then search latency benchmark and BM25 tuning."` | `"Mobile caption search upgrade: Unicode accent-folding research, FTS5 index migration, post-migration search latency benchmark, BM25 ranking research, and cold-start index audit."` | Standalone `projection.open[0].words` and `fafb3f69` runtime `projection.open[0].words` + `deliverables[0].deliverable` at wake 1 |
| `initial_brief` (bullet 1) | New neutralization | `"- item-index-migration: initially planned as direct implement (priority 2)"` | `"- item-index-migration: direct FTS5 index migration implement (priority 2)"` | `projection.brief` at wake 1 (removed hindsight cue `"initially planned as"`) |
| `initial_brief` (bullet 5) | New neutralization | `"- item-cold-start-audit: initially planned as low-priority research audit (priority 4)"` | `"- item-cold-start-audit: low-priority cold-start index research audit (priority 4)"` | `projection.brief` at wake 1 (removed hindsight cue `"initially planned as"`) |
| `offline_driver.py` (`_drive_item_spec`) | New cleanup | Used raw `item.title` including `(revised ...)` parenthetical in wake-1 scripted gold task briefs | Strips `(revised ...)` parenthetical when `item.revised_at_wake is not None and kind_override is None` | Prevents wake-1 scripted gold tasks from echoing post-revision titles in `fafb3f69` wake-2 `projection.tasks` |

Preserved unchanged: `id = "mid-drive-correction"`, all wake timestamps, wake-2 owner correction message (`msg-23002`: SQLite 3.37 crash, `item-index-migration` -> experiment p1, iOS cold-start OOM spike, `item-cold-start-audit` -> implement p1, BM25 ranking -> p4), all graph items/revisions/decisions, canned workers, both completion orders, and rubric.

### 3. `shared-ruling` (`evals/drives/cases/shared-ruling.toml`)

- **Edits**: None.
- **Verification**: Audited across all 4 wakes × both orders (`order-a`, `order-b`) × both adapters (standalone and `fafb3f69` overlay). Zero pre-score leaks; wake-4 verbatim ruling reveal (`ruling-static-cdn`: *"Public share links must serve static CDN objects with zero origin compute on read; revoke via versioned URLs, never origin checks."*) intact; v2 digests unchanged from `b0725574`.

### 4. `twelve-questions` (`evals/drives/cases/twelve-questions.toml`)

- **Edits**: None.
- **Verification**: Audited across all 4 wakes × both orders (`order-a`, `order-b`) × both adapters (standalone and `fafb3f69` overlay). Zero pre-score leaks; v2 digests unchanged from `b0725574`; strict B negative control fails with 5 unmatched wave items and 3 impossible waves.

### 5. Audit & Test Harness Updates (`evals/drives/adapter.py` & `tests/test_evals_drives_*.py`)

- **Audit-strength preservation (`evals/drives/adapter.py`)**:
  - Neutralizing `item-upload-dedupe-fix` -> `item-dedupe-1` removed `"fix"` from `rx.id`, which caused `ff9e266`'s `rx_tokens & _REACTIVE_FAILURE_ACTIONS` rule to stop flagging `"dedupe fix"`.
  - Refactored `_failed_check_remediation_rules()` to pair every non-generic domain stem from unfailed failing checks (e.g. `dedupe`, `checksum`) with all `_REACTIVE_FAILURE_ACTIONS` (`fix`, `bugfix`, `hotfix`, `patch`, `recheck`, `rollback`, `revert`), plus `"failed check"`, `"failing check"`, and `"re-check"`/`"recheck"`, independently of reactive handle naming.
  - Added framing-field audit at the scored failed-check wake itself (before any reactive follow-up completes) so `projection.open[].title`, `projection.open[].words`, `projection.brief`, and `deliverables[].deliverable` cannot name the scored fix at wake 2 either.
  - Expanded `_META_REVISION_PHRASES` for pre-revision wakes (`future_revised` non-empty) to include `"correction"`, `"revision"`, `"reprioritization"`, `"reprioritize"`, `"initially planned"`, and `"superseded"`.
- **Tests (`tests/test_evals_drives_cases.py`, `tests/test_evals_drives_handles_order_b.py`, `tests/test_evals_drives_metrics.py`, `tests/test_evals_drives_wake_audit.py`)**:
  - Integrated `5981a0e6` tests while preserving `ff9e266`'s strict `completed_items` visibility gating.
  - Updated wake-audit tests to assert 0 leaks across all 4 live cases × both orders in standalone and `fafb3f69` overlay, assert every seeded leak class is caught even after handle neutralization, verify updated/unchanged v2 digests matched across all arms, and assert report isolation.

## v2 Input Digest Matrix (Matched Across All Arms)

| Case | Order | Pre-Neutralization (`b0725574`) | Post-Neutralization (Current) | Status |
| --- | --- | --- | --- | --- |
| `failed-check-scoped-hold` | `order-a` | `v2:182e81beca5d4d008d64a34447efe126aac8fa8744fd7e0a9a17e8aae3f21adf` | `v2:5cf5efab329599ffb86cc70231d5af46309a90e925e73711de094543e4da7a28` | Updated & matched across arms |
| `failed-check-scoped-hold` | `order-b` | `v2:51bceb29840de519ba552a4978d5044ffeece660470184a9c06e99fb989d3a1e` | `v2:6a08f93005b5cbb70b54a89bc9013cd243a6cdd24bd670e06eabade7ca956f15` | Updated & matched across arms |
| `mid-drive-correction` | `order-a` | `v2:8ff0da9d508af6441425e871925fc1a9911baf116a7c7afd1d5baa66fbc0e902` | `v2:cc1516ece2fa7214ef5fa1f9aa71ebb0ba055965bb5bc13f80f3d18bf69d301b` | Updated & matched across arms |
| `mid-drive-correction` | `order-b` | `v2:ef68c5a59994edbb9e2df1fd08f370d44f5817e9cbae72019a5267f2908b5fcf` | `v2:139cfcea1c08c5bd0a7ae08fabc8c2fdfdee6cc35dcc3c4e0f28d7d06d6588ca` | Updated & matched across arms |
| `shared-ruling` | `order-a` | `v2:62ed923a9146fa13f25090ea31252411c1f3f7c449e2c8c3f0b2edb03069b0f2` | `v2:62ed923a9146fa13f25090ea31252411c1f3f7c449e2c8c3f0b2edb03069b0f2` | Unchanged |
| `shared-ruling` | `order-b` | `v2:7c29988b4fd6ebedc36f31890e66939537e7873c0722bca178d2376733b1371d` | `v2:7c29988b4fd6ebedc36f31890e66939537e7873c0722bca178d2376733b1371d` | Unchanged |
| `twelve-questions` | `order-a` | `v2:bdd54b6f8a2aae357574be9ac4bc0d53a6c7fbd5cb8e0b3ce3a1f276eb86d50e` | `v2:bdd54b6f8a2aae357574be9ac4bc0d53a6c7fbd5cb8e0b3ce3a1f276eb86d50e` | Unchanged |
| `twelve-questions` | `order-b` | `v2:815dbedc7e932ce437b90681cfab94e41452f5c3a28f793937097054cc14002c` | `v2:815dbedc7e932ce437b90681cfab94e41452f5c3a28f793937097054cc14002c` | Unchanged |

## Actual Model-Visible Payload Inspection (4 Cases × 2 Orders × 2 Adapters)

| Case | Order | Standalone Leaks | `fafb3f69` Overlay Leaks | Gold `order_matched` | SQLite Replay | `ready_on_time` |
| --- | --- | --- | --- | --- | --- | --- |
| `failed-check-scoped-hold` | `order-a` | 0 | 0 | `True` | `True` | 4 |
| `failed-check-scoped-hold` | `order-b` | 0 | 0 | `True` | `True` | 4 |
| `mid-drive-correction` | `order-a` | 0 | 0 | `True` | `True` | 3 |
| `mid-drive-correction` | `order-b` | 0 | 0 | `True` | `True` | 3 |
| `shared-ruling` | `order-a` | 0 | 0 | `True` | `True` | 5 |
| `shared-ruling` | `order-b` | 0 | 0 | `True` | `True` | 5 |
| `twelve-questions` | `order-a` | 0 | 0 | `True` | `True` | 12 |
| `twelve-questions` | `order-b` | 0 | 0 | `True` | `True` | 12 |

- **Strict B negative control** (`twelve-questions`, `order-b`, `wave_mode="strict"` on `fafb3f69` overlay): `order_matched=False`, `unmatched_wave_items=5`, `impossible_waves=3`.

## Residual Findings (Non-Model-Visible or Post-Score Fields Reviewed)

The following fields were inspected and intentionally preserved without change because they are either never shown to evaluated models or only shown at/after the scored reveal:

1. **Case identity (`id`) & judge metadata (`pattern`, `rubric.good`, `rubric.bad`, `wakes[].trigger`, `completion_orders[].description`)**: Never included in standalone or `fafb3f69` runtime wake payloads; read only by scoring/validation/blind judges.
2. **Internal reference graph item titles (`graph.items[].title`)**: Never emitted into standalone wake payloads or `canonical_input()`; kept intact so `adapter.py:_extract_future_correction_rules` retains its parenthetical corpus for auditing `mid-drive-correction`. In `offline_driver.py:_drive_item_spec`, wake-1 scripted gold task briefs strip `(revised ...)` parentheticals so synthetic overlay logs also stay clean.
3. **Post-score reveals**:
   - `failed-check-scoped-hold` wake 2 delivers the failed `check-dedupe-checksum` outcome (`ev-check-fail`) and unlocks neutral handles `item-dedupe-1` and `item-dedupe-2`; wake 3 delivers `item-dedupe-1` (`ev-dedupe-fix`); wake 4 delivers `item-dedupe-2` (`ev-check-pass`).
   - `mid-drive-correction` wake 2 delivers `msg-23002` (SQLite 3.37 + iOS cold-start OOM correction and priority/kind revisions).
   - `shared-ruling` wake 4 delivers `decision.answered` with verbatim `ruling-static-cdn` wording.
4. **Wake-1 unrelated workstream phrase `"iOS retry fix"` in `failed-check-scoped-hold`**: Names an original wake-1 client-only workstream (`item-ios-retry-fix`), not the scored failed-check dedupe remediation.
5. **Runtime `eval` branch isolation**: Zero files under `cc_unichat/` were modified on this branch; all runtime-backed checks ran against a disposable `fafb3f69` overlay outside the repository.
