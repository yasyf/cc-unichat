from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

from .model import Effect, Event, Lane, State, Subject, Task
from .reduce import RULES, Result, on

KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
CHECK_FIELDS = frozenset(("produces", "criteria", "checks", "verify"))
KIND_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VERIFY_MODES = frozenset(("verify", "verifier", "judgment", "judge", "review"))
DET_MODES = frozenset(("deterministic", "command", "shell", "script", "schema", "rule"))
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format produces media_type".split())
FORBIDDEN_VERIFIER_KEYS = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs "
    "progress result session brief ledger editorial instructions coordinator_notes notes "
    "events projection rulings lineage open tasks runs deliverables advances pick words".split()
)


def kind_id(lane: str, name: str) -> str:
    return f"kind:{lane}:{name}"


def canonicalize(value: Any) -> Any:
    match value:
        case Mapping():
            return {str(k): canonicalize(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
        case list() | tuple():
            return [canonicalize(v) for v in value]
        case set() | frozenset():
            return sorted(
                (canonicalize(v) for v in value), key=lambda v: json.dumps(v, sort_keys=True, separators=(",", ":"))
            )
        case _:
            return value


def canonical_digest(value: Any) -> str:
    raw = json.dumps(canonicalize(value), sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()[:16]


def field_digests(fields: Mapping[str, Any]) -> dict[str, str]:
    per = {k: canonical_digest(fields.get(k)) for k in KIND_FIELDS}
    return per | {"contract": canonical_digest({k: fields.get(k) for k in CHECK_FIELDS})}


def scrub_verifier(value: Any) -> Any:
    match value:
        case Mapping():
            items = sorted(value.items(), key=lambda kv: str(kv[0]))
            return {str(k): scrub_verifier(v) for k, v in items if str(k) not in FORBIDDEN_VERIFIER_KEYS}
        case list() | tuple():
            return [scrub_verifier(v) for v in value]
        case _:
            return value


def sanitize_artifact(artifact: Any) -> Any:
    if not isinstance(artifact, Mapping):
        return artifact
    kept = {str(k): scrub_verifier(v) for k, v in artifact.items() if str(k) in ARTIFACT_KEYS}
    return kept or scrub_verifier(artifact)


@dataclass(frozen=True, kw_only=True)
class ItemKind(Subject):
    """Per-drive versioned definition of worker, produces, criteria, checks and verify fields."""

    lane: str
    name: str
    revision: int = 1
    fields: Mapping[str, Any] = field(default_factory=dict)
    digests: Mapping[str, str] = field(default_factory=dict)
    changed: tuple[str, ...] = ()
    updated_seq: int = 0
    updated_at: float = 0.0

    @property
    def worker(self) -> Any:
        return self.fields.get("worker")

    @property
    def produces(self) -> Any:
        return self.fields.get("produces")

    @property
    def criteria(self) -> Any:
        return self.fields.get("criteria")

    @property
    def checks(self) -> Any:
        return self.fields.get("checks")

    @property
    def verify(self) -> Any:
        return self.fields.get("verify")


@dataclass(frozen=True)
class CheckSpec:
    """Normalized check definition derived from an item's effective kind contract."""

    id: str
    mode: str
    spec: Mapping[str, Any]
    uses_criteria: bool
    uses_produces: bool = True


@dataclass(frozen=True)
class ResolvedItem:
    """Effective kind fields inherited by an item without copying kind criteria into it."""

    kind: str | None
    lane: str
    revision: int
    fields: Mapping[str, Any]
    inherited: frozenset[str]
    overridden: frozenset[str]
    digests: Mapping[str, str]
    check_specs: tuple[CheckSpec, ...]


@dataclass(frozen=True)
class EvidenceSnapshot:
    """Item evidence record read through the 106051 integration seam."""

    check_id: str
    fingerprint: str
    kind_revision: int = 0
    status: str = "passed"
    valid: bool = True


@dataclass(frozen=True)
class ItemSnapshot:
    """Read-only item projection supplied by 106051 to kind-revision reconciliation."""

    id: str
    lane: str
    kind: str | None
    overrides: Mapping[str, Any] = field(default_factory=dict)
    artifact: Any = None
    artifact_digest: str | None = None
    evidence: tuple[EvidenceSnapshot, ...] = ()
    active_checks: frozenset[tuple[str, str]] = frozenset()
    active_check_ids: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    depends_on: tuple[str, ...] = ()
    authorized_upstreams: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Invalidation:
    """Stale evidence entry invalidated by a kind revision."""

    item_id: str
    check_id: str
    old_fingerprint: str
    new_fingerprint: str | None
    kind: str
    kind_revision: int
    changed_fields: tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class CheckRerun:
    """Applicable check to run on an existing artifact after a kind revision."""

    item_id: str
    lane: str
    kind: str
    kind_revision: int
    check_id: str
    mode: str
    fingerprint: str
    check: Mapping[str, Any]
    artifact: Any
    verifier_input: Mapping[str, Any] | None = None
    supersedes: tuple[str, ...] = ()


@dataclass(frozen=True)
class DependentHold:
    """Downstream item whose upstream verification changed and cannot be silently retroactively authorized."""

    item_id: str
    upstream_ids: tuple[str, ...]
    reason: str
    has_artifact: bool


@dataclass(frozen=True)
class RevisionPlan:
    """Deterministic reconciliation output for one kind revision in one drive."""

    lane: str
    kind: str
    from_revision: int
    to_revision: int
    changed_fields: tuple[str, ...]
    affected_items: tuple[str, ...]
    unchanged_items: tuple[str, ...]
    invalidations: tuple[Invalidation, ...]
    reruns: tuple[CheckRerun, ...]
    dependent_holds: tuple[DependentHold, ...]


class ItemStore(Protocol):
    """Integration seam for 106051 (item contract & evidence persistence)."""

    def items_in_lane(self, state: State, lane: str) -> Sequence[ItemSnapshot]: ...
    def apply_plan(self, state: State, event: Event, plan: RevisionPlan) -> State: ...


class CheckDispatcher(Protocol):
    """Integration seam for 106350 (check & verifier execution)."""

    def dispatch_reruns(self, state: State, event: Event, plan: RevisionPlan) -> Result: ...


@dataclass(frozen=True)
class Seam:
    """Exact integration seam connecting 106531 kind revisions with 106051 and 106350."""

    store: ItemStore
    dispatcher: CheckDispatcher


def infer_mode(entry: Mapping[str, Any], has_verify: bool) -> str:
    if (mode := entry.get("mode")) in ("deterministic", "verify"):
        return str(mode)
    tag = str(entry.get("kind") or entry.get("type") or "").lower()
    if tag in VERIFY_MODES:
        return "verify"
    if tag in DET_MODES or "command" in entry:
        return "deterministic"
    return "verify" if has_verify or "criteria" in entry or "rubric" in entry else "deterministic"


def normalize_checks(fields: Mapping[str, Any]) -> tuple[CheckSpec, ...]:
    raw, verify, criteria = fields.get("checks"), fields.get("verify"), fields.get("criteria")
    has_verify, specs = bool(verify), []
    entries = list(raw.items()) if isinstance(raw, Mapping) else [(None, item) for item in (raw or ())]
    for idx, (key, entry) in enumerate(entries):
        if isinstance(entry, str):
            cid, mode = str(key) if key is not None else f"check-{idx}", "verify" if has_verify else "deterministic"
            spec = {"text": entry} if mode == "verify" else {"command": entry}
            specs.append(CheckSpec(cid, mode, canonicalize(spec), mode == "verify", True))
        elif isinstance(entry, Mapping):
            cid = str(key or entry.get("id") or entry.get("name") or f"check-{idx}")
            mode = infer_mode(entry, has_verify)
            uc, up = bool(entry.get("uses_criteria", mode == "verify")), bool(entry.get("uses_produces", True))
            specs.append(CheckSpec(cid, mode, canonicalize(dict(entry)), uc, up))
    if (has_verify or criteria is not None) and not any(s.mode == "verify" for s in specs):
        specs.append(
            CheckSpec("verify", "verify", {"verify": canonicalize(verify)} if verify is not None else {}, True)
        )
    return tuple(specs)


def lookup(state: State, lane: str, name: str) -> ItemKind | None:
    return found if isinstance(found := state.subjects.get(kind_id(lane, name)), ItemKind) else None


def resolve(
    kind: ItemKind | None, overrides: Mapping[str, Any] | None = None, *, lane: str = "", name: str | None = None
) -> ResolvedItem:
    """Resolve effective fields for an item from its kind definition and item-level overrides."""
    base = dict(kind.fields) if kind is not None else {}
    over = {k: canonicalize(v) for k, v in (overrides or {}).items() if k in KIND_FIELDS}
    merged = {k: over[k] if k in over else base[k] for k in KIND_FIELDS if k in over or k in base}
    inherited = frozenset(k for k in KIND_FIELDS if k not in over and k in base)
    return ResolvedItem(
        kind.name if kind else name,
        kind.lane if kind else lane,
        kind.revision if kind else 0,
        merged,
        inherited,
        frozenset(over),
        field_digests(merged),
        normalize_checks(merged),
    )


def resolve_item(
    state: State, lane: str, kind_name: str | None, overrides: Mapping[str, Any] | None = None
) -> ResolvedItem:
    """Resolve effective fields for an item in STATE without mutating or copying kind fields."""
    return resolve(lookup(state, lane, kind_name) if kind_name else None, overrides, lane=lane, name=kind_name)


def relevant_changes(changed: Collection[str], overrides: Mapping[str, Any] | None = None) -> frozenset[str]:
    over = {k for k in (overrides or ()) if k in KIND_FIELDS}
    return frozenset(k for k in changed if k in KIND_FIELDS and k not in over)


def check_fingerprint(artifact_digest: str, spec: CheckSpec, resolved: ResolvedItem) -> str:
    """Deterministic fingerprint binding a check result to one artifact and effective contract slice."""
    payload: dict[str, Any] = {"artifact": artifact_digest, "check_id": spec.id, "mode": spec.mode, "spec": spec.spec}
    payload |= {"produces": resolved.fields.get("produces")} if spec.uses_produces else {}
    payload |= {"criteria": resolved.fields.get("criteria")} if spec.uses_criteria else {}
    payload |= {"verify": resolved.fields.get("verify")} if spec.mode == "verify" else {}
    return canonical_digest(payload)


def verifier_input(artifact: Any, criteria: Any, *, check: CheckSpec | None = None) -> dict[str, Any]:
    """Build the strictly isolated verifier input: artifact and criteria only."""
    extra = check.spec.get("criteria") if check is not None else None
    if extra is None or extra == criteria:
        effective = criteria
    elif criteria is None:
        effective = extra
    elif isinstance(criteria, list) and isinstance(extra, list):
        effective = [*criteria, *(x for x in extra if x not in criteria)]
    elif isinstance(criteria, list):
        effective = [*criteria, extra] if extra not in criteria else list(criteria)
    else:
        effective = [criteria, extra]
    return {"artifact": sanitize_artifact(artifact), "criteria": scrub_verifier(canonicalize(effective))}


def verification_token(
    resolved: ResolvedItem, artifact_digest: str | None, evidence: Sequence[EvidenceSnapshot]
) -> str | None:
    """Return a deterministic verification token when every effective check has fresh passing evidence."""
    if artifact_digest is None:
        return None
    fps = {spec.id: check_fingerprint(artifact_digest, spec, resolved) for spec in resolved.check_specs}
    valid = {(e.check_id, e.fingerprint) for e in evidence if e.valid and e.status == "passed"}
    if not all((cid, fp) in valid for cid, fp in fps.items()):
        return None
    return canonical_digest(
        {"kind": resolved.kind, "artifact": artifact_digest, "contract": resolved.digests["contract"], "checks": fps}
    )


def accept_evidence(
    resolved: ResolvedItem, artifact_digest: str | None, check_id: str, fingerprint: str
) -> tuple[bool, str]:
    """Check whether a returning check result matches the item's current artifact and effective contract."""
    if artifact_digest is None:
        return False, "item has no artifact"
    if (spec := next((s for s in resolved.check_specs if s.id == check_id), None)) is None:
        return False, f"check {check_id} is no longer in kind {resolved.kind} rev {resolved.revision}"
    want = check_fingerprint(artifact_digest, spec, resolved)
    return (True, "") if fingerprint == want else (False, f"stale fingerprint {fingerprint} (expected {want})")


def dependent_authorized(
    item: ItemSnapshot, current_tokens: Mapping[str, str | None], stale_upstreams: Mapping[str, Any] | None = None
) -> bool:
    """Return True only when every upstream is verified and matches what any existing output was built on."""
    if any(uid in (stale_upstreams or ()) for uid in item.depends_on):
        return False
    return all(
        (tok := current_tokens.get(uid)) is not None
        and (item.artifact is None or item.authorized_upstreams.get(uid) == tok)
        for uid in item.depends_on
    )


def plan_revision(
    kind: ItemKind, from_revision: int, changed: Sequence[str], items: Sequence[ItemSnapshot]
) -> RevisionPlan:
    """Compute deterministic invalidations, check reruns and dependent holds for a kind revision."""
    changed_t, affected, unchanged, invalidations, reruns = tuple(changed), [], [], [], []
    sources: set[str] = set()
    for item in items:
        if item.lane != kind.lane or item.kind != kind.name or not (rel := relevant_changes(changed_t, item.overrides)):
            unchanged.append(item.id)
            continue
        affected.append(item.id)
        if not (rel & CHECK_FIELDS) or item.artifact is None:
            continue
        art_digest, resolved = item.artifact_digest or canonical_digest(item.artifact), resolve(kind, item.overrides)
        fps = {spec.id: check_fingerprint(art_digest, spec, resolved) for spec in resolved.check_specs}
        rel_t = tuple(k for k in KIND_FIELDS if k in rel)
        reason = f"kind {kind.name} rev {kind.revision} changed {', '.join(rel_t)}"
        valid_cur, dirty = set(), False
        for ev in (e for e in item.evidence if e.valid):
            if fps.get(ev.check_id) == ev.fingerprint:
                valid_cur.add(ev.check_id)
            else:
                dirty = True
                inv = Invalidation(
                    item.id, ev.check_id, ev.fingerprint, fps.get(ev.check_id), kind.name, kind.revision, rel_t, reason
                )
                invalidations.append(inv)
        for spec in (s for s in resolved.check_specs if s.id not in valid_cur):
            fp, dirty = fps[spec.id], True
            if (spec.id, fp) in item.active_checks:
                continue
            v_in = (
                verifier_input(item.artifact, resolved.fields.get("criteria"), check=spec)
                if spec.mode == "verify"
                else None
            )
            sup = tuple(item.active_check_ids.get(spec.id, ()))
            reruns.append(
                CheckRerun(
                    item.id,
                    kind.lane,
                    kind.name,
                    kind.revision,
                    spec.id,
                    spec.mode,
                    fp,
                    spec.spec,
                    sanitize_artifact(item.artifact),
                    v_in,
                    sup,
                )
            )
        if dirty:
            sources.add(item.id)
    children: dict[str, list[ItemSnapshot]] = {}
    for item in items:
        for dep in item.depends_on:
            children.setdefault(dep, []).append(item)
    held_src: dict[str, list[str]] = {}
    queue, seen, by_id = [(s, s) for s in sorted(sources)], set(), {i.id: i for i in items}
    while queue:
        cur, root = queue.pop(0)
        for child in children.get(cur, ()):
            if (child.id, root) not in seen:
                seen.add((child.id, root))
                held_src.setdefault(child.id, []).append(root)
                queue.append((child.id, root))
    why = f"upstream kind {kind.name} revised to rev {kind.revision}; re-authorization required"
    holds = tuple(
        DependentHold(cid, tuple(dict.fromkeys(rs)), why, by_id[cid].artifact is not None)
        for cid, rs in sorted(held_src.items())
    )
    return RevisionPlan(
        kind.lane,
        kind.name,
        from_revision,
        kind.revision,
        changed_t,
        tuple(affected),
        tuple(unchanged),
        tuple(invalidations),
        tuple(reruns),
        holds,
    )


def task_snapshot(task: Task) -> ItemSnapshot:
    needs = task.needs if isinstance(task.needs, Mapping) else {}
    kind = raw if isinstance(raw := needs.get("kind"), str) else None
    over = {k: needs[k] for k in KIND_FIELDS if k in needs}
    over |= (
        {k: v for k, v in exp.items() if k in KIND_FIELDS} if isinstance(exp := needs.get("overrides"), Mapping) else {}
    )
    art = needs.get("artifact")
    ad = (
        d
        if isinstance(d := needs.get("artifact_digest"), str)
        else (canonical_digest(art) if art is not None else None)
    )
    evs = tuple(
        EvidenceSnapshot(
            str(e["check_id"]),
            str(e["fingerprint"]),
            int(e.get("kind_revision", 0)),
            str(e.get("status", "passed")),
            bool(e.get("valid", True)),
        )
        for e in (needs.get("evidence") or ())
        if isinstance(e, Mapping) and "check_id" in e and "fingerprint" in e
    )
    pending = needs.get("pending_checks") if isinstance(needs.get("pending_checks"), Mapping) else {}
    active, active_ids = set(), {}
    for cid, meta in pending.items():
        if isinstance(meta, Mapping) and isinstance(fp := meta.get("fingerprint"), str):
            active.add((str(cid), fp))
            active_ids[str(cid)] = (str(meta.get("run") or f"{task.id}:{cid}:{fp}"),)
        elif isinstance(meta, str):
            active.add((str(cid), meta))
            active_ids[str(cid)] = (f"{task.id}:{cid}:{meta}",)
    deps = tuple(str(x) for x in (needs.get("depends_on") or ()))
    auth = (
        {str(k): str(v) for k, v in raw_a.items()}
        if isinstance(raw_a := needs.get("authorized_upstreams"), Mapping)
        else {}
    )
    return ItemSnapshot(task.id, task.lane, kind, over, art, ad, evs, frozenset(active), active_ids, deps, auth)


class TaskItemStore:
    """Default ItemStore adapter over Task.needs until 106051 binds its item/evidence store."""

    def items_in_lane(self, state: State, lane: str) -> Sequence[ItemSnapshot]:
        return [task_snapshot(t) for t in state.of(Task) if t.lane == lane]

    def apply_plan(self, state: State, event: Event, plan: RevisionPlan) -> State:
        inv_by: dict[str, dict[tuple[str, str], Invalidation]] = {}
        reruns_by: dict[str, list[CheckRerun]] = {}
        removed_by: dict[str, set[str]] = {}
        for inv in plan.invalidations:
            inv_by.setdefault(inv.item_id, {})[(inv.check_id, inv.old_fingerprint)] = inv
            if inv.new_fingerprint is None:
                removed_by.setdefault(inv.item_id, set()).add(inv.check_id)
        for r in plan.reruns:
            reruns_by.setdefault(r.item_id, []).append(r)
        updated: list[Subject] = []
        for item_id in sorted(set(inv_by) | set(reruns_by)):
            if not isinstance(task := state.subjects.get(item_id), Task):
                continue
            needs = dict(task.needs)
            if item_id in inv_by:
                needs["evidence"] = [
                    {
                        **row,
                        "valid": False,
                        "stale": True,
                        "invalidated_at_revision": inv.kind_revision,
                        "invalidated_seq": event.seq,
                        "invalidation_reason": inv.reason,
                    }
                    if isinstance(row, Mapping)
                    and (inv := inv_by[item_id].get((str(row.get("check_id")), str(row.get("fingerprint")))))
                    else (dict(row) if isinstance(row, Mapping) else row)
                    for row in (needs.get("evidence") or ())
                ]
            pending = {
                k: v for k, v in (needs.get("pending_checks") or {}).items() if k not in removed_by.get(item_id, ())
            }
            for r in reruns_by.get(item_id, ()):
                pending[r.check_id] = {
                    "fingerprint": r.fingerprint,
                    "kind_revision": r.kind_revision,
                    "seq": event.seq,
                    "mode": r.mode,
                }
            needs = (
                (needs | {"pending_checks": pending})
                if pending
                else {k: v for k, v in needs.items() if k != "pending_checks"}
            )
            updated.append(replace(task, needs=needs | {"kind_revision": plan.to_revision}))
        state = state.put(*updated) if updated else state
        held: list[Subject] = []
        for hold in plan.dependent_holds:
            if not isinstance(dep := state.subjects.get(hold.item_id), Task):
                continue
            stale = dict(dep.needs.get("stale_upstreams") or {})
            for uid in hold.upstream_ids:
                stale[uid] = {
                    "kind": plan.kind,
                    "kind_revision": plan.to_revision,
                    "seq": event.seq,
                    "reason": hold.reason,
                    "had_artifact": hold.has_artifact,
                }
            held.append(replace(dep, needs={**dep.needs, "stale_upstreams": stale}))
        return state.put(*held) if held else state


class EffectCheckDispatcher:
    """Default CheckDispatcher emitting check.rerun effects for 106350's execution seam."""

    def dispatch_reruns(self, state: State, event: Event, plan: RevisionPlan) -> Result:
        return state, [
            Effect(
                "check.rerun",
                {
                    "item": r.item_id,
                    "lane": r.lane,
                    "kind": r.kind,
                    "kind_revision": r.kind_revision,
                    "check_id": r.check_id,
                    "mode": r.mode,
                    "fingerprint": r.fingerprint,
                    "check": dict(r.check),
                    "artifact": r.artifact,
                    **({"verifier_input": dict(r.verifier_input)} if r.verifier_input is not None else {}),
                    **({"supersedes": list(r.supersedes)} if r.supersedes else {}),
                },
            )
            for r in plan.reruns
        ]


DEFAULT_SEAM = Seam(TaskItemStore(), EffectCheckDispatcher())
SEAM = DEFAULT_SEAM


def bind(*, store: ItemStore | None = None, dispatcher: CheckDispatcher | None = None) -> Seam:
    """Bind 106051 ItemStore and/or 106350 CheckDispatcher onto the kind-revision seam."""
    global SEAM
    SEAM = Seam(store or SEAM.store, dispatcher or SEAM.dispatcher)
    return SEAM


@contextmanager
def using_seam(*, store: ItemStore | None = None, dispatcher: CheckDispatcher | None = None) -> Iterator[Seam]:
    global SEAM
    prev, SEAM = SEAM, Seam(store or SEAM.store, dispatcher or SEAM.dispatcher)
    try:
        yield SEAM
    finally:
        SEAM = prev


def kind_rule(subjects: Mapping[str, Subject], lane: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(lane), Lane):
        return f"{lane} is not a lane"
    if not isinstance(name := data.get("name"), str) or not KIND_NAME.fullmatch(name):
        return f"invalid kind name {name!r}: expected 1-64 characters of [A-Za-z0-9._-]"
    if extra := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_FIELDS}):
        return f"unknown kind field(s): {', '.join(extra)}"
    if kind_id(lane, name) not in subjects and not any(data.get(k) is not None for k in KIND_FIELDS):
        return f"kind {name} needs at least one of {', '.join(KIND_FIELDS)}"
    if (w := data.get("worker")) is not None and not (
        (isinstance(w, str) and w.strip()) or (isinstance(w, Mapping) and w)
    ):
        return "worker must be a non-empty string or mapping"
    for key in ("produces", "criteria"):
        if (v := data.get(key)) is not None and not isinstance(v, str | list | tuple | Mapping):
            return f"{key} must be a string, list, or mapping"
    if (c := data.get("checks")) is not None:
        if not (
            isinstance(c, Mapping) or (isinstance(c, list | tuple) and all(isinstance(x, str | Mapping) for x in c))
        ):
            return "checks must be a list of strings/mappings or a mapping"
    if (v := data.get("verify")) is not None and not isinstance(v, bool | str | Mapping):
        return "verify must be a bool, string, or mapping"
    return None


RULES["kind.defined"] = kind_rule


@on("kind.defined")
def defined(state: State, event: Event) -> Result:
    lane, data, name = event.subject, event.data, event.data["name"]
    prev = lookup(state, lane, name)
    merged = {} if prev is None or data.get("replace") else dict(prev.fields)
    for key in KIND_FIELDS:
        if key in data:
            merged.pop(key, None) if data[key] is None else merged.__setitem__(key, canonicalize(data[key]))
    digests = field_digests(merged)
    if prev is not None:
        if not (changed := tuple(k for k in KIND_FIELDS if prev.digests.get(k) != digests[k])):
            return state, []
        revision, from_rev = prev.revision + 1, prev.revision
    else:
        changed, revision, from_rev = tuple(k for k in KIND_FIELDS if k in merged), 1, 0
    kind = ItemKind(
        id=kind_id(lane, name),
        wait=None,
        lane=lane,
        name=name,
        revision=revision,
        fields=merged,
        digests=digests,
        changed=changed,
        updated_seq=event.seq,
        updated_at=event.at,
    )
    state = state.put(kind)
    plan = plan_revision(kind, from_rev, changed, SEAM.store.items_in_lane(state, lane))
    return SEAM.dispatcher.dispatch_reruns(SEAM.store.apply_plan(state, event, plan), event, plan)
