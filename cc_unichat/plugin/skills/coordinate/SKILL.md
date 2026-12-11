---
name: coordinate
description: How to curate a lane brief with ccu lane --brief/--fresh, batch a wake's writes, and split a sub-stream into a child lane with ccu ask --parent, ask-parent, forward-to-parent and reply. Load when curating a brief, deciding whether to start a session fresh, or coordinating parent and child lanes.
---

# Coordinate a lane

A `visual` of kind `arch` draws an `arch.json` in the format of the design docs repository the target repo's config names, if any, the way that repository draws it; mermaid or dot suit simpler pictures.

Make all of a wake's writes in one Bash call, chaining the `ccu` commands with `&&` and passing each doc in a quoted heredoc. Validate a draft offline with `ccu check page|say|decide DOC` rather than a throwaway page or post; publishing is not a preview.

A turn that settles nothing new writes nothing: pass `--ledger` on a verb you already run when a turn decides something a later turn needs, never as a call of its own; a cold wake carries the brief plus every ledger line appended since. Rewrite the brief with `ccu lane <lane> --brief` when a phase ends or the ledger is worth summarizing, which replaces only the brief and drops those summarized lines from the cold projection; add `--fresh` only when the session's own turns have piled up history that no longer serves the work. It keeps the ledger and starts the next wake in a new session, which carries the brief, the ledger lines since it, the whole projection and the lane's notes and pays to cache them again, so it never makes a wake smaller than a resumed one.

When a sub-stream of work can run on its own, consider giving it a child lane with `ccu ask`. When it hands on one of the owner's messages, `--from` names that message's ask, so the child's ask shows the owner's own words and your text stays its brief. A child raises questions with `ask-parent` and sends updates or handoffs up with `forward-to-parent`, adding `--done` when its ask closes; the parent answers with `reply`.

On warm wakes, read only what the wake's events and `changed` do not carry. Each wake's input carries the current time as `now`.
