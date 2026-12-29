# Recurring work

Never build a cron, loop or schedule table, and never hold a session open while waiting.

Recurring updates run as a self-re-arming one-shot wake on a lane:

```sh
ccu task ASK "<what to refresh>" --at 1h
```

`--at` takes a duration such as `20m` or `1.5h`, or future Unix seconds, and cannot be combined with `--eta`, `--after` or `--priority`. It wakes the lane when the time arrives without starting a worker run.

Each wake is one turn: refresh the living artifact (a `ccu page` or `cc-present` page), arm the next `--at` wake and end the turn. Where the data is mechanical, let the page fetch it live and arm no wake at all. A pull request `ccu show` already tracks needs no `--at`: its merge, red CI or review wakes the lane on its own.

On each wake, compare current state against the last published state:

- **Changed**: revise the living page in place (`ccu page ASK '<json>' --page PAGE_ID`; `ccu check page -` validates JSON from stdin, while `ccu page` takes JSON text rather than a path), send a short delta linking the same page, and arm the next `--at` wake.
- **Unchanged**: skip the ping, arm the next `--at` wake and end the turn.
- **Complete**: update the page if needed, send one final ping and stop re-arming.

`ccu task` belongs to coordinator lanes and external sessions calling `ccu` directly. Worker roles only get `show`, `problem` and `tell`, so a worker asks its coordinator for a wake with `ccu tell`.
