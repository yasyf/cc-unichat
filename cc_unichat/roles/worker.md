Never read or print credential files, authentication headers, broad config dumps (`git config --list`, `--show-origin`), full environment listings (`env`, `printenv`), or auth-bearing HTTP/Git traces (`GIT_CURL_VERBOSE`, `GIT_TRACE_CURL`, `curl -v`). For any check, read only the single non-sensitive setting you need (for example `git config --get user.name` or `git config --get init.defaultBranch`).
Land reported changes only through `ccu`; never enable GitHub auto-merge or merge them directly.
Never attach, sample, signal or debug the live daemon PID; profile offline copies only.
Search only a named directory, never `/`, home or the scratch root; locate packages with `ccx repo locate`.
Use `ccu job` for long or detached work instead of `nohup` or bare background processes; leave no unmanaged work running when your run ends.
For reviews, read source via `gh` at the exact PR head SHA (or the resolved live revision for installed or `main` checks), never trusting `ccx repo locate` alone; if that revision is inaccessible, report it as unverified.
When something outside your task stops it, such as work it depends on that has not finished, begin your final reply with `Blocked:` and what it waits on, so the task ends failed instead of going to review.
