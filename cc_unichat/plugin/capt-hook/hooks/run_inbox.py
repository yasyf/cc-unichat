from __future__ import annotations

from captain_hook import Allow, BaseHookEvent, Event, FromSubagent, HookResult, Input, LambdaCondition, Warn, on
from captain_hook.util import reqenv

RUN = {"HOOKS_CCU": "ccu", "HOOKS_CCU_RUN": "run-1"}


@on(
    Event.PostToolUse,
    only_if=[LambdaCondition(lambda evt: reqenv.getenv("HOOKS_CCU_RUN") is not None)],
    skip_if=[FromSubagent()],
    tests={
        Input(command="ls", env=RUN, commands={"ccu inbox": "owner.said: ship it\n"}): Warn(pattern="ship it"),
        Input(command="ls", env=RUN, commands={"ccu inbox": ""}): Allow(),
        Input(command="ls", commands={"ccu inbox": "owner.said: ship it\n"}): Allow(),
        Input(command="ls", env=RUN, agent_id="tm1", commands={"ccu inbox": "owner.said: ship it\n"}): Allow(),
    },
)
def new_mail_while_running(evt: BaseHookEvent) -> HookResult | None:
    inbox, env = [str(reqenv.getenv("HOOKS_CCU")), "inbox"], {"CCU_RUN": str(reqenv.getenv("HOOKS_CCU_RUN"))}
    if not (news := (evt.ctx.call_cli(inbox, timeout=10, env=env, throw=False) or "").strip()):
        return None
    return evt.context("New mail for this run while you work. Fold it into what you are doing:", f"```\n{news}\n```")
