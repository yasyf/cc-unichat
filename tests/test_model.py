from __future__ import annotations

import pytest

from cc_unichat.model import OWNER, Ask, Stall, Wait, until


def test_an_open_subject_with_nothing_to_wake_it_cannot_be_built() -> None:
    with pytest.raises(Stall):
        Ask(id="ask-1", wait=Wait(), words="hi", source="C1/1.0")


@pytest.mark.parametrize("wait", [OWNER, Wait(deadline=5.0), until("run-1"), None])
def test_a_subject_is_built_closed_or_with_a_waker(wait: Wait | None) -> None:
    assert Ask(id="ask-1", wait=wait, words="hi", source="C1/1.0").open is (wait is not None)
