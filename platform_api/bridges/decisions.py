"""Where approval decisions come from.

A source is told about new approvals and answers through `platform_api.db.approvals.decide`. The
console is the only one: it lists pending approvals itself and posts `:decide`. The corporate
approval system will be a second implementation.
"""

from typing import Protocol

from platform_contracts.models.approval import Approval


class DecisionSource(Protocol):
    async def opened(self, approvals: list[Approval]) -> None: ...


class ConsoleDecisions:
    async def opened(self, approvals: list[Approval]) -> None:
        return None
