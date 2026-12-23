"""Short jobs beside the runs."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.bridges.langfuse import LangfuseClient
from platform_api.db.models import Feedback, Run


async def send_score(
    sessions: async_sessionmaker[AsyncSession], langfuse: LangfuseClient, feedback_id: str
) -> None:
    async with sessions() as session:
        row = (
            await session.execute(
                select(Feedback, Run.trace_id)
                .join(Run, Run.run_id == Feedback.run_id)
                .where(Feedback.feedback_id == feedback_id)
            )
        ).one()
    await langfuse.score(row[0], row[1])
