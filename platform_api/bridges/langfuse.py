"""Langfuse scores, shown next to the trace of the run."""

import httpx

from platform_api.config import Settings
from platform_api.db.models import Feedback


class LangfuseClient:
    def __init__(self, settings: Settings) -> None:
        self._url = settings.langfuse_url
        self._http = httpx.AsyncClient(
            auth=(settings.langfuse_public_key, settings.langfuse_secret_key.get_secret_value()),
            timeout=5,
        )

    async def close(self) -> None:
        await self._http.aclose()

    async def score(self, feedback: Feedback, trace_id: str) -> None:
        """The score name carries the source, so a judge never counts as a person's label.

        The reason is free text of a person and stays in the platform database.
        """
        if not self._url:
            return
        response = await self._http.post(
            f"{self._url.rstrip('/')}/api/public/scores",
            json={
                "id": feedback.feedback_id,  # sending it again replaces the score
                "traceId": trace_id,
                "name": f"feedback_{feedback.source}",
                "value": feedback.label,
                "dataType": "CATEGORICAL",
                **({"comment": feedback.error_type} if feedback.error_type else {}),
            },
        )
        response.raise_for_status()
