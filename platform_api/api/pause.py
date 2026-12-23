"""What a box does around a pause: suspend for approval, keep and load its checkpoints."""

import base64
import binascii
from collections import Counter
from typing import Annotated, Any

from fastapi import APIRouter, Path, Query
from platform_contracts.models.approval import Approval as ApprovalOut
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from platform_api.api.deps import BoxDep, ServicesDep, live_run, token_attempt
from platform_api.children import CHILD_TRIGGER
from platform_api.db.approvals import approval_out, approvals_of_attempt, digest_of, open_approval
from platform_api.db.models import Approval, Checkpoint, CheckpointWrite
from platform_api.db.runs import get_run, now, transition
from platform_api.errors import ApiError

router = APIRouter(tags=["box"])

MAX_CHECKPOINT_BYTES = 4 * 1024 * 1024
_MAX_BASE64 = MAX_CHECKPOINT_BYTES * 2  # the size answer is a 413, not a validation error

Name = Annotated[str, Field(min_length=1, max_length=200)]
Id = Annotated[str, Path(min_length=1, max_length=200)]
Namespace = Annotated[str, Query(max_length=500)]


class CallIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tool: Name
    arguments: dict[str, Any]
    tool_call_id: Name


class SuspendIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    approvals: list[CallIn] = Field(min_length=1, max_length=20)
    cost_usd: float = Field(default=0, ge=0, allow_inf_nan=False)


class SuspendOut(BaseModel):
    approvals: list[ApprovalOut]


class Blob(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Name
    data: str = Field(max_length=_MAX_BASE64)


class CheckpointIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    parent_id: Name | None = None
    checkpoint: Blob
    metadata: Blob


class WriteIn(Blob):
    idx: int = Field(ge=-1000, le=100_000)
    channel: Name


class WritesIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_path: str = Field(default="", max_length=1000)
    writes: list[WriteIn] = Field(max_length=1000)


class WriteOut(BaseModel):
    task_id: str
    task_path: str
    idx: int
    channel: str
    type: str
    data: str


class CheckpointOut(BaseModel):
    checkpoint_id: str
    parent_id: str | None
    checkpoint: Blob
    metadata: Blob
    writes: list[WriteOut]


def _same_calls(rows: list[Approval], calls: list[CallIn]) -> bool:
    asked = Counter((c.tool_call_id, c.tool, digest_of(c.tool, c.arguments)) for c in calls)
    return asked == Counter((r.tool_call_id, r.tool, r.args_digest) for r in rows)


@router.post("/v1/runs/{run_id}:suspend")
async def suspend(
    run_id: str, body: SuspendIn, claims: BoxDep, services: ServicesDep
) -> SuspendOut:
    async with services.sessions.begin() as session:
        await get_run(session, claims["tenant"], run_id, for_update=True)
        rows = await approvals_of_attempt(session, run_id, token_attempt(claims))
        if rows:
            # The box asks again because the answer got lost: the same answer, nothing new.
            if not _same_calls(rows, body.approvals):
                raise ApiError(409, "already_suspended", "this attempt asked for other calls")
        else:
            run = await live_run(session, claims)
            if run.trigger == CHILD_TRIGGER:
                raise ApiError(403, "child_read_only", "a called agent cannot ask for approval")
            rows = [
                await open_approval(
                    session,
                    run,
                    tool=call.tool,
                    arguments=call.arguments,
                    tool_call_id=call.tool_call_id,
                    catalog=services.catalog,
                    fernet=services.fernet,
                    ttl_seconds=services.settings.approval_ttl_seconds,
                )
                for call in body.approvals
            ]
            await transition(
                session,
                run.tenant,
                run_id,
                "waiting_approval",
                cost_usd=run.cost_usd + body.cost_usd,
                box_created_at=run.box_created_at or now(),
            )
    approvals = [approval_out(row, services.fernet) for row in rows]
    await services.decisions.opened(approvals)
    return SuspendOut(approvals=approvals)


def _decode(blobs: list[Blob]) -> list[bytes]:
    try:
        decoded = [base64.b64decode(blob.data, validate=True) for blob in blobs]
    except (binascii.Error, ValueError) as exc:
        raise ApiError(422, "invalid_request", "data is not base64") from exc
    if sum(map(len, decoded)) > MAX_CHECKPOINT_BYTES:
        raise ApiError(413, "checkpoint_too_large", "a checkpoint may hold 4 MB at most")
    return decoded


@router.put("/v1/runs/{run_id}/checkpoints/{checkpoint_id}", status_code=204)
async def put_checkpoint(
    run_id: str,
    checkpoint_id: Id,
    body: CheckpointIn,
    claims: BoxDep,
    services: ServicesDep,
    ns: Namespace = "",
) -> None:
    data, metadata = map(services.fernet.encrypt, _decode([body.checkpoint, body.metadata]))
    values = {
        "parent_id": body.parent_id,
        "type": body.checkpoint.type,
        "data": data,
        "metadata_type": body.metadata.type,
        "metadata_data": metadata,
    }
    async with services.sessions.begin() as session:
        # The lock keeps a run that ends meanwhile from keeping state behind.
        await live_run(session, claims, for_update=True)
        await session.execute(
            insert(Checkpoint)
            .values(run_id=run_id, ns=ns, checkpoint_id=checkpoint_id, **values)
            .on_conflict_do_update(index_elements=["run_id", "ns", "checkpoint_id"], set_=values)
        )


@router.put("/v1/runs/{run_id}/checkpoints/{checkpoint_id}/writes/{task_id}", status_code=204)
async def put_writes(
    run_id: str,
    checkpoint_id: Id,
    task_id: Id,
    body: WritesIn,
    claims: BoxDep,
    services: ServicesDep,
    ns: Namespace = "",
) -> None:
    decoded = _decode(list(body.writes))
    key = ["run_id", "ns", "checkpoint_id", "task_id", "idx"]
    async with services.sessions.begin() as session:
        await live_run(session, claims, for_update=True)
        for write, data in zip(body.writes, decoded, strict=True):
            values = {
                "task_path": body.task_path,
                "channel": write.channel,
                "type": write.type,
                "data": services.fernet.encrypt(data),
            }
            statement = insert(CheckpointWrite).values(
                run_id=run_id,
                ns=ns,
                checkpoint_id=checkpoint_id,
                task_id=task_id,
                idx=write.idx,
                **values,
            )
            # As LangGraph expects: special writes (negative idx) are replaced, others kept.
            await session.execute(
                statement.on_conflict_do_update(index_elements=key, set_=values)
                if write.idx < 0
                else statement.on_conflict_do_nothing()
            )


@router.get("/v1/runs/{run_id}/checkpoints")
async def get_checkpoint(
    run_id: str,
    claims: BoxDep,
    services: ServicesDep,
    ns: Namespace = "",
    checkpoint_id: Annotated[str | None, Query(max_length=200)] = None,
) -> CheckpointOut:
    query = select(Checkpoint).where(Checkpoint.run_id == run_id, Checkpoint.ns == ns)
    if checkpoint_id is not None:
        query = query.where(Checkpoint.checkpoint_id == checkpoint_id)

    def encode(data: bytes) -> str:
        return base64.b64encode(services.fernet.decrypt(data)).decode()

    async with services.sessions() as session:
        await live_run(session, claims)
        row = (await session.scalars(query.order_by(Checkpoint.seq.desc()).limit(1))).first()
        if row is None:
            raise ApiError(404, "checkpoint_not_found", "the run has no such checkpoint")
        writes = await session.scalars(
            select(CheckpointWrite)
            .where(
                CheckpointWrite.run_id == run_id,
                CheckpointWrite.ns == ns,
                CheckpointWrite.checkpoint_id == row.checkpoint_id,
            )
            .order_by(CheckpointWrite.task_id, CheckpointWrite.idx)
        )
        return CheckpointOut(
            checkpoint_id=row.checkpoint_id,
            parent_id=row.parent_id,
            checkpoint=Blob(type=row.type, data=encode(row.data)),
            metadata=Blob(type=row.metadata_type, data=encode(row.metadata_data)),
            writes=[
                WriteOut(
                    task_id=write.task_id,
                    task_path=write.task_path,
                    idx=write.idx,
                    channel=write.channel,
                    type=write.type,
                    data=encode(write.data),
                )
                for write in writes
            ],
        )
