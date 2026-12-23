"""Drive flows: read what their step runs did and start what comes next.

No job waits for a step. A sweep looks for flows with something to do, so a step that waits days
for a person costs nothing. Several workers may sweep: the flow_run row lock picks one, and a step
run is accepted under the key (flow, step, round), so it exists once however often it is asked for.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Any

import jsonschema
from platform_contracts import TERMINAL
from sqlalchemy import exists, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.accept import NewRun, accept_run
from platform_api.db.flows import (
    ACTIVE,
    OPEN_STEP,
    FlowRun,
    FlowStep,
    end_flow,
    lock_flow,
    scope,
    steps_of,
)
from platform_api.db.models import Run
from platform_api.db.runs import get_run, now, transition
from platform_api.errors import ApiError
from platform_api.flow_spec import loop_body
from platform_api.worker.tasks import WorkerServices

log = logging.getLogger(__name__)

DONE = ("completed", "approved", "skipped", "ignored")
_MISSING = object()

# How a flow ends: its status and error.
End = tuple[str, dict[str, Any] | None]


def _error(code: str, message: str, step: str) -> dict[str, Any]:
    return {"code": code, "message": message, "step": step}


def _same(value: Any, constant: Any) -> bool:
    # True is not 1: a condition compares JSON values.
    return isinstance(value, bool) == isinstance(constant, bool) and value == constant


class _Flow:
    """One locked flow and its steps, during one advance."""

    def __init__(self, session: AsyncSession, flow: FlowRun, steps: list[FlowStep]) -> None:
        self.session = session
        self.flow = flow
        self.spec: dict[str, dict[str, Any]] = {s["id"]: s for s in flow.definition["steps"]}
        self.rows = {(row.step_id, row.round): row for row in steps}

    def current(self, name: str) -> FlowStep | None:
        return self.rows.get((name, self.flow.rounds.get(name, 0)))

    def open_rows(self) -> list[FlowStep]:
        rows = (self.current(name) for name in self.spec)
        return [row for row in rows if row is not None and row.status in OPEN_STEP]

    def add(self, name: str, status: str, **fields: Any) -> None:
        row = FlowStep(
            flow_run_id=self.flow.flow_run_id,
            step_id=name,
            round=self.flow.rounds.get(name, 0),
            status=status,
            created_at=now(),
            **fields,
        )
        self.session.add(row)
        self.rows[(name, row.round)] = row

    def goes_back(self, name: str) -> bool:
        row, loop = self.current(name), self.spec[name].get("loop")
        if row is None or loop is None or row.status != "completed":
            return False
        return _same((row.output or {}).get(loop["field"], _MISSING), loop["equals"])

    def done(self, name: str) -> bool:
        row = self.current(name)
        return row is not None and row.status in DONE and not self.goes_back(name)

    def before(self, name: str) -> list[str]:
        names = list(self.spec)
        index = names.index(name)
        after: list[str] = self.spec[name].get("after", names[max(index - 1, 0) : index])
        return after

    def read(self, ref: str) -> tuple[Any, bool]:
        """The value of `source.field` and whether it is tainted."""
        source, _, field = ref.partition(".")
        if source == "input":
            return self.flow.input.get(field, _MISSING), False
        current = self.current(source)
        if current is not None and current.status in ("skipped", "ignored"):
            return _MISSING, False
        # The newest answer: in a loop that may be the one of the round before.
        answers = [r for (n, _), r in self.rows.items() if n == source and r.output is not None]
        if not answers:
            return _MISSING, False
        row = max(answers, key=lambda r: r.round)
        assert row.output is not None
        return row.output.get(field, _MISSING), row.tainted

    def fail(self, name: str, code: str, message: str) -> End | None:
        """Apply on_error to the current row; an End when the flow must end."""
        row = self.current(name)
        assert row is not None
        policy = self.spec[name].get("on_error", "fail")
        row.reason = code
        row.status = {"fail": "failed", "continue": "ignored", "person": "waiting_person"}[policy]
        return ("failed", _error(code, message, name)) if policy == "fail" else None


async def _collect(state: _Flow) -> End | None:
    """Record the step runs that finished."""
    for name in state.spec:
        row = state.current(name)
        if row is None or row.status != "running":
            continue
        run = await state.session.get(Run, row.run_id, populate_existing=True)
        assert run is not None
        if run.status not in TERMINAL:
            continue
        if run.status in ("frozen", "cancelled"):
            return run.status, _error(f"step_{run.status}", f"the run was {run.status}", name)
        row.tainted = run.tainted
        end = None
        if run.status != "completed":
            code = (run.error or {}).get("code") or f"run_{run.status}"
            end = state.fail(name, code, f"the step's run ended as {run.status}")
        elif schema := state.spec[name].get("output"):
            if jsonschema.Draft202012Validator(schema).is_valid(run.result):
                row.status = "completed"
                answer: dict[str, Any] = dict(run.result or {})
                row.output = {k: answer[k] for k in schema["properties"] if k in answer}
            else:  # not the value itself: it is customer data
                end = state.fail(name, "invalid_output", "the result does not fit its schema")
        else:
            row.status = "completed"
        if end:
            return end
    return None


async def _start(services: WorkerServices, state: _Flow, name: str) -> End | None:
    flow, step = state.flow, state.spec[name]
    if when := step.get("when"):
        value, _ = state.read(when["from"])
        if not _same(value, when["equals"]):
            state.add(name, "skipped")
            return None
    if "person" in step:
        state.add(name, "waiting_person", reason="step")
        return None
    input_, tainted = {}, False
    for field, source in step.get("input", {}).items():
        if "value" in source:
            input_[field] = source["value"]
            continue
        value, from_tainted = state.read(source["from"])
        if value is not _MISSING:
            input_[field] = value
            tainted = tainted or from_tainted
    request = NewRun(
        tenant=flow.tenant,
        agent=step["agent"],
        env=flow.env,
        input=input_,
        subject_type=flow.subject_type,
        subject_id=flow.subject_id,
        caller=scope(flow.flow_run_id),
        caller_name=flow.caller_name,
        key=f"{name}/{flow.rounds.get(name, 0)}",
        trigger="flow",
        pilot_group=flow.pilot_group,
        tainted=tainted,
    )
    try:
        run_id = await accept_run(services, request)
    except ApiError as exc:
        if exc.status in (429, 503):  # not now: the next sweep asks again
            flow.pending = True
            return None
        if exc.status == 423:
            return "frozen", _error(exc.code, exc.message, name)
        state.add(name, "running")
        return state.fail(name, exc.code, exc.message)
    state.add(name, "running", run_id=run_id)
    return None


async def _proceed(services: WorkerServices, state: _Flow) -> End | None:
    """Start every step that can start, until nothing changes."""
    flow = state.flow
    changed = True
    while changed:
        changed = False
        held: set[str] = set()  # steps a loop is about to run again
        for name, step in state.spec.items():
            if not state.goes_back(name):
                continue
            body = loop_body(flow.definition, step["loop"]["to"])
            held |= body
            if any(row.step_id in body for row in state.open_rows()):
                continue  # what runs inside the loop finishes first
            used = flow.loops.get(name, 0)
            if used < step["loop"]["max"]:
                flow.loops = {**flow.loops, name: used + 1}
                flow.rounds = {**flow.rounds, **{n: flow.rounds.get(n, 0) + 1 for n in body}}
            else:
                row = state.current(name)
                assert row is not None
                row.status, row.reason = "waiting_person", "loop_limit"
            changed = True
        for name in state.spec:
            if name in held or state.current(name) is not None:
                continue
            if all(state.done(other) for other in state.before(name)):
                if end := await _start(services, state, name):
                    return end
                changed = changed or state.current(name) is not None
    return None


def _limit(spec: dict[str, Any], since: datetime) -> datetime | None:
    seconds = spec.get("timeout_seconds")
    return since + timedelta(seconds=seconds) if seconds else None


def _step_limit(state: _Flow, row: FlowStep) -> datetime | None:
    # A step that escalated to a person has no limit of its own any more.
    if row.status == "waiting_person" and row.reason != "step":
        return None
    return _limit(state.spec[row.step_id], row.created_at)


async def _expire(services: WorkerServices, flow_run_id: str) -> list[str]:
    """Apply the time limits of flow.yaml, in a transaction of its own: holding a run lock while
    another run is accepted could deadlock with a freeze of that agent."""
    async with services.sessions.begin() as session:
        flow = await lock_flow(session, flow_run_id, skip_locked=True)
        if flow is None or flow.status not in ACTIVE:
            return []
        state = _Flow(session, flow, await steps_of(session, flow_run_id))
        limit = _limit(flow.definition, flow.created_at)
        if limit and limit <= now():
            error = {"code": "flow_timeout", "message": "the flow exceeded timeout_seconds"}
            return await end_flow(session, flow, "failed", error)
        boxes = []
        for row in state.open_rows():
            limit = _step_limit(state, row)
            if limit is None or limit > now():
                continue
            error = _error("step_timeout", "the step exceeded timeout_seconds", row.step_id)
            if row.status == "waiting_person":  # silence is never a yes
                return await end_flow(session, flow, "rejected", error)
            assert row.run_id is not None
            run = await get_run(session, flow.tenant, row.run_id, for_update=True)
            assert run is not None
            if run.status in TERMINAL:
                continue
            if run.status != "queued":
                boxes.append(run.run_id)
            await transition(session, flow.tenant, run.run_id, "failed", error=error)
        return boxes


async def advance(services: WorkerServices, flow_run_id: str) -> None:
    boxes = await _expire(services, flow_run_id)
    async with services.sessions.begin() as session:
        flow = await lock_flow(session, flow_run_id, skip_locked=True)
        if flow is not None and flow.status in ACTIVE:
            state = _Flow(session, flow, await steps_of(session, flow_run_id))
            flow.pending = False
            end = await _collect(state) or await _proceed(services, state)
            if end is None and all(state.done(name) for name in state.spec):
                end = "completed", None
            if end:
                await session.flush()
                boxes += await end_flow(session, flow, *end)
            else:
                open_rows = state.open_rows()
                asks = any(row.status == "waiting_person" for row in open_rows)
                flow.status = "waiting_person" if asks else "running"
                limits = [_limit(flow.definition, flow.created_at)]
                limits += [_step_limit(state, row) for row in open_rows]
                flow.deadline = min((at for at in limits if at), default=None)
    for run_id in boxes:
        await services.runtime.try_delete_box(run_id)


async def _due(services: WorkerServices) -> list[str]:
    finished_step = exists().where(
        FlowStep.flow_run_id == FlowRun.flow_run_id,
        FlowStep.status == "running",
        FlowStep.run_id == Run.run_id,
        Run.status.in_(TERMINAL),
    )
    query = select(FlowRun.flow_run_id).where(
        FlowRun.status.in_(ACTIVE),
        or_(FlowRun.pending, FlowRun.deadline <= now(), finished_step),
    )
    async with services.sessions() as session:
        return list(await session.scalars(query))


async def advance_flows(services: WorkerServices) -> None:
    while True:
        try:
            for flow_run_id in await _due(services):
                try:
                    await advance(services, flow_run_id)
                except Exception:  # one broken flow must not stop the others
                    log.exception("flow %s could not advance", flow_run_id)
        except Exception:  # the loop must survive a database outage
            log.exception("flow sweep failed")
        await asyncio.sleep(services.settings.poll_seconds)
