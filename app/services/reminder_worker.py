import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from functools import partial

from app.repositories.reminder_jobs import ReminderClaim
from app.services.reminder_delivery import DeliveryReport, ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummaryClaim, SummaryDispatch, SummarySendPermit
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_scheduling import SummarySchedulingService
from app.services.task_creation import utc_now


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SummaryQueue:
    scheduling: SummarySchedulingService
    recovery: SummaryRecovery
    dispatch: SummaryDispatch
    delivery: SummaryDelivery


class ReminderWorker:
    def __init__(
        self, dispatch: ReminderDispatch, delivery: ReminderDelivery, *, batch_size: int,
        max_parallel: int, stopping: asyncio.Event,
        summaries: SummaryQueue | None = None, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.dispatch = dispatch
        self.delivery = delivery
        self.batch_size = batch_size
        self.max_parallel = max_parallel
        self.stopping = stopping
        self.summaries = summaries
        self.clock = clock
        self._prefer_summary = True
        self._cycle: asyncio.Task[None] | None = None
        self._active: set[asyncio.Task[None]] = set()

    async def tick(self) -> None:
        if self.stopping.is_set() or self._cycle is not None:
            return
        # Own the task outside AsyncIOExecutor so shutdown can drain it explicitly.
        self._cycle = asyncio.create_task(self._run_cycle(), name="reminder-queue-cycle")
        self._cycle.add_done_callback(self._cycle_done)

    async def _run_cycle(self) -> None:
        if self.summaries is not None:
            await self._run_combined_cycle(self.summaries)
            return
        sending = claimed = taken = 0
        try:
            if self.stopping.is_set():
                return
            sending = await self.dispatch.recover_sending(limit=self.batch_size)
            if self.stopping.is_set():
                return
            claimed = await self.dispatch.recover_claimed(limit=self.batch_size)
            free = self.max_parallel - len(self._active)
            if self.stopping.is_set() or free <= 0:
                return
            claims = await self.dispatch.claim_ready(limit=min(self.batch_size, free))
            taken = len(claims)
            if self.stopping.is_set():
                return
            for claim in claims:
                task = asyncio.create_task(self._deliver(claim), name=f"reminder-job-{claim.job_id}")
                self._active.add(task)
                task.add_done_callback(self._delivery_done)
        finally:
            if sending or claimed or taken:
                logger.info(
                    "scheduler_cycle recovered_sending=%d recovered_claimed=%d claimed=%d active=%d",
                    sending, claimed, taken, len(self._active),
                )

    async def _run_combined_cycle(self, summaries: SummaryQueue) -> None:
        async def initialize():
            return await summaries.scheduling.initialize_batch(now=self.clock(), limit=self.batch_size)

        async def enqueue():
            result = await summaries.scheduling.enqueue_due_batch(now=self.clock(), limit=self.batch_size)
            return result.schedules

        maintenance = (
            ("reminder_recover_sending", "recovered_sending", partial(self.dispatch.recover_sending, limit=self.batch_size)),
            ("summary_recover_sending", "recovered_sending", partial(summaries.recovery.recover_sending, limit=self.batch_size)),
            ("reminder_recover_claimed", "recovered_claimed", partial(self.dispatch.recover_claimed, limit=self.batch_size)),
            ("summary_recover_claimed", "recovered_claimed", partial(summaries.recovery.recover_claimed, limit=self.batch_size)),
            ("summary_initialize", "processed", initialize),
            ("summary_enqueue", "processed", enqueue),
        )
        for name, counter, operation in maintenance:
            if self.stopping.is_set():
                return
            try:
                count = await operation()
            except Exception as error:
                logger.error("scheduler_operation_failed operation=%s error_type=%s", name, type(error).__name__)
            else:
                if count:
                    logger.info("scheduler_maintenance operation=%s %s=%d", name, counter, count)

        free = min(self.batch_size, self.max_parallel - len(self._active))
        unavailable: set[bool] = set()
        while free > 0 and len(unavailable) < 2 and not self.stopping.is_set():
            use_summary = self._prefer_summary
            if use_summary in unavailable:
                use_summary = not use_summary
            limit = free if (not use_summary) in unavailable else 1
            try:
                if use_summary:
                    claimed = await summaries.dispatch.claim_ready(limit=limit)
                else:
                    claimed = await self.dispatch.claim_ready(limit=limit)
            except Exception as error:
                logger.error(
                    "scheduler_claim_failed queue=%s error_type=%s",
                    "summary" if use_summary else "reminder", type(error).__name__,
                )
                unavailable.add(use_summary)
                continue
            if self.stopping.is_set():
                return
            if not claimed:
                unavailable.add(use_summary)
                continue
            for claim in claimed:
                if isinstance(claim, SummaryClaim):
                    task = asyncio.create_task(self._deliver_summary(summaries, claim), name=f"summary-job-{claim.job_id}")
                else:
                    task = asyncio.create_task(self._deliver(claim), name=f"reminder-job-{claim.job_id}")
                self._active.add(task)
                task.add_done_callback(self._delivery_done)
            self._prefer_summary = not use_summary
            free -= len(claimed)

    async def _deliver_summary(self, summaries: SummaryQueue, claim: SummaryClaim) -> None:
        if self.stopping.is_set():
            return
        permit = await summaries.dispatch.prepare_send(claim)
        if self.stopping.is_set():
            return
        if not isinstance(permit, SummarySendPermit):
            logger.info("scheduler_summary job_id=%d preparation=%s", claim.job_id, permit)
            return
        outcome = await summaries.delivery.deliver(permit)
        if isinstance(outcome, DeliveryReport):
            logger.info(
                "scheduler_summary job_id=%d result=%s save_result=%s",
                claim.job_id, outcome.result, outcome.save_result,
            )
        else:
            logger.info("scheduler_summary job_id=%d reservation=%s", claim.job_id, outcome)

    async def _deliver(self, claim: ReminderClaim) -> None:
        if self.stopping.is_set():
            return
        outcome = await self.delivery.deliver(claim)
        if isinstance(outcome, DeliveryReport):
            logger.info(
                "scheduler_delivery job_id=%d result=%s save_result=%s",
                claim.job_id, outcome.result, outcome.save_result,
            )
        else:
            logger.info("scheduler_delivery job_id=%d preparation=%s", claim.job_id, outcome)

    def _cycle_done(self, task: asyncio.Task[None]) -> None:
        self._cycle = None
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("scheduler_cycle_failed error_type=%s", type(error).__name__)

    def _delivery_done(self, task: asyncio.Task[None]) -> None:
        self._active.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error(
                "scheduler_delivery_failed operation=%s error_type=%s", task.get_name(), type(error).__name__,
            )

    async def drain(self, *, timeout: float) -> None:
        self.stopping.set()
        tasks = set(self._active)
        if self._cycle is not None:
            tasks.add(self._cycle)
        if not tasks:
            return
        _, remaining = await asyncio.wait(tasks, timeout=timeout)
        if remaining:
            logger.warning("scheduler_drain_timeout cancelling=%d", len(remaining))
            for task in remaining:
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
