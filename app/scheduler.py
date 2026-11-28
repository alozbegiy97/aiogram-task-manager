import asyncio
import logging
import signal
from collections.abc import Callable, Iterator
from contextlib import AsyncExitStack, ExitStack, contextmanager
from datetime import UTC, datetime

from apscheduler.events import EVENT_SCHEDULER_SHUTDOWN
from apscheduler.jobstores.memory import MemoryJobStore
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from pydantic import ValidationError

from app.config.settings import SchedulerSettings
from app.database.connection import create_database
from app.reminder_telegram import ReminderTelegramTransport
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch
from app.services.reminder_worker import ReminderWorker, SummaryQueue
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummaryDispatch
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_results import SummaryResults
from app.services.summary_scheduling import SummarySchedulingService


logger = logging.getLogger(__name__)


def build_scheduler(worker: ReminderWorker, settings: SchedulerSettings) -> AsyncIOScheduler:
    scheduler = AsyncIOScheduler(timezone=UTC, jobstores={"default": MemoryJobStore()})
    scheduler.add_job(
        worker.tick, "interval", id="reminder_queue", seconds=settings.scheduler_interval_seconds,
        coalesce=True, max_instances=1, misfire_grace_time=None, next_run_time=datetime.now(UTC),
    )
    return scheduler


@contextmanager
def _stop_on_signals(request_stop: Callable[[], None]) -> Iterator[None]:
    loop = asyncio.get_running_loop()

    def handle(_signum, _frame) -> None:
        loop.call_soon_threadsafe(request_stop)

    watched = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGBREAK"):
        watched.append(signal.SIGBREAK)
    # signal.signal works in the main thread on both Windows and Linux.
    with ExitStack() as callbacks:
        for signum in watched:
            previous = signal.signal(signum, handle)
            callbacks.callback(signal.signal, signum, previous)
        yield


async def run_scheduler(settings: SchedulerSettings, *, stopping: asyncio.Event | None = None) -> None:
    async with AsyncExitStack() as resources:
        if stopping is None:
            stopping = asyncio.Event()
            resources.enter_context(_stop_on_signals(stopping.set))
        database = create_database(settings)
        resources.push_async_callback(database.engine.dispose)
        transport = ReminderTelegramTransport(settings.telegram_bot_token.get_secret_value())
        resources.push_async_callback(transport.close)
        transport.stopping = stopping

        async def send_while_running(method, *, request_timeout):
            if stopping.is_set():
                raise asyncio.CancelledError()
            return await transport(method, request_timeout=request_timeout)

        sessions = database.session_factory
        dispatch = ReminderDispatch(sessions)
        summaries = SummaryQueue(
            SummarySchedulingService(sessions), SummaryRecovery(sessions), SummaryDispatch(sessions),
            SummaryDelivery(SummaryResults(sessions), send_while_running),
        )
        worker = ReminderWorker(
            dispatch, ReminderDelivery(dispatch, send_while_running),
            batch_size=settings.scheduler_batch_size,
            max_parallel=settings.scheduler_max_parallel,
            stopping=stopping, summaries=summaries,
        )
        scheduler = build_scheduler(worker, settings)
        closed = asyncio.Event()
        scheduler.add_listener(lambda _: closed.set(), EVENT_SCHEDULER_SHUTDOWN)
        scheduler.start()
        logger.info(
            "scheduler_started interval_seconds=%s batch_size=%d max_parallel=%d shutdown_seconds=%s",
            settings.scheduler_interval_seconds, settings.scheduler_batch_size,
            settings.scheduler_max_parallel, settings.scheduler_shutdown_timeout_seconds,
        )
        try:
            await stopping.wait()
        finally:
            stopping.set()
            scheduler.pause()
            logger.info("scheduler_stopping")
            try:
                await worker.drain(timeout=settings.scheduler_shutdown_timeout_seconds)
            finally:
                scheduler.shutdown(wait=False)
                await closed.wait()
    logger.info("scheduler_stopped")


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("apscheduler").setLevel(logging.ERROR)
    try:
        asyncio.run(run_scheduler(SchedulerSettings()))
    except ValidationError as error:
        details = error.errors(include_input=False, include_context=False, include_url=False)
        fields = ",".join(str(item["loc"][0]) for item in details if item["loc"])
        logger.error("scheduler_invalid_configuration fields=%s", fields)
        return 2
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        logger.error("scheduler_failed error_type=%s", type(error).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
