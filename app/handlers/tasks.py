from aiogram import F, Bot, Router
from aiogram.enums import ChatType, ContentType
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import Message, Update

from app.handlers.reminder_settings import ReminderInterval
from app.handlers.replies import send_reply
from app.handlers.summary_settings import SummaryEdit
from app.handlers.task_move import TaskMove
from app.handlers.user_settings import TimezoneChange
from app.services.task_creation import CreatedTask, SkippedTaskInput, TaskCreationService
from app.services.task_parser import TaskDraft


class TaskCreation(StatesGroup):
    waiting_for_date = State()
    waiting_for_time = State()


def create_tasks_router() -> Router:
    router = Router(name="tasks")
    router.message.filter(
        F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot
    )
    router.message.register(cancel_task_draft, Command("cancel"))
    router.message.register(
        handle_task_text,
        StateFilter(None, TaskCreation.waiting_for_date, TaskCreation.waiting_for_time),
        F.content_type == ContentType.TEXT,
        ~F.text.regexp(r"^\s*/"),
    )
    return router


async def handle_task_text(
    message: Message,
    bot: Bot,
    event_update: Update,
    state: FSMContext,
    task_creation_service: TaskCreationService,
) -> None:
    sender = message.from_user
    if sender is None or message.text is None:
        return
    draft = (await state.get_data()).get("draft")
    result = await task_creation_service.handle_text(
        bot_id=bot.id,
        update_id=event_update.update_id,
        telegram_id=sender.id,
        text=message.text,
        draft=draft,
    )

    if result is SkippedTaskInput.DUPLICATE:
        return
    if result is SkippedTaskInput.UNREGISTERED:
        await state.clear()
        reply = "Сначала зарегистрируйся с помощью /start."
    elif isinstance(result, CreatedTask):
        await state.clear()
        # Leave room for the ID and deadline within Telegram's text limit.
        title = result.title if len(result.title) <= 3800 else result.title[:3799] + "…"
        formatted = result.due_at.strftime("%d.%m.%Y в %H:%M")
        if result.due_at.second:
            formatted = result.due_at.strftime("%d.%m.%Y в %H:%M:%S")
        reply = f"Дело создано #{result.id}\n{title}\nСрок: {formatted} ({result.due_at.tzinfo})"
    elif not result.title:
        reply = f"{result.error or 'Уточни задачу.'}\nНапиши задачу с названием и сроком заново."
    else:
        new_draft = TaskDraft(
            result.title,
            None if result.needs_date else result.local_date,
            None if result.needs_time else result.local_time,
        )
        await state.set_data({"draft": new_draft})
        if result.needs_date:
            await state.set_state(TaskCreation.waiting_for_date)
            question = "На какую дату запланировать задачу? Например, «завтра»."
        else:
            await state.set_state(TaskCreation.waiting_for_time)
            question = "На какое время запланировать задачу? Например, «15:00»."
        reply = f"{result.error}\n{question}" if result.error else question

    await send_reply(message, reply, update_id=event_update.update_id)


async def cancel_task_draft(
    message: Message,
    bot: Bot,
    event_update: Update,
    state: FSMContext,
    task_creation_service: TaskCreationService,
) -> None:
    if not await task_creation_service.cancel(bot_id=bot.id, update_id=event_update.update_id):
        return
    active = await state.get_state()
    if active == TaskMove.waiting_for_deadline.state:
        await state.clear()
        reply = "Перенос задачи отменён."
    elif active == TimezoneChange.choosing.state:
        await state.clear()
        reply = "Изменение часового пояса отменено."
    elif active == ReminderInterval.choosing.state:
        await state.clear()
        reply = "Изменение интервала отменено."
    elif active in {SummaryEdit.time.state, SummaryEdit.days.state}:
        await state.clear()
        reply = "Изменение сводки отменено."
    elif active in {TaskCreation.waiting_for_date.state, TaskCreation.waiting_for_time.state}:
        await state.clear()
        reply = "Создание задачи отменено."
    else:
        reply = "Нет активного диалога, который можно отменить."
    await send_reply(message, reply, update_id=event_update.update_id)
