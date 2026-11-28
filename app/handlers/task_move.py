import re
from datetime import datetime

from aiogram import F, Bot, Router
from aiogram.enums import ChatType, ContentType
from aiogram.filters import Command, CommandObject, StateFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, Message, Update

from app.handlers.replies import answer_button, private_callback_message, send_reply
from app.services.task_actions import MAX_TASK_ID
from app.services.task_move import MoveFinished, MovePrompt, MoveRejected, TaskMoveService


class TaskMove(StatesGroup):
    waiting_for_deadline = State()


class MoveTaskCallback(CallbackData, prefix="tm"):
    task_id: int
    version: int


_TEXT_MOVE = re.compile(
    r"^\s*(?:перенеси(?:те)?|перенести|отложи(?:те)?|отложить)"
    r"\s+(?:задачу\s+)?(?=#?[0-9])", re.I,
)
_BUSY = "Заверши текущий диалог или отмени его через /cancel."
_STALE = "Задача изменилась. Открой список заново или повтори /move."


def create_task_move_router() -> Router:
    router = Router(name="task_move")
    router.message.filter(F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot)
    router.message.register(start_move, Command("move"))
    router.message.register(start_move, F.text.regexp(_TEXT_MOVE))
    router.message.register(
        continue_move, StateFilter(TaskMove.waiting_for_deadline), F.content_type == ContentType.TEXT,
        ~F.text.regexp(r"^\s*/"),
    )
    router.callback_query.register(move_button, MoveTaskCallback.filter())
    router.callback_query.register(invalid_move_button, F.data.regexp(r"^tm(?::|$)"))
    return router


def _format_due(due: datetime) -> str:
    pattern = "%d.%m.%Y %H:%M:%S %z" if due.second else "%d.%m.%Y %H:%M %z"
    return due.strftime(pattern)


async def _show_move_result(
    message: Message, state: FSMContext, update_id: int,
    result: MoveRejected | MovePrompt | MoveFinished, *, ongoing: bool = False,
) -> None:
    if result is MoveRejected.DUPLICATE:
        return
    if isinstance(result, MoveRejected):
        if ongoing:
            await state.clear()
        reply = _STALE if result is MoveRejected.STALE else "Задача недоступна для переноса."
    elif isinstance(result, MoveFinished):
        if ongoing:
            await state.clear()
        if result.changed:
            reply = (
                f"Задача #{result.task_id} перенесена.\n"
                f"Было: {_format_due(result.old_due)}\nСтало: {_format_due(result.new_due)}"
            )
        else:
            reply = f"Срок задачи #{result.task_id} не изменился: {_format_due(result.old_due)}."
    else:
        await state.set_data({"move": result.draft})
        await state.set_state(TaskMove.waiting_for_deadline)
        parsed = result.parsed
        title = result.draft.parts.title
        if len(title) > 1500:
            title = title[:1499] + "…"
        heading = f"#{result.draft.task_id} {title}\nТекущий срок: {_format_due(result.current_due)}"
        if parsed is None:
            reply = f"{heading}\nУкажи новый срок, например «завтра в 10:00»."
        else:
            question = "Укажи новую дату." if parsed.needs_date else "Укажи новое время."
            detail = f"{parsed.error}\n{question}" if parsed.error else question
            reply = detail if ongoing else f"{heading}\n{detail}"
    await send_reply(message, reply, update_id=update_id)


async def start_move(
    message: Message, bot: Bot, event_update: Update, state: FSMContext,
    task_move_service: TaskMoveService, command: CommandObject | None = None,
) -> None:
    update_id = event_update.update_id
    if await state.get_state() is not None:
        if await task_move_service.record_blocked(bot_id=bot.id, update_id=update_id):
            await send_reply(message, _BUSY, update_id=update_id)
        return
    arguments = command.args if command else _TEXT_MOVE.sub("", message.text or "", count=1)
    parts = (arguments or "").strip().split(maxsplit=1)
    number = parts[0].removeprefix("#") if parts else ""
    task_id = int(number) if re.fullmatch(r"[0-9]{1,19}", number) else 0
    sender = message.from_user
    if sender is None:
        return
    if not 1 <= task_id <= MAX_TASK_ID:
        await send_reply(message, "Укажи номер задачи: /move 77.", update_id=update_id)
        return
    result = await task_move_service.move(
        bot_id=bot.id, update_id=update_id, telegram_id=sender.id, task_id=task_id,
        deadline=parts[1] if len(parts) > 1 else None,
    )
    await _show_move_result(message, state, update_id, result)


async def continue_move(
    message: Message, bot: Bot, event_update: Update, state: FSMContext,
    task_move_service: TaskMoveService,
) -> None:
    draft = (await state.get_data()).get("move")
    sender = message.from_user
    if draft is None or sender is None or message.text is None:
        return
    result = await task_move_service.move(
        bot_id=bot.id, update_id=event_update.update_id, telegram_id=sender.id,
        task_id=draft.task_id, deadline=message.text, draft=draft,
    )
    await _show_move_result(message, state, event_update.update_id, result, ongoing=True)


async def invalid_move_button(query: CallbackQuery) -> None:
    await answer_button(query, _STALE)


async def move_button(
    query: CallbackQuery, callback_data: MoveTaskCallback, bot: Bot,
    event_update: Update, state: FSMContext, task_move_service: TaskMoveService,
) -> None:
    message = private_callback_message(query)
    if message is None:
        await invalid_move_button(query)
        return
    if await state.get_state() is not None:
        notice = "Не удалось открыть перенос. Попробуй ещё раз."
        try:
            recorded = await task_move_service.record_blocked(
                bot_id=bot.id, update_id=event_update.update_id
            )
            notice = _BUSY if recorded else None
        finally:
            await answer_button(query, notice)
        return
    notice = "Не удалось открыть перенос. Попробуй ещё раз."
    try:
        result = await task_move_service.move(
            bot_id=bot.id, update_id=event_update.update_id, telegram_id=query.from_user.id,
            task_id=callback_data.task_id, expected_version=callback_data.version,
        )
        notice = None
        if result is MoveRejected.STALE:
            notice = _STALE
        elif result is MoveRejected.UNAVAILABLE:
            notice = "Задача недоступна для переноса."
        elif isinstance(result, MovePrompt):
            await _show_move_result(message, state, event_update.update_id, result)
    finally:
        await answer_button(query, notice)
