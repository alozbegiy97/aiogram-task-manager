import re
from enum import StrEnum

from aiogram import F, Bot, Router
from aiogram.enums import ChatType
from aiogram.filters import Command, CommandObject
from aiogram.filters.callback_data import CallbackData
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update

from app.database.models import Task, TaskStatus
from app.handlers.replies import answer_button, private_callback_message, send_reply
from app.handlers.task_move import MoveTaskCallback
from app.services.task_actions import MAX_TASK_ID, TaskActionResult, TaskActionService, TaskSnapshot


NOT_FOUND = "Задача не найдена."
STALE = "Подтверждение устарело. Открой удаление заново."
RETRY = "Не удалось обработать действие. Попробуй ещё раз."


class TaskButtonAction(StrEnum):
    DONE = "d"
    DELETE = "x"


class TaskActionCallback(CallbackData, prefix="ta"):
    action: TaskButtonAction
    task_id: int


class DeleteTaskCallback(CallbackData, prefix="tc"):
    confirm: bool
    token: str


def task_buttons(task: Task) -> list[InlineKeyboardButton]:
    buttons = []
    if task.status == TaskStatus.PENDING:
        buttons.append(InlineKeyboardButton(
            text=f"#{task.id} Выполнить",
            callback_data=TaskActionCallback(action=TaskButtonAction.DONE, task_id=task.id).pack(),
        ))
        buttons.append(InlineKeyboardButton(
            text=f"#{task.id} Перенести",
            callback_data=MoveTaskCallback(task_id=task.id, version=task.schedule_version).pack(),
        ))
    if task.status in {TaskStatus.PENDING, TaskStatus.COMPLETED}:
        buttons.append(InlineKeyboardButton(
            text=f"#{task.id} Удалить",
            callback_data=TaskActionCallback(action=TaskButtonAction.DELETE, task_id=task.id).pack(),
        ))
    return buttons


def create_task_actions_router() -> Router:
    router = Router(name="task_actions")
    router.message.register(
        task_action_command, F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot,
        Command("done", "del", magic=F.args),
    )
    router.callback_query.register(task_action_button, TaskActionCallback.filter())
    router.callback_query.register(delete_task_button, DeleteTaskCallback.filter())
    router.callback_query.register(
        reject_action_button, F.data.regexp(r"^(?:ta|tc)(?::|$)")
    )
    return router


def result_text(result: TaskActionResult, task_id: int | None) -> str | None:
    if result is TaskActionResult.COMPLETED:
        return f"Задача #{task_id} выполнена."
    if result is TaskActionResult.ALREADY_COMPLETED:
        return f"Задача #{task_id} уже выполнена."
    if result is TaskActionResult.DELETED:
        return f"Задача #{task_id} удалена."
    if result is TaskActionResult.NOT_FOUND:
        return NOT_FOUND
    if result is TaskActionResult.STALE:
        return STALE
    return None


async def send_confirmation(
    message: Message, token: str, snapshot: TaskSnapshot, update_id: int,
) -> None:
    title = snapshot.title
    if len(title) > 1500:
        title = title[:1499] + "…"
    buttons = [
        InlineKeyboardButton(text=label, callback_data=DeleteTaskCallback(
            confirm=confirm, token=token
        ).pack())
        for label, confirm in (("Подтвердить удаление", True), ("Отмена", False))
    ]
    await send_reply(
        message, f"Удалить задачу #{snapshot.id}?\n{title}", update_id=update_id,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[buttons]),
    )


async def task_action_command(
    message: Message, command: CommandObject, bot: Bot, event_update: Update,
    task_action_service: TaskActionService,
) -> None:
    sender = message.from_user
    if sender is None:
        return
    argument = (command.args or "").strip()
    task_id = int(argument) if re.fullmatch(r"[0-9]{1,19}", argument) else 0
    update_id = event_update.update_id
    if not 1 <= task_id <= MAX_TASK_ID:
        await send_reply(
            message, f"Укажи номер задачи: /{command.command} 77. Для выбора из списка введи /{command.command}.",
            update_id=update_id,
        )
        return
    if command.command == "del":
        prepared = await task_action_service.prepare_delete(
            bot_id=bot.id, telegram_id=sender.id, task_id=task_id
        )
        if prepared is None:
            await send_reply(message, NOT_FOUND, update_id=update_id)
        else:
            await send_confirmation(message, *prepared, update_id)
        return
    result = await task_action_service.complete(
        bot_id=bot.id, update_id=update_id, telegram_id=sender.id, task_id=task_id
    )
    if text := result_text(result, task_id):
        await send_reply(message, text, update_id=update_id)


async def reject_action_button(query: CallbackQuery) -> None:
    await answer_button(query, STALE)


async def task_action_button(
    query: CallbackQuery, callback_data: TaskActionCallback, bot: Bot, event_update: Update,
    task_action_service: TaskActionService,
) -> TaskActionResult | None:
    message = private_callback_message(query)
    if message is None:
        await reject_action_button(query)
        return None
    telegram_id = query.from_user.id
    task_id = callback_data.task_id
    notice = RETRY
    try:
        if callback_data.action is TaskButtonAction.DELETE:
            prepared = await task_action_service.prepare_delete(
                bot_id=bot.id, telegram_id=telegram_id, task_id=task_id
            )
            notice = NOT_FOUND
            if prepared is not None:
                await send_confirmation(message, *prepared, event_update.update_id)
                notice = None
            return None
        result = await task_action_service.complete(
            bot_id=bot.id, update_id=event_update.update_id,
            telegram_id=telegram_id, task_id=task_id,
        )
        notice = result_text(result, task_id)
        return result
    finally:
        await answer_button(query, notice)


async def delete_task_button(
    query: CallbackQuery, callback_data: DeleteTaskCallback, bot: Bot, event_update: Update,
    task_action_service: TaskActionService,
) -> None:
    if private_callback_message(query) is None:
        await reject_action_button(query)
        return
    keys = {"bot_id": bot.id, "telegram_id": query.from_user.id, "token": callback_data.token}
    notice = RETRY
    try:
        if callback_data.confirm:
            result, task_id = await task_action_service.confirm_delete(
                **keys, update_id=event_update.update_id
            )
            notice = result_text(result, task_id)
        else:
            cancelled = task_action_service.cancel_delete(**keys)
            notice = "Удаление отменено." if cancelled else STALE
    finally:
        await answer_button(query, notice)
