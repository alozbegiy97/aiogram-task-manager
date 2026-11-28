import logging
from datetime import UTC

from aiogram import Bot, F, Router
from aiogram.enums import ChatType
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, CommandObject
from aiogram.filters.callback_data import CallbackData
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update
from sqlalchemy.exc import SQLAlchemyError

from app.database.models import TaskStatus
from app.handlers.replies import answer_button, private_callback_message, send_reply
from app.handlers.task_actions import TaskActionCallback, TaskButtonAction, task_action_button, task_buttons
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_views import PageDirection, StaleTaskPage, TaskPage, TaskView, TaskViewService


logger = logging.getLogger(__name__)
START_REQUIRED = "Сначала зарегистрируйся с помощью /start."
STALE_BUTTON = "Страница устарела. Вызови команду ещё раз."
COMMAND_VIEWS = {
    "tasks": TaskView.OPEN,
    "today": TaskView.TODAY,
    "done": TaskView.DONE,
    "del": TaskView.DELETE,
}


class TaskPageCallback(CallbackData, prefix="tp"):
    view: TaskView
    direction: PageDirection
    anchor_id: int
    day_key: int


class CompleteChoiceCallback(CallbackData, prefix="td"):
    task_id: int


def create_task_views_router() -> Router:
    router = Router(name="task_views")
    private = (F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot)
    router.message.register(show_tasks, *private, Command("tasks", "today"))
    router.message.register(show_tasks, *private, Command("done", "del", magic=~F.args))
    router.callback_query.register(navigate_tasks, TaskPageCallback.filter())
    router.callback_query.register(complete_choice, CompleteChoiceCallback.filter())
    router.callback_query.register(reject_task_button, F.data.regexp(r"^(?:tp|td)(?::|$)"))
    return router


def render_page(page: TaskPage, view: TaskView) -> tuple[str, InlineKeyboardMarkup | None]:
    if not page.tasks:
        empty = {
            TaskView.TODAY: "На сегодня задач нет.",
            TaskView.DELETE: "Нет задач для удаления.",
        }
        return empty.get(view, "Открытых задач нет."), None

    heading = {
        TaskView.DONE: "Выбери задачу для выполнения",
        TaskView.DELETE: "Выбери задачу для удаления",
    }.get(view, f"Задачи на {page.day:%d.%m.%Y}" if page.day else "Открытые задачи")
    lines = [heading]
    now_utc = page.now.astimezone(UTC)
    for task in page.tasks:
        if task.status == TaskStatus.COMPLETED:
            status = "✅ Выполнена"
        elif task.due_at.astimezone(UTC) < now_utc:
            status = "🔴 Просрочена"
        else:
            status = "▫️ Открыта"
        title = " ".join(task.title.split())
        # Five previews of up to 300 code points fit even with two UTF-16 units per character.
        if len(title) > 300:
            title = title[:299] + "…"
        local_due = task.due_at.astimezone(page.now.tzinfo)
        lines.append(f"#{task.id} {title}\n{local_due:%d.%m.%Y %H:%M} · {status}")

    day_key = page.day.toordinal() if page.day else 0
    buttons = []
    if page.has_previous:
        buttons.append(InlineKeyboardButton(text="← Назад", callback_data=TaskPageCallback(
            view=view, direction=PageDirection.PREVIOUS, anchor_id=page.tasks[0].id, day_key=day_key,
        ).pack()))
    if page.has_next:
        buttons.append(InlineKeyboardButton(text="Далее →", callback_data=TaskPageCallback(
            view=view, direction=PageDirection.NEXT, anchor_id=page.tasks[-1].id, day_key=day_key,
        ).pack()))
    keyboard = [buttons] if buttons else []
    for task in page.tasks:
        if view is TaskView.DONE:
            keyboard.append([InlineKeyboardButton(
                text=f"#{task.id} Выполнить", callback_data=CompleteChoiceCallback(task_id=task.id).pack(),
            )])
        elif view is TaskView.DELETE:
            keyboard.append([InlineKeyboardButton(
                text=f"#{task.id} Удалить", callback_data=TaskActionCallback(
                    action=TaskButtonAction.DELETE, task_id=task.id,
                ).pack(),
            )])
        else:
            keyboard.append(task_buttons(task))
    return "\n\n".join(lines), InlineKeyboardMarkup(inline_keyboard=keyboard)


async def show_tasks(
    message: Message, command: CommandObject, event_update: Update, task_view_service: TaskViewService,
) -> None:
    sender = message.from_user
    if sender is None:
        return
    view = COMMAND_VIEWS[command.command]
    page = await task_view_service.page(sender.id, view)
    text, markup = render_page(page, view) if page else (START_REQUIRED, None)
    await send_reply(message, text, update_id=event_update.update_id, reply_markup=markup)


async def reject_task_button(query: CallbackQuery) -> None:
    await answer_button(query, STALE_BUTTON)


async def navigate_tasks(
    query: CallbackQuery, callback_data: TaskPageCallback, task_view_service: TaskViewService,
) -> None:
    # Only edit the sender's own private chat, even if the callback data is forged.
    message = private_callback_message(query)
    sender = query.from_user
    if message is None:
        await reject_task_button(query)
        return

    notice = "Не удалось загрузить задачи. Попробуй ещё раз."
    try:
        page = await task_view_service.page(
            sender.id, callback_data.view, anchor_id=callback_data.anchor_id,
            direction=callback_data.direction, day_key=callback_data.day_key,
        )
        if page is None:
            notice = START_REQUIRED
            return
        text, markup = render_page(page, callback_data.view)
        await message.edit_text(text, parse_mode=None, reply_markup=markup)
        notice = None
    except StaleTaskPage:
        notice = STALE_BUTTON
    except TelegramBadRequest as error:
        if "message is not modified" in error.message.lower():
            notice = None
        else:
            notice = STALE_BUTTON
    except TelegramAPIError as error:
        logger.warning("Task page edit failed (%s)", type(error).__name__)
    finally:
        await answer_button(query, notice)


async def complete_choice(
    query: CallbackQuery, callback_data: CompleteChoiceCallback, bot: Bot, event_update: Update,
    task_action_service: TaskActionService, task_view_service: TaskViewService,
) -> None:
    result = await task_action_button(
        query, TaskActionCallback(action=TaskButtonAction.DONE, task_id=callback_data.task_id),
        bot, event_update, task_action_service,
    )
    if result is not TaskActionResult.COMPLETED:
        return

    # The write has committed. Refreshing the original message is best effort.
    message = private_callback_message(query)
    if message is None:
        return
    try:
        page = await task_view_service.page(query.from_user.id, TaskView.DONE)
        if page is not None:
            text, markup = render_page(page, TaskView.DONE)
            await message.edit_text(text, parse_mode=None, reply_markup=markup)
    except (SQLAlchemyError, TelegramAPIError, OSError) as error:
        logger.warning("Task selection refresh failed (%s)", type(error).__name__)
