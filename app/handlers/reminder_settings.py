import re
from dataclasses import dataclass
from secrets import token_urlsafe

from aiogram import F, Bot, Router
from aiogram.enums import ChatType, ContentType
from aiogram.filters import StateFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update

from app.handlers.replies import answer_button, private_callback_message, send_reply
from app.handlers.user_settings import (
    BUSY, RETRY, STALE, START_REQUIRED, SettingsAction, SettingsCallback, render_settings,
    settings_keyboard,
)
from app.services.user_settings import (
    ReminderAction, ReminderChange, ReminderResult, ReminderSnapshot, UserSettingsService,
)


INTERVALS = (5, 15, 30, 60, 120, 1440)
HEADING = "Настройки напоминаний"
INVALID_INTERVAL = "Введи целое число от 1 до 1440 минут."


class ReminderInterval(StatesGroup):
    choosing = State()


class ReminderCallback(CallbackData, prefix="ur"):
    action: ReminderAction
    signature: str


class IntervalCallback(CallbackData, prefix="ui"):
    token: str
    minutes: int


@dataclass(frozen=True, slots=True)
class IntervalDraft:
    token: str
    snapshot: ReminderSnapshot


def create_reminder_settings_router() -> Router:
    router = Router(name="reminder_settings")
    router.callback_query.register(
        open_reminders, SettingsCallback.filter(F.action == SettingsAction.REMINDERS)
    )
    router.callback_query.register(reminder_button, ReminderCallback.filter())
    router.callback_query.register(interval_button, IntervalCallback.filter())
    router.callback_query.register(invalid_button, F.data.regexp(r"^(?:ur|ui)(?::|$)"))
    router.message.register(
        enter_interval, StateFilter(ReminderInterval.choosing),
        F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot,
        F.content_type == ContentType.TEXT, ~F.text.regexp(r"^\s*/"),
    )
    return router


async def _show_reminders(
    message: Message, service: UserSettingsService, snapshot: ReminderSnapshot,
    *, telegram_id: int, bot_id: int, update_id: int, note: str = "",
) -> None:
    early = snapshot.before_minutes
    actions = [
        ("Выключить основное", ReminderAction.MAIN_OFF) if snapshot.main_enabled else (
            "Включить основное", ReminderAction.MAIN_ON
        ),
    ]
    if early is None:
        actions.append(("Включить раннее", ReminderAction.INTERVAL))
    else:
        actions.extend((
            ("Выключить раннее", ReminderAction.EARLY_OFF),
            ("Изменить интервал", ReminderAction.INTERVAL),
        ))
    actions.append(("Назад к настройкам", ReminderAction.BACK))
    keyboard = [
        [InlineKeyboardButton(text=label, callback_data=ReminderCallback(
            action=action, signature=service.reminder_signature(
                telegram_id=telegram_id, bot_id=bot_id, action=action, snapshot=snapshot,
            ),
        ).pack())]
        for label, action in actions
    ]
    text = "\n".join((
        HEADING,
        f"Основное: {'включено' if snapshot.main_enabled else 'выключено'}",
        f"Раннее: {'включено' if early is not None else 'выключено'}",
        f"Интервал: {'не задан' if early is None else f'{early} мин.'}",
        "Настройки применяются к новым задачам.",
    ))
    if note:
        text += f"\n\n{note}"
    await send_reply(
        message, text, update_id=update_id, reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard)
    )


async def open_reminders(
    query: CallbackQuery, bot: Bot, event_update: Update, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    if message is None or not (message.text or "").startswith("Настройки\nЧасовой пояс: "):
        await invalid_button(query)
        return
    notice = RETRY
    try:
        settings = await user_settings_service.get(query.from_user.id)
        if settings is None:
            notice = START_REQUIRED
            return
        await _show_reminders(
            message, user_settings_service, ReminderSnapshot.from_settings(settings),
            telegram_id=query.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
        )
        notice = None
    finally:
        await answer_button(query, notice)


async def invalid_button(query: CallbackQuery) -> None:
    await answer_button(query, STALE)


async def _ask_interval(message: Message, state: FSMContext, snapshot: ReminderSnapshot, update_id: int) -> None:
    draft = IntervalDraft(token_urlsafe(12), snapshot)
    await state.set_data({"reminder_interval": draft})
    await state.set_state(ReminderInterval.choosing)
    buttons = [
        InlineKeyboardButton(text=f"{value} мин.", callback_data=IntervalCallback(
            token=draft.token, minutes=value,
        ).pack())
        for value in INTERVALS
    ]
    cancel = InlineKeyboardButton(
        text="Отмена", callback_data=IntervalCallback(token=draft.token, minutes=0).pack()
    )
    text = "Укажи интервал для включения раннего напоминания." if snapshot.before_minutes is None else (
        "Укажи новый интервал раннего напоминания."
    )
    await send_reply(
        message, f"{text}\n{INVALID_INTERVAL}", update_id=update_id,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[buttons[:3], buttons[3:], [cancel]]),
    )


async def reminder_button(
    query: CallbackQuery, callback_data: ReminderCallback, bot: Bot, event_update: Update,
    state: FSMContext, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    if message is None or not (message.text or "").startswith(f"{HEADING}\n"):
        await invalid_button(query)
        return
    notice = RETRY
    keys = {"telegram_id": query.from_user.id, "bot_id": bot.id, "update_id": event_update.update_id}
    try:
        if callback_data.action is ReminderAction.BACK:
            settings = await user_settings_service.get(query.from_user.id)
            if settings is None:
                notice = START_REQUIRED
                return
            await send_reply(
                message, render_settings(settings, user_settings_service.clock()),
                update_id=event_update.update_id, reply_markup=settings_keyboard(),
            )
            notice = None
            return

        change = await user_settings_service.change_reminder(
            **keys, action=callback_data.action, signature=callback_data.signature,
            busy=await state.get_state() is not None,
        )
        notice = {
            ReminderResult.UNREGISTERED: START_REQUIRED,
            ReminderResult.STALE: STALE,
            ReminderResult.BUSY: BUSY,
        }.get(change.result)
        if change.snapshot is not None:
            if change.result is ReminderResult.CHOOSE_INTERVAL:
                await _ask_interval(message, state, change.snapshot, event_update.update_id)
            else:
                await _show_reminders(message, user_settings_service, change.snapshot, **keys)
    finally:
        await answer_button(query, notice)


async def _display_interval_result(
    message: Message, state: FSMContext, service: UserSettingsService,
    change: ReminderChange, *, telegram_id: int, bot_id: int, update_id: int,
) -> None:
    if change.result is ReminderResult.DUPLICATE:
        return
    if change.result is ReminderResult.INVALID:
        await send_reply(message, INVALID_INTERVAL, update_id=update_id)
        return
    await state.clear()
    if change.snapshot is None:
        await send_reply(message, START_REQUIRED, update_id=update_id)
        return
    note = {
        ReminderResult.STALE: "Настройки изменились. Используй обновлённые кнопки.",
        ReminderResult.UNCHANGED: "Этот интервал уже установлен.",
        ReminderResult.SAVED: "Интервал сохранён.",
    }[change.result]
    await _show_reminders(
        message, service, change.snapshot, telegram_id=telegram_id,
        bot_id=bot_id, update_id=update_id, note=note,
    )


async def _save_interval(
    message: Message, state: FSMContext, service: UserSettingsService,
    draft: IntervalDraft, minutes: int | None, *, telegram_id: int, bot_id: int, update_id: int,
) -> None:
    change = await service.change_reminder_interval(
        telegram_id=telegram_id, bot_id=bot_id, update_id=update_id,
        expected=draft.snapshot, minutes=minutes,
    )
    await _display_interval_result(
        message, state, service, change, telegram_id=telegram_id, bot_id=bot_id, update_id=update_id,
    )


async def enter_interval(
    message: Message, state: FSMContext, bot: Bot, event_update: Update,
    user_settings_service: UserSettingsService,
) -> None:
    draft = (await state.get_data()).get("reminder_interval")
    if not isinstance(draft, IntervalDraft) or message.from_user is None:
        return
    value = (message.text or "").strip()
    minutes = int(value) if re.fullmatch(r"[0-9]{1,4}", value) else None
    await _save_interval(
        message, state, user_settings_service, draft, minutes,
        telegram_id=message.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
    )


async def interval_button(
    query: CallbackQuery, callback_data: IntervalCallback, bot: Bot, event_update: Update,
    state: FSMContext, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    draft = (await state.get_data()).get("reminder_interval")
    if (
        message is None or await state.get_state() != ReminderInterval.choosing.state
        or not isinstance(draft, IntervalDraft) or draft.token != callback_data.token
        or callback_data.minutes not in (*INTERVALS, 0)
    ):
        await invalid_button(query)
        return
    if callback_data.minutes == 0:
        await state.clear()
        await answer_button(query, "Изменение интервала отменено.")
        return
    notice = RETRY
    try:
        await _save_interval(
            message, state, user_settings_service, draft, callback_data.minutes,
            telegram_id=query.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
        )
        notice = None
    finally:
        await answer_button(query, notice)
