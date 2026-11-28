import re
from dataclasses import dataclass, replace
from datetime import time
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
    SummaryAction, SummaryChange, SummaryKind, SummaryResult, SummarySnapshot, UserSettingsService,
)


HEADINGS = {SummaryKind.MORNING: "Утренняя сводка", SummaryKind.WEEKLY: "Недельная сводка"}
DAYS = ("Понедельник", "Вторник", "Среда", "Четверг", "Пятница", "Суббота", "Воскресенье")
TIME_PROMPT = "Введи локальное время в формате HH:MM, от 00:00 до 23:59."
DAYS_REQUIRED = "Выбери хотя бы один день."
SAVE_DAYS = 128
CANCEL_DAYS = 129


class SummaryEdit(StatesGroup):
    time = State()
    days = State()


class SummaryCallback(CallbackData, prefix="ss"):
    kind: SummaryKind
    action: SummaryAction
    signature: str


class SummaryDaysCallback(CallbackData, prefix="sd"):
    token: str
    choice: int


@dataclass(frozen=True, slots=True)
class SummaryDraft:
    snapshot: SummarySnapshot
    token: str = ""
    mask: int = 0


def create_summary_settings_router() -> Router:
    router = Router(name="summary_settings")
    router.callback_query.register(
        open_summary, SettingsCallback.filter((F.action == SettingsAction.MORNING) | (F.action == SettingsAction.WEEKLY))
    )
    router.callback_query.register(summary_button, SummaryCallback.filter())
    router.callback_query.register(days_button, SummaryDaysCallback.filter())
    router.callback_query.register(invalid_button, F.data.regexp(r"^(?:ss|sd)(?::|$)"))
    router.message.register(
        enter_time, StateFilter(SummaryEdit.time), F.chat.type == ChatType.PRIVATE,
        F.from_user, ~F.from_user.is_bot, F.content_type == ContentType.TEXT, ~F.text.regexp(r"^\s*/"),
    )
    return router


async def invalid_button(query: CallbackQuery) -> None:
    await answer_button(query, STALE)


def parse_summary_time(text: str) -> time | None:
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", text.strip()):
        return None
    return time.fromisoformat(text.strip())


async def _show_summary(
    message: Message, service: UserSettingsService, snapshot: SummarySnapshot,
    *, telegram_id: int, bot_id: int, update_id: int, note: str = "",
) -> None:
    actions = [
        ("Выключить", SummaryAction.DISABLE) if snapshot.enabled else ("Включить", SummaryAction.ENABLE),
        ("Изменить время", SummaryAction.TIME),
        ("Выбрать дни" if snapshot.kind is SummaryKind.MORNING else "Выбрать день", SummaryAction.DAYS),
        ("Назад к настройкам", SummaryAction.BACK),
    ]
    keyboard = [
        [InlineKeyboardButton(text=label, callback_data=SummaryCallback(
            kind=snapshot.kind, action=action, signature=service.summary_signature(
                telegram_id=telegram_id, bot_id=bot_id, action=action, snapshot=snapshot,
            ),
        ).pack())]
        for label, action in actions
    ]
    days = ", ".join(DAYS[day - 1].lower() for day in snapshot.days) or "не выбраны"
    text = (
        f"{HEADINGS[snapshot.kind]}\nСтатус: {'включена' if snapshot.enabled else 'выключена'}\n"
        f"Локальное время: {snapshot.local_time:%H:%M}\n"
        f"{'Дни' if snapshot.kind is SummaryKind.MORNING else 'День'}: {days}\n"
        "Сводка отправляется по этому расписанию, когда включена и планировщик запущен."
    )
    if note:
        text += f"\n\n{note}"
    await send_reply(
        message, text, update_id=update_id, reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard),
    )


def _callback_keys(query: CallbackQuery, bot: Bot, event_update: Update) -> dict[str, int]:
    return {"telegram_id": query.from_user.id, "bot_id": bot.id, "update_id": event_update.update_id}


async def open_summary(
    query: CallbackQuery, callback_data: SettingsCallback, bot: Bot, event_update: Update,
    user_settings_service: UserSettingsService,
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
        kind = SummaryKind.MORNING if callback_data.action is SettingsAction.MORNING else SummaryKind.WEEKLY
        await _show_summary(
            message, user_settings_service, SummarySnapshot.from_settings(settings, kind),
            **_callback_keys(query, bot, event_update),
        )
        notice = None
    finally:
        await answer_button(query, notice)


async def _show_day_picker(message: Message, state: FSMContext, draft: SummaryDraft, update_id: int) -> None:
    draft = replace(draft, token=token_urlsafe(12))
    await state.set_data({"summary": draft})
    await state.set_state(SummaryEdit.days)
    morning = draft.snapshot.kind is SummaryKind.MORNING

    def button(label: str, choice: int) -> InlineKeyboardButton:
        return InlineKeyboardButton(
            text=label, callback_data=SummaryDaysCallback(token=draft.token, choice=choice).pack(),
        )

    keyboard = []
    for index, day in enumerate(DAYS):
        bit = 1 << index
        label = f"{'✓ ' if draft.mask & bit else ''}{day}"
        keyboard.append([button(label, draft.mask ^ bit if morning else bit)])
    if morning:
        keyboard.append([button("Будни", 31), button("Все дни", 127)])
    keyboard.append([button("Сохранить", SAVE_DAYS), button("Отмена", CANCEL_DAYS)])
    await send_reply(
        message, "Выбери дни для сводки." if morning else "Выбери один день для сводки.",
        update_id=update_id, reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard),
    )


async def summary_button(
    query: CallbackQuery, callback_data: SummaryCallback, bot: Bot, event_update: Update,
    state: FSMContext, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    if message is None or not (message.text or "").startswith(f"{HEADINGS[callback_data.kind]}\n"):
        await invalid_button(query)
        return
    notice = RETRY
    keys = _callback_keys(query, bot, event_update)
    try:
        if callback_data.action is SummaryAction.BACK:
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

        change = await user_settings_service.change_summary(
            **keys, kind=callback_data.kind, action=callback_data.action,
            signature=callback_data.signature, busy=await state.get_state() is not None,
        )
        notice = {
            SummaryResult.UNREGISTERED: START_REQUIRED, SummaryResult.BUSY: BUSY,
            SummaryResult.STALE: STALE, SummaryResult.INVALID: DAYS_REQUIRED,
        }.get(change.result)
        snapshot = change.snapshot
        if snapshot is None or notice:
            return
        if change.result is SummaryResult.EDIT:
            if callback_data.action is SummaryAction.TIME:
                await state.set_data({"summary": SummaryDraft(snapshot)})
                await state.set_state(SummaryEdit.time)
                await send_reply(message, TIME_PROMPT, update_id=event_update.update_id)
            else:
                mask = sum(1 << (day - 1) for day in snapshot.days)
                await _show_day_picker(message, state, SummaryDraft(snapshot, mask=mask), event_update.update_id)
        else:
            await _show_summary(message, user_settings_service, snapshot, **keys)
    finally:
        await answer_button(query, notice)


async def _finish_edit(
    message: Message, state: FSMContext, service: UserSettingsService,
    change: SummaryChange, *, telegram_id: int, bot_id: int, update_id: int,
) -> None:
    if change.result is SummaryResult.DUPLICATE:
        return
    await state.clear()
    if change.snapshot is None:
        await send_reply(message, START_REQUIRED, update_id=update_id)
        return
    note = {
        SummaryResult.SAVED: "Настройки сохранены.",
        SummaryResult.UNCHANGED: "Настройки уже установлены.",
        SummaryResult.STALE: "Настройки изменились. Используй обновлённые кнопки.",
    }[change.result]
    await _show_summary(
        message, service, change.snapshot, telegram_id=telegram_id, bot_id=bot_id,
        update_id=update_id, note=note,
    )


async def enter_time(
    message: Message, bot: Bot, event_update: Update, state: FSMContext,
    user_settings_service: UserSettingsService,
) -> None:
    draft = (await state.get_data()).get("summary")
    if not isinstance(draft, SummaryDraft) or message.from_user is None:
        return
    keys = {"telegram_id": message.from_user.id, "bot_id": bot.id, "update_id": event_update.update_id}
    change = await user_settings_service.save_summary(
        **keys, expected=draft.snapshot, action=SummaryAction.TIME,
        local_time=parse_summary_time(message.text or ""),
    )
    if change.result is SummaryResult.INVALID:
        await send_reply(message, TIME_PROMPT, update_id=event_update.update_id)
    else:
        await _finish_edit(message, state, user_settings_service, change, **keys)


async def days_button(
    query: CallbackQuery, callback_data: SummaryDaysCallback, bot: Bot, event_update: Update,
    state: FSMContext, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    draft = (await state.get_data()).get("summary")
    if (
        message is None or await state.get_state() != SummaryEdit.days.state
        or not isinstance(draft, SummaryDraft) or draft.token != callback_data.token
        or not 0 <= callback_data.choice <= CANCEL_DAYS
    ):
        await invalid_button(query)
        return

    choice = callback_data.choice
    notice = RETRY
    keys = _callback_keys(query, bot, event_update)
    try:
        if choice == CANCEL_DAYS:
            await state.clear()
            notice = "Изменение сводки отменено."
        elif choice == SAVE_DAYS:
            days = tuple(day for day in range(1, 8) if draft.mask & (1 << (day - 1)))
            change = await user_settings_service.save_summary(
                **keys, expected=draft.snapshot, action=SummaryAction.DAYS, days=days,
            )
            if change.result is SummaryResult.INVALID:
                notice = DAYS_REQUIRED
            else:
                await _finish_edit(message, state, user_settings_service, change, **keys)
                notice = None
        elif draft.snapshot.kind is SummaryKind.WEEKLY and choice.bit_count() != 1:
            notice = STALE
        else:
            await _show_day_picker(message, state, replace(draft, mask=choice), event_update.update_id)
            notice = None
    finally:
        await answer_button(query, notice)
