import logging
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from secrets import token_urlsafe
from zoneinfo import ZoneInfo

from aiogram import F, Bot, Router
from aiogram.enums import ChatType, ContentType
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, StateFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update

from app.database.models import UserSettings
from app.handlers.replies import answer_button, private_callback_message, send_reply
from app.services.user_settings import PRESET_ZONES, UserSettingsService, ZoneResult, ZoneSnapshot


logger = logging.getLogger(__name__)
START_REQUIRED = "Сначала зарегистрируйся с помощью /start."
STALE = "Кнопка устарела. Открой /settings заново."
BUSY = "Заверши текущий диалог или отмени его через /cancel."
RETRY = "Не удалось обработать кнопку. Попробуй ещё раз."
_DAYS = ("пн", "вт", "ср", "чт", "пт", "сб", "вс")


class TimezoneChange(StatesGroup):
    choosing = State()


class SettingsAction(StrEnum):
    CHANGE = "z"
    CLOSE = "x"
    REMINDERS = "r"
    MORNING = "m"
    WEEKLY = "w"


class SettingsCallback(CallbackData, prefix="us"):
    action: SettingsAction


class ZoneCallback(CallbackData, prefix="uz"):
    token: str
    choice: int


@dataclass(frozen=True, slots=True)
class ZoneDraft:
    token: str
    snapshot: ZoneSnapshot


def create_settings_router() -> Router:
    router = Router(name="user_settings")
    router.message.filter(F.chat.type == ChatType.PRIVATE, F.from_user, ~F.from_user.is_bot)
    router.message.register(show_settings, Command("settings"))
    router.message.register(
        enter_zone, StateFilter(TimezoneChange.choosing), F.content_type == ContentType.TEXT,
        ~F.text.regexp(r"^\s*/"),
    )
    router.callback_query.register(settings_button, SettingsCallback.filter())
    router.callback_query.register(zone_button, ZoneCallback.filter())
    router.callback_query.register(invalid_button, F.data.regexp(r"^(?:us|uz)(?::|$)"))
    return router


def zone_label(name: str, now: datetime) -> str:
    offset = now.astimezone(ZoneInfo(name)).strftime("%z")
    return f"{name} (UTC{offset[:3]}:{offset[3:]})"


def render_settings(settings: UserSettings, now: datetime) -> str:
    days = ", ".join(_DAYS[day - 1] for day in sorted(settings.morning_days)) or "дни не выбраны"
    early = settings.default_reminder_before_minutes
    return "\n".join((
        "Настройки",
        f"Часовой пояс: {zone_label(settings.timezone, now)}",
        f"Основное напоминание: {'включено' if settings.default_reminder_enabled else 'выключено'}",
        f"Раннее напоминание: {'выключено' if early is None else f'включено, за {early} мин.'}",
        f"Утренняя сводка: {'включена' if settings.morning_enabled else 'выключена'}, "
        f"{settings.morning_time:%H:%M}, {days}",
        f"Недельная сводка: {'включена' if settings.weekly_enabled else 'выключена'}, "
        f"{_DAYS[settings.weekly_day - 1]}, {settings.weekly_time:%H:%M}",
        "",
        "Отправками управляет запущенный планировщик.",
    ))


async def show_settings(
    message: Message, event_update: Update, user_settings_service: UserSettingsService,
) -> None:
    sender = message.from_user
    if sender is None:
        return
    settings = await user_settings_service.get(sender.id)
    if settings is None:
        await send_reply(message, START_REQUIRED, update_id=event_update.update_id)
        return
    await send_reply(
        message, render_settings(settings, user_settings_service.clock()),
        update_id=event_update.update_id, reply_markup=settings_keyboard(),
    )


def settings_keyboard() -> InlineKeyboardMarkup:
    buttons = [
        InlineKeyboardButton(text=label, callback_data=SettingsCallback(action=action).pack())
        for label, action in (
            ("Изменить часовой пояс", SettingsAction.CHANGE),
            ("Настроить напоминания", SettingsAction.REMINDERS),
            ("Настроить утреннюю сводку", SettingsAction.MORNING),
            ("Настроить недельную сводку", SettingsAction.WEEKLY),
            ("Закрыть", SettingsAction.CLOSE),
        )
    ]
    return InlineKeyboardMarkup(inline_keyboard=[buttons])


async def invalid_button(query: CallbackQuery) -> None:
    await answer_button(query, STALE)


async def settings_button(
    query: CallbackQuery, callback_data: SettingsCallback, bot: Bot, event_update: Update,
    state: FSMContext, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    if message is None or not (message.text or "").startswith("Настройки\nЧасовой пояс: "):
        await invalid_button(query)
        return
    notice = RETRY
    try:
        if callback_data.action is SettingsAction.CLOSE:
            try:
                await message.edit_text("Настройки закрыты.", parse_mode=None, reply_markup=None)
            except TelegramBadRequest as error:
                notice = None if "message is not modified" in error.message.lower() else STALE
            except (TelegramAPIError, OSError) as error:
                logger.warning("Closing settings failed (%s)", type(error).__name__)
            else:
                notice = None
            return

        result = await user_settings_service.begin(
            telegram_id=query.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
            busy=await state.get_state() is not None,
        )
        if isinstance(result, ZoneResult):
            notice = START_REQUIRED if result is ZoneResult.UNREGISTERED else (
                BUSY if result is ZoneResult.BUSY else None
            )
            return
        draft = ZoneDraft(token_urlsafe(12), result)
        await state.set_data({"zone": draft})
        await state.set_state(TimezoneChange.choosing)
        now = user_settings_service.clock()
        keyboard = [
            [InlineKeyboardButton(text=zone_label(name, now), callback_data=ZoneCallback(
                token=draft.token, choice=index,
            ).pack())]
            for index, name in enumerate(PRESET_ZONES)
        ]
        keyboard.append([InlineKeyboardButton(
            text="Отмена", callback_data=ZoneCallback(token=draft.token, choice=-1).pack(),
        )])
        await send_reply(
            message, f"Текущий пояс: {zone_label(result.timezone, now)}.\n"
            "Выбери пояс или введи IANA-идентификатор, например Europe/Berlin.",
            update_id=event_update.update_id, reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard),
        )
        notice = None
    finally:
        await answer_button(query, notice)


async def _save_zone(
    message: Message, state: FSMContext, service: UserSettingsService, draft: ZoneDraft,
    *, telegram_id: int, bot_id: int, update_id: int, value: str,
) -> None:
    result = await service.change_timezone(
        telegram_id=telegram_id, bot_id=bot_id, update_id=update_id,
        expected=draft.snapshot, value=value,
    )
    if result is ZoneResult.DUPLICATE:
        return
    if result is ZoneResult.INVALID:
        reply = "Неизвестный или неподходящий пояс. Введи IANA-идентификатор, например Europe/Berlin."
    else:
        await state.clear()
        if result is ZoneResult.STALE:
            reply = "Настройки изменились. Открой /settings заново."
        elif result is ZoneResult.UNREGISTERED:
            reply = START_REQUIRED
        else:
            label = zone_label(value, service.clock())
            reply = f"Часовой пояс изменён: {label}." if result is ZoneResult.SAVED else (
                f"Этот часовой пояс уже установлен: {label}."
            )
    await send_reply(message, reply, update_id=update_id)


async def enter_zone(
    message: Message, state: FSMContext, bot: Bot, event_update: Update,
    user_settings_service: UserSettingsService,
) -> None:
    draft = (await state.get_data()).get("zone")
    if isinstance(draft, ZoneDraft) and message.from_user is not None and message.text is not None:
        await _save_zone(
            message, state, user_settings_service, draft, value=message.text.strip(),
            telegram_id=message.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
        )


async def zone_button(
    query: CallbackQuery, callback_data: ZoneCallback, state: FSMContext, bot: Bot,
    event_update: Update, user_settings_service: UserSettingsService,
) -> None:
    message = private_callback_message(query)
    draft = (await state.get_data()).get("zone")
    if (
        message is None or await state.get_state() != TimezoneChange.choosing.state
        or not isinstance(draft, ZoneDraft) or draft.token != callback_data.token
        or not -1 <= callback_data.choice < len(PRESET_ZONES)
    ):
        await invalid_button(query)
        return
    if callback_data.choice == -1:
        await state.clear()
        await answer_button(query, "Изменение часового пояса отменено.")
        return
    notice = RETRY
    try:
        await _save_zone(
            message, state, user_settings_service, draft, value=PRESET_ZONES[callback_data.choice],
            telegram_id=query.from_user.id, bot_id=bot.id, update_id=event_update.update_id,
        )
        notice = None
    finally:
        await answer_button(query, notice)
