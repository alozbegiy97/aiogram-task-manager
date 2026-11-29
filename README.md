# Telegram-бот для задач

Бот принимает задачи на русском языке, показывает сроки в часовом поясе пользователя и отправляет напоминания и сводки. Работает в личных чатах через long polling.

- `/start` регистрирует пользователя, `/cancel` отменяет диалог.
- `/tasks` и `/today` показывают открытые задачи и задачи на сегодня.
- `/done [номер]` выполняет задачу, `/del [номер]` открывает подтверждение удаления. Без номера команды открывают список выбора.
- `/move номер` переносит срок. Можно использовать кнопку в списке или написать «перенеси задачу #77 на завтра в 10:00».
- `/settings` меняет часовой пояс, настройки напоминаний и расписания сводок.

[Screenshots](#screenshots)

## Запуск через Docker Compose на Windows 11

1. Откройте PowerShell в корне проекта. Запустите Docker Desktop в режиме Linux-контейнеров. Проверьте команды `docker version` и `docker compose version`. [Установка Docker Desktop на Windows](https://docs.docker.com/desktop/setup/install/windows-install/).
2. Если `.env` ещё нет, создайте его командой `Copy-Item .env.example .env`. Выполните команды ниже и впишите полученную шестнадцатеричную строку в `POSTGRES_PASSWORD`.

   ```powershell
   $passwordBytes = New-Object byte[] 24
   $random = [Security.Cryptography.RandomNumberGenerator]::Create()
   try { $random.GetBytes($passwordBytes) } finally { $random.Dispose() }
   [BitConverter]::ToString($passwordBytes).Replace('-', '')
   ```

3. Для ручной проверки создайте отдельного тестового бота у `@BotFather` и сохраните токен только в локальном `.env` как `TELEGRAM_BOT_TOKEN`. Для запуска одной БД и автоматических тестов оставьте токен пустым. Один токен может использовать только один запущенный процесс polling.
4. Соберите и запустите сервисы.

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps --all
docker compose logs --tail 100 bot scheduler
```

`postgres` использует PostgreSQL 17, именованный том и порт `127.0.0.1:55432`. При занятом порте измените `POSTGRES_PORT` в `.env`. Контейнеры приложения подключаются внутри сети Compose. Одноразовый сервис `migrate` ждёт готовности базы и выполняет `alembic upgrade head`. Сервисы `bot` и `scheduler` стартуют после успешной миграции. Состояние `Exited (0)` у `migrate` ожидаемо. [Порядок запуска в Docker Compose](https://docs.docker.com/compose/how-tos/startup-order/).

Запуск только PostgreSQL и миграций подходит для проверки с пустым токеном.

```powershell
docker compose up -d --wait postgres
docker compose run --rm --build --no-deps migrate
```

`docker compose down` останавливает окружение и сохраняет данные. Опция `--volumes` удаляет том PostgreSQL и подходит только для одноразового стенда. PostgreSQL читает `POSTGRES_PASSWORD` при первой инициализации тома. При смене пароля для существующей базы сначала измените пароль роли PostgreSQL, затем обновите `.env` и пересоздайте контейнеры.

## Запуск Python непосредственно на Windows

Понадобится Python 3.12+ и локальная PostgreSQL. Для работы с БД из Compose подготовьте `.env` по инструкции выше и запустите только `postgres`. Шаблон использует локальный `POSTGRES_PORT`. Для отдельной установки PostgreSQL укажите в `.env` свой `DATABASE_URL` вида `postgresql+asyncpg://имя:пароль@127.0.0.1:порт/база` и создайте пустую базу с этим владельцем.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[test]'
docker compose up -d --wait postgres
.\.venv\Scripts\python.exe -m alembic upgrade head
.\.venv\Scripts\python.exe -m alembic check
```

С настроенным тестовым токеном запустите `.\.venv\Scripts\python.exe -m app` и `.\.venv\Scripts\python.exe -m app.scheduler` в двух окнах PowerShell из корня проекта. Остановить процессы можно через Ctrl+C. Если контейнеры бота и планировщика запущены, сначала остановите их командой `docker compose stop bot scheduler`.

## Код и проверки

- `app/handlers` — команды, inline-кнопки и диалоги.
- `app/services`, `app/repositories`, `app/database` — бизнес-логика, запросы и модели.
- `app/scheduler.py` — обработка очередей PostgreSQL. Обычный интервал проверки — 2 секунды.
- `migrations` и `tests` — схема и автоматические проверки.

В [TESTING.md](TESTING.md) описаны ручные сценарии, запуск тестов в PowerShell и пробное восстановление базы. Храните `.env`, секреты и резервные копии вне Git. Перед первым коммитом проверьте список подготовленных файлов через `git status --short` и содержимое индекса через `git diff --cached`.

## Screenshots

### Getting started

**Welcome** — The bot greets a returning user and explains how to add a task.

![A returning user opens the bot with /start](assets/screenshots/01-start.png)

### Task views

**Open tasks** — Pending and overdue tasks with inline actions.

![Open and overdue tasks with complete, reschedule, and delete buttons](assets/screenshots/02-tasks.png)

**Today's tasks** — Tasks due on the current local day.

![The /today response lists tasks due today](assets/screenshots/03-today.png)

### Reminders and controls

**Deadline reminder** — The bot sends a notification when a task is due.

![A task confirmation followed by a deadline reminder](assets/screenshots/05-reminder.png)

**Command menu** — Telegram shows the commands and their descriptions.

![Telegram's command menu with Russian descriptions](assets/screenshots/06-command-menu.png)

**Settings** — Time zone, reminders, and summary schedules in one place.

![Time zone, reminder, and summary settings in the bot chat](assets/screenshots/07-settings-readme.png)
