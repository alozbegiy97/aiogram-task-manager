import argparse
import asyncio
import json
from dataclasses import asdict

from app.config.settings import DatabaseSettings
from app.database.connection import create_database
from app.services.reminder_backfill import DEFAULT_BATCH_SIZE, MAX_BATCH_SIZE, backfill_reminders


async def run(batch_size: int) -> int:
    database = create_database(DatabaseSettings())
    try:
        stats = await backfill_reminders(database.session_factory, batch_size=batch_size)
    finally:
        await database.engine.dispose()
    print(json.dumps(asdict(stats)))
    return int(bool(stats.errors))


def main() -> int:
    parser = argparse.ArgumentParser(description="Populate missing reminder jobs for open tasks.")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= MAX_BATCH_SIZE:
        parser.error(f"--batch-size must be between 1 and {MAX_BATCH_SIZE}")
    return asyncio.run(run(args.batch_size))


if __name__ == "__main__":
    raise SystemExit(main())
