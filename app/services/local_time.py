from datetime import UTC, datetime
from zoneinfo import ZoneInfo


def local_time_candidates(wall_time: datetime, zone: ZoneInfo) -> dict[datetime, datetime]:
    """Map valid UTC instants to the corresponding local readings of a naive wall time."""
    candidates: dict[datetime, datetime] = {}
    for fold in (0, 1):
        local = wall_time.replace(tzinfo=zone, fold=fold)
        instant = local.astimezone(UTC)
        if instant.astimezone(zone).replace(tzinfo=None) == wall_time:
            candidates.setdefault(instant, local)
    return candidates
