from datetime import UTC, datetime, timedelta, timezone


class IndianDateTime:
    __IST_OFFSET = timedelta(hours=5, minutes=30, seconds=0, microseconds=0)
    __IST_TIMEZONE = timezone(__IST_OFFSET)

    @staticmethod
    def now() -> datetime:
        return datetime.now(UTC).astimezone(IndianDateTime.__IST_TIMEZONE)

    @staticmethod
    def fromisoformat(dt_str) -> datetime:
        dt = datetime.fromisoformat(dt_str)
        return dt.replace(tzinfo=IndianDateTime.__IST_TIMEZONE)

    @staticmethod
    def now_isoformat() -> str:
        return IndianDateTime.now().isoformat()

    @staticmethod
    def now_preety_isoformat() -> str:
        return IndianDateTime.now().strftime("%d-%m-%Y %H:%M:%S")

    @staticmethod
    # 2026-02-19 09:15:00+05:30 = timezone-aware datetime
    def from_timestamp(timestamp: int) -> datetime:
        dt = datetime.fromtimestamp(timestamp * 0.001, tz=UTC)
        return dt.astimezone(IndianDateTime.__IST_TIMEZONE)
