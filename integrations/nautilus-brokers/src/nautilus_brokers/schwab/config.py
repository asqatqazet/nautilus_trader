from nautilus_trader.config import LiveDataClientConfig, LiveExecClientConfig, PositiveFloat
from nautilus_trader.model.identifiers import Venue

VENUE = Venue("SCHWAB")


class SchwabDataClientConfig(LiveDataClientConfig, frozen=True):
    symbols: tuple[str, ...] = ()
    poll_interval_secs: PositiveFloat = 3.0


class SchwabExecClientConfig(LiveExecClientConfig, frozen=True):
    symbols: tuple[str, ...] = ()
    poll_interval_secs: PositiveFloat = 5.0
    account_type: str | None = None  # SCHWAB_ACCOUNT_TYPE, default MARGIN
    journal_path: str | None = None  # SCHWAB_JOURNAL_PATH, or user's state directory
