from nautilus_trader.config import LiveDataClientConfig, LiveExecClientConfig, PositiveFloat
from nautilus_trader.model.identifiers import Venue

VENUE = Venue("LONGBRIDGE")


class LongbridgeDataClientConfig(LiveDataClientConfig, frozen=True):
    symbols: tuple[str, ...] = ()
    mode: str = "paper"


class LongbridgeExecClientConfig(LiveExecClientConfig, frozen=True):
    symbols: tuple[str, ...] = ()
    mode: str = "paper"
    poll_interval_secs: PositiveFloat = 2.0
