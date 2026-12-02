from nautilus_trader.live.factories import LiveDataClientFactory, LiveExecClientFactory
from nautilus_trader.model.identifiers import ClientId

from .config import SchwabDataClientConfig, SchwabExecClientConfig
from .data import SchwabDataClient
from .execution import SchwabExecClient
from .transport import shared_session


class SchwabLiveDataClientFactory(LiveDataClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        return SchwabDataClient(loop, ClientId(name), msgbus, cache, clock, config,
                               shared_session(loop))


class SchwabLiveExecClientFactory(LiveExecClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        return SchwabExecClient(loop, ClientId(name), msgbus, cache, clock, config,
                               shared_session(loop))


__all__ = [
    "SchwabDataClientConfig", "SchwabExecClientConfig",
    "SchwabLiveDataClientFactory", "SchwabLiveExecClientFactory",
]
