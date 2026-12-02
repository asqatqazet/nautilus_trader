"""Build a Nautilus TradingNode with one explicitly selected broker route."""

import asyncio
from collections.abc import Sequence

from nautilus_trader.adapters.sandbox.config import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox.factory import SandboxLiveExecClientFactory
from nautilus_trader.config import LiveExecEngineConfig, LoggingConfig, TradingNodeConfig
from nautilus_trader.live.node import TradingNode


def build_node(
    broker: str,
    mode: str = "paper",
    symbols: Sequence[str] = (),
    *,
    log_level: str = "INFO",
    loop: asyncio.AbstractEventLoop | None = None,
) -> TradingNode:
    """Create and build the clients. Connect only when the caller starts the node."""
    if broker not in {"schwab", "longbridge"}:
        raise ValueError(f"Unknown broker: {broker!r}")
    if mode not in {"paper", "real", "local-paper"}:
        raise ValueError(f"Unknown trading mode: {mode!r}")
    if isinstance(symbols, str) or not symbols or any(
        not isinstance(s, str) or not s.strip() for s in symbols
    ):
        raise ValueError("Provide at least one broker symbol as a sequence, e.g. ('AAPL',)")
    symbols = tuple(dict.fromkeys(s.strip().upper() for s in symbols))
    venue = broker.upper()
    local_execution = mode == "local-paper" or (broker == "schwab" and mode == "paper")
    if broker == "schwab":
        from .schwab import (
            SchwabDataClientConfig, SchwabExecClientConfig,
            SchwabLiveDataClientFactory, SchwabLiveExecClientFactory,
        )

        data_factory = SchwabLiveDataClientFactory
        data_config = SchwabDataClientConfig(symbols=symbols)
    else:
        from .longbridge import (
            LongbridgeDataClientConfig, LongbridgeExecClientConfig,
            LongbridgeLiveDataClientFactory, LongbridgeLiveExecClientFactory,
        )

        data_factory = LongbridgeLiveDataClientFactory
        data_config = LongbridgeDataClientConfig(
            symbols=symbols, mode="real" if local_execution else mode,
        )

    if local_execution:
        balances = ["100000 USD"]
        if broker == "longbridge":
            balances.append("100000 HKD")
        exec_factory = SandboxLiveExecClientFactory
        exec_config = SandboxExecutionClientConfig(
            venue=venue, starting_balances=balances, account_type="CASH",
            use_position_ids=False,
        )
    elif broker == "schwab":
        exec_factory = SchwabLiveExecClientFactory
        exec_config = SchwabExecClientConfig(symbols=symbols)
    else:
        exec_factory = LongbridgeLiveExecClientFactory
        exec_config = LongbridgeExecClientConfig(symbols=symbols, mode=mode)

    # Broker clients reconcile independently. A lost submission response must
    # stay unresolved until checked, even when the local request times out.
    engine = LiveExecEngineConfig(reconciliation=not local_execution, inflight_check_interval_ms=0)
    config = TradingNodeConfig(
        data_clients={venue: data_config},
        exec_clients={venue: exec_config},
        exec_engine=engine,
        logging=LoggingConfig(log_level=log_level),
    )
    if loop is None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
    node = TradingNode(config=config, loop=loop)
    try:
        node.add_data_client_factory(venue, data_factory)
        node.add_exec_client_factory(venue, exec_factory)
        node.build()
        return node
    except Exception:
        node.dispose()
        raise
