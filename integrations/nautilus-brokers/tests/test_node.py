import asyncio
import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nautilus_trader.adapters.sandbox.config import SandboxExecutionClientConfig
from nautilus_trader.model.enums import OrderSide, TimeInForce
from nautilus_trader.model.identifiers import ClientId, InstrumentId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.trading.strategy import Strategy

from nautilus_brokers.node import build_node
from nautilus_brokers.schwab.transport import SchwabSession


@pytest.mark.parametrize(("broker", "mode", "execution"), [
    ("schwab", "paper", "SandboxExecutionClientConfig"),
    ("schwab", "real", "SchwabExecClientConfig"),
    ("longbridge", "paper", "LongbridgeExecClientConfig"),
    ("longbridge", "real", "LongbridgeExecClientConfig"),
    ("longbridge", "local-paper", "SandboxExecutionClientConfig"),
])
def test_offline_routes(broker, mode, execution):
    venue = broker.upper()
    symbol = "AAPL" if broker == "schwab" else "AAPL.US"
    node = build_node(broker, mode, (symbol,), log_level="ERROR", loop=asyncio.new_event_loop())
    try:
        assert node.kernel.data_engine.registered_clients == [ClientId(venue)]
        assert node.kernel.exec_engine.registered_clients == [ClientId(venue)]
        config = node._config.exec_clients[venue]
        assert type(config).__name__ == execution
        if broker == "longbridge" and not isinstance(config, SandboxExecutionClientConfig):
            assert config.mode == mode
        if broker == "longbridge":
            assert node._config.data_clients[venue].mode == ("real" if mode == "local-paper" else mode)
    finally:
        node.dispose()


def test_unknown_mode_is_never_routed_to_real():
    with pytest.raises(ValueError, match="mode"):
        build_node("schwab", "papre", ("AAPL",))


@pytest.mark.parametrize(("broker", "mode", "symbol"), [
    ("schwab", "paper", "AAPL"), ("longbridge", "local-paper", "AAPL.US"),
])
def test_local_fill_through_strategy_and_broker_quote(monkeypatch, broker, mode, symbol):
    """Run the actual engines with a fixed broker quote, and no broker execution transport."""
    instrument_id = InstrumentId.from_str(f"{symbol}.{broker.upper()}")

    async def fixed_quotes(self, symbols):
        return {s: {
            "assetMainType": "EQUITY", "symbol": s,
            "quote": {"bidPrice": 100.00, "askPrice": 100.01, "bidSize": 5, "askSize": 7,
                      "quoteTime": time.time_ns() // 1_000_000},
        } for s in symbols}

    async def release(self):
        pass

    if broker == "schwab":
        monkeypatch.setattr(SchwabSession, "acquire", lambda self: None)
        monkeypatch.setattr(SchwabSession, "release", release)
        monkeypatch.setattr(SchwabSession, "quotes", fixed_quotes)
    else:
        from longbridge import openapi as lb
        from nautilus_brokers.longbridge import data

        context = Mock(spec=lb.AsyncQuoteContext)
        context.static_info = AsyncMock(return_value=[SimpleNamespace(
            symbol=symbol, board=lb.SecurityBoard.USMain, currency="USD", lot_size=1,
        )])
        depth = SimpleNamespace(bids=[SimpleNamespace(position=1, price=Decimal("100"), volume=5)],
                                asks=[SimpleNamespace(position=1, price=Decimal("100.01"), volume=7)])
        context.depth = AsyncMock(return_value=depth)
        context.realtime_depth = AsyncMock(return_value=depth)
        context.subscribe = AsyncMock()
        context.unsubscribe = AsyncMock()
        open_quote = AsyncMock(return_value=context)
        monkeypatch.setattr(data, "open_quote_context", open_quote)
    loop = asyncio.new_event_loop()
    received = loop.create_future()

    class BuyOneInSimulator(Strategy):
        submitted = False

        def on_start(self):
            self.subscribe_quote_ticks(instrument_id)

        def on_quote_tick(self, tick):
            if self.submitted:
                return
            self.submitted = True
            order = self.order_factory.market(
                instrument_id=instrument_id, order_side=OrderSide.BUY,
                quantity=Quantity.from_int(1), time_in_force=TimeInForce.DAY,
            )
            self.submit_order(order)

        def on_order_filled(self, event):
            received.set_result(event)

    node = build_node(broker, mode, (symbol,), loop=loop, log_level="ERROR")
    node.trader.add_strategy(BuyOneInSimulator())

    async def verify():
        run = asyncio.create_task(node.run_async())
        try:
            event = await asyncio.wait_for(received, timeout=15)
            assert str(event.account_id) == f"{broker.upper()}-001"
            assert str(event.last_qty) == "1"
            assert float(event.last_px) == 100.01
            if broker == "longbridge":
                open_quote.assert_awaited_once_with("real")
                context.subscribe.assert_awaited_once_with([symbol], [lb.SubType.Depth])
        finally:
            await node.stop_async()
            await asyncio.wait_for(run, timeout=10)

    try:
        loop.run_until_complete(verify())
    finally:
        node.kernel.cancel_all_tasks()
        node.dispose()


def test_read_only_watch_exits_after_failed_connection(monkeypatch):
    from nautilus_trader.adapters.sandbox.factory import SandboxLiveExecClientFactory
    from nautilus_trader.config import LiveExecEngineConfig, LoggingConfig, TradingNodeConfig
    from nautilus_trader.live.node import TradingNode
    from nautilus_brokers.cli import QuoteMonitor, watch
    from nautilus_brokers.schwab import SchwabDataClientConfig, SchwabLiveDataClientFactory

    def fail_connect(self):
        raise ValueError('offline test of rejected credentials')

    monkeypatch.setattr(SchwabSession, 'acquire', fail_connect)
    config = TradingNodeConfig(
        data_clients={'SCHWAB': SchwabDataClientConfig(symbols=('AAPL',))},
        exec_clients={'SCHWAB': SandboxExecutionClientConfig(venue='SCHWAB', starting_balances=['10 USD'])},
        exec_engine=LiveExecEngineConfig(reconciliation=False), logging=LoggingConfig(log_level='ERROR'),
        timeout_connection=.1, timeout_portfolio=.1, timeout_reconciliation=.1, timeout_disconnection=.2,
    )
    node = TradingNode(config=config, loop=asyncio.new_event_loop())
    node.add_data_client_factory('SCHWAB', SchwabLiveDataClientFactory)
    node.add_exec_client_factory('SCHWAB', SandboxLiveExecClientFactory)
    node.build()
    try:
        with pytest.raises(SystemExit, match='could not start'):
            watch(node, QuoteMonitor([InstrumentId.from_str('AAPL.SCHWAB')]))
    finally:
        node.kernel.cancel_all_tasks()
        node.dispose()
