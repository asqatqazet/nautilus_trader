"""Exercise a partial fill followed by a canceled remainder through a real TradingNode."""
import asyncio
import time
from datetime import datetime, timezone
from unittest.mock import Mock

from nautilus_trader.config import LiveExecEngineConfig, LoggingConfig, TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.enums import OrderSide, TimeInForce
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.trading.strategy import Strategy

from nautilus_brokers.schwab import (
    SchwabDataClientConfig, SchwabExecClientConfig, SchwabLiveDataClientFactory,
    SchwabLiveExecClientFactory,
)
from nautilus_brokers.schwab.transport import SchwabSession


def test_partial_fill_then_cancel(monkeypatch, tmp_path):
    loop = asyncio.new_event_loop()
    instrument_id = InstrumentId.from_str("AAPL.SCHWAB")
    done = loop.create_future()
    fills = []
    order_state = {}
    calls = []

    async def account(self, account_hash):
        assert account_hash == "testhash"
        return {"type": "CASH", "currentBalances": {"cashBalance": 1000}, "positions": []}

    async def quotes(self, symbols):
        return {"AAPL": {"symbol": "AAPL", "assetMainType": "EQUITY", "quote": {
            "bidPrice": 19.99, "askPrice": 20, "bidSize": 100, "askSize": 100,
            "quoteTime": time.time_ns() // 1_000_000,
        }}}

    async def submit(self, account_hash, payload):
        assert account_hash == "testhash" and payload["price"] == "20.00"
        calls.append("submit")
        stamp = datetime.now(timezone.utc).isoformat()
        order_state.update(payload, orderId=55, quantity=2, filledQuantity=1,
                           enteredTime=stamp, status="WORKING",
                           orderActivityCollection=[{"executionType": "FILL", "executionLegs": [
                               {"time": stamp, "price": 20, "quantity": 1, "legId": 1},
                           ]}])
        return "55"

    async def call(self, operation, *args, **kwargs):
        resp = Mock()
        if operation == "get_orders_for_account":
            resp.json.return_value = []
        elif operation == "get_order":
            assert args == ("55", "testhash")
            resp.json.return_value = order_state.copy()
        elif operation == "cancel_order":
            assert args == ("55", "testhash")
            calls.append("cancel")
            order_state["status"] = "CANCELED"
        else:
            raise AssertionError(operation)
        return resp

    async def release(self):
        pass

    monkeypatch.setenv("SCHWAB_ACCOUNT_HASH", "testhash")
    monkeypatch.setattr(SchwabSession, "acquire", lambda self: None)
    for name in ("account", "quotes", "submit", "call", "release"):
        monkeypatch.setattr(SchwabSession, name, locals()[name])
    config = TradingNodeConfig(
        data_clients={"SCHWAB": SchwabDataClientConfig(symbols=("AAPL",), poll_interval_secs=.03)},
        exec_clients={"SCHWAB": SchwabExecClientConfig(symbols=("AAPL",), poll_interval_secs=.03,
                                                       journal_path=str(tmp_path / "orders.db"),
                                                       account_type="CASH")},
        exec_engine=LiveExecEngineConfig(reconciliation=True, inflight_check_interval_ms=0),
        logging=LoggingConfig(log_level="ERROR"), timeout_post_stop=.1,
    )
    node = TradingNode(config=config, loop=loop)
    node.add_data_client_factory("SCHWAB", SchwabLiveDataClientFactory)
    node.add_exec_client_factory("SCHWAB", SchwabLiveExecClientFactory)
    node.build()

    class TestStrategy(Strategy):
        order = None

        def on_start(self):
            self.subscribe_quote_ticks(instrument_id)

        def on_quote_tick(self, tick):
            if self.order is not None:
                return
            self.order = self.order_factory.limit(instrument_id=instrument_id, order_side=OrderSide.BUY,
                                                  quantity=Quantity.from_int(2), price=Price(20, 2),
                                                  time_in_force=TimeInForce.DAY)
            self.submit_order(self.order)

        def on_order_filled(self, event):
            fills.append(event)
            self.cancel_order(self.order)

        def on_order_canceled(self, event):
            done.set_result(event)

    strategy = TestStrategy()
    node.trader.add_strategy(strategy)

    async def verify():
        running = asyncio.create_task(node.run_async())
        try:
            canceled = await asyncio.wait_for(done, timeout=10)
            assert canceled.venue_order_id.value == "55"
            assert len(fills) == 1 and fills[0].last_qty == 1
            assert strategy.order.filled_qty == 1
            assert calls == ["submit", "cancel"]
        finally:
            await node.stop_async()
            await asyncio.wait_for(running, timeout=8)

    try:
        loop.run_until_complete(verify())
    finally:
        node.kernel.cancel_all_tasks()
        node.dispose()
