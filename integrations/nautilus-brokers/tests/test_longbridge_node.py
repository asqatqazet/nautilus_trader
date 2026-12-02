"""Exercise AP paper and US real routing using in-memory Longbridge SDK responses."""
import asyncio
import base64
import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from longbridge import openapi as lb
from nautilus_trader.model.enums import OrderSide, TimeInForce
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.trading.strategy import Strategy


SYMBOL = "AAPL.US"
INSTRUMENT_ID = InstrumentId.from_str("AAPL.US.LONGBRIDGE")


class BuyThenCancelRemainder(Strategy):
    def __init__(self, done):
        super().__init__()
        self.done = done
        self.fills = []
        self.sent_order = False

    def on_start(self):
        self.subscribe_quote_ticks(INSTRUMENT_ID)

    def on_quote_tick(self, tick):
        if self.sent_order:
            return
        assert tick.instrument_id == INSTRUMENT_ID and tick.ask_price == Decimal(20)
        self.sent_order = True
        instrument = self.cache.instrument(INSTRUMENT_ID)
        assert instrument is not None
        order = self.order_factory.limit(
            instrument_id=INSTRUMENT_ID, order_side=OrderSide.BUY,
            quantity=Quantity.from_int(2), price=instrument.make_price(20), time_in_force=TimeInForce.DAY,
        )
        self.submit_order(order)

    def on_order_filled(self, event):
        self.fills.append(event)
        order = self.cache.order(event.client_order_id)
        if order.is_open and order.filled_qty == 1:
            self.cancel_order(order)

    def on_order_canceled(self, event):
        self.done.set_result(event)


def sample_account():
    cash = SimpleNamespace(available_cash=Decimal(1000), frozen_cash=Decimal(0),
                           settling_cash=Decimal(0), currency="USD")
    return [SimpleNamespace(total_cash=Decimal(1000), cash_infos=[cash], net_assets=Decimal(1000),
                            currency="USD", init_margin=Decimal(0), maintenance_margin=Decimal(0))]


def sample_instrument():
    return SimpleNamespace(symbol=SYMBOL, lot_size=1, currency="USD", exchange="NASDAQ",
                           name_en="Apple", board=lb.SecurityBoard.USMain)


class FakeOrderBook:
    def __init__(self):
        self.order = None
        self.fills = []
        self.calls = []

    def submit_order(self, symbol, order_type, side, submitted_quantity, time_in_force,
                     submitted_price=None, **options):
        assert (symbol, order_type, side, submitted_quantity, submitted_price, time_in_force) == (
            SYMBOL, lb.OrderType.LO, lb.OrderSide.Buy, Decimal(2), Decimal(20), lb.TimeInForceType.Day,
        )
        self.calls.append("submit")
        stamp = datetime.now(timezone.utc)
        self.order = SimpleNamespace(
            order_id="501", symbol=symbol, order_type=order_type, side=side,
            status=lb.OrderStatus.PartialFilled, quantity=submitted_quantity, price=submitted_price,
            submitted_quantity=submitted_quantity, submitted_price=submitted_price,
            executed_quantity=Decimal(1), executed_price=submitted_price, submitted_at=stamp,
            updated_at=stamp, time_in_force=time_in_force, currency="USD", msg="",
            remark=options.get("remark", ""), client_request_id=options.get("client_request_id"),
            charge_detail=None, last_share=Decimal(1), last_price=submitted_price,
        )
        self.fills.append(SimpleNamespace(
            order_id="501", trade_id="EXEC-27", symbol=symbol, side=side,
            trade_done_at=stamp, quantity=Decimal(1), price=submitted_price,
        ))
        return SimpleNamespace(order_id="501")

    def cancel_order(self, order_id, **kwargs):
        assert order_id == "501"
        self.calls.append("cancel")
        self.order.status = lb.OrderStatus.PartialWithdrawal
        self.order.updated_at = datetime.now(timezone.utc)

    def order_detail(self, order_id):
        assert order_id == "501"
        return self.order


def verify_node(node, loop, book):
    done = loop.create_future()
    strategy = BuyThenCancelRemainder(done)
    node.trader.add_strategy(strategy)

    async def drive():
        task = asyncio.create_task(node.run_async())
        try:
            event = await asyncio.wait_for(done, timeout=15)
            assert event.instrument_id == INSTRUMENT_ID
            assert event.venue_order_id.value == "501"
            assert len(strategy.fills) == 1
            assert strategy.fills[0].last_qty == 1
            assert strategy.fills[0].last_px == Decimal(20)
            assert strategy.fills[0].trade_id.value == "EXEC-27"
            expected_time = int(book.fills[0].trade_done_at.timestamp() * 1_000_000_000)
            assert abs(strategy.fills[0].ts_event - expected_time) <= 1_000
            assert book.calls == ["submit", "cancel"]
        finally:
            await node.stop_async()
            await asyncio.wait_for(task, timeout=10)

    try:
        loop.run_until_complete(drive())
    finally:
        node.kernel.cancel_all_tasks()
        node.dispose()


def native_quote_fixture():
    quote = Mock(spec=lb.AsyncQuoteContext)
    quote.static_info = AsyncMock(return_value=[sample_instrument()])
    depth = SimpleNamespace(
        bids=[SimpleNamespace(position=1, price=Decimal("19.99"), volume=100)],
        asks=[SimpleNamespace(position=1, price=Decimal(20), volume=100)],
    )
    quote.subscribe = AsyncMock()
    quote.unsubscribe = AsyncMock()
    quote.depth = AsyncMock(return_value=depth)
    quote.realtime_depth = AsyncMock(return_value=depth)

    return quote


def test_longbridge_paper_partial_fill_then_cancel(monkeypatch):
    from nautilus_brokers.longbridge import data, execution
    from nautilus_brokers.node import build_node

    book = FakeOrderBook()
    quote = native_quote_fixture()

    trade = Mock(spec=lb.AsyncTradeContext)
    trade.account_balance = AsyncMock(return_value=sample_account())
    trade.stock_positions = AsyncMock(return_value=SimpleNamespace(
        channels=[SimpleNamespace(account_channel="lb_papertrading", positions=[])],
    ))
    trade.today_orders = AsyncMock(side_effect=lambda **kwargs: [book.order] if book.order else [])
    trade.history_orders = AsyncMock(side_effect=lambda **kwargs: [book.order] if book.order else [])
    trade.today_executions = AsyncMock(side_effect=lambda **kwargs: book.fills.copy())
    trade.history_executions = AsyncMock(side_effect=lambda **kwargs: book.fills.copy())
    trade.all_executions = AsyncMock(side_effect=lambda **kwargs: SimpleNamespace(
        has_more=False, trades=book.fills.copy(),
    ))
    trade.submit_order = AsyncMock(side_effect=book.submit_order)
    trade.cancel_order = AsyncMock(side_effect=book.cancel_order)
    trade.order_detail = AsyncMock(side_effect=book.order_detail)
    trade.subscribe = AsyncMock()
    trade.unsubscribe = AsyncMock()
    quote_factory = AsyncMock(return_value=quote)
    trade_factory = AsyncMock(return_value=(trade, "testaccount1"))
    monkeypatch.setattr(data, "open_quote_context", quote_factory)
    monkeypatch.setattr(execution, "create_trade_context", trade_factory)
    for name in ("LONGBRIDGE_APP_KEY", "LONGBRIDGE_APP_SECRET", "LONGBRIDGE_PAPER_ACCESS_TOKEN",
                 "LONGBRIDGE_REAL_ACCESS_TOKEN"):
        monkeypatch.delenv(name, raising=False)

    loop = asyncio.new_event_loop()
    node = build_node("longbridge", "paper", (SYMBOL,), loop=loop, log_level="ERROR")
    verify_node(node, loop, book)
    quote_factory.assert_awaited_once_with("paper")
    trade_factory.assert_awaited_once_with("paper", {SYMBOL})
    quote.subscribe.assert_awaited_once_with([SYMBOL], [lb.SubType.Depth])
    quote.depth.assert_awaited_once_with(SYMBOL)


def test_longbridge_us_real_lost_ack_recovery(monkeypatch, tmp_path):
    """The venue executes a share before the submit response is lost."""
    from nautilus_brokers.node import build_node

    book = FakeOrderBook()
    native = Mock(spec=lb.AsyncTradeContext)
    quote = native_quote_fixture()
    journal = tmp_path / "us-orders.sqlite"
    channel = "us_lb_test"
    native.us_asset_overview = AsyncMock(return_value=SimpleNamespace(stock_list=[]))
    usd_cash = SimpleNamespace(currency="USD", available_cash="1000", frozen_cash="0", total_amount="1000")
    native.us_cash_and_buy_power = AsyncMock(return_value=SimpleNamespace(
        cash_list=[usd_cash], buy_limit_info=SimpleNamespace(currency="USD"),
        margin_status=SimpleNamespace(currency="USD", nlv="1000", mmr="0"),
    ))

    def us_record():
        row = book.order
        return dict(
            id=row.order_id, symbol=row.symbol, order_type="LO", action=1, account_channel=channel,
            status=f"{row.status}Status".split(".")[-1], quantity=str(row.quantity),
            executed_qty=str(row.executed_quantity), price=str(row.price),
            executed_price=str(row.executed_price), submitted_at=str(int(row.submitted_at.timestamp())),
            # US responses can have no separate last-update timestamp.
            done_at="0", remark=row.remark, msg="",
        )

    def query_orders(**kwargs):
        rows = [us_record()] if book.order else []
        # The list may omit the remark. Only the authenticated detail can recover the ack.
        for row in rows:
            row.pop("remark")
        return json.dumps({"orders": rows, "total_count": str(len(rows))})

    def submit_but_lose_response(**payload):
        book.submit_order(**payload)
        book.fills[0].side = lb.OrderSide.Unknown
        raise TimeoutError("fixture lost acknowledgement")

    def get_order_detail(venue):
        assert venue == "501"
        return SimpleNamespace(order=SimpleNamespace(**us_record()))

    native.us_query_orders = AsyncMock(side_effect=query_orders)
    native.us_order_detail = AsyncMock(side_effect=get_order_detail)
    # Both LBUS execution feeds can overlap; history carries no order side.
    native.history_executions = AsyncMock(side_effect=lambda **kwargs: book.fills.copy())
    native.today_executions = AsyncMock(side_effect=lambda **kwargs: book.fills.copy())
    native.submit_order = AsyncMock(side_effect=submit_but_lose_response)
    native.cancel_order = AsyncMock(side_effect=book.cancel_order)
    mock_quote_constructor = Mock()
    mock_quote_constructor.create.return_value = quote
    mock_trade_constructor = Mock()
    mock_trade_constructor.create.return_value = native
    monkeypatch.setattr(lb, "AsyncQuoteContext", mock_quote_constructor)
    monkeypatch.setattr(lb, "AsyncTradeContext", mock_trade_constructor)
    claims = base64.urlsafe_b64encode(json.dumps({"ac": channel, "aid": "fixture"}).encode()).decode().rstrip("=")
    monkeypatch.setenv("LONGBRIDGE_APP_KEY", "us_fixture_key")
    monkeypatch.setenv("LONGBRIDGE_APP_SECRET", "fixture_secret")
    monkeypatch.setenv("LONGBRIDGE_REAL_ACCESS_TOKEN", f"fixture.{claims}.fixture")
    monkeypatch.setenv("LONGBRIDGE_US_JOURNAL_PATH", str(journal))
    monkeypatch.delenv("LONGBRIDGE_PAPER_ACCESS_TOKEN", raising=False)

    loop = asyncio.new_event_loop()
    node = build_node("longbridge", "real", (SYMBOL,), loop=loop, log_level="ERROR")
    verify_node(node, loop, book)
    mock_trade_constructor.create.assert_called_once()
    native.submit_order.assert_awaited_once()
    native.cancel_order.assert_awaited_once_with("501")
    native.us_order_detail.assert_any_await("501")
    assert native.us_query_orders.await_count >= 2
    assert native.history_executions.await_count >= 1
    assert native.today_executions.await_count >= 1
    native.all_executions.assert_not_called()
    with sqlite3.connect(journal) as db:
        assert db.execute("SELECT remark, venue FROM us_orders").fetchall() == [(book.order.remark, "501")]
