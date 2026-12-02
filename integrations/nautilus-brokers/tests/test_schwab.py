import asyncio
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nautilus_trader.model.enums import ContingencyType, OrderSide, OrderStatus, OrderType, TimeInForce
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, InstrumentId
from nautilus_trader.model.objects import Price, Quantity

from nautilus_brokers.schwab.data import equity, quote_tick
from nautilus_brokers.schwab.execution import SchwabExecClient
from nautilus_brokers.schwab.journal import OrderJournal
from nautilus_brokers.schwab.orders import order_payload, reports
from nautilus_brokers.schwab.transport import SchwabHTTPError, SchwabSession

AAPL = InstrumentId.from_str("AAPL.SCHWAB")


def order(**kwargs):
    fields = dict(
        instrument_id=AAPL, order_type=OrderType.LIMIT, side=OrderSide.BUY,
        time_in_force=TimeInForce.GTC, quantity=Quantity.from_int(3), price=Price.from_str("48.20"),
        is_post_only=False, is_reduce_only=False, is_quote_quantity=False, is_closed=False,
        contingency_type=ContingencyType.NO_CONTINGENCY, strategy_id="strategy",
        client_order_id=ClientOrderId("TEST-1"),
    )
    fields.update(kwargs)
    return SimpleNamespace(**fields)


def test_order_payload():
    payload = order_payload(order(), {"AAPL"})
    assert payload == {"session": "NORMAL", "orderType": "LIMIT", "price": "48.20",
                       "orderStrategyType": "SINGLE", "duration": "GOOD_TILL_CANCEL",
                       "orderLegCollection": [{"instruction": "BUY", "quantity": 3,
                                                "instrument": {"symbol": "AAPL", "assetType": "EQUITY"}}]}
    market = order_payload(order(order_type=OrderType.MARKET, time_in_force=TimeInForce.DAY,
                                 side=OrderSide.SELL), {"AAPL"})
    assert "price" not in market and market["orderLegCollection"][0]["instruction"] == "SELL"


@pytest.mark.parametrize("changes", [
    {"is_quote_quantity": True}, {"is_reduce_only": True}, {"is_post_only": True},
    {"quantity": Quantity.from_str("0.5")}, {"time_in_force": TimeInForce.IOC},
    {"order_type": OrderType.STOP_LIMIT}, {"order_type": OrderType.MARKET},
    {"price": Price.from_str("47.654")}, {"instrument_id": InstrumentId.from_str("X.SCHWAB")},
])
def test_unsupported_semantics_raise(changes):
    with pytest.raises(ValueError):
        order_payload(order(**changes), {"AAPL"})


def test_broker_order_reports():
    timestamp = "2026-03-16T10:00:00-0400"
    raw = {
        **order_payload(order(), {"AAPL"}), "enteredTime": timestamp, "filledQuantity": 2,
        "quantity": 3, "orderId": 123, "status": "WORKING",
        "orderActivityCollection": [
            {"executionType": "CANCELED", "executionLegs": [{"quantity": 10}]},
            {"executionType": "FILL", "executionLegs": [
                {"time": timestamp, "price": 48.21, "quantity": 1, "legId": 1},
                {"time": timestamp, "price": 48.20, "quantity": 1, "legId": 1},
            ]},
        ],
    }
    account = AccountId("SCHWAB-test")
    client = ClientOrderId("TEST-1")
    state, fills = reports(raw, account, client, 123)
    assert state.order_status == OrderStatus.PARTIALLY_FILLED
    assert state.filled_qty == 2 and state.avg_px == Decimal("48.205")
    assert len({f.trade_id for f in fills}) == 2
    reordered = deepcopy(raw)
    reordered["orderActivityCollection"][1]["executionLegs"].reverse()
    assert {f.trade_id for f in reports(reordered, account, client, 456)[1]} == {f.trade_id for f in fills}
    raw.update(status="CANCELED", closeTime=timestamp)
    assert reports(raw, account, client, 123)[0].order_status == OrderStatus.CANCELED


@pytest.mark.parametrize(("status", "fields", "expected_qty", "expected_status"), [
    ("AWAITING_CONDITION", {"remainingQuantity": 3}, 0, OrderStatus.ACCEPTED),
    ("WORKING", {"remainingQuantity": 2}, 1, OrderStatus.PARTIALLY_FILLED),
    ("REJECTED", {}, 0, OrderStatus.REJECTED),
    ("CANCELED", {"remainingQuantity": 0, "orderActivityCollection": []}, 0, OrderStatus.CANCELED),
    ("FILLED", {}, 3, OrderStatus.FILLED),
])
def test_missing_broker_quantity_fields(status, fields, expected_qty, expected_status):
    raw = dict(order_payload(order(), {"AAPL"}), orderId=55, status=status,
               enteredTime="2026-03-16T10:00:00-0400", **fields)
    state, _ = reports(raw, AccountId("SCHWAB-test"), None, 1)
    assert state.quantity == 3
    assert state.filled_qty == expected_qty
    assert state.order_status == expected_status


def test_missing_or_inconsistent_fills_do_not_publish_invented_state():
    raw = dict(order_payload(order(), {"AAPL"}), orderId=55, status="CANCELED",
               remainingQuantity=0, enteredTime="2026-03-16T10:00:00-0400")
    with pytest.raises(ValueError, match="Missing Schwab fill"):
        reports(raw, AccountId("SCHWAB-test"), None, 1)
    raw.update(status="FILLED", filledQuantity=0)
    with pytest.raises(ValueError, match="Incomplete FILLED"):
        reports(raw, AccountId("SCHWAB-test"), None, 1)


def test_history_fetches_missing_execution_prices_before_reconciliation():
    timestamp = "2026-03-16T10:00:00-0400"
    raw = dict(order_payload(order(), {"AAPL"}), orderId=55, status="FILLED",
               enteredTime=timestamp, quantity=3, filledQuantity=3)
    detail = dict(raw, orderActivityCollection=[{"executionType": "FILL", "executionLegs": [
        {"price": "48.15", "quantity": 3, "time": timestamp, "legId": 1},
    ]}])
    client = SimpleNamespace(
        _reports=lambda row: reports(row, AccountId("SCHWAB-test"), None, 1),
        _fills_complete=SchwabExecClient._fills_complete, _get_order=AsyncMock(return_value=detail),
    )
    status, fills = asyncio.run(SchwabExecClient._history_reports(client, raw))
    client._get_order.assert_awaited_once_with("55")
    assert status.avg_px == Decimal("48.15") and len(fills) == 1
    client._get_order.return_value = raw
    with pytest.raises(RuntimeError, match="execution details incomplete"):
        asyncio.run(SchwabExecClient._history_reports(client, raw))


def test_quote_snapshot_and_timestamp():
    snapshot = {"symbol": "AAPL", "assetMainType": "EQUITY", "quote": {
        "bidPrice": 123.45, "askPrice": 123.46, "bidSize": 100, "askSize": 90, "quoteTime": 5000,
    }}
    instrument = equity("AAPL", snapshot, 50)
    tick = quote_tick(instrument, snapshot, 55)
    assert tick.instrument_id == AAPL and tick.ts_event == 5_000_000_000
    assert tick.bid_price == Decimal("123.45") and tick.ask_size == 90
    snapshot["quote"]["askPrice"] = 0
    assert quote_tick(instrument, snapshot, 60) is None
    snapshot["quote"].update(askPrice=123.46, askSize=None)
    assert quote_tick(instrument, snapshot, 60) is None


def test_report_dates_normalized_before_sdk_adds_utc_suffix():
    from datetime import datetime

    client = Mock()
    response = Mock()
    response.json.return_value = []
    client._schwab.call = AsyncMock(return_value=response)
    command = SimpleNamespace(venue_order_id=None, instrument_id=None, open_only=False,
                              start=datetime.fromisoformat("2026-03-16T10:00:00-04:00"),
                              end=datetime.fromisoformat("2026-03-16T11:00:00-04:00"))
    assert asyncio.run(SchwabExecClient._list_orders(client, command)) == []
    params = client._schwab.call.await_args.kwargs
    assert params["from_entered_datetime"].isoformat() == "2026-03-16T14:00:00+00:00"
    assert params["to_entered_datetime"].isoformat() == "2026-03-16T15:00:00+00:00"


@pytest.mark.parametrize(("response", "state"), [
    ("33", "accepted"), (SchwabHTTPError("place_order", 400), "rejected"),
    (TimeoutError(), "unknown"), (SchwabHTTPError("place_order", 503), "unknown"),
])
def test_submission_deduplication_across_restart(tmp_path, response, state):
    journal_path = tmp_path / "schwab.sqlite"
    client = Mock()
    command = SimpleNamespace(order=order())
    client._symbols = {"AAPL"}
    client._hash = "account"
    client._clock.timestamp_ns.return_value = 1234
    client._schwab.submit = AsyncMock()
    if isinstance(response, str):
        client._schwab.submit.return_value = response
    else:
        client._schwab.submit.side_effect = response
    for _ in range(2):
        client._journal = OrderJournal(journal_path, "account")
        asyncio.run(SchwabExecClient._submit_order(client, command))
        client._journal.close()
    assert client._schwab.submit.await_count == 1
    assert client.generate_order_submitted.call_count == 1
    assert client.generate_order_accepted.call_count == (state == "accepted")
    assert client.generate_order_rejected.call_count == (state == "rejected")
    journal = OrderJournal(journal_path, "account")
    assert journal.venue("TEST-1") == ("33" if state == "accepted" else None)
    if state == "unknown":
        assert journal.active() == [("TEST-1", None)]
    journal.close()


def test_submit_extracts_order_location_and_checks_account():
    sdk = SchwabSession()
    response = Mock(status_code=201, is_error=False)
    response.headers = {"Location": "https://api.schwabapi.com/trader/v1/accounts/TEST/orders/481"}
    sdk.call = AsyncMock(return_value=response)
    assert asyncio.run(sdk.submit("TEST", {})) == "481"
    with pytest.raises(ValueError):
        asyncio.run(sdk.submit("OTHER", {}))
    response.headers = {}
    with pytest.raises(RuntimeError, match="order location"):
        asyncio.run(sdk.submit("TEST", {}))


def test_cancel_checks_ids_and_waits_for_terminal_status(tmp_path):
    from nautilus_trader.model.identifiers import VenueOrderId

    client = Mock()
    client._journal = OrderJournal(tmp_path / "orders.db", "account")
    client._hash = "account"
    client._schwab.call = AsyncMock()
    client._clock.timestamp_ns.return_value = 10
    client_id = ClientOrderId("TEST-2")
    client._journal.reserve(client_id.value)
    client._journal.acknowledge(client_id.value, "423")
    asyncio.run(SchwabExecClient._cancel(client, "strategy", AAPL, client_id, VenueOrderId("222")))
    assert client.generate_order_cancel_rejected.call_count == 1
    assert client._schwab.call.await_count == 0
    asyncio.run(SchwabExecClient._cancel(client, "strategy", AAPL, client_id, VenueOrderId("423")))
    client._schwab.call.assert_awaited_once_with("cancel_order", "423", "account")
    assert client.generate_order_canceled.call_count == 0
    assert client._journal.active() == [("TEST-2", "423")]
    client._journal.close()


def test_schwab_sdk_http_contract():
    import httpx
    from schwab.client import AsyncClient

    async def verify():
        import json

        requests = []

        def respond(request):
            requests.append((request.method, request.url.path))
            assert request.url.host == "api.schwabapi.com"
            if request.url.path.endswith("/quotes"):
                assert request.url.params["symbols"] == "AAPL"
                return httpx.Response(200, json={"AAPL": {"symbol": "AAPL"}})
            if request.url.path.endswith("/accounts/TEST"):
                assert request.url.params["fields"] == "positions"
                return httpx.Response(200, json={"securitiesAccount": {"type": "CASH"}})
            if request.method == "POST":
                assert json.loads(request.content)["orderType"] == "LIMIT"
                return httpx.Response(201, headers={
                    "Location": "https://api.schwabapi.com/trader/v1/accounts/TEST/orders/345",
                })
            return httpx.Response(200)

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
            session = SchwabSession()
            session._client = AsyncClient("fixture", http)
            assert await session.quotes(["AAPL"]) == {"AAPL": {"symbol": "AAPL"}}
            assert await session.account("TEST") == {"type": "CASH"}
            assert await session.submit("TEST", order_payload(order(), {"AAPL"})) == "345"
            await session.call("cancel_order", "345", "TEST")
        assert requests == [
            ("GET", "/marketdata/v1/quotes"), ("GET", "/trader/v1/accounts/TEST"),
            ("POST", "/trader/v1/accounts/TEST/orders"), ("DELETE", "/trader/v1/accounts/TEST/orders/345"),
        ]

    asyncio.run(verify())
