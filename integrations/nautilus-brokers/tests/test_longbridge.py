import asyncio
import base64
import json
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from longbridge import openapi as lb
from nautilus_trader.model.enums import OrderSide, OrderStatus
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, VenueOrderId
from nautilus_trader.model.objects import Currency

from nautilus_brokers.longbridge import auth, execution, orders


def token(claims, prefix=""):
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return prefix + "header." + payload + ".signature"


def set_creds(monkeypatch, paper, real):
    monkeypatch.setenv("LONGBRIDGE_APP_KEY", "mykey")
    monkeypatch.setenv("LONGBRIDGE_APP_SECRET", "fake")
    monkeypatch.setenv("LONGBRIDGE_PAPER_ACCESS_TOKEN", paper)
    monkeypatch.setenv("LONGBRIDGE_REAL_ACCESS_TOKEN", real)


def test_paper_signs_with_only_paper_token(monkeypatch):
    paper = token({"sub": json.dumps({"account_channel": "lb_papertrading", "account_id": "17"})})
    real = token({"ac": "lb", "aid": 19})
    set_creds(monkeypatch, paper, real)
    sdk = Mock()
    monkeypatch.setattr(auth, "Config", sdk)
    monkeypatch.setenv("LONGBRIDGE_ACCESS_TOKEN", real)
    paper_cfg, _, paper_key, paper_us = auth.selected_account("paper")
    assert paper_cfg == sdk.from_apikey.return_value and not paper_us
    sdk.from_apikey.assert_called_once_with("mykey", "fake", paper, enable_papertrading=True,
                                           enable_print_quote_packages=False)
    _, real_channel, real_key, _ = auth.selected_account("real")
    assert real_channel == "lb" and real_key != paper_key
    sdk.from_apikey.assert_called_with("mykey", "fake", real, enable_papertrading=False,
                                      enable_print_quote_packages=False)


@pytest.mark.parametrize("mode,channel", [("paper", "lb"), ("real", "lb_papertrading"), ("paper", None)])
def test_wrong_or_opaque_account_cannot_open_context(monkeypatch, mode, channel):
    selected = token({"ac": channel}) if channel else "opaque"
    set_creds(monkeypatch, selected, selected)
    sdk = Mock()
    monkeypatch.setattr(auth, "Config", sdk)
    with pytest.raises(ValueError, match="channel"):
        auth.build_sdk_config(mode)
    sdk.from_apikey.assert_not_called()


@pytest.mark.parametrize("variable", ["LONGBRIDGE_APP_KEY", "LONGBRIDGE_APP_SECRET", "LONGBRIDGE_PAPER_ACCESS_TOKEN"])
def test_us_credential_rejects_broker_paper(monkeypatch, variable):
    paper = token({"ac": "lb_papertrading"})
    set_creds(monkeypatch, paper, token({"ac": "lb"}))
    monkeypatch.setenv(variable, "us_" + (paper if "TOKEN" in variable else "uscredential"))
    with pytest.raises(ValueError, match="region"):
        auth.selected_account("paper")


def test_unknown_or_conflicting_channel_fails(monkeypatch):
    malformed = token({"ac": "lb", "sub": json.dumps({"account_channel": "lb_papertrading"})})
    set_creds(monkeypatch, malformed, malformed)
    with pytest.raises(ValueError, match="identify"):
        auth.selected_account("real")
    with pytest.raises(ValueError, match="mode"):
        auth.selected_account("simulation")


def test_account_identity_survives_token_renewal(monkeypatch):
    set_creds(monkeypatch, token({"ac": "lb_papertrading"}), token({"ac": "lb", "aid": 99, "exp": 1}))
    key = auth.selected_account("real")[2]
    monkeypatch.setenv("LONGBRIDGE_REAL_ACCESS_TOKEN", token({"ac": "lb", "aid": 99, "exp": 2}))
    assert auth.selected_account("real")[2] == key
    monkeypatch.setenv("LONGBRIDGE_REAL_ACCESS_TOKEN", token({"ac": "lb", "aid": 98, "exp": 2}))
    assert auth.selected_account("real")[2] != key


def test_ap_context_uses_real_sdk_without_network(monkeypatch):
    set_creds(monkeypatch, token({"ac": "lb_papertrading"}), token({"ac": "lb"}))
    # SDK object construction is lazy. No account method is called.
    context, key = asyncio.run(execution.create_trade_context("paper", {"AAPL.US"}))
    assert isinstance(context, lb.AsyncTradeContext) and len(key) == 20


def test_wrong_server_channel_blocks_account():
    client = SimpleNamespace(_mode="paper")
    with pytest.raises(ValueError, match="incompatible"):
        execution.LongbridgeExecClient._check_channels(client, [SimpleNamespace(account_channel="lb")])


def test_real_and_ambiguous_rejections():
    assert execution.confirmed_rejection(lb.OpenApiException(lb.ErrorKind.OpenApi, 403308, None, "forbidden"))
    assert not execution.confirmed_rejection(lb.OpenApiException(lb.ErrorKind.Http, 504, None, "timeout"))
    assert not execution.confirmed_rejection(TimeoutError())


def test_fill_with_unknown_side_uses_linked_order_and_broker_execution_id():
    ts = datetime(2026, 11, 24, 16, tzinfo=timezone.utc)
    fill = SimpleNamespace(order_id="8", trade_id="10", symbol="MSFT.US", quantity=Decimal("3"),
                           price=Decimal("425.65"), side=lb.OrderSide.Unknown, trade_done_at=ts)
    args = (fill, AccountId("LONGBRIDGE-PAPER"), ClientOrderId("TEST"), Currency.from_str("USD"), 2)
    result = orders.fill_report(*args, lb.OrderSide.Sell)
    assert result.order_side == OrderSide.SELL and result.trade_id.value == "10"
    assert result.last_qty == 3 and result.last_px.as_decimal() == Decimal("425.65")
    with pytest.raises(ValueError, match="execution side"):
        orders.fill_report(*args)


def test_cancel_after_partial_fill_is_final_with_exact_filled_quantity():
    stamp = datetime(2026, 11, 24, 16, tzinfo=timezone.utc)
    row = SimpleNamespace(order_id="8", status=lb.OrderStatus.PartialWithdrawal, symbol="700.HK",
                          executed_quantity=Decimal("2"), quantity=Decimal("5"), price=Decimal("30"),
                          executed_price=Decimal("29.7"), remark="NT:N-8", submitted_at=stamp, updated_at=None,
                          side=lb.OrderSide.Buy, order_type=lb.OrderType.LO, time_in_force=lb.TimeInForceType.Day,
                          msg="")
    report = orders.order_report(row, AccountId("LONGBRIDGE-PAPER"), orders.client_id_for(row), 1)
    assert report.order_status == OrderStatus.CANCELED and report.filled_qty == 2
    assert report.client_order_id.value == "N-8" and report.avg_px == Decimal("29.7")


def test_paginated_fills_deduplicated_and_overlapping_rows_within_one_order():
    one = SimpleNamespace(order_id="8", trade_id="10")
    two = SimpleNamespace(order_id="8", trade_id="11")
    api = AsyncMock(side_effect=[SimpleNamespace(trades=[one], has_more=True),
                                 SimpleNamespace(trades=[one, two], has_more=False)])
    client = SimpleNamespace(_trade=SimpleNamespace(all_executions=api))
    result = asyncio.run(execution.LongbridgeExecClient._fills(client, VenueOrderId("8")))
    assert list(result) == [one, two]
    assert [c.kwargs["page"] for c in api.await_args_list] == [1, 2]


def test_empty_pagination_with_more_fails_visibly():
    api = AsyncMock(return_value=SimpleNamespace(trades=[], has_more=True))
    client = SimpleNamespace(_trade=SimpleNamespace(all_executions=api))
    with pytest.raises(RuntimeError, match="pagination"):
        asyncio.run(execution.LongbridgeExecClient._fills(client))
