"""Convert Longbridge equity orders, executions, and cash to Nautilus objects."""

from decimal import Decimal
from hashlib import sha256

from longbridge import openapi as lb
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import FillReport, OrderStatusReport, PositionStatusReport
from nautilus_trader.model.enums import (
    ContingencyType, LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
)
from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId, Symbol, TradeId, VenueOrderId
from nautilus_trader.model.objects import AccountBalance, Currency, Money, Price, Quantity

from .config import VENUE


def instrument_id(symbol):
    return InstrumentId(Symbol(symbol), VENUE)


def timestamp_ns(dt):
    # The SDK builds output datetimes with datetime.fromtimestamp(seconds) in the
    # machine's local timezone. timestamp() also honors the PEP 495 fold flag.
    return round(dt.timestamp() * 1_000_000) * 1000


def quantity(value):
    return Quantity.from_str(format(value.normalize(), "f"))


def name(value):
    return str(value).rsplit(".", 1)[-1]


def order_payload(order, symbols):
    symbol = order.instrument_id.symbol.value
    if symbol not in symbols or order.instrument_id.venue != VENUE:
        raise ValueError(f"{order.instrument_id} is outside the configured Longbridge instruments")
    if order.order_type not in (OrderType.LIMIT, OrderType.MARKET):
        raise ValueError("Longbridge supports limit and market orders")
    if order.side not in (OrderSide.BUY, OrderSide.SELL):
        raise ValueError("Longbridge requires a buy or sell instruction")
    if order.time_in_force not in (TimeInForce.DAY, TimeInForce.GTC):
        raise ValueError("Longbridge supports DAY and GTC orders")
    if order.order_type == OrderType.MARKET and order.time_in_force != TimeInForce.DAY:
        raise ValueError("Longbridge market orders require DAY")
    if (order.is_post_only or order.is_reduce_only or order.is_quote_quantity
            or order.contingency_type != ContingencyType.NO_CONTINGENCY
            or getattr(order, "display_qty", None) is not None):
        raise ValueError("Unsupported Longbridge order flags or contingency")
    shares = order.quantity.as_decimal()
    if shares <= 0 or shares != shares.to_integral_value():
        raise ValueError("Longbridge equity adapter requires a positive whole number of shares")
    remark = f"NT:{order.client_order_id.value}"
    if len(remark.encode()) > 255:
        raise ValueError("Client order ID exceeds the broker remark length")
    payload = dict(
        symbol=symbol, order_type=lb.OrderType.MO if order.order_type == OrderType.MARKET else lb.OrderType.LO,
        side=lb.OrderSide.Buy if order.side == OrderSide.BUY else lb.OrderSide.Sell,
        submitted_quantity=shares,
        time_in_force=lb.TimeInForceType.Day if order.time_in_force == TimeInForce.DAY else lb.TimeInForceType.GoodTilCanceled,
        remark=remark, client_request_id=sha256(remark.encode()).hexdigest()[:32],
    )
    if order.order_type == OrderType.LIMIT:
        price = order.price.as_decimal()
        if price <= 0:
            raise ValueError("Longbridge limit price must be positive")
        payload["submitted_price"] = price
    return payload


_SIDE = {"Buy": OrderSide.BUY, "Sell": OrderSide.SELL}
_TYPES = {"MO": OrderType.MARKET, "LO": OrderType.LIMIT}
_TIF = {"Day": TimeInForce.DAY, "GoodTilCanceled": TimeInForce.GTC}
_STATUS = {
    **dict.fromkeys(("New", "NotReported", "Replaced", "ReplacedNotReported", "WaitToNew"), OrderStatus.ACCEPTED),
    "WaitToReplace": OrderStatus.PENDING_UPDATE, "PendingReplace": OrderStatus.PENDING_UPDATE,
    "PendingCancel": OrderStatus.PENDING_CANCEL, "WaitToCancel": OrderStatus.PENDING_CANCEL,
    "PartialFilled": OrderStatus.PARTIALLY_FILLED, "Filled": OrderStatus.FILLED,
    "Canceled": OrderStatus.CANCELED, "PartialWithdrawal": OrderStatus.CANCELED,
    "Expired": OrderStatus.EXPIRED, "Rejected": OrderStatus.REJECTED,
}
TERMINAL = {OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.FILLED, OrderStatus.REJECTED}


def supported_order(row):
    return name(row.order_type) in _TYPES and name(row.time_in_force) in _TIF and name(row.side) in _SIDE


def client_id_for(row):
    if row.remark and row.remark.startswith("NT:") and len(row.remark) > 3:
        return ClientOrderId(row.remark[3:])
    return None


def order_report(row, account, client, now):
    status = _STATUS[name(row.status)]
    if not Decimal(0) <= row.executed_quantity <= row.quantity:
        raise ValueError(f"Inconsistent Longbridge fill quantity for order {row.order_id}")
    if status == OrderStatus.FILLED and row.executed_quantity != row.quantity:
        raise ValueError(f"Incomplete Longbridge filled order {row.order_id}")
    if status == OrderStatus.ACCEPTED and row.executed_quantity > 0:
        status = OrderStatus.FILLED if row.executed_quantity == row.quantity else OrderStatus.PARTIALLY_FILLED
    return OrderStatusReport(
        account_id=account, instrument_id=instrument_id(row.symbol),
        venue_order_id=VenueOrderId(row.order_id), client_order_id=client,
        order_side=_SIDE[name(row.side)], order_type=_TYPES[name(row.order_type)],
        time_in_force=_TIF[name(row.time_in_force)], order_status=status,
        quantity=quantity(row.quantity), filled_qty=quantity(row.executed_quantity),
        price=(Price.from_str(format(row.price, "f")) if name(row.order_type) == "LO" else None),
        avg_px=row.executed_price if row.executed_quantity else None, cancel_reason=row.msg or None,
        report_id=UUID4(), ts_accepted=timestamp_ns(row.submitted_at),
        ts_last=timestamp_ns(row.updated_at or row.submitted_at), ts_init=now,
    )


def fill_report(row, account, client, instrument_currency, now, parent_side=None):
    side = parent_side if row.side == lb.OrderSide.Unknown else row.side
    if name(side) not in _SIDE:
        raise ValueError(f"Longbridge did not identify execution side for order {row.order_id}")
    return FillReport(
        account_id=account, instrument_id=instrument_id(row.symbol), venue_order_id=VenueOrderId(row.order_id),
        client_order_id=client, trade_id=TradeId(row.trade_id), order_side=_SIDE[name(side)],
        last_qty=quantity(row.quantity), last_px=Price.from_str(format(row.price, "f")),
        # The execution endpoint does not include per-fill commissions.
        commission=Money(0, instrument_currency), liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
        report_id=UUID4(), ts_event=timestamp_ns(row.trade_done_at), ts_init=now,
    )


def cash_balances(accounts):
    by_currency = {}
    for account in accounts:
        for row in account.cash_infos:
            ccy = Currency.from_str(row.currency)
            free = Money(row.available_cash, ccy)
            locked = Money(row.frozen_cash, ccy)
            # Settling cash is reported separately by the broker and isn't spendable.
            balance = AccountBalance(Money(free.as_decimal() + locked.as_decimal(), ccy), locked, free)
            if row.currency in by_currency and balance != by_currency[row.currency]:
                raise ValueError(f"Inconsistent Longbridge cash breakdown for {row.currency}")
            by_currency[row.currency] = balance
    if not by_currency:
        raise ValueError("Longbridge returned no per-currency cash balances")
    return list(by_currency.values())


def position_report(symbol, net, average, account, now):
    inst_id = instrument_id(symbol)
    if not net:
        return PositionStatusReport.create_flat(account, inst_id, 0, now)
    return PositionStatusReport(
        account_id=account, instrument_id=inst_id,
        position_side=PositionSide.LONG if net > 0 else PositionSide.SHORT,
        quantity=quantity(abs(net)), avg_px_open=average, report_id=UUID4(), ts_last=now, ts_init=now,
    )
