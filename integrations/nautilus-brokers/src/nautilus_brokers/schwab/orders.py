"""Translate single-leg equity orders and broker execution details."""
from collections import Counter
from decimal import Decimal
from hashlib import sha256

import pandas as pd
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import FillReport, OrderStatusReport, PositionStatusReport
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import (
    ContingencyType, LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
)
from nautilus_trader.model.identifiers import InstrumentId, Symbol, TradeId, VenueOrderId
from nautilus_trader.model.objects import Money, Price, Quantity

from .config import VENUE


def order_payload(order, symbols):
    if order.instrument_id.venue != VENUE or order.instrument_id.symbol.value not in symbols:
        raise ValueError(f"{order.instrument_id} is outside the configured Schwab instruments")
    if order.order_type not in (OrderType.MARKET, OrderType.LIMIT):
        raise ValueError("Schwab supports MARKET and LIMIT orders")
    if order.side not in (OrderSide.BUY, OrderSide.SELL):
        raise ValueError("Schwab requires BUY or SELL")
    if order.time_in_force not in (TimeInForce.DAY, TimeInForce.GTC):
        raise ValueError("Schwab supports DAY and GTC orders")
    if order.order_type == OrderType.MARKET and order.time_in_force != TimeInForce.DAY:
        raise ValueError("Schwab market orders require DAY")
    if (order.is_post_only or order.is_reduce_only or order.is_quote_quantity
            or order.contingency_type != ContingencyType.NO_CONTINGENCY
            or getattr(order, "display_qty", None) is not None):
        raise ValueError("Unsupported Schwab order flags or contingency")
    shares = order.quantity.as_decimal()
    if shares <= 0 or shares != shares.to_integral_value():
        raise ValueError("Schwab requires a positive whole number of shares")

    payload = {
        "session": "NORMAL", "orderStrategyType": "SINGLE",
        "duration": "DAY" if order.time_in_force == TimeInForce.DAY else "GOOD_TILL_CANCEL",
        "orderType": "MARKET" if order.order_type == OrderType.MARKET else "LIMIT",
        "orderLegCollection": [{
            "instruction": "BUY" if order.side == OrderSide.BUY else "SELL",
            "quantity": int(shares),
            "instrument": {"symbol": order.instrument_id.symbol.value, "assetType": "EQUITY"},
        }],
    }
    if order.order_type == OrderType.LIMIT:
        price = order.price.as_decimal()
        if price <= 0:
            raise ValueError("Schwab limit price must be positive")
        # Strip unused precision; Schwab requires at most four places below $1, two above.
        tick = Decimal("0.0001") if price < 1 else Decimal("0.01")
        if price != price.quantize(tick):
            raise ValueError(f"Limit price precision exceeds {tick}")
        payload["price"] = format(price.quantize(tick), "f")
    return payload


_SIDE = {"BUY": OrderSide.BUY, "SELL": OrderSide.SELL, "BUY_TO_COVER": OrderSide.BUY,
         "SELL_SHORT": OrderSide.SELL}
_TYPE = {"MARKET": OrderType.MARKET, "LIMIT": OrderType.LIMIT}
_TIF = {"DAY": TimeInForce.DAY, "GOOD_TILL_CANCEL": TimeInForce.GTC}
_STATUS = {
    **dict.fromkeys(("NEW", "ACCEPTED", "QUEUED", "WORKING", "PENDING_ACTIVATION",
                     "AWAITING_MANUAL_REVIEW", "AWAITING_RELEASE_TIME", "PENDING_ACKNOWLEDGEMENT",
                     "AWAITING_PARENT_ORDER", "AWAITING_CONDITION", "AWAITING_STOP_CONDITION",
                     "AWAITING_UR_OUT"), OrderStatus.ACCEPTED),
    "PENDING_CANCEL": OrderStatus.PENDING_CANCEL, "PENDING_RECALL": OrderStatus.PENDING_CANCEL,
    "PENDING_REPLACE": OrderStatus.PENDING_UPDATE, "REPLACED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED, "CANCELED": OrderStatus.CANCELED,
    "EXPIRED": OrderStatus.EXPIRED, "FILLED": OrderStatus.FILLED,
}


def symbol_for(order):
    legs = order.get("orderLegCollection", [])
    if (len(legs) != 1 or order.get("orderStrategyType") != "SINGLE"
            or order.get("orderType") not in _TYPE or order.get("duration") not in _TIF):
        return None
    leg = legs[0]
    if leg["instrument"]["assetType"] == "EQUITY" and leg.get("instruction") in _SIDE:
        return leg["instrument"]["symbol"]
    return None


def decimal(value):
    return Decimal(str(value))


def qty(value):
    return Quantity.from_str(format(decimal(value).normalize(), "f"))


def reports(order, account_id, client_id, now):
    symbol = symbol_for(order)
    if symbol is None:
        raise ValueError("Unsupported Schwab order")
    instrument = InstrumentId(Symbol(symbol), VENUE)
    venue_id = VenueOrderId(str(order["orderId"]))
    side = _SIDE[order["orderLegCollection"][0]["instruction"]]
    status = _STATUS.get(order["status"])
    if status is None:
        raise ValueError(f"Unknown Schwab order status {order['status']}")
    fields = dict(account_id=account_id, instrument_id=instrument, venue_order_id=venue_id,
                  client_order_id=client_id, order_side=side, ts_init=now)
    fills = []
    occurrences = Counter()
    for activity in order.get("orderActivityCollection", ()):
        if activity.get("executionType") != "FILL":
            continue
        for leg in activity.get("executionLegs", ()):
            timestamp = pd.Timestamp(leg["time"]).value
            price, size = decimal(leg["price"]), decimal(leg["quantity"])
            # Retail API can omit execution IDs. A fill's economic fields and occurrence
            # count within identical fills stay stable if activity arrays are reordered.
            key = (activity.get("activityId"), leg.get("legId"), timestamp, price.normalize(), size.normalize())
            occurrences[key] += 1
            digest = sha256(f"{key!r}/{occurrences[key]}".encode()).hexdigest()[:20]
            fills.append(FillReport(
                **fields, trade_id=TradeId(f"{venue_id.value}-{digest}"), last_qty=qty(size),
                last_px=Price.from_str(format(price, "f")), commission=Money(0, USD),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE, report_id=UUID4(), ts_event=timestamp,
            ))
    exec_qty = sum((fill.last_qty.as_decimal() for fill in fills), Decimal(0))
    quantity = decimal(order.get("quantity") or order["orderLegCollection"][0]["quantity"])
    if order.get("filledQuantity") is not None:
        filled_qty = decimal(order["filledQuantity"])
    elif status == OrderStatus.FILLED:
        filled_qty = quantity
    elif status == OrderStatus.REJECTED:
        filled_qty = exec_qty
    elif order.get("remainingQuantity") is not None and status not in (
        OrderStatus.CANCELED, OrderStatus.EXPIRED,
    ):
        filled_qty = quantity - decimal(order["remainingQuantity"])
    elif order.get("orderActivityCollection") is not None:
        # A canceled remainder can be reported as zero remaining even when unfilled.
        filled_qty = exec_qty
    else:
        raise ValueError(f"Missing Schwab fill quantity for order {venue_id}")
    if not 0 <= filled_qty <= quantity or exec_qty > filled_qty:
        raise ValueError(f"Inconsistent Schwab quantities for order {venue_id}")
    if status == OrderStatus.FILLED and filled_qty != quantity:
        raise ValueError(f"Incomplete FILLED Schwab order {venue_id}")
    if status == OrderStatus.ACCEPTED and filled_qty > 0:
        status = OrderStatus.FILLED if filled_qty == quantity else OrderStatus.PARTIALLY_FILLED
    avg_px = None
    if exec_qty > 0 and exec_qty == filled_qty:
        avg_px = sum(f.last_qty.as_decimal() * f.last_px.as_decimal() for f in fills) / exec_qty
    entered = pd.Timestamp(order["enteredTime"]).value
    last = max([entered, *(f.ts_event for f in fills)])
    if order.get("closeTime"):
        last = max(last, pd.Timestamp(order["closeTime"]).value)
    order_report = OrderStatusReport(
        **fields, order_type=_TYPE[order["orderType"]], time_in_force=_TIF[order["duration"]],
        order_status=status, quantity=qty(quantity), filled_qty=qty(filled_qty),
        price=(Price.from_str(str(order["price"])) if order["orderType"] == "LIMIT" else None),
        avg_px=avg_px, cancel_reason=order.get("statusDescription"), report_id=UUID4(),
        ts_accepted=entered, ts_last=last,
    )
    return order_report, sorted(fills, key=lambda fill: fill.ts_event)


def position_report(entry, account_id, now):
    instrument = InstrumentId(Symbol(entry["instrument"]["symbol"]), VENUE)
    net = decimal(entry["longQuantity"]) - decimal(entry["shortQuantity"])
    if net == 0:
        return PositionStatusReport.create_flat(account_id, instrument, 0, now)
    average = entry.get("averagePrice")
    return PositionStatusReport(
        account_id=account_id, instrument_id=instrument,
        position_side=PositionSide.LONG if net > 0 else PositionSide.SHORT,
        quantity=qty(abs(net)), avg_px_open=decimal(average) if average else None,
        report_id=UUID4(), ts_last=now, ts_init=now,
    )
