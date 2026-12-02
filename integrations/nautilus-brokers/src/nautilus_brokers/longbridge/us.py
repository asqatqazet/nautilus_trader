"""Adapt the Longbridge US account's separate read APIs to the execution client."""

import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from .auth import PAPER_CHANNEL
from .orders import name


_LOG = logging.getLogger(__name__)
_SIDES = {1: "Buy", 2: "Sell"}


def _decimal(value):
    n = Decimal(str(value))
    if not n.is_finite():
        raise ValueError("Invalid numeric field in Longbridge US response")
    return n


def _time(value):
    if not value or int(value) <= 0:
        raise ValueError("Missing Longbridge US order timestamp")
    return datetime.fromtimestamp(int(value), timezone.utc)


class LongbridgeUSTradeContext:
    def __init__(self, native, account_channel, *, account_key, symbols, journal_path=None):
        # selected_account already matched the SDK's US data-center credentials.
        # The account channel can be "us" or a clearing-specific name.
        if (not account_channel or account_channel == PAPER_CHANNEL or not account_key or not symbols
                or any(not s.endswith(".US") for s in symbols)):
            raise ValueError("Longbridge US real trading requires a US account and .US symbols")
        self.native = native
        self.channel = account_channel
        self.symbols = frozenset(symbols)
        self.account = account_key
        path = Path(journal_path or os.getenv("LONGBRIDGE_US_JOURNAL_PATH") or
                    Path(os.getenv("XDG_STATE_HOME", "~/.local/state")) /
                    "nautilus-brokers/longbridge-us.sqlite3").expanduser()
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        with self.db:
            self.db.execute("""CREATE TABLE IF NOT EXISTS us_orders (
                account TEXT NOT NULL, remark TEXT NOT NULL, venue TEXT,
                symbol TEXT NOT NULL, side TEXT NOT NULL, order_type TEXT NOT NULL,
                tif TEXT NOT NULL, request_id TEXT NOT NULL, qty TEXT NOT NULL, price TEXT,
                PRIMARY KEY(account, remark), UNIQUE(account, venue))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS us_closed (
                account TEXT NOT NULL, remark TEXT NOT NULL, PRIMARY KEY(account, remark))""")

    def _finished(self, remark):
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO us_closed VALUES (?,?)', (self.account, remark))

    def _open_records(self):
        return self.db.execute("""SELECT o.venue FROM us_orders o LEFT JOIN us_closed c
            ON c.account=o.account AND c.remark=o.remark WHERE o.account=? AND c.remark IS NULL""",
            (self.account,)).fetchall()

    def close(self):
        self.db.close()

    async def stock_positions(self):
        overview = await self.native.us_asset_overview()
        positions = []
        for holding in overview.stock_list:
            symbol = holding.full_symbol or f"{holding.symbol}.{holding.market}"
            if symbol not in self.symbols:
                continue
            size = _decimal(holding.quantity)
            if holding.position_side == "SHORT":
                size = -abs(size)
            elif holding.position_side != "LONG" or size < 0:
                raise ValueError(f"Invalid US position direction for {symbol}")
            positions.append(SimpleNamespace(symbol=symbol, quantity=size,
                cost_price=_decimal(holding.average_cost) if holding.average_cost else None))
        return SimpleNamespace(channels=[SimpleNamespace(account_channel=self.channel, positions=positions)])

    async def account_balance(self):
        snapshot = await self.native.us_cash_and_buy_power()
        currency = snapshot.buy_limit_info.currency or snapshot.margin_status.currency
        entries = [SimpleNamespace(currency=r.currency, available_cash=_decimal(r.available_cash),
                                   frozen_cash=_decimal(r.frozen_cash), settling_cash=None)
                   for r in snapshot.cash_list]
        # US balances expose outstanding cash separately; AP's settling_cash and
        # initial margin have no documented direct equivalents.
        local = next((r for r in snapshot.cash_list if r.currency == currency), None)
        return [SimpleNamespace(currency=currency, net_assets=snapshot.margin_status.nlv or None,
            total_cash=local.total_amount if local else None, init_margin=None,
            maintenance_margin=snapshot.margin_status.mmr or None, cash_infos=entries)]

    async def submit_order(self, **payload):
        if payload['symbol'] not in self.symbols:
            raise ValueError("Order symbol outside configured Longbridge US equities")
        remark = payload['remark']
        values = (payload['symbol'], name(payload['side']), name(payload['order_type']),
                  name(payload['time_in_force']), payload['client_request_id'],
                  str(payload['submitted_quantity']),
                  str(payload['submitted_price']) if 'submitted_price' in payload else None)
        with self.db:
            inserted = self.db.execute("""INSERT INTO us_orders
                (account,remark,symbol,side,order_type,tif,request_id,qty,price)
                VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(account,remark) DO NOTHING""",
                (self.account, remark, *values)).rowcount
        if not inserted:
            previous = self.db.execute("""SELECT symbol,side,order_type,tif,request_id,qty,price,venue
                FROM us_orders WHERE account=? AND remark=?""", (self.account, remark)).fetchone()
            if tuple(previous)[:-1] != values:
                raise ValueError("Longbridge US client order ID already has different instructions")
            if previous['venue']:
                return SimpleNamespace(order_id=previous['venue'])
            raise RuntimeError("Previous Longbridge US submission is unresolved; verify broker order history")
        try:
            response = await self.native.submit_order(**payload)
        except Exception as exc:
            from .execution import confirmed_rejection
            if confirmed_rejection(exc):
                self._finished(remark)
            raise
        venue = str(response.order_id)
        if not venue.isascii() or not venue.isdecimal():
            raise ValueError("Invalid US venue order ID in submission response")
        self._acknowledge(remark, venue)
        return response

    def _acknowledge(self, remark, venue):
        with self.db:
            n = self.db.execute("""UPDATE us_orders SET venue=? WHERE account=? AND remark=?
                AND (venue IS NULL OR venue=?)""", (venue, self.account, remark, venue)).rowcount
            if n != 1:
                raise ValueError("Inconsistent Longbridge US order identity")

    async def cancel_order(self, order_id):
        return await self.native.cancel_order(order_id)

    async def replace_order(self, order_id, qty, *, price=None):
        return await self.native.replace_order(order_id, qty, price=price)

    def _owned(self, venue, remark):
        return self.db.execute("""SELECT * FROM us_orders WHERE account=? AND
            (venue=? OR (venue IS NULL AND remark=?))""", (self.account, venue, remark)).fetchone()

    async def _detail(self, venue):
        if not venue.isascii() or not venue.isdecimal():
            raise ValueError("Invalid US venue order ID")
        row = (await self.native.us_order_detail(venue)).order
        if row is None or row.id != venue or (row.account_channel and row.account_channel != self.channel):
            raise ValueError("Longbridge US order detail does not match the requested account/order")
        return row

    def _normalize(self, row, own):
        venue = str(row.id)
        side = _SIDES.get(row.action, 'Unknown')
        symbol = row.symbol or (own['symbol'] if own and own['venue'] else '')
        if own:
            if (symbol, side, row.order_type) != (own['symbol'], own['side'], own['order_type']):
                raise RuntimeError(f"Longbridge US order {venue} conflicts with its original instructions")
        qty = _decimal(row.quantity)
        filled = _decimal(row.executed_qty)
        avg = _decimal(row.executed_price) if filled else None
        price = _decimal(row.price) if row.order_type == 'LO' else None
        if qty <= 0 or not 0 <= filled <= qty or (filled and avg <= 0) or (price is not None and price <= 0):
            raise ValueError(f"Invalid US order price or quantity for {venue}")
        if own and own['venue'] is None:
            if qty != _decimal(own['qty']) or (price is not None and price != _decimal(own['price'])):
                raise ValueError(f"Longbridge US submission details do not match {venue}")
            self._acknowledge(own['remark'], venue)
        update = getattr(row, 'updated_at', None) or getattr(row, 'done_at', None)
        # Numeric US time_in_force codes have no verified AP enum mapping. Only
        # the locally registered order's original TIF is suitable for a report.
        status = row.status.removesuffix('Status')
        if own and status in {'Canceled', 'Expired', 'Filled', 'PartialWithdrawal', 'Rejected'}:
            self._finished(own['remark'])
        return SimpleNamespace(order_id=venue, symbol=symbol, order_type=row.order_type,
            status=status, side=side, time_in_force=own['tif'] if own else 'Unknown',
            remark=own['remark'] if own else '', quantity=qty, executed_quantity=filled, price=price,
            executed_price=avg, submitted_at=_time(row.submitted_at),
            updated_at=_time(update) if update and str(update) != '0' else None, msg=getattr(row, 'msg', ''))

    async def order_detail(self, order_id):
        row = await self._detail(order_id)
        return self._normalize(row, self._owned(order_id, getattr(row, 'remark', '')))

    async def _orders(self, symbol, start, end, query_type):
        page, seen, result = 1, set(), []
        previous_length = None
        unresolved = any(r['venue'] is None for r in self._open_records())
        while True:
            data = json.loads(await self.native.us_query_orders(symbol=symbol, start_at=start, end_at=end,
                query_type=query_type, page=page, limit=100))
            rows = data['orders']
            if not rows:
                break
            before = len(seen)
            for raw in rows:
                venue = str(raw['id'])
                if venue in seen:
                    continue
                seen.add(venue)
                row = SimpleNamespace(**raw)
                own = self._owned(venue, raw.get('remark', ''))
                broker_symbol = raw.get('symbol', '')
                if broker_symbol and broker_symbol not in self.symbols:
                    continue
                if not own and unresolved:
                    # US order lists can omit remarks. The detail may still
                    # identify a submission whose HTTP acknowledgement was lost.
                    row = await self._detail(venue)
                    own = self._owned(venue, row.remark)
                if not own:
                    if broker_symbol in self.symbols:
                        _LOG.warning('Skipping external US order %s: original time in force unavailable', venue)
                    continue
                if not getattr(row, 'symbol', ''):
                    row = await self._detail(venue)
                try:
                    normalized = self._normalize(row, own)
                except (AttributeError, ArithmeticError, ValueError):
                    if not isinstance(row, SimpleNamespace):
                        raise
                    normalized = self._normalize(await self._detail(venue), own)
                result.append(normalized)
            if data.get('total_count') and len(seen) >= int(data['total_count']):
                break
            # The server can cap the page size below the requested 100. Follow
            # the official CLI rule when total_count is missing: a *shorter*
            # page, or an empty page, ends traversal.
            if not data.get('total_count') and previous_length and len(rows) < min(100, previous_length):
                break
            if len(seen) == before:
                raise RuntimeError('Longbridge US order pagination did not advance')
            previous_length = len(rows)
            page += 1
        return result

    async def today_orders(self, symbol=None):
        now = datetime.now(ZoneInfo('America/New_York'))
        recent = await self._orders(symbol, int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()),
                                    int(now.timestamp()), 0)
        # A previous day's GTC order may still be open. The US query endpoint
        # defaults to a 90-day range, so consult the local journal during recovery too.
        pending = await self._orders(symbol, 0, int(now.timestamp()), 1)
        result = {r.order_id: r for r in (*recent, *pending)}
        for saved in self._open_records():
            venue = saved['venue']
            if venue and venue not in result:
                row = await self.order_detail(venue)
                if symbol is None or row.symbol == symbol:
                    result[venue] = row
        return list(result.values())

    async def history_orders(self, symbol=None, start_at=None, end_at=None):
        return await self._orders(symbol, int(start_at.timestamp()) if start_at else 0,
                                  int(end_at.timestamp()) if end_at else 0, 0)

    async def all_executions(self, *, order_id=None, symbol=None, start_at=None, end_at=None, page=1):
        if page != 1:
            raise ValueError('Longbridge US SDK handles historical execution pagination internally')
        # v1 history filters by entry date and can lag across days. Include
        # earlier orders, merge today's endpoint and filter the actual fill time.
        end = end_at or datetime.now(timezone.utc)
        start = start_at or end - timedelta(days=90)
        if start > end:
            raise ValueError('Invalid Longbridge US execution time range')
        historic = await self.native.history_executions(symbol=symbol, start_at=start - timedelta(days=90), end_at=end)
        today = await self.native.today_executions(symbol=symbol, order_id=order_id)
        found, owners = {}, {}
        unresolved = any(r['venue'] is None for r in self._open_records())
        for row in (*historic, *today):
            venue = row.order_id
            if (row.symbol not in self.symbols or (symbol and row.symbol != symbol)
                    or (order_id and venue != order_id) or not start.timestamp() <= row.trade_done_at.timestamp() <= end.timestamp()):
                continue
            key = venue, row.trade_id
            if not row.trade_id or row.quantity <= 0 or row.price <= 0:
                raise ValueError(f'Invalid execution details for US order {venue}')
            if venue not in owners:
                own = self._owned(venue, '')
                if own is None and unresolved:
                    detail = await self._detail(venue)
                    own = self._owned(venue, detail.remark)
                    if own:
                        self._normalize(detail, own)
                owners[venue] = own
            own = owners[venue]
            if own is None:
                # External US orders lack verified time-in-force. Leave their
                # fills out alongside the order; the account's positions include them.
                continue
            if row.symbol != own['symbol']:
                raise ValueError(f'Longbridge US execution symbol conflicts with order {venue}')
            side = name(row.side)
            if side not in ('Buy', 'Sell'):
                side = own['side']
            elif side != own['side']:
                raise ValueError(f'Longbridge US execution side conflicts with order {venue}')
            fill = SimpleNamespace(order_id=venue, trade_id=row.trade_id, symbol=row.symbol,
                trade_done_at=row.trade_done_at, price=row.price, quantity=row.quantity, side=side)
            if key in found and found[key] != fill:
                raise ValueError(f'Conflicting executions for US order {venue}')
            found[key] = fill
        return SimpleNamespace(trades=list(found.values()), has_more=False)
