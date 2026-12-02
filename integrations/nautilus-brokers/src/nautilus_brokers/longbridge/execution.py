"""Route Longbridge account execution, order updates and reconciliation."""

import asyncio
from collections import defaultdict
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from longbridge import openapi as lb
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.live.factories import LiveExecClientFactory
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide, OrderStatus
from nautilus_trader.model.identifiers import AccountId, ClientId, VenueOrderId
from nautilus_trader.model.objects import Currency, MarginBalance, Money

from .auth import PAPER_CHANNEL, selected_account
from .config import VENUE
from .orders import (
    TERMINAL, cash_balances, client_id_for, fill_report, instrument_id, name, order_payload,
    order_report, position_report, supported_order, timestamp_ns,
)


async def create_trade_context(mode, symbols):
    # The SDK constructor is synchronous and performs I/O on the first awaitable call.
    cfg, channel, account_key, is_us = selected_account(mode)
    context = lb.AsyncTradeContext.create(cfg)
    if is_us:
        from .us import LongbridgeUSTradeContext
        context = LongbridgeUSTradeContext(context, channel, account_key=account_key, symbols=symbols)
    return context, account_key


def confirmed_rejection(exc):
    if not isinstance(exc, lb.OpenApiException):
        return False
    if exc.kind == lb.ErrorKind.Http:
        return exc.code in (400, 401, 403, 404, 422)
    # OpenAPI's 4xxxxx validation, permission and order errors.
    return (exc.kind == lb.ErrorKind.OpenApi and exc.code is not None
            and (400000 <= exc.code < 500000 or exc.code == 603200))


class LongbridgeExecClient(LiveExecutionClient):
    def __init__(self, loop, client_id, msgbus, cache, clock, config):
        super().__init__(
            loop=loop, client_id=client_id, venue=VENUE, oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN, base_currency=None,
            instrument_provider=InstrumentProvider(), msgbus=msgbus, cache=cache,
            clock=clock, config=config,
        )
        self._mode = config.mode
        self._symbols = set(config.symbols)
        self._interval = config.poll_interval_secs
        self._trade = None
        self._poll_task = None
        self._active = {}
        self._by_client = {}
        self._seen = {}
        self._unconfirmed = {}
        self._submitting = set()

    async def _connect(self):
        if self._mode not in ("real", "paper") or not self._symbols or self._interval <= 0:
            raise ValueError("Invalid Longbridge mode, symbols or poll interval")
        if any(not s.endswith((".HK", ".US")) for s in self._symbols):
            raise ValueError("Longbridge execution requires .HK or .US equity symbols")
        self._trade, key_id = await create_trade_context(self._mode, self._symbols)
        try:
            self._check_channels((await self._trade.stock_positions()).channels)
            identity = AccountId(f"{self.id.value}-{self._mode.upper()}{key_id}")
            if self.account_id is not None and self.account_id != identity:
                raise ValueError("Create a new TradingNode when switching Longbridge accounts")
            self._set_account_id(identity)
            await self._query_account(None)
            self._poll_task = self._loop.create_task(self._poll())
        except BaseException:
            self._close_context()
            raise

    def _check_channels(self, channels):
        for channel in channels:
            if not channel.account_channel or ((channel.account_channel == PAPER_CHANNEL) != (self._mode == "paper")):
                raise ValueError(f"Broker reported an incompatible account channel for {self._mode}")

    async def _disconnect(self):
        if self._poll_task is not None:
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None
        self._close_context()

    def _close_context(self):
        close = getattr(self._trade, "close", None)
        if close:
            close()
        self._trade = None

    async def _query_account(self, command):
        accounts = await self._trade.account_balance()
        def amount(value):
            return str(value) if value is not None else None
        info = {r.currency: {"net_assets": amount(r.net_assets), "total_cash": amount(r.total_cash),
                             "initial_margin": amount(r.init_margin), "maintenance_margin": amount(r.maintenance_margin),
                             "settling_cash": {x.currency: amount(x.settling_cash) for x in r.cash_infos}}
                for r in accounts}
        margins = [MarginBalance(Money(r.init_margin, Currency.from_str(r.currency)),
                                 Money(r.maintenance_margin, Currency.from_str(r.currency)))
                   for r in accounts if r.init_margin is not None and r.maintenance_margin is not None]
        self.generate_account_state(balances=cash_balances(accounts), margins=margins, reported=True,
                                    ts_event=self._clock.timestamp_ns(), info=info)

    async def _submit_order(self, command):
        order = command.order
        if order.is_closed:
            return
        client = order.client_order_id
        args = (order.strategy_id, order.instrument_id, client)
        try:
            payload = order_payload(order, self._symbols)
        except ValueError as exc:
            self.generate_order_denied(*args, str(exc), self._clock.timestamp_ns())
            return
        if client in self._by_client or client in self._unconfirmed or client in self._submitting:
            self._log.warning(f"Ignored duplicate Longbridge submission {client}")
            return
        started = datetime.now(timezone.utc)
        self._submitting.add(client)
        self.generate_order_submitted(*args, self._clock.timestamp_ns())
        try:
            response = await self._trade.submit_order(**payload)
            venue = VenueOrderId(response.order_id)
        except Exception as exc:
            if confirmed_rejection(exc):
                self.generate_order_rejected(*args, str(exc), self._clock.timestamp_ns())
                return
            self._unconfirmed[client] = started
            self._log.error(f"Longbridge submission {client} unconfirmed ({type(exc).__name__}); checking broker orders")
            return
        finally:
            self._submitting.discard(client)
        self._by_client[client] = venue
        self._active[venue] = client
        self.generate_order_accepted(*args, venue, self._clock.timestamp_ns())

    async def _submit_order_list(self, command):
        for order in command.order_list.orders:
            self.generate_order_denied(order.strategy_id, order.instrument_id, order.client_order_id,
                                       "Longbridge order lists are unsupported", self._clock.timestamp_ns())

    def _owned_venue(self, client, supplied, instrument):
        if instrument.venue != VENUE or instrument.symbol.value not in self._symbols:
            return None
        venue = self._by_client.get(client)
        cached = self._cache.order(client)
        if cached is not None:
            if cached.account_id != self.account_id or cached.instrument_id != instrument:
                return None
            venue = venue or cached.venue_order_id
        if supplied is not None and supplied != venue:
            return None
        return venue

    async def _cancel(self, strategy_id, instrument, client, supplied):
        venue = self._owned_venue(client, supplied, instrument)
        if venue is None:
            self.generate_order_cancel_rejected(strategy_id, instrument, client, supplied,
                "Unconfirmed Longbridge order identity", self._clock.timestamp_ns())
            return
        try:
            await self._trade.cancel_order(venue.value)
        except Exception as exc:
            if confirmed_rejection(exc):
                self.generate_order_cancel_rejected(strategy_id, instrument, client, venue,
                                                    str(exc), self._clock.timestamp_ns())
            else:
                self._log.error(f"Longbridge cancellation {client} unconfirmed ({type(exc).__name__})")

    async def _cancel_order(self, command):
        await self._cancel(command.strategy_id, command.instrument_id, command.client_order_id,
                           command.venue_order_id)

    async def _cancel_all_orders(self, command):
        for order in self._cache.orders_open(venue=VENUE, instrument_id=command.instrument_id,
                                            strategy_id=command.strategy_id):
            if order.account_id == self.account_id and command.order_side in (OrderSide.NO_ORDER_SIDE, order.side):
                await self._cancel(order.strategy_id, order.instrument_id, order.client_order_id,
                                   order.venue_order_id)

    async def _batch_cancel_orders(self, command):
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _modify_order(self, command):
        args = (command.strategy_id, command.instrument_id, command.client_order_id, command.venue_order_id)
        venue = self._owned_venue(command.client_order_id, command.venue_order_id, command.instrument_id)
        order = self._cache.order(command.client_order_id)
        if venue is None or order is None or command.trigger_price is not None:
            self.generate_order_modify_rejected(*args, "Unsupported Longbridge modification", self._clock.timestamp_ns())
            return
        shares = (command.quantity or order.quantity).as_decimal()
        if shares <= 0 or shares != shares.to_integral_value() or (command.price is not None and command.price <= 0):
            self.generate_order_modify_rejected(*args, "Invalid Longbridge replacement", self._clock.timestamp_ns())
            return
        try:
            await self._trade.replace_order(venue.value, shares,
                                            price=command.price.as_decimal() if command.price is not None else None)
        except Exception as exc:
            if confirmed_rejection(exc):
                self.generate_order_modify_rejected(*args, str(exc), self._clock.timestamp_ns())
            else:
                self._log.error(f"Longbridge modification {command.client_order_id} unconfirmed ({type(exc).__name__})")

    def _matches(self, symbol, instrument):
        return symbol in self._symbols and (instrument is None or instrument == instrument_id(symbol))

    def _client(self, row):
        venue = VenueOrderId(row.order_id)
        return self._active.get(venue) or self._cache.client_order_id(venue) or client_id_for(row)

    def _report(self, row):
        return order_report(row, self.account_id, self._client(row), self._clock.timestamp_ns())

    async def generate_order_status_report(self, command):
        venue = command.venue_order_id
        if venue is None and command.client_order_id:
            venue = self._by_client.get(command.client_order_id) or self._cache.venue_order_id(command.client_order_id)
        if venue is None:
            for row in await self._trade.today_orders():
                if client_id_for(row) == command.client_order_id and self._matches(row.symbol, command.instrument_id):
                    return self._report(row) if supported_order(row) else None
            return None
        row = await self._trade.order_detail(venue.value)
        return self._report(row) if supported_order(row) and self._matches(row.symbol, command.instrument_id) else None

    async def generate_mass_status(self, lookback_mins=None):
        try:
            mass = await super().generate_mass_status(lookback_mins)
            if mass is None:
                return None
            # The broker can publish the order before the trades. Recover any
            # executions outside the lookback and withhold incomplete snapshots
            # so the execution engine cannot infer a fill at an average price.
            initial_fills = mass.fill_reports
            for venue, report in mass.order_reports.items():
                if not report.client_order_id or not report.filled_qty:
                    continue
                fills = initial_fills.get(venue, [])
                expected = report.filled_qty.as_decimal()
                if sum(f.last_qty.as_decimal() for f in fills) == expected:
                    continue
                start = datetime.fromtimestamp(report.ts_accepted / 1e9, timezone.utc)
                rows = await self._fills(venue, start=start, end=datetime.now(timezone.utc))
                known = {f.trade_id.value for f in fills}
                extra = [self._fill_report(r, report.client_order_id,
                         lb.OrderSide.Buy if report.order_side == OrderSide.BUY else lb.OrderSide.Sell)
                         for r in rows if r.trade_id not in known]
                if sum(f.last_qty.as_decimal() for f in [*fills, *extra]) != expected:
                    self._log.error(f"Longbridge order {venue} awaits matching execution records")
                    return None
                mass.add_fill_reports(extra)
            return mass
        finally:
            self.reconciliation_active = False

    async def generate_order_status_reports(self, command):
        symbol = command.instrument_id.symbol.value if command.instrument_id else None
        end = (command.end or datetime.now(timezone.utc)).astimezone(timezone.utc)
        start = (command.start or end - timedelta(days=90)).astimezone(timezone.utc)
        raw = await self._trade.history_orders(symbol=symbol, start_at=start, end_at=end)
        today = await self._trade.today_orders(symbol=symbol)
        merged = {r.order_id: r for r in (*raw, *today)}
        result = []
        for row in merged.values():
            if not self._matches(row.symbol, command.instrument_id) or not supported_order(row):
                continue
            report = self._report(row)
            active = report.order_status not in TERMINAL
            if (not active and command.open_only) or (command.end and report.ts_accepted > timestamp_ns(end)):
                continue
            if command.start and not active and report.ts_last < timestamp_ns(start):
                continue
            result.append(report)
            if report.client_order_id:
                self._by_client[report.client_order_id] = report.venue_order_id
                if active:
                    self._active[report.venue_order_id] = report.client_order_id
        return result

    async def _fills(self, venue=None, symbol=None, start=None, end=None):
        page = 1
        result = {}
        while True:
            response = await self._trade.all_executions(order_id=venue.value if venue else None,
                symbol=symbol, start_at=start.astimezone(timezone.utc) if start else None,
                end_at=end.astimezone(timezone.utc) if end else None, page=page)
            previous_count = len(result)
            for row in response.trades:
                result[(row.order_id, row.trade_id)] = row
            if not response.has_more:
                return result.values()
            if len(result) == previous_count:
                raise RuntimeError("Longbridge execution pagination did not advance")
            page += 1

    def _fill_report(self, row, client, side=None):
        instrument = self._cache.instrument(instrument_id(row.symbol))
        currency = instrument.quote_currency if instrument else Currency.from_str(
            "USD" if row.symbol.endswith(".US") else "HKD")
        return fill_report(row, self.account_id, client, currency, self._clock.timestamp_ns(), side)

    async def generate_fill_reports(self, command):
        symbol = command.instrument_id.symbol.value if command.instrument_id else None
        rows = await self._fills(command.venue_order_id, symbol, command.start, command.end)
        result = []
        order_sides = {}
        for row in rows:
            if not self._matches(row.symbol, command.instrument_id):
                continue
            if row.side == lb.OrderSide.Unknown and row.order_id not in order_sides:
                order_sides[row.order_id] = (await self._trade.order_detail(row.order_id)).side
            client = self._cache.client_order_id(VenueOrderId(row.order_id))
            result.append(self._fill_report(row, client, order_sides.get(row.order_id)))
        return result

    async def generate_position_status_reports(self, command):
        channels = (await self._trade.stock_positions()).channels
        self._check_channels(channels)
        net = defaultdict(Decimal)
        average = {}
        for channel in channels:
            for row in channel.positions:
                if self._matches(row.symbol, command.instrument_id):
                    net[row.symbol] += row.quantity
                    average[row.symbol] = row.cost_price if row.symbol not in average else None
        return [position_report(s, net[s], average.get(s), self.account_id, self._clock.timestamp_ns())
                for s in sorted(self._symbols) if self._matches(s, command.instrument_id)]

    async def _sync_order(self, venue, client):
        row = await self._trade.order_detail(venue.value)
        if row.symbol not in self._symbols or not supported_order(row):
            return
        status = self._report(row)
        stamp = (status.order_status, status.filled_qty, status.quantity, status.price)
        if self._seen.get(venue, (None,))[0] == stamp:
            return
        sent = self._seen.get(venue, (None, set()))[1]
        if status.filled_qty > 0:
            rows = await self._fills(venue, start=row.submitted_at.astimezone(timezone.utc),
                                     end=datetime.now(timezone.utc))
            if sum(r.quantity for r in rows) != row.executed_quantity:
                return  # The execution endpoint can lag behind the order update.
            for fill in sorted(rows, key=lambda x: timestamp_ns(x.trade_done_at)):
                if fill.trade_id not in sent:
                    self._send_fill_report(self._fill_report(fill, client, row.side))
                    sent.add(fill.trade_id)
        self._send_order_status_report(status)
        if status.order_status in TERMINAL:
            self._active.pop(venue, None)
            self._seen.pop(venue, None)
        else:
            self._seen[venue] = (stamp, sent)

    async def _recover_submissions(self):
        earliest = min(self._unconfirmed.values())
        rows = await self._trade.today_orders()
        now = datetime.now(timezone.utc)
        if now.date() != earliest.date() or (now - earliest) >= timedelta(hours=8):
            rows = [*rows, *await self._trade.history_orders(start_at=earliest, end_at=now)]
        for row in rows:
            client = client_id_for(row)
            if client not in self._unconfirmed or row.symbol not in self._symbols:
                continue
            order = self._cache.order(client)
            if order is None or order.instrument_id != instrument_id(row.symbol):
                continue
            venue = VenueOrderId(row.order_id)
            self._by_client[client] = venue
            self._unconfirmed.pop(client)
            if name(row.status) == "Rejected":
                self.generate_order_rejected(order.strategy_id, order.instrument_id, client,
                                             row.msg or "Rejected by Longbridge", timestamp_ns(row.submitted_at))
                continue
            self._active[venue] = client
            if order.status == OrderStatus.SUBMITTED:
                self.generate_order_accepted(order.strategy_id, order.instrument_id, client, venue,
                                             timestamp_ns(row.submitted_at))

    async def _poll(self):
        next_balance = self._loop.time() + 30
        while True:
            await asyncio.sleep(self._interval)
            if self.reconciliation_active:
                continue
            try:
                if self._unconfirmed:
                    await self._recover_submissions()
                for order in self._cache.orders_open(venue=VENUE):
                    if (order.account_id == self.account_id and order.venue_order_id
                            and order.instrument_id.symbol.value in self._symbols):
                        self._active.setdefault(order.venue_order_id, order.client_order_id)
                for venue, client in list(self._active.items()):
                    try:
                        # Acceptance events are queued. Let the engine populate its
                        # venue-to-client index before dispatching individual fills.
                        if self._cache.client_order_id(venue) is None:
                            continue
                        await self._sync_order(venue, client)
                    except Exception as exc:
                        self._log.error(f"Longbridge order {venue} polling failed ({type(exc).__name__})")
                if self._loop.time() >= next_balance:
                    await self._query_account(None)
                    next_balance = self._loop.time() + 30
            except Exception as exc:
                self._log.error(f"Longbridge account polling failed ({type(exc).__name__})")


class LongbridgeLiveExecClientFactory(LiveExecClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        return LongbridgeExecClient(loop, ClientId(name), msgbus, cache, clock, config)
