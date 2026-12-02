import asyncio
import hashlib
import os
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide, OrderStatus
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, InstrumentId, Symbol, VenueOrderId
from nautilus_trader.model.objects import AccountBalance, Money

from .config import VENUE
from .journal import OrderJournal
from .orders import decimal, order_payload, position_report, reports, symbol_for
from .transport import SchwabHTTPError, required_env


_TERMINAL = {OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED, OrderStatus.FILLED}


class SchwabExecClient(LiveExecutionClient):
    def __init__(self, loop, client_id, msgbus, cache, clock, config, session):
        account_type = (config.account_type or os.getenv("SCHWAB_ACCOUNT_TYPE", "MARGIN")).upper()
        if account_type not in {"CASH", "MARGIN"}:
            raise ValueError("SCHWAB_ACCOUNT_TYPE must be CASH or MARGIN")
        super().__init__(loop=loop, client_id=client_id, venue=VENUE, oms_type=OmsType.NETTING,
                         account_type=getattr(AccountType, account_type), base_currency=USD,
                         instrument_provider=InstrumentProvider(), msgbus=msgbus, cache=cache,
                         clock=clock, config=config)
        self._expected_account_type = account_type
        self._schwab = session
        self._symbols = set(config.symbols)
        self._interval = config.poll_interval_secs
        self._journal_path = config.journal_path
        self._journal = None
        self._poll_task = None
        self._seen = {}

    async def _connect(self):
        if not self._symbols or self._interval <= 0:
            raise ValueError("Configure Schwab symbols and a positive execution polling interval")
        self._hash = required_env("SCHWAB_ACCOUNT_HASH")
        self._schwab.acquire()
        try:
            account = await self._schwab.account(self._hash)
            if account["type"] != self._expected_account_type:
                raise ValueError(f"Set SCHWAB_ACCOUNT_TYPE to the linked account type {account['type']}")
            account_key = hashlib.sha256(self._hash.encode()).hexdigest()[:20]
            self._set_account_id(AccountId(f"{self.id.value}-{account_key}"))
            path = self._journal_path or os.getenv("SCHWAB_JOURNAL_PATH") or (
                Path(os.getenv("XDG_STATE_HOME", "~/.local/state")) / "nautilus-brokers/schwab.sqlite3"
            )
            self._journal = OrderJournal(path, account_key)
            for client, venue in self._journal.active():
                if venue is None:
                    self._log.error(f"Verify outstanding submission {client} in Schwab order history")
            self._publish_balance(account)
            self._seen.clear()
            self._poll_task = self._loop.create_task(self._poll())
        except BaseException:
            if self._journal:
                self._journal.close()
                self._journal = None
            await self._schwab.release()
            raise

    async def _disconnect(self):
        if self._poll_task is not None:
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None
            self._journal.close()
            self._journal = None
            await self._schwab.release()

    def _publish_balance(self, account):
        balances = account["currentBalances"]
        # Represent USD cash separately from liquidation value or leveraged buying power.
        total = decimal(balances["cashBalance"])
        available = balances.get("cashAvailableForTrading", balances.get("availableFunds"))
        free = total if available is None else min(total, decimal(available))
        balance = AccountBalance(Money(total, USD), Money(total - free, USD), Money(free, USD))
        self.generate_account_state(
            balances=[balance], margins=[], reported=True, ts_event=self._clock.timestamp_ns(),
            info={"currentBalances": balances},
        )

    async def _query_account(self, command):
        self._publish_balance(await self._schwab.account(self._hash))

    async def _submit_order(self, command):
        order = command.order
        if order.is_closed:
            return
        args = (order.strategy_id, order.instrument_id, order.client_order_id)
        try:
            payload = order_payload(order, self._symbols)
        except ValueError as exc:
            self.generate_order_denied(*args, str(exc), self._clock.timestamp_ns())
            return
        client = order.client_order_id.value
        if not self._journal.reserve(client):
            self._log.warning(f"Ignored duplicate Schwab submission {client}")
            return
        self.generate_order_submitted(*args, self._clock.timestamp_ns())
        try:
            venue = await self._schwab.submit(self._hash, payload)
            self._journal.acknowledge(client, venue)
        except SchwabHTTPError as exc:
            if exc.definite_rejection:
                self._journal.finish(client)
                self.generate_order_rejected(*args, str(exc), self._clock.timestamp_ns())
                return
            self._log.error(f"Unconfirmed Schwab submission {client} ({exc}); verify in order history")
            return
        except Exception as exc:
            self._log.error(f"Unconfirmed Schwab submission {client} ({type(exc).__name__}); "
                            "verify in order history before sending another order")
            return
        self.generate_order_accepted(*args, VenueOrderId(venue), self._clock.timestamp_ns())

    async def _submit_order_list(self, command):
        for order in command.order_list.orders:
            self.generate_order_denied(order.strategy_id, order.instrument_id, order.client_order_id,
                                       "Schwab order lists are unsupported", self._clock.timestamp_ns())

    async def _modify_order(self, command):
        self.generate_order_modify_rejected(command.strategy_id, command.instrument_id,
                                            command.client_order_id, command.venue_order_id,
                                            "Cancel and submit a new Schwab order",
                                            self._clock.timestamp_ns())

    async def _cancel(self, strategy_id, instrument_id, client_id, venue_id):
        args = (strategy_id, instrument_id, client_id, venue_id)
        mapped = self._journal.venue(client_id.value)
        if mapped is None:
            cached = self._cache.order(client_id)
            if (cached is not None and cached.account_id == self.account_id
                    and cached.instrument_id == instrument_id and cached.venue_order_id is not None):
                mapped = cached.venue_order_id.value
        if (mapped is None or instrument_id.venue != VENUE
                or (venue_id is not None and mapped != venue_id.value)):
            self.generate_order_cancel_rejected(*args, "Missing or inconsistent Schwab order ID",
                                                self._clock.timestamp_ns())
            return
        try:
            await self._schwab.call("cancel_order", mapped, self._hash)
        except SchwabHTTPError as exc:
            if exc.definite_rejection:
                self.generate_order_cancel_rejected(*args, str(exc), self._clock.timestamp_ns())
                return
            self._log.error(f"Unconfirmed cancel of {client_id}: HTTP {exc.status}")
        except Exception as exc:
            self._log.error(f"Unconfirmed cancel of {client_id} ({type(exc).__name__})")
        # A successful DELETE only acknowledges the request; poll the final broker status.

    async def _cancel_order(self, command):
        await self._cancel(command.strategy_id, command.instrument_id, command.client_order_id,
                           command.venue_order_id)

    async def _cancel_all_orders(self, command):
        orders = self._cache.orders_open(venue=VENUE, instrument_id=command.instrument_id,
                                        strategy_id=command.strategy_id)
        for order in orders:
            if (order.account_id == self.account_id
                    and command.order_side in (OrderSide.NO_ORDER_SIDE, order.side)):
                await self._cancel(order.strategy_id, order.instrument_id, order.client_order_id,
                                   order.venue_order_id)

    async def _batch_cancel_orders(self, command):
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _get_order(self, venue):
        try:
            response = await self._schwab.call("get_order", venue, self._hash)
        except SchwabHTTPError as exc:
            if exc.status == 404:
                return None
            raise
        return response.json()

    def _reports(self, raw):
        venue = str(raw["orderId"])
        client = self._journal.client(venue)
        client_id = ClientOrderId(client) if client else self._cache.client_order_id(VenueOrderId(venue))
        return reports(raw, self.account_id, client_id, self._clock.timestamp_ns())

    @staticmethod
    def _fills_complete(status, fills):
        return sum(f.last_qty.as_decimal() for f in fills) == status.filled_qty.as_decimal()

    async def _history_reports(self, raw):
        status, fills = self._reports(raw)
        if self._fills_complete(status, fills):
            return status, fills
        # A summary can arrive before executions. Request individual details before
        # publishing historical reports so Nautilus does not infer a fill at a limit price.
        detail = await self._get_order(str(raw["orderId"]))
        if detail is not None:
            status, fills = self._reports(detail)
            if self._fills_complete(status, fills):
                return status, fills
        raise RuntimeError(f"Schwab execution details incomplete for order {raw['orderId']}")

    def _matches(self, raw, instrument_id):
        symbol = symbol_for(raw)
        return symbol in self._symbols and (
            instrument_id is None or instrument_id == InstrumentId(Symbol(symbol), VENUE)
        )

    async def generate_order_status_report(self, command):
        venue = command.venue_order_id
        if venue is None and command.client_order_id is not None:
            mapped = self._journal.venue(command.client_order_id.value)
            venue = VenueOrderId(mapped) if mapped else self._cache.venue_order_id(command.client_order_id)
        if venue is None:
            return None
        raw = await self._get_order(venue.value)
        if raw is not None and self._matches(raw, command.instrument_id):
            status, fills = self._reports(raw)
            if self._fills_complete(status, fills):
                return status
        return None

    async def _list_orders(self, command, by_fill=False):
        venue = getattr(command, "venue_order_id", None)
        if venue is not None:
            raw = await self._get_order(venue.value)
            return [raw] if raw and self._matches(raw, command.instrument_id) else []
        # schwab-py serializes a datetime with a literal "Z" and does not convert it.
        end = pd.to_datetime(command.end, utc=True) if command.end else datetime.now(timezone.utc)
        # Broker filters on entry time. A fill in the requested interval can belong to
        # an older GTC order, so extend the search for fill and open-order queries.
        start = pd.to_datetime(command.start, utc=True) if command.start else end - timedelta(days=365)
        if start > end:
            raise ValueError("Invalid Schwab report time range")
        if by_fill and command.start is not None:
            start -= timedelta(days=365)
        if getattr(command, "open_only", False):
            start = min(start, end - timedelta(days=365))
        intervals = [(start, end)]
        orders = {}
        while intervals:
            lower, upper = intervals.pop()
            if upper - lower > timedelta(days=365):
                middle = lower + timedelta(days=365)
            else:
                response = await self._schwab.call(
                    "get_orders_for_account", self._hash,
                    from_entered_datetime=lower, to_entered_datetime=upper, max_results=5000,
                )
                rows = response.json()
                if len(rows) < 5000:
                    orders.update((row["orderId"], row) for row in rows
                                  if self._matches(row, command.instrument_id))
                    continue
                if upper - lower < timedelta(seconds=2):
                    raise RuntimeError("Schwab returned 5000 orders within one second")
                middle = lower + (upper - lower) / 2
            # Query overlapping endpoints because Schwab truncates timestamps in the URL.
            intervals.extend(((middle, upper), (lower, middle)))
        return list(orders.values())

    async def generate_mass_status(self, lookback_mins=None):
        try:
            return await super().generate_mass_status(lookback_mins)
        finally:
            self.reconciliation_active = False

    async def generate_order_status_reports(self, command):
        result = []
        for raw in await self._list_orders(command):
            report, _ = await self._history_reports(raw)
            if not command.open_only or report.order_status not in _TERMINAL:
                result.append(report)
        return result

    async def generate_fill_reports(self, command):
        result = []
        for raw in await self._list_orders(command, by_fill=True):
            _, fills = await self._history_reports(raw)
            result.extend(f for f in fills if
                          (command.start is None or f.ts_event >= pd.Timestamp(command.start).value) and
                          (command.end is None or f.ts_event <= pd.Timestamp(command.end).value))
        return result

    async def generate_position_status_reports(self, command):
        account = await self._schwab.account(self._hash)
        now = self._clock.timestamp_ns()
        result = []
        for position in account.get("positions", ()):
            if (position["instrument"]["assetType"] == "EQUITY"
                    and position["instrument"]["symbol"] in self._symbols):
                report = position_report(position, self.account_id, now)
                if command.instrument_id is None or report.instrument_id == command.instrument_id:
                    result.append(report)
        # Absent equities in a successful account snapshot have a known zero position.
        wanted = {InstrumentId(Symbol(s), VENUE) for s in self._symbols}
        if command.instrument_id is not None:
            wanted &= {command.instrument_id}
        for instrument_id in sorted(wanted - {r.instrument_id for r in result}, key=str):
            result.append(PositionStatusReport.create_flat(self.account_id, instrument_id, 0, now))
        return result

    async def _poll(self):
        next_balance = self._loop.time() + 30
        while True:
            await asyncio.sleep(self._interval)
            if self.reconciliation_active:
                continue
            # Include working orders discovered in the broker's startup snapshot.
            watched = {o.client_order_id.value: o.venue_order_id.value
                       for o in self._cache.orders_open(venue=VENUE)
                       if o.account_id == self.account_id and o.venue_order_id is not None
                       and o.instrument_id.symbol.value in self._symbols}
            watched.update(self._journal.active())
            for client, venue in watched.items():
                if venue is None:
                    continue
                try:
                    raw = await self._get_order(venue)
                    if raw is None:
                        continue
                    status, fills = self._reports(raw)
                    stamp = (status.order_status, status.filled_qty, tuple(f.trade_id for f in fills))
                    if self._seen.get(venue) == stamp:
                        continue
                    # Wait for the actual executions rather than synthesize their prices.
                    if not self._fills_complete(status, fills):
                        self._log.warning(f"Schwab execution details incomplete for {venue}")
                        continue
                    previous = self._seen.get(venue)
                    previous_ids = set(previous[2]) if previous else set()
                    for fill in fills:
                        if fill.trade_id not in previous_ids:
                            self._send_fill_report(fill)
                    self._send_order_status_report(status)
                    if status.order_status in _TERMINAL:
                        self._journal.finish(client)
                        self._seen.pop(venue, None)
                    else:
                        self._seen[venue] = stamp
                except Exception as exc:
                    self._log.error(f"Schwab order polling failed for {client} ({type(exc).__name__})")
            if self._loop.time() >= next_balance:
                try:
                    await self._query_account(None)
                except Exception as exc:
                    self._log.error(f"Schwab balance polling failed ({type(exc).__name__})")
                next_balance = self._loop.time() + 30
