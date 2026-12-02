import asyncio
from contextlib import suppress
from decimal import Decimal

from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.identifiers import InstrumentId, Symbol
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import Price, Quantity

from .config import VENUE


def equity(symbol, snapshot, now):
    if snapshot.get("assetMainType") != "EQUITY" or snapshot["symbol"] != symbol:
        raise ValueError(f"Schwab did not identify {symbol} as a US equity")
    symbol = Symbol(symbol)
    return Equity(
        instrument_id=InstrumentId(symbol, VENUE), raw_symbol=symbol, currency=USD,
        price_precision=4, price_increment=Price.from_str("0.0001"),
        lot_size=Quantity.from_int(1), ts_event=now, ts_init=now,
    )


def quote_tick(instrument, snapshot, now):
    quote = snapshot.get("quote") or {}
    if any(quote.get(key) is None for key in ("bidPrice", "askPrice", "bidSize", "askSize")):
        return None
    bid, ask = (Decimal(str(quote[key])) for key in ("bidPrice", "askPrice"))
    event_ms = quote.get("quoteTime")
    if (not bid.is_finite() or not ask.is_finite() or min(bid, ask) <= 0 or ask < bid
            or min(quote["bidSize"], quote["askSize"]) < 0 or not event_ms):
        return None
    return QuoteTick(
        instrument_id=instrument.id, bid_price=instrument.make_price(bid),
        ask_price=instrument.make_price(ask), bid_size=Quantity.from_int(quote["bidSize"]),
        ask_size=Quantity.from_int(quote["askSize"]), ts_event=int(event_ms) * 1_000_000,
        ts_init=now,
    )


class SchwabDataClient(LiveMarketDataClient):
    def __init__(self, loop, client_id, msgbus, cache, clock, config, session):
        super().__init__(loop=loop, client_id=client_id, venue=VENUE, msgbus=msgbus, cache=cache,
                         clock=clock, instrument_provider=InstrumentProvider(), config=config)
        self._schwab = session
        self._symbols = tuple(dict.fromkeys(config.symbols))
        self._interval = config.poll_interval_secs
        self._subscribed = set()
        self._last = {}
        self._poll_task = None

    async def _connect(self):
        if not self._symbols or self._interval <= 0:
            raise ValueError("Configure Schwab symbols and a positive quote polling interval")
        self._schwab.acquire()
        try:
            snapshots = await self._schwab.quotes(self._symbols)
            for symbol in self._symbols:
                snapshot = snapshots[symbol]
                instrument = equity(symbol, snapshot, self._clock.timestamp_ns())
                if snapshot.get("realtime") is False:
                    self._log.warning(f"Schwab returned delayed quotes for {symbol}")
                self._instrument_provider.add(instrument)
                self._handle_data(instrument)
        except BaseException:
            await self._schwab.release()
            raise
        self._last.clear()
        self._poll_task = self._loop.create_task(self._poll())

    async def _disconnect(self):
        if self._poll_task is not None:
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None
            await self._schwab.release()

    async def _poll(self):
        while True:
            if self._subscribed:
                try:
                    ids = tuple(self._subscribed)
                    snapshots = await self._schwab.quotes([item.symbol.value for item in ids])
                    for item in ids:
                        snapshot = snapshots.get(item.symbol.value)
                        if snapshot is None or item not in self._subscribed:
                            continue
                        tick = quote_tick(self._instrument_provider.find(item), snapshot,
                                          self._clock.timestamp_ns())
                        if tick is None:
                            continue
                        key = (tick.ts_event, tick.bid_price, tick.ask_price, tick.bid_size, tick.ask_size)
                        previous = self._last.get(item)
                        if previous is None or (key != previous and key[0] >= previous[0]):
                            self._handle_data(tick)
                            self._last[item] = key
                except Exception as exc:
                    self._log.error(f"Schwab quote polling failed ({type(exc).__name__})")
            await asyncio.sleep(self._interval)

    async def _subscribe_quote_ticks(self, command):
        if not self._instrument_provider.find(command.instrument_id):
            raise ValueError(f"Unknown Schwab instrument {command.instrument_id}")
        self._subscribed.add(command.instrument_id)

    async def _unsubscribe_quote_ticks(self, command):
        self._subscribed.discard(command.instrument_id)
        self._last.pop(command.instrument_id, None)

    async def _request_instrument(self, request):
        instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            raise ValueError(f"Unknown Schwab instrument {request.instrument_id}")
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request):
        self._handle_instruments(VENUE, list(self._instrument_provider.get_all().values()),
                                 request.id, request.start, request.end, request.params)
