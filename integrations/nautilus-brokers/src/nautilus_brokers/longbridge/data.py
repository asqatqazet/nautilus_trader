"""Longbridge equity instruments and top-of-book quotes from the SDK depth cache."""

import asyncio
from contextlib import suppress

from longbridge import openapi as lb
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.identifiers import ClientId, InstrumentId, Symbol
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import Currency, Price, Quantity

from .auth import build_sdk_config
from .config import VENUE


async def open_quote_context(mode):
    return lb.AsyncQuoteContext.create(build_sdk_config(mode), loop_=asyncio.get_running_loop())


def make_equity(info, now):
    market = info.symbol.rsplit(".", 1)[-1]
    if market == "US" and info.board in (lb.SecurityBoard.USMain, lb.SecurityBoard.USPink):
        increment = "0.0001"
    elif market == "HK" and info.board == lb.SecurityBoard.HKEquity:
        increment = "0.001"
    else:
        raise ValueError(f"Unsupported equity board for {info.symbol}: {info.board}")
    price_increment = Price.from_str(increment)
    symbol = Symbol(info.symbol)
    return Equity(
        instrument_id=InstrumentId(symbol, VENUE), raw_symbol=symbol,
        currency=Currency.from_str(info.currency), lot_size=Quantity.from_int(info.lot_size),
        price_precision=price_increment.precision, price_increment=price_increment,
        ts_event=now, ts_init=now,
    )


def top_of_book(instrument, depth, now):
    # The SDK returns depth levels with an explicit one-based position. A missing
    # first level represents an empty side and must not be replaced by level two.
    bid = next((level for level in depth.bids if level.position == 1), None)
    ask = next((level for level in depth.asks if level.position == 1), None)
    if not bid or not ask or not bid.price or not ask.price:
        return None
    if bid.price <= 0 or ask.price < bid.price or min(bid.volume, ask.volume) <= 0:
        return None
    # Longbridge's depth messages have no exchange timestamp. Use receipt time.
    return QuoteTick(
        instrument_id=instrument.id, bid_price=instrument.make_price(bid.price),
        ask_price=instrument.make_price(ask.price), bid_size=Quantity.from_int(bid.volume),
        ask_size=Quantity.from_int(ask.volume), ts_event=now, ts_init=now,
    )


class LongbridgeDataClient(LiveMarketDataClient):
    def __init__(self, loop, client_id, msgbus, cache, clock, config):
        super().__init__(loop=loop, client_id=client_id, venue=VENUE, msgbus=msgbus, cache=cache,
                         clock=clock, instrument_provider=InstrumentProvider(), config=config)
        self._settings = config
        self._context = None
        self._symbols = set()
        self._queue = asyncio.Queue()
        self._queued = set()
        self._last = {}
        self._worker = None

    async def _connect(self):
        symbols = tuple(dict.fromkeys(self._settings.symbols))
        if not symbols or any(not s.endswith((".US", ".HK")) for s in symbols):
            raise ValueError("Configure Longbridge equity symbols, e.g. AAPL.US or 700.HK")
        context = await open_quote_context(self._settings.mode)
        instruments = {}
        for start in range(0, len(symbols), 500):
            for info in await context.static_info(list(symbols[start:start + 500])):
                instruments[info.symbol] = make_equity(info, self._clock.timestamp_ns())
        missing = set(symbols) - instruments.keys()
        if missing:
            raise ValueError(f"Longbridge did not return instruments {sorted(missing)}")
        for instrument in instruments.values():
            self._instrument_provider.add(instrument)
            self._handle_data(instrument)
        self._context = context
        # Native push callbacks can run on a Rust worker thread. All Nautilus
        # objects and asyncio book state stay on the node's event loop.
        queue = self._queue
        context.set_on_depth(lambda symbol, _: self._loop.call_soon_threadsafe(
            self._depth_changed, queue, symbol,
        ))
        self._worker = self._loop.create_task(self._refresh_books())

    def _depth_changed(self, queue, symbol):
        if queue is self._queue and symbol in self._symbols and symbol not in self._queued:
            self._queued.add(symbol)
            self._queue.put_nowait(symbol)

    def _publish(self, symbol, depth):
        if symbol not in self._symbols:
            return
        instrument = self._instrument_provider.find(InstrumentId(Symbol(symbol), VENUE))
        tick = top_of_book(instrument, depth, self._clock.timestamp_ns())
        if tick is None:
            self._last.pop(symbol, None)
            return
        signature = (tick.bid_price, tick.ask_price, tick.bid_size, tick.ask_size)
        if signature != self._last.get(symbol):
            self._handle_data(tick)
            self._last[symbol] = signature

    async def _refresh_books(self):
        while True:
            symbol = await self._queue.get()
            self._queued.discard(symbol)
            if symbol not in self._symbols:
                continue
            try:
                # Pushes contain only changed levels. The SDK merges them into
                # its local book, including updates that affect only one side.
                self._publish(symbol, await self._context.realtime_depth(symbol))
            except Exception as exc:
                self._log.error(f"Longbridge book refresh failed for {symbol}: {type(exc).__name__}")

    async def _subscribe_quote_ticks(self, command):
        if self._instrument_provider.find(command.instrument_id) is None:
            raise ValueError(f"Unknown Longbridge instrument {command.instrument_id}")
        symbol = command.instrument_id.symbol.value
        await self._context.subscribe([symbol], [lb.SubType.Depth])
        self._symbols.add(symbol)
        try:
            depth = await self._context.depth(symbol)
            if symbol not in self._last:
                self._publish(symbol, depth)
        except Exception as exc:
            self._log.warning(f"Waiting for first Longbridge depth push for {symbol}: {type(exc).__name__}")
        self._depth_changed(self._queue, symbol)

    async def _unsubscribe_quote_ticks(self, command):
        symbol = command.instrument_id.symbol.value
        await self._context.unsubscribe([symbol], [lb.SubType.Depth])
        self._symbols.discard(symbol)
        self._last.pop(symbol, None)

    async def _request_instrument(self, request):
        instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            raise ValueError(f"Unknown Longbridge instrument {request.instrument_id}")
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request):
        self._handle_instruments(VENUE, list(self._instrument_provider.get_all().values()),
                                 request.id, request.start, request.end, request.params)

    async def _disconnect(self):
        if self._context is None:
            return
        context, self._context = self._context, None
        context.set_on_depth(None)
        self._worker.cancel()
        with suppress(asyncio.CancelledError):
            await self._worker
        self._worker = None
        symbols = list(self._symbols)
        self._symbols.clear()
        self._last.clear()
        self._queued.clear()
        self._queue = asyncio.Queue()
        if symbols:
            try:
                await context.unsubscribe(symbols, [lb.SubType.Depth])
            except Exception as exc:
                self._log.warning(f"Closing Longbridge quote connection: {type(exc).__name__}")


class LongbridgeLiveDataClientFactory(LiveDataClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        return LongbridgeDataClient(loop, ClientId(name), msgbus, cache, clock, config)
