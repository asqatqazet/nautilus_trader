import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from longbridge import openapi as lb
from nautilus_brokers.longbridge.data import LongbridgeDataClient, make_equity, top_of_book


def security(symbol='700.HK', board=lb.SecurityBoard.HKEquity):
    return SimpleNamespace(symbol=symbol, board=board, currency='HKD', lot_size=100)


def level(position, price, volume):
    return SimpleNamespace(position=position, price=Decimal(price), volume=volume)


def test_hk_equity_and_best_quote():
    equity = make_equity(security(), 1)
    assert equity.id.value == '700.HK.LONGBRIDGE'
    assert equity.quote_currency.code == 'HKD'
    assert equity.lot_size == 100
    depth = SimpleNamespace(asks=[level(2, '312', 100), level(1, '311', 900)],
                            bids=[level(1, '310', 200)])
    tick = top_of_book(equity, depth, 123)
    assert tick.ts_init == tick.ts_event == 123
    assert tick.bid_price == 310 and tick.ask_price == 311
    assert tick.bid_size == 200 and tick.ask_size == 900
    depth.asks.pop()
    assert top_of_book(equity, depth, 456) is None


def test_options_are_not_registered_as_equities():
    with pytest.raises(ValueError, match='board'):
        make_equity(security('SPY.US', lb.SecurityBoard.USOption), 1)


def test_depth_updates_use_merged_sdk_book_and_bound_pending_work():
    async def verify():
        client = Mock()
        client._symbols = {'700.HK'}
        client._queue = asyncio.Queue()
        client._queued = set()
        book = SimpleNamespace(asks=[level(1, '311', 900)], bids=[level(1, '310', 200)])
        updated = asyncio.Event()
        client._context.realtime_depth = AsyncMock(return_value=book)
        client._publish.side_effect = lambda symbol, result: updated.set()
        for _ in range(10):
            LongbridgeDataClient._depth_changed(client, client._queue, '700.HK')
        assert client._queue.qsize() == 1
        worker = asyncio.create_task(LongbridgeDataClient._refresh_books(client))
        try:
            await asyncio.wait_for(updated.wait(), 1)
            client._context.realtime_depth.assert_awaited_once_with('700.HK')
            client._publish.assert_called_once_with('700.HK', book)
        finally:
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker

    asyncio.run(verify())
