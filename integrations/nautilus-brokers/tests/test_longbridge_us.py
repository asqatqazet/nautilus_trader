import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace as Row
from unittest.mock import AsyncMock, Mock

import pytest
from longbridge import openapi as lb
from nautilus_trader.model.identifiers import AccountId

from nautilus_brokers.longbridge.orders import cash_balances, order_report, supported_order
from nautilus_brokers.longbridge.us import LongbridgeUSTradeContext


CHANNEL = 'us_lb_apex'


def test_us_region_supports_generic_channel_and_rejects_paper(tmp_path):
    kwargs = dict(account_key='account', symbols=['AAPL.US'], journal_path=tmp_path / 'j.db')
    LongbridgeUSTradeContext(Mock(), 'us', **kwargs).close()
    with pytest.raises(ValueError):
        LongbridgeUSTradeContext(Mock(), 'lb_papertrading', **kwargs)


def context(native, path):
    return LongbridgeUSTradeContext(native, CHANNEL, account_key='account', symbols=['AAPL.US'], journal_path=path)


def payload():
    return dict(symbol='AAPL.US', side=lb.OrderSide.Buy, order_type=lb.OrderType.LO,
                time_in_force=lb.TimeInForceType.GoodTilCanceled, submitted_price=Decimal('22.35'),
                submitted_quantity=Decimal('2'), remark='NT:test', client_request_id='test')


def order(order_id='123', **values):
    raw = dict(id=order_id, account_channel=CHANNEL, symbol='AAPL.US', action=1,
               status='PartialFilledStatus', order_type='LO', price='22.35', quantity='2',
               executed_qty='1', executed_price='22.12', remark='NT:test', msg='',
               submitted_at='1790000000', done_at='0', time_in_force=99)
    return Row(**(raw | values))


def test_own_order_recovers_original_tif_across_restart_and_fills_from_both_apis(tmp_path):
    async def scenario():
        native = Mock()
        native.submit_order = AsyncMock(return_value=Row(order_id='123'))
        raw = order()
        native.us_order_detail = AsyncMock(return_value=Row(order=raw))
        path = tmp_path / 'journal.db'
        ctx = context(native, path)
        await ctx.submit_order(**payload())
        ctx.close()
        ctx = context(native, path)
        try:
            assert (await ctx.submit_order(**payload())).order_id == '123'
            assert native.submit_order.await_count == 1
            row = await ctx.order_detail('123')
            assert supported_order(row) and row.time_in_force == 'GoodTilCanceled'
            status = order_report(row, AccountId('LONGBRIDGE-test'), None, 1)
            assert status.avg_px == Decimal('22.12') and status.filled_qty == 1
            stamp = datetime.now(timezone.utc) - timedelta(minutes=5)
            fields = dict(symbol='AAPL.US', trade_done_at=stamp, price=Decimal('22.12'),
                          quantity=Decimal('1'), side=lb.OrderSide.Unknown)
            fill = Row(order_id='123', trade_id='A', **fields)
            prior = Row(order_id='123', trade_id='OUTSIDE', **(fields | dict(trade_done_at=stamp-timedelta(days=1))))
            external = Row(order_id='456', trade_id='EXTERNAL', **fields)
            native.history_executions = AsyncMock(return_value=[prior, fill, external])
            native.today_executions = AsyncMock(return_value=[fill])
            fills = await ctx.all_executions(start_at=stamp, end_at=stamp + timedelta(seconds=1))
            assert not fills.has_more and [(f.trade_id, f.side) for f in fills.trades] == [('A', 'Buy')]
            native.cancel_order = AsyncMock()
            native.replace_order = AsyncMock()
            await ctx.cancel_order('123')
            await ctx.replace_order('123', Decimal(2), price=Decimal(23))
            native.cancel_order.assert_awaited_once_with('123')
            native.replace_order.assert_awaited_once_with('123', Decimal(2), price=Decimal(23))
        finally:
            ctx.close()
    asyncio.run(scenario())


def test_lost_acks_recovered_by_remark_checked_against_order(tmp_path):
    async def scenario():
        native = Mock()
        native.submit_order = AsyncMock(side_effect=TimeoutError())
        native.us_order_detail = AsyncMock(return_value=Row(order=order()))
        raw = vars(order()).copy()
        del raw['remark']
        native.us_query_orders = AsyncMock(return_value=json.dumps({'orders': [raw], 'total_count': 1}))
        ctx = context(native, tmp_path / 'journal.db')
        try:
            with pytest.raises(TimeoutError):
                await ctx.submit_order(**payload())
            with pytest.raises(RuntimeError, match='unresolved'):
                await ctx.submit_order(**payload())
            orders = await ctx.history_orders()
            assert len(orders) == 1 and orders[0].remark == 'NT:test'
            assert (await ctx.submit_order(**payload())).order_id == '123'
            assert native.submit_order.await_count == 1
        finally:
            ctx.close()
    asyncio.run(scenario())


def test_capped_pages_missing_summary_fields_and_external_tif(tmp_path):
    async def scenario():
        native = Mock()
        native.submit_order = AsyncMock(return_value=Row(order_id='123'))
        native.us_order_detail = AsyncMock(return_value=Row(order=order()))
        short = vars(order()).copy()
        del short['executed_price']
        external = vars(order('777', remark='', time_in_force=0))
        pages = [dict(orders=[short, external], total_count=0),
                 dict(orders=[dict(external, id='778')], total_count=0)]
        native.us_query_orders = AsyncMock(side_effect=map(json.dumps, pages))
        ctx = context(native, tmp_path / 'journal.db')
        try:
            await ctx.submit_order(**payload())
            recent = await ctx.history_orders()
            assert len(recent) == 1 and recent[0].executed_price == Decimal('22.12')
            assert [a.kwargs['page'] for a in native.us_query_orders.await_args_list] == [1, 2]
            native.us_order_detail.return_value = Row(order=Row(**external))
            unknown = await ctx.order_detail('777')
            assert not supported_order(unknown) and unknown.time_in_force == 'Unknown'
            native.us_query_orders.side_effect = None
            native.us_query_orders.return_value = json.dumps({'orders': [], 'total_count': 0})
            native.us_order_detail.return_value = Row(order=order(status='CanceledStatus'))
            assert [r.order_id for r in await ctx.today_orders()] == ['123']
            # Terminal broker status was saved; older canceled orders are not replayed forever.
            assert await ctx.today_orders() == []
        finally:
            ctx.close()
    asyncio.run(scenario())


def test_us_stock_and_cash_fields(tmp_path):
    native = Mock()
    native.us_asset_overview = AsyncMock(return_value=Row(stock_list=[Row(full_symbol='AAPL.US',
        position_side='SHORT', quantity='2', average_cost='20.1')]))
    native.us_cash_and_buy_power = AsyncMock(return_value=Row(buy_limit_info=Row(currency='USD'),
        margin_status=Row(currency='USD', nlv='150', mmr='10'), cash_list=[Row(currency='USD',
        available_cash='100', frozen_cash='10', total_amount='113')]))
    ctx = context(native, tmp_path / 'journal.db')
    try:
        channels = asyncio.run(ctx.stock_positions()).channels
        assert channels[0].account_channel == CHANNEL and channels[0].positions[0].quantity == -2
        accounts = asyncio.run(ctx.account_balance())
        assert accounts[0].total_cash == '113' and cash_balances(accounts)[0].free.as_decimal() == 100
    finally:
        ctx.close()
