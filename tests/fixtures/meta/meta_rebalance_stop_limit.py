"""Repeat a stop-limit rebalance across bars until it fills."""

from ziplime.finance.execution import StopLimitOrder


async def initialize(context):
    context.hold = await context.strategy("hold", config={"weight": 0.5})
    context.open_by_call = []


async def handle_data(context, data):
    hold = context.hold
    if context.open_by_call and not context.get_open_orders(hold):
        return
    await context.rebalance({hold: 0.10}, style=StopLimitOrder(limit_price=1.12, stop_price=1.10))
    context.open_by_call.append(context.get_open_orders(hold))
