"""Repeat, replace, and withdraw pending strategy rebalances."""

from ziplime.finance.execution import LimitOrder


async def initialize(context):
    context.hold = await context.strategy("hold", config={"weight": 0.0})
    context.bar = 0
    context.open_by_call = {}


async def handle_data(context, data):
    context.bar += 1
    hold = context.hold
    if context.bar == 1:
        await context.rebalance({hold: 0.10}, style=LimitOrder(0.80))
        context.open_by_call["first"] = context.get_open_orders(hold)
        await context.rebalance({hold: 0.10}, style=LimitOrder(0.80))
        context.open_by_call["repeated"] = context.get_open_orders(hold)
        await context.rebalance({hold: 0.20}, style=LimitOrder(0.80))
        context.open_by_call["new_weight"] = context.get_open_orders(hold)
        await context.rebalance({hold: 0.20}, style=LimitOrder(0.85))
        context.open_by_call["new_limit"] = context.get_open_orders(hold)

        context.direct_order = await context.order(hold, 1, style=LimitOrder(0.70))
        await context.rebalance({})
        context.open_by_call["withdrawn"] = context.get_open_orders(hold)

        await context.rebalance({hold: 0.10})
        await context.rebalance({hold: 0.10})
        context.open_by_call["market"] = context.get_open_orders(hold)
    elif context.bar == 2:
        context.units_after_buy = hold.units
        await context.rebalance({hold: 0.10})
        context.open_by_call["after_fill"] = context.get_open_orders(hold)
        await context.rebalance({})
    else:
        await context.rebalance({})
