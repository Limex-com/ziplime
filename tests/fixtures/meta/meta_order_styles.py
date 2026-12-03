"""Submit conditional orders on the first bar so later NAVs can trigger them."""

from ziplime.finance.execution import LimitOrder, StopOrder


async def initialize(context):
    context.hold = await context.strategy("hold", config={"weight": 0.5})
    context.orders = {}


async def handle_data(context, data):
    if context.orders:
        return

    hold = context.hold
    low_buy_limit = LimitOrder(0.8)
    await context.rebalance({hold: 0.01}, style=low_buy_limit)
    context.orders = {
        "buy_limit": await context.order(hold, 1, style=low_buy_limit),
        "sell_limit": await context.order(hold, -1, style=LimitOrder(1.10)),
        "buy_stop": await context.order_percent(hold, 0.01, style=StopOrder(1.10)),
        "stop_limit": await context.order_value(hold, 10, limit_price=1.12, stop_price=1.10),
        "target": await context.order_target(hold, 1, style=low_buy_limit),
        "target_value": await context.order_target_value(hold, 10, style=low_buy_limit),
        "target_percent": await context.order_target_percent(hold, 0.01, style=low_buy_limit),
        "market": await context.order_value(hold, 10),
    }
