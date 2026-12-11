"""Observe the child's value on every bar and buy units on the first eligible bar."""
from ziplime.finance.execution import MarketOrder


async def initialize(context):
    context.child = await context.strategy("hold_two_assets")
    context.observed = []


async def handle_data(context, data):
    child = context.child
    context.observed.append((child.nav, child.portfolio.portfolio_value,
                             len(child.positions)))
    if len(context.observed) == 1:
        await context.order(child, 10_000, style=MarketOrder())
