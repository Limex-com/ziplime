"""Buy two assets once, leaving enough cash to expose their fill costs in NAV."""
from ziplime.finance.execution import MarketOrder


async def initialize(context):
    context.jnj = await context.symbol("JNJ", mic="XNYS")
    context.ko = await context.symbol("KO", mic="XNYS")
    context.sent = False


async def handle_data(context, data):
    if not context.sent:
        context.sent = True
        await context.order(context.jnj, 200, style=MarketOrder())
        await context.order(context.ko, 300, style=MarketOrder())
