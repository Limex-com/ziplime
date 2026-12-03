"""An invalid metastrategy declaration that tries to run another metastrategy."""


async def initialize(context):
    await context.strategy("meta_lockstep")
