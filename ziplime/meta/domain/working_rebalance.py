"""``context.strategy``: an algorithm that runs other algorithms and trades them as assets.

The strategies a metastrategy runs are ordinary algorithm files -- the ones ``run_simulation``
runs -- each with its own book (cash, positions, ledger, metrics) on the same clock and the same
market data. On every clock event each of them is stepped first and the metastrategy second, so its
``handle_data`` reads their state as of this bar, never a bar ahead.

The metastrategy trades units priced at each strategy's NAV on
:mod:`ziplime.exchanges.strategy_exchange`. Each strategy trades its own capital independently,
and the metastrategy's exposure is ``units x NAV``. This lets it allocate across strategies,
switch them on and off, or pick them by performance.
"""

from dataclasses import dataclass

@dataclass(frozen=True)
class WorkingRebalance:
    order_id: str
    weight: float
    limit: float | None
    stop: float | None