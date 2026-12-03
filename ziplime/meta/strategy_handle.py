"""The state and tradable listing of a strategy running in a metastrategy."""

from typing import Any

from ziplime.assets.entities.exchange_asset import ExchangeAsset
from ziplime.meta.performance import Performance


class StrategyHandle:
    """A strategy run by a metastrategy: its state as of this bar, and the listing it trades as.

    Pass it wherever an order method takes an asset -- ``order``, ``order_value``,
    ``order_target_percent``, ``rebalance`` -- and the metastrategy buys or sells units of it at
    its NAV.
    """

    def __init__(self, *, name: str, label: str, algorithm, listing: ExchangeAsset, owner,
                 params: dict[str, Any], capital: float, commission=None) -> None:
        self.name = name
        #: Charged when the metastrategy trades units of this strategy; None -- free.
        self.commission = commission
        #: Unique within the metastrategy: ``name``, or ``name[bb_period=20, bb_std=2.0]``.
        self.label = label
        #: The combination of grid values this strategy runs with; empty outside a cluster.
        self.params = dict(params)
        self.capital = capital
        #: The strategy's own ``context``: whatever its ``initialize`` and ``handle_data`` set.
        self.context = algorithm
        self.asset = listing
        self._owner = owner
        self.packets: list = []
        self.errors: list = []
        #: The strategy's TradingAlgorithmExecutionResult, once the run has finished.
        self.result = None

    # -- the strategy's own book -----------------------------------------------------------------

    @property
    def config(self):
        return self.context.config

    @property
    def portfolio(self):
        return self.context.portfolio

    @property
    def account(self):
        return self.context.account

    @property
    def positions(self):
        return self.context.portfolio.positions

    @property
    def recorded_vars(self) -> dict:
        return self.context.recorded_vars

    @property
    def performance(self) -> Performance:
        return Performance(self.context)

    @property
    def nav(self) -> float:
        """The price of one unit: 1.0 at the start, ``1 + returns`` since."""
        return 1.0 + float(self.context.portfolio.returns)

    # -- what the metastrategy holds of it -------------------------------------------------------

    @property
    def units(self) -> int:
        position = self._owner.portfolio.positions.get(self.asset)
        return int(position.amount) if position is not None else 0

    @property
    def value(self) -> float:
        return self.units * self.nav

    @property
    def weight(self) -> float:
        """Share of the metastrategy's portfolio value held in this strategy."""
        total = self._owner.portfolio.portfolio_value
        return self.value / total if total else 0.0

    def __hash__(self) -> int:
        return hash(("strategy", self.label))

    def __eq__(self, other) -> bool:
        return other is self

    def __repr__(self) -> str:
        return f"<Strategy {self.label} nav={self.nav:.4f}>"
