"""A parameter grid of strategies with access to rankings and performance."""

from collections.abc import Callable, Iterator, Sequence

import numpy as np
import pandas as pd

from ziplime.meta.strategy_handle import StrategyHandle


#: Metrics where smaller is better. Every other metric is ranked largest first.
_SMALLER_IS_BETTER = {"volatility"}


class StrategyCluster(Sequence):
    """Every combination of a parameter grid, each run as its own strategy, side by side.

    A sequence of :class:`StrategyHandle` -- index it, iterate it, ``len`` it -- with ranking
    on top. ``by`` is a :class:`Performance` metric name or a function of a handle.
    """

    def __init__(self, name: str, members: list[StrategyHandle], grid: dict) -> None:
        self.name = name
        self.grid = grid
        self._members = members

    def __getitem__(self, index):
        return self._members[index]

    def __len__(self) -> int:
        return len(self._members)

    def __iter__(self) -> Iterator[StrategyHandle]:
        return iter(self._members)

    def find(self, **params) -> StrategyHandle:
        """The member running exactly these values: ``cluster.find(bb_period=20, bb_std=2.0)``."""
        found = [member for member in self._members
                 if all(member.params.get(key) == value for key, value in params.items())]
        if len(found) != 1:
            raise KeyError(f"{len(found)} members of {self.name} have {params}.")
        return found[0]

    def ranked(self, by: str | Callable[[StrategyHandle], float] = "sharpe",
               window: int | None = None) -> list[StrategyHandle]:
        """Best first. Members whose metric is not known yet (``nan``) come last."""
        if callable(by):
            score, descending = by, True
        else:
            def score(member):
                performance = member.performance
                return (performance.last(window) if window else performance).metric(by)
            descending = by not in _SMALLER_IS_BETTER
        scored = [(score(member), position, member) for position, member in enumerate(self._members)]
        known = [item for item in scored if np.isfinite(item[0])]
        unknown = [item for item in scored if not np.isfinite(item[0])]
        known.sort(key=lambda item: (-item[0] if descending else item[0], item[1]))
        return [member for _, _, member in known + unknown]

    def best(self, by: str | Callable[[StrategyHandle], float] = "sharpe",
             window: int | None = None) -> StrategyHandle:
        return self.ranked(by, window)[0]

    def top(self, n: int, by: str | Callable[[StrategyHandle], float] = "sharpe",
            window: int | None = None) -> list[StrategyHandle]:
        return self.ranked(by, window)[:n]

    def to_frame(self, window: int | None = None) -> pd.DataFrame:
        """One row per member: its parameters, then every performance metric."""
        rows = []
        for member in self._members:
            performance = member.performance.last(window) if window else member.performance
            rows.append({"label": member.label, **member.params, **performance.as_dict(),
                         "nav": member.nav, "units": member.units})
        return pd.DataFrame(rows).set_index("label")

    def __repr__(self) -> str:
        return f"<StrategyCluster {self.name}: {len(self)} combinations of {list(self.grid)}>"
