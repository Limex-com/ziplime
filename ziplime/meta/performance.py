"""Performance metrics for a strategy running in a metastrategy."""

import empyrical
import numpy as np


def _finite(value) -> float:
    value = float(value)
    return value if np.isfinite(value) else float("nan")


class Performance:
    """A strategy's performance as of the current bar, from its own ledger.

    Computed the way the run's report computes it (``empyrical`` over daily returns, today's
    partial return included), so ``performance.sharpe`` on the last bar is the ``sharpe`` the
    strategy's result reports. Every statistic is ``nan`` until there are returns enough to have
    one -- and ``nan > x`` is False, so a comparison simply does not fire yet.
    """

    def __init__(self, algorithm, window: int | None = None) -> None:
        self._algorithm = algorithm
        self._window = window

    def last(self, sessions: int) -> "Performance":
        """The same statistics over the last ``sessions`` sessions only."""
        if sessions < 1:
            raise ValueError("last() needs at least one session.")
        return Performance(self._algorithm, window=sessions)

    @property
    def daily_returns(self) -> np.ndarray:
        algorithm = self._algorithm
        ledger = algorithm._ledger
        done = np.asarray(ledger.daily_returns_series.values[:algorithm._session_count], dtype=float)
        if algorithm._in_session:
            done = np.append(done, ledger.todays_returns)
        return done[-self._window:] if self._window else done

    @property
    def days(self) -> int:
        return len(self.daily_returns)

    @property
    def returns(self) -> float:
        """Total return: since the start, or compounded over the window."""
        if self._window is None:
            return float(self._algorithm.portfolio.returns)
        return _finite(np.prod(1.0 + self.daily_returns) - 1.0) if self.days else 0.0

    @property
    def sharpe(self) -> float:
        return _finite(empyrical.sharpe_ratio(self.daily_returns))

    @property
    def sortino(self) -> float:
        return _finite(empyrical.sortino_ratio(self.daily_returns))

    @property
    def volatility(self) -> float:
        return _finite(empyrical.annual_volatility(self.daily_returns))

    @property
    def max_drawdown(self) -> float:
        """Negative, as in the run's report: -0.12 is a 12% drawdown."""
        returns = self.daily_returns
        return _finite(empyrical.max_drawdown(returns)) if len(returns) else 0.0

    @property
    def annual_return(self) -> float:
        return _finite(empyrical.annual_return(self.daily_returns))

    @property
    def calmar(self) -> float:
        return _finite(empyrical.calmar_ratio(self.daily_returns))

    @property
    def pnl(self) -> float:
        return float(self._algorithm.portfolio.pnl)

    @property
    def portfolio_value(self) -> float:
        return float(self._algorithm.portfolio.portfolio_value)

    def metric(self, name: str) -> float:
        if name.startswith("_") or not isinstance(getattr(type(self), name, None), property):
            raise ValueError(f"Unknown performance metric {name!r}. Known: {', '.join(METRICS)}.")
        return getattr(self, name)

    def as_dict(self) -> dict[str, float]:
        return {name: self.metric(name) for name in METRICS}

    def __repr__(self) -> str:
        window = f", last {self._window}" if self._window else ""
        return (f"Performance(days={self.days}{window}, returns={self.returns:.4f}, "
                f"sharpe={self.sharpe:.3f}, max_drawdown={self.max_drawdown:.4f})")


METRICS = ("returns", "sharpe", "sortino", "volatility", "max_drawdown", "annual_return", "calmar",
           "days")
