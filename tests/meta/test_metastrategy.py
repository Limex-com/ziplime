"""Metastrategies: algorithms that run other algorithms (``context.strategy``) and trade their units.

Two names on synthetic bars: JNJ drifts up, KO drifts down, both with noise so that a Sharpe ratio
exists. What is pinned here:

* a strategy run by a metastrategy has exactly the record it has when run alone;
* on every bar, the metastrategy sees its strategies as of that bar -- not one behind, not ahead;
* the metastrategy's book is units x NAV, and its returns follow the strategy it holds;
* the syntax from the design (``context.order(context.strategy1.portfolio, ...)``) works;
* a parameter grid becomes a cluster of strategies that can be ranked and rotated between;
* a grid key the strategy's config does not have is refused rather than silently ignored;
* conditional orders wait until the NAV meets their price conditions;
* only the top-level algorithm can declare strategies.
"""
import datetime
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from textwrap import dedent

import numpy as np

from ziplime.assets.domain.asset_type import AssetType
from ziplime.assets.entities.asset_symbol import AssetSymbol
from ziplime.core.ingest_data import get_asset_service
from ziplime.core.run_simulation import run_simulation
from ziplime.data.services.currency_conversion_service import CurrencyConversionService
from ziplime.exchanges.strategy_exchange import STRATEGY_VENUE
from ziplime.finance.commission.no_commission import NoCommission
from ziplime.finance.domain.order_status import OrderStatus
from ziplime.utils.calendar_utils import get_calendar

from tests.core.test_delisting import CALENDAR, END, PROJECT_ROOT, START, make_bundle
from tests.finance.currency_fixtures import conversion

FIXTURES = PROJECT_ROOT / "tests" / "fixtures" / "meta"


def walk(asset, closes, start: float, drift: float, seed: int) -> list[dict]:
    rng = np.random.default_rng(seed)
    prices = start * np.cumprod(1.0 + drift + rng.normal(0.0, 0.01, len(closes)))
    return [{"date": close, "sid": asset.sid, "symbol": asset.symbol, "mic": asset.mic,
             "open": p, "high": p, "low": p, "close": p, "price": p, "volume": 1_000_000_000.0}
            for close, p in zip(closes, prices)]


class MetastrategyTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="ziplime-meta-")
        self.temp = Path(self._temp.name)
        db_path = self.temp / "assets.sqlite"
        shutil.copy2(PROJECT_ROOT / "data" / "assets.sqlite", db_path)
        self.asset_service = get_asset_service(db_path=str(db_path))
        jnj, ko = [await self.asset_service.get_exchange_asset_by_symbol(
            symbol=AssetSymbol(symbol=symbol, mic="XNYS"), asset_type=AssetType.EQUITY)
            for symbol in ("JNJ", "KO")]
        self.calendar = get_calendar(CALENDAR)
        self.start = datetime.datetime.combine(START, datetime.time.min, tzinfo=self.calendar.tz)
        self.end = datetime.datetime.combine(END, datetime.time.max, tzinfo=self.calendar.tz)
        sessions = self.calendar.sessions_in_range(START, END)
        self.sessions = len(sessions)
        closes = list(self.calendar.schedule.loc[sessions, "close"].dt.tz_convert(self.calendar.tz))
        self.rows = walk(jnj, closes, 100.0, 0.002, seed=1) + walk(ko, closes, 50.0, -0.002, seed=2)

    async def asyncTearDown(self):
        await self.asset_service._asset_repository.engine.dispose()
        self._temp.cleanup()

    async def simulate(self, algorithm_file: Path, same_bar_execution: bool = False,
                       stop_on_error: bool = True,
                       currency_conversion: CurrencyConversionService | None = None):
        return await run_simulation(
            start_date=self.start, end_date=self.end, trading_calendar=CALENDAR,
            emission_rate=datetime.timedelta(days=1), total_cash=100_000.0,
            market_data_source=make_bundle(self.rows, self.calendar), custom_data_sources=[],
            algorithm_file=str(algorithm_file),
            stop_on_error=stop_on_error, asset_service=self.asset_service,
            equity_commission=NoCommission(), max_leverage=1.0,
            same_bar_execution=same_bar_execution, price_used_in_order_execution="close",
            currency_conversion=currency_conversion,
            print_algo=False)

    async def test_a_strategy_runs_exactly_as_it_would_alone(self):
        alone = await self.simulate(FIXTURES / "hold.py")
        meta = await self.simulate(FIXTURES / "meta_lockstep.py")

        inside = meta.strategies["hold"]
        self.assertEqual(inside.errors, [])
        np.testing.assert_allclose(inside.perf["portfolio_value"].to_numpy(),
                                   alone.perf["portfolio_value"].to_numpy(), rtol=1e-12)
        self.assertAlmostEqual(inside.perf["sharpe"].iloc[-1], alone.perf["sharpe"].iloc[-1],
                               places=10)
        # And what the metastrategy read on the last bar is what the report says.
        self.assertAlmostEqual(meta.trading_algorithm.held.performance.sharpe,
                               alone.perf["sharpe"].iloc[-1], places=10)

    async def test_the_metastrategy_sees_its_strategies_as_of_the_same_bar(self):
        for same_bar in (False, True):
            with self.subTest(same_bar_execution=same_bar):
                result = await self.simulate(FIXTURES / "meta_lockstep.py", same_bar_execution=same_bar)
                context = result.trading_algorithm
                self.assertEqual(len(context.lag), self.sessions)
                self.assertEqual(set(context.lag), {0})

    async def test_children_inherit_currency_conversion_for_order_valuations(self):
        self.rows = [{**row, **dict.fromkeys(("open", "high", "low", "close", "price"), 100.0)}
                     for row in self.rows[:3]]
        self.end = self.rows[-1]["date"]
        converter = conversion(stamps=[row["date"] for row in self.rows], rates=[2.0, 4.0, 5.0])
        child = self.temp / "currency_child.py"
        child.write_text(dedent("""\
            from ziplime.finance.execution import MarketOrder

            async def initialize(context):
                context.asset = await context.symbol("JNJ", mic="XNYS")
                context.order_to_value = None
                context.valuations = []

            async def handle_data(context, data):
                if context.order_to_value is None:
                    context.order_to_value = await context.order(context.asset, 10, style=MarketOrder())
                valued = await context.value_orders([context.order_to_value], currency="EUR")
                monetary = valued.orders[0].monetary
                context.valuations.append((monetary.native_value, monetary.value))
            """))
        meta = self.temp / "currency_meta.py"
        meta.write_text(dedent("""\
            async def initialize(context):
                context.child = await context.strategy("currency_child")
            """))

        alone = await self.simulate(child, currency_conversion=converter)
        embedded = await self.simulate(meta, currency_conversion=converter)
        inside = embedded.trading_algorithm.child.context
        self.assertEqual(alone.errors, [])
        self.assertEqual(embedded.errors, [])
        self.assertEqual(embedded.strategies["currency_child"].errors, [])
        self.assertIs(inside.currency_conversion, converter)
        self.assertIsNone(inside.currency_reporting)
        # Ten $100 shares, converted using each bar's USD-to-EUR rate.
        np.testing.assert_allclose(inside.valuations, [(1000.0, 500.0), (1000.0, 250.0), (1000.0, 200.0)])
        np.testing.assert_allclose(inside.valuations, alone.trading_algorithm.valuations)

    async def test_the_book_is_units_times_nav_and_follows_the_strategy(self):
        result = await self.simulate(FIXTURES / "meta_lockstep.py")
        context = result.trading_algorithm
        held = context.held

        self.assertGreater(held.units, 0)
        position = context.portfolio.positions[held.asset]
        self.assertEqual(position.amount, held.units)
        self.assertEqual(position.asset.mic, STRATEGY_VENUE)
        self.assertAlmostEqual(context.portfolio.portfolio_value,
                               context.portfolio.cash + held.units * held.nav, places=6)
        # Fully invested from the second session on: the metastrategy earns what the strategy earns.
        meta_returns = result.perf["returns"].to_numpy()[3:]
        strategy_returns = result.strategies["hold"].perf["returns"].to_numpy()[3:]
        np.testing.assert_allclose(meta_returns, strategy_returns, atol=2e-4)
        self.assertGreater(held.weight, 0.98)

    async def test_post_fill_nav_marks_all_assets_before_the_parent_trades(self):
        self.end = self.rows[2]["date"]
        prices = {"JNJ": 100.0, "KO": 50.0}
        self.rows = [{**row, **dict.fromkeys(("open", "high", "low", "close", "price"),
                                           prices[row["symbol"]])}
                     for row in self.rows if row["date"] <= self.end]
        # Default slippage is 0.05%: the two buys lose $10 and $7.50 at market marks.
        expected_value = 100_000.0 - 17.50
        expected_nav = expected_value / 100_000.0
        for same_bar in (False, True):
            with self.subTest(same_bar_execution=same_bar):
                result = await self.simulate(FIXTURES / "meta_fill_nav.py",
                                             same_bar_execution=same_bar)
                self.assertEqual(result.errors, [])
                self.assertEqual(result.strategies["hold_two_assets"].errors, [])
                context = result.trading_algorithm
                first_fill_bar = 0 if same_bar else 1
                self.assertEqual(len(context.observed), 3)
                if not same_bar:
                    self.assertEqual(context.observed[0], (1.0, 100_000.0, 0))
                for nav, value, position_count in context.observed[first_fill_bar:]:
                    self.assertEqual(position_count, 2)
                    self.assertAlmostEqual(value, expected_value)
                    self.assertAlmostEqual(nav, expected_nav)

                child = context.child.context
                fills = {fill.asset.symbol: fill for fill in child._ledger.transaction_history}
                self.assertEqual(set(fills), {"JNJ", "KO"})
                for symbol, amount in (("JNJ", 200), ("KO", 300)):
                    self.assertEqual(fills[symbol].amount, amount)
                    self.assertAlmostEqual(fills[symbol].price, prices[symbol] * 1.0005)
                self.assertAlmostEqual(child.portfolio.cash, 64_982.50)

                parent_fill, = context._ledger.transaction_history
                self.assertEqual(parent_fill.amount, 10_000)
                self.assertEqual(parent_fill.dt, self.rows[first_fill_bar]["date"])
                self.assertAlmostEqual(parent_fill.price, expected_nav)
                self.assertAlmostEqual(context.portfolio.cash, 90_001.75)
                self.assertAlmostEqual(context.portfolio.portfolio_value, 100_000.0)

    async def test_the_syntax_of_the_design_runs(self):
        result = await self.simulate(FIXTURES / "meta_sharpe_switch.py")
        context = result.trading_algorithm
        self.assertEqual(len(context.seen), self.sessions)
        cash1, sharpe1, sharpe2 = context.seen[0]
        self.assertTrue(np.isnan(sharpe1) and np.isnan(sharpe2),
                        "one session of returns has no Sharpe ratio yet")
        self.assertEqual(context.strategy1.units, 50_000)
        self.assertEqual(context.strategy2.units, 0)
        self.assertGreater(context.strategy1.performance.sharpe, context.strategy2.performance.sharpe)
        self.assertEqual(set(result.strategies), {"s1", "s2"})

    async def test_a_grid_is_a_cluster_that_can_be_ranked_and_rotated(self):
        result = await self.simulate(FIXTURES / "meta_cluster.py")
        context = result.trading_algorithm
        cluster = context.cluster

        self.assertEqual(len(cluster), 4)
        self.assertEqual(set(result.strategies), {
            "hold[symbol=JNJ, weight=0.5]", "hold[symbol=JNJ, weight=1.0]",
            "hold[symbol=KO, weight=0.5]", "hold[symbol=KO, weight=1.0]"})
        leader = cluster.find(symbol="JNJ", weight=1.0)
        self.assertIs(cluster.best("returns"), leader)
        self.assertIs(cluster.ranked("returns")[-1], cluster.find(symbol="KO", weight=1.0))
        self.assertEqual(context.picks[-1], leader.label)
        # Rotated into the leader and out of everything else.
        held = [member.label for member in cluster if member.units]
        self.assertEqual(held, [leader.label])
        frame = cluster.to_frame()
        self.assertEqual(list(frame.index), [member.label for member in cluster])
        self.assertIn("sharpe", frame.columns)
        self.assertEqual(result.errors, [])

    async def test_strategies_and_listings_rebalance_together(self):
        result = await self.simulate(FIXTURES / "meta_mixed.py", stop_on_error=False)
        context = result.trading_algorithm
        self.assertEqual(result.errors, [], "a broken strategy does not break the metastrategy")
        broken = result.strategies["broken"]
        self.assertEqual(len(broken.errors), self.sessions - 2)
        self.assertIn("broken strategy", broken.errors[0].message)

        self.assertAlmostEqual(context.s1.weight, 0.5, delta=0.02)
        ko = context.portfolio.positions[context.ko]
        self.assertAlmostEqual(ko.amount * ko.last_sale_price / context.portfolio.portfolio_value,
                               0.4, delta=0.02)
        # 1% of every unit bought is charged: the first fill's cost basis is its NAV plus 1%.
        fills = [t for t in context._ledger.transaction_history if t.asset == context.s1.asset]
        first = fills[0]
        commissions = sum(o.commission for o in context.blotter.orders[STRATEGY_VENUE].values())
        self.assertGreater(commissions, 0.01 * first.amount * first.price * 0.99)

    async def test_conditional_strategy_orders_use_nav_on_eligible_bars(self):
        prices = (100.0, 100.0, 130.0, 120.0)
        self.rows = [{**row, **dict.fromkeys(("open", "high", "low", "close", "price"), price)}
                     for row, price in zip(self.rows[:len(prices)], prices)]
        self.end = self.rows[-1]["date"]
        for same_bar in (False, True):
            with self.subTest(same_bar_execution=same_bar):
                result = await self.simulate(FIXTURES / "meta_order_styles.py", same_bar_execution=same_bar)
                self.assertEqual(result.errors, [])
                context = result.trading_algorithm
                orders = context.orders
                fills = {fill.order_id: fill for fill in context._ledger.transaction_history}
                expected_bar = {"market": 0 if same_bar else 1, "sell_limit": 2,
                                "buy_stop": 2, "stop_limit": 3}
                self.assertEqual(set(fills), {orders[name].id for name in expected_bar})
                for name, bar in expected_bar.items():
                    fill = fills[orders[name].id]
                    self.assertEqual(fill.dt, self.rows[bar]["date"])
                    self.assertEqual(fill.amount, orders[name].amount)
                self.assertGreaterEqual(fills[orders["sell_limit"].id].price, 1.10)
                self.assertGreaterEqual(fills[orders["buy_stop"].id].price, 1.10)
                self.assertLessEqual(fills[orders["stop_limit"].id].price, 1.12)
                open_orders = context.get_open_orders(context.hold.asset)
                self.assertEqual(len(open_orders), 5)
                self.assertTrue(all(order.limit == 0.8 for order in open_orders))

    async def test_repeated_rebalances_manage_one_working_order_per_strategy(self):
        self.end = self.rows[3]["date"]
        for same_bar in (False, True):
            with self.subTest(same_bar_execution=same_bar):
                result = await self.simulate(FIXTURES / "meta_rebalance_pending.py",
                                             same_bar_execution=same_bar)
                self.assertEqual(result.errors, [])
                context = result.trading_algorithm
                orders = context.open_by_call
                first, = orders["first"]
                self.assertEqual(orders["repeated"], [first])

                new_weight, = orders["new_weight"]
                new_limit, = orders["new_limit"]
                self.assertEqual(first.amount, 10_000)
                self.assertEqual(new_weight.amount, 20_000)
                self.assertEqual(new_weight.limit, 0.80)
                self.assertEqual(new_limit.amount, 20_000)
                self.assertEqual(new_limit.limit, 0.85)
                for order in (first, new_weight, new_limit):
                    self.assertEqual(order.status, OrderStatus.CANCELLED)

                direct = context.direct_order
                self.assertEqual(orders["withdrawn"], [direct])
                self.assertEqual(len(orders["market"]), 2)
                self.assertEqual(context.units_after_buy, 10_000)
                self.assertEqual(orders["after_fill"], [direct])
                self.assertEqual(context.hold.units, 0)
                self.assertEqual(context.get_open_orders(context.hold), [direct])
                self.assertEqual(context._strategy_rebalances, {})
                self.assertEqual([fill.amount for fill in context._ledger.transaction_history],
                                 [10_000, -10_000])

    async def test_repeated_rebalances_preserve_a_triggered_stop_limit(self):
        prices = (100.0, 100.0, 130.0, 116.0)
        self.rows = [{**row, **dict.fromkeys(("open", "high", "low", "close", "price"), price)}
                     for row, price in zip(self.rows[:len(prices)], prices)]
        self.end = self.rows[-1]["date"]
        for same_bar in (False, True):
            with self.subTest(same_bar_execution=same_bar):
                result = await self.simulate(FIXTURES / "meta_rebalance_stop_limit.py",
                                             same_bar_execution=same_bar)
                self.assertEqual(result.errors, [])
                context = result.trading_algorithm
                first, = context.open_by_call[0]
                self.assertGreaterEqual(len(context.open_by_call), 3)
                self.assertTrue(all(orders == [first] for orders in context.open_by_call))
                fill, = context._ledger.transaction_history
                self.assertEqual(fill.order_id, first.id)
                self.assertEqual(fill.dt, self.rows[-1]["date"])
                self.assertLess(fill.price, 1.10)
                # Same-bar sizing already includes the child's $25 fill slippage:
                # floor($10,000 / 0.99975) units, preserved while the order waits.
                self.assertEqual(fill.amount, 10_002 if same_bar else 10_000)

    async def test_a_metastrategy_cannot_run_metastrategies(self):
        for stop_on_error in (False, True):
            with self.subTest(stop_on_error=stop_on_error):
                with self.assertRaisesRegex(ValueError, "Nested metastrategies.*meta_lockstep.py.*hold"):
                    await self.simulate(FIXTURES / "meta_nested.py", stop_on_error=stop_on_error)

    async def test_a_grid_key_the_config_does_not_have_is_refused(self):
        meta = self.temp / "meta_typo.py"
        meta.write_text(
            "async def initialize(context):\n"
            f"    context.c = await context.strategy({str(FIXTURES / 'hold.py')!r},\n"
            "                                       grid={'wieght': [0.5, 1.0]})\n")
        with self.assertRaisesRegex(ValueError, r"(?s)hold\[wieght=0.5\].*wieght.*Extra inputs"):
            await self.simulate(meta)

    async def test_validates_all_nested_configs_and_labels_before_initializing_children(self):
        child = self.temp / "child.py"
        marker = child.with_suffix(".initialized")
        child.write_text(dedent("""\
            from pathlib import Path
            from pydantic import BaseModel, Field
            from ziplime.config.base_algorithm_config import BaseAlgorithmConfig

            class Risk(BaseModel):
                limit: float = Field(ge=0, le=1)

            class AlgorithmConfig(BaseAlgorithmConfig):
                risks: list[Risk]
                mode: str

            async def initialize(context):
                Path(__file__).with_suffix(".initialized").touch()
            """))
        (self.temp / "config.json").write_text(json.dumps({"risks": [{"limit": 0.25}], "mode": "default"}))
        (self.temp / "array.json").write_text("[]")
        cases = [
            ('config_file="array.json"', "must contain a JSON object"),
            ('config={"risks": [{"limt": 0.25}], "mode": "default"}', r"risks\.0\.limt"),
            ('config_file="config.json", grid={"limit": {"path": "risks.0.limt", "values": [0.5]}}',
             r"risks\.0\.limt"),
            ('config_file="config.json", grid={"limit": {"path": "risks.0.limit", "values": [0.5, 2.0]}}',
             r"(?s)child\[limit=2.0\].*risks\.0\.limit"),
            ('config_file="config.json", grid={"limit": {"path": "risks.0.limit", "values": [0.5, 0.5]}}',
             "label .* is duplicated"),
        ]
        for index, (arguments, message) in enumerate(cases):
            with self.subTest(arguments=arguments):
                meta = self.temp / f"meta_invalid_{index}.py"
                meta.write_text(f'async def initialize(context):\n    await context.strategy("child", {arguments})\n')
                with self.assertRaisesRegex(ValueError, message):
                    await self.simulate(meta)
                self.assertFalse(marker.exists())

        meta = self.temp / "meta_valid.py"
        meta.write_text(dedent("""\
            async def initialize(context):
                context.cluster = await context.strategy(
                    "child", config_file="config.json", config={"mode": "override"},
                    grid={"limit": {"path": "risks.0.limit", "values": [0.5, 1.0]}},
                )
            """))
        self.end = self.rows[3]["date"]
        result = await self.simulate(meta)
        members = result.trading_algorithm.cluster
        self.assertEqual([(member.config.mode, member.config.risks[0].limit) for member in members],
                         [("override", 0.5), ("override", 1.0)])
        self.assertTrue(marker.exists())


if __name__ == "__main__":
    unittest.main()
