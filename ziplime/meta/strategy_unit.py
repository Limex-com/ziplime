"""Synthetic assets that represent units of a strategy's equity curve."""

from dataclasses import dataclass

from ziplime.assets.entities.asset import Asset
from ziplime.assets.entities.currency import Currency
from ziplime.assets.entities.exchange_asset import ExchangeAsset
from ziplime.assets.entities.exchange_info import ExchangeInfo
from ziplime.exchanges.strategy_exchange import STRATEGY_VENUE

#: ISO 4217 "no currency": a unit is priced in whatever the metastrategy's book is kept in.
_NO_CURRENCY = Currency(id=None, isin=None, asset_name="XXX", start_date=None, end_date=None,
                        first_traded=None, auto_close_date=None)
_VENUE_INFO = ExchangeInfo(mic=STRATEGY_VENUE, name=STRATEGY_VENUE, canonical_name=STRATEGY_VENUE,
                           country_code="--")


@dataclass(frozen=True)
class StrategyUnit(Asset):
    """One unit of a strategy run by a metastrategy."""


def strategy_listing(sid: int, label: str) -> ExchangeAsset:
    """The listing a strategy's units trade as. ``sid`` is negative: no bundle carries it."""
    unit = StrategyUnit(id=sid, isin=None, asset_name=label, start_date=None, end_date=None,
                        first_traded=None, auto_close_date=None)
    return ExchangeAsset(sid=sid, symbol=label, start_date=None, end_date=None, first_traded=None,
                         auto_close_date=None, external_id=label, exchange=_VENUE_INFO,
                         asset=unit, quote=_NO_CURRENCY)


def is_strategy_listing(asset) -> bool:
    return isinstance(getattr(asset, "asset", None), StrategyUnit)
