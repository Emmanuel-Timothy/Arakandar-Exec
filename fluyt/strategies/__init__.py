"""Concrete strategies. Each implements fluyt.strategy.Strategy and runs unchanged in backtests
and live (via StrategyHost -> OrderFactory -> the ONE executor -> risk gate)."""
from fluyt.strategies.hourly_breakout import HourlyBreakout
from fluyt.strategies.ma_crossover import MACrossover
from fluyt.strategies.range_combo import RangeCombo
from fluyt.strategies.trend_ensemble import TrendEnsemble
from fluyt.strategies.trend_vol import TrendVolTarget

__all__ = ["HourlyBreakout", "MACrossover", "RangeCombo", "TrendEnsemble", "TrendVolTarget"]
