"""
Safely call `pandas_ta` indicator functions and provide resilient fallbacks.

This module protects the application from runtime failures inside
`pandas_ta` (for example `numba` typing errors) by catching exceptions
and returning sensible fallbacks instead of bubbling the exception up
and crashing strategy execution.

Usage:
    from src.common.ta_utils import safe_ta_call, make_safe_wrapper

    # Simple call
    series = safe_ta_call(ta.rsi, close_series, length=14)

    # Wrapper for Backtesting.I which expects a callable
    sma_safe = make_safe_wrapper(ta.sma)
    self.sma = self.I(sma_safe, close_series, length=200)
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd
import structlog

logger = structlog.get_logger()

try:
    # Prefer importing the concrete numba error type when available
    from numba.core.errors import TypingError as NumbaTypingError
except Exception:  # pragma: no cover - optional dependency

    class NumbaTypingError(Exception):
        pass


def safe_ta_call(func: Callable[..., Any], *args, fallback: Any | None = None, **kwargs) -> Any:
    """Call a `pandas_ta` function and return a safe fallback on failure.

    Behavior:
    - If the call succeeds, returns its result.
    - If it raises, logs the error and:
      - if `fallback` is callable, calls and returns it;
      - if `fallback` is provided (non-callable), returns it;
      - otherwise returns a heuristic fallback (Series/DataFrame of NaNs or None).
    """
    try:
        return func(*args, **kwargs)
    except Exception as exc:
        func_name = getattr(func, "__name__", str(func))
        is_numba = isinstance(exc, NumbaTypingError) or "numba" in type(exc).__module__
        logger.warning(
            "safe_ta_call.failed",
            func=func_name,
            numba=is_numba,
            error=str(exc),
        )

        # If user provided a callable fallback, try it
        if callable(fallback):
            try:
                return fallback(*args, **kwargs)
            except Exception:
                logger.exception("safe_ta_call.fallback_failed", func=func_name)
                return None

        if fallback is not None:
            return fallback

        # Heuristic defaults when no fallback provided
        first = args[0] if args else None

        # DataFrame-returning functions with well-known column patterns
        if func_name in ("bbands", "macd", "adx"):
            idx = None
            length = 0
            if isinstance(first, pd.Series):
                idx = first.index
                length = len(first)
            elif isinstance(first, pd.DataFrame):
                idx = first.index
                length = len(first.index)

            if func_name == "bbands":
                period = kwargs.get("length") or kwargs.get("period") or "?"
                std = kwargs.get("std") or "?"
                suf = f"{period}_{std}"
                cols = [f"BBL_{suf}", f"BBM_{suf}", f"BBU_{suf}", f"BBB_{suf}", f"BBP_{suf}"]
            else:  # macd
                fast = kwargs.get("fast", kwargs.get("fast_period", "?"))
                slow = kwargs.get("slow", kwargs.get("slow_period", "?"))
                signal = kwargs.get("signal", kwargs.get("signal_period", "?"))
                suf = f"{fast}_{slow}_{signal}"
                cols = [f"MACD_{suf}", f"MACDs_{suf}", f"MACDh_{suf}"]

            if idx is not None:
                return pd.DataFrame({c: [pd.NA] * length for c in cols}, index=idx)
            return pd.DataFrame({c: [] for c in cols})

        # Series-returning functions (rsi, sma, etc.)
        if isinstance(first, pd.Series):
            return pd.Series([pd.NA] * len(first), index=first.index)

        if isinstance(first, pd.DataFrame):
            return pd.DataFrame(index=first.index)

        return None


def make_safe_wrapper(func: Callable[..., Any], fallback: Any | None = None) -> Callable[..., Any]:
    """Return a callable wrapper around *func* that uses `safe_ta_call`.

    Useful when a library expects a callable (e.g., Backtesting.py `I`).
    """

    def _wrapper(*args, **kwargs):
        return safe_ta_call(func, *args, fallback=fallback, **kwargs)

    _wrapper.__name__ = f"safe_{getattr(func, '__name__', 'ta_fn')}"
    return _wrapper
