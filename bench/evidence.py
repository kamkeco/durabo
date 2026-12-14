"""Calculations shared by the benchmark CLIs and the offline signing check (standard library only)."""

from math import comb
from statistics import median


def interval(values):
    """Median and distribution-free 95% interval, or the range for short runs."""
    xs, n = sorted(values), len(values)
    k = 0
    while k < n // 2 and sum(comb(n, i) for i in range(k + 1)) / 2**n <= 0.025:
        k += 1
    return [median(xs), xs[max(k - 1, 0)], xs[n - max(k, 1)]]


def rate_bounds(seconds, rate, burst, starts, worst, stranded, left):
    lower = 0.99 * seconds * rate
    upper = seconds * rate + burst
    window_bound = rate + burst
    return {
        "lower": lower,
        "upper": upper,
        "window_bound": window_bound,
        "holds": lower <= starts <= upper and worst <= window_bound and stranded == 0 and left > 0,
    }
