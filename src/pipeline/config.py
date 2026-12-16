"""Settings that several stages share, and the months a run works on."""

from datetime import date
from pathlib import Path
from typing import NamedTuple

RAW_FOLDER = Path("/home/jovyan/data")
LOCK_FILE = Path("/home/jovyan/lake/pipeline.lock")
# Each dataset has its own tables, so practice runs never touch the real history.
NAMESPACES = {"history": "lake.kk", "dev": "lake.kk_dev", "triple": "lake.kk_triple"}

# The two years in the brief. The second date is the first day after them.
PERIOD_START, PERIOD_END = date(2024, 10, 1), date(2026, 10, 1)


class PipelineError(Exception):
    """A problem that a person must look at. The message says what and where."""


class Scope(NamedTuple):
    """The part of the history that a run replaces: everything, or one month."""

    first_day: date
    day_after_last: date
    is_full: bool

    @classmethod
    def full(cls):
        return cls(PERIOD_START, PERIOD_END, True)

    @classmethod
    def one_month(cls, text):
        """Read a month written as YYYY-MM, and refuse one outside the two years."""
        try:
            first_day = date.fromisoformat(f"{text}-01")
        except ValueError:
            raise PipelineError(f"'{text}' is not a month. Write it as YYYY-MM.") from None
        if not PERIOD_START <= first_day < PERIOD_END:
            raise PipelineError(f"{text} is outside the history, which runs from "
                                f"{PERIOD_START} until {PERIOD_END} (not included).")
        is_december = first_day.month == 12
        next_month = date(first_day.year + is_december, first_day.month % 12 + 1, 1)
        return cls(first_day, next_month, False)

    def __str__(self):
        return "full rebuild" if self.is_full else f"{self.first_day:%Y-%m}"

    def condition(self, column):
        """Return SQL that is true for the rows this run works on."""
        if self.is_full:
            return "true"  # also rows outside the two years, which must be accounted for
        return f"({column} >= DATE'{self.first_day}' AND {column} < DATE'{self.day_after_last}')"
