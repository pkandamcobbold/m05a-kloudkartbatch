"""Check that two promotion reports contain the same promotions and the same numbers.

Usage: python compare_reports.py <first report.csv> <second report.csv>
"""

import csv
import math
import sys

KEY = "promo_code"
TEXT_COLUMNS = {"category", "starts_at"}
# Both reports round money to 0.01 and ratios to 0.0001 after adding in a different
# order, so a value on a rounding boundary may differ by one last digit.
TOLERANCES = {"revenue_ghs": 0.011, "view_to_buy": 0.00011}


def read_report(path):
    with open(path, encoding="utf-8", newline="") as report:
        rows = list(csv.DictReader(report))
    by_code = {row[KEY]: row for row in rows}
    assert rows, f"{path} has no rows"
    assert len(by_code) == len(rows), f"{path} repeats a {KEY}"
    return by_code


def same_value(column, value, other_value):
    if column in TEXT_COLUMNS or "" in (value, other_value):
        return value == other_value
    return math.isclose(float(value), float(other_value), rel_tol=0,
                        abs_tol=TOLERANCES.get(column, 0))


def main():
    first, second = (read_report(path) for path in sys.argv[1:])
    if first.keys() != second.keys():
        sys.exit(f"different promotions: {sorted(first.keys() ^ second.keys())}")
    if next(iter(first.values())).keys() != next(iter(second.values())).keys():
        sys.exit("the reports have different columns")
    differences = 0
    compared = 0
    for code, row in first.items():
        for column in row.keys() - {KEY}:
            compared += 1
            if not same_value(column, row[column], second[code][column]):
                differences += 1
                print(f"{code} {column}: first {row[column]}, second {second[code][column]}")
    print(f"Compared {len(first)} promotions, {compared} values: {differences} differences")
    sys.exit(1 if differences else 0)


if __name__ == "__main__":
    main()
