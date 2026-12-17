# ADR-005: Compare each promotion with the four nearest ordinary days of the same weekday and season

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paapa Andam-Cobbold

## Context

Nana wants to see what each promotion added, compared with "the same window on comparable ordinary days". The
brief does not say which days are comparable. The choice decides the answer, so I tested it.

The exports show three patterns on ordinary days:

- **Weekday:** Saturday has 115% of the views of an average day, and Sunday 87%.
- **Growth:** views rose from 73,426 a day in October 2024 to 125,855 in September 2026.
- **December:** it has about 50% more views than November (112,913 ÷ 75,918 in 2024; 155,526 ÷ 103,725 in 2025).

I compared four methods with a placebo test. It takes hours in which no promotion ran, predicts them with each
method, and measures the error. Each figure is the middle error, in percent of the actual value.

| Method | Order lines | Revenue | Revenue, whole shop | Views |
|---|---|---|---|---|
| A. The day before | 11.1 | 15.8 | 11.9 | 6.6 |
| B. Same weekday, 2 weeks on each side | 7.7 | 12.3 | 9.2 | 3.4 |
| **B. Same weekday, 4 nearest in season** | **7.3** | **11.3** | **8.4** | **3.2** |
| C. All ordinary days | 16.4 | 18.0 | 13.8 | 14.9 |

Between 15 November and 15 January, the order is different:

| Method | Order lines | Revenue | Revenue, whole shop | Views |
|---|---|---|---|---|
| A. The day before | 11.9 | 16.0 | 12.3 | 7.0 |
| B. Same weekday, 2 weeks on each side | 18.7 | 20.2 | 19.0 | 19.2 |
| **B. Same weekday, 4 nearest in season** | **11.5** | **14.3** | **11.5** | 10.6 |
| C. All ordinary days | 22.9 | 23.9 | 25.0 | 24.1 |

Method A was tested on 2,368 periods and the others on 2,657, because the day before is not always an ordinary
day. No period had to be left out for having no sales. The results are in
[comparison_trial.txt](../evidence/comparison_trial.txt). To repeat them, run `python run.py comparison-trial`.

## Decision

1. **Comparable days** are the four nearest ordinary days, before or after, with the same weekday and the same hours.
   If a promotion touches two days, both must be ordinary. December is compared only with December, and other months
   only with each other. Days further than 8 weeks away are not used, because growth would begin to matter.
2. **Ordinary days** are days without a promotion. The silent days of 12 and 13 July 2025 are left out.
3. **A promotion's results** are everything that happened in its hours and its category, with or without its
   promotion code. The lines without the code are counted in a separate column (F-06).
4. **Every promotion has two results:** one for its own category, and one for the whole shop.
5. **The large account (F-04) is left out of both results**, and its revenue is shown in its own columns. It is any
   customer with at least 20 units on one order line.

The ordinary value is the mean of the comparable days. Of the 74 promotions, 71 have four such days and 3 have
three.

**Why the code does not decide (point 3).** Ordinary days have no promotion codes, so only time and category can
be compared on both sides.

**Why the whole shop is needed (point 4).** During the 72 two-hour promotions, the other categories sold 19% of their
usual order lines, although their views stayed at 94%. A promotion can therefore gain in its own category and
still lower the revenue of the shop:

| Category of the promotion | Promotions | Extra revenue, own category (GHS) | Extra revenue, whole shop (GHS) | Shop below an ordinary day |
|---|---|---|---|---|
| Appliances | 18 | 203,046,973 | 196,015,688 | 0 |
| Phones and Accessories | 13 | 43,764,250 | 39,837,839 | 0 |
| Fashion | 18 | 14,142,381 | 5,700,493 | 1 |
| Groceries | 23 | 4,862,220 | **-2,014,347** | **20** |
| All (Black Friday) | 2 | 14,926,873 | 14,926,873 | 0 |

These are the final figures of the pipeline, from its table `promo_performance`, with Finance's corrections applied. They
add up to the totals in [break_even.txt](../evidence/break_even.txt), which lists every promotion. The trial gave
the same figures, except for Fashion, which was GHS 180,187 higher before the corrections.

## Alternatives considered

### Alternative A: the day before

- **How it would work:** compare with the same hours one day earlier.
- **Why it is attractive:** growth and season hardly matter between two days. Around December it predicted views
  better than the chosen method.
- **Why rejected:** it mixes weekdays, rests on a single day, and gives nothing when that day had a promotion too.

### Alternative B: the same weekday, two weeks on each side

- **How it would work:** as the decision, without the December rule.
- **Why it is attractive:** it is simpler, and over all dates it is almost as good.
- **Why rejected:** it compares Black Friday with December, which hides much of the gain. Black Friday 2025 earned
  1.81 times an ordinary day by this method, and 2.68 times by the chosen one.

### Alternative C: the average of all ordinary days

- **How it would work:** one average per hour, weekday ignored, over the two years.
- **Why it is attractive:** hundreds of days, so one strange day changes nothing.
- **Why rejected:** it had the largest error on every measure. Because of growth, early promotions would look too
  weak and late ones too strong.

## Consequences

- **What this buys:** a comparison with a known error, and a view of what a promotion takes from the rest of the
  shop.
- **What this costs:** more rules to explain, and two results per promotion.
- **What it costs the client if I am wrong:** Nana could repeat a promotion that lowers revenue, or stop one that
  raises it.
- **What would make me revisit this:** a second unusual season, such as Easter, that the December rule does not
  cover, or so many promotions that fewer than three comparable days are left.

**What this does not prove:**

- The middle error is 8.4% to 11.3% for revenue, and 11.5% to 14.3% from 15 November to 15 January. So small
  differences between promotions mean little.
- The middle error was measured for periods of two hours. The two Black Fridays last 24 hours, and their error was not
  measured.
- Two of the three grocery sales that raised the shop did so only because of one phone that was not on sale
  ([data_findings.md](../docs/data_findings.md#one-phone-hides-two-weak-grocery-sales)). Without it, 22 of 23 are below an
  ordinary day.
- The test uses the same two years it describes. It has not been tried on later data.
- It shows revenue, not profit, because the exports hold no product costs.
- I do not know why the other categories stop selling. In the nine sales from July to September 2026 they had 16
  purchases instead of 6,952.50 (0.2%), although their views were at 82%. Orders missing from both sources would
  look the same, so Kloud Kart should check
  ([data_findings.md](../docs/data_findings.md#other-products-almost-stop-selling-during-sales)). Their sales
  did not return later: in the promoted category, the hour on each side, the rest of the day and the next three
  days were within 1% of ordinary order lines. In the hour on each side, views were 2.8 times as high. For the
  other categories this was not measured.

## What this survives

- **New promotions:** the rule needs only the calendar, so nothing is chosen by hand.
- **Growth:** comparable days stay close in time, at most 8 weeks away.
- **Finance's corrections:** they change revenue, not the choice of days.
