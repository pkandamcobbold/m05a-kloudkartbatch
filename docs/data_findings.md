# Data findings: Kloud Kart

**Status:** found by profiling on 15 December 2026, and handled by the pipeline since 16 December 2026. Cohort
`cohort_1`, full history.

All figures come from [the profiling notebook](../src/profiling/profile_sources.ipynb), unless another file is named.
"Check 3" means the section of that name. Times are UTC, which is also the time in Ghana. Money is in Ghana cedis
(GHS).

## Summary

- No export folder is missing, and the storefront and the order system agree on all 5,089,479 purchases. Both
  are silent for 46 hours on 12 and 13 July 2025, which Kloud Kart should confirm.
- The analyst's promotion report is still wrong, for reasons that raise no error. It counts November 2025
  revenue about twice, shows zero views for 43 of 74 promotions, and puts app orders in the wrong hour, which
  makes all 43 sales from March 2025 to April 2026 look worse than they were.
- **The most dangerous problem is the repeated November export (F-01).** It makes Black Friday 2025 look
  twice as good as it was, with a number that looks believable.
- Ten questions are open. The first four matter most before anyone relies on the results (see
  [Could not verify](#could-not-verify)).

## Reconciliation

Every raw row is accounted for. The pipeline reproduces these numbers, and stops if a row is missing
([rebuild_history.txt](../evidence/rebuild_history.txt)).

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Clickstream, raw | 107,923,388 | | |
| after removing resent events | 107,493,893 | -429,495 | same `event_id`, same content (F-08) |
| after removing events outside the two years | 107,493,310 | -583 | 113 before and 470 after (F-15) |
| Order lines, raw | 5,310,290 | | |
| after keeping the newest copy of each line | 5,089,479 | -220,811 | November 2025 exported twice (F-01) |
| Corrections, raw | 1,891 | | |
| after removing repeated corrections | 1,889 | -2 | listed twice, word for word (F-11) |
| after setting aside those that match no order | 1,884 | -5 | the order numbers do not exist (F-11) |
| Products | 1,200 | 0 | all kept |
| Promotions | 74 | 0 | all kept |

## Findings, ranked by risk

Revenue here means the full price minus the discount. Cancelled lines are left out, and pending and returned
lines are counted, as in the analyst's report.

Risk means the chance that Nana makes a wrong decision about promotions **without noticing**. A wrong number
that looks normal ranks above one that looks odd.

| Severity | Meaning |
|---|---|
| Critical | makes the largest promotion, or most promotions, look clearly better or worse than they were |
| High | can change how one promotion is judged, or leaves open what many of them earned |
| Medium | moves a promotion's revenue by a few percent at most, changes only its views, or gives wrong totals outside the promotion report |
| Low | changes no figure today, but must be handled |

### What each fix changes

I put one problem back at a time, kept all other fixes, and measured the promotions again
([fix_impact.txt](../evidence/fix_impact.txt)). With every fix, all 74 promotions together earned GHS 280.74
million more than ordinary days. Each result is for the promotion's own category.

| Problem put back | Promotions whose revenue result changes | Largest change | Promotions whose views result changes | Largest change | Change in total extra revenue |
|---|---|---|---|---|---|
| F-04 the large account counted as a shopper | 73 | +119.3% | 0 | below 1% | GHS +151.17 million |
| F-03 app orders one hour late | 45 | -29.4% | 0 | none | GHS -35.51 million |
| F-01 November orders counted twice | 5 | -35.5% | 0 | none | GHS +26.51 million |
| F-05 Finance's corrections not applied | 1 | +11.4% | 0 | none | GHS +0.18 million |
| F-02 new action names not recognised | 0 | none | 46 | 43 have no views left, +102.8% for one of the others | none |
| F-08 resent events counted twice | 0 | none | 4 | -21.0% | none |
| F-13 free gifts counted as orders | 0 | none | 0 | none | none |

"Result" means the promotion divided by an ordinary day. It counts as changed above 1%. F-04 also turns 3 promotions
from a loss into a gain, or the other way round, when the whole shop is considered.

- **Why F-03 changes 45 promotions and not 43:** the clock was late during 43 promotions. Two more, `FS2502B` and
  `FS2502C`, ran in February 2025, just before. Some of their ordinary days fall in March 2025, so their comparison changes.
- **Why F-01 also makes a promotion look worse:** `FS2510C` ran in October 2025, and some of its ordinary days fall in
  November. Counting November twice makes those days look busier (-35.5%). Black Friday 2025 gains only 33.0% here,
  because two of its four ordinary days are in November too.
- **F-04 moves the total most, but F-01 stays first.** The large account's sales are real, and the brief
  can be answered with or without them. The second copy of November is simply wrong.
- **F-13 changes neither revenue nor views**, because a gift costs nothing. It would change the number of orders
  and items.
- **F-06 and F-07 are not in the table.** Nobody can put back what is not known. The break-even report shows
  how much F-06 could matter ([improvement.md](improvement.md)).

### F-01: November 2025 orders arrive twice — Severity: Critical

- **What it is:** the order export of 5 January 2026 repeats the one of 2 December 2025, with newer statuses.
- **How I detected it:** January 2026 has two exports, and the second has exactly as many rows as the one of
  2 December (check 1). Grouping by `order_id` and `line_no` proved that they are the same lines (check 3).
- **Scale:** 220,811 order lines. Their status changed from `pending` on 31,012 of them.
- **Effect on the client's number:** the analyst's revenue for Black Friday 2025 is GHS 37,039,292.46. Counted
  once, it is GHS 18,177,870.76, so the report is too high by GHS 18,861,421.70, the difference. The three flash sales of
  that month are exactly doubled. Black Friday is 2.04 times too high, because the older copy still counts GHS
  683,550.94 of lines that were cancelled later. These figures fix only this problem, so they are not final.
  Nothing looks wrong, because a strong Black Friday is what people expect.
- **What I did about it:** kept the copy with the latest `exported_at`, which has the final status. The other one is
  in `quarantine` with the reason `older copy`.
- **Residual risk:** low. Every repeated line is the same apart from its status and export time.

### F-02: two actions changed name — Severity: Critical

- **What it is:** the old platform writes `page_view` and `cart_add`. The new one writes `view` and
  `add_to_cart` for the same actions.
- **How I detected it:** comparing action names side by side by platform (check 5). Their shares are equal:
  74.88% for views and 10.22% for cart adds on both.
- **Scale:** every view and cart add since 13 July 2025.
- **Effect on the client's number:** 43 of 74 promotions, all those from 7 August 2025 on, show zero views and
  zero cart adds next to 243,067 purchases. It affects more promotions than F-01, but ranks below it because a
  zero invites questions.
- **What I did about it:** translated the old names to the new ones. An unknown name stops the run.
- **Residual risk:** low. The meaning is inferred from the equal shares, not confirmed by Kloud Kart.

### F-03: app orders are stamped one hour late — Severity: Critical

- **What it is:** app orders made from 1 March 2025 to 30 April 2026 are recorded one hour after they happened.
- **How I detected it:** comparing each order's time with its purchase event (check 6). The gap is 5 to 59
  seconds for every other order, and one hour more for these.
- **Scale:** 1,274,179 order lines.
- **Effect on the client's number:** most sales last two hours. Of 78,833 promoted app lines in that period, only
  42,427 (54%) fall inside their own promotion as recorded, so 36,406 are lost from it. The report also
  gains app orders from the hour before. The net effect is that all 43 promotions of the period earn too
  little, by 1.1% to 35.8% each. Together they show GHS 234.3 million instead of GHS 286.9 million, 18.3% too low.
- **What I did about it:** moved app orders in the exports of 2 April 2025 to 2 May 2026 back one hour. Every run
  compares orders with their purchase events, so a new late clock stops it.
- **Residual risk:** low. After the move, all 78,833 fall inside their promotion. The cause is unknown, so it
  could happen again.

### F-04: one customer is a third of all sales — Severity: Critical

- **What it is:** a single account, probably a reseller, buys about 110 units per line, in every one of the 24
  months. Its rows are real and are kept.
- **How I detected it:** looking at who buys 20 or more units on one line (check 7). Nobody else ever did.
- **Scale:** 35,637 order lines worth GHS 2,291.6 million at full price, 35.4% of the value of all orders.
- **Effect on the client's number:** one of its orders during a two-hour sale can hide what ordinary shoppers did.
- **What I did about it:** left the account out of the promotion results, and gave its revenue two columns of its own.
- **Residual risk:** medium. That it is a reseller is my reading of the pattern, not a confirmed fact.

### F-05: one sale shows no discount on app orders — Severity: High

- **What it is:** in the sale `FS2603A` (17 March 2026), no app order line has its discount recorded.
- **How I detected it:** comparing each promoted line's discount with the calendar (check 7).
- **Scale:** 1,884 order lines. Every other promoted line has the promised discount.
- **Effect on the client's number:** revenue of that sale is too high by up to GHS 347,582.64, the discounts
  promised, before cancelled orders are taken out.
- **What I did about it:** applied Finance's 1,884 corrections, one for each of these lines, and kept the old discount
  beside the new one in the table `corrections`. They add up to GHS 347,582.51, 13 pesewas less, because single lines
  are rounded differently.
- **Residual risk:** low.

### F-06: sale-price purchases without a promotion code — Severity: High

- **What it is:** some order lines were made during a sale, for a product in its category, at a reduced price
  according to the purchase event. The order shows the full price and no promotion code.
- **How I detected it:** listing every order line inside a sale's hours and category, with or without a code
  (check 7).
- **Scale:** 55,568 of 370,092 lines (15.0%), in all 74 promotions and all three channels. At full price they
  are worth GHS 91.73 million (38.80 app + 42.47 web + 10.46 WhatsApp).
- **Effect on the client's number:** the analyst's report counts these lines, because it picks them by time and
  category. If the shoppers did get the discount, revenue is too high. If they did not, they paid more than they
  saw.
- **What I did about it:** counted every line by its time and category, with or without a code. The column
  `lines_without_code` shows how many have none ([ADR-005](../decisions/ADR-005-comparable-ordinary-days.md)).
- **Residual risk:** high. The data cannot explain it.

### F-07: order statuses are not final — Severity: Medium

- **What it is:** each month is exported on the second day of the next one, when many orders are still `pending`.
- **How I detected it:** counting statuses per export (check 8).
- **Scale:** 7.4% to 14.3% of each month's lines. Only November 2025, exported again later, has none.
- **Effect on the client's number:** revenue is probably slightly too high. Of November's 31,012 pending lines,
  5.6% were cancelled and 3.7% returned in the end.
- **What I did about it:** kept the rows with the status they have. A newer export replaces them when it arrives.
- **Residual risk:** medium, until Kloud Kart exports the older months again.

### F-08: three days of events arrive twice — Severity: Medium

- **What it is:** a file named `resend`, in the folder of 16 February 2026, repeats events that had already
  arrived.
- **How I detected it:** the file's name (check 1), then grouping all events by `event_id` (check 3).
- **Scale:** 429,495 events, from 23:22 on 9 February to 00:22 on 13 February 2026.
- **Effect on the client's number:** no promotion ran on those days. They would look like unusually busy ordinary
  days, and make promotions compared with them look weaker.
- **What I did about it:** kept one row per `event_id`. The other is in `quarantine` with the reason `resent copy`.
- **Residual risk:** low. Both copies are the same in every column compared.

### F-09: prices change unit — Severity: Medium

- **What it is:** the old platform records event prices in cedis, the new one in pesewas (100 to a cedi).
- **How I detected it:** the column name changes (check 2), and recorded prices are 100 times the catalogue
  price (check 5).
- **Scale:** every event with a price since 13 July 2025. Order prices are always in cedis.
- **Effect on the client's number:** none in the analyst's report, which takes revenue from orders. Any figure
  built on event prices would be 100 times too high.
- **What I did about it:** divided by 100 into an exact decimal column. A price above the list price stops the run.
- **Residual risk:** low. After converting, no price is above the list price.

### F-10: guests share customer number 0 — Severity: Medium

- **What it is:** for a shopper who is not signed in, the old platform leaves `customer_id` empty and the new one
  writes `0`.
- **How I detected it:** counting empty and zero ids per platform (check 4): 31.27% and 31.31% of events.
- **Scale:** 22,725,749 raw events with customer `0`.
- **Effect on the client's number:** none on sales, because guests never buy. Counts per customer would be wrong,
  and one huge "customer" makes work uneven in Spark.
- **What I did about it:** turned `0` into empty.
- **Residual risk:** low.

### F-11: seven corrections need care — Severity: Medium

- **What it is:** 2 corrections are listed twice, and 5 name orders that do not exist.
- **How I detected it:** looking for repeated rows (check 3) and matching each correction to an order line
  (check 8).
- **Scale:** 7 of 1,891 rows. The 5 unmatched ones are worth GHS 1,136.00.
- **Effect on the client's number:** small. Applied as a difference, a repeat would count twice.
- **What I did about it:** applied each correction once. The 2 repeats and the 5 unmatched ones are in `quarantine`.
- **Residual risk:** low for the history. Finance still has 5 refunds that match nothing.

### F-12: a folder is not a day — Severity: Medium

- **What it is:** events arrive after they happen, so a folder's date is the day of arrival.
- **How I detected it:** comparing folder dates with event times (check 6).
- **Scale:** up to 4 days late on the new platform, and 7 for the resent file. On the old one, 158,061 events are
  in the folder of the month after they happened.
- **Effect on the client's number:** redoing one month from its own folders would lose its latest events.
- **What I did about it:** decided the month by the event's time. A run for one month reads every file whose recorded
  first and last times touch that month, whatever its folder is called.
- **Residual risk:** low. A file that arrives much later is still found, but its month must be run again.

### F-13: free gifts look like sales — Severity: Medium

- **What it is:** `FREEGIFT` is not in the promotion calendar. It marks one free grocery item in an order.
- **How I detected it:** the code's format (check 4), its price of zero (check 5) and its orders (check 7).
- **Scale:** 10,773 order lines after removing repeats, all given while a promotion ran.
- **Effect on the client's number:** none on revenue. In the 25 promotions that include groceries, gifts are
  2.3% to 6.1% of the order lines, so a count of lines or items that includes them is too high.
- **What I did about it:** kept them with the mark `is_gift`, and left them out of the promotion results.
- **Residual risk:** low.

### F-14: the same fields change type — Severity: Low

- **What it is:** order `customer_id` changes from a number to text (`C` and 7 digits), event times gain a time
  zone, and `app_version` appears.
- **How I detected it:** comparing the column names and types of every Parquet file (check 2).
- **Scale:** two versions of the clickstream and two of the orders. Every file matches one of them.
- **Effect on the client's number:** none today. A program that guesses types could drop a column or fail to match
  customers.
- **What I did about it:** declared a schema for each version. A file that matches none stops the run.
- **Residual risk:** low.

### F-15: events outside the two years — Severity: Low

- **What it is:** a few events fall just before 1 October 2024 or just after 30 September 2026.
- **How I detected it:** comparing event times with the period in the brief (check 6).
- **Scale:** 583 events, none of them a purchase.
- **Effect on the client's number:** none.
- **What I did about it:** put them in `quarantine` with the reason `outside the two years`.
- **Residual risk:** none known.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| One customer buys up to 200 units on a line | nobody else buys 20 | steady buying in all 24 months, at valid prices (F-04) |
| 3,386 groups of purchases that differ only in their id | they look like repeats | each has enough order lines: the same product was on two or more lines of one order |
| 103,819 groups of other events that differ only in their id (107,205 - 3,386) | they look like repeats | a judgement: times are in whole seconds, and the repeats are spread over the whole history. All repeats together add 0.1% to events |
| Searches have no product and no price | empty values | a search is not about one product |
| 4,957,014 of 5,310,290 raw order rows have no promotion code | mostly empty column | a line carries a code only when a promotion was applied. The 55,568 lines bought during a sale without one are a separate question (F-06) |
| Gifts of products not launched yet (403 lines) | sold before launch | they are free samples, the only such lines. This is my reading |

## Could not verify

| Question | Who can answer | Why it matters |
|---|---|---|
| Did shoppers on the 55,568 lines without a promotion code pay the full price (F-06)? | Kloud Kart, orders team | it decides what each promotion earned |
| Are orders of other products missing during the two-hour sales? | Kloud Kart, orders and storefront teams | see [below](#other-products-almost-stop-selling-during-sales). It decides whether grocery sales really hurt the shop |
| Is the large account a reseller, and should promotions count it (F-04)? | Nana | it is 35.4% of the value of all orders |
| What happened to orders still pending (F-07)? | Kloud Kart, orders team | revenue is provisional until then |
| Was the shop closed for 46 hours on 12 and 13 July 2025, when the platform changed? | Kloud Kart, storefront team | both sources are silent. If it was open, two days are missing from both. These days are never used as ordinary days |
| Why did one phone sell 15 to 18 times its usual number during two grocery sales? | Nana, marketing | see [below](#one-phone-hides-two-weak-grocery-sales). If it was advertised, the calendar lacks a promotion |
| Why were app orders stamped one hour late (F-03)? | Kloud Kart, app team | if the cause is still there, it can happen again |
| Do `view` and `add_to_cart` mean the same as the old names (F-02)? | Kloud Kart, storefront team | all comparisons between the two platforms depend on it |
| Which orders do 5 refunds belong to (F-11)? | Finance | GHS 1,136.00 of refunds match no order |
| Do promotions pay for themselves? | Nana | the exports hold revenue and discounts, but no product cost, so profit cannot be worked out |

### Other products almost stop selling during sales

During a two-hour sale, shoppers buy less and less from the other categories, although they still look at them. Each
figure is a share of the same hours on ordinary days ([promotion_results.txt](../evidence/promotion_results.txt)):

| Half-year | Two-hour sales | Views of other categories | Purchases from other categories |
|---|---|---|---|
| 2024, second half | 9 | 157.3% | 78.8% |
| 2025, first half | 18 | 108.5% | 37.5% |
| 2025, second half | 18 | 78.7% | 10.7% |
| 2026, first half | 18 | 75.7% | 2.7% |
| 2026, second half | 9 | 82.3% | 0.2% (16 purchases, usually 6,952.50) |

Shoppers may really have bought only what was on sale. Or purchases may be missing. The storefront and the order system
agree with each other, so comparing them cannot show which it is. **I changed nothing**, because the data does not say
what would be right.

### One phone hides two weak grocery sales

"Samsung Smartphone Q52" was not on sale, and sold at full price. During two grocery sales it still sold far more than
usual ([promotion_results.txt](../evidence/promotion_results.txt)):

| Sale | Purchases of the phone | Usual | Times | Shop revenue, of an ordinary day | The same without the phone |
|---|---|---|---|---|---|
| `FS2412B`, 8 December 2024 | 2,454 | 135 | 18 | 436% | 26% |
| `FS2503B`, 18 March 2025 | 1,873 | 128 | 15 | 373% | 26% |

So 20 of 23 grocery sales left the shop below an ordinary day, and 22 of 23 without this phone. These phones also raise
the first two rows of the table above. **I kept the sales**, because nothing about them is invalid.
