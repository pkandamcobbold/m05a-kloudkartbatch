# How it works

**Status:** design, 16 December 2026. Nothing on this page is built yet.

## The workflow

One run turns the raw exports into the clean tables, in seven stages.

![Seven stages from the raw exports to the clean tables. Each stage's check is on the left, and the tables it writes are on the right.](workflow.svg)

To change the diagram, open [workflow.drawio](workflow.drawio) at app.diagrams.net, then export it again as
`workflow.svg`.

| Stage | What it does | What a failure leaves behind |
|---|---|---|
| 1. Extract | reads each source with a fixed list of columns, and stops if a file has other columns or types | nothing has changed |
| 2. Transform | applies the fixes for the findings in [data_findings.md](data_findings.md), and gives every row that is left out a reason | nothing has changed |
| 3. Load on a branch | writes `events`, `order_lines` and `quarantine` to a branch, a hidden version of each table | hidden branches, which the next run removes before it starts |
| 4. Correct | applies Finance's corrections to the branch of `order_lines` | the same |
| 5. Publish | replaces the small tables (`products`, `promotions`, `corrections`), then shows each branch to readers in one step; a full rebuild first names the version before the corrections `before_corrections` | some tables may be new and others old |
| 6. Measure promotions | fills `promo_performance` from the published tables | new tables, with the old promotion results |
| 7. Reconcile | counts every raw row again, then marks the run as complete in `run_log` | new tables, but the run is not marked as complete |

- **Every stage can be repeated.** After any failure, the same command is run again from the start.
- **A run is finished only when `run_log` says so.** Until then, nobody should rely on the results of stages 5 to 7.
- **One month or everything:** both use the same stages. A run for one month replaces only that month in `events`,
  `order_lines` and `quarantine`. `promo_performance` is small and is always calculated again in full.
- **One run at a time.** A run holds a lock on a file in the same volume as the tables, and a second run refuses to
  start. The operating system releases the lock when the program ends, also after a crash, so a dead run
  cannot block the next one. Phase 5 tests this.

### Which files one month needs

Files are named after the day or month they arrived, so a month is spread over more than its own files (F-12).

| Source | Files read for one month | Why |
|---|---|---|
| Events, new platform | from the first day of the month to 7 days after its end | events arrive up to 4 days late, and the resent file was 7 days late |
| Events, old platform | the folder of the month and the next one | events arrive up to 2.8 days late |
| Orders | every export that covers the month | one export, or two for November 2025 (F-01) |
| Corrections, products, promotions | everything | they are small |

- These files also hold events of other months. They are counted in `run_log` as "belongs to another month", so
  that the rows still add up: rows read = rows kept + rows left out + rows of other months.
- An event that arrives later than 7 days would be missed by a run for one month, but not by a full rebuild. The
  full rebuild writes the longest delay to `run_log`, and stops if it is more than 7 days.

## The clean tables

There are eight tables, all in the Iceberg catalog `lake`, in the namespace `kk`. The row counts are what the
full history of cohort `cohort_1` must give. They come from the reconciliation in
[data_findings.md](data_findings.md), which also explains the findings named here (F-01 to F-15).

| Table | One row is | Key (never empty, never repeated) | Expected rows |
|---|---|---|---|
| `events` | one action of one shopper | `event_id` | 107,493,310 |
| `order_lines` | one product line of one order | `order_id`, `line_no` | 5,089,479 |
| `products` | one product of the catalogue | `product_id` | 1,200 |
| `promotions` | one promotion of the calendar | `promo_code` | 74 |
| `corrections` | one correction of one order line by Finance | `order_id`, `line_no`, `raised_on` | 1,884 |
| `promo_performance` | one promotion, seen in its own category or in the whole shop | `promo_code`, `scope` | 148 |
| `quarantine` | one raw row that was left out, and why | `source`, `row_key`, `reason` | 650,896 |
| `run_log` | one check or rule in one run | `run_id`, `stage`, `rule` | grows with every run |

`promo_performance` has 148 rows because each of the 74 promotions has two results (74 × 2). The quarantine count is 429,495 resent events + 583 events outside the two years + 220,811 older copies of order
lines + 2 repeated corrections + 5 corrections that match no order.

Times are UTC, which is also the time in Ghana. Money is in Ghana cedis, stored as exact decimals with two
places. "Required" means a row without the value is refused.

### `events`

| Column | Type | Required | Meaning and rule |
|---|---|---|---|
| `event_id` | string | yes | key; one copy is kept (F-08) |
| `event_ts` | timestamp | yes | when it happened, from 1 October 2024 to 30 September 2026 (F-15) |
| `event_type` | string | yes | `view`, `add_to_cart`, `search`, `wishlist` or `purchase`; old names are translated (F-02) |
| `session_id` | string | yes | the visit |
| `customer_id` | long | no | empty for a guest; `0` becomes empty (F-10) |
| `product_id` | integer | except searches | must exist in `products` |
| `category` | string | except searches | copied from `products` |
| `price_ghs` | decimal(12,2) | except searches | the price shown; pesewas are divided by 100 (F-09). 0 means a free gift (F-13) |
| `order_id` | string | purchases only | the order the purchase belongs to |
| `device`, `city`, `referrer` | string | yes | as exported |
| `app_version` | string | no | sent only by the new platform (F-14) |

### `order_lines`

| Column | Type | Required | Meaning and rule |
|---|---|---|---|
| `order_id` | string | yes | key, part 1 |
| `line_no` | integer | yes | key, part 2; the newest export is kept (F-01) |
| `ordered_at` | timestamp | yes | when the order was made; late app times are moved back one hour (F-03) |
| `customer_id` | long | yes | text ids such as `C0000042` become `42` (F-14) |
| `product_id` | integer | yes | must exist in `products` |
| `category` | string | yes | copied from `products` |
| `quantity` | integer | yes | at least 1 |
| `unit_price_ghs` | decimal(12,2) | yes | price of one unit before discount, 0 only for a gift |
| `discount_ghs` | decimal(12,2) | yes | discount on the whole line, between 0 and its full price; Finance's corrections change it (F-05) |
| `net_amount_ghs` | decimal(12,2) | yes | `quantity * unit_price_ghs - discount_ghs`, whatever the status; a correction changes it together with the discount |
| `promo_code` | string | no | must exist in `promotions`; empty for a gift |
| `is_gift` | boolean | yes | true for lines exported with the code `FREEGIFT` (F-13) |
| `channel`, `city` | string | yes | as exported |
| `status` | string | yes | `pending`, `delivered`, `returned` or `cancelled`, as last exported (F-07) |
| `exported_at` | timestamp | yes | which export the row came from |

### `products` and `promotions`

Every column is required in both tables.

| `products` column | Type | Meaning |
|---|---|---|
| `product_id` | integer | key |
| `product_name`, `category`, `subcategory`, `brand` | string | as in the catalogue |
| `list_price_ghs` | decimal(12,2) | price before any discount |
| `launched_on` | date | when the product went on sale |

| `promotions` column | Type | Meaning |
|---|---|---|
| `promo_code` | string | key |
| `promo_name` | string | as in the calendar |
| `category` | string | the category on sale; `ALL` means every category |
| `hero_product_id` | integer | the main product; must exist in `products` |
| `discount_pct` | integer | the promised discount, in percent |
| `starts_at`, `ends_at` | timestamp | the promotion runs from the start until just before the end |

### `corrections`

The permanent record of what Finance changed and why. [ADR-003](../decisions/ADR-003-duplicates-and-corrections.md)
explains how it is applied.

| Column | Type | Required | Meaning |
|---|---|---|---|
| `order_id` | string | yes | key, part 1; must exist in `order_lines` |
| `line_no` | integer | yes | key, part 2; must exist in `order_lines` |
| `raised_on` | date | yes | key, part 3; when Finance raised it |
| `old_discount_ghs` | decimal(12,2) | yes | the discount before this correction |
| `correct_discount_ghs` | decimal(12,2) | yes | the discount Finance says is right, between 0 and the line's full price |
| `reason` | string | yes | Finance's own words |

### `promo_performance`

Each promotion has two rows, because a promotion can gain in its own category and still lower the revenue of the
shop. [ADR-005](../decisions/ADR-005-comparable-ordinary-days.md) explains the comparison and its tests.

| Column | Type | Required | Meaning |
|---|---|---|---|
| `promo_code` | string | yes | key, part 1 |
| `scope` | string | yes | key, part 2: `category` or `shop`. The two rows of a Black Friday are equal, because it covers every category |
| `comparable_days` | integer | yes | how many ordinary days it is compared with, normally 4 |
| `views`, `cart_adds`, `purchases` | long | yes | actions during the promotion; actions on free gifts, with a price of 0, are left out (F-13) |
| `orders` | long | yes | different orders with at least one line that is neither cancelled nor a gift |
| `net_revenue_ghs` | decimal(18,2) | yes | sum of `net_amount_ghs`; cancelled lines are left out, pending and returned ones are counted |
| `ordinary_views`, `ordinary_cart_adds`, `ordinary_purchases`, `ordinary_orders`, `ordinary_net_revenue_ghs` | decimal(18,2) | yes | the mean of the same hours on the comparable days |
| `discount_ghs` | decimal(18,2) | yes | discounts given on the lines counted in the revenue |
| `lines_without_code` | long | yes | order lines counted here that carry no promotion code (F-06) |
| `large_account_revenue_ghs`, `ordinary_large_account_revenue_ghs` | decimal(18,2) | yes | the large account's revenue |

**The large account (F-04)** is any customer with at least 20 units on one order line, looked up in the whole
`order_lines` table each time. Nobody else ever bought that many. Its views, cart adds, purchases, orders,
discounts and revenue are left out of every column except the two of its own.

### `quarantine`

| Column | Type | Required | Meaning |
|---|---|---|---|
| `source` | string | yes | `clickstream`, `orders` or `corrections` |
| `row_key` | string | yes | the key of the raw row |
| `reason` | string | yes | why it was left out, for example `resent copy` |
| `month` | date | no | first day of the month the row belongs to; empty for corrections |
| `original_row` | string | yes | the raw row as JSON, so that nothing is lost |
| `run_id` | string | yes | the run that left it out |

A run replaces the rows of the months it processes. The rows of `corrections` have no month, so every run replaces all
of them. The 583 events outside the two years belong to September 2024 and October 2026, so only a full
rebuild writes them.

### `run_log`

| Column | Type | Required | Meaning |
|---|---|---|---|
| `run_id` | string | yes | one value per run |
| `stage`, `rule` | string | yes | for example `transform`, `F-03 move late app orders` |
| `rows_in`, `rows_out`, `rows_changed`, `rows_rejected` | long | no | the counts for that rule |
| `passed` | boolean | yes | false stops the run |
| `message` | string | no | why a check failed, in plain words |
| `snapshot_id` | long | no | the version of the table after a load |
| `logged_at` | timestamp | yes | when it was written |

The first row of a run has the stage `run` and the rule `started`, with the month or `full rebuild` in `message`. The last
one has the rule `complete`. A run without that last row did not finish.

## How the tables are stored

`events` is split into files by day, and `order_lines` and `quarantine` by month. The other tables are small and are
not split. Redoing a month replaces its whole date range.
[ADR-002](../decisions/ADR-002-table-layout.md) explains why, with measurements.

## Checks that protect the design

These need more explanation than the diagram gives. Each one stops the run before anything is published, and writes
the reason to `run_log`.

| Check | What it prevents |
|---|---|
| All lines of one order have the same `ordered_at`, `customer_id`, `channel` and `city` (`status` may differ) | an order with two dates or two buyers |
| `net_amount_ghs` equals `quantity * unit_price_ghs - discount_ghs` on every row | an old revenue left behind after a correction |
| A product in the catalogue has the same category as the one already stored in `products` | a new catalogue silently changing past sales when an old month is processed again |

Two rules for anyone who queries the tables:

- Count orders with `COUNT(DISTINCT order_id)`, because an order has one row per line.
- `net_amount_ghs` is the value of a line, not yet revenue. Choose which statuses count as revenue first.
  [data_findings.md](data_findings.md) states the rule behind its own figures.

## Why the tables look like this

The facts below were tested on the full history, in check 8 of
[the profiling notebook](../src/profiling/profile_sources.ipynb).

| Choice | Reason | What it costs |
|---|---|---|
| No separate `orders` table | one order's lines share its time, customer, channel and city, but 119,342 of 2,894,210 orders have lines with different statuses | order facts are repeated on each line. Create the table when the first amount per order arrives, such as a delivery fee, because repeating it on each line would inflate sums |
| `category` is copied into both large tables | every promotion is defined by its hours and its category | the copies are never overwritten because the catalogue changed, since that would rewrite past sales. The run stops and reports the product, and a person decides |
| The net amount of each line is stored | everyone who reads the table uses the same formula | a corrected discount must change it too, so every row is checked |
| The large account is not marked (F-04) | the rule looks at the whole history, so redoing one month could give another answer | the promotion results look it up each time |
| A gift has no `promo_code` | then every code in the table exists in `promotions` | queries about gifts use `is_gift` |
| A month is decided by `event_ts` and `ordered_at` | folders show when rows arrived, not when things happened (F-12) | events need later folders read as well |

**A limit:** the catalogue has no dates, so we cannot prove that a product had the same category in 2024 as today.
If a second version of the catalogue arrives, the lasting fix is a catalogue with dates. It is not built now.

After the clock correction, every order line belongs to the month its export covers. So one month of orders needs
only its own export, or two for November 2025.

The raw rows hold a customer number, but no shopper's name, phone number or email address. All tables stay in a Docker
volume on the computer that runs the project.
