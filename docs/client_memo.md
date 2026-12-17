# Memo to Nana

- **From:** Paapa Andam-Cobbold
- **Date:** 16 December 2026, corrected 17 December 2026
- **Subject:** What two years of promotions did, and whether you need to rent more computers

## What I found

- **Every promotion raised sales of the products it was about.** All 74 earned more than the same hours on ordinary
  days, after the discount. Together the extra was about GHS 281 million.
- **Not every promotion helped the whole shop.** 53 of 74 did. In the other 21, sales of other products fell by more than
  the promotion added. 20 of those were grocery promotions, out of 23. The closest results could fall either way.
- **Marketing and Finance can both be right.** Your files hold no product costs. If goods cost 60% of their full price, 61
  to 74 of the 74 promotions paid within their own product group, but only 36 to 44 for the whole shop. At 80%, it was
  24 to 36, and 15 to 19.
- **Black Friday 2025 was good, but not as good as it looked:** GHS 13.7 million and not the 37.0 million of Adwoa's report.
  November's orders were sent twice, and one very large buyer was counted as a shopper. It was 2.7 times an ordinary day.
- **Finance's corrections hardly change the picture.** They add GHS 347,583 of discounts. Only the sale of 17 March 2026
  changes: it earned GHS 1.58 million and not 1.76 million, and still did well.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One clean history that can be asked questions | done | every row is accounted for: [data findings](data_findings.md) |
| Each promotion against ordinary days | done | [all 74 promotions](../evidence/promotion_results.txt) |
| Finance's corrections, before and after | done | [their effect](../evidence/corrections_effect.txt) |
| Everything rebuilt in 20 minutes, one month in 3 | done: 14 and 2 minutes, on a computer that does nothing else | [timings](runtime_report.md) |
| Faster answers about the last 90 days | done: a question about one product group reads 83% less | [the change](fix_records/06_requirements_change.md) |
| A reason on every corrected line | done: all 1,884 lines | [the change](fix_records/06_requirements_change.md) |
| An answer on renting computers | done: you do not need them | [the decision](../decisions/ADR-001-distributed-processing.md) |

## What I recommend

1. **Pause the grocery promotions** until you know why shoppers buy less of everything else during them.
2. **Ask Finance for the cost of goods per product group.** [One table](../evidence/break_even.txt) then shows how many
   promotions paid, and settles the argument.
3. **Do not rent more computers, and do not buy Adwoa a bigger laptop.** Read differently, the same files give her report in
   about a minute. One computer is enough even for three times the orders, but a rebuild then takes 37 minutes.

## What I could not stand behind

- **Missing orders?** In the nine sales since July 2026, shoppers bought almost nothing that was not on sale. Please
  check that no orders are missing. If some are, my advice on grocery promotions could change.
- **Revenue is not final.** In every month but November 2025, 7% to 14% of the order lines are still "pending", and some
  will be cancelled. Returned goods still count as sold.
- **Small differences.** "An ordinary day" is an estimate. In tests it was typically 8% to 11% off, and 12% to 14% from
  mid-November to mid-January. For the two Black Fridays it was not tested.
- **Some discounts.** Some items were sold during a promotion without its code. Nobody can tell whether the discount
  was given.
- **Two questions for you.** Is the very large buyer a reseller? I left it out of the promotion results. Was the shop closed
  for 46 hours on 12 and 13 July 2025? It recorded nothing.
