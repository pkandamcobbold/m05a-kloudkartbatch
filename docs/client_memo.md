# Memo to Nana

**From:** Paapa Andam-Cobbold
**Date:** 16 December 2026
**Subject:** What two years of promotions did, and whether you need to rent more computers

## What I found

- **Every promotion raised sales of the products it was about.** All 74 earned more than the same hours on ordinary days,
  after the discount. Together the extra was about GHS 281 million.
- **Not every promotion helped the whole shop.** 53 of 74 did. During the other 21, the shop as a whole earned less than on
  an ordinary day, because sales of other products fell by more than the promotion added. 20 of those 21 were grocery promotions, out of 23 grocery promotions in total.
- **Marketing and Finance can both be right.** I measured sales, not profit, because your files hold no product costs. If
  goods cost 60% of their full price or less, at least 61 of the 74 promotions paid for themselves. At 80%, between 24 and
  36 did.
- **Black Friday 2025 was good, but not as good as it looked.** Adwoa's report would have shown GHS 37.0 million. The right
  figure is GHS 13.7 million, 2.7 times an ordinary day. November's orders were sent twice, and one very
  large buyer was counted as a shopper.
- **Finance's corrections hardly change the picture.** They add GHS 347,583 of discounts on 1,884 order lines. Only one
  promotion changes, the sale of 17 March 2026. It earned GHS 1.58 million and not 1.76 million, and still did well.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One clean history of two years that can be asked questions | done | every row of every file is accounted for: [data findings](data_findings.md) |
| The result of each promotion against ordinary days | done | [all 74 promotions](../evidence/promotion_results.txt) |
| Finance's corrections, with figures before and after | done | [effect of the corrections](../evidence/corrections_effect.txt) |
| Everything rebuilt in 20 minutes, one month in 3 | done: 14 minutes and 2 minutes, on a computer that does nothing else | [timings](runtime_report.md) |
| Faster answers about the last 90 days, by day and product group | done: a question about one group reads 83% less | [the change](fix_records/06_requirements_change.md) |
| A reason on every line that Finance corrected | done: all 1,884 lines | [the change](fix_records/06_requirements_change.md) |
| An answer on renting a group of computers | done: you do not need them | [the decision](../decisions/ADR-001-distributed-processing.md) |

## What I recommend

1. **Pause the grocery promotions** until you know why shoppers buy less of everything else during them. Try one with a
   different offer first.
2. **Ask Finance for the cost of goods per product group.** [One table](../evidence/break_even.txt) then shows which
   promotions paid. This settles the argument between the two departments.
3. **Do not rent more computers, and do not buy Adwoa a bigger laptop.** Her report failed because of how it read the files.
   Read differently, it finishes within her laptop's limits in about a minute. With three times the orders, one
   computer is still enough, but a full rebuild takes 37 minutes and not 14. Buy one faster computer if that becomes a problem.

## What I could not stand behind

- **Profit.** Delivery, advertising and product costs are in none of the files.
- **Small differences.** "An ordinary day" is an estimate. In tests it was typically 8% to 11% off, so a promotion
  only a few percent above it may have added nothing.
- **Some discounts.** Some items were sold during a promotion without its code. The files do not show whether those shoppers
  got the discount.
- **The times on a busy computer.** While other programs were open, a rebuild took 24 minutes and one month 5. The figures were
  still right, only late.
- **12 and 13 July 2025.** The shop recorded nothing for 46 hours. Please confirm that it was closed.
