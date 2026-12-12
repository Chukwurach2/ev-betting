# Public DraftKings display discovery and validation boundary

Reviewed December 8, 2026 at 21:28 UTC.

A targeted public-source search located [DraftKings Network's operator-owned odds page](https://dknetwork.draftkings.com/moneyline-total-spread/?tb_eg=42648). A manual web-text review displayed paired half-point spreads and totals for both upcoming NBA games. A small private receipt preserves eight displayed alternatives, their exact labels and the reader-check time. This was a page review, not undocumented API integration or a subscriber-data export.

The page says its figures update every few minutes, but exposes no exact quote/reference timestamps in the inspected text. A web reader may serve cached content. Its start labels are ten minutes later than the separately verified official NBA schedule. Official pregame cutoffs remain unchanged.

The [New York regulator lists DraftKings Sportsbook](https://gaming.ny.gov/sports-wagering). This establishes operator authorization, not acceptance or availability of each displayed offer. Following the ordinary NBA league link reached a direct sportsbook URL inaccessible to the web reader. Price links, which advertise adding selections to a bet slip, were not clicked; no alternate access route was attempted.

## Original diagnostic

For each paired market, calculated proportional and additive de-vig anchors. Both methods normalize a single operator's own implied probabilities. All displayed sides have negative zero-additional-fee returns against these own-book anchors. That is a margin diagnostic, not evidence of true expected value or independent fair probability. The method range is not a confidence interval. The page's margin-removed moneyline percentages are likewise not independent model predictions.

## Publication decision

No supported research entry was published or appended to the ledger. Independent reference operators number zero; exact source age, direct offer, settlement, liquidity and roster/minutes verification remain incomplete.

The private publisher requires fair probability, minimum price and expiry. Do not invent these fields or label an own-book anchor an independent estimate to pass validation. Preserve unknown quote/reference times and actual fair probability as null in the private diagnostic packet. A later page read cannot refresh an unknown underlying quote age.

Private evidence: `runs/coverage-2026-12-08T2126/dk-public-price-diagnostics.json`. Supported-entry shortfall remains four per game. There was no provider-odds request, private publisher write, statistical experiment, model promotion, deployment or wager.
