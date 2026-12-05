# Scheduled NFL capture and delayed paper import — December 4, 2026

Existing scheduled run [47400661744](https://github.com/Chukwurach2/ev-betting/actions/runs/47400661744), job145277896992, executed main3cf60a2 and logged18:43:56Z:1capture/0missed/4duplicate/8deferred/0failed,1request/2creditsbudgeted. Python materialization reported0checkpoints/0attempts; the existing trigger path can already save rows, so this counter is not a missing-data diagnosis. Remaining quota and actual billing are not established.

The independent public stored-feed response generated18:54:08.921Z contained14NFL games and one later-game shortlist with two negative-EV total-price watches. Offers/references were sourced18:43:08–18:43:48Z; effective expiry18:58:08Z. Separate NBA response18:54:08.272Z contained4upcoming rows and0fresh entries. No raw price table is reproduced here. Private inputs: `runs/coverage-2026-12-04T1847/nfl.json` and `nba.json`.

## Actual-time validation and historical evidence

Host/tool delay advanced the recorder to20:43:23.313Z. The live-time gate correctly rejected both expired observations and appended14zero-entry coverage records. That rejection is preserved. It is not an18:54Z successful append or rendered-phone verification.

A separate historical import at20:45:13.118Z evaluated the immutable snapshot at its own generation time and appended2observations plus14coverage rows, tagged `capture_time_basis=snapshot_generation_time; historical import after expiry`, `prospective=false`, actual `imported_at` and `phone_render_verified=false`. No stale observation was promoted to an active pick, wager, fill or prospective trial.

The raw ledger now contains1,088unique records:584observations/504coverage. The original1,058-record prefix retains SHA256 `b2aaf1da609c9ef10668d8c1899fb8a60f7549bbf37392b189cbcd963ad909e4`; the intervening1,072-record prefix was also preserved. New full-ledger SHA256 `6f5575ae9d1df7271a78ebf915b9df1b7dc2df806980d2852d3c1a0a9087be62`. See private `historical-import.json` and `performance-audit.json`.

Full current-cohort recomputation with the PR47 evaluator and unchanged retained result evidence produced422earliest entries/75event identities,127graded(63W/64L) and295unresolved:277exact-contract,16identity conflicts and2awaiting finals. All420prior row objects and all127prior grades/profits are unchanged. This is descriptive paper coverage, not strategy validation or wager P&L; the new future-game records remain unresolved.

## Original review and delivery limits

Private `reviewed-game-card.json` retains the exact selections, source/reference times, expiry, price-watch thresholds, fees/size unknowns and correlation flags. Multiplicative and additive two-outcome de-vig medians were independently recomputed from same-book stored pairs after excluding the offered operator. Both alternatives remain negative under both methods. Method/book dispersion is sensitivity, not a calibrated uncertainty interval, independent benchmark validation or evidence of accepted execution.

The [official schedule](https://www.nfl.com/schedules/2026/reg13/) confirms the later game identity/start. [Current regulator operator listings](https://gaming.ny.gov/sports-wagering) include both offered venues; this later check does not certify an accepted price or account availability at the earlier source time. Exact book rules and direct quote checks remain pending.

Later [Chargers](https://www.chargers.com/news/justin-herbert-fantasy-buccaneers-injury-report-2026) and [Buccaneers](https://www.buccaneers.com/news/buccaneers-chargers-injury-report-dec-4-antoine-winfield-jr-and-josh-hayes-ruled-out) reports were reviewed after20:45Z: combined7Out/7Questionable/12without game designation, including a material quarterback question. Publication labels lack independently certified timezone context. No later injury information was backfilled into the earlier fair probabilities; final inactives, roster identity and snaps remain unverified.

The two opposing totals are correlated individual alternatives, not a parlay or a bet-all strategy. The historical game card is short2entries; both upcoming NBA games remain unpriced in the retained feed. No qualifying positive-EV opportunity, new private publication, owner-scoped/rendered-phone verification, manual provider polling, statistical experiment, wager, merge or deployment. Hourly processing and long host delays do not provide real-time monitoring. Next capture should validate and append in the same bounded process where permitted, retaining actual clocks and freshness gates.
