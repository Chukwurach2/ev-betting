# December 2 NBA schedule coverage transition

The [earlier review](nba-coverage-2026-12-02.md) found eight missing official team pairs in the 03:58Z phone snapshot. A later independent public NBA response generated 05:25:10.523Z has ten unique same-day pair representations among the eleven earlier-reviewed official preparations; only one remains absent. All ten represented starts are still 600 seconds later than the reviewed official starts. Fifteen total response rows span multiple dates. This is partial schedule-coverage recovery, not resolved event identity or fresh market coverage.

At actual 05:29:01Z, audited all eleven preparations against the saved later response. Zero fresh entries; no priced card, quote join, provider-ID adoption or ledger append. The official schedule review remains timestamped 03:59:12Z, separately from this later comparison. No raw upstream response was retained, so the cause of changing coverage cannot be attributed to provider or cache. No application release occurred.

Private immutable evidence: `runs/coverage-2026-12-02T0456/nba.json` and `transition-audit.json`; earlier preparation packets are preserved. The directory name reflects trigger time, not later feed generation or review time. NFL read failed with a connection reset, so no fresh NFL feed result was established in this run. Prior PR37 checks 46806640356 and 46806632152 passed at exact head 722236cb090c52c39d04898d9c2507fd16e3a9cd.

Keep the price shortfall and current injury review pending. PR66 remains unpublished and unmerged; pending release/access approvals are unchanged. No provider odds request, paid capture, statistical experiment, wager or deployment.
