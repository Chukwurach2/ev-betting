# Reviewed NBA schedule-only coverage

[Issue65](https://github.com/Chukwurach2/ev-betting/issues/65) identified seven official November30 games absent from a successful provider-derived phone response. This proposal displays reviewed official schedule records as **0/4 prices pending** cards when a unique provider card at the exact teams/start is absent. It supplies no offered price, fair value, provider ID, rule equivalence or executable opportunity. Upstream omission cause remains unresolved.

## Data and expiry

Production code contains no hardcoded slate. The backend reads the latest version per official event from a separate reviewed_nba_schedule table. New additive migration ops/migrations/023_reviewed_nba_schedule.sql enables RLS with no public-client policies; the existing backend needs appropriate access. No migration is applied by this PR's tests.

A record contains only official event ID, both team names, aware kickoff, actual review time, review-valid-until and exact official NBA game URL. Reviews last at most24hours; future reviews, expired reviews, games already started and games beyond8days do not display. Latest-version selection precedes expiry filtering so an expired newer review cannot resurrect an older review.

The narrow publisher validates1–32upcoming records and rejects extra fields, including prices or account data. It validates without importing a database client by default:

```sh
node ops/publish-reviewed-nba-schedule.mjs PRIVATE_REVIEWED_SCHEDULE.json
```

Only a separately authorized operator using the existing privileged backend configuration may add the explicit `--confirm-public-schedule-write` flag. It appends immutable (official ID, review time) versions in a transaction, permits identical retries and rejects conflicting content at the same version. Errors log neither source payload nor credentials. Review/expiry must reflect a real new source review; never advance them merely to make validation pass. Runtime publication requires no rebuild. Do not publish the historical test fixture as current data.

## Pricing and API boundary

Normal provider cards are priced through the existing isolated NBA quote path first. The schedule helper then constructs pending cards without receiving quotes. Even matching stored rows cannot attach to a fallback. Exact unique provider presence suppresses only a duplicate display placeholder; no provider ID is adopted, new quote join created or settlement identity certified. Different starts or ambiguous/reused provider IDs do not silently suppress reviewed coverage.

The phone labels these cards “Official schedule · prices pending.” A market listing and current prices are still needed. This is a schedule coverage aid, not a new model, live feed, prop pipeline or positive-edge assertion.

If the new table is not installed or the backend lacks access, existing provider cards still work; the API reports reviewed_store:not_installed or not_authorized. Other store errors fail the request. Provider schedule failure still returns the existing unavailable response; this proposal only supplements successfully returned incomplete slates. No added provider call or paid polling. NFL card construction, frozen models and private journal are unchanged.

## Validation and release limits

37local Node checks passed:19new helper/store/actual-route checks,5existing NBA checks and13existing game-card checks. API tests execute the actual handler in isolated child processes with a fake database module, stubbed free-events fetch, fixed clock and placeholder-only environment. They prove matching quotes never reach schedule-only cards, normal provider pricing survives, NFL stays separate and failed/uninstalled sources are handled honestly. The final route suite fails three coverage checks against the prior API; the two unchanged NFL/provider-failure cases pass. Publisher dry-run executes the real CLI without database access. API/UI syntax checks passed.

The seven source-linked November30 records are historical test fixtures only, independently reviewed in issue65; they are not bundled as active schedule data or auto-published. No subscriber dataset is used. No database migration/publication, deployment, main merge, rendered phone verification, paper-ledger append or new statistical experiment occurred. SQL and real backend permissions still require integration verification. CI must explicitly run the new suites at the final PR head.

This branch is stacked on PR62 to retain its offline builder. The existing pending approval for PR62 does not authorize this additional release. Do not retry rejected main-merge, protected-sharing or database actions. Before any later release, verify source/CI, authorized migration and actual reviewed data, then owner/public API and phone display; code publication alone does not fill cards or establish fresh prices.


## Partial-slate and start-conflict regression (2026-11-30T03:05Z)

A new independent public-feed read returned five NBA rows: two representations of the next official seven-game slate and three later rows. Both next-slate provider starts differed from their official starts by ten minutes; the other five official games had no matching team pair in that response. This narrows the earlier blanket absence diagnosis: provider coverage is partial, and the two visible pairs still lack exact-start identity. The official [NBA schedule](https://www.nba.com/games?date=2026-11-30) was rechecked; the next [NFL listing](https://www.nfl.com/schedules) was also reviewed. NFL and NBA feeds had no fresh entries. These are timestamped API observations, not rendered phone or owner-read verification.

The added actual-handler regression uses synthetic provider IDs with two deliberately shifted starts and seven reviewed official fixtures. It produces seven unpriced official placeholders plus two unresolved provider representations. Nine displayed rows are not nine unique games; do not sum their four-entry targets as independent game coverage. No ten-minute identity bridge or quote-time repair is inferred. Quotes with official starts cannot attach to the shifted provider rows or schedule-only placeholders. Existing provider rows are preserved, so this change alone does not reconcile their identity or certify their prices.

All 38 focused Node checks pass locally, including this sixth actual-route case (20 new checks total). The gap remains open pending approved release/setup and exact event mapping. No new odds request, database write, ledger record, statistical experiment or deployment was performed.
