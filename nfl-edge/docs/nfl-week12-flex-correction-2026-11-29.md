# Week12 NFL flex correction — reviewed 2026-11-29UTC

The public phone feed generated2026-11-29T00:47:02.583Z still exposed three
superseded kickoff times. The same times occur in main
`3cf60a23081b2bd07a8de6fb52877f8e8e89103b` at
`ops/schedule-2026.json`. This is an observed schedule defect, not a priced
opportunity. The delayed automation began from a November28 21:20UTC trigger;
the evidence must not be backdated to that trigger.

| Stable game ID | Stored kickoff UTC | Reviewed official kickoff UTC |
|---|---|---|
|2026_12_LV_CLE|Nov29 18:00|Nov30 01:20|
|2026_12_TEN_JAX|Nov29 21:05|Nov29 18:00|
|2026_12_NE_LAC|Nov30 01:20|Nov29 21:05|

Primary verification:

- [Browns announcement, November17](https://www.clevelandbrowns.com/news/browns-vs-raiders-flexed-into-sunday-night-football-in-week-12): LV@CLE moved from13:00ET to20:20ET November29.
- [Jaguars announcement, November17](https://www.jaguars.com/news/jacksonville-jaguars-tennessee-titans-game-on-nov-29-to-move-to-1-p-m-kickoff): TEN@JAX moved to13:00ET November29.
- [Patriots preview, November24](https://www.patriots.com/news/game-preview-patriots-at-chargers-nfl-week-12): NE@LAC at16:05ET November29.

The league media PDF/HTML paths could not be fully read here (gateway/certificate
errors); no certificate bypass was used. The three independently read official
club pages support the corrected times. Older preseason schedule announcements
can still show the original times and should not override these later sources.

## Change and validation

Change only those three `kickoff` fields. Keep all272rows, stable IDs, season,
week, teams and status; the other269entries are unchanged. The existing sync can
upsert those exact stable IDs. Its strict natural-key matching remains intact:
this does not authorize a fuzzy identity join for another legacy row.

The existing game-card test file adds two offline checks using the versioned
schedule: each game remains upcoming immediately before its reviewed start and
closes immediately after; fresh synthetic quotes bearing the old kickoff cannot
become picks for the corrected game. Both checks fail on the previous schedule.
The13game-card checks and8existing schedule-sync checks pass locally. PR CI
explicitly runs both suites; the prior focused workflow did not exercise them.
The two new regressions live in the existing game-card test file. Data audit
confirms exactly three changed schedule fields.

Do not retime captured quotes, reference snapshots, private observations,
checkpoint receipts or the frozen model/journal to make them join. Recheck exact
current eligible-book offers and event identity after source correction.
This change creates no fair probability, EV, entry, bet or strategy validation.

## Production acceptance remains pending

Source publication/green CI alone does not correct the deployed phone feed.
After reviewed integration, verify actual game rows and the phone route at the
three revised times, unique event identities, preserved terminal status and
rejection of old-time quote rows. Review existing checkpoint windows explicitly;
do not backfill successful captures or move historical decision timestamps.

The00:47UTC snapshot contained23NFL and12NBA upcoming feed entries with zero
fresh picks. Earlier November28 NBA preparation packets were unpriced; by this
later review some games had started. They cannot be promoted as fresh pregame
cards. No current priced card was invalidated by this discovery.

Existing scheduled collector evidence:
[run46192049670](https://github.com/Chukwurach2/ev-betting/actions/runs/46192049670),
job141124842900, main3cf60a2, createdNovember28 21:31:48UTC.
The schedule step upserted272games; the collector then reported0captured,
1failed,1request and2credits budgeted, despite green workflow completion.
No failure cause or remaining quota balance is established by that aggregate.
Do not infer authentication rejection, successful quote capture or remaining
credits from it. No additional collector dispatch, quota request, account change,
direct database write, manual deployment, main merge or statistical experiment
was performed for this correction. Track release acceptance in [issue61](https://github.com/Chukwurach2/ev-betting/issues/61).


## Follow-up: retained failure phase and conservative attempt accounting

A read-only inspection of existing checkpoint metadata on November29 confirms
the T−24 TEN@JAX record startedNovember28 21:32:49.016UTC and ended21:32:49.185UTC,
statusfailed, zero quote rows. A server-side equality check confirms its safe
stored reason is exactly `Provider event did not match exact matchup and kickoff`.
Only whitelisted classifications/booleans were returned; no raw provider error,
credential, subscriber quote table, account record or connection value was read.

At the same inspection, the three exact stable game IDs in `public.games`
still retained the superseded times in the table above. This is direct evidence
that the proposed source correction has not yet reached those game rows.

In the inspected deployed source, `find_provider_event` requires exact teams
and kickoff. The worker raises that reason when candidate count is not one,
before `fetch_event_odds`. The retained failure therefore identifies the
matching phase; it is not evidence of a new authentication rejection.

However, the original free-events response/candidate count was not retained in
this review. A stale kickoff would reject an event carrying the official revised
start, but absent or duplicated provider events can fail at the same guard.
The stale schedule is a plausible mechanism, not a uniquely proven cause.
The correction must still be followed by new authorized capture evidence.

`checkpoints.collect` increments its conservative `used` counter before
calling the fetch callback and reports `requests=used` and
`credits_budgeted=used*cost_per_request`. Hence the prior aggregate of1request
and2credits budgeted counts a reserved attempt, not a billing receipt. This
particular retained matching failure precedes the odds call in that callback.
Do not infer2actual paid credits, a quota refund, an increased remaining balance
or successful quotes. No paid provider request or new free-events preflight
was made during this follow-up.

This read-only diagnosis supersedes the earlier unknown **failure phase**,
while actual provider-event coverage, remaining quota and post-correction
production capture remain unverified. It does not authorize retries, change
missed/failed historical checkpoints, or promote any card. Both public phone
feeds had zero fresh entries in the03:00UTC snapshots; NBA schedule review
continues separately.
