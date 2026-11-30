# Existing workflow verdict review — November30,2026

Read actual job logs rather than using green workflow badges as capture or strategy evidence.

## Existing challenger retrain

Scheduled [run46501980269](https://github.com/Chukwurach2/ev-betting/actions/runs/46501980269), job142142119628, completed at main`3cf60a23081b2bd07a8de6fb52877f8e8e89103b`. Its20:03:46Z log reports the following rounded aggregate metrics:

| Endpoint | N | Log loss | Logged baseline | Brier | Logged baseline |
|---|---:|---:|---:|---:|---:|
| Win |854|0.6466|0.6864|0.2261|0.2466|
| Spread |826|0.7287|0.6931|0.2657|0.2500|
| Total |854|0.7406|0.6931|0.2712|0.2500|

The workflow explicitly emitted `gate promoted=False`: spread and total failed their logged closing-line comparison. Twenty workflow tests passed. The win metric alone does not override the combined gate, establish executable value or validate NBA probabilities. This review did not independently audit the data split, effective feature times, calibration, dependence or baseline construction. These are the existing pipeline’s reported metrics, not a new independent replication, prospective cohort, bankroll result or newly registered experiment. No model promotion was performed by this review.

## Repeated stale-core health failure

[Health run46498920439](https://github.com/Chukwurach2/ev-betting/actions/runs/46498920439), job142131236957, checked19:47:12Z. It reported collector/picks stale at31,374/31,373seconds; schedule sync and settlement were okay. The existing150minute core-age condition explains the failed workflow. This repeats the known stale-core problem and does not establish credential rejection, a provider outage or new quota usage. No rerun, threshold relaxation or operational metadata write was attempted.

Independent public feeds at21:26:17Z returned11NBA/15NFL upcoming rows and zero fresh entries. Official schedules were separately checked. An18:45Z injury source or a20:03Z training result is not a fresh offered price. No per-game fair probability or pick was inferred from these workflow results.

Private `runs/workflow-verdict-2026-11-30T2126/` retains selected nonsecret log evidence and feed receipts; raw logs/credentials are not published. Historical paper records, frozen-model promotion boundaries and the isolated journal are preserved. No new provider odds request, database write, private publication, deployment or statistical-experiment slot was consumed. Pending release/access approvals remain unchanged.
