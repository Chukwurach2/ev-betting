# NHL prior-overtime calibration v1: not supported

The registered exploratory diagnostic did not meet its evidence threshold. The fixed contrast was −4.629594 percentage points, but both uncertainty intervals include zero. This is an inconclusive reused-development result, not evidence of executable profit or a validated betting rule.

## Frozen sequence and reproducibility

Registration: `9b5b00a0d5b557395eb511eddaa3d559407494e1`. Tested implementation committed before group evaluation: `3e44ac9384b861f3d5e2d12065f316a724c3915c`. Ten synthetic checks pass, including prior-only assignment, away-side orientation, exact rest boundaries, full calendar resampling, invalid inputs and feature-only abort without candidate scores. One synthetic same-day fixture initially used different Eastern dates; corrected before any real subgroup evaluation, with no rule change.

Protocol: [registered JSON](../research/protocols/nhl-prior-overtime-calibration-v1.json). Run from the app directory:

```sh
python3 -m unittest research.test_nhl_prior_overtime -v
python3 -m research.nhl_prior_overtime PRIVATE_SOURCE.csv PRIVATE_NEW_REPORT.json
```

The output must not already exist. The evaluator requires the exact registered source bytes/hash and has no downloader or parameter search.

## Fixed population and result

All 1,312 regular games, 32 teams and 82 games per team passed coverage checks; 82 postseason games excluded. Twenty games lacked same-season prior history; 1,082 lacked unique qualifying short rest versus a rested opponent. There were 210 eligible games, with 56 treated across 27 teams and 154 controls over all 28 Eastern calendar weeks. Frozen feature floors passed before candidate finals were read.

| Quantity | Prior overtime | Prior regulation |
|---|---:|---:|
| Eligible games | 56 | 154 |
| Wins | 22 | 71 |
| Home appearances | 15 | 43 |
| Mean closing win probability | 42.765893% | 44.954481% |
| Mean win-minus-probability residual | −3.480179pp | +1.149416pp |
| Brier score | 0.240370118 | 0.241985965 |

Primary contrast: **−4.629594pp**. Fixed four-week circular bootstrap, 20,000 draws, seed 20261129, full 28-week calendar including empty weeks: all 20,000 valid, zero skipped. 95% interval **−16.378236 to +11.841798pp**; 99.5% interval **−19.308779 to +20.459514pp**. The upper 99.5% bound fails the registered below-zero condition. No alternative cutoff, reversed rule, side/team split or season search was run. Feasibility floors do not establish power for a three-point effect; this does not demonstrate absence of an effect.

## Attribution and limits

Source: [publisher NHL2025–26 compilation](https://huggingface.co/datasets/minmaxxxer/nhl-closing-odds-2025-26), pinned revision `fa3ce3a5f3019aaa9f00626a01441a9e96529602`; 335,103 bytes, SHA256 `459588b31cf4dd543f745910b018d42aa6c7ac4cbf53c9b2068e549dcb62b345`. Publisher labels CC BY4.0; upstream rights and compilation are not independently certified. The pinned README explicitly defines overtime as beyond regulation, including shootout, and closing probability/final scoring as overtime inclusive. No new game-row download occurred.

This entire season was previously inspected for homecoming and immediate-rematch work. Registration precedes this subgroup computation but cannot make reused data an untouched holdout. Prior overtime is itself an observed prior outcome. Starts proxy recovery; actual game-end times, player minutes, goalie confirmations and feature publication times are absent. Consensus probabilities share bookmaker inputs and are not an independent executable venue. The 99.5% interval is exploratory and makes no global familywise-control claim across old research families.

Raw source and detailed report remain private in ignored runs/. Only original aggregates and implementation are published. No offered-book prices, liquidity, fee-adjusted ROI, CLV, paper fills, model promotion, provider credits or wagers arose from this study. November29 Eastern's substantial experiment slot is consumed. Existing failed studies remain unchanged. Any future confirmation requires a separately registered new season or prospective priced evidence, with a frozen multiple-family correction.
