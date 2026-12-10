# NBA/NHL historical price source audit — 2026-11-28

Two public samples add potentially useful per-book price metadata, but neither
currently clears the registered T−60 evaluation or prospective performance gates.
This is a metadata audit, not a statistical experiment. No CSV/Parquet rows were
acquired, no new subgroup was evaluated, and no strategy was promoted.

## Sources and immutable evidence

The publisher is minmaxxxer. Both README front matter and repository metadata
label the samples CC BY4.0. This is the publisher's license assertion, not an
independent verification of the upstream feed's collection or redistribution
permissions. Do not use the linked commercial scraper, buy an export, or infer
permission to automate the upstream sportsbook from this label.

| Sample | Pinned README | README SHA256 |
|---|---|---|
| Opening/closing game lines | [c4d69301](https://huggingface.co/datasets/minmaxxxer/pinnacle-closing-lines-nba-nhl/raw/c4d69301f3a65c197c2837b65f93c003abaa4452/README.md) | `676501e9ffd5d1d8b1c2c4afd7c24f190b5cd960cd5d69348a43c45b633c53fe` |
| Player props/results | [4e6303ff](https://huggingface.co/datasets/minmaxxxer/pinnacle-player-props-results-nba-nhl/raw/4e6303ff614d49656ee110f8e73271aa5d52a799/README.md) | `81aac2c307f3f2775f3f7a3e1c4223a824ac036389d3037bdad64cf8f3399f57` |

Pinned and mutable README bytes matched at review: 4,557 and 3,557 bytes
respectively. These hashes fingerprint documentation only, not dataset rows.
README aggregate outcome/movement claims were visible and remain unverified;
future work must disclose that prior exposure rather than call the samples
completely outcome-blind.

## What the metadata supports

The game sample advertises 121 NBA/NHL games for October24–31,2026. It lists
paired decimal prices, proportional no-vig probabilities, line-specific open/close
times and maximum stakes. Its first observation may follow the actual market
opening; its close is the last recorded price before scheduled start. Results
are absent. [Source](https://huggingface.co/datasets/minmaxxxer/pinnacle-closing-lines-nba-nhl/raw/c4d69301f3a65c197c2837b65f93c003abaa4452/README.md)

The prop sample advertises 5,487 graded observations in the same interval,
with opening/closing lines, paired prices, timestamps, limits and closing-line
results. The publisher explicitly omits nonparticipants and ungraded props.
Those exclusions prevent treating the file as a complete prospective decision
population. [Source](https://huggingface.co/datasets/minmaxxxer/pinnacle-player-props-results-nba-nhl/raw/4e6303ff614d49656ee110f8e73271aa5d52a799/README.md)

## Admission decisions

| Research requirement | Decision from metadata |
|---|---|
| Exact T−60 market state | Not supplied by two endpoints; an earlier opening plus a later close cannot reveal intervening price changes. |
| Quote freshness | Recording cadence and price-change time do not establish the last successful observation at a decision time. Require capture/last-seen times and suspension status. |
| Line-compatible CLV | Compare identical selection, line, period and rules. A moved main total/spread requires an explicit repricing model; subtracting its old and new prices is invalid. |
| Independent fair value | One operator's de-vigged pair is provider-derived, not independent validation. Do not count derived probabilities as another book. |
| Historical execution | A displayed reference limit is not accepted size, account eligibility or an executable price elsewhere. No venue-price transfer. |
| Full prospective prop cohort | Missing void/ungraded denominators and rule-specific settlement prevent unconditional hit-rate, ROI or missing-at-random assumptions. |
| Statistical confirmation | One calendar week cannot provide the registered four-week dependence evaluation or independent-season replication. Thousands of correlated props are not thousands of independent games. |
| Timing/identity join | Require canonical league/game/player identities, actual starts, exact contracts and publication-time availability before joining any results. |

A separately registered descriptive price-consistency audit might eventually be
possible after permission/provenance review; it would not validate a mechanism or
supply missing T−60 history. Do not acquire rows simply to search profitable
subgroups in this short, selected sample.

Next acquisition target remains an authorized complete decision-time export:
capture and last-seen times, all offered/suspended/ungraded/void records, exact
contracts/rules, canonical IDs, independently sourced results and source rights.
The new samples do not unblock goalie-confirmation or injury/minutes histories.
No paid access, provider quota, account changes, model changes or phone publication
were used for this audit. Existing failed experiments and paper outcomes remain
unchanged.
