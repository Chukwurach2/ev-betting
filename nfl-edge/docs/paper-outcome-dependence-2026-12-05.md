# Descriptive dependence audit of the paper cohort

Reviewed December 5, 2026 at 08:36 UTC. This audit describes existing observations; it is not a new statistical experiment or a strategy test.

The complete unchanged ledger was recomputed with evaluator commit `1e024d216af52851c25daaa62ce968efdc28cb66` and the retained December 2 result/contract evidence. All 422 earliest-entry row objects and the overall result matched the December 4 baseline exactly. No grade, rule association, observation or profit changed.

## Outcome dependence

The 127 graded contract/book entries belong to **56 event clusters**, defined by sport, stored event ID and kickoff. NBA contributes 119 entries across 49 clusters; NFL contributes eight across seven.

| Graded entries in one event | Events |
| --- | ---: |
| 1 | 25 |
| 2 | 10 |
| 3 | 7 |
| 4 | 10 |
| 5 | 3 |
| 6 | 1 |

Thus 102 of 127 graded entries occur in 31 events with multiple graded entries. Removing the book dimension leaves 120 selection/line contract groups: seven additional book entries repeat an already represented exact selection and line. This does not make the other contracts independent: opposing selections, adjacent lines and shared references can still depend on the same outcome.

The inverse concentration of event entry weights, `127² / sum(event_size²)`, is 40.4236. This is a weighting-concentration description, **not an estimated effective statistical sample size**. Even different events may depend on recurring teams, shared information or calendar weeks.

These counts rule out interpreting 127 graded entries as 127 independent trials. No independent-binomial interval, bootstrap, revised betting rule, cutoff search, new ROI claim or promotion was introduced. Graded-only evidence also excludes 295 unresolved entries; resolution is not assumed missing at random. The existing hypothetical return is not wager P&L or validated profitability.

## Reproduction and checks

Private artifacts: `runs/dependence-audit-2026-12-05T0441/performance.json` and `audit.json`. Directory time is a task label; actual computation finished at 08:36 UTC. The vanished temporary evaluator directory was restored from the four public evaluator/dependency files at the stated commit. The older dirty local implementation was not used.

Checks reconciled all 127 rows to the histogram, all 56 clusters to its event count, both sport totals, and complete row/overall equality to the prior report. Ledger SHA256 remains `6f5575ae9d1df7271a78ebf915b9df1b7dc2df806980d2852d3c1a0a9087be62`. The ledger and retained evidence were read-only. No provider quota, subscriber data publication, deployment, private-account read or new experiment.
