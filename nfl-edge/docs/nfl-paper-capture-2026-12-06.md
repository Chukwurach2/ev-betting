# Scheduled NFL snapshot and delayed paper recording — December 6 UTC

This receipt preserves a historical observation. It does not certify a current pick, accepted offer, independent edge or phone delivery.

## Capture and expiry

Scheduled [run47593250636](https://github.com/Chukwurach2/ev-betting/actions/runs/47593250636), job145904280492, executed main `3cf60a23081b2bd07a8de6fb52877f8e8e89103b`. Its 01:28:58 UTC log reported one capture, ten missed, one duplicate, two deferred, zero failures, one request and two budgeted credits. Remaining quota and actual billing were not established. Python materialization counters were zero; captured checkpoints awaiting materialization were also zero. These counters do not diagnose missing trigger fanout.

A separate stored-feed read generated 01:33:16 UTC returned two exploratory negative-EV watches for one later NFL game, with known offer/reference times spanning 01:26:55–01:28:43 UTC. Both expired at 01:41:55 UTC. The NBA feed had no fresh entries.

The next recorder actually ran at **02:55:29.842 UTC** after host/tool delay. It correctly rejected the expired observations and appended 27 zero-entry coverage records. No fresh observation or rendered phone verification was established. A later source review must not be backdated to 01:33.

## Historical import and complete-cohort audit

A separate import at **07:21:52.042 UTC** retained two historical observations plus 27 snapshot-basis coverage rows. Each imported row explicitly records snapshot-generation-time basis, actual imported_at, prospective=false and phone_render_verified=false. The original late rejection remains intact. The initial import receipt used a coarse subsequent-review time for the late recorder; the performance-audit receipt preserves the precise captured_at above without rewriting the original receipt.

The ledger now contains **1,144 unique records:586 observations and558 coverage records**, SHA256 `36daaebe35d91c35b977a2250bf9848f6dfa5d90f639e54bc300054f76dbb65e`. Its preceding1,088-record prefix remains unchanged.

The full cohort was recomputed at07:22 UTC with PR47 evaluator `1e024d216af52851c25daaa62ce968efdc28cb66` and unchanged retained result/contract evidence:424earliest entries/76event identities;127graded(63wins/64losses);297unresolved(277exact-contract evidence,16identity conflicts,4final-result requirements). All422prior row objects and all grades/profits were unchanged. Hypothetical fixed1u/zero-extra-fee graded-only net remains−5.18042846575852u/ROI−4.0790775321%, not validation or wager P&L.

Private artifacts: `runs/coverage-2026-12-06T0055/`, including the raw snapshots, historical-import.json, reviewed-game-card.json, performance.json and performance-audit.json. The directory is a trigger label, not the actual review time.

The two opposing alternatives are correlated, negative-edge historical watches with a two-entry shortfall. Current offers, account capacity, exact offered rules and team availability remain unverified. No prospective inclusion, private publisher write, new statistical experiment, manual odds request, deployment or strategy promotion.
