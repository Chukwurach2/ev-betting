# Retry incomplete checkpoint quote materialization

The Python fallback at main3cf60a2 excludes a captured checkpoint whenever any normalized row exists for its checkpoint key. On an installation without successful trigger fanout, an interrupted autocommit fallback can therefore leave later quotes skipped on retry. The offline partial-save reproduction remains valid; it does not establish a current production gap.

## Trigger compatibility correction

A December4 read-only database audit found an existing `nfl_edge_quotes_fanout` trigger on captured checkpoint inserts/status-or-quotes updates. Its `nfl_edge_fanout_quotes()` function creates normalized rows before the Python fallback and uses a different hash field order:

- Trigger: checkpoint, provider event, book, market, selection, line text, source time.
- Historical Python fallback: checkpoint, provider event, market, selection, line, book, source time.

The earlier PR head c7eba2ee33e015df96977bdef7e0ba984e1c214d recognized only the historical Python order. It would attempt a second ID for an already trigger-written quote. That version is superseded. Four of five added compatibility cases fail on that head.

The revised query returns each payload's trigger-compatible ID in array order, computed from PostgreSQL jsonb text. This preserves numeric scale that a Python float can lose (for example,44.50). The fallback recognizes either that ID or the historical Python ID. It inserts only missing quotes using the trigger-compatible ID, adds successful IDs to its in-memory set and fails closed on absent/misaligned identity arrays. No existing IDs or source timestamps are rewritten. Sport-specific table routing and ON CONFLICT protection remain. Read-only metadata also confirmed that the college checkpoint trigger uses the same field order; this is not a college data-completeness or live-recovery test.

## Current read-only evidence

At the December4 audit,345captured NFL checkpoints contained8,536payload quotes and8,536normalized rows. Every checkpoint had equal nonzero counts. More strongly, all8,536distinct trigger-format IDs matched normalized rows under the same checkpoint; none were missing. An aggregate wrapper around the exact revised SELECT also returned zero identity-array mismatches and zero missing trigger-ID attempts. Initial Python-order comparison matched none because it was the wrong hash scheme; counts alone were not treated as identity proof.

The existing trigger explains why a zero Python-materialization counter can coexist with stored rows. This evidence does not certify an earlier run's precise timing or prove the full cause of absent fresh phone cards. It establishes no present partial fanout among the captured checkpoints inspected. The revised recovery path remains useful for partial/mixed historical fallback rows.

Latest inspected NFL scheduled run [47306878718](https://github.com/Chukwurach2/ev-betting/actions/runs/47306878718), main3cf60a2, logged09:29:45ZDecember4:1capture/3missed/1duplicate/9deferred/0failed,1request/2creditsbudgeted; Python materialization0checkpoints/0attempts. A later read found its16payload/16normalized rows, source09:28:57–09:29:42Z. These are historical by the audit, not current picks. Remaining quota and actual billing are not established by the budget counter. No new capture was dispatched.

## Validation and boundaries

Twelve offline materializer cases now cover interrupted/initial saves, complete checkpoints, unrelated IDs, duplicate payloads, empty payloads, college isolation, trigger/legacy/mixed identities, preserved numeric text and incomplete identity rejection. All107focused Python checks pass locally. An older empty-checkpoint fixture was updated for the new selected column; an initial broad local invocation also named two nonexistent test modules, then the actual CI command was run successfully. No production fallback hides absent query fields. CI explicitly runs the new module.

The query reads all captured payloads and identity lists, including complete history, and now computes the trigger-compatible IDs there. Added history-read/hash cost and large-history batching remain unbenchmarked. These are not live recovery, performance or INSERT integration tests. Private audit/query/test receipts are retained in `runs/materialization-read-audit-2026-12-04T1747/`; raw quote payloads are not published.

The branch stays stacked on PR62's offline-build/schedule safeguards. No database write, backfill, trigger change, manual provider request, quota increase, model/journal change, statistical experiment, main merge or deployment. Pending release approval for PR62 does not cover this PR. Legacy-preview provider usage is not established. Stale historical quotes remain subject to existing freshness gates.
