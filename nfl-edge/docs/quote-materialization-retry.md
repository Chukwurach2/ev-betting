# Retry incomplete checkpoint quote materialization

At main3cf60a2, the collector connection uses autocommit. Materialization excluded a captured checkpoint whenever any normalized quote row already existed for its checkpoint key. A failure after the first insert therefore left later quotes permanently skipped on retries, contrary to the stated retry contract.

The offline reproduction saves one of two fixture quotes, interrupts the second insert, then retries. Parent behavior retains only one quote. The fix reads the exact stored quote IDs for each captured checkpoint and skips only those identities. It updates the in-memory identity set after successful insertion, collapsing repeated payload identities. Existing deterministic IDs, ON CONFLICT protection, original quote timestamps and sport-specific table routing are preserved. Counters now describe checkpoints with attempted missing rows; completed/empty checkpoints report zero attempted work.

Seven offline tests cover partial and initial interruptions, complete checkpoints, unrelated preexisting IDs, duplicate identities, empty payloads and college table isolation. Four fail against the pinned parent; all seven pass after the change. The actual materializer function is compiled from the source AST with an autocommit database test double. These are not live PostgreSQL or production recovery tests. CI explicitly runs the new module alongside existing collector/quota/migration tests.

The query reads captured checkpoint payloads and their stored ID lists, including already complete checkpoints. It avoids repeated insert attempts but adds historical read work; production query cost and large-history batching remain unmeasured. No new API request, scheduler change, quota increase, timestamp relaxation or model/journal change.

This is an independently reproduced recovery defect. It has NOT been shown to cause the December3 zero-materialization summary or absent phone cards. No production database was inspected or changed for this fix. Existing quotes are never rewritten; stale historical rows remain subject to existing freshness gates. The branch is unmerged and no backfill, collector dispatch or deployment was performed.

The full focused collector suite now passes102local cases, including the seven new regressions. The first CI run exposed three older test fixtures without the new selected-ID field; those fixtures were updated to match the real query result, and empty-payload expectations now require zero attempted work. No production fallback was added to conceal missing query fields. Historical failing CI is retained.

The review branch is stacked on PR62's existing offline-build and schedule fixes. Its CI additions retain PR62's explicit offline-build and schedule checks. This does not merge or release either branch; existing PR62 approval does not cover release of this change. Provider usage from any earlier legacy build is not established by these offline tests.
