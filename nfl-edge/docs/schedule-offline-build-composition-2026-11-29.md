# Combined schedule and offline-build release candidate

On2026-11-29 the reviewed PR63 offline-build branch was integrated into PR62's schedule correction branch. This combines two required release conditions without changing production or consuming provider credits.

Parents: PR62 `c6c41606c3639636f74be48cb289c009afe3ee1a` and PR63 `4ba8c5d81b05b49b20cb86a3f19d5f0396f7f21f`. The merge retains both original histories. The only combined-file resolution is the PR workflow: both explicit offline-build checks and schedule/phone timing checks run once. Build implementation, build tests, original build rationale, three schedule corrections and timing tests retain their reviewed content. Frozen models, journal, runtime quote routes, collectors and quota policy do not change.

Why combine: deploying a schedule-only correction from the old builder could run its production-only provider verification outside the collector quota guard. The integrated builder performs zero provider requests in every environment and emits an explicitly unverified coverage receipt. It still copies the corrected schedule into static output. A build receipt is never fresh odds evidence.

Local combined validation:18Node checks (13game-card,2actual-build,3provider fixtures) and8Python schedule checks passed. The real build was executed in isolated fixture directories with placeholder credentials and a fetch guard across six environments. No actual provider request occurred. All five local schedule/card source and test files were compared with the exact PR62 remote head before publication.

Reproduction from nfl-edge:

```sh
node --test tests/game-cards.test.mjs tests/build-environment.test.mjs tests/provider.test.mjs
python3 -m unittest tests.test_sync_schedule -v
```

The workflow additionally retains existing checkpoint/quota/migration/health checks. Exact merged-head CI must pass before release. This commit is a tested PR candidate, not a production deployment or database schedule repair. PR63 remains retained as the original focused change; its code is also present in PR62 after integration.

Release verification still requires the deployed source/READY evidence and a read of all three game starts after the ordinary schedule sync. No manual collection or permission-blocked database write was performed. A green workflow alone cannot prove prices captured, exact-match repair or phone coverage. The earlier failed collection remains a pre-odds identity failure, with unknown actual billing and unknown remaining quota.

See [schedule evidence](nfl-week12-flex-correction-2026-11-29.md) and [offline-build evidence](offline-application-builds-2026-11-29.md). Private integration receipts remain in ignored runs/release-composition-2026-11-29/.
