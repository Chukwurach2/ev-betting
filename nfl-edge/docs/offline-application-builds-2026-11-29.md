# Offline application builds — 2026-11-29

A production build previously called `verifyOdds` when an odds key was
configured. That helper makes a free events request and can then make one paid
Q1-total request. Its events response headers are not used as a reserve gate
before that paid request. This path is separate from the scheduled NFL
collector's free-plan quota checks.

This is a source-code finding, not a claim about actual historical billing,
remaining credits or credential validity. No provider endpoint was called to
demonstrate it. The production build path was exercised behind a test fetch
guard using a placeholder key and synthetic static assets.

## Change

Every build is offline, including production. Remove the provider-helper import
and call from `ops/build.mjs`; write an explicitly unverified
`dist/odds-check.json` receipt with maximum_paid_requests0,
quotes_verifiedfalse and automatic_picksfalse. Record generation time without
inventing a quote observation/check time, event or paired prices.

Static application assets, the versioned schedule and the frozen model report
continue to be copied as before. The existing Research display already handles
an unverified receipt through status/reason rather than its verified-event
branch. Public/private game-card routes, runtime quote tables, user journal,
collector schedule and research/model thresholds are unchanged.

`verify-odds.mjs` remains an unused diagnostic library; this change introduces
no replacement automatic polling or new paid execution path. Any separately
authorized collection still needs its own quota, identity, source-age, venue
and contract checks. Building/releasing code does not refresh stored odds.

## Behavioral verification

Replace the old expression-only production test, whose expected behavior was
to invoke the provider helper, with two tests that execute the actual build
script in isolated temporary directories. The child receives no user
environment/credentials; its key is an explicit test placeholder.

A preload guard records fetch attempts without recording URLs and throws
before network access. Production, preview, development, missing, custom and
mixed-case environment values must all make zero fetch attempts. Static index
and schedule bytes must survive copying; the receipt must remain unverified,
carry no event/price/check timestamp and expose no placeholder key.

Both new checks fail against the prior production build source. All five
build/provider tests pass locally; the existing provider tests use injected
fixtures only. PR CI explicitly runs these suites. No real provider credits
were consumed.

## Release review

This removes an incidental credit-spending path from future releases once
integrated. It is an isolated proposal against current main; no production
deployment or setting was changed. Review this before releasing
[PR62's kickoff correction](https://github.com/Chukwurach2/ev-betting/pull/62)
so that release cannot trigger the older automatic build-time odds check.
The CI additions are placed separately from PR62's schedule/card step.

A ready preview or green checks do not establish production integration or
corrected game rows. The schedule correction still needs actual game/feed
verification after integration. No collector dispatch or direct database write
is part of this work. Odds API credits consumed by this work:0.
