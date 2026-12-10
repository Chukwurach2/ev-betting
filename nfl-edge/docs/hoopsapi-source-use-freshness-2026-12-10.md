# HoopsAPI access and timestamp semantics: December 10 metadata audit

Public documentation was inspected on December 10, 2026. No account, API key, market-data request, subscription, export, match rows or experiment was created. This audit narrows the agenda's previously unverified source lead; advertised coverage is not a tested dataset.

## Access and source-use boundary

The [terms](https://hoopsapi.com/legal/terms), labeled April 13, 2026, require an account and prohibit raw-data resale/redistribution/sublicensing and competing odds aggregation. They grant limited use for the subscriber's own purposes and disclaim timeliness/completeness. That does not establish permission to populate our public multi-book phone feed. Private original analysis and any publication need a distinct source-use assessment; a free account would not itself resolve those restrictions. No registration or credential collection was attempted.

The [pricing page](https://hoopsapi.com/pricing) advertises ten daily free requests. Full history and bulk downloads require the Data plan. The [historical feature description](https://hoopsapi.com/features/historical-odds-api) says archived closing prices are included on every plan; its change history records first-seen movements at ten-minute checks. These are provider claims, not verified NBA season completeness, exact execution prices, licensed redistribution rights or independent benchmark evidence. No paid evaluation is authorized.

## Timestamp contract

The linked [OpenAPI 0.2.0 schema](https://hoopsapi.com/openapi.json) distinguishes:
- Game updated_at: last change to any price for that game.
- ProviderOdds.captured_at: last successful scrape of that bookmaker.
- ProviderResponse.last_update/status: provider freshness, with stale defined after thirty minutes.
- PriceChange.at: timestamp in the changes-only history; the feature page explains first-seen semantics.

Consequences for a future adapter are original inferences from those definitions:

1. A recent game-wide change cannot refresh another book, line or period. It must not replace an exact offered/reference observation time.
2. A bookmaker scrape timestamp is useful provenance but does not alone certify that a particular alternate line was present, open and executable in that scrape.
3. Provider status ok cannot satisfy our fifteen-minute quote-age gate; its advertised thirty-minute threshold is looser.
4. First-seen change times do not independently establish the preceding true change time, continuous availability, suspension history or outage-free persistence until a T−60 decision. Do not fill gaps by assuming an unchanged price was continuously available.
5. A closing-only archive is a labeled descriptive benchmark. It does not recreate the registered earlier decision-time feature/offer bundle.

The [API reference](https://hoopsapi.com/docs) describes full-game periods as including overtime, spread signs relative to the home team, and a main-line choice based on price balance. Those conventions still require exact book settlement/void/push review and line-specific matching. Compatibility provider fields and period fields must not count the same bookmaker twice.

## Decision

Keep this source proposed/unconnected for priced evaluation. An appropriate future audit would need authorized access/use, a bounded immutable export, league/date and omission checks, exact event/period/line identity, field-level observation provenance, suspension/gap semantics, per-book rules and reference composition. Neither marketed discrepancies nor multiple API wrappers establish independent fair value.

This metadata work consumes no statistical-experiment slot. Existing failed NBA/NHL mechanisms remain failed; no new cutoff search, model promotion, quoted opportunity or paper performance claim follows. It does not bypass pending EVSharps/FanDuel browser restrictions or resolve the phone owner-read/release approvals.
