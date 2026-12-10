# NBA private-card half-point boundary

The supported NBA full-game spread/total scope starts with half-point lines. The private-card validator previously accepted integer and quarter-point lines; complete verification flags could then mark those unsupported contracts observed. A whole-point contract introduces a push state that a binary probability/EV description must not silently ignore.

For NBA FULL_GAME_SPREAD and FULL_GAME_TOTAL, validation now requires a finite representable half-point line. Integer, zero and other fractional lines fail closed before publication or observed presentation. Numeric strings retain the existing contract canonicalization, so 210.50 and 210.5 remain equivalent. NFL validation and separately named market families retain their prior boundaries; no new prop or other market support is introduced.

This is input-contract validation, not a fair-value model, source freshness guarantee, injury check or settlement certification. It does not produce picks or alter existing paper evidence. Whole-point NBA support would require a separately reviewed push-aware probability, EV and settlement contract rather than relaxing this guard.

## Evidence

The new regression uses fully verified synthetic payloads for both full-game families. It rejects whole/zero/quarter-point and unsafe numeric inputs, accepts numeric and string half-points, checks unavailable state, and preserves existing NFL integer-line acceptance. The finite-line test's legacy integer acceptance is explicitly scoped to NFL.

Counterfactual replay against parent dc47725de2821b7f0d2e13f811a8692023c1e333 fails the new regression. The patched isolated closure passes all 29 private-card tests. CI explicitly runs that suite. Existing source-time, reference-age, exact event/selection, suspension, deduplication and verification tests remain present.

No private dataset, ledger append, publisher write, quota use, experiment or deployment. This code remains on unmerged PR56; production behavior is unchanged.
