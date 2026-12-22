# Compatibility and migration

The [Python baseline](../tests/fixtures/public.json) covers the package exports, constructors, public methods and properties, including parameter kinds and defaults. The [JSON Schema baseline](../tests/fixtures/wire-v1.json) describes structural constraints for the eight [wire records](contracts.md). Use the codec for semantic validation such as matching effects and reservations. Diagnostic and CLI JSON are separate formats with their own version and fixture tests. Private helpers and experimental adapters are outside the stable root API.

Preserve existing calls, defaults, units and meanings within a major version, including the current 0.x line. Add optional keyword arguments with compatible defaults. Review every baseline change alongside its diff and migration tests. Announce deprecations in release notes and documentation with a replacement and emit DeprecationWarning on use for at least two minor releases before removal in a new major version. Security or correctness fixes can disable unsafe behavior immediately with a documented fallback. A strict v1 reader rejects additional fields. Use a new schema version for shape or meaning changes, ship an explicit reader or converter first and preserve old fixtures. Never reinterpret unknown evidence.

## Moving existing code

Keep the original session. The default observe mode counts scopes. Migrate phase1 callers to an explicit read-only recommendation when advice is wanted. The phase3 selector enables an explicitly requested [offline shadow experiment](prediction.md). Automatic historical decisions remain unavailable. Requesting apply cannot enable writes. For an invalid mode use observe, recommend, apply or adaptive.

```pycon
>>> from sparko import Sparko
>>> session = object()
>>> with Sparko.enable(session, advanced_policy="phase1") as old:
...     assert old.config.mode == "observe"
>>> with Sparko.enable(session, mode="recommend", policy="balanced") as current:
...     assert current.report().decision.action.value == "skip"
>>> with Sparko.enable(session, mode="adaptive", advanced_policy="phase3") as legacy:
...     assert "historical policy unavailable" in legacy.report().degraded
...     assert not legacy.report().mutation_enabled

```

For a cancelled cell let the context managers unwind, then start a fresh handle on the same session. Do not stop the session or clear shared caches. For CLI failures check the indicated command help and use a readable local file. Keep the original input and retry in a new output file after interruption.
