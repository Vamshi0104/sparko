# Scope lifecycle

The following table describes ordinary tracking. For explicit candidate advice see [managed scopes](managed.md).

Use `Sparko.enable(existing_session)` to create a local handle. Each call creates fresh counters, including duplicate calls and reruns in the same notebook. Handles share neither settings nor cleanup responsibilities. The caller owns the session. Supplying None fails. No Spark discovery, configuration changes or jobs occur.

| Mode | Request | Current result |
|---|---|---|
| observe (default) | Metrics only | Local entered, active and failed scope counts |
| recommend | Read-only guidance | SKIP with an explicit evidence gap |
| apply | Explicit mutation request | SKIP with writes disabled |
| adaptive | Historical guidance | SKIP with history unavailable. Only allow_mutation=True requests separate consent. |

The immutable config accepts conservative, balanced (default) or aggressive policy. advanced_policy accepts phase1 (deterministic default) or phase3 (explicit offline shadow evaluation only). Neither selects permissions. Unrecognized options fail before tracking. Consult snapshot.degraded and snapshot.mutation_enabled for actual availability.

Enter a handle at most once. Any number of nested or concurrent track scopes can use it. Each yields the identical caller object. A positive expected_uses hint is a forecast. Names and hints are validated and discarded. The handle never holds frames or the session. An unentered track context holds its arguments until used or discarded.

A failure increments each scope it escapes and propagates unchanged. close and disable are equivalent and repeatable. They stop new entries immediately. Already active scopes finish naturally and update counts on exit. Context exit closes the handle even on error. report remains callable after shutdown. Every snapshot is immutable and reflects the counts at its own call time. No background cleanup or global registry is required.
