# Configured semantic fingerprints V2

`await compute_configured_v2_fingerprints(snapshot)` adds configured metric and
cube context to the output/row analyzer. Production callers continue to use v1.

The metric formula is evaluated independently of required dimensions, filters,
and grain declarations. Derived metrics recursively retain each input formula
and contract under the requested context. Context components retain constraints
and captured links that connect provider ancestry to a requested dimension with
the requested role sequence. Formula dimension references accept any role,
matching the planner. Context includes join predicates, typed
defaults, join input values/types, and dimension contracts. Evaluation uses
no planner adapter, selected-path tracing, or synthetic ORM objects.

Intrinsic metric formulas do not depend on downstream readers. Relational reads
from metrics are unsupported, and neither invalid drafts nor legacy readers
change which metric contracts are included in the intrinsic formula graph.

Configured fields, join routes, and derived inputs use the same component graph
and evaluator as intrinsic SQL. A configured field depends on its selected output
and its route from the metric's row provider; each route step retains its
predecessor and both join endpoints. Equal lookup outputs reached through different
foreign keys therefore remain distinct. Derived formula operands refer to the
configured input values for that consumer, including inherited dimensions and
filters, rather than to the standalone formula hashes. Logical names address
components but do not contribute to their semantic hashes.

Derived formula normalization accepts only a single expression without other
query clauses. Unsupported shapes retain the complete query tokens and configured
input dependencies through the conservative fallback, so clauses such as `WHERE`,
`GROUP BY`, and `LIMIT` cannot disappear from the fingerprint.

Role progress is part of route state, so a role-bearing self-link can be resolved
without creating an artificial cycle. Cyclic route evidence returns unknown
through the common evaluator; it is never flattened into an apparently equal
set of dependencies.

This policy accepts extra invalidation. Adding an alternative link with the same
role can change a configured consumer. Unrelated scalar outputs can remain
independent because context does not automatically include the fact provider's
whole-node hash. Unsupported or incomplete evidence retains a whole dependency
or returns unknown, and must never be interpreted as a saved fingerprint.

Required and recommended filter defaults, fixed grain, reaggregation, explicit
required dimensions, cube filters/dimensions, and cube partition declarations
remain semantic. Filter requirements without defaults are validation-only and
excluded, including their declared attributes; their query-time values are not
part of the configured definition. Defaults are resolved within each metric's
branch using the query planner's scope resolver. A derived metric's filters
override matching defaults on its inputs without filtering sibling requests.
Explicit cube filters suppress matching defaults and their requirement attributes.
Conflicting defaults within one metric, invalid filters, and incomplete context
remain unknown; different defaults on sibling metrics are valid.
Presentation metadata, Spark hints, and warning-only recommendations are excluded.
Caller filters can make defaults irrelevant at runtime; the coarse context may
still retain those defaults and report an extra change.

The configured graph is conservative. It provides fewer independence claims
than the previous selected-path candidate. Complex SQL uses the intrinsic
fallback closure. Validation and query planning are unchanged.

Metric/cube demands, dimension-link context, effective filter defaults, and
remaining conservative propagation are documented in the
[`semantic_fingerprints` package README](datajunction_server/semantic_fingerprints/README.md#configured-metrics-and-dimension-context).
