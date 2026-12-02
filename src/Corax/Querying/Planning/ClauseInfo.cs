using System;
using System.Collections.Generic;
using Corax.Utils.Spatial;
using Sparrow.Json;

namespace Corax.Querying.Planning;

/// <summary>
/// Intermediate representation of a single WHERE predicate, between the RQL AST
/// and the PlanOp[] execution plan.
///
/// Why not reuse the RQL AST directly?
/// - RQL AST exists in the Raven.Server project, not accessible here
/// - The AST is a recursive tree (AND(AND(A,B),C)); ClauseInfo is a flat list suitable for
///   plan emission. Mixed AND/OR trees are flattened into OrGroup/AndGroup sub-lists.
/// - Field names are resolved (alias substitution, id() expansion, quoted-name handling).
/// - Parameter values are resolved from the blittable and stored as native types in the
///   plan's typed arrays (LongValues, DoubleValues, StringValues). PackedParam encodes
///   (type, index), so resolution never reparses strings.
/// - A clause type is classified into a flat enum — downstream code switches on one value
///   instead of pattern-matching AST node types and method names.
/// - Planning annotations (Cardinality, IsExact, BoostFactor, IsNegated) are attached per
///   clause for operand reordering, dispatch classification, and entry-scan eligibility.
/// </summary>
public sealed class ClauseInfo
{
    public string FieldName { get; init; }

    /// <summary>Pre-resolved dynamic-index field name variant (e.g. <c>exact(Name)</c> or <c>search(Name)</c>). </summary>
    public string ResolvedFieldName { get; set; }

    public ClauseType ClauseType { get; init; }

    public bool MinExclusive { get; init; }

    public bool MaxExclusive { get; init; }

    public BetweenFold Fold { get; init; }

    /// <summary>The two comparisons of a Between taken apart, kept so their range calibration persists across executions.</summary>
    public ClauseInfo Unfolded;

    public bool IsNegated { get; set; }

    public bool IsExact { get; set; }

    public Constants.Search.Operator SearchOperator { get; init; }

    public SpatialRelation SpatialMethodType { get; init; }

    public VectorSourceKind VectorMethod { get; init; }

    /// <summary>
    /// For a dynamic index, the *source* document field behind a vector.search (e.g. "Name" for
    /// vector.search(embedding.text(Name, ai.task(...)), $q)), which is what highlight() names.
    /// Equal to FieldName on a static index. Resolved at parse time, alongside FieldName.
    /// </summary>
    public string VectorSourceFieldName { get; init; }

    /// <summary>Set for any negated clause appearing in an OR chain.
    /// Example: `WHERE Name != 'a' OR Age = 25` or `WHERE NOT exists(Tags) OR Score &gt; 10`.
    /// IL emitter builds the complement at execution time via FillAllEntries + AndNot(positive form.
    /// Boost is intentionally ignored on such clauses (matches Lucene — there is no match to score).</summary>
    public bool IsOrChainNotEquals { get; set; }

    /// <summary>The ORDER BY slot this equality pins to a single value, -1 when none.</summary>
    public int PinnedSortSlot { get; set; } = -1;

    public List<ClauseInfo> SubClauses { get; init; }

    /// <summary>Parameter bindings indexed by <see cref="BindingIndex"/> constants.</summary>
    public ParameterBinding[] Bindings { get; set; }

    /// <summary>The factor of the boost() this clause is wrapped in, null when it is not boosted.
    /// exec.BoostFactor is resolved from it per-execution.</summary>
    public ParameterBinding BoostBinding { get; set; }

    /// <summary>True if the boost() of this clause contributes to the score. Only a scored plan computes scores,
    /// in an unscored one the clause is planned as if it was not boosted.</summary>
    public bool HasBoost { get; set; }

    /// <summary>The boost() reaches this clause through an OR group, so it boosts the group rather than the clause itself.</summary>
    public bool IsBoostedThroughOr { get; set; }

    /// <summary>An AND group or ALL IN under an OR of a scored plan, which scores only the documents it matched.
    /// Its saved result is <c>CompiledQueryMatch.ScoringGroups</c>[n] where n is its position among the scoring groups in the
    /// depth-first order of the executions, so a cached plan stays valid whatever order the executions are sorted in.</summary>
    public bool IsScoringGroup { get; set; }

    /// <summary>Optional WHEN condition delegate, called with the query's BlittableJsonReaderObject parameters; returns false to eliminate the clause.</summary>
    public Func<BlittableJsonReaderObject, bool> WhenCondition { get; set; }

    /// <summary>Shared by every CompiledPlan derived from this template and by every concurrent execution of them. Help steer range estimations over time.</summary>
    public readonly InflationEwma RangeEstimateCalibration = new();
}

/// <summary>How a Between was written: by hand (None), or as two comparisons the query metadata folded, the two sides of
/// one <c>and</c> (Siblings) or apart in an <c>and</c> chain (Apart).</summary>
public enum BetweenFold : byte
{
    None,
    Siblings,
    Apart
}
