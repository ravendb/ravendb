using System;
using System.Collections.Generic;
using System.Threading;
using Corax.Querying.Matches;
using Corax.Querying.Matches.Meta;
using Corax.Querying.Matches.SortingMatches;
using Corax.Querying.Planning;
using Corax.Querying.Primitives;
using Corax.Utils;
using Raven.Client.Exceptions;
using Sparrow.Json;
using IndexSearcher = Corax.Querying.IndexSearcher;

namespace Raven.Server.Documents.Indexes.Persistence.Corax.QueryPlanBuilder;

internal static partial class QueryPlanBuilder
{
    private static (IQueryMatch Exec, IQueryMatch Inner) Instantiate(
        QueryExecution exec,
        OrderMetadata[] orderByFields,
        PlanParameters planParams,
        QueryBuilderParameters builderParameters,
        ResolutionContext walkerCtx,
        bool wantTimings,
        CancellationToken token)
    {
        var compiledPlan = exec.Plan;
        var ctx = new InstantiateContext(compiledPlan, exec, orderByFields, planParams, builderParameters, wantTimings, token);
        if (compiledPlan.Strategy == ExecutionStrategy.NotEvaluated)
            SelectExecutionStrategy(ref ctx);

        ExecutionStrategy? forced = TryGetForcedStrategy(ctx.PlanParams.QueryParameters); // $rvn_corax_strategy - user can force exec strategy
        if (forced is null && Enum.TryParse(ForcedByDatabase(ForceStrategyParameterName), out ExecutionStrategy strategy) && (strategy == ExecutionStrategy.BitmapPipeline || strategy == compiledPlan.Strategy))
            forced = strategy;
        ExecutionStrategy effective = forced ?? compiledPlan.Strategy;

        CoraxSortingStrategy? forcedSort = TryGetForcedSortStrategy(ctx.PlanParams.QueryParameters); //  $rvn_corax_sort - use can force sorting strategy

        switch (effective)
        {
            case ExecutionStrategy.CompoundKeyLookup:
            {
                var innerMatch = ConstructCompoundExact(ref ctx);
                if (innerMatch is null) goto default;
                exec.ActualStrategy = ExecutionStrategy.CompoundKeyLookup;
                return ctx.OrderByFields == null
                    ? (innerMatch, innerMatch)
                    : (ApplyForcedSort(OrderBy(ctx.BuilderParams, innerMatch, ctx.OrderByFields), forcedSort), innerMatch);
            }
            // On the cases rather than in SelectExecutionStrategy: a forced $rvn_corax_strategy skips selection.
            case ExecutionStrategy.CompoundSortedScan when orderByFields != null && compiledPlan.SortElisionDiverged == false: // no order by -> bitmap is more efficient 
            {
                bool cfEffective = CompoundFieldCostEffective(ref ctx, out long cfEntriesToScan, out long cfBitmapCost, out var cfReason);
                exec.StrategyGateReason = forced is not null ? "forced via $rvn_corax_strategy" : cfReason; 
                if (forced is null && cfEffective == false)
                    goto default; // if this isn't expected to benefit us, just use a bitmap query option

                
                // Single-field order (field2): the DirectScan already emits in that order, elide the wrapper and push a page-bounded Take into the scan.
                bool canElideCompoundSort = orderByFields.Length == 1;
                var innerMatch = ConstructCompoundField(ref ctx, walkerCtx, ctx.Exec.CompoundFieldField2Range, cfEntriesToScan, cfBitmapCost, canElideCompoundSort);
                if (innerMatch is null) goto default;
                exec.ActualStrategy = ExecutionStrategy.CompoundSortedScan;
                var outer = canElideCompoundSort
                    ? innerMatch // already in field2 order; DirectScan handles Take itself
                    : OrderBy(builderParameters, innerMatch, orderByFields); // this uses SortingMultiMatch, $rvn_corax_sort is inapplicable
                return (outer, innerMatch);
            }
            case ExecutionStrategy.FieldSortedScan when orderByFields != null && compiledPlan.SortElisionDiverged == false: // no order by -> bitmap is more efficient
            {
                var execs = exec.Executions;
                bool isFullScan = execs is not { Count: > 0 };
                // the strategy is cached with the plan, but what the sort field's tree covers changes with indexing
                if (forced is null && isFullScan && orderByFields[0].MayHaveMissingEntries)
                {
                    exec.StrategyGateReason = "the sort field's value tree may not reach every document (a direct scan could drop some)";
                    goto default;
                }
                // the two-key walk puts a document into the group of the first value it meets, not where the bitmap sorts it
                if (forced is null && isFullScan && orderByFields.Length == 2 && ctx.PlanParams.IndexSearcher.HasMultipleTermsInField(orderByFields[0].Field))
                {
                    exec.StrategyGateReason = "the first sort field holds multiple values per document, so a two-key walk can't place a document by them";
                    goto default;
                }
                string directScanReason = forced is not null ? "forced via $rvn_corax_strategy" : null;
                bool directScanEffective = forced is not null || DirectScanCostEffective(ref ctx, walkerCtx, isFullScan, out directScanReason);
                exec.StrategyGateReason = directScanReason;
                if (directScanEffective)
                {
                    bool hasTieBreak = orderByFields.Length == 2;
                    if (ConstructDirectScan(ref ctx, walkerCtx, exec.SortDrivingClause, isFullScan, hasTieBreak, directScanReason) is {} innerMatch)
                    {
                        exec.ActualStrategy = ExecutionStrategy.FieldSortedScan;
                        return (innerMatch, innerMatch);
                    }
                }

                goto default;
            }
            case ExecutionStrategy.BitmapPipeline:
            default: // may either be the selected strategy or a one-off (because of bad parameters preventing a faster strategy)
            {
                exec.ActualStrategy = ExecutionStrategy.BitmapPipeline;
                var innerMatch = InstantiateBitmapPipeline(ctx.Plan, ctx.Exec, ctx.PlanParams, ctx.BuilderParams, walkerCtx, wantTimings, token);
                if (innerMatch is CompiledQueryMatch forcedScanMatch)
                    forcedScanMatch.ForcedEntryScanGate = TryGetForcedEntryScanGate(ctx.PlanParams.QueryParameters); // $rvn_corax_entry_scan
                if (innerMatch is CompiledQueryMatch { ForcedEntryScanGate: QueryPrimitives.EntryScanGateUnset } unforcedMatch && int.TryParse(ForcedByDatabase(ForceEntryScanParameterName), out int gate))
                    unforcedMatch.ForcedEntryScanGate = gate;
                // no ordering or already streams its results in right order — return the match as is.
                if (ctx.OrderByFields == null || ctx.Exec.VectorPostFilterProvidesScoreOrder) 
                    return (innerMatch, innerMatch);
                if (innerMatch is CompiledQueryMatch seekMatch)
                    TrySetSortSeekHint(ctx.Plan, ctx.Exec, walkerCtx, seekMatch);
                return (ApplyForcedSort(OrderBy(ctx.BuilderParams, innerMatch, ctx.OrderByFields), forcedSort), innerMatch);
            }
        }

        // set by RavenDataAttribute; a query that reads its plan stays as it is
        string ForcedByDatabase(string name) => wantTimings ? null : planParams.Index?.DocumentDatabase?.Configuration.GetSetting(name);

        static void SelectExecutionStrategy(ref InstantiateContext ctx)
        {
            ctx.Plan.DecisionTrail = new();
            ctx.Plan.Strategy = ExecutionStrategy.BitmapPipeline; // if nothing else overrides it

            if (ctx.Plan.Template.OptimizationFlags.HasFlag(PlanOptimizationFlags.CompoundExactCandidate))
            {
                if (TryCreateCompoundExactMatch(ref ctx, out ctx.RejectReason))
                {
                    // No trail entry on success: CompoundKeyLookup has no per-execution cost gate, so there is
                    // no decision to record — the chosen strategy is already surfaced via StrategyCandidate.
                    // A rejection IS recorded below: it explains why a structurally-available optimization
                    // did not apply (encoding failed / boosted clause).
                    ctx.Plan.Strategy = ExecutionStrategy.CompoundKeyLookup;
                    return;
                }

                ctx.Plan.DecisionTrail.Record("CompoundKeyLookup", false, ctx.RejectReason ?? "rejected");
            }

            // No ORDER BY: nothing to decide about a sort strategy, so no trail entry — just stop here.
            if (ctx.OrderByFields is null)
                return;

            if (ctx.Plan.Template.OptimizationFlags.HasFlag(PlanOptimizationFlags.DirectScanCandidate))
            {
                if (TryCreateCompoundFieldMatch(ref ctx, out ctx.RejectReason))
                {
                    ctx.Plan.Strategy = ExecutionStrategy.CompoundSortedScan;
                    ctx.Plan.DecisionTrail.Record("CompoundSortedScan", true, "compound tree scan candidate (cost gated per-execution)");
                    return;
                }

                ctx.Plan.DecisionTrail.Record("CompoundSortedScan", false, ctx.RejectReason ?? "rejected");

                if (TryCreateSimpleFieldDirectScan(ref ctx, out ctx.RejectReason))
                {
                    ctx.Plan.Strategy = ExecutionStrategy.FieldSortedScan;
                    ctx.Plan.DecisionTrail.Record("FieldSortedScan", true, "direct tree scan candidate on sort field (cost gated per-execution)");
                    return;
                }

                ctx.Plan.DecisionTrail.Record("FieldSortedScan", false, ctx.RejectReason ?? "rejected");
            }

            ctx.Plan.DecisionTrail.Record("BitmapPipeline", true, "bitmap pipeline with SortingMatch fallback");
        }
        
        static bool CompoundFieldCostEffective(ref InstantiateContext ctx, out long entriesToScan, out long bitmapCost, out string reason)
        {
            entriesToScan = 0;
            bitmapCost = 0;
            reason = null;
            var execs  = ctx.Exec.Executions;
            var drivingExec = ctx.Exec.CompoundFieldDrivingClause;

            if (drivingExec.PackedParamValue.IsNone)
            {
                reason = "no driving value for the compound field";
                return false;
            }

            var indexSearcher = ctx.PlanParams.IndexSearcher;
            var field2Range = ctx.Exec.CompoundFieldField2Range;
            int residualCount = 0;
            foreach (var exec in execs)
            {
                bitmapCost += exec.GetEffectiveCardinality(indexSearcher);
                if (exec == drivingExec || exec == field2Range)
                    continue;
                residualCount++;
            }

            long drivingCardinality = drivingExec.GetEffectiveCardinality(indexSearcher);

            if (residualCount == 0)
            {
                // No residual filter: compound(f1,f2)is walked in ORDER BY order and emitted directly - best option
                entriesToScan = Math.Min(drivingCardinality, ctx.BuilderParams.Query.PageSize); // for diagnostics only
                reason = "no residual filter — sorted walk is unconditionally cheaper than build-bitmap-then-sort";
                return true;
            }

            // Residual present: read each entry's fields for the residual, may over-scan
            entriesToScan = ComputeNumberOfEntriesQueryLikelyToScan(execs, drivingExec, drivingCardinality, ResolveEffectiveScanPageSize(ctx.BuilderParams), indexSearcher, out long resultsWanted, out double passRate);
            bitmapCost += SurvivorSortCost(EstimateSurvivors(execs, indexSearcher)); // add the bitmap's survivor-sort cost
            string unboundedReason = ctx.WantTimings ? DescribeUnboundedScanTake(ctx.BuilderParams) : null;
            return IsDirectScanCostEffective(entriesToScan, bitmapCost, resultsWanted, passRate, ctx.WantTimings, unboundedReason, out reason);
        }
        
        static bool DirectScanCostEffective(ref InstantiateContext ctx, ResolutionContext walkerCtx, bool isFullScan, out string directScanReason)
        {
            if (isFullScan)
            {
                directScanReason = "no filter — walking the whole index in sort order";
                return true;
            }

            directScanReason = null;

            var execs = ctx.Exec.Executions;
            var drivingExec = ctx.Exec.SortDrivingClause;
            if (drivingExec is null || drivingExec.PackedParamValue.IsNone)
                return false;

            var indexSearcher = ctx.PlanParams.IndexSearcher;

            if (execs.Count <= 1)
            {
                directScanReason = "sorted index walk with no extra filters to apply, sorting is free";
                return true;
            }

            long bitmapCost = 0;
            foreach (var it in execs)
            {
                bitmapCost += it.GetEffectiveCardinality(indexSearcher);
            }

            // The bitmap path decode the posting lists and SORTS the surviving, estimate that cost too
            bitmapCost += SurvivorSortCost(EstimateSurvivors(execs, indexSearcher));

            // Residual present: scan reads scanned entry's fields and over-scans. Estimate the over-scan amount for the costs
            long drivingCard = drivingExec.GetEffectiveCardinality(indexSearcher);
            var entriesToScan = ComputeNumberOfEntriesQueryLikelyToScan(execs, drivingExec, drivingCard, ResolveEffectiveScanPageSize(ctx.BuilderParams), indexSearcher, out long resultsWanted, out double passRate);
            if (ctx.OrderByFields.Length == 2)
                entriesToScan = Math.Max(entriesToScan, TwoKeyWalkChecks(ref ctx, walkerCtx, drivingExec, entriesToScan, resultsWanted));

            string unboundedReason = ctx.WantTimings ? DescribeUnboundedScanTake(ctx.BuilderParams) : null;
            return IsDirectScanCostEffective(entriesToScan, bitmapCost, resultsWanted, passRate, ctx.WantTimings, unboundedReason, out directScanReason);
        }
        
        static long CalculateDirectCost(long entriesToScan)
        {
            return entriesToScan > long.MaxValue / QueryPrimitives.EntryScanCostMultiplier
                ? long.MaxValue // avoid overflow
                : entriesToScan * QueryPrimitives.EntryScanCostMultiplier;
        }

        static bool IsDirectScanCostEffective(long entriesToScan, long bitmapCost, long resultsWanted, double passRate, bool wantTimings, string unboundedReason, out string reason)
        {
            reason = null;
            if (entriesToScan > QueryPrimitives.EntryScanCountThreshold)
            {
                if (wantTimings)
                {
                    reason = $"entries_to_scan({entriesToScan:N0}) > cap({QueryPrimitives.EntryScanCountThreshold:N0}) → bitmap{Derivation()}";
                }
                return false;
            }

            long directCost = CalculateDirectCost(entriesToScan);
            bool effective = directCost < bitmapCost;

            if (wantTimings)
            {
                reason = effective ? FormatScanReason() : FormatBitmapReason();
            }

            return effective;

            string Derivation()
            {
                string unbounded = unboundedReason is null ? null : $", page unbounded: {unboundedReason}";
                return $" [results_wanted={resultsWanted:N0}, pass_rate={passRate:P2}{unbounded}]";
            }

            string FormatScanReason() =>
                $"entries_to_scan({entriesToScan:N0}) × {QueryPrimitives.EntryScanCostMultiplier:N0} = {directCost:N0} < bitmap_cost({bitmapCost:N0}) → scan{Derivation()}";

            string FormatBitmapReason() =>
                $"entries_to_scan({entriesToScan:N0}) × {QueryPrimitives.EntryScanCostMultiplier:N0} = {directCost:N0} >= bitmap_cost({bitmapCost:N0}) → bitmap{Derivation()}";
        }
        
        // Independence (product) estimate of the AND intersection: N * Π(card_i / N), clamped to [0, N]. 
        // Published = true (500K) AND Tag = $tag (10K) ~ 5K survivors. 
        static long EstimateSurvivors(List<ClauseExecution> execs, IndexSearcher indexSearcher)
        {
            double n = indexSearcher.NumberOfEntries;
            if (n <= 0)
                return 0;

            double survivors = n;
            foreach (var it in execs)
                survivors *= it.GetEffectiveCardinality(indexSearcher) / n;

            return (long)Math.Clamp(survivors, 0, n);
        }

        static long SurvivorSortCost(long survivors)
            => survivors > long.MaxValue / QueryPrimitives.EntryScanSurvivorSortFactor
                ? long.MaxValue // avoid overflow
                : survivors * QueryPrimitives.EntryScanSurvivorSortFactor;

        static long  ComputeNumberOfEntriesQueryLikelyToScan(List<ClauseExecution> execs,
            ClauseExecution drivingClause, long drivingCard, long pageSize, IndexSearcher indexSearcher,
            out long resultsWanted, out double passRate)
        {
            resultsWanted = Math.Min(drivingCard, pageSize);
            passRate = 1.0; // no selective residual narrows the walk

            long minResidual = long.MaxValue;
            foreach (var exec in execs)
            {
                if (exec == drivingClause) continue;
                minResidual = Math.Min(exec.GetEffectiveCardinality(indexSearcher), minResidual);
            }

            if (minResidual > 0 && minResidual < indexSearcher.NumberOfEntries)
            {
                // here we check what is the pass rate of the most selective residual clause (i.e, 1% of entries matched, etc)
                passRate = (double)minResidual / indexSearcher.NumberOfEntries; // pass rate is (0 .. 1) - ensured by if above
                if (passRate > 0)
                {
                    // if the pass rate is 1%, we have to scan through 10_000 entries to get 100, inflate the results by the pass rate to esitmate.
                    // Getting 10 results with 1% pass rate means - scan 1,000 entries
                    return (long)(resultsWanted / passRate);
                }
            }
            return resultsWanted;
        }

        // The two-key walk reads whole groups in sort order and truncates one every max(4 * take, 1024) entries, each round checking up to
        // entriesToScan of them, so it is priced by the sizes of the groups it reaches: an average over the range hides a large first group.
        static long TwoKeyWalkChecks(ref InstantiateContext ctx, ResolutionContext walkerCtx, ClauseExecution drivingExec, long entriesToScan, long resultsWanted)
        {
            if (entriesToScan > QueryPrimitives.EntryScanCountThreshold)
                return entriesToScan;

            const int maxPricedGroups = 64;
            double maxGroup = Math.Max(4 * resultsWanted, QueryPrimitives.TieBreakGroupInitialCapacity);
            IQueryMatch groups = ResolveDrivingProvider(ref ctx, walkerCtx, drivingExec, ctx.OrderByFields[0].Ascending);
            try
            {
                if (groups is not TermsProviderMatch { Provider: IAggregationProvider terms })
                    return entriesToScan;

                long checks = 0, remaining = entriesToScan;
                for (int i = 0; i < maxPricedGroups && remaining > 0; i++)
                {
                    RangePostingStats group = terms.CountPostingsInRange(1);
                    if (group.Terms == 0)
                        return checks; // the walk ends with the range

                    if (group.Postings >= remaining)
                        return checks + GroupChecks(group.Postings, remaining);

                    checks += group.Postings;
                    remaining -= group.Postings;
                }

                if (remaining > 0) // past the priced groups, each group of the rest of the range is taken at the rest's average size
                {
                    double restAvg = Math.Max(0, drivingExec.Cardinality - checks) / (double)Math.Max(1, (drivingExec.RangeEstimate?.RangeTerms ?? 0) - maxPricedGroups);
                    checks += restAvg >= remaining ? GroupChecks(restAvg, remaining) : remaining;
                }
                return checks;
            }
            finally
            {
                (groups as IDisposable)?.Dispose();
            }

            // the group where the page fills: one the walk truncates looks for the whole take, entriesToScan checks, in every round
            long GroupChecks(double size, long rest) => (long)Math.Min(size, size > maxGroup ? size / maxGroup * entriesToScan : rest);
        }
    }

    private const string ForceStrategyParameterName = "rvn_corax_strategy";

    private static ExecutionStrategy? TryGetForcedStrategy(BlittableJsonReaderObject queryParameters)
    {
        if (queryParameters is null)
            return null;
        if (queryParameters.TryGet(ForceStrategyParameterName, out string value) == false || string.IsNullOrEmpty(value))
            return null;

        if(Enum.TryParse(value, out ExecutionStrategy result) is false)
            throw new InvalidQueryException(
                $"The reserved query parameter '${ForceStrategyParameterName}' has an unrecognized value '{value}'. Expected one of: {string.Join(", ", Enum.GetNames<ExecutionStrategy>())}");
        return result;

    }

    private const string ForceSortParameterName = "rvn_corax_sort";

    //  $rvn_corax_sort is honored only where a runtime choice exists; a pin that can't apply to the query shape is ignored.
    private static CoraxSortingStrategy? TryGetForcedSortStrategy(BlittableJsonReaderObject queryParameters)
    {
        if (queryParameters is null)
            return null;
        if (queryParameters.TryGet(ForceSortParameterName, out string value) == false || string.IsNullOrEmpty(value))
            return null;

        if (Enum.TryParse(value, out CoraxSortingStrategy result) is false)
            throw new InvalidQueryException(
                $"The reserved query parameter '${ForceSortParameterName}' has an unrecognized value '{value}'. Expected one of: {string.Join(", ", Enum.GetNames<CoraxSortingStrategy>())}");
        return result;
    }

    private static IQueryMatch ApplyForcedSort(IQueryMatch match, CoraxSortingStrategy? forcedSort)
    {
        if (forcedSort is { } strategy && match is SortingMatch sortingMatch)
            sortingMatch.ForcedStrategy = strategy;
        return match;
    }

    private const string ForceEntryScanParameterName = "rvn_corax_entry_scan";

    // $rvn_corax_entry_scan: op-index of the gate to force (matches the EntryScanAt the plan reports), -1 to disable every gate
    private static int TryGetForcedEntryScanGate(BlittableJsonReaderObject queryParameters)
    {
        if (queryParameters is null)
            return QueryPrimitives.EntryScanGateUnset;
        if (queryParameters.TryGet(ForceEntryScanParameterName, out int value) == false)
            return QueryPrimitives.EntryScanGateUnset;
        return value;
    }
}
