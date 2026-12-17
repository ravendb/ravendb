using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Corax.Querying.Planning;
using Raven.Server.Documents.Queries;

namespace Raven.Server.Documents.Indexes.Persistence.Corax.QueryPlanBuilder;

internal static partial class QueryPlanBuilder
{
    private static void PopulateHighlightingTerms(QueryExecution exec, Dictionary<string, CoraxHighlightingTermIndex> highlightingTerms, QueryMetadata metadata)
    {
        foreach (var cur in exec.Executions)
        {
            PopulateHighlightingForClause(cur, highlightingTerms, metadata, exec);
        }
    }

    private static void PopulateHighlightingForClause(ClauseExecution exec, Dictionary<string, CoraxHighlightingTermIndex> highlightingTerms, QueryMetadata metadata, QueryExecution queryExec)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();
        switch (exec.ClauseType)
        {
            case ClauseType.OrGroup or ClauseType.AndGroup:
            {
                foreach (var subExecution in exec.SubExecutions)
                {
                    PopulateHighlightingForClause(subExecution, highlightingTerms, metadata, queryExec);
                }
                return;
            }
        }
        
        ClauseInfo clause = exec.Clause;
        if (clause.FieldName == null)
            return; // can happen if we have a method, etc

        if (exec.IsNegated || exec.IsSentinel || exec.ClauseType is ClauseType.GreaterThan or ClauseType.GreaterThanOrEqual or ClauseType.LessThan
                or ClauseType.LessThanOrEqual or ClauseType.Between)
            return; // not highlighted: the excluded side of a negation, a clause resolved to all or nothing (a false when()) and a range bound, which is not a word of the text

        var values = GetHighlightingValues(clause, exec, queryExec);
        if (values == null)
            return; // exists(), spatial, vector and = null have no text to highlight

        if (highlightingTerms.TryGetValue(clause.FieldName, out var existingTerm))
        {
            (existingTerm.Values as List<string>)?.AddRange(values); // a string[] is the list Setup already made on an earlier pass of this query
            return;
        }

        var term = new CoraxHighlightingTermIndex
        {
            FieldName = clause.FieldName,
            Values = values
        };
        if (metadata.IsDynamic)
        {
            if (clause.ClauseType == ClauseType.Search)
                term.DynamicFieldName = AutoIndexField.GetSearchAutoIndexFieldName(clause.FieldName);
            else if (clause.IsExact)
                term.DynamicFieldName = AutoIndexField.GetExactAutoIndexFieldName(clause.FieldName);
        }
        
        highlightingTerms[clause.FieldName] = term;

        if (term.DynamicFieldName != null) // For dynamic indexes, also add the dynamic field name variant
            highlightingTerms[term.DynamicFieldName] = term;
    }

    private static List<string> GetHighlightingValues(ClauseInfo clause, ClauseExecution exec, QueryExecution queryExec)
    {
        if (clause.ClauseType is ClauseType.In or ClauseType.AllIn)
        {
            if (exec.InTermCount == 0)
                return null; // an empty or all-null IN

            var terms = new List<string>(exec.InTermCount);
            for (int t = 0; t < exec.InTermCount; t++)
            {
                PackedParam packed = exec.PackedParamValue.WithTermOffset(t);
                terms.Add(FormatValueFromPlan(packed, queryExec, packed.Param1));
            }

            return terms;
        }

        var value = FormatValueFromPlan(exec.PackedParamValue, queryExec, exec.PackedParamValue.Param1);
        return value == null ? null : [value];
    }
}
