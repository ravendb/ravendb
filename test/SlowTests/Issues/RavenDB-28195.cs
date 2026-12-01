using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Queries.TimeSeries;
using Raven.Server.Documents;
using Raven.Server.Documents.TimeSeries;
using Raven.Server.ServerWide.Context;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_28195 : RavenTestBase
    {
        public RavenDB_28195(ITestOutputHelper output) : base(output)
        {
        }

        private const string DocumentId = "users/1";
        private const string WatchId = "watches/1";
        private const string TimeSeriesName = "T";

        private const double DoubleRight = 4.5;
        private const long LongRight = 5;

        // 1, 1.5, 2, ..., 10.5: one entry per minute, all in the same hour.
        // Both 4.5 and 5 are stored values, so each comparison has an entry that is exactly equal to the right side.
        private static readonly double[] StoredValues = Enumerable.Range(0, 20).Select(i => 1 + i * 0.5).ToArray();

        private static readonly string[] Operators = { "<", "<=", ">", ">=" };

        private class User
        {
            public string Name { get; set; }

            public double Threshold { get; set; }
        }

        private class Watch
        {
            public double Threshold { get; set; }
        }

        private record QueryCase(string Description, string Query, Func<double, bool> Matches);

        [RavenFact(RavenTestCategory.TimeSeries | RavenTestCategory.Querying)]
        public void WhereOnValueGivesTheSameResultsForParametersLiteralsArgumentsAndFields()
        {
            using (var store = GetDocumentStore())
            {
                StoreUserWithTimeSeries(store);

                var cases = new List<QueryCase>();
                foreach (var op in Operators)
                {
                    foreach (var groupBy in new[] { false, true })
                    {
                        cases.AddRange(GetCases(op, groupBy));
                    }
                }

                foreach (var groupBy in new[] { false, true })
                {
                    cases.Add(Case("between double parameters", Inline("Values[0] between $from and $to", groupBy), groupBy, v => v >= 4.5 && v <= 7.5));
                    cases.Add(Case("between double literals", Inline("Values[0] between 4.5 and 7.5", groupBy), groupBy, v => v >= 4.5 && v <= 7.5));
                    cases.Add(Case("in double parameters", Inline("Values[0] in ($from, $to)", groupBy), groupBy, v => v == 4.5 || v == 7.5));
                    cases.Add(Case("in double literals", Inline("Values[0] in (4.5, 7.5)", groupBy), groupBy, v => v == 4.5 || v == 7.5));
                    cases.Add(Case("double parameters, half-open range", Inline("Values[0] >= $from and Values[0] < $to", groupBy), groupBy, v => v >= 4.5 && v < 7.5));
                    cases.Add(Case("not '<' a double parameter", Inline("Tag = 'watches/1' and not (Values[0] < $dbl)", groupBy), groupBy, v => (v < DoubleRight) == false));
                }

                var failures = new List<string>();
                foreach (var c in cases)
                {
                    var groupBy = c.Query.Contains("group by");
                    var expected = Describe(StoredValues.Where(c.Matches).ToArray(), groupBy);
                    var actual = groupBy
                        ? Describe(RunAggregation(store, c.Query))
                        : Describe(RunRaw(store, c.Query));

                    if (actual != expected)
                        failures.Add($"{c.Description}: expected {expected}, got {actual}{Environment.NewLine}    {c.Query}");
                }

                Assert.True(failures.Count == 0, $"{failures.Count} of {cases.Count} queries returned wrong results:{Environment.NewLine}{string.Join(Environment.NewLine, failures)}");
            }
        }

        [RavenFact(RavenTestCategory.TimeSeries | RavenTestCategory.Querying)]
        public void LinqWhereOnValueWithDoubleBoundsIsExact()
        {
            using (var store = GetDocumentStore())
            {
                StoreUserWithTimeSeries(store);

                var from = 4.5;
                var to = 7.5;

                using (var session = store.OpenSession())
                {
                    var halfOpen = session.Query<User>()
                        .Select(u => RavenQuery.TimeSeries(u, TimeSeriesName)
                            .Where(t => t.Values[0] >= from && t.Values[0] < to)
                            .ToList())
                        .Single();

                    Assert.Equal(new[] { 4.5, 5, 5.5, 6, 6.5, 7 }, halfOpen.Results.Select(x => x.Values[0]));

                    var otherHalfOpen = session.Query<User>()
                        .Select(u => RavenQuery.TimeSeries(u, TimeSeriesName)
                            .Where(t => t.Values[0] > 4.5 && t.Values[0] <= 7.5)
                            .ToList())
                        .Single();

                    Assert.Equal(new[] { 5, 5.5, 6, 6.5, 7, 7.5 }, otherHalfOpen.Results.Select(x => x.Values[0]));

                    var grouped = session.Query<User>()
                        .Select(u => RavenQuery.TimeSeries(u, TimeSeriesName)
                            .Where(t => t.Values[0] >= from && t.Values[0] < to)
                            .GroupBy(g => g.Hours(1))
                            .Select(g => new
                            {
                                Min = g.Min(),
                                Max = g.Max(),
                                Count = g.Count()
                            })
                            .ToList())
                        .Single();

                    var range = Assert.Single(grouped.Results);
                    Assert.Equal(4.5, range.Min[0]);
                    Assert.Equal(7, range.Max[0]);
                    Assert.Equal(6, range.Count[0]);

                    var loadedTag = session.Query<User>()
                        .Select(u => RavenQuery.TimeSeries(u, TimeSeriesName)
                            .LoadByTag<Watch>()
                            .Where((t, w) => t.Values[0] >= w.Threshold)
                            .ToList())
                        .Single();

                    Assert.Equal(StoredValues.Where(v => v >= DoubleRight), loadedTag.Results.Select(x => x.Values[0]));
                }
            }
        }

        [RavenFact(RavenTestCategory.TimeSeries | RavenTestCategory.Querying)]
        public async Task NaNValueMatchesNoOrderingComparison()
        {
            using (var store = GetDocumentStore())
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new User { Name = "Oren" }, DocumentId);
                    session.SaveChanges();
                }

                // Values[0] is NaN for every third entry, Values[1] is the entry number.
                // A NaN can't be appended by a client, it gets to the storage only through replication of old data.
                var database = await GetDocumentDatabaseInstanceFor(store);
                AppendAsReplication(database, StoredValues.Select((v, i) => new[] { i % 3 == 1 ? double.NaN : v, i }).ToArray());

                bool IsNaN(int i) => i % 3 == 1;

                // the query for a where clause and what follows it in the time series body (nothing, or a group by)
                Func<string, string> InlineQuery(string where) => tail => $"from Users where id() = '{DocumentId}' select timeseries(from {TimeSeriesName} where {where} {tail})";
                Func<string, string> FunctionQuery(string where, string argument) => tail =>
                    $"declare timeseries f(u, p) {{ from u.T where {where} {tail} }} from Users as u where id() = '{DocumentId}' select f(u, {argument})";

                var cases = new List<(string Description, Func<string, string> Query, Func<int, bool> Matches)>();
                foreach (var op in Operators)
                {
                    Func<int, bool> doubleMatches = i => IsNaN(i) == false && Matches(StoredValues[i], op, DoubleRight);
                    Func<int, bool> longMatches = i => IsNaN(i) == false && Matches(StoredValues[i], op, LongRight);

                    cases.Add(($"Values[0] {op} $dbl", InlineQuery($"Values[0] {op} $dbl"), doubleMatches));
                    cases.Add(($"Values[0] {op} 4.5", InlineQuery($"Values[0] {op} 4.5"), doubleMatches));
                    cases.Add(($"Values[0] {op} $lng", InlineQuery($"Values[0] {op} $lng"), longMatches));
                    cases.Add(($"Values[0] {op} 5", InlineQuery($"Values[0] {op} 5"), longMatches));
                    cases.Add(($"p {Mirror(op)} Values[0], p = $dbl", FunctionQuery($"p {Mirror(op)} Values[0]", "$dbl"), doubleMatches));
                    cases.Add(($"p {Mirror(op)} Values[0], p = $lng", FunctionQuery($"p {Mirror(op)} Values[0]", "$lng"), longMatches));
                    cases.Add(($"not (Values[0] {op} $dbl)", InlineQuery($"Values[1] >= 0 and not (Values[0] {op} $dbl)"), i => doubleMatches(i) == false));
                    cases.Add(($"not (Values[0] {op} 4.5)", InlineQuery($"Values[1] >= 0 and not (Values[0] {op} 4.5)"), i => doubleMatches(i) == false));
                }

                cases.Add(("Values[0] = $dbl", InlineQuery("Values[0] = $dbl"), i => IsNaN(i) == false && StoredValues[i] == DoubleRight));
                cases.Add(("Values[0] != $dbl", InlineQuery("Values[0] != $dbl"), i => IsNaN(i) || StoredValues[i] != DoubleRight));
                cases.Add(("Values[0] = 4.5", InlineQuery("Values[0] = 4.5"), i => IsNaN(i) == false && StoredValues[i] == DoubleRight));
                cases.Add(("Values[0] != 4.5", InlineQuery("Values[0] != 4.5"), i => IsNaN(i) || StoredValues[i] != DoubleRight));
                cases.Add(("Values[0] between $from and $to", InlineQuery("Values[0] between $from and $to"), i => IsNaN(i) == false && StoredValues[i] >= 4.5 && StoredValues[i] <= 7.5));

                var failures = new List<string>();
                foreach (var (description, query, matches) in cases)
                {
                    var expected = Enumerable.Range(0, StoredValues.Length).Where(matches).ToArray();

                    var raw = RunRaw(store, query(string.Empty));
                    var actual = raw.Results.Select(x => (int)x.Values[1]).ToArray();
                    if (expected.SequenceEqual(actual) == false)
                        failures.Add($"{description}: expected entries [{string.Join(", ", expected)}], got [{string.Join(", ", actual)}]");

                    var aggregation = RunAggregation(store, query("group by '1 hour' select count()"));
                    var count = aggregation.Results.Length == 0 ? 0 : aggregation.Results.Single().Count[0];
                    if (count != expected.Length)
                        failures.Add($"{description} (group by): expected count {expected.Length}, got {count}");
                }

                Assert.True(failures.Count == 0, $"{failures.Count} of {cases.Count} queries returned wrong results:{Environment.NewLine}{string.Join(Environment.NewLine, failures)}");
            }
        }

        private static IEnumerable<QueryCase> GetCases(string op, bool groupBy)
        {
            var suffix = groupBy ? " (group by)" : string.Empty;
            Func<double, bool> doubleMatches = v => Matches(v, op, DoubleRight);
            Func<double, bool> longMatches = v => Matches(v, op, LongRight);

            // right side is a query parameter or a literal
            yield return Case($"'{op}' double parameter{suffix}", Inline($"Values[0] {op} $dbl", groupBy), groupBy, doubleMatches);
            yield return Case($"'{op}' double parameter with a whole number value{suffix}", Inline($"Values[0] {op} $dblWhole", groupBy), groupBy, longMatches);
            yield return Case($"'{op}' double literal{suffix}", Inline($"Values[0] {op} 4.5", groupBy), groupBy, doubleMatches);
            yield return Case($"'{op}' long parameter{suffix}", Inline($"Values[0] {op} $lng", groupBy), groupBy, longMatches);
            yield return Case($"'{op}' long literal{suffix}", Inline($"Values[0] {op} 5", groupBy), groupBy, longMatches);
            yield return Case($"'{op}' double parameter, 'Value'{suffix}", Inline($"Value {op} $dbl", groupBy), groupBy, doubleMatches);

            // right side is an argument of a declared time series function
            var withArgument = $"declare timeseries f(u, p) {{ {Body("u.T", $"Values[0] {op} p", groupBy)} }} from Users as u where id() = '{DocumentId}' ";
            yield return Case($"'{op}' function argument from a double parameter{suffix}", withArgument + "select f(u, $dbl)", groupBy, doubleMatches);
            yield return Case($"'{op}' function argument from a long parameter{suffix}", withArgument + "select f(u, $lng)", groupBy, longMatches);

            // right side is a field of a document
            yield return Case($"'{op}' document field{suffix}",
                $"declare timeseries f(u) {{ {Body("u.T", $"Values[0] {op} u.Threshold", groupBy)} }} from Users as u where id() = '{DocumentId}' select f(u)",
                groupBy, doubleMatches);
            yield return Case($"'{op}' field of the document loaded by tag{suffix}",
                $"from Users where id() = '{DocumentId}' select timeseries({Body(TimeSeriesName + " load Tag as w", $"Values[0] {op} w.Threshold", groupBy)})",
                groupBy, doubleMatches);

            // the stored value is on the right side (a query parameter or a literal can't be on the left)
            var argumentOnTheLeft = $"declare timeseries f(u, p) {{ {Body("u.T", $"p {Mirror(op)} Values[0]", groupBy)} }} from Users as u where id() = '{DocumentId}' ";
            yield return Case($"'{op}' function argument from a double parameter on the left{suffix}", argumentOnTheLeft + "select f(u, $dbl)", groupBy, doubleMatches);
            yield return Case($"'{op}' function argument from a long parameter on the left{suffix}", argumentOnTheLeft + "select f(u, $lng)", groupBy, longMatches);
            yield return Case($"'{op}' field of the document loaded by tag on the left{suffix}",
                $"from Users where id() = '{DocumentId}' select timeseries({Body(TimeSeriesName + " load Tag as w", $"w.Threshold {Mirror(op)} Values[0]", groupBy)})",
                groupBy, doubleMatches);

            // time series function called from JavaScript
            yield return Case($"'{op}' double parameter, called from JavaScript{suffix}",
                $"declare timeseries f(u) {{ {Body("u.T", $"Values[0] {op} $dbl", groupBy)} }} declare function out(u) {{ return f(u); }} from Users as u where id() = '{DocumentId}' select out(u)",
                groupBy, doubleMatches);
            yield return Case($"'{op}' JavaScript number argument{suffix}",
                $"declare timeseries f(u, p) {{ {Body("u.T", $"Values[0] {op} p", groupBy)} }} declare function out(u) {{ return f(u, 4.5); }} from Users as u where id() = '{DocumentId}' select out(u)",
                groupBy, doubleMatches);
        }

        private static QueryCase Case(string description, string query, bool groupBy, Func<double, bool> matches)
        {
            Assert.Equal(groupBy, query.Contains("group by"));
            return new QueryCase(description, query, matches);
        }

        private static string Inline(string where, bool groupBy)
        {
            return $"from Users where id() = '{DocumentId}' select timeseries({Body(TimeSeriesName, where, groupBy)})";
        }

        private static string Body(string source, string where, bool groupBy)
        {
            return $"from {source} where {where}" + (groupBy ? " group by '1 hour' select min(), max(), count()" : string.Empty);
        }

        private static bool Matches(double value, string op, double right)
        {
            return op switch
            {
                "<" => value < right,
                "<=" => value <= right,
                ">" => value > right,
                ">=" => value >= right,
                _ => throw new ArgumentOutOfRangeException(nameof(op), op, null)
            };
        }

        // 'a op b' is the same as 'b Mirror(op) a'
        private static string Mirror(string op)
        {
            return op switch
            {
                "<" => ">",
                "<=" => ">=",
                ">" => "<",
                ">=" => "<=",
                _ => throw new ArgumentOutOfRangeException(nameof(op), op, null)
            };
        }

        private static TimeSeriesRawResult RunRaw(IDocumentStore store, string query)
        {
            return Run<TimeSeriesRawResult>(store, query);
        }

        private static TimeSeriesAggregationResult RunAggregation(IDocumentStore store, string query)
        {
            return Run<TimeSeriesAggregationResult>(store, query);
        }

        private static T Run<T>(IDocumentStore store, string query)
        {
            // a session per query: every query returns a projection of the same document,
            // which a session would give back from its cache, and a session is limited to 30 requests
            using (var session = store.OpenSession())
            {
                return session.Advanced.RawQuery<T>(query)
                    .AddParameter("dbl", DoubleRight)
                    .AddParameter("dblWhole", (double)LongRight)
                    .AddParameter("lng", LongRight)
                    .AddParameter("from", 4.5)
                    .AddParameter("to", 7.5)
                    .Single();
            }
        }

        private static string Describe(TimeSeriesRawResult result)
        {
            return Describe(result.Results.Select(x => x.Values[0]).ToArray(), groupBy: false);
        }

        private static string Describe(TimeSeriesAggregationResult result)
        {
            if (result.Results.Length == 0)
                return "no ranges";

            var range = Assert.Single(result.Results);
            return $"count {range.Count[0]}, min {range.Min[0]}, max {range.Max[0]}";
        }

        private static string Describe(double[] values, bool groupBy)
        {
            if (groupBy)
                return values.Length == 0 ? "no ranges" : $"count {values.Length}, min {values.Min()}, max {values.Max()}";

            return $"[{string.Join(", ", values)}]";
        }

        private static void StoreUserWithTimeSeries(IDocumentStore store)
        {
            var baseline = RavenTestHelper.UtcToday;

            using (var session = store.OpenSession())
            {
                session.Store(new User { Name = "Oren", Threshold = DoubleRight }, DocumentId);
                session.Store(new Watch { Threshold = DoubleRight }, WatchId);

                var timeSeries = session.TimeSeriesFor(DocumentId, TimeSeriesName);
                for (var i = 0; i < StoredValues.Length; i++)
                    timeSeries.Append(baseline.AddMinutes(i), new[] { StoredValues[i] }, WatchId);

                session.SaveChanges();
            }
        }

        private static void AppendAsReplication(DocumentDatabase database, double[][] values)
        {
            var baseline = RavenTestHelper.UtcToday;
            var entries = values.Select((v, i) => new SingleResult
            {
                Timestamp = baseline.AddMinutes(i),
                Values = v,
                Status = TimeSeriesValuesSegment.Live
            }).ToList();

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                database.DocumentsStorage.TimeSeriesStorage.AppendTimestamp(context, DocumentId, "Users", TimeSeriesName, entries, new TimeSeriesStorage.AppendOptions
                {
                    ChangeVectorFromReplication = context.GetChangeVector("A:1-ShXCtBjTxkCkjB9BwbRYdA")
                });

                tx.Commit();
            }
        }
    }
}
