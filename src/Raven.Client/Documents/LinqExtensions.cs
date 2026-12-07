using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Linq;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Queries.Facets;
using Raven.Client.Documents.Queries.MoreLikeThis;
using Raven.Client.Documents.Queries.Spatial;
using Raven.Client.Documents.Queries.Suggestions;
using Raven.Client.Documents.Queries.Vector;
using Raven.Client.Documents.Session;
using Raven.Client.Documents.Session.Loaders;
using Raven.Client.Extensions;
using Raven.Client.Util;
using Sparrow;

namespace Raven.Client.Documents
{
    /// <summary>
    /// Extensions to the LINQ syntax
    /// </summary>
    public static class LinqExtensions
    {

        /// <inheritdoc cref="IDocumentIncludeBuilder{T,TBuilder}.IncludeDocuments(Expression{Func{T, string}})"/>
        /// <param name="source">The source for querying</param>
        public static IRavenQueryable<TResult> Include<TResult>(this IQueryable<TResult> source, Expression<Func<TResult, object>> path)
        {
            return source.Include(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions));
        }

        /// <inheritdoc cref="IDocumentIncludeBuilder{T,TBuilder}.IncludeDocuments{TInclude}(Expression{Func{T, string}})"/>
        /// <param name="source">The source for querying</param>
        public static IRavenQueryable<TResult> Include<TResult, TInclude>(this IQueryable<TResult> source, Expression<Func<TResult, object>> path)
        {
            var queryInspector = (IRavenQueryInspector)source;
            var conventions = queryInspector.Session.Conventions;

            return Include(source, IncludesUtil.GetPrefixedIncludePath<TInclude>(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), conventions));
        }

        /// <inheritdoc cref="IDocumentIncludeBuilder{T,TBuilder}.IncludeDocuments(string)"/>
        /// <param name="source">The source for querying</param>
        public static IRavenQueryable<TResult> Include<TResult>(this IQueryable<TResult> source, string path)
        {
            var currentMethod = Methods<TResult>.IncludePath;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path)));
            return (IRavenQueryable<TResult>)queryable;
        }
        
        /// <summary>
        /// Filter allows querying on documents without the need for issuing indexes. It is meant for exploratory queries or post query filtering. Criteria are evaluated at query time so please use Filter wisely to avoid performance issues.
        /// </summary>
        /// <typeparam name="T">The type of the object that holds querying type.</typeparam>
        /// <param name="source">The source for querying</param>
        /// <param name="predicate"></param>
        /// <param name="limit">Limits the number of documents processed by Filter.</param>
        /// <returns></returns>
        public static IRavenQueryable<T> Filter<T>(this IRavenQueryable<T> source, Expression<Func<T, bool>> predicate, int limit = int.MaxValue)
        {
            var currentMethod = Methods<T>.FilterRavenQueryable;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, predicate, Expression.Constant(limit)));
            
            return (IRavenQueryable<T>)queryable;
        }

        /// <summary>
        /// <inheritdoc cref="Filter{T}"/>
        /// </summary>
        public static IRavenQueryable<T> Filter<T>(
            this IQueryable<T> source,
            Expression<Func<T, bool>> predicate,
            int limit = int.MaxValue)
        {
            var currentMethod = Methods<T>.Filter;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, predicate, Expression.Constant(limit)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentIncludeBuilder{T,TBuilder}"/>
        /// <param name="includes">Includes builder. Specifies the documents/counters/revisions/time series to load from the server. See more at: <see cref="IncludeBuilder"/></param>.
        /// <param name="source">The source for querying</param>
        public static IRavenQueryable<TResult> Include<TResult>(this IQueryable<TResult> source, Action<IQueryIncludeBuilder<TResult>> includes)
        {
            var queryInspector = (IRavenQueryInspector)source;
            var conventions = queryInspector.Session.Conventions;

            var includeBuilder = new IncludeBuilder<TResult>(conventions);
            includes.Invoke(includeBuilder);

            return Include(source, includeBuilder);
        }

        /// <inheritdoc cref="IDocumentIncludeBuilder{T,TBuilder}"/>
        /// <param name="includes">Includes builder. Specifies the documents/counters/revisions/time series to load from the server. See more at: <see cref="IncludeBuilder"/></param>.
        /// <param name="source">The source for querying</param>
        private static IRavenQueryable<TResult> Include<TResult>(this IQueryable<TResult> source, IncludeBuilder includes)
        {
            var currentMethod = Methods<TResult>.IncludeWithBuilder;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(includes)));

            return (IRavenQueryable<TResult>)queryable;
        }

        /// <inheritdoc cref="IAggregationQuery{T}.AndAggregateBy(FacetBase)"/>
        public static IAggregationQuery<T> AggregateBy<T>(this IQueryable<T> source, FacetBase facet)
        {
            var currentMethod = Methods<T>.AggregateBy;

            var query = new AggregationQuery<T>(source, ConvertExpressionIfNecessary, currentMethod);
            return query.AndAggregateBy(facet);
        }

        /// <inheritdoc cref="IAggregationQuery{T}.AndAggregateBy(FacetBase)"/>
        /// <param name="facets">List of aggregations</param>
        public static IAggregationQuery<T> AggregateBy<T>(this IQueryable<T> source, IEnumerable<FacetBase> facets)
        {
            IAggregationQuery<T> query = null;
            foreach (var facet in facets)
            {
                if (query == null)
                {
                    query = source.AggregateBy(facet);
                    continue;
                }

                query = query.AndAggregateBy(facet);
            }

            return query;
        }

        /// <inheritdoc cref="IAggregationQuery{T}.AndAggregateBy(System.Action{Raven.Client.Documents.Queries.Facets.IFacetBuilder{T}})"/>
        public static IAggregationQuery<T> AggregateBy<T>(this IQueryable<T> source, Action<IFacetBuilder<T>> builder)
        {
            var f = new FacetBuilder<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions);
            builder.Invoke(f);

            return source.AggregateBy(f.Facet);
        }

        /// <inheritdoc cref="IAggregationQuery{T}.AndAggregateBy(System.Action{Raven.Client.Documents.Queries.Facets.IFacetBuilder{T}})"/>
        /// <param name="facetSetupDocumentId">ID of the document where facet definition is stored. See more at <see cref="FacetSetup"/>.</param>
        public static IAggregationQuery<T> AggregateUsing<T>(this IQueryable<T> source, string facetSetupDocumentId)
        {
            if (facetSetupDocumentId == null)
                throw new ArgumentNullException(nameof(facetSetupDocumentId));

            var currentMethod = Methods<T>.AggregateUsing;
            var expression = ConvertExpressionIfNecessary(source);
            source = source.Provider.CreateQuery<T>(Expression.Call(null, currentMethod, expression, Expression.Constant(facetSetupDocumentId)));

            return new AggregationQuery<T>(source, ConvertExpressionIfNecessary, currentMethod);
        }

        /// <summary>
        /// Project into a different type.
        /// </summary>
        public static IQueryable<TResult> As<TResult>(this IQueryable queryable)
        {
            var ofType = queryable.OfType<TResult>();
            var results = queryable.Provider.CreateQuery<TResult>(ofType.Expression);
            return results;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T,TSelf}.Intersect"/>
        public static IRavenQueryable<T> Intersect<T>(this IQueryable<T> self)
        {
            var currentMethod = Methods<T>.Intersect;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression));

            return (IRavenQueryable<T>)queryable;
        }

        /// <summary>
        /// Projects query results into the specified type.
        /// </summary>
        public static IRavenQueryable<TResult> ProjectInto<TResult>(this IQueryable queryable)
        {
            var ofType = queryable.OfType<TResult>();
            var results = queryable.Provider.CreateQuery<TResult>(ofType.Expression);
            var ravenQueryInspector = (RavenQueryInspector<TResult>)results;

            var membersList = ReflectionUtil.GetPropertiesAndFieldsFor<TResult>(ReflectionUtil.BindingFlagsConstants.QueryingFields).ToList();
            
            ravenQueryInspector.FieldsToFetch(membersList);
            return (IRavenQueryable<TResult>)results;
        }

        /// <inheritdoc cref="ISuggestionQuery{T}.AndSuggestUsing(SuggestionBase)"/>
        public static ISuggestionQuery<T> SuggestUsing<T>(this IQueryable<T> source, SuggestionBase suggestion)
        {
            var currentMethod = Methods<T>.SuggestUsing;
            var expression = ConvertExpressionIfNecessary(source);

            source = source.Provider.CreateQuery<T>(Expression.Call(null, currentMethod, expression, Expression.Constant(suggestion)));

            return new SuggestionQuery<T>(source, ConvertExpressionIfNecessary, currentMethod);
        }

        /// <inheritdoc cref="ISuggestionQuery{T}.AndSuggestUsing(Action{ISuggestionBuilder{T}})"/>
        public static ISuggestionQuery<T> SuggestUsing<T>(this IQueryable<T> source, Action<ISuggestionBuilder<T>> builder)
        {
            var f = new SuggestionBuilder<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions);
            builder?.Invoke(f);

            return source.SuggestUsing(f.Suggestion);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.LazilyAsync(Action{IEnumerable{T}})"/>
        public static Lazy<Task<IEnumerable<T>>> LazilyAsync<T>(this IQueryable<T> source)
        {
            return LazilyAsync(source, null);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.LazilyAsync(Action{IEnumerable{T}})"/>
        public static Lazy<Task<IEnumerable<T>>> LazilyAsync<T>(this IQueryable<T> source, Action<IEnumerable<T>> onEval)
        {
            var provider = source.Provider as IRavenQueryProvider;
            if (provider == null)
                throw new ArgumentException("You can only use Raven Queryable with Lazily");

            return provider.LazilyAsync(source.Expression, onEval);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T}.Lazily(Action{IEnumerable{T}})"/>
        public static Lazy<IEnumerable<T>> Lazily<T>(this IQueryable<T> source)
        {
            return Lazily(source, null);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T}.Lazily(Action{IEnumerable{T}})"/>
        public static Lazy<IEnumerable<T>> Lazily<T>(this IQueryable<T> source, Action<IEnumerable<T>> onEval)
        {
            var provider = source.Provider as IRavenQueryProvider;
            if (provider == null)
                throw new ArgumentException("You can only use Raven Queryable with Lazily");

            return provider.Lazily(source.Expression, onEval);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T}.CountLazily"/>
        public static Lazy<int> CountLazily<T>(this IQueryable<T> source)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("CountLazily only be used with IRavenQueryable");

            return provider.CountLazily<T>(source.Expression);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T}.LongCountLazily"/>
        public static Lazy<long> LongCountLazily<T>(this IQueryable<T> source)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("LongCountLazily only be used with IRavenQueryable");

            return provider.LongCountLazily<T>(source.Expression);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.CountLazilyAsync(CancellationToken)"/>
        public static Lazy<Task<int>> CountLazilyAsync<T>(this IQueryable<T> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("CountLazily only be used with IRavenQueryable");

            return provider.CountLazilyAsync<T>(source.Expression, token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.LongCountLazilyAsync(CancellationToken)"/>
        public static Lazy<Task<long>> LongCountLazilyAsync<T>(this IQueryable<T> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("CountLazily only be used with IRavenQueryable");

            return provider.LongCountLazilyAsync<T>(source.Expression, token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.ToListAsync(CancellationToken)"/>
        public static Task<List<T>> ToListAsync<T>(this IQueryable<T> source, CancellationToken token = default)
        {
            var provider = source.Provider as IRavenQueryProvider;
            if (provider == null)
                throw new ArgumentException("You can only use Raven Queryable with ToListAsync");

            var documentQuery = provider.ToAsyncDocumentQuery<T>(source.Expression);
            return documentQuery.ToListAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.ToArrayAsync(CancellationToken)"/>
        public static Task<T[]> ToArrayAsync<T>(this IQueryable<T> source, CancellationToken token = default)
        {
            var provider = source.Provider as IRavenQueryProvider;
            if (provider == null)
                throw new ArgumentException("You can only use Raven Queryable with ToArrayAsync");

            var documentQuery = provider.ToAsyncDocumentQuery<T>(source.Expression);
            return documentQuery.ToArrayAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.AnyAsync(CancellationToken)"/>
        public static Task<bool> AnyAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("AnyAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.AnyAsync(token);
        }

        /// <inheritdoc cref="AnyAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        /// <param name="predicate">A function to test each element for a condition.</param>
        public static Task<bool> AnyAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("AnyAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.AnyAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.CountAsync(CancellationToken)"/>
        public static Task<int> CountAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("CountAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.CountAsync(token);
        }

        /// <summary>
        /// Returns the number of query results as int64 type.
        /// </summary>
        public static long LongCount<TSource>(this IQueryable<TSource> source)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException(nameof(provider));

            var query = provider.ToDocumentQuery<TSource>(source.Expression);
            return query.LongCount();
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.LongCountAsync(CancellationToken)"/>
        public static Task<long> LongCountAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException(nameof(provider));

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);
            return query.LongCountAsync(token);
        }

        /// <inheritdoc cref="CountAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        public static Task<int> CountAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("CountAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.CountAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.FirstAsync(CancellationToken)"/>
        public static Task<TSource> FirstAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("FirstAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.FirstAsync(token);
        }

        /// <inheritdoc cref="FirstAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        /// <param name="predicate">A function to test each element for a condition.</param>
        public static Task<TSource> FirstAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("FirstAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.FirstAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.FirstOrDefaultAsync(CancellationToken)"/>
        public static Task<TSource> FirstOrDefaultAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("FirstOrDefaultAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.FirstOrDefaultAsync(token);
        }

        /// <inheritdoc cref="FirstOrDefaultAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        /// <param name="predicate">A function to test each element for a condition.</param>
        public static Task<TSource> FirstOrDefaultAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("FirstOrDefaultAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.FirstOrDefaultAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.SingleAsync(CancellationToken)"/>
        public static Task<TSource> SingleAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("SingleAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.SingleAsync(token);
        }

        /// <inheritdoc cref="SingleAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        /// <param name="predicate">A function to test each element for a condition.</param>
        public static Task<TSource> SingleAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("SingleAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.SingleAsync(token);
        }

        /// <inheritdoc cref="IAsyncDocumentQueryBase{T}.SingleOrDefaultAsync(CancellationToken)"/>
        public static Task<TSource> SingleOrDefaultAsync<TSource>(this IQueryable<TSource> source, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("SingleOrDefaultAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(source.Expression);

            return query.SingleOrDefaultAsync(token);
        }

        /// <inheritdoc cref="SingleOrDefaultAsync{TSource}(IQueryable{TSource}, CancellationToken)"/>
        /// <param name="predicate">A function to test each element for a condition.</param>
        public static Task<TSource> SingleOrDefaultAsync<TSource>(this IQueryable<TSource> source, Expression<Func<TSource, bool>> predicate, CancellationToken token = default)
        {
            if (source == null)
                throw new ArgumentNullException(nameof(source));

            var filtered = source.Where(predicate);
            var provider = source.Provider as IRavenQueryProvider;

            if (provider == null)
                throw new InvalidOperationException("SingleOrDefaultAsync only be used with IRavenQueryable");

            var query = provider.ToAsyncDocumentQuery<TSource>(filtered.Expression);

            return query.SingleOrDefaultAsync(token);
        }

        /// <inheritdoc cref="IFilterDocumentQueryBase{T, TSelf}.Search(string, string, SearchOperator)"/>
        /// <param name="fieldSelector">Path to the field used for searching.</param>
        /// <param name="boost">Defines boost value for documents matched by this search statement, increasing their score. By default, documents with higher score are
        /// returned first.</param>
        /// <param name="options">Defines a logical conjunction between this and the previous search statement; default: SearchOptions.Guess.
        /// It relates this search to the previous search only - it does not apply after a non-search clause and does not affect the clause that follows,
        /// so Search(a, SearchOptions.Or).Where(x) does not give "a or x".</param>
        public static IRavenQueryable<T> Search<T>(this IQueryable<T> self, Expression<Func<T, object>> fieldSelector, string searchTerms,
                                                   decimal boost = 1,
                                                   SearchOptions options = SearchOptions.Guess,
                                                   SearchOperator @operator = SearchOperator.Or)
        {
            var currentMethod = Methods<T>.Search;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression,
                                                                      fieldSelector,
                                                                      Expression.Constant(searchTerms),
                                                                      Expression.Constant(boost),
                                                                      Expression.Constant(options),
                                                                      Expression.Constant(@operator)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="Search{T}(IQueryable{T}, Expression{Func{T, object}}, string, decimal, SearchOptions, SearchOperator)"/>
        /// <param name="searchTerms">Array of terms to search for.</param>
        public static IRavenQueryable<T> Search<T>(this IQueryable<T> self, Expression<Func<T, object>> fieldSelector, IEnumerable<string> searchTerms,
            decimal boost = 1,
            SearchOptions options = SearchOptions.Guess,
            SearchOperator @operator = SearchOperator.Or)
        {
            var termToSearch = string.Join(" ", searchTerms);

            if (string.IsNullOrEmpty(termToSearch))
                throw new ArgumentException($"Please add search terms. Cannot search on empty {nameof(searchTerms)} array.");

            return Search(self, fieldSelector, termToSearch, boost, options, @operator);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByScore"/>
        public static IOrderedQueryable<T> OrderByScore<T>(this IQueryable<T> self)
        {
            var currentMethod = Methods<T>.OrderByScore;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <summary>
        /// Performs secondary sorting of query results by score in ascending order.
        /// </summary>
        public static IOrderedQueryable<T> ThenByScore<T>(this IOrderedQueryable<T> self)
        {
            var currentMethod = Methods<T>.ThenByScore;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByScoreDescending"/>
        public static IOrderedQueryable<T> OrderByScoreDescending<T>(this IQueryable<T> self)
        {
            var currentMethod = Methods<T>.OrderByScoreDescending;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <summary>
        /// Performs secondary sorting of query results by score in descending order.
        /// </summary>
        public static IOrderedQueryable<T> ThenByScoreDescending<T>(this IOrderedQueryable<T> self)
        {
            var currentMethod = Methods<T>.ThenByScoreDescending;
            var expression = ConvertExpressionIfNecessary(self);

            var queryable = self.Provider.CreateQuery(Expression.Call(null, currentMethod, expression));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <summary>
        /// Returns the query results as a stream.
        /// </summary>
        public static void ToStream<T>(this IQueryable<T> self, Stream stream)
        {
            var queryProvider = (IRavenQueryProvider)self.Provider;
            var docQuery = queryProvider.ToDocumentQuery<T>(self.Expression);
            ToStream(docQuery, stream);
        }

        /// <inheritdoc cref="ToStream{T}(IQueryable{T}, Stream)"/>
        public static void ToStream<T>(this IDocumentQuery<T> self, Stream stream)
        {
            var documentQuery = (DocumentQuery<T>)self;
            var session = (DocumentSession)documentQuery.Session;
            session.Advanced.StreamInto(self, stream);
        }

        /// <summary>
        /// Returns the query results as an asynchronous stream.
        /// </summary>
        public static async Task ToStreamAsync<T>(this IQueryable<T> self, Stream stream, CancellationToken token = default)
        {
            var queryProvider = (IRavenQueryProvider)self.Provider;
            var docQuery = queryProvider.ToAsyncDocumentQuery<T>(self.Expression);
            await ToStreamAsync(docQuery, stream, token).ConfigureAwait(false);
        }

        /// <inheritdoc cref="ToStreamAsync{T}(IQueryable{T}, Stream, CancellationToken)"/>
        public static async Task ToStreamAsync<T>(this IAsyncDocumentQuery<T> self, Stream stream, CancellationToken token = default)
        {
            var documentQuery = (AbstractDocumentQuery<T, AsyncDocumentQuery<T>>)self;
            var session = documentQuery.AsyncSession;
            await session.Advanced.StreamIntoAsync(self, stream, token).ConfigureAwait(false);
        }

        /// <summary>
        /// Creates a dynamic query which does an aggregation of data grouped by individual values of an array. Underneath a fanout auto map-reduce index will be created to handle such query.
        /// </summary>
        /// <param name="fieldSelector">Path of the array</param>
        /// <inheritdoc cref="DocumentationUrls.Session.Querying.GroupByArrayQuery"/>
        public static IRavenQueryable<IGrouping<TKey, TSource>> GroupByArrayValues<TSource, TKey>(this IQueryable<TSource> source,
            Expression<Func<TSource, IEnumerable<TKey>>> fieldSelector)
        {
            var currentMethod = Methods<TSource, TKey>.GroupByArrayValues;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, fieldSelector));

            return (IRavenQueryable<IGrouping<TKey, TSource>>)queryable;
        }

        /// <summary>
        /// Creates a dynamic query which does an aggregation of data grouped by entire content of an array. The group by key will be calculated by hashing all values of the array.
        /// Underneath an auto map-reduce index will be created to handle such query.
        /// </summary>
        /// <param name="fieldSelector">Path of the array</param>
        /// <inheritdoc cref="DocumentationUrls.Session.Querying.GroupByArrayContent"/>
        public static IRavenQueryable<IGrouping<IEnumerable<TKey>, TSource>> GroupByArrayContent<TSource, TKey>(this IQueryable<TSource> source,
            Expression<Func<TSource, IEnumerable<TKey>>> fieldSelector)
        {
            var currentMethod = Methods<TSource, TKey>.GroupByArrayContent;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, fieldSelector));

            return (IRavenQueryable<IGrouping<IEnumerable<TKey>, TSource>>)queryable;
        }

        public static IRavenQueryable<T> Where<T>(this IQueryable<T> source, Expression<Func<T, int, bool>> predicate, bool exact)
        {
            var currentMethod = Methods<T>.WhereWithIndex;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, predicate, Expression.Constant(exact)));
            return (IRavenQueryable<T>)queryable;
        }

        public static IRavenQueryable<T> Where<T>(this IQueryable<T> source, Expression<Func<T, bool>> predicate, bool exact)
        {
            var currentMethod = Methods<T>.Where;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, predicate, Expression.Constant(exact)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <summary>
        /// Performs spatial query.
        /// </summary>
        /// <param name="path">Path to the spatial field used for querying.</param>
        /// <param name="clause">Spatial criteria that will be executed on a given spatial field.</param>
        public static IRavenQueryable<T> Spatial<T>(this IQueryable<T> source, Expression<Func<T, object>> path, Func<SpatialCriteriaFactory, SpatialCriteria> clause)
        {
            return source.Spatial(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), clause);
        }

        /// <inheritdoc cref="Spatial{T}(IQueryable{T}, Expression{Func{T, object}}, Func{SpatialCriteriaFactory, SpatialCriteria})"/>
        /// <param name="fieldName">Name of the spatial field used for querying.</param>
        public static IRavenQueryable<T> Spatial<T>(this IQueryable<T> source, string fieldName, Func<SpatialCriteriaFactory, SpatialCriteria> clause)
        {
            var currentMethod = Methods<T>.SpatialByName;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(fieldName), Expression.Constant(clause)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="Spatial{T}(IQueryable{T}, Expression{Func{T, object}}, Func{SpatialCriteriaFactory, SpatialCriteria})"/>
        /// <param name="field">Spatial field factory that returns spatial field used for querying.</param>
        public static IRavenQueryable<T> Spatial<T>(this IQueryable<T> source, Func<DynamicSpatialFieldFactory<T>, DynamicSpatialField> field, Func<SpatialCriteriaFactory, SpatialCriteria> clause)
        {
            return source.Spatial(field(new DynamicSpatialFieldFactory<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions)), clause);
        }

        /// <inheritdoc cref="Spatial{T}(IQueryable{T}, Expression{Func{T, object}}, Func{SpatialCriteriaFactory, SpatialCriteria})"/>
        /// <param name="field">Dynamic spatial field used for querying.</param>
        public static IRavenQueryable<T> Spatial<T>(this IQueryable<T> source, DynamicSpatialField field, Func<SpatialCriteriaFactory, SpatialCriteria> clause)
        {
            var currentMethod = Methods<T>.SpatialByField;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(field), Expression.Constant(clause)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(Func{DynamicSpatialFieldFactory{T}, DynamicSpatialField}, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, Func<DynamicSpatialFieldFactory<T>, DynamicSpatialField> field, double latitude, double longitude)
        {
            return source.OrderByDistance(field(new DynamicSpatialFieldFactory<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions)), latitude, longitude);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(DynamicSpatialField, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, DynamicSpatialField field, double latitude, double longitude)
        {
            var currentMethod = Methods<T>.OrderByDistanceToPoint;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(field), Expression.Constant(latitude), Expression.Constant(longitude)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(Expression{Func{T, object}}, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, Expression<Func<T, object>> path, double latitude, double longitude)
        {
            return OrderByDistance<T>(source, path, latitude, longitude, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(Expression{Func{T, object}}, double, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, Expression<Func<T, object>> path, double latitude, double longitude, double roundFactor)
        {
            return source.OrderByDistance(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), latitude, longitude, roundFactor);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(string, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, string fieldName, double latitude, double longitude)
        {
            return OrderByDistance<T>(source, fieldName, latitude, longitude, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(string, double, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, string fieldName, double latitude, double longitude, double roundFactor)
        {
            var currentMethod = Methods<T>.OrderByDistanceOfNameToPoint;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(
                Expression.Call(null, currentMethod, expression, 
                    Expression.Constant(fieldName), 
                    Expression.Constant(latitude), 
                    Expression.Constant(longitude), 
                    Expression.Constant(roundFactor)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(Func{DynamicSpatialFieldFactory{T}, DynamicSpatialField}, string)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, Func<DynamicSpatialFieldFactory<T>, DynamicSpatialField> field, string shapeWkt)
        {
            return source.OrderByDistance(field(new DynamicSpatialFieldFactory<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions)), shapeWkt);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(DynamicSpatialField, string)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, DynamicSpatialField field, string shapeWkt)
        {
            var currentMethod = Methods<T>.OrderByDistanceToShape;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(field), Expression.Constant(shapeWkt)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(Expression{Func{T, object}}, string)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, Expression<Func<T, object>> path, string shapeWkt)
        {
            return source.OrderByDistance(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), shapeWkt);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistance(string, string)"/>
        public static IOrderedQueryable<T> OrderByDistance<T>(this IQueryable<T> source, string fieldName, string shapeWkt)
        {
            var currentMethod = Methods<T>.OrderByDistanceOfNameToShape;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(fieldName), Expression.Constant(shapeWkt)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Func{DynamicSpatialFieldFactory{T}, DynamicSpatialField}, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Func<DynamicSpatialFieldFactory<T>, DynamicSpatialField> field, double latitude, double longitude)
        {
            return source.OrderByDistanceDescending(field(new DynamicSpatialFieldFactory<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions)), latitude, longitude);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(DynamicSpatialField, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, DynamicSpatialField field, double latitude, double longitude)
        {
            var currentMethod = Methods<T>.OrderByDistanceDescendingToPoint;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, 
                    Expression.Constant(field), 
                    Expression.Constant(latitude), 
                    Expression.Constant(longitude)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Expression{Func{T, object}}, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, double latitude, double longitude)
        {
            return OrderByDistanceDescending(source, path, latitude, longitude, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Expression{Func{T, object}}, double, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, double latitude, double longitude, double roundFactor)
        {
            return source.OrderByDistanceDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), latitude, longitude, roundFactor);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(string, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, string fieldName, double latitude, double longitude)
        {
            return OrderByDistanceDescending(source, fieldName, latitude, longitude, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(string, double, double, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, string fieldName, double latitude, double longitude, double roundFactor)
        {
            var currentMethod = Methods<T>.OrderByDistanceDescendingOfNameToPoint;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(
                Expression.Call(null, currentMethod, expression, 
                Expression.Constant(fieldName), 
                Expression.Constant(latitude), 
                Expression.Constant(longitude),
                Expression.Constant(roundFactor)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Func{DynamicSpatialFieldFactory{T}, DynamicSpatialField}, string)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Func<DynamicSpatialFieldFactory<T>, DynamicSpatialField> field, string shapeWkt)
        {
            return source.OrderByDistanceDescending(field(new DynamicSpatialFieldFactory<T>(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions)), shapeWkt);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(DynamicSpatialField, string)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, DynamicSpatialField field, string shapeWkt)
        {
            var currentMethod = Methods<T>.OrderByDistanceDescendingToShape;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(field), Expression.Constant(shapeWkt)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Expression{Func{T, object}}, string)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, string shapeWkt)
        {
            return OrderByDistanceDescending(source, path, shapeWkt, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(Expression{Func{T, object}}, string, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, string shapeWkt, double roundFactor)
        {
            return source.OrderByDistanceDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), shapeWkt, roundFactor);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(string, string)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, string fieldName, string shapeWkt)
        {
            return OrderByDistanceDescending<T>(source, fieldName, shapeWkt, 0);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDistanceDescending(string, string, double)"/>
        public static IOrderedQueryable<T> OrderByDistanceDescending<T>(this IQueryable<T> source, string fieldName, string shapeWkt, double roundFactor)
        {
            var currentMethod = Methods<T>.OrderByDistanceDescendingOfNameToShape;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(
                Expression.Call(null, currentMethod, expression, 
                    Expression.Constant(fieldName), 
                    Expression.Constant(shapeWkt),
                    Expression.Constant(roundFactor)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy{TValue}(Expression{Func{T, TValue}}, string)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, Expression<Func<T, object>> path, string sorterName)
        {
            return source.OrderBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), sorterName);
        }
        
        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy(string, string)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, string path, string sorterName)
        {
            var currentMethod = Methods<T>.OrderByWithSorter;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(sorterName)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy{TValue}(Expression{Func{T, TValue}}, OrderingType)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, Expression<Func<T, object>> path, OrderingType ordering = OrderingType.String)
        {
            return source.OrderBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), ordering);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy{TValue}(Expression{Func{T, TValue}}, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, Expression<Func<T, object>> path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            return source.OrderBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), nulls, ordering);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy(string, OrderingType)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, string path, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.OrderBy;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderBy(string, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> OrderBy<T>(this IQueryable<T> source, string path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.OrderByWithNulls;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(nulls), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending{TValue}(Expression{Func{T, TValue}}, string)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, string sorterName)
        {
            return source.OrderByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), sorterName);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending(string, string)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, string path, string sorterName)
        {
            if (string.IsNullOrWhiteSpace(sorterName))
                throw new ArgumentNullException(nameof(sorterName));

            var currentMethod = Methods<T>.OrderByDescendingWithSorter;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(sorterName)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending{TValue}(Expression{Func{T, TValue}}, OrderingType)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, OrderingType ordering = OrderingType.String)
        {
            return source.OrderByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), ordering);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending{TValue}(Expression{Func{T, TValue}}, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, Expression<Func<T, object>> path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            return source.OrderByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), nulls, ordering);
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending(string, OrderingType)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, string path, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.OrderByDescending;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IDocumentQueryBase{T, TSelf}.OrderByDescending(string, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> OrderByDescending<T>(this IQueryable<T> source, string path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.OrderByDescendingWithNulls;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(nulls), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <summary>
        /// Performs secondary sorting of query results in ascending order.
        /// </summary>
        /// <param name="path">Path to the field to order the query results by.</param>
        /// <param name="sorterName">Name of the custom sorter to be used.</param>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, string sorterName)
        {
            return source.ThenBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), sorterName);
        }

        /// <inheritdoc cref="ThenBy{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, string)"/>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, string path, string sorterName)
        {
            var currentMethod = Methods<T>.ThenByWithSorter;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(sorterName)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="ThenBy{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, string)"/>
        /// <param name="ordering">Ordering type. Default: OrderingType.String.</param>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, OrderingType ordering = OrderingType.String)
        {
            return source.ThenBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), ordering);
        }

        /// <inheritdoc cref="ThenBy{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, OrderingType)"/>
        /// <param name="nulls">Placement of null values. Default: <see cref="NullsOrdering.Default"/>.</param>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            return source.ThenBy(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), nulls, ordering);
        }

        /// <inheritdoc cref="ThenBy{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, OrderingType)"/>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, string path, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.ThenBy;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="ThenBy{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> ThenBy<T>(this IOrderedQueryable<T> source, string path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.ThenByWithNulls;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(nulls), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <summary>
        /// Performs secondary sorting of query results in descending order.
        /// </summary>
        /// <param name="path">Path to the field to order the query results by.</param>
        /// <param name="sorterName">Name of the custom sorter to be used.</param>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, string sorterName)
        {
            return source.ThenByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), sorterName);
        }

        /// <inheritdoc cref="ThenByDescending{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, string)"/>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, string path, string sorterName)
        {
            var currentMethod = Methods<T>.ThenByDescendingWithSorter;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(sorterName)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="ThenByDescending{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, string)"/>
        /// <param name="ordering">Ordering type. Default: OrderingType.String.</param>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, OrderingType ordering = OrderingType.String)
        {
            return source.ThenByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), ordering);
        }

        /// <inheritdoc cref="ThenByDescending{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, OrderingType)"/>
        /// <param name="nulls">Placement of null values. Default: <see cref="NullsOrdering.Default"/>.</param>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, Expression<Func<T, object>> path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            return source.ThenByDescending(path.ToPropertyPath(((IRavenQueryProvider)source.Provider).QueryGenerator.Conventions), nulls, ordering);
        }

        /// <inheritdoc cref="ThenByDescending{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, OrderingType)"/>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, string path, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.ThenByDescending;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="ThenByDescending{T}(IOrderedQueryable{T}, Expression{Func{T, object}}, NullsOrdering, OrderingType)"/>
        public static IOrderedQueryable<T> ThenByDescending<T>(this IOrderedQueryable<T> source, string path, NullsOrdering nulls, OrderingType ordering = OrderingType.String)
        {
            var currentMethod = Methods<T>.ThenByDescendingWithNulls;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(path), Expression.Constant(nulls), Expression.Constant(ordering)));
            return (IOrderedQueryable<T>)queryable;
        }

        /// <inheritdoc cref="MoreLikeThisBase" />
        /// <param name="moreLikeThis">Configure MoreLikeThis. You can use: <see cref="MoreLikeThisUsingDocumentForQuery{T}"/>, <see cref="MoreLikeThisUsingDocumentForDocumentQuery{T}"/>, <see cref="MoreLikeThisUsingAnyDocument"/> or <see cref="MoreLikeThisUsingDocument"/>.</param>
        public static IRavenQueryable<T> MoreLikeThis<T>(this IQueryable<T> source, MoreLikeThisBase moreLikeThis)
        {
            var currentMethod = Methods<T>.MoreLikeThis;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(moreLikeThis)));
            return (IRavenQueryable<T>)queryable;
        }

        /// <inheritdoc cref="IMoreLikeThisBuilder{T}" />
        /// <param name="builder">Configure MoreLikeThis by builder.</param>
        public static IRavenQueryable<T> MoreLikeThis<T>(this IQueryable<T> source, Action<IMoreLikeThisBuilder<T>> builder)
        {
            var f = new MoreLikeThisBuilder<T>();
            builder.Invoke(f);

            return source.MoreLikeThis(f.MoreLikeThis);
        }

        /// <inheritdoc cref="RavenQueryProvider{T}.ToDocumentQuery{TResult}(Expression)"/>
        public static IDocumentQuery<T> ToDocumentQuery<T>(this IQueryable<T> source)
        {
            var expression = ConvertExpressionIfNecessary(source);

            var results = source.Provider.CreateQuery<T>(expression);

            var ravenQueryInspector = (RavenQueryInspector<T>)results;

            return ravenQueryInspector.GetDocumentQuery();
        }

        /// <inheritdoc cref="RavenQueryProvider{T}.ToAsyncDocumentQuery{TResult}(Expression)"/>
        public static IAsyncDocumentQuery<T> ToAsyncDocumentQuery<T>(this IQueryable<T> source)
        {
            var expression = ConvertExpressionIfNecessary(source);

            var results = source.Provider.CreateQuery<T>(expression);

            var ravenQueryInspector = (RavenQueryInspector<T>)results;

            return ravenQueryInspector.GetAsyncDocumentQuery();
        }

        /// <inheritdoc cref="IPagingDocumentQueryBase{T, TSelf}.Skip(long)"/>
        public static IRavenQueryable<T> Skip<T>(this IQueryable<T> source, long count)
        {
            var currentMethod = Methods<T>.Skip;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(count)));
            return (IRavenQueryable<T>)queryable;
        }
        
        /// <summary>
        /// Performs vector search on text data, by queried text.
        /// </summary>
        /// <param name="textFieldFactory">Factory creating textual vector field for indexing purposes.</param>
        /// <param name="textValueFactory">Factory preparing queried data to be used in vector search.</param>
        /// <param name="minimumSimilarity">Minimum similarity between queried text and text stored in a document to be matched by the query.</param>
        /// <param name="numberOfCandidates">Number of candidate nodes for HNSW algorithm. The bigger the value, the more accurate search will be performed for the cost of more computation.</param>
        /// <param name="isExact">Defines whether vector search will be performed in approximate or exact manner.</param>
        public static IRavenQueryable<T> VectorSearch<T>(this IQueryable<T> source, Func<IVectorFieldFactory<T>, IVectorEmbeddingTextField> textFieldFactory, Action<IVectorEmbeddingTextFieldValueFactory> textValueFactory, float? minimumSimilarity = null, int? numberOfCandidates = null, bool isExact = Constants.VectorSearch.DefaultIsExact)
        {
            var fieldBuilder = new VectorEmbeddingFieldFactory<T>();
            var valueBuilder = new VectorFieldValueFactory();

            textFieldFactory.Invoke(fieldBuilder);
            textValueFactory.Invoke(valueBuilder);

            return VectorSearch(source, fieldBuilder, valueBuilder, minimumSimilarity, numberOfCandidates, isExact);
        }
        
        /// <summary>
        /// Performs vector search on embedding data, by queried embedding.
        /// </summary>
        /// <param name="embeddingFieldFactory">Factory creating embedding vector field for indexing purposes.</param>
        /// <param name="embeddingValueFactory">Factory preparing queried data to be used in vector search.</param>
        /// <param name="minimumSimilarity">Minimum similarity between queried embedding and embedding stored in a document to be matched by the query.</param>
        /// <param name="numberOfCandidates">Number of candidate nodes for HNSW algorithm. The bigger the value, the more accurate search will be performed for the cost of more computation.</param>
        /// <param name="isExact">Defines whether vector search will be performed in approximate or exact manner.</param>
        public static IRavenQueryable<T> VectorSearch<T>(this IQueryable<T> source, Func<IVectorFieldFactory<T>, IVectorEmbeddingField> embeddingFieldFactory, Action<IVectorEmbeddingFieldValueFactory> embeddingValueFactory, float? minimumSimilarity = null, int? numberOfCandidates = null, bool isExact = Constants.VectorSearch.DefaultIsExact)
        {
            var fieldBuilder = new VectorEmbeddingFieldFactory<T>();
            var valueBuilder = new VectorFieldValueFactory();

            embeddingFieldFactory.Invoke(fieldBuilder);
            embeddingValueFactory.Invoke(valueBuilder);

            return VectorSearch(source, fieldBuilder, valueBuilder, minimumSimilarity, numberOfCandidates, isExact);
        }
        
        /// <summary>
        /// Performs vector search on existing vector field.
        /// </summary>
        /// <param name="embeddingFieldFactory">Factory using existing, already indexed vector field.</param>
        /// <param name="embeddingValueFactory">Factory preparing queried data to be used in vector search.</param>
        /// <param name="minimumSimilarity">Minimum similarity between queried value and indexed value of a document to be matched by the query.</param>
        /// <param name="numberOfCandidates">Number of candidate nodes for HNSW algorithm. The bigger the value, the more accurate search will be performed for the cost of more computation.</param>
        /// <param name="isExact">Defines whether vector search will be performed in approximate or exact manner.</param>
        public static IRavenQueryable<T> VectorSearch<T>(this IQueryable<T> source, Func<IVectorFieldFactory<T>, IVectorField> embeddingFieldFactory, Action<IVectorFieldValueFactory> embeddingValueFactory, float? minimumSimilarity = null, int? numberOfCandidates = null, bool isExact = Constants.VectorSearch.DefaultIsExact)
        {
            var fieldBuilder = new VectorEmbeddingFieldFactory<T>();
            var valueBuilder = new VectorFieldValueFactory();

            embeddingFieldFactory.Invoke(fieldBuilder);
            embeddingValueFactory.Invoke(valueBuilder);

            return VectorSearch(source, fieldBuilder, valueBuilder, minimumSimilarity, numberOfCandidates, isExact);
        }
        
        private static IRavenQueryable<T> VectorSearch<T>(this IQueryable<T> source, IVectorEmbeddingFieldFactoryAccessor embeddingFieldFactory, IVectorFieldValueFactoryAccessor embeddingValueFactory, float? minimumSimilarity = null, int? numberOfCandidates = null, bool isExact = Constants.VectorSearch.DefaultIsExact)
        {
            var currentMethod = Methods<T>.VectorSearch;
            var expression = ConvertExpressionIfNecessary(source);

            var queryable = source.Provider.CreateQuery(Expression.Call(null, currentMethod, expression, Expression.Constant(embeddingFieldFactory), Expression.Constant(embeddingValueFactory), Expression.Constant(minimumSimilarity, typeof(float?)), Expression.Constant(numberOfCandidates, typeof(int?)), Expression.Constant(isExact)));

            return (IRavenQueryable<T>)queryable;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Expression ConvertExpressionIfNecessary<T>(IQueryable<T> source)
        {
            var expression = source.Expression;
            if (expression.Type != typeof(IRavenQueryable<T>))
                expression = Expression.Convert(expression, typeof(IRavenQueryable<T>));

            return expression;
        }
        private static class Methods<T>
        {
            private static MethodInfo _aggregateBy;
            internal static MethodInfo AggregateBy => _aggregateBy ??= MethodOf(() => LinqExtensions.AggregateBy<T>(default(IQueryable<T>), default(FacetBase)));

            private static MethodInfo _aggregateUsing;
            internal static MethodInfo AggregateUsing => _aggregateUsing ??= MethodOf(() => LinqExtensions.AggregateUsing<T>(default(IQueryable<T>), default(string)));

            private static MethodInfo _filter;
            internal static MethodInfo Filter => _filter ??= MethodOf(() => LinqExtensions.Filter<T>(default(IQueryable<T>), default(Expression<Func<T, bool>>), default(int)));

            private static MethodInfo _filterRavenQueryable;
            internal static MethodInfo FilterRavenQueryable => _filterRavenQueryable ??= MethodOf(() => LinqExtensions.Filter<T>(default(IRavenQueryable<T>), default(Expression<Func<T, bool>>), default(int)));

            private static MethodInfo _includePath;
            internal static MethodInfo IncludePath => _includePath ??= MethodOf(() => LinqExtensions.Include<T>(default(IQueryable<T>), default(string)));

            private static MethodInfo _includeWithBuilder;
            internal static MethodInfo IncludeWithBuilder => _includeWithBuilder ??= MethodOf(() => LinqExtensions.Include<T>(default(IQueryable<T>), default(IncludeBuilder)));

            private static MethodInfo _intersect;
            internal static MethodInfo Intersect => _intersect ??= MethodOf(() => LinqExtensions.Intersect<T>(default(IQueryable<T>)));

            private static MethodInfo _moreLikeThis;
            internal static MethodInfo MoreLikeThis => _moreLikeThis ??= MethodOf(() => LinqExtensions.MoreLikeThis<T>(default(IQueryable<T>), default(MoreLikeThisBase)));

            private static MethodInfo _orderBy;
            internal static MethodInfo OrderBy => _orderBy ??= MethodOf(() => LinqExtensions.OrderBy<T>(default(IQueryable<T>), default(string), default(OrderingType)));

            private static MethodInfo _orderByDescending;
            internal static MethodInfo OrderByDescending => _orderByDescending ??= MethodOf(() => LinqExtensions.OrderByDescending<T>(default(IQueryable<T>), default(string), default(OrderingType)));

            private static MethodInfo _orderByDescendingWithNulls;
            internal static MethodInfo OrderByDescendingWithNulls => _orderByDescendingWithNulls ??= MethodOf(() => LinqExtensions.OrderByDescending<T>(default(IQueryable<T>), default(string), default(NullsOrdering), default(OrderingType)));

            private static MethodInfo _orderByDescendingWithSorter;
            internal static MethodInfo OrderByDescendingWithSorter => _orderByDescendingWithSorter ??= MethodOf(() => LinqExtensions.OrderByDescending<T>(default(IQueryable<T>), default(string), default(string)));

            private static MethodInfo _orderByDistanceDescendingOfNameToPoint;
            internal static MethodInfo OrderByDistanceDescendingOfNameToPoint => _orderByDistanceDescendingOfNameToPoint ??= MethodOf(() => LinqExtensions.OrderByDistanceDescending<T>(default(IQueryable<T>), default(string), default(double), default(double), default(double)));

            private static MethodInfo _orderByDistanceDescendingOfNameToShape;
            internal static MethodInfo OrderByDistanceDescendingOfNameToShape => _orderByDistanceDescendingOfNameToShape ??= MethodOf(() => LinqExtensions.OrderByDistanceDescending<T>(default(IQueryable<T>), default(string), default(string), default(double)));

            private static MethodInfo _orderByDistanceDescendingToPoint;
            internal static MethodInfo OrderByDistanceDescendingToPoint => _orderByDistanceDescendingToPoint ??= MethodOf(() => LinqExtensions.OrderByDistanceDescending<T>(default(IQueryable<T>), default(DynamicSpatialField), default(double), default(double)));

            private static MethodInfo _orderByDistanceDescendingToShape;
            internal static MethodInfo OrderByDistanceDescendingToShape => _orderByDistanceDescendingToShape ??= MethodOf(() => LinqExtensions.OrderByDistanceDescending<T>(default(IQueryable<T>), default(DynamicSpatialField), default(string)));

            private static MethodInfo _orderByDistanceOfNameToPoint;
            internal static MethodInfo OrderByDistanceOfNameToPoint => _orderByDistanceOfNameToPoint ??= MethodOf(() => LinqExtensions.OrderByDistance<T>(default(IQueryable<T>), default(string), default(double), default(double), default(double)));

            private static MethodInfo _orderByDistanceOfNameToShape;
            internal static MethodInfo OrderByDistanceOfNameToShape => _orderByDistanceOfNameToShape ??= MethodOf(() => LinqExtensions.OrderByDistance<T>(default(IQueryable<T>), default(string), default(string)));

            private static MethodInfo _orderByDistanceToPoint;
            internal static MethodInfo OrderByDistanceToPoint => _orderByDistanceToPoint ??= MethodOf(() => LinqExtensions.OrderByDistance<T>(default(IQueryable<T>), default(DynamicSpatialField), default(double), default(double)));

            private static MethodInfo _orderByDistanceToShape;
            internal static MethodInfo OrderByDistanceToShape => _orderByDistanceToShape ??= MethodOf(() => LinqExtensions.OrderByDistance<T>(default(IQueryable<T>), default(DynamicSpatialField), default(string)));

            private static MethodInfo _orderByScore;
            internal static MethodInfo OrderByScore => _orderByScore ??= MethodOf(() => LinqExtensions.OrderByScore<T>(default(IQueryable<T>)));

            private static MethodInfo _orderByScoreDescending;
            internal static MethodInfo OrderByScoreDescending => _orderByScoreDescending ??= MethodOf(() => LinqExtensions.OrderByScoreDescending<T>(default(IQueryable<T>)));

            private static MethodInfo _orderByWithNulls;
            internal static MethodInfo OrderByWithNulls => _orderByWithNulls ??= MethodOf(() => LinqExtensions.OrderBy<T>(default(IQueryable<T>), default(string), default(NullsOrdering), default(OrderingType)));

            private static MethodInfo _orderByWithSorter;
            internal static MethodInfo OrderByWithSorter => _orderByWithSorter ??= MethodOf(() => LinqExtensions.OrderBy<T>(default(IQueryable<T>), default(string), default(string)));

            private static MethodInfo _search;
            internal static MethodInfo Search => _search ??= MethodOf(() => LinqExtensions.Search<T>(default(IQueryable<T>), default(Expression<Func<T, object>>), default(string), default(decimal), default(SearchOptions), default(SearchOperator)));

            private static MethodInfo _skip;
            internal static MethodInfo Skip => _skip ??= MethodOf(() => LinqExtensions.Skip<T>(default(IQueryable<T>), default(long)));

            private static MethodInfo _spatialByField;
            internal static MethodInfo SpatialByField => _spatialByField ??= MethodOf(() => LinqExtensions.Spatial<T>(default(IQueryable<T>), default(DynamicSpatialField), default(Func<SpatialCriteriaFactory, SpatialCriteria>)));

            private static MethodInfo _spatialByName;
            internal static MethodInfo SpatialByName => _spatialByName ??= MethodOf(() => LinqExtensions.Spatial<T>(default(IQueryable<T>), default(string), default(Func<SpatialCriteriaFactory, SpatialCriteria>)));

            private static MethodInfo _suggestUsing;
            internal static MethodInfo SuggestUsing => _suggestUsing ??= MethodOf(() => LinqExtensions.SuggestUsing<T>(default(IQueryable<T>), default(SuggestionBase)));

            private static MethodInfo _thenBy;
            internal static MethodInfo ThenBy => _thenBy ??= MethodOf(() => LinqExtensions.ThenBy<T>(default(IOrderedQueryable<T>), default(string), default(OrderingType)));

            private static MethodInfo _thenByDescending;
            internal static MethodInfo ThenByDescending => _thenByDescending ??= MethodOf(() => LinqExtensions.ThenByDescending<T>(default(IOrderedQueryable<T>), default(string), default(OrderingType)));

            private static MethodInfo _thenByDescendingWithNulls;
            internal static MethodInfo ThenByDescendingWithNulls => _thenByDescendingWithNulls ??= MethodOf(() => LinqExtensions.ThenByDescending<T>(default(IOrderedQueryable<T>), default(string), default(NullsOrdering), default(OrderingType)));

            private static MethodInfo _thenByDescendingWithSorter;
            internal static MethodInfo ThenByDescendingWithSorter => _thenByDescendingWithSorter ??= MethodOf(() => LinqExtensions.ThenByDescending<T>(default(IOrderedQueryable<T>), default(string), default(string)));

            private static MethodInfo _thenByScore;
            internal static MethodInfo ThenByScore => _thenByScore ??= MethodOf(() => LinqExtensions.ThenByScore<T>(default(IOrderedQueryable<T>)));

            private static MethodInfo _thenByScoreDescending;
            internal static MethodInfo ThenByScoreDescending => _thenByScoreDescending ??= MethodOf(() => LinqExtensions.ThenByScoreDescending<T>(default(IOrderedQueryable<T>)));

            private static MethodInfo _thenByWithNulls;
            internal static MethodInfo ThenByWithNulls => _thenByWithNulls ??= MethodOf(() => LinqExtensions.ThenBy<T>(default(IOrderedQueryable<T>), default(string), default(NullsOrdering), default(OrderingType)));

            private static MethodInfo _thenByWithSorter;
            internal static MethodInfo ThenByWithSorter => _thenByWithSorter ??= MethodOf(() => LinqExtensions.ThenBy<T>(default(IOrderedQueryable<T>), default(string), default(string)));

            private static MethodInfo _vectorSearch;
            internal static MethodInfo VectorSearch => _vectorSearch ??= MethodOf(() => LinqExtensions.VectorSearch<T>(default(IQueryable<T>), default(IVectorEmbeddingFieldFactoryAccessor), default(IVectorFieldValueFactoryAccessor), default(float?), default(int?), default(bool)));

            private static MethodInfo _where;
            internal static MethodInfo Where => _where ??= MethodOf(() => LinqExtensions.Where<T>(default(IQueryable<T>), default(Expression<Func<T, bool>>), default(bool)));

            private static MethodInfo _whereWithIndex;
            internal static MethodInfo WhereWithIndex => _whereWithIndex ??= MethodOf(() => LinqExtensions.Where<T>(default(IQueryable<T>), default(Expression<Func<T, int, bool>>), default(bool)));
        }

        private static class Methods<TSource, TKey>
        {
            private static MethodInfo _groupByArrayContent;
            internal static MethodInfo GroupByArrayContent => _groupByArrayContent ??= MethodOf(() => LinqExtensions.GroupByArrayContent<TSource, TKey>(default(IQueryable<TSource>), default(Expression<Func<TSource, IEnumerable<TKey>>>)));

            private static MethodInfo _groupByArrayValues;
            internal static MethodInfo GroupByArrayValues => _groupByArrayValues ??= MethodOf(() => LinqExtensions.GroupByArrayValues<TSource, TKey>(default(IQueryable<TSource>), default(Expression<Func<TSource, IEnumerable<TKey>>>)));
        }

        private static MethodInfo MethodOf(Expression<Action> call)
        {
            return ((MethodCallExpression)call.Body).Method;
        }
    }
}