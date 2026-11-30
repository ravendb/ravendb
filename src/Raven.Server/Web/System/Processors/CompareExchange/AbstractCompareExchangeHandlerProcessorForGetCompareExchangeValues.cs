using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.Extensions.Primitives;
using Raven.Client.Documents.Session;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Web.System.Processors.CompareExchange;

internal abstract class AbstractCompareExchangeHandlerProcessorForGetCompareExchangeValues<TRequestHandler, TOperationContext> : AbstractDatabaseHandlerProcessor<TRequestHandler, TOperationContext>
    where TRequestHandler : AbstractDatabaseRequestHandler<TOperationContext>
    where TOperationContext : JsonOperationContext
{
    private readonly AbstractCompareExchangeStorage _compareExchangeStorage;

    protected AbstractCompareExchangeHandlerProcessorForGetCompareExchangeValues([NotNull] TRequestHandler requestHandler, [NotNull] AbstractCompareExchangeStorage compareExchangeStorage) : base(requestHandler)
    {
        _compareExchangeStorage = compareExchangeStorage ?? throw new ArgumentNullException(nameof(compareExchangeStorage));
    }

    public override async ValueTask ExecuteAsync()
    {
        var keys = RequestHandler.GetStringValuesQueryString("key", required: false);
        if (keys.Count > 0)
        {
            var clusterWideTx = RequestHandler.GetStringQueryString("txMode", required: false) == nameof(TransactionMode.ClusterWide);
            await GetCompareExchangeValuesByKeyAsync(keys, clusterWideTx);
            return;
        }

        using (ClusterContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            await GetCompareExchangeValues(context);
        }
    }

    /// <summary>
    /// For a cluster-wide read, the highest atomic guard index the database applied: a guard above it belongs to a cluster
    /// transaction whose documents are not written yet. Null when there is no such limit.
    /// </summary>
    protected virtual long? GetMaxAtomicGuardIndex() => null;

    protected virtual async ValueTask GetCompareExchangeValuesByKeyAsync(StringValues keys, bool clusterWideTx)
    {
        var sw = Stopwatch.StartNew();

        // read before the cluster transaction opens, as the documents GET does
        var maxAtomicGuardIndex = clusterWideTx ? GetMaxAtomicGuardIndex() : null;

        using (ClusterContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            var items = new List<(string Key, long Index, BlittableJsonReaderObject Value)>(keys.Count);
            foreach (var key in keys)
            {
                var item = _compareExchangeStorage.GetCompareExchangeValue(context, key, maxAtomicGuardIndex);
                items.Add((key, item.Index, item.Value));
            }

            await WriteCompareExchangeValuesByKeyAsync(context, items, sw);
        }
    }

    protected AbstractCompareExchangeStorage CompareExchangeStorage => _compareExchangeStorage;

    private async Task GetCompareExchangeValues(ClusterOperationContext context)
    {
        var sw = Stopwatch.StartNew();

        var start = RequestHandler.GetStart();
        var pageSize = RequestHandler.GetPageSize();

        var startsWithKey = RequestHandler.GetStringQueryString("startsWith", false);
        var items = _compareExchangeStorage.GetCompareExchangeValuesStartsWith(context, startsWithKey, start, pageSize);

        var numberOfResults = 0;
        long totalDocumentsSizeInBytes = 0;
        await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
        {
            writer.WriteStartObject();

            writer.WriteArray(context, "Results", items,
                (textWriter, operationContext, item) =>
                {
                    numberOfResults++;
                    totalDocumentsSizeInBytes += item.Value?.Size ?? 0;
                    operationContext.Write(textWriter, new DynamicJsonValue
                    {
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Key)] = item.Key.Key,
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Value)] = item.Value,
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Index)] = item.Index
                    });
                });

            writer.WriteEndObject();
        }

        RequestHandler.AddPagingPerformanceHint(PagingOperationType.CompareExchange, nameof(AbstractCompareExchangeStorage.GetCompareExchangeValuesStartsWith),
            HttpContext.Request.QueryString.Value, numberOfResults, pageSize, sw.ElapsedMilliseconds, totalDocumentsSizeInBytes);
    }

    protected async Task WriteCompareExchangeValuesByKeyAsync(JsonOperationContext context, List<(string Key, long Index, BlittableJsonReaderObject Value)> items, Stopwatch sw)
    {
        if (items.Count == 1 && items[0].Value == null)
        {
            HttpContext.Response.StatusCode = (int)HttpStatusCode.NotFound;
            return;
        }

        var numberOfResults = 0;
        long totalDocumentsSizeInBytes = 0;
        await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
        {
            writer.WriteStartObject();

            writer.WriteArray(context, "Results", items,
                (textWriter, operationContext, item) =>
                {
                    numberOfResults++;
                    totalDocumentsSizeInBytes += item.Value?.Size ?? 0;

                    operationContext.Write(textWriter, new DynamicJsonValue
                    {
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Key)] = item.Key,
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Value)] = item.Value,
                        [nameof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem.Index)] = item.Index
                    });
                });

            writer.WriteEndObject();
        }

        RequestHandler.AddPagingPerformanceHint(PagingOperationType.CompareExchange, nameof(GetCompareExchangeValuesByKeyAsync), HttpContext.Request.QueryString.Value,
            numberOfResults, items.Count, sw.ElapsedMilliseconds, totalDocumentsSizeInBytes);
    }
}
