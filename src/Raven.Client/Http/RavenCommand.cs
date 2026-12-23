using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Conventions;
using Raven.Client.Extensions;
using Raven.Client.Http.Behaviors;
using Raven.Client.Json;
using Raven.Client.Util;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Http
{
    public abstract class RavenCommand : RavenCommand<object>
    {
        protected RavenCommand()
        {
            ResponseType = RavenCommandResponseType.Empty;
        }

        protected RavenCommand(RavenCommand copy) : base(copy)
        {
            IsReadRequest = copy.IsReadRequest;
        }

        public override bool IsReadRequest { get; } = false;
    }

    public enum ResponseDisposeHandling
    {
        Manually,
        Automatic
    }

    public interface IBroadcast
    {
        IBroadcast PrepareToBroadcast(JsonOperationContext context, DocumentConventions conventions);
    }
    public interface IRaftCommand
    {
        string RaftUniqueRequestId { get; }
    }

    public abstract class RavenCommand<TResult>
    {
        public CancellationToken CancellationToken = CancellationToken.None;

        public Dictionary<ServerNode, Exception> FailedNodes;

        public TResult Result;
        public abstract bool IsReadRequest { get; }

        public HttpStatusCode StatusCode;

        public virtual RavenCommandResponseType ResponseType { get; protected internal set; }

        public virtual TimeSpan? Timeout { get; protected internal set; }
        public virtual bool CanCache { get; protected internal set; }
        public virtual bool CanCacheAggressively { get; protected internal set; }
        internal virtual bool CanReadFromCache { get; set; } = true;
        public virtual string SelectedNodeTag { get; protected internal set; }
        internal virtual int? SelectedShardNumber { get; set; }

        public int NumberOfAttempts { get; internal set; }

        internal long FailoverTopologyEtag = -2;

        internal string Etag; // for NotModified use

        internal Action<HttpRequestMessage> ModifyRequest;

        internal Func<string, string> ModifyUrl;

        internal AbstractCommandResponseBehavior ResponseBehavior = DefaultCommandResponseBehavior.Instance;

        protected RavenCommand(RavenCommand<TResult> copy)
        {
            CancellationToken = copy.CancellationToken;
            Timeout = copy.Timeout;
            CanCache = copy.CanCache;
            CanReadFromCache = copy.CanReadFromCache;
            CanCacheAggressively = copy.CanCacheAggressively;
            SelectedNodeTag = copy.SelectedNodeTag;
            SelectedShardNumber = copy.SelectedShardNumber;
            ResponseType = copy.ResponseType;
        }

        protected RavenCommand()
        {
            ResponseType = RavenCommandResponseType.Object;
            CanCache = true;
            CanCacheAggressively = true;
        }

        public abstract HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url);

        public virtual void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            if (ResponseType == RavenCommandResponseType.Empty ||
                ResponseType == RavenCommandResponseType.Raw)
                ThrowInvalidResponse();

            throw new InvalidOperationException($"'{GetType()}' command must override the SetResponse method which expects response with the following type: {ResponseType}.");
        }

        public virtual async Task<HttpResponseMessage> SendAsync(HttpClient client, HttpRequestMessage request, CancellationToken token)
        {
            // We must use HttpCompletionOption.ResponseHeadersRead otherwise the client will buffer the response
            // and we'll get OutOfMemoryException in huge responses (> 2GB).
            HttpResponseMessage response = null;
            try
            {
                response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token).ConfigureAwait(false);
                return response;
            }
            finally
            {
                if (request.Content is BlittableJsonContent bjc)
                {
                    var requestBodyTask = bjc.EnsureCompletedAsync();

                    if (requestBodyTask.IsCompleted == false)
                        await WaitForRequestBodyAsync(bjc, requestBodyTask, response, token).ConfigureAwait(false);
                }
            }
        }

        // Over HTTP/2 a server can respond before reading the whole body and never read the rest
        private static async Task WaitForRequestBodyAsync(BlittableJsonContent content, Task requestBodyTask, HttpResponseMessage response, CancellationToken token)
        {
            if (response == null)
            {
                await requestBodyTask.ConfigureAwait(false);
                return;
            }

            Task bufferResponseTask = null;
            try
            {
                if (response.IsSuccessStatusCode == false)
                {
                    bufferResponseTask = response.Content.LoadIntoBufferAsync();
                    await bufferResponseTask.WithCancellation(token).ConfigureAwait(false);

                    content.AbortUpload();
                    await BlittableJsonContent.WaitForAbortedUploadAsync(requestBodyTask, response.RequestMessage?.RequestUri, token).ConfigureAwait(false);
                }
                else
                {
                    await requestBodyTask.WithCancellation(token).ConfigureAwait(false);
                }
            }
            catch (Exception e)
            {
                content.AbortUpload();
                response.Dispose();

                await BlittableJsonContent.WaitForAbortedUploadAsync(requestBodyTask, response.RequestMessage?.RequestUri, CancellationToken.None).ConfigureAwait(false);

                bufferResponseTask?.IgnoreUnobservedExceptions();

                if (token.IsCancellationRequested && e is OperationCanceledException or HttpRequestException)
                {
#if NETSTANDARD2_0 || NETSTANDARD2_1
                    throw new TaskCanceledException(BlittableJsonContent.OperationCanceledMessage, e);
#else
                    throw new TaskCanceledException(BlittableJsonContent.OperationCanceledMessage, e, token);
#endif
                }

                throw;
            }
        }

        public virtual void SetResponseRaw(HttpResponseMessage response, Stream stream, JsonOperationContext context)
        {
            throw new NotSupportedException($"When {nameof(ResponseType)} is set to Raw then please override this method to handle the response.");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected string UrlEncode(string value)
        {
            return WebUtility.UrlEncode(value);
        }

        public static void EnsureIsNotNullOrEmpty(string value, string name)
        {
            if (string.IsNullOrEmpty(value))
                throw new ArgumentException($"{name} cannot be null or empty", name);
        }

        public bool IsFailedWithNode(ServerNode node)
        {
            return FailedNodes != null && FailedNodes.ContainsKey(node);
        }

        public virtual async Task<ResponseDisposeHandling> ProcessResponse(JsonOperationContext context, HttpCache cache, HttpResponseMessage response, string url)
        {
            if (ResponseType == RavenCommandResponseType.Empty || response.StatusCode == HttpStatusCode.NoContent)
                return ResponseDisposeHandling.Automatic;

#if NETSTANDARD2_0
            using (var responseStream = await response.Content.ReadAsStreamWithZstdSupportAsync().ConfigureAwait(false))
#else
            await using (var responseStream = await response.Content.ReadAsStreamWithZstdSupportAsync().ConfigureAwait(false))
#endif
            {
                if (ResponseType == RavenCommandResponseType.Object)
                {
                    var contentLength = response.Content.Headers.ContentLength;
                    if (contentLength.HasValue && contentLength == 0)
                        return ResponseDisposeHandling.Automatic;

                    // we intentionally don't dispose the reader here, we'll be using it
                    // in the command, any associated memory will be released on context reset
                    await using (var stream = new StreamWithTimeout(responseStream))
                    {
                        var json = await context.ReadForMemoryAsync(stream, "response/object").ConfigureAwait(false);
                        if (cache != null && CanCache)
                        {
                            CacheResponse(cache, url, response, json);
                        }
                        SetResponse(context, json, fromCache: false);
                        return ResponseDisposeHandling.Automatic;
                    }
                }

                // We do not cache the stream response.
#if NETSTANDARD2_0
                using (var uncompressedStream = await RequestExecutor.ReadAsStreamUncompressedAsync(response).ConfigureAwait(false))
#else
                await using (var uncompressedStream = await RequestExecutor.ReadAsStreamUncompressedAsync(response).ConfigureAwait(false))
#endif
                await using (var stream = new StreamWithTimeout(uncompressedStream))
                    SetResponseRaw(response, stream, context);
            }
            return ResponseDisposeHandling.Automatic;
        }

        protected void CacheResponse(HttpCache cache, string url, HttpResponseMessage response, BlittableJsonReaderObject responseJson)
        {
            if (CanCache == false)
                return;

            var changeVector = response.GetEtagHeader();
            if (changeVector == null)
                return;

            cache.Set(url, changeVector, responseJson);
        }

        protected static void ThrowInvalidResponse()
        {
            throw new InvalidDataException("Response is invalid.");
        }

        protected static void ThrowInvalidJsonResponse(PeepingTomStream peepingTomStream)
        {
            UnmanagedJsonParserHelper.ThrowInvalidJsonResponse(peepingTomStream);
        }

        protected void AddChangeVectorIfNotNull(string changeVector, HttpRequestMessage request)
        {
#if DEBUG
            if (IsReadRequest)
            {
                if (ResponseType != RavenCommandResponseType.Raw)
                    throw new InvalidOperationException("No need to add the etag for Get requests as the request executor will add it.");

                throw new InvalidOperationException("Stream responses are not cached so not etag should be used.");
            }
#endif

            if (changeVector != null)
                request.Headers.TryAddWithoutValidation(Constants.Headers.IfMatch, $"\"{changeVector}\"");
        }

        public virtual void OnResponseFailure(HttpResponseMessage response)
        {
        }

        public virtual void OnBeforeRequest(HttpRequestMessage request)
        {
        }

        internal void SetTimeout(TimeSpan timeout)
        {
            Timeout = timeout;
        }
    }

    public enum RavenCommandResponseType
    {
        Empty,
        Object,
        Raw
    }
}
