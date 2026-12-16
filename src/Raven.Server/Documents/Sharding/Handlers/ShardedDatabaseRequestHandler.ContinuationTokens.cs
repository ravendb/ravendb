using Raven.Server.Documents.Sharding.Handlers.ContinuationTokens;
using Raven.Server.Json;
using Sparrow.Json;

namespace Raven.Server.Documents.Sharding.Handlers
{
    public abstract partial class ShardedDatabaseRequestHandler
    {
        public sealed class ShardedContinuationTokensHandler
        {
            private readonly ShardedDatabaseRequestHandler _handler;

            public ShardedContinuationTokensHandler(ShardedDatabaseRequestHandler handler)
            {
                _handler = handler;
            }

            public ShardedPagingContinuation GetOrCreateContinuationToken(JsonOperationContext context)
            {
                return GetOrCreateContinuationToken(context, _handler.GetStart(), _handler.GetPageSize());
            }

            public ShardedPagingContinuation GetOrCreateContinuationToken(JsonOperationContext context, int start, int pageSize)
            {
                var qToken = _handler.GetStringQueryString(ContinuationToken.ContinuationTokenQueryString, required: false);
                var token = ContinuationToken.FromBase64(context, qToken, JsonDeserializationServer.ShardedPagingContinuation) ??
                            new ShardedPagingContinuation(_handler.DatabaseContext, start, pageSize);
                return token;
            }
        }
    }
}
