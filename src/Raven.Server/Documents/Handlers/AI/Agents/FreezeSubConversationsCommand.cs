using System;
using System.Collections.Generic;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Force-creates revisions of a conversation's sub-conversations, leaving the root alone.
/// Run before the turn, because a sub-conversation persists itself while the turn is in flight.
/// </summary>
internal sealed class FreezeSubConversationsCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;

    public Dictionary<string, string> SubRevisions { get; private set; }

    public FreezeSubConversationsCommand(DocumentDatabase database, string conversationId)
    {
        _database = database;
        _conversationId = conversationId;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        SubRevisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        CreateConversationSnapshotCommand.CollectSubConversationRevisions(_database, context, _conversationId, _conversationId, SubRevisions);

        return SubRevisions.Count;
    }

    public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
    {
        return new FreezeSubConversationsCommandDto { ConversationId = _conversationId };
    }

    internal class FreezeSubConversationsCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, FreezeSubConversationsCommand>
    {
        public string ConversationId;

        public FreezeSubConversationsCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new FreezeSubConversationsCommand(database, ConversationId);
        }
    }
}
