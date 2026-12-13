using System.Collections.Generic;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Handlers.Batches.Commands;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents
{
    internal class PutConversationCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
    {
        public DocumentsStorage.PutOperationResults PutResult;

        private BlittableJsonReaderObject _conversationDoc;
        private readonly ConversationDocument _conversation;
        private readonly List<BlittableJsonReaderObject> _historyDocs;
        private readonly LazyStringValue _expectedChangeVector;
        private readonly DocumentDatabase _database;
        private readonly AiAgentConfiguration _configuration;
        private readonly bool _requireSnapshot;
        private CreateConversationSnapshotCommand _snapshot;

        public MergedBatchCommand Attachments { get; set; }

        public string SnapshotToken => _snapshot?.SnapshotToken;

        private const string AiAgentConversationHistoryIdPrefix = "ConversationHistory";

        public PutConversationCommand(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, bool requireSnapshot)
        {
            _conversation = conversation;
            _historyDocs = history;
            _expectedChangeVector = changeVector;
            _database = database;
            _configuration = configuration;
            _requireSnapshot = requireSnapshot;
        }

        protected override long ExecuteCmd(DocumentsOperationContext context)
        {
            if (_historyDocs != null)
            {
                foreach (var historyDoc in _historyDocs)
                {
                    var historyId = _database.DocumentsStorage.DocumentPut.BuildDocumentId($"{AiAgentConversationHistoryIdPrefix}{_database.IdentityPartsSeparator}", _database.DocumentsStorage.GenerateNextEtag(), out _);
                    historyId = $"{historyId}${_conversation.Id}";

                    var putHistoryResult = _database.DocumentsStorage.Put(context, historyId, null, historyDoc, nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation);
                    _conversation.LinkedConversations.Add(putHistoryResult.Id);
                }
            }

            _conversationDoc = _conversation.ToBlittable(context);
            PutResult = _database.DocumentsStorage.Put(context, _conversation.Id, _expectedChangeVector, _conversationDoc, nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation);

            if (Attachments is not null)
            {
                Attachments.ExecuteDirectly(context);
                var d = _database.DocumentsStorage.GetDocumentOrTombstone(context, PutResult.Id, DocumentFields.ChangeVector); // Attachments will change the document change vector; re-read to return the final CV.
                PutResult.ChangeVector = d.Document.ChangeVector;
            }

            if (_requireSnapshot)
            {
                // taken here rather than in a transaction of its own: the turn is written first, so the
                // snapshot freezes the state this turn produced
                _snapshot = new CreateConversationSnapshotCommand(_database, _conversation.Id);
                _snapshot.ExecuteDirectly(context);
                PutTheSnapshotOnTheLastMessageOfTheTurn(context);
            }

            return 1;
        }

        /// <summary>
        /// The frozen revision has no token on it - the token is built from it; the fork puts it back.
        /// </summary>
        private void PutTheSnapshotOnTheLastMessageOfTheTurn(DocumentsOperationContext context)
        {
            if (_snapshot.SnapshotToken == null || TheTurnLeftNoMessageToCarryTheToken())
            {
                // taking the snapshot writes the document itself when it adds HasRevisions
                var afterTheSnapshot = _database.DocumentsStorage.GetDocumentOrTombstone(context, PutResult.Id, DocumentFields.ChangeVector);
                PutResult.ChangeVector = afterTheSnapshot.Document.ChangeVector;
                return;
            }

            var lastMessage = _conversation.Messages[_conversation.Messages.Count - 1];
            lastMessage.Modifications ??= new DynamicJsonValue(lastMessage);
            lastMessage.Modifications[ChatCompletionClient.Constants.ResponseFields.SnapshotToken] = _snapshot.SnapshotToken;

            _conversationDoc = _conversation.ToBlittable(context);

            // this write only records where to come back to, so it is not a version of its own
            PutResult = _database.DocumentsStorage.Put(context, _conversation.Id, null, _conversationDoc,
                nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation | NonPersistentDocumentFlags.SkipRevisionCreation);
        }

        /// <summary>
        /// Trimming can move the whole turn into history and leave only the system prompt - the one message a
        /// conversation never comes back to.
        /// </summary>
        private bool TheTurnLeftNoMessageToCarryTheToken()
        {
            if (_conversation.Messages.Count == 0)
                return true;

            var lastMessage = _conversation.Messages[_conversation.Messages.Count - 1];
            return lastMessage.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
                   role == ChatCompletionClient.Constants.RequestFields.RoleSystemValue;
        }

        public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
        {
            return new PutChatCommandDto(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _requireSnapshot);
        }

        public class PutChatCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, PutConversationCommand>
        {
            private ConversationDocument _conversation;
            private List<BlittableJsonReaderObject> _historyDocs;
            private readonly LazyStringValue _expectedChangeVector;
            private DocumentDatabase _database;
            private AiAgentConfiguration _configuration;
            private readonly bool _requireSnapshot;

            public PutChatCommandDto(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, bool requireSnapshot)
            {
                _conversation = conversation;
                _historyDocs = history;
                _expectedChangeVector = changeVector;
                _database = database;
                _configuration = configuration;
                _requireSnapshot = requireSnapshot;
            }

            public PutConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
            {
                return new PutConversationCommand(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _requireSnapshot);
            }
        }
    }

}
