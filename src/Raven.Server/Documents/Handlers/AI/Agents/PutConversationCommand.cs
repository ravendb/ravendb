using System.Collections.Generic;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.Batches.Commands;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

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
        public MergedBatchCommand Attachments { get; set; }

        public CreateConversationSnapshotCommand Snapshot { get; set; }

        private const string AiAgentConversationHistoryIdPrefix = "ConversationHistory";

        public PutConversationCommand(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database)
        {
            _conversation = conversation;
            _historyDocs = history;
            _expectedChangeVector = changeVector;
            _database = database;
            _configuration = configuration;
        }

        protected override long ExecuteCmd(DocumentsOperationContext context)
        {
            var expectedChangeVector = _expectedChangeVector;

            if (Snapshot is not null)
            {
                // the caller's expectation has to be answered before the snapshot's own put moves
                // the change vector, or taking a snapshot would silently waive the check
                AssertExpectedChangeVector(context);

                Snapshot.ExecuteDirectly(context);

                if (Snapshot.RootChangeVector != null)
                    expectedChangeVector = context.GetLazyString(Snapshot.RootChangeVector);
            }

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
            PutResult = _database.DocumentsStorage.Put(context, _conversation.Id, expectedChangeVector, _conversationDoc, nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation);

            if (Attachments is not null)
            {
                Attachments.ExecuteDirectly(context);
                var d = _database.DocumentsStorage.GetDocumentOrTombstone(context, PutResult.Id, DocumentFields.ChangeVector); // Attachments will change the document change vector; re-read to return the final CV.
                PutResult.ChangeVector = d.Document.ChangeVector;
            }

            return 1;
        }

        private void AssertExpectedChangeVector(DocumentsOperationContext context)
        {
            if (_expectedChangeVector == null || _expectedChangeVector.Length == 0)
                return;

            using var current = _database.DocumentsStorage.Get(context, _conversation.Id, DocumentFields.ChangeVector);
            if (current == null || current.ChangeVector == _expectedChangeVector)
                return;

            throw new ConcurrencyException(
                $"The conversation '{_conversation.Id}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
            {
                Id = _conversation.Id,
                ExpectedChangeVector = _expectedChangeVector,
                ActualChangeVector = current.ChangeVector
            };
        }

        public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
        {
            return new PutChatCommandDto(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database);
        }

        public class PutChatCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, PutConversationCommand>
        {
            private ConversationDocument _conversation;
            private List<BlittableJsonReaderObject> _historyDocs;
            private readonly LazyStringValue _expectedChangeVector;
            private DocumentDatabase _database;
            private AiAgentConfiguration _configuration;

            public PutChatCommandDto(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database)
            {
                _conversation = conversation;
                _historyDocs = history;
                _expectedChangeVector = changeVector;
                _database = database;
                _configuration = configuration;
            }

            public PutConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
            {
                return new PutConversationCommand(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database);
            }
        }
    }

}
