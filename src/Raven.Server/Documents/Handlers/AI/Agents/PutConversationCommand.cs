using System;
using System.Collections.Generic;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Handlers.Batches.Commands;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Utils;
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
        private readonly long? _thePointGoesOnMessage;

        public MergedBatchCommand Attachments { get; set; }

        private const string AiAgentConversationHistoryIdPrefix = "ConversationHistory";

        /// <param name="thePointGoesOnMessage">The question this turn answers, or null when the turn takes no point.</param>
        public PutConversationCommand(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, long? thePointGoesOnMessage)
        {
            _conversation = conversation;
            _historyDocs = history;
            _expectedChangeVector = changeVector;
            _database = database;
            _configuration = configuration;
            _thePointGoesOnMessage = thePointGoesOnMessage;
        }

        protected override long ExecuteCmd(DocumentsOperationContext context)
        {
            var writeAgainst = PutThePointOnTheQuestion(context);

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
            PutResult = _database.DocumentsStorage.Put(context, _conversation.Id, writeAgainst, _conversationDoc, nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation);

            if (Attachments is not null)
            {
                Attachments.ExecuteDirectly(context);
                var d = _database.DocumentsStorage.GetDocumentOrTombstone(context, PutResult.Id, DocumentFields.ChangeVector); // Attachments will change the document change vector; re-read to return the final CV.
                PutResult.ChangeVector = d.Document.ChangeVector;
            }

            return 1;
        }

        /// <summary>
        /// Makes a revision of the conversation and its sub-conversations as they were before this turn, and
        /// names that state on the question the turn answers: coming back to the question is coming back to
        /// the state in which it was asked. Runs before anything of this turn is written, which is what makes
        /// the revision the state before it.
        /// </summary>
        /// <returns>The version the turn must be written against, which making the revision moves.</returns>
        private LazyStringValue PutThePointOnTheQuestion(DocumentsOperationContext context)
        {
            if (_thePointGoesOnMessage.HasValue == false)
                return _expectedChangeVector;

            // the first revision of a document writes the document itself, to mark it as having revisions,
            // so the version the turn was built on is compared here and not by the write below
            VerifyTheConversationStandsWhereTheTurnLeftIt(context);

            var snapshotCommand = new CreateConversationSnapshotCommand(_database, _conversation.Id);
            snapshotCommand.ExecuteDirectly(context);

            // nothing stood before the first turn, so the state its question comes back to is the opening
            var point = snapshotCommand.NothingToSnapshot ? ConversationPoints.TheOpening : snapshotCommand.SnapshotToken;
            if (point != null)
                PutThePointWhereTheQuestionIs(context, point);

            return null;
        }

        private void PutThePointWhereTheQuestionIs(DocumentsOperationContext context, string point)
        {
            if (TheQuestionAmong(_conversation.Messages) is { } question)
            {
                Mark(question, point);
                return;
            }

            // trimming runs before the turn is written and can take the question into history with it
            for (int i = 0; i < (_historyDocs?.Count ?? 0); i++)
            {
                if (_historyDocs[i].TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) == false)
                    continue;

                if (TheQuestionAmong(messages) is not { } moved)
                    continue;

                Mark(moved, point);
                _historyDocs[i] = context.ReadObject(_historyDocs[i], "conversation-history");
                return;
            }
        }

        private static void Mark(BlittableJsonReaderObject question, string point)
        {
            question.Modifications ??= new DynamicJsonValue(question);
            question.Modifications[ChatCompletionClient.Constants.ResponseFields.SnapshotToken] = point;
        }

        private BlittableJsonReaderObject TheQuestionAmong(BlittableJsonReaderArray messages)
        {
            for (int i = messages.Length - 1; i >= 0; i--)
            {
                if (messages[i] is BlittableJsonReaderObject message &&
                    TheNumberOf(message, out long seq) && seq == _thePointGoesOnMessage.Value)
                    return message;
            }

            return null;
        }

        private void VerifyTheConversationStandsWhereTheTurnLeftIt(DocumentsOperationContext context)
        {
            if (_expectedChangeVector == null)
                return;

            var stored = _database.DocumentsStorage.GetDocumentOrTombstone(context, _conversation.Id, DocumentFields.ChangeVector);
            var actual = stored.Document?.ChangeVector ?? stored.Tombstone?.ChangeVector ?? string.Empty;

            // the same comparison Put makes: only the version part of a change vector decides
            if (ChangeVector.CompareVersion(actual, _expectedChangeVector, context) == 0)
                return;

            throw new ConcurrencyException(
                $"The conversation '{_conversation.Id}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
            {
                ExpectedChangeVector = _expectedChangeVector,
                ActualChangeVector = actual,
                Id = _conversation.Id
            };
        }

        private BlittableJsonReaderObject TheQuestionAmong(ConversationDocument.MessagesList messages)
        {
            for (int i = messages.Count - 1; i >= 0; i--)
            {
                if (TheNumberOf(messages[i], out long seq) && seq == _thePointGoesOnMessage.Value)
                    return messages[i];
            }

            return null;
        }

        // a message this turn added carries its number as a pending modification until the document is built
        private static bool TheNumberOf(BlittableJsonReaderObject message, out long seq)
        {
            if (message.Modifications?[ConversationDocument.SeqProperty] is long pending)
            {
                seq = pending;
                return true;
            }

            return message.TryGet(ConversationDocument.SeqProperty, out seq);
        }

        public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
        {
            return new PutChatCommandDto(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _thePointGoesOnMessage);
        }

        public class PutChatCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, PutConversationCommand>
        {
            private ConversationDocument _conversation;
            private List<BlittableJsonReaderObject> _historyDocs;
            private readonly LazyStringValue _expectedChangeVector;
            private DocumentDatabase _database;
            private AiAgentConfiguration _configuration;
            private readonly long? _thePointGoesOnMessage;

            public PutChatCommandDto(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, long? thePointGoesOnMessage)
            {
                _conversation = conversation;
                _historyDocs = history;
                _expectedChangeVector = changeVector;
                _database = database;
                _configuration = configuration;
                _thePointGoesOnMessage = thePointGoesOnMessage;
            }

            public PutConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
            {
                return new PutConversationCommand(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _thePointGoesOnMessage);
            }
        }
    }

}
