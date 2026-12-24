using System;
using System.Collections.Generic;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Handlers.Batches.Commands;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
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
        private readonly IReadOnlyDictionary<string, string> _whatTheTurnBeforeLeft;

        public MergedBatchCommand Attachments { get; set; }

        private const string AiAgentConversationHistoryIdPrefix = "ConversationHistory";

        /// <param name="thePointGoesOnMessage">The question this turn answers, or null when the turn takes no point.</param>
        /// <param name="whatTheTurnBeforeLeft">
        /// The change vector of every sub-conversation as the request read them, before anything of this
        /// turn was written: the state the question being answered was asked at.
        /// </param>
        public PutConversationCommand(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, long? thePointGoesOnMessage, IReadOnlyDictionary<string, string> whatTheTurnBeforeLeft = null)
        {
            _conversation = conversation;
            _historyDocs = history;
            _expectedChangeVector = changeVector;
            _database = database;
            _configuration = configuration;
            _thePointGoesOnMessage = thePointGoesOnMessage;
            _whatTheTurnBeforeLeft = whatTheTurnBeforeLeft;
        }

        protected override long ExecuteCmd(DocumentsOperationContext context)
        {
            PutThePointOnTheQuestion(context, out var historyDocs);

            if (historyDocs != null)
            {
                foreach (var historyDoc in historyDocs)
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

                // writing them moves the document; the version reported to the caller is the one finally stored
                var d = _database.DocumentsStorage.GetDocumentOrTombstone(context, PutResult.Id, DocumentFields.ChangeVector);
                PutResult.ChangeVector = d.Document.ChangeVector;
            }

            return 1;
        }

        /// <summary>
        /// Runs before anything of this turn is written, so the tree it names is the one the turn's
        /// question was asked at: the conversation as it is still stored, and the sub-conversations as
        /// the request found them.
        /// </summary>
        /// <param name="historyDocs">What to write as history: the documents given, or copies of them carrying the point.</param>
        private void PutThePointOnTheQuestion(DocumentsOperationContext context, out List<BlittableJsonReaderObject> historyDocs)
        {
            historyDocs = _historyDocs;

            // a request that carries the turn no further than its tool results asks no question and
            // stamps no point
            if (_conversation.SnapshotEachTurn == false || _thePointGoesOnMessage.HasValue == false)
                return;

            var point = ThePointTheQuestionWasAskedAt.Of(context, _database, _conversation.Id, _whatTheTurnBeforeLeft);
            if (point != null)
                historyDocs = PutThePointWhereTheQuestionIs(context, point);
        }

        /// <summary>
        /// A copy built here belongs to the transaction's context and the command can be run again in
        /// another one, so the list it was given is left as it was.
        /// </summary>
        private List<BlittableJsonReaderObject> PutThePointWhereTheQuestionIs(DocumentsOperationContext context, string point)
        {
            if (TheQuestionAmong(_conversation.Messages) is { } question)
                PutThePointOn(question, point);

            if (_historyDocs == null)
                return null;

            // a history document copies the whole conversation, so the question can be in several of them
            // as well as live, and a reader stops at whichever it meets first
            var carryingThePoint = new List<BlittableJsonReaderObject>(_historyDocs);
            for (int i = 0; i < carryingThePoint.Count; i++)
            {
                if (carryingThePoint[i].TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) == false)
                    continue;

                if (TheQuestionAmong(messages) is not { } moved)
                    continue;

                PutThePointOn(moved, point);
                carryingThePoint[i] = context.ReadObject(carryingThePoint[i], "conversation-history");
            }

            return carryingThePoint;
        }

        private static void PutThePointOn(BlittableJsonReaderObject question, string point)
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
            return new PutChatCommandDto(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _thePointGoesOnMessage, _whatTheTurnBeforeLeft);
        }

        public class PutChatCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, PutConversationCommand>
        {
            private ConversationDocument _conversation;
            private List<BlittableJsonReaderObject> _historyDocs;
            private readonly LazyStringValue _expectedChangeVector;
            private DocumentDatabase _database;
            private AiAgentConfiguration _configuration;
            private readonly long? _thePointGoesOnMessage;
            private readonly IReadOnlyDictionary<string, string> _whatTheTurnBeforeLeft;

            public PutChatCommandDto(ConversationDocument conversation, List<BlittableJsonReaderObject> history, LazyStringValue changeVector, AiAgentConfiguration configuration, DocumentDatabase database, long? thePointGoesOnMessage, IReadOnlyDictionary<string, string> whatTheTurnBeforeLeft)
            {
                _conversation = conversation;
                _historyDocs = history;
                _expectedChangeVector = changeVector;
                _database = database;
                _configuration = configuration;
                _thePointGoesOnMessage = thePointGoesOnMessage;
                _whatTheTurnBeforeLeft = whatTheTurnBeforeLeft;
            }

            public PutConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
            {
                return new PutConversationCommand(_conversation, _historyDocs, _expectedChangeVector, _configuration, _database, _thePointGoesOnMessage, _whatTheTurnBeforeLeft);
            }
        }
    }

}
