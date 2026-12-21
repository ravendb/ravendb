using System;
using System.Collections.Generic;
using System.Text;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Client.Json.Serialization;
using Raven.Server.Documents.AI;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

internal sealed partial class AiAgentProcessorForGetConversationMessages
{
    /// <summary>
    /// Collects, groups, and filters messages across the current doc and history docs.
    /// Tool responses are accumulated into a dictionary and merged into their
    /// parent assistant message's ToolCalls during parsing.
    /// </summary>
    private sealed class Collector
    {
        private readonly DocumentsOperationContext _context;
        private readonly DocumentDatabase _database;
        private readonly DocumentsStorage _storage;
        private readonly ConversationDocument _conversation;

        /// <summary>The document read from: the live conversation, or the revision the point names.</summary>
        private readonly Document _document;

        /// <summary>
        /// The question named is the conversation's first, so what is collected is the opening, cut out
        /// of the live document rather than read from a revision.
        /// </summary>
        private readonly bool _rebuildTheOpening;

        private readonly long? _seq;
        private readonly int _pageSize;
        private readonly AiConversationDetailLevel _detailLevel;
        private readonly bool _forward;
        private readonly DateTime _before;
        private readonly DateTime _after;

        private readonly List<AiConversationMessage> _results = new();
        private readonly Dictionary<string, (string Content, string SubConversationId)> _toolResponses = new(StringComparer.Ordinal);
        private readonly Dictionary<(long Number, int Hash), AiConversationMessage> _messagesByKey = new();
        private bool _hasMoreMessages;

        private Collector(DocumentsOperationContext context, DocumentDatabase database, ConversationDocument conversation,
            Document document, bool rebuildTheOpening, long? seq, int pageSize, AiConversationDetailLevel detailLevel, DateTime? before, DateTime? after)
        {
            _context = context;
            _database = database;
            _storage = database.DocumentsStorage;
            _conversation = conversation;
            _document = document;
            _rebuildTheOpening = rebuildTheOpening;
            _seq = seq;
            _pageSize = pageSize;
            _detailLevel = detailLevel;
            _forward = after.HasValue;
            _after = after ?? DateTime.MinValue;
            _before = before ?? DateTime.MaxValue;
        }

        /// <summary>
        /// Collects from the conversation as it stood when the question numbered <paramref name="seq"/> was
        /// asked - from its live document when no question is named - or null when there is nothing to read
        /// there. The point lives on the root, so <paramref name="pointInConversationId"/> names the
        /// conversation holding the question, which is not <paramref name="conversationId"/> when a
        /// sub-conversation is read.
        /// </summary>
        public static Collector ForTheConversationAt(DocumentsOperationContext context, DocumentDatabase database,
            string conversationId, string pointInConversationId, long? seq, int pageSize, AiConversationDetailLevel detailLevel,
            DateTime? before, DateTime? after)
        {
            var storage = database.DocumentsStorage;

            Document document;
            var rebuildTheOpening = false;
            string pointTakenFrom = null;

            if (seq.HasValue == false)
            {
                document = storage.Get(context, conversationId);
            }
            else
            {
                // not disposed: the opening path below reads on from it, and disposing one of two
                // handles on the same document would release the decompressed buffer both share
                var pointInDocument = storage.Get(context, pointInConversationId);
                if (pointInDocument?.Data == null)
                    return null;

                var pointInConversation = ConversationDocument.ToDocument(pointInConversationId, pointInDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
                var pointToken = ConversationPoints.TokenOf(context, storage, pointInConversation, seq.Value);

                if (pointToken == string.Empty)
                {
                    // only the conversation's own live document holds its opening, so a sub-conversation
                    // read at that point has nothing to show
                    rebuildTheOpening = string.Equals(conversationId, pointInConversationId, StringComparison.OrdinalIgnoreCase);
                    document = rebuildTheOpening ? pointInDocument : null;
                }
                else
                {
                    var point = SnapshotToken.Parse(pointToken);
                    pointTakenFrom = point.ConversationId;
                    document = TheSnapshotRevision(context, storage, point, pointInConversationId, conversationId);
                }
            }

            if (document == null)
                return null;

            // the revision of an inherited point names the original's sub-conversations; a reader of
            // the copy has to be told its own, the way the fork rewrites them when it restores
            var content = pointTakenFrom == null
                ? document.Data
                : ForkConversationCommand.AdjustDocumentIds(context, document.Data, pointTakenFrom, pointInConversationId);

            // Intentionally not catching exceptions here — if the document is not a valid conversation
            // (wrong format, missing fields, corrupted), we want to surface a clear error to the caller.
            // cloneMessages: false — read-only flow, the read transaction stays open through the response write,
            // so we borrow the source array reference instead of paying for a full-array clone.
            var conversation = ConversationDocument.ToDocument(conversationId, content, maxModelIterationsPerCall: 0, cloneMessages: false);

            if (rebuildTheOpening)
                conversation.TakeBackToTheOpening(seq.Value);

            return new Collector(context, database, conversation, document, rebuildTheOpening, seq, pageSize, detailLevel, before, after);
        }

        /// <summary>
        /// The revision in the snapshot that becomes <paramref name="conversationId"/> once the point's own
        /// conversation is mapped onto <paramref name="pointInConversationId"/>, or null. For an inherited
        /// point the two differ, and the revision carries the id of the conversation the point was taken from.
        /// </summary>
        private static Document TheSnapshotRevision(DocumentsOperationContext context, DocumentsStorage storage,
            SnapshotToken snapshot, string pointInConversationId, string conversationId)
        {
            for (var i = 0; i < snapshot.RevisionCount; i++)
            {
                var revision = storage.RevisionsStorage.GetRevisionByTokenKey(context, snapshot.GetRevisionKey(i));

                // an inherited point names the revisions of the conversation it was taken from, under its ids
                if (revision != null &&
                    string.Equals(ForkConversationCommand.AdjustId(revision.Id.ToString(), snapshot.ConversationId, pointInConversationId), conversationId,
                        StringComparison.OrdinalIgnoreCase))
                    return revision;

                revision?.Dispose();
            }

            return null;
        }

        /// <summary>The conversation the messages are collected from, which carries what the response says about it.</summary>
        public ConversationDocument Conversation => _conversation;

        /// <summary>
        /// What hangs on the conversation where it is read: a revision keeps the names in its metadata,
        /// the live document has them in storage, and coming back to the opening takes them with it,
        /// the way the rewind does.
        /// </summary>
        public List<string> Attachments =>
            _seq.HasValue == false
                ? ConversationHandlerAttachments.GetConversationPersistedAttachmentsNames(_database, _context, _conversation.Id)
                : _rebuildTheOpening
                    ? new List<string>()
                    : TheAttachmentNamesIn(_document);

        private static List<string> TheAttachmentNamesIn(Document document)
        {
            var names = new List<string>();
            foreach (var attachment in AttachmentsStorage.GetAttachmentsFromDocumentMetadata(document.Data))
            {
                if (attachment.TryGet(nameof(AttachmentName.Name), out string name))
                    names.Add(name);
            }

            return names;
        }

        public bool HasMoreMessages => _hasMoreMessages;

        public List<AiConversationMessage> GetResults()
        {
            // The collector overshoots the page by one "sentinel" result when more messages
            // remain (see NeedsMore / CollectFromMessages). HasMoreMessages is decided here —
            // and only here — from whether the sentinel actually materialized. This is robust
            // against detail-level filtering, tool-response merging, and history-vs-origin
            // traversal, which all make "messages scanned" an unreliable proxy for "results produced".
            //
            // The sentinel is always the last-appended result (forward: the newest extra;
            // backward: the oldest extra), so we trim it BEFORE the ordering below.
            if (_results.Count > _pageSize)
            {
                _hasMoreMessages = true;
                _results.RemoveAt(_results.Count - 1);
            }

            // The DTO contract is "messages in chronological order (oldest first)", and the order they
            // were collected in does not give it: one document can hold both the oldest messages and
            // the newest, because a summary keeps the conversation's opening where it was and writes
            // the summary after the questions it replaced.
            _results.Sort(static (first, second) =>
            {
                var byTheMomentWritten = first.Timestamp.CompareTo(second.Timestamp);
                return byTheMomentWritten != 0 ? byTheMomentWritten : first.Seq.CompareTo(second.Seq);
            });

            return _results;
        }

        /// <summary>
        /// Main entry point: collects messages from the current doc and history docs
        /// in the correct order for the paging direction.
        /// </summary>
        public void Collect()
        {
            var (histStart, histEnd) = FindRelevantHistoryRange();

            if (_forward)
            {
                // forward - old messages to new

                // Trimming moves older messages from the current doc into history, so the
                // chronologically earliest messages matching `after` may live in history docs.
                // Process history first (oldest to newest), then current doc.
                for (int i = histStart; i <= histEnd && NeedsMore; i++)
                    CollectFromHistoryDoc(_conversation.LinkedConversations[i]);

                if (NeedsMore)
                {
                    // we finished passing the history docs -> we collect also from the origin doc
                    CollectFromMessages(_conversation.Messages);
                }
            }
            else
            {
                // backward - new messages to old

                // For backward paging, current doc has the newest messages — process it first,
                // then walk history docs newest to oldest.
                CollectFromMessages(_conversation.Messages);

                for (int i = histEnd; i >= histStart && NeedsMore; i--)
                {
                    CollectFromHistoryDoc(_conversation.LinkedConversations[i]);
                }
            }
        }

        // Collect one result beyond the page (the "sentinel"): NeedsMore stays true until we hold
        // pageSize + 1 results. Whether that extra result actually materialized is how GetResults()
        // decides HasMoreMessages — robust against detail-level filtering and tool-response merging,
        // which make "messages scanned" an unreliable proxy for "results produced".
        private bool NeedsMore => _results.Count <= _pageSize;

        private void CollectFromHistoryDoc(string historyDocId)
        {
            var rawDoc = _storage.Get(_context, historyDocId);
            if (rawDoc?.Data == null)
                return;

            // Intentionally not catching — corrupted history docs should surface a clear error.
            // cloneMessages: false — same borrowing rationale as the main doc: read-only within the open txn.
            var historyConversation = ConversationDocument.ToDocument(historyDocId, rawDoc.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

            if (historyConversation.Messages.Count == 0)
                return;

            CollectFromMessages(historyConversation.Messages);
        }

        // Binary search over LinkedConversations (chronological) to find the range of history docs that may contain relevant messages.
        private (int Start, int End) FindRelevantHistoryRange()
        {
            if (_conversation.LinkedConversations.Count == 0)
                return (0, -1);

            int lo = 0, hi = _conversation.LinkedConversations.Count;

            if (_forward)
            {
                // Find the first doc whose LastMessageAt > _after.
                while (lo < hi)
                {
                    int mid = lo + (hi - lo) / 2;
                    var doc = _storage.Get(_context, _conversation.LinkedConversations[mid]);
                    DateTime lastMessageAt = DateTime.MinValue;
                    doc?.Data?.TryGet(nameof(ConversationDocument.LastMessageAt), out lastMessageAt);

                    if (lastMessageAt <= _after)
                        lo = mid + 1;
                    else
                        hi = mid;
                }

                return (lo, _conversation.LinkedConversations.Count - 1);
            }

            // Find the last doc whose first message < _before.
            while (lo < hi)
            {
                int mid = lo + (hi - lo) / 2;
                var doc = _storage.Get(_context, _conversation.LinkedConversations[mid]);
                DateTime firstMessageAt = DateTime.MinValue;
                if (doc?.Data?.TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) == true &&
                    messages is { Length: > 0 })
                {
                    var firstMsg = (BlittableJsonReaderObject)messages[0];
                    firstMsg.TryGet(ConversationDocument.DateProperty, out firstMessageAt);
                }

                if (firstMessageAt < _before)
                    lo = mid + 1;
                else
                    hi = mid;
            }

            return (0, lo - 1);
        }

        private void CollectFromMessages(ConversationDocument.MessagesList messages)
        {
            int startIndex, endIndex;

            if (_forward)
            {
                // > _after to end
                startIndex = BinarySearchBound(messages, _after, inclusive: true);
                endIndex = messages.Count;
            }
            else
            {
                // 0 to <= _before
                startIndex = 0;
                endIndex = BinarySearchBound(messages, _before, inclusive: false);
            }

            if (startIndex >= endIndex)
                return;

            // Stop once the sentinel (pageSize + 1) result has been collected. The
            // HasMoreMessages decision is made later, in GetResults(), from its presence.
            if (_forward)
            {
                for (int i = startIndex; i < endIndex; i++)
                {
                    TryProcessMessage(messages, ref i);
                    if (_results.Count > _pageSize)
                        break;
                }
            }
            else
            {
                for (int i = endIndex - 1; i >= startIndex; i--)
                {
                    TryProcessMessage(messages, ref i);
                    if (_results.Count > _pageSize)
                        break;
                }
            }
        }

        private bool TryCollectToolResponse(BlittableJsonReaderObject msg)
        {
            if (IsToolMessage(msg) == false)
                return false;

            msg.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCallId, out string toolCallId);
            if (toolCallId != null)
            {
                msg.TryGet(ChatCompletionClient.Constants.RequestFields.Content, out string content);
                msg.TryGet(ChatCompletionClient.Constants.ResponseFields.SubConversationId, out string subConversationId);
                _toolResponses[toolCallId] = (content, subConversationId);
            }
            return true;
        }

        private void TryProcessMessage(ConversationDocument.MessagesList messages, ref int index)
        {
            var msg = messages[index];

            var key = KeyOf(msg);

            if (_messagesByKey.TryAdd(key, null) == false) // already seen this message - skip
                return;

            if (TryCollectToolResponse(msg))
                return;

            // For forward paging only: tool responses follow their parent assistant message chronologically.
            // Scan ahead to collect them so they're available when ParseAndConvertMessage resolves tool call results.
            // In backward mode, tool responses are encountered before the assistant message, so they're already collected.
            if (_forward &&
                msg.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCalls, out BlittableJsonReaderArray toolCalls) &&
                toolCalls is { Length: > 0 })
            {
                for (int j = index + 1; j < messages.Count; j++)
                {
                    if (TryCollectToolResponse(messages[j]) == false)
                        break;
                    index = j; // advance main loop index to skip processed tool response messages
                }
            }

            var converted = ParseAndConvertMessage(msg, _toolResponses);
            if (converted == null)
                return; // internal or unrecognized role

            if (PassesDetailFilter(converted) == false)
                return;

            _messagesByKey[key] = converted;

            _results.Add(converted);
        }

        // a message written before this branch numbered them is identified the way it was then:
        // the moment it was written and what it says
        private static (long Number, int Hash) KeyOf(BlittableJsonReaderObject msg)
        {
            if (msg.TryGet(ConversationDocument.SeqProperty, out long seq))
                return (seq, 0);

            msg.TryGet(ConversationDocument.DateProperty, out DateTime writtenAt);
            return (writtenAt.Ticks, msg.GetHashCode());
        }

        private bool PassesDetailFilter(AiConversationMessage msg)
        {
            return _detailLevel switch
            {
                AiConversationDetailLevel.Detailed =>
                    msg.Role is AiMessageRole.System or AiMessageRole.Parameters or AiMessageRole.User or AiMessageRole.Assistant,
                AiConversationDetailLevel.Simple => msg switch
                {
                    { Role: AiMessageRole.User } or
                    // Ollama sends "" content next to tool_calls
                    { Role: AiMessageRole.Assistant, Content: not (null or "") } => true,
                    _ => false
                },
                AiConversationDetailLevel.Full or _ => true,
            };
        }

        private static bool IsToolMessage(BlittableJsonReaderObject msg)
        {
            msg.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role);
            return role == ChatCompletionClient.Constants.RequestFields.RoleToolValue;
        }

        private static DateTime GetMessageTimestamp(ConversationDocument.MessagesList messages, int index)
        {
            messages[index].TryGet(ConversationDocument.DateProperty, out DateTime date);
            return date;
        }

        private static int BinarySearchBound(ConversationDocument.MessagesList messages, DateTime target, bool inclusive)
        {
            // inclusive = true: skip target
            int lo = 0, hi = messages.Count;
            while (lo < hi)
            {
                int mid = lo + (hi - lo) / 2;
                int cmp = GetMessageTimestamp(messages, mid).CompareTo(target);
                if (cmp < 0 || (inclusive && cmp == 0))
                    lo = mid + 1;
                else
                    hi = mid;
            }
            return lo;
        }

        private static AiConversationMessage ParseAndConvertMessage(BlittableJsonReaderObject msg, Dictionary<string, (string Content, string SubConversationId)> toolResponses)
        {
            msg.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role);

            AiMessageRole? apiRole = role switch
            {
                ChatCompletionClient.Constants.RequestFields.RoleSystemValue => AiMessageRole.System,
                ChatCompletionClient.Constants.RequestFields.RoleUserValue
                    when ConversationDocument.OpensTheConversation(msg) => AiMessageRole.Parameters,
                ChatCompletionClient.Constants.RequestFields.RoleUserValue => AiMessageRole.User,
                ChatCompletionClient.Constants.RequestFields.RoleAssistantValue
                    when msg.TryGet(ConversationDocument.SummaryProperty, out bool isSummary) && isSummary =>
                        AiMessageRole.Summary,
                ChatCompletionClient.Constants.RequestFields.RoleAssistantValue => AiMessageRole.Assistant,
                ChatCompletionClient.Constants.RequestFields.RoleToolValue => null, // merged into assistant's ToolCalls
                ChatCompletionClient.Constants.RequestFields.RoleInternalValue => AiMessageRole.Internal,
                _ => null
            };
            if (apiRole == null)
                return null;

            string content = null;
            List<string> attachments = null;

            msg.TryGetMember(ChatCompletionClient.Constants.RequestFields.Content, out var contentObj);
            switch (contentObj)
            {
                case BlittableJsonReaderArray contentArray:
                    // Structured user content. The only stored part type is "text"; multiple text parts
                    // are joined with line breaks into a single content string.
                    var sb = new StringBuilder();
                    for (int i = 0; i < contentArray.Length; i++)
                    {
                        if (contentArray[i] is BlittableJsonReaderObject part
                            && part.TryGet(ChatCompletionClient.Constants.AttachmentsRequestFields.TypeText, out string text))
                        {
                            if (sb.Length > 0)
                                sb.AppendLine();
                            sb.Append(text);
                        }
                    }
                    content = sb.Length > 0 ? sb.ToString() : null;
                    break;

                case BlittableJsonReaderObject contentJsonObj:
                    // Assistant messages with structured output (e.g. {"Answer": "..."}) — surface as JSON
                    // so the consumer can parse it against the agent's known output schema.
                    content = contentJsonObj.ToString();
                    break;

                default:
                    // Plain string content (system, user, tool, plain assistant). The synthetic
                    // "[Attachments: name1, name2, ...]" marker is produced by the server when a user
                    // sends attachments — when we recognize it, surface only the parsed names in
                    // Attachments and leave Content null (the marker text is implementation detail,
                    // not something the chatbot UI should display).
                    content = contentObj?.ToString();
                    if (content != null)
                    {
                        attachments = TryParseAttachmentNames(content);
                        if (attachments != null)
                            content = null;
                    }
                    break;
            }

            msg.TryGet(ConversationDocument.DateProperty, out DateTime timestamp);

            AiUsage usage = null;
            if (msg.TryGet(ConversationDocument.UsageProperty, out BlittableJsonReaderObject usageObj) && usageObj != null)
                usage = JsonDeserializationClient.AiUsage(usageObj);

            // For internal messages (sub-agent calls), extract the sub-conversation ID
            string subConversationId = null;
            if (apiRole == AiMessageRole.Internal)
                msg.TryGet(ChatCompletionClient.Constants.ResponseFields.SubConversationId, out subConversationId);

            msg.TryGet(ConversationDocument.SeqProperty, out long seq);

            var result = new AiConversationMessage
            {
                Seq = seq,
                Role = apiRole.Value,
                Content = content,
                Attachments = attachments,
                Timestamp = timestamp,
                Usage = usage,
                SubConversationId = subConversationId,

                // the point written on the question when it was asked; its presence is the whole answer,
                // and the token itself is the server's business
                HasPoint = msg.TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string _)
            };

            if (msg.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCalls, out BlittableJsonReaderArray toolCallsArray) && toolCallsArray != null)
            {
                result.ToolCalls = new List<AiToolCallResult>(toolCallsArray.Length);
                for (int i = 0; i < toolCallsArray.Length; i++)
                {
                    var tcObj = (BlittableJsonReaderObject)toolCallsArray[i];
                    tcObj.TryGet(ChatCompletionClient.Constants.ResponseFields.Id, out string tcId);
                    string tcName = null, tcArgs = null;
                    if (tcObj.TryGet(ChatCompletionClient.Constants.ResponseFields.Function, out BlittableJsonReaderObject func) && func != null)
                    {
                        func.TryGet(ChatCompletionClient.Constants.ResponseFields.Name, out tcName);
                        func.TryGet(ChatCompletionClient.Constants.ResponseFields.Arguments, out tcArgs);
                    }

                    string toolResult = null;
                    string tcSubConversationId = null;
                    if (toolResponses?.TryGetValue(tcId, out var toolResponse) == true)
                    {
                        toolResult = toolResponse.Content;
                        tcSubConversationId = toolResponse.SubConversationId;
                    }

                    result.ToolCalls.Add(new AiToolCallResult
                    {
                        Id = tcId,
                        Name = tcName,
                        Arguments = tcArgs,
                        Result = toolResult,
                        SubConversationId = tcSubConversationId
                    });
                }
            }

            return result;
        }

        // Matches the synthetic marker emitted by ConversationHandler.AddMessageWithAttachmentsName,
        // e.g. "[Attachments: banana.png, star.png, heart.png]". Returns null when the content
        // doesn't match the exact prefix/suffix shape (so regular user text is left alone).
        private const string AttachmentsMarkerPrefix = "[Attachments: ";
        private const string AttachmentsMarkerSuffix = "]";

        private static List<string> TryParseAttachmentNames(string content)
        {
            if (content.StartsWith(AttachmentsMarkerPrefix, StringComparison.Ordinal) == false
                || content.EndsWith(AttachmentsMarkerSuffix, StringComparison.Ordinal) == false)
                return null;

            var inner = content.AsSpan(
                AttachmentsMarkerPrefix.Length,
                content.Length - AttachmentsMarkerPrefix.Length - AttachmentsMarkerSuffix.Length);

            List<string> names = null;
            int start = 0;
            for (int i = 0; i <= inner.Length; i++)
            {
                if (i != inner.Length && inner[i] != ',')
                    continue;

                var name = inner.Slice(start, i - start).Trim();
                if (name.Length > 0)
                    (names ??= []).Add(name.ToString());
                start = i + 1;
            }

            return names;
        }
    }
}
