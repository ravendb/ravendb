using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.IO;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Newtonsoft.Json.Linq;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public abstract class AiAgentForkConversationTestBase : RavenTestBase
    {
        protected AiAgentForkConversationTestBase(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// A point names revisions, and the only revisions there are now are the ones the database's
        /// own configuration writes: a conversation in a collection that keeps none keeps no points.
        /// </summary>
        protected internal override DocumentStore GetDocumentStore(Options options = null, [CallerMemberName] string caller = null)
        {
            var keepingConversationRevisions = options == null ? new Options() : new Options(options);

            keepingConversationRevisions.ModifyDatabaseRecord += record =>
            {
                record.Revisions ??= new RevisionsConfiguration();
                record.Revisions.Collections ??= new Dictionary<string, RevisionsCollectionConfiguration>(StringComparer.OrdinalIgnoreCase);
                record.Revisions.Collections[Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration();
            };

            return base.GetDocumentStore(keepingConversationRevisions, caller);
        }

        internal (string ConversationId, List<SnapshotRevisionEntry> Revisions) ParseToken(IDocumentStore store, string token)
        {
            var database = Databases.GetDocumentDatabaseInstanceFor(store).GetAwaiter().GetResult();
            var parsed = SnapshotToken.Parse(token);
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
            using (ctx.OpenReadTransaction())
                return (parsed.ConversationId, parsed.GetRevisions(ctx, database.DocumentsStorage.RevisionsStorage));
        }

        protected void InjectOpenActionCallWithSubConversation(IDocumentStore store, string conversationId, string toolId, string toolName, string arguments, string subConversationId)
        {
            InjectOpenActionCall(store, conversationId, toolId, toolName, arguments, subConversationId);
        }

        protected void InjectOpenActionCall(IDocumentStore store, string conversationId, string toolId, string toolName, string arguments, string subConversationId = null)
        {
            using var session = store.OpenSession();
            var doc = session.Load<JObject>(conversationId);
            if (doc == null)
                return;

            var openCalls = doc[nameof(ConversationDocument.OpenActionCalls)] as JObject ?? new JObject();

            var callValue = new JObject
            {
                ["ToolId"] = toolId,
                ["Name"] = toolName,
                ["Arguments"] = arguments
            };

            if (subConversationId != null)
                callValue["SubConversationId"] = subConversationId;

            openCalls[toolId] = callValue;
            doc[nameof(ConversationDocument.OpenActionCalls)] = openCalls;

            session.SaveChanges();
        }

        /// <summary>
        /// The shape a sub-agent's conversation has: a system prompt and the question it was handed,
        /// numbered as its own. Pass withMessages: false for a sub-conversation whose content does
        /// not matter to the test.
        /// </summary>
        protected void CreateSubConversationDoc(IDocumentStore store, string parentId, string subConversationId, bool withMessages = false)
        {
            var messages = withMessages
                ? new JArray
                {
                    new JObject { ["role"] = "system", ["content"] = "You are a sub-agent.", ["seq"] = 1 },
                    new JObject { ["role"] = "user", ["content"] = "what the parent asked", ["seq"] = 2 },
                    new JObject { ["role"] = "assistant", ["content"] = "{\"Answer\":\"the sub-agent's answer\"}", ["seq"] = 3 }
                }
                : new JArray();

            using (var session = store.OpenSession())
            {
                var subDoc = new JObject
                {
                    ["Agent"] = "sub-agent",
                    ["Parameters"] = new JObject(),
                    ["Messages"] = messages,
                    ["LastMessageSeq"] = withMessages ? 3 : 0,
                    ["LinkedConversations"] = new JArray(),
                    ["TotalUsage"] = new JObject { ["PromptTokens"] = 0, ["CompletionTokens"] = 0, ["TotalTokens"] = 0, ["CachedTokens"] = 0, ["ReasoningTokens"] = 0 },
                    ["OpenActionCalls"] = new JObject(),
                    ["LastMessageAt"] = DateTime.UtcNow,
                    ["CreatedAt"] = DateTime.UtcNow,
                    ["Expires"] = null,
                    ["CurrentUsage"] = new JObject { ["PromptTokens"] = 0, ["CompletionTokens"] = 0, ["TotalTokens"] = 0, ["CachedTokens"] = 0, ["ReasoningTokens"] = 0 },
                    ["RemainingToolIterations"] = 16,
                    ["SubConversationIds"] = new JArray()
                };
                session.Store(subDoc, subConversationId);

                var metadata = session.Advanced.GetMetadataFor(subDoc);
                metadata[Raven.Client.Constants.Documents.Metadata.Collection] = Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection;

                session.SaveChanges();
            }

            using (var session = store.OpenSession())
            {
                var parentDoc = session.Load<JObject>(parentId);
                if (parentDoc != null)
                {
                    var subIds = parentDoc["SubConversationIds"] as JArray ?? new JArray();
                    subIds.Add(subConversationId);
                    parentDoc["SubConversationIds"] = subIds;
                    session.SaveChanges();
                }
            }
        }

        protected static AiAgentConfiguration CreateTestAgent()
        {
            return new AiAgentConfiguration("test-agent", "fake-connection",
                "You are a test AI agent.")
            {
                SampleObject = "{\"Answer\":\"response\"}"
            };
        }

        protected static AiAgentConfiguration CreateTestAgentWithTruncation()
        {
            var agent = new AiAgentConfiguration("test-agent-truncation", "fake-connection",
                "You are a test AI agent.")
            {
                SampleObject = "{\"Answer\":\"response\"}",
                ChatTrimming = new AiAgentChatTrimmingConfiguration
                {
                    Truncate = new AiAgentTruncateChat
                    {
                        MessagesLengthBeforeTruncate = 5,
                        MessagesLengthAfterTruncate = 3
                    },
                    History = new AiAgentHistoryConfiguration()
                }
            };
            return agent;
        }

        protected async Task<AiInternalConversationResult> RunTurnAsync(
            DocumentDatabase database, string conversationId, string prompt,
            bool snapshotEachTurn = false,
            AiAgentConfiguration agent = null,
            Dictionary<string, object> parameters = null,
            Action duringTheCall = null,
            string answer = null,
            bool cancelPendingActionTools = false)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn };
                if (parameters != null)
                {
                    foreach (var (key, value) in parameters)
                        creation.AddParameter(key, value);
                }

                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        duringTheCall?.Invoke();

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new StringContent(answer ?? MockLlm.CreateAnswerResponse($"\"{prompt} - response\""))
                        };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(agent ?? CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector: null, cancelPendingActionTools: cancelPendingActionTools);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<AiInternalConversationResult> RunTurnCarryingAnArtificialActionAsync(
            DocumentDatabase database, string conversationId, string prompt, string toolId, string response, bool snapshotEachTurn)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var actions = context.ReadObject(new DynamicJsonValue
                {
                    ["array"] = new DynamicJsonArray(new[]
                    {
                        new DynamicJsonValue { ["ToolId"] = toolId, ["Content"] = response }
                    })
                }, "artificial-actions");
                actions.TryGet("array", out BlittableJsonReaderArray artificialActions);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ => new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(MockLlm.CreateAnswerResponse($"\"{prompt} - response\""))
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = null,
                    CreationOptions = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn },
                    UserPrompt = prompt,
                    ArtificialActions = artificialActions
                }, changeVector: null);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        /// <summary>
        /// Finishes a turn that was parked on an open action call: the request carries the answer to
        /// the tool and no prompt of its own.
        /// </summary>
        protected async Task<AiInternalConversationResult> RunActionResponseTurnAsync(
            DocumentDatabase database, string conversationId, string toolId, string response, bool snapshotEachTurn)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn };
                var responses = context.ReadObject(new DynamicJsonValue
                {
                    ["array"] = new DynamicJsonArray(new[]
                    {
                        new DynamicJsonValue { ["ToolId"] = toolId, ["Content"] = response }
                    })
                }, "action-responses");
                responses.TryGet("array", out BlittableJsonReaderArray actionResponses);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ => new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(MockLlm.CreateAnswerResponse($"\"{response} - acknowledged\""))
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = null,
                    CreationOptions = creation,
                    ActionResponses = actionResponses
                }, changeVector: null);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<AiInternalConversationResult> RunTurnWithConcurrentWriteAsync(
            DocumentDatabase database, IDocumentStore store, string conversationId, string prompt,
            string changeVector, bool snapshotEachTurn)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn };
                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        using (var session = store.OpenSession())
                        {
                            var document = session.Load<JObject>(conversationId);
                            document["Debug"] = document["Debug"]?.Value<bool>() != true;
                            session.SaveChanges();
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new StringContent(MockLlm.CreateAnswerResponse($"\"{prompt} - response\""))
                        };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<(string Streamed, Exception Error)> RunStreamingTurnWithConcurrentWriteAsync(
            DocumentDatabase database, IDocumentStore store, string conversationId, string prompt, bool snapshotEachTurn)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn };
                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        using (var session = store.OpenSession())
                        {
                            var document = session.Load<JObject>(conversationId);
                            document["Debug"] = document["Debug"]?.Value<bool>() != true;
                            session.SaveChanges();
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new StringContent(
                                Wire.Stream(Wire.ContentDelta($"{{\"Answer\":\"{prompt} - response\"}}"), Wire.FinishChunk("stop")),
                                Encoding.UTF8, "text/event-stream")
                        };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector: null);

                using var clientStream = new MemoryStream();

                try
                {
                    await handler.HandleStreamingRequestAsync(context, clientStream, "Answer", CancellationToken.None);
                    return (Encoding.UTF8.GetString(clientStream.ToArray()), null);
                }
                catch (Exception e)
                {
                    return (Encoding.UTF8.GetString(clientStream.ToArray()), e);
                }
            }
        }

        protected async Task<AiInternalConversationResult> RunTurnTouchingDuringTheCallAsync(
            DocumentDatabase database, IDocumentStore store, string conversationId, string prompt,
            string documentToTouch, string agentValue)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = true };
                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        using (var session = store.OpenSession())
                        {
                            var document = session.Load<JObject>(documentToTouch);
                            document["Agent"] = agentValue;
                            session.SaveChanges();
                        }

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new StringContent(MockLlm.CreateAnswerResponse($"\"{prompt} - response\""))
                        };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector: null);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<AiInternalConversationResult> RunTurnWhileAnotherTurnCommitsAsync(
            DocumentDatabase database, string conversationId, string prompt, Action duringTheCall = null)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = true };
                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        duringTheCall?.Invoke();
                        RunTurnAsync(database, conversationId, "concurrent turn", snapshotEachTurn: false)
                            .GetAwaiter().GetResult();

                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            Content = new StringContent(MockLlm.CreateAnswerResponse($"\"{prompt} - response\""))
                        };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector: null);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<AiInternalConversationResult> RunFailingTurnAsync(
            DocumentDatabase database, string conversationId, string prompt)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var creation = new AiConversationCreationOptions { SnapshotEachTurn = true };
                var blittable = context.ReadObject(creation.ToJson(), "params");
                blittable.TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject blittableParams);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ => new HttpResponseMessage(HttpStatusCode.BadRequest)
                    {
                        Content = new StringContent("{\"error\":{\"message\":\"refused\",\"type\":\"invalid_request_error\"}}")
                    })
                {
                    Authentication = null
                };

                handler.Initialize(CreateTestAgent(), conversationId, new RequestBody
                {
                    Parameters = blittableParams,
                    CreationOptions = creation,
                    UserPrompt = prompt
                }, changeVector: null);

                return await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }

        protected async Task<AiConversationMessagesResult> GetDetailedMessagesAsync(
            Raven.Client.Documents.IDocumentStore store, string conversationId)
        {
            return await store.AI.GetConversationMessagesAsync(
                new GetConversationMessagesOptions
                {
                    ConversationId = conversationId,
                    DetailLevel = AiConversationDetailLevel.Detailed,
                    PageSize = 100
                });
        }

        /// <summary>
        /// The token for the tree as it stands, without running a turn. The client API for this was
        /// dropped - a turn with SnapshotEachTurn is how a point is taken - but a test that builds a
        /// state by hand still needs to name exactly that state. The writes that built it made the
        /// revisions, as they do for a turn.
        /// </summary>
        protected static Task<string> TakeASnapshotAsync(DocumentDatabase database, string conversationId)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
            {
                using var stored = database.DocumentsStorage.Get(context, conversationId);

                // a conversation that is no longer there is left to Of, which is what a turn would meet
                var tree = stored?.Data == null
                    ? null
                    : ThePointTheQuestionWasAskedAt.TheTreeAsTheTurnBeforeLeftIt(context, database.DocumentsStorage, conversationId, stored.Data);

                return Task.FromResult(ThePointTheQuestionWasAskedAt.Of(context, database, conversationId, tree));
            }
        }

        /// <summary>
        /// The number of the question that opened the named turn - what a caller passes to come back
        /// to the state before it.
        /// </summary>
        protected async Task<long> SeqOfTheQuestionAsync(IDocumentStore store, string conversationId, string turn)
        {
            var messages = (await GetDetailedMessagesAsync(store, conversationId)).Messages;
            return messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains(turn) == true).Seq;
        }

        /// <summary>
        /// The last question the conversation was asked. A copy taken there holds every turn but the last,
        /// which is as close as a conversation comes to being copied whole: no point names the state after
        /// its last turn until the next question is asked.
        /// </summary>
        protected async Task<long> TheLastQuestionAsync(IDocumentStore store, string conversationId)
        {
            var messages = (await GetDetailedMessagesAsync(store, conversationId)).Messages;
            return messages.Last(m => m.Role == AiMessageRole.User).Seq;
        }

        /// <summary>
        /// Asks a question carrying a point for the tree as it stands, the way a turn does.
        /// Returns the number to pass to a fork or a rewind.
        /// </summary>
        protected static async Task<long> AQuestionAskedWhereTheStateStandsAsync(IDocumentStore store, DocumentDatabase database, string conversationId)
        {
            var snapshotToken = await TakeASnapshotAsync(database, conversationId);

            using var session = store.OpenSession();
            var conversation = session.Load<JObject>(conversationId);
            var messages = (JArray)conversation["Messages"];

            var seq = conversation[nameof(ConversationDocument.LastMessageSeq)]?.Value<long>() ?? messages.Count;
            seq++;

            messages.Add(new JObject
            {
                ["role"] = "user",
                ["content"] = "a question asked where the state stands",
                ["seq"] = seq,
                ["date"] = DateTime.UtcNow,
                ["snapshotToken"] = snapshotToken
            });

            conversation[nameof(ConversationDocument.LastMessageSeq)] = seq;
            session.SaveChanges();

            return seq;
        }

        protected static void AssertExactMessageCount(AiConversationMessagesResult result, int expectedTurnCount, string description)
        {
            // System prompt = 1 message, each turn = 2 messages (user + assistant)
            int expected = 1 + 2 * expectedTurnCount;
            Assert.True(expected == result.Messages.Count,
                $"{description}: expected {expectedTurnCount} turns ({expected} messages), got {result.Messages.Count}");
        }

        protected List<string> GetLinkedConversations(IDocumentStore store, string conversationId)
        {
            using var session = store.OpenSession();
            var doc = session.Load<JObject>(conversationId);
            if (doc == null)
                return new List<string>();
            var linked = doc[nameof(ConversationDocument.LinkedConversations)] as JArray;
            return linked?.Select(x => x.ToString()).ToList() ?? new List<string>();
        }

        /// <summary>
        /// The points the stored document carries, in the order its messages do. The transcript marks
        /// which questions can be gone back to, not which message each point was written onto.
        /// </summary>
        protected List<string> PointsOf(IDocumentStore store, string conversationId)
        {
            var messages = GetDocumentAsJObject(store, conversationId)?[nameof(ConversationDocument.Messages)] as JArray;
            return messages?.Children<JObject>()
                .Select(m => m["snapshotToken"]?.ToString())
                .Where(token => token != null)
                .ToList() ?? new List<string>();
        }

        /// <summary>
        /// Whether a history document of the conversation holds a message with this content. Tests
        /// about a message trimming has moved need it as a premise, and the transcript cannot show it:
        /// the whole point there is that the message appears once however many copies exist.
        /// </summary>
        protected bool HistoryHoldsAMessageContaining(IDocumentStore store, string conversationId, string content)
        {
            foreach (var historyId in GetLinkedConversations(store, conversationId))
            {
                var messages = GetDocumentAsJObject(store, historyId)?[nameof(ConversationDocument.Messages)] as JArray;
                if (messages != null && messages.Children<JObject>().Any(m => m["content"]?.ToString()?.Contains(content) == true))
                    return true;
            }

            return false;
        }

        /// <summary>
        /// Whether a history document of the conversation holds the named question with a point on it.
        /// A question trimmed away in its own turn can only be come back to if the point went with it.
        /// </summary>
        protected bool HistoryHoldsThePointOf(IDocumentStore store, string conversationId, string question)
        {
            foreach (var historyId in GetLinkedConversations(store, conversationId))
            {
                var messages = GetDocumentAsJObject(store, historyId)?[nameof(ConversationDocument.Messages)] as JArray;
                if (messages == null)
                    continue;

                foreach (var message in messages.Children<JObject>())
                {
                    if (message["content"]?.ToString()?.Contains(question) == true && message["snapshotToken"] != null)
                        return true;
                }
            }

            return false;
        }

        protected HashSet<string> GetSubConversationIds(IDocumentStore store, string conversationId)
        {
            using var session = store.OpenSession();
            var doc = session.Load<JObject>(conversationId);
            if (doc == null)
                return new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var subs = doc[nameof(ConversationDocument.SubConversationIds)] as JArray;
            if (subs == null)
                return new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            return subs.Select(x => x.ToString()).ToHashSet(StringComparer.OrdinalIgnoreCase);
        }

        protected bool DocumentExists(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Advanced.Exists(documentId);
        }

        protected string GetChangeVector(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            var document = session.Load<JObject>(documentId);
            return document == null ? null : session.Advanced.GetChangeVectorFor(document);
        }

        protected int CountRevisions(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Advanced.Revisions.GetMetadataFor(documentId, pageSize: 1024).Count;
        }

        /// <summary>The versions a document's revisions hold, newest first.</summary>
        protected List<string> RevisionChangeVectors(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Advanced.Revisions.GetMetadataFor(documentId, pageSize: 1024)
                .Select(metadata => metadata.GetString(Constants.Documents.Metadata.ChangeVector))
                .ToList();
        }

        protected bool HasOpenActionCalls(IDocumentStore store, string conversationId)
        {
            using var session = store.OpenSession();
            var doc = session.Load<JObject>(conversationId);
            if (doc == null)
                return false;
            var openCalls = doc[nameof(ConversationDocument.OpenActionCalls)] as JObject;
            return openCalls != null && openCalls.Count > 0;
        }

        protected Dictionary<string, Dictionary<string, object>> GetOpenActionCalls(IDocumentStore store, string conversationId)
        {
            using var session = store.OpenSession();
            var doc = session.Load<JObject>(conversationId);
            var openCalls = doc?[nameof(ConversationDocument.OpenActionCalls)] as JObject;
            if (openCalls == null)
                return new Dictionary<string, Dictionary<string, object>>();

            var result = new Dictionary<string, Dictionary<string, object>>();
            foreach (var prop in openCalls.Properties())
            {
                var callObj = prop.Value as JObject;
                if (callObj == null)
                    continue;
                var entry = new Dictionary<string, object>();
                foreach (var inner in callObj.Properties())
                    entry[inner.Name] = inner.Value.Type == JTokenType.String ? inner.Value.ToString() : (object)inner.Value;
                result[prop.Name] = entry;
            }
            return result;
        }

        protected JObject GetDocumentAsJObject(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Load<JObject>(documentId);
        }

        protected void PutRogueDocument(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            session.Store(new JObject { ["Rogue"] = true }, documentId);
            session.SaveChanges();
        }

        protected void DeleteDocument(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            session.Delete(documentId);
            session.SaveChanges();
        }
    }
}
