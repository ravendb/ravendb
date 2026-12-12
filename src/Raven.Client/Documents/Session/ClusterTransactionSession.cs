using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Documents.Session.Operations.Lazy;
using Raven.Client.Exceptions.Documents.Session;
using Raven.Client.Json.Serialization;
using Raven.Client.Util;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Session
{
    public abstract class ClusterTransactionOperationsBase<TSession> : ClusterTransactionOperationsBase
        where TSession : InMemoryDocumentSessionOperations
    {
        protected ClusterTransactionOperationsBase(TSession session) : base(session)
        {
            Session = session;
        }

        protected TSession Session { get; }
    }

    public abstract class ClusterTransactionOperationsBase : IClusterTransactionOperationsBase
    {
        internal readonly InMemoryDocumentSessionOperations _session;

        private readonly Dictionary<string, CompareExchangeSessionValue> _state = new(StringComparer.OrdinalIgnoreCase);

        private readonly Dictionary<string, CompareExchangeValue<BlittableJsonReaderObject>> _compareExchangeIncludes = new(StringComparer.OrdinalIgnoreCase);

        private Dictionary<string, string> _missingDocumentsToAtomicGuardIndex;

        internal bool TryGetMissingAtomicGuardFor(string docId, out string changeVector)
        {
            if (_missingDocumentsToAtomicGuardIndex == null)
            {
                changeVector = null;
                return false;
            }

            return _missingDocumentsToAtomicGuardIndex.TryGetValue(docId, out changeVector);
        }

        internal async Task<string> GetAtomicGuardAsyncInternal(string documentId, CancellationToken token = default)
        {
            if (string.IsNullOrWhiteSpace(documentId))
                throw new ArgumentNullException(nameof(documentId));

            if (TryGetMissingAtomicGuardFor(documentId, out var changeVector))
                return changeVector;

            var atomicGuardKey = ClusterWideTransactionHelper.GetAtomicGuardKey(documentId);

            using (_session.AsyncTaskHolder())
            {
                _session.IncrementRequestCount();

                var value = await _session.Operations.SendAsync(
                    new GetCompareExchangeValueOperation<BlittableJsonReaderObject>(atomicGuardKey, materializeMetadata: false, clusterWideTx: true),
                    sessionInfo: _session.SessionInfo, token: token).ConfigureAwait(false);

                return value == null ? null : TrackAtomicGuard(documentId, value);
            }
        }

        internal async Task<Dictionary<string, string>> GetAtomicGuardsAsyncInternal(string[] documentIds, CancellationToken token = default)
        {
            var keys = GetAtomicGuardKeysToFetch(documentIds, out var result);
            if (keys == null)
                return result;

            using (_session.AsyncTaskHolder())
            {
                _session.IncrementRequestCount();

                var values = await _session.Operations.SendAsync(
                    new GetCompareExchangeValuesOperation<BlittableJsonReaderObject>(keys, materializeMetadata: false, clusterWideTx: true),
                    sessionInfo: _session.SessionInfo, token: token).ConfigureAwait(false);

                TrackAtomicGuards(values, result);
            }

            return result;
        }

        /// <summary>
        /// Fills <paramref name="result"/> with every requested ID (the session's guard, or null), and returns the
        /// atomic guard keys of the IDs the session does not know, or null when there are none.
        /// </summary>
        internal string[] GetAtomicGuardKeysToFetch(string[] documentIds, out Dictionary<string, string> result)
        {
            if (documentIds == null)
                throw new ArgumentNullException(nameof(documentIds));

            result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            List<string> keys = null;
            foreach (var documentId in documentIds)
            {
                if (string.IsNullOrWhiteSpace(documentId))
                    throw new ArgumentException("Document IDs cannot be null or whitespace", nameof(documentIds));

                if (result.ContainsKey(documentId))
                    continue;

                if (TryGetMissingAtomicGuardFor(documentId, out var changeVector))
                {
                    result[documentId] = changeVector;
                    continue;
                }

                result[documentId] = null;
                keys ??= new List<string>();
                keys.Add(ClusterWideTransactionHelper.GetAtomicGuardKey(documentId));
            }

            return keys?.ToArray();
        }

        internal void TrackAtomicGuards(IEnumerable<KeyValuePair<string, CompareExchangeValue<BlittableJsonReaderObject>>> values, Dictionary<string, string> result)
        {
            foreach (var kvp in values)
            {
                if (kvp.Value == null)
                    continue;

                var documentId = ClusterWideTransactionHelper.ExtractDocumentIdFromAtomicGuard(kvp.Key);
                result[documentId] = TrackAtomicGuard(documentId, kvp.Value);
            }
        }

        private string TrackAtomicGuard(string documentId, CompareExchangeValue<BlittableJsonReaderObject> value)
        {
            var changeVector = value.ChangeVector;

            if (changeVector == null && value.Index > 0)
            {
                var clusterTransactionId = _session.SessionInfo?.ClusterTransactionId;
                if (clusterTransactionId == null)
                    return null;

                changeVector = $"{Constants.ChangeVector.TrxnTag}:{value.Index}-{clusterTransactionId}";
            }

            if (changeVector != null)
            {
                _missingDocumentsToAtomicGuardIndex ??= new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                _missingDocumentsToAtomicGuardIndex[documentId] = changeVector;
            }

            return changeVector;
        }

        internal int NumberOfTrackedCompareExchangeValues => _state.Count;

        protected ClusterTransactionOperationsBase(InMemoryDocumentSessionOperations session)
        {
            if (session.TransactionMode != TransactionMode.ClusterWide)
            {
                throw new InvalidOperationException($"This function is part of cluster transaction session, in order to use it you have to open the Session with '{nameof(TransactionMode.ClusterWide)}' option.");
            }

            _session = session;
        }

        internal bool IsTracked(string key)
        {
            return TryGetCompareExchangeValueFromSession(key, out _);
        }

        public CompareExchangeValue<T> CreateCompareExchangeValue<T>(string key, T item)
        {
            if (key is null)
                throw new ArgumentNullException(nameof(key));

            if (TryGetCompareExchangeValueFromSession(key, out var sessionValue) == false)
                _state[key] = sessionValue = new CompareExchangeSessionValue(key, 0, CompareExchangeSessionValue.CompareExchangeValueState.None);

            return sessionValue.Create(item);
        }

        public void DeleteCompareExchangeValue<T>(CompareExchangeValue<T> item)
        {
            if (item is null)
                throw new ArgumentNullException(nameof(item));

            if (TryGetCompareExchangeValueFromSession(item.Key, out var sessionValue) == false)
                _state[item.Key] = sessionValue = new CompareExchangeSessionValue(item.Key, 0, CompareExchangeSessionValue.CompareExchangeValueState.None);

            sessionValue.Delete(item.Index);
        }

        public void DeleteCompareExchangeValue(string key, long index)
        {
            if (key is null)
                throw new ArgumentNullException(nameof(key));

            if (TryGetCompareExchangeValueFromSession(key, out var sessionValue) == false)
                _state[key] = sessionValue = new CompareExchangeSessionValue(key, 0, CompareExchangeSessionValue.CompareExchangeValueState.None);

            sessionValue.Delete(index);
        }

        public void Clear()
        {
            _state.Clear();
            _compareExchangeIncludes.Clear();
            _missingDocumentsToAtomicGuardIndex?.Clear();
        }

        public void Store(string documentId, object entity, string atomicGuardChangeVector)
        {
            if (entity == null)
                throw new ArgumentNullException(nameof(entity));

            if (string.IsNullOrWhiteSpace(documentId))
                throw new ArgumentNullException(nameof(documentId));

            var session = _session;

            if (session.NoTracking)
                throw new InvalidOperationException("Cannot store entity. Entity tracking is disabled in this session.");

            // Entity already tracked under a DIFFERENT id → error (same semantics as StoreInternal)
            if (session.DocumentsByEntity.TryGetValue(entity, out var existing)
                && existing.Id != null
                && existing.Id.Equals(documentId, StringComparison.OrdinalIgnoreCase) == false)
            {
                throw new NonUniqueObjectException(
                    $"Attempted to associate a different object with id '{documentId}'. " +
                    $"The entity is already tracked with id '{existing.Id}'.");
            }

            // Same entity, same ID → just update the atomic guard CV
            if (existing != null)
            {
                existing.ChangeVector = atomicGuardChangeVector;
                return;
            }

            // ID already tracked → throw (caller should use a clean session)
            if (session.DocumentsById.TryGetValue(documentId, out _))
            {
                throw new NonUniqueObjectException("Attempted to associate a different object with id '" + documentId + "'.");
            }

            // Check for deferred commands
            if (session.DeferredCommandsDictionary.ContainsKey((documentId, CommandType.ClientAnyCommand, null)))
                throw new InvalidOperationException("Can't store document, there is a deferred command registered for this document in the session. Document ID: " + documentId);

            if (session.DeletedEntities.Contains(entity))
                throw new InvalidOperationException("Can't store object, it was already deleted in this session. Document ID: " + documentId);

            session.GenerateEntityIdOnTheClient.TrySetIdentity(entity, documentId);

            var metadata = InMemoryDocumentSessionOperations.CreateDocumentMetadata(entity,
                session.RequestExecutor.Conventions);

            session.StoreEntityInUnitOfWork(documentId, entity, atomicGuardChangeVector, metadata, ConcurrencyCheckMode.Auto);
        }

        protected async Task<CompareExchangeValue<T>> GetCompareExchangeValueAsyncInternal<T>(string key, CancellationToken token = default)
        {
            var v = GetCompareExchangeValueFromSessionInternal<T>(key, out var notTracked);
            if (notTracked == false)
                return v;

            using (_session.AsyncTaskHolder())
            {
                _session.IncrementRequestCount();

                var value = await _session.Operations.SendAsync(new GetCompareExchangeValueOperation<BlittableJsonReaderObject>(key, materializeMetadata: false), sessionInfo: _session._sessionInfo, token: token).ConfigureAwait(false);
                if (value == null)
                {
                    RegisterMissingCompareExchangeValue(key);
                    return null;
                }

                var sessionValue = RegisterCompareExchangeValue(value);
                return sessionValue?.GetValue<T>(_session.Conventions);
            }
        }

        protected async Task<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValuesAsyncInternal<T>(string[] keys, CancellationToken token = default)
        {
            var results = GetCompareExchangeValuesFromSessionInternal<T>(keys, out var notTrackedKeys);

            if (notTrackedKeys == null || notTrackedKeys.Count == 0)
                return results;

            using (_session.AsyncTaskHolder())
            {
                _session.IncrementRequestCount();

                var keysArray = notTrackedKeys.ToArray();
                var values = await _session.Operations.SendAsync(new GetCompareExchangeValuesOperation<BlittableJsonReaderObject>(keysArray, materializeMetadata: false), sessionInfo: _session._sessionInfo, token: token).ConfigureAwait(false);

                foreach (var key in keysArray)
                {
                    if (values.TryGetValue(key, out var value) == false || value == null)
                    {
                        RegisterMissingCompareExchangeValue(key);
                        results.Add(key, null);
                        continue;
                    }

                    var sessionValue = RegisterCompareExchangeValue(value);
                    results.Add(value.Key, sessionValue.GetValue<T>(_session.Conventions));
                }

                return results;
            }
        }

        protected async Task<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValuesAsyncInternal<T>(string startsWith, int start, int pageSize, CancellationToken token = default)
        {
            using (_session.AsyncTaskHolder())
            {
                _session.IncrementRequestCount();

                var values = await _session.Operations.SendAsync(new GetCompareExchangeValuesOperation<BlittableJsonReaderObject>(startsWith, start, pageSize), sessionInfo: _session.SessionInfo, token: token).ConfigureAwait(false);
                var results = new Dictionary<string, CompareExchangeValue<T>>();

                foreach (var keyValue in values)
                {
                    var key = keyValue.Key;
                    var value = keyValue.Value;

                    if (value == null)
                    {
                        RegisterMissingCompareExchangeValue(key);
                        results.Add(key, null);
                        continue;
                    }

                    var sessionValue = RegisterCompareExchangeValue(value);
                    results.Add(key, sessionValue.GetValue<T>(_session.Conventions));
                }

                return results;
            }
        }

        internal CompareExchangeValue<T> GetCompareExchangeValueFromSessionInternal<T>(string key, out bool notTracked)
        {
            if (TryGetCompareExchangeValueFromSession(key, out var sessionValue))
            {
                notTracked = false;
                return sessionValue.GetValue<T>(_session.Conventions);
            }

            notTracked = true;
            return null;
        }

        internal Dictionary<string, CompareExchangeValue<T>> GetCompareExchangeValuesFromSessionInternal<T>(string[] keys, out HashSet<string> notTrackedKeys)
        {
            notTrackedKeys = null;
            var results = new Dictionary<string, CompareExchangeValue<T>>(StringComparer.OrdinalIgnoreCase);
            if (keys == null || keys.Length == 0)
                return results;

            foreach (var key in keys)
            {
                if (TryGetCompareExchangeValueFromSession(key, out var sessionValue))
                {
                    results[key] = sessionValue.GetValue<T>(_session.Conventions);
                    continue;
                }

                if (notTrackedKeys == null)
                    notTrackedKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                notTrackedKeys.Add(key);
            }

            return results;
        }

        internal CompareExchangeSessionValue RegisterMissingCompareExchangeValue(string key)
        {
            var value = new CompareExchangeSessionValue(key, -1, CompareExchangeSessionValue.CompareExchangeValueState.Missing);
            if (_session.NoTracking)
                return value;

            _state.Add(key, value);
            return value;
        }

        internal void RegisterCompareExchangeIncludes(BlittableJsonReaderObject values, bool includingMissingAtomicGuards)
        {
            if (_session.NoTracking)
                return;

            if (values != null)
            {
                var propertyDetails = new BlittableJsonReaderObject.PropertyDetails();
                for (var i = 0; i < values.Count; i++)
                {
                    values.GetPropertyByIndex(i, ref propertyDetails);

                    var value = propertyDetails.Value as BlittableJsonReaderObject;

                    var val = CompareExchangeValueResultParser<BlittableJsonReaderObject>.GetSingleValue(value, materializeMetadata: false, _session.Conventions);
                    if (includingMissingAtomicGuards &&
                       ClusterWideTransactionHelper.IsAtomicGuardKey(val.Key) &&
                        val.ChangeVector != null)
                    {
                        _missingDocumentsToAtomicGuardIndex ??= new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                        _missingDocumentsToAtomicGuardIndex.Add(ClusterWideTransactionHelper.ExtractDocumentIdFromAtomicGuard(val.Key), val.ChangeVector);
                    }
                    else if (val.Index < 0)
                    {
                        RegisterMissingCompareExchangeInclude(val.Key);
                    }
                    else
                    {
                        RegisterCompareExchangeInclude(val);
                    }
                }
            }
        }

        internal CompareExchangeSessionValue RegisterCompareExchangeValue(CompareExchangeValue<BlittableJsonReaderObject> value)
        {
            Debug.Assert(value != null, "value != null");

            AssertNotAtomicGuard(value);

            if (_session.NoTracking)
                return new CompareExchangeSessionValue(value);

            _compareExchangeIncludes.Remove(value.Key);

            if (_state.TryGetValue(value.Key, out var sessionValue) == false)
                return _state[value.Key] = new CompareExchangeSessionValue(value);

            sessionValue.UpdateValue(value, _session);

            return sessionValue;
        }

        internal void RegisterCompareExchangeInclude(CompareExchangeValue<BlittableJsonReaderObject> value)
        {
            Debug.Assert(value != null, "value != null");

            AssertNotAtomicGuard(value);

            if (_session.NoTracking)
                return;

            _compareExchangeIncludes[value.Key] = value;
        }

        private void RegisterMissingCompareExchangeInclude(string key)
        {
            AssertNotAtomicGuard(key);

            if (_session.NoTracking)
                return;
            
            _compareExchangeIncludes[key] = new CompareExchangeValue<BlittableJsonReaderObject>(key, -1, null);
        }

        private static void AssertNotAtomicGuard(CompareExchangeValue<BlittableJsonReaderObject> value) => AssertNotAtomicGuard(value.Key);
        private static void AssertNotAtomicGuard(string key)
        {
            if (key.StartsWith(Constants.CompareExchange.RvnAtomicPrefix, StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException($"'{key}' is an atomic guard and you cannot load it via the session");
        }

        private bool TryGetCompareExchangeValueFromSession(string key, out CompareExchangeSessionValue value)
        {
            if (_state.TryGetValue(key, out value) && value != null)
                return true;

            if (_compareExchangeIncludes.TryGetValue(key, out var includeValue) && includeValue != null)
            {
                value = RegisterCompareExchangeValue(includeValue);
                return true;
            }

            return false;
        }

        internal void PrepareCompareExchangeEntities(InMemoryDocumentSessionOperations.SaveChangesData result)
        {
            if (_state.Count == 0)
                return;

            foreach (var kvp in _state)
            {
                var command = kvp.Value.GetCommand(_session.Conventions, _session.Context, _session.JsonSerializer);
                if (command == null)
                    continue;

                result.SessionCommands.Add(command);
            }
        }

        internal void UpdateState(string key, long index)
        {
            if (TryGetCompareExchangeValueFromSession(key, out var sessionValue) == false)
                return;

            sessionValue.UpdateState(index);
        }

        internal sealed class CompareExchangeSessionValue
        {
            private readonly string _key;

            private long _index;

            private CompareExchangeValue<BlittableJsonReaderObject> _originalValue;

            private ICompareExchangeValue _value;

            public CompareExchangeValueState _state;

            public CompareExchangeSessionValue(string key, long index, CompareExchangeValueState state)
            {
                _key = key ?? throw new ArgumentNullException(nameof(key));
                _index = index;
                _state = state;
            }

            public CompareExchangeSessionValue(CompareExchangeValue<BlittableJsonReaderObject> value)
                : this(value.Key, value.Index, value.Index >= 0 ? CompareExchangeValueState.None : CompareExchangeValueState.Missing)
            {
                if (value.Index > 0)
                    _originalValue = value;
            }

            internal CompareExchangeValue<T> GetValue<T>(DocumentConventions conventions)
            {
                switch (_state)
                {
                    case CompareExchangeValueState.None:
                    case CompareExchangeValueState.Created:
                        {
                            if (_value is CompareExchangeValue<T> v)
                                return v;

                            if (_value != null)
                                throw new InvalidOperationException("Value cannot be null.");

                            T entity = default;
                            if (_originalValue is { Value: not null })
                                entity = CompareExchangeValueResultParser<T>.DeserializeObject(_originalValue.Value, conventions);

                            var value = new CompareExchangeValue<T>(_key, _index, entity, _originalValue?.Metadata);
                            _value = value;

                            return value;
                        }
                    case CompareExchangeValueState.Missing:
                    case CompareExchangeValueState.Deleted:
                        return null;
                    default:
                        throw new NotSupportedException($"Not supported state: '{_state}'");
                }
            }

            internal CompareExchangeValue<T> Create<T>(T item)
            {
                AssertState();

                if (_value != null)
                    throw new InvalidOperationException($"The compare exchange value with key '{_key}' is already tracked.");

                _index = 0;
                var value = new CompareExchangeValue<T>(_key, _index, item);
                _value = value;
                _state = CompareExchangeValueState.Created;
                return value;
            }

            internal void Delete(long index)
            {
                AssertState();

                _index = index;
                _state = CompareExchangeValueState.Deleted;
            }

            private void AssertState()
            {
                switch (_state)
                {
                    case CompareExchangeValueState.None:
                    case CompareExchangeValueState.Missing:
                        return;
                    case CompareExchangeValueState.Created:
                        throw new InvalidOperationException($"The compare exchange value with key '{_key}' was already stored.");
                    case CompareExchangeValueState.Deleted:
                        throw new InvalidOperationException($"The compare exchange value with key '{_key}' was already deleted.");
                }
            }

            internal ICommandData GetCommand(DocumentConventions conventions, JsonOperationContext context, IJsonSerializer jsonSerializer)
            {
                switch (_state)
                {
                    case CompareExchangeValueState.None:
                    case CompareExchangeValueState.Created:
                        if (_value == null)
                            return null;

                        var entity = CompareExchangeValueBlittableJsonConverter.ConvertToBlittable(_value.Value, conventions, context, jsonSerializer);
                        var entityJson = entity as BlittableJsonReaderObject;
                        BlittableJsonReaderObject metadata = null;
                        _originalValue?.Value?.TryGet(Constants.Documents.Metadata.Key, out metadata);
                        var metadataHasChanged = false;
                        if (_value.HasMetadata && _value.Metadata.Count != 0)
                        {
                            if (metadata == null)
                            {
                                metadataHasChanged = true;
                                metadata = PrepareMetadataForPut(_key, _value.Metadata, conventions, context); //create new metadata (because there wasn't any metadata before)
                            }
                            else
                            {
                                ValidateMetadataForPut(_key, _value.Metadata);
                                metadataHasChanged = InMemoryDocumentSessionOperations.UpdateMetadataModifications(_value.Metadata, metadata); //add modifications to the existing metadata
                            }
                        }

                        BlittableJsonReaderObject entityToInsert = null;

                        if (entityJson == null || metadataHasChanged)
                            entityJson = entityToInsert = ConvertEntity(_key, entity, metadata);

                        var newValue = new CompareExchangeValue<BlittableJsonReaderObject>(_key, _index, entityJson);

                        var hasChanged = _originalValue == null || metadataHasChanged || HasChanged(_originalValue, newValue);
                        _originalValue = newValue;

                        if (hasChanged == false)
                            return null;

                        if (entityToInsert == null)
                            entityToInsert = ConvertEntity(_key, entity, metadata);

                        return new PutCompareExchangeCommandData(newValue.Key, entityToInsert, newValue.Index);
                    case CompareExchangeValueState.Deleted:
                        return new DeleteCompareExchangeCommandData(_key, _index);
                    case CompareExchangeValueState.Missing:
                        return null;
                    default:
                        throw new NotSupportedException($"Not supported state: '{_state}'");
                }

                BlittableJsonReaderObject ConvertEntity(string key, object entity, BlittableJsonReaderObject metadata = null)
                {
                    var djv = new DynamicJsonValue
                    {
                        [Constants.CompareExchange.ObjectFieldName] = entity
                    };

                    if (metadata == null)
                        return context.ReadObject(djv, key);

                    djv[Constants.Documents.Metadata.Key] = metadata;
                    return context.ReadObject(djv, key);
                }
            }

            internal bool HasChanged(CompareExchangeValue<BlittableJsonReaderObject> originalValue, CompareExchangeValue<BlittableJsonReaderObject> newValue)
            {
                if (ReferenceEquals(originalValue, newValue))
                    return false;

                if (string.Equals(originalValue.Key, newValue.Key, StringComparison.OrdinalIgnoreCase) == false)
                    throw new InvalidOperationException($"Keys do not match. Expected '{originalValue.Key}' but was '{newValue.Key}'.");

                if (originalValue.Index != newValue.Index)
                    return true;

                if (originalValue.Value == null)
                    return true;

                return originalValue.Value.Equals(newValue.Value) == false;
            }

            public enum CompareExchangeValueState
            {
                None,
                Created,
                Deleted,
                Missing
            }

            internal void UpdateState(long index)
            {
                _index = index;
                _state = CompareExchangeValueState.None;

                if (_originalValue != null)
                    _originalValue.Index = index;

                if (_value != null)
                    _value.Index = index;
            }

            internal void UpdateValue(CompareExchangeValue<BlittableJsonReaderObject> value, InMemoryDocumentSessionOperations session)
            {
                _index = value.Index;
                _state = value.Index >= 0 ? CompareExchangeValueState.None : CompareExchangeValueState.Missing;

                _originalValue = value;

                if (_value != null)
                {
                    _value.Index = _index;

                    if (_value.Value != null)
                        session.JsonConverter.PopulateEntity(_value.Value, value.Value, session.JsonSerializer);
                }
            }

            internal static BlittableJsonReaderObject PrepareMetadataForPut(string key, IMetadataDictionary metadataDictionary, DocumentConventions conventions, JsonOperationContext context)
            {
                ValidateMetadataForPut(key, metadataDictionary);

                using (var writer = conventions.Serialization.CreateWriter(context))
                {
                    writer.WriteMetadata(metadataDictionary);
                    writer.FinalizeDocument();
                    return writer.CreateReader();
                }
            }

            private static void ValidateMetadataForPut(string key, IMetadataDictionary metadataDictionary)
            {
                if (metadataDictionary.TryGetValue(Constants.Documents.Metadata.Expires, out object obj))
                {
                    if (obj == null)
                        ThrowInvalidExpiresMetadata($"The value of {Constants.Documents.Metadata.Expires} metadata for compare exchange '{key}' is null.");
                    if (obj is DateTime == false && obj is string == false)
                        ThrowInvalidExpiresMetadata($"The type of {Constants.Documents.Metadata.Expires} metadata for compare exchange '{key}' is not valid. Use the following type: {nameof(DateTime)} or {nameof(String)}");
                }
            }

            private static void ThrowInvalidExpiresMetadata(string message)
            {
                throw new ArgumentException(message);
            }
        }
    }

    public interface IClusterTransactionOperationsBase
    {
        /// <summary>
        /// Register a request to delete the compare exchange entry in the cluster as part of cluster-wide transaction.<br/>
        /// </summary>
        /// <param name="key">The key of the compare exchange entry</param>
        /// <param name="index">The index of the current entry, used for concurrency check.<br/>
        /// calling <see cref="IDocumentSession.SaveChanges"/> will throw <see cref="Exceptions.ClusterTransactionConcurrencyException"/> in case of a mismatch
        /// </param>
        void DeleteCompareExchangeValue(string key, long index);

        /// <summary>
        /// Register a request to delete the compare exchange entry in the cluster as part of cluster-wide transaction.<br/>
        /// calling <see cref="IDocumentSession.SaveChanges"/> will throw <see cref="Exceptions.ClusterTransactionConcurrencyException"/> in case of <see cref="CompareExchangeValue{T}.Index"/> mismatch
        /// </summary>
        /// <param name="item">The entry to delete</param>
        void DeleteCompareExchangeValue<T>(CompareExchangeValue<T> item);

        /// <summary>
        /// Register a request to create new compare exchange entry in the cluster as part of cluster-wide transaction.<br/>
        /// If the key already exists, calling <see cref="IDocumentSession.SaveChanges"/> will throw <see cref="Exceptions.ClusterTransactionConcurrencyException"/>
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="key">Cross cluster unique key</param>
        /// <param name="item">The Value to be stored</param>
        CompareExchangeValue<T> CreateCompareExchangeValue<T>(string key, T value);

        /// <summary>
        /// Stores the given entity under the specified document ID, replacing any existing document content
        /// in a cluster-wide transaction.
        ///
        /// If the same entity instance is already tracked under a different ID, or a different entity
        /// is already tracked under the same ID, a <see cref="NonUniqueObjectException"/> is thrown.
        /// If the same entity is already tracked under the same ID, the atomic guard change vector
        /// is updated on the existing tracking without re-storing.
        ///
        /// The atomic guard change vector must be provided — obtain it via
        /// <c>session.Advanced.ClusterTransaction.GetAtomicGuardAsync(documentId)</c>.
        /// Pass <see cref="string.Empty"/> for new documents with no existing atomic guard.
        /// </summary>
        /// <param name="documentId">The document ID to store under</param>
        /// <param name="entity">The entity to store</param>
        /// <param name="atomicGuardChangeVector">The change vector of the atomic guard (rvn-atomic/{documentId}), or <see cref="string.Empty"/> for new documents</param>
        void Store(string documentId, object entity, string atomicGuardChangeVector);
    }

    public interface IClusterTransactionOperations : IClusterTransactionOperationsBase
    {
        /// <summary>
        /// Issues an HTTP request to get the compare exchange entry
        /// </summary>
        /// <param name="key">The compare exchange key</param>
        /// <returns>
        /// <see cref="CompareExchangeValue{T}"/> entry will be tracked by the session
        /// </returns>
        CompareExchangeValue<T> GetCompareExchangeValue<T>(string key);

        /// <summary>
        /// Issues a single HTTP request to get multiple compare exchange entries
        /// </summary>
        /// <param name="keys">The keys of the requested compare exchange entries</param>
        /// <returns>
        /// Dictionary of <see cref="CompareExchangeValue{T}"/>, all values are tracked by the session
        /// </returns>
        Dictionary<string, CompareExchangeValue<T>> GetCompareExchangeValues<T>(string[] keys);

        /// <summary>
        /// Issues a single HTTP request to list compare exchange entries
        /// </summary>
        /// <param name="startsWith">Prefix of the compare exchange keys</param>
        /// <param name="start"></param>
        /// <param name="pageSize"></param>
        /// <returns>
        /// Dictionary of <see cref="CompareExchangeValue{T}"/>, all values are tracked by the session
        /// </returns>
        Dictionary<string, CompareExchangeValue<T>> GetCompareExchangeValues<T>(string startsWith, int start = 0, int pageSize = 25);

        /// <summary>
        /// Defer requests to be executed in a single trip to the server
        /// </summary>
        ILazyClusterTransactionOperations Lazily { get; }
    }

    public interface ILazyClusterTransactionOperations
    {
        /// <summary>
        /// Deferred request to get the compare exchange entry
        /// </summary>
        /// <param name="key">The compare exchange key</param>
        /// <returns></returns>
        Lazy<CompareExchangeValue<T>> GetCompareExchangeValue<T>(string key);

        /// <summary>
        /// Deferred request to get the compare exchange entry 
        /// </summary>
        /// <param name="key">The compare exchange key</param>
        /// <param name="onEval">Action to be performed on the value on the client</param>
        /// <returns></returns>
        Lazy<CompareExchangeValue<T>> GetCompareExchangeValue<T>(string key, Action<CompareExchangeValue<T>> onEval);
        
        /// <summary>
        /// Deferred request to get multiple compare exchange entries
        /// </summary>
        /// <param name="keys">The keys of the requested compare exchange entries</param>
        /// <returns></returns>
        Lazy<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValues<T>(string[] keys);

        /// <summary>
        /// Deferred request to get multiple compare exchange entries
        /// </summary>
        /// <param name="keys">The keys of the requested compare exchange entries</param>
        /// <param name="onEval">Action to be performed on the returned values on the client</param>
        /// <returns></returns>
        Lazy<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValues<T>(string[] keys, Action<Dictionary<string, CompareExchangeValue<T>>> onEval);
    }

    public interface IClusterTransactionOperationsAsync : IClusterTransactionOperationsBase
    {
        /// <inheritdoc cref="IClusterTransactionOperations.GetCompareExchangeValue{T}"/> 
        Task<CompareExchangeValue<T>> GetCompareExchangeValueAsync<T>(string key, CancellationToken token = default);

        /// <inheritdoc cref="IClusterTransactionOperations.GetCompareExchangeValues{T}(string[])"/> 
        Task<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValuesAsync<T>(string[] keys, CancellationToken token = default);

        /// <inheritdoc cref="IClusterTransactionOperations.GetCompareExchangeValues{T}(string, int, int)"/> 
        Task<Dictionary<string, CompareExchangeValue<T>>> GetCompareExchangeValuesAsync<T>(string startsWith, int start = 0, int pageSize = 25, CancellationToken token = default);

        /// <inheritdoc cref="IClusterTransactionOperations.Lazily"/> 
        ILazyClusterTransactionOperationsAsync Lazily { get; }

        /// <summary>
        /// Fetches the atomic guard change vector for the given document ID.
        /// The returned string can be passed to <see cref="IClusterTransactionOperationsBase.Store"/>.
        /// </summary>
        /// <param name="documentId">The document ID</param>
        /// <param name="token">Cancellation token</param>
        /// <returns>The atomic guard change vector for the document, or null if the document has no atomic guard</returns>
        Task<string> GetAtomicGuardAsync(string documentId, CancellationToken token = default);

        /// <summary>
        /// Fetches the atomic guard change vectors for the given document IDs in a single request.
        /// The returned strings can be passed to <see cref="IClusterTransactionOperationsBase.Store"/>.
        /// </summary>
        /// <param name="documentIds">The document IDs</param>
        /// <param name="token">Cancellation token</param>
        /// <returns>The atomic guard change vector for each document ID, null for a document that has no atomic guard</returns>
        Task<Dictionary<string, string>> GetAtomicGuardsAsync(string[] documentIds, CancellationToken token = default);
    }

    public interface ILazyClusterTransactionOperationsAsync
    {
        /// <inheritdoc cref="ILazyClusterTransactionOperations.GetCompareExchangeValue{T}(string)"/> 
        Lazy<Task<CompareExchangeValue<T>>> GetCompareExchangeValueAsync<T>(string key, CancellationToken token = default);

        /// <inheritdoc cref="ILazyClusterTransactionOperations.GetCompareExchangeValue{T}(string, Action{CompareExchangeValue{T}})"/> 
        Lazy<Task<CompareExchangeValue<T>>> GetCompareExchangeValueAsync<T>(string key, Action<CompareExchangeValue<T>> onEval, CancellationToken token = default);

        /// <inheritdoc cref="ILazyClusterTransactionOperations.GetCompareExchangeValues{T}(string[])"/> 
        Lazy<Task<Dictionary<string, CompareExchangeValue<T>>>> GetCompareExchangeValuesAsync<T>(string[] keys, CancellationToken token = default);

        /// <inheritdoc cref="ILazyClusterTransactionOperations.GetCompareExchangeValues{T}(string[], Action{Dictionary{string, CompareExchangeValue{T}}})"/> 
        Lazy<Task<Dictionary<string, CompareExchangeValue<T>>>> GetCompareExchangeValuesAsync<T>(string[] keys, Action<Dictionary<string, CompareExchangeValue<T>>> onEval, CancellationToken token = default);

        /// <inheritdoc cref="IClusterTransactionOperationsAsync.GetAtomicGuardAsync(string, CancellationToken)"/>
        Lazy<Task<string>> GetAtomicGuardAsync(string documentId, CancellationToken token = default);

        /// <inheritdoc cref="IClusterTransactionOperationsAsync.GetAtomicGuardsAsync(string[], CancellationToken)"/>
        Lazy<Task<Dictionary<string, string>>> GetAtomicGuardsAsync(string[] documentIds, CancellationToken token = default);
    }

    public sealed class ClusterTransactionOperationsAsync : ClusterTransactionOperationsBase<AsyncDocumentSession>, IClusterTransactionOperationsAsync, ILazyClusterTransactionOperationsAsync
    {
        public ClusterTransactionOperationsAsync(AsyncDocumentSession session) : base(session)
        {
        }

        ILazyClusterTransactionOperationsAsync IClusterTransactionOperationsAsync.Lazily => this;

        Lazy<Task<CompareExchangeValue<T>>> ILazyClusterTransactionOperationsAsync.GetCompareExchangeValueAsync<T>(string key, CancellationToken token)
        {
            return Session.AddLazyOperation<CompareExchangeValue<T>>(new LazyGetCompareExchangeValueOperation<T>(this, Session.Conventions, key), onEval: null, token);
        }

        Task<CompareExchangeValue<T>> IClusterTransactionOperationsAsync.GetCompareExchangeValueAsync<T>(string key, CancellationToken token)
        {
            return GetCompareExchangeValueAsyncInternal<T>(key, token);
        }

        Task<Dictionary<string, CompareExchangeValue<T>>> IClusterTransactionOperationsAsync.GetCompareExchangeValuesAsync<T>(string startsWith, int start, int pageSize, CancellationToken token)
        {
            return GetCompareExchangeValuesAsyncInternal<T>(startsWith, start, pageSize, token);
        }

        Lazy<Task<CompareExchangeValue<T>>> ILazyClusterTransactionOperationsAsync.GetCompareExchangeValueAsync<T>(string key, Action<CompareExchangeValue<T>> onEval, CancellationToken token)
        {
            return Session.AddLazyOperation(new LazyGetCompareExchangeValueOperation<T>(this, Session.Conventions, key), onEval, token);
        }

        Lazy<Task<Dictionary<string, CompareExchangeValue<T>>>> ILazyClusterTransactionOperationsAsync.GetCompareExchangeValuesAsync<T>(string[] keys, CancellationToken token)
        {
            return Session.AddLazyOperation<Dictionary<string, CompareExchangeValue<T>>>(new LazyGetCompareExchangeValuesOperation<T>(this, Session.Conventions, keys), onEval: null, token);
        }

        Task<Dictionary<string, CompareExchangeValue<T>>> IClusterTransactionOperationsAsync.GetCompareExchangeValuesAsync<T>(string[] keys, CancellationToken token)
        {
            return GetCompareExchangeValuesAsyncInternal<T>(keys, token);
        }

        Task<string> IClusterTransactionOperationsAsync.GetAtomicGuardAsync(string documentId, CancellationToken token)
        {
            return GetAtomicGuardAsyncInternal(documentId, token);
        }

        Task<Dictionary<string, string>> IClusterTransactionOperationsAsync.GetAtomicGuardsAsync(string[] documentIds, CancellationToken token)
        {
            return GetAtomicGuardsAsyncInternal(documentIds, token);
        }

        Lazy<Task<string>> ILazyClusterTransactionOperationsAsync.GetAtomicGuardAsync(string documentId, CancellationToken token)
        {
            if (string.IsNullOrWhiteSpace(documentId))
                throw new ArgumentNullException(nameof(documentId));

            return Session.AddLazyOperation<string>(new LazyGetAtomicGuardsOperation(this, Session.Conventions, [documentId], single: true), onEval: null, token);
        }

        Lazy<Task<Dictionary<string, string>>> ILazyClusterTransactionOperationsAsync.GetAtomicGuardsAsync(string[] documentIds, CancellationToken token)
        {
            return Session.AddLazyOperation<Dictionary<string, string>>(new LazyGetAtomicGuardsOperation(this, Session.Conventions, documentIds, single: false), onEval: null, token);
        }

        Lazy<Task<Dictionary<string, CompareExchangeValue<T>>>> ILazyClusterTransactionOperationsAsync.GetCompareExchangeValuesAsync<T>(string[] keys, Action<Dictionary<string, CompareExchangeValue<T>>> onEval, CancellationToken token)
        {
            return Session.AddLazyOperation(new LazyGetCompareExchangeValuesOperation<T>(this, Session.Conventions, keys), onEval, token);
        }
    }

    public sealed class ClusterTransactionOperations : ClusterTransactionOperationsBase<DocumentSession>, IClusterTransactionOperations, ILazyClusterTransactionOperations
    {
        public ClusterTransactionOperations(DocumentSession session) : base(session)
        {
        }

        ILazyClusterTransactionOperations IClusterTransactionOperations.Lazily => this;

        CompareExchangeValue<T> IClusterTransactionOperations.GetCompareExchangeValue<T>(string key)
        {
            return AsyncHelpers.RunSync(() => GetCompareExchangeValueAsyncInternal<T>(key));
        }

        Lazy<CompareExchangeValue<T>> ILazyClusterTransactionOperations.GetCompareExchangeValue<T>(string key)
        {
            return Session.AddLazyOperation<CompareExchangeValue<T>>(new LazyGetCompareExchangeValueOperation<T>(this, Session.Conventions, key), onEval: null);
        }

        Lazy<CompareExchangeValue<T>> ILazyClusterTransactionOperations.GetCompareExchangeValue<T>(string key, Action<CompareExchangeValue<T>> onEval)
        {
            return Session.AddLazyOperation(new LazyGetCompareExchangeValueOperation<T>(this, Session.Conventions, key), onEval);
        }

        Dictionary<string, CompareExchangeValue<T>> IClusterTransactionOperations.GetCompareExchangeValues<T>(string[] keys)
        {
            return AsyncHelpers.RunSync(() => GetCompareExchangeValuesAsyncInternal<T>(keys));
        }

        Lazy<Dictionary<string, CompareExchangeValue<T>>> ILazyClusterTransactionOperations.GetCompareExchangeValues<T>(string[] keys)
        {
            return Session.AddLazyOperation<Dictionary<string, CompareExchangeValue<T>>>(new LazyGetCompareExchangeValuesOperation<T>(this, Session.Conventions, keys), onEval: null);
        }

        Dictionary<string, CompareExchangeValue<T>> IClusterTransactionOperations.GetCompareExchangeValues<T>(string startsWith, int start, int pageSize)
        {
            return AsyncHelpers.RunSync(() => GetCompareExchangeValuesAsyncInternal<T>(startsWith, start, pageSize));
        }

        Lazy<Dictionary<string, CompareExchangeValue<T>>> ILazyClusterTransactionOperations.GetCompareExchangeValues<T>(string[] keys, Action<Dictionary<string, CompareExchangeValue<T>>> onEval)
        {
            return Session.AddLazyOperation(new LazyGetCompareExchangeValuesOperation<T>(this, Session.Conventions, keys), onEval);
        }
    }
}
