using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.ElasticSearch;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.ServerWide;
using Raven.Server.Documents.ETL.Providers.AI.Embeddings;
using Raven.Server.Documents.ETL.Providers.AI.GenAi;
using Raven.Server.Documents.ETL.Providers.ElasticSearch;
using Raven.Server.Documents.ETL.Providers.OLAP;
using Raven.Server.Documents.ETL.Providers.Queue;
using Raven.Server.Documents.ETL.Providers.Queue.AmazonSqs;
using Raven.Server.Documents.ETL.Providers.Queue.AzureQueueStorage;
using Raven.Server.Documents.ETL.Providers.Queue.Kafka;
using Raven.Server.Documents.ETL.Providers.Queue.RabbitMq;
using Raven.Server.Documents.ETL.Providers.Raven;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Snowflake;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.SQL;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands.ETL;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Server.Logging;
using Raven.Server.Documents.TasksErrors;

namespace Raven.Server.Documents.ETL
{
    public sealed class EtlLoader : IDisposable, ITombstoneAware
    {
        private const string AlertTitle = "ETL loader";

        private EtlProcess[] _processes = new EtlProcess[0];
        private readonly HashSet<string> _uniqueConfigurationNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase); // read and modified under a lock.

        private DatabaseRecord _databaseRecord;

        private readonly object _loadProcessedLock = new object();
        private readonly DocumentDatabase _database;
        private readonly ServerStore _serverStore;
        private bool _isSubscribedToDocumentChanges;
        private bool _isSubscribedToCounterChanges;
        private bool _isSubscribedToTimeSeriesChanges;

        private RavenLogger Logger;

        public event Action<(string ConfigurationName, string TransformationName, EtlProcessStatistics Statistics)> BatchCompleted;

        public void OnBatchCompleted(string configurationName, string transformationName, EtlProcessStatistics statistics)
        {
            BatchCompleted?.Invoke((configurationName, transformationName, statistics));
        }

        public EtlLoader(DocumentDatabase database, ServerStore serverStore)
        {
            Logger = database.Loggers.GetLogger<EtlLoader>();

            _database = database;
            _serverStore = serverStore;

            database.TombstoneCleaner.Subscribe(this);
        }

        public EtlProcess[] Processes => _processes;

        public List<RavenEtlConfiguration> RavenDestinations;

        public List<SqlEtlConfiguration> SqlDestinations;

        public List<OlapEtlConfiguration> OlapDestinations;

        public List<ElasticSearchEtlConfiguration> ElasticSearchDestinations;

        public List<QueueEtlConfiguration> QueueDestinations;
        
        public List<SnowflakeEtlConfiguration> SnowflakeDestinations;
        
        public List<EmbeddingsGenerationConfiguration> EmbeddingsGenerationDestinations;

        public List<GenAiConfiguration> GenAiDestinations;

        public long GetQueueDestinationCountByBroker(QueueBrokerType brokerType)
        {
            var items = QueueDestinations.Where(x => x.BrokerType == brokerType);
            return items.Count();
        }

        public EtlProcess[] GetEtlProcesses()
        {
            return _processes.Where(x => x.EtlType is not EtlType.EmbeddingsGeneration and not EtlType.GenAi).ToArray();
        }

        public EtlProcess[] GetAiProcesses()
        {
            return _processes.Where(x => x.EtlType is EtlType.EmbeddingsGeneration or EtlType.GenAi).ToArray();
        }

        public IEnumerable<string> GetEtlProcessNamesFromRecord()
        {
            if (RavenDestinations != null)
                foreach (var config in RavenDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (SqlDestinations != null)
                foreach (var config in SqlDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (OlapDestinations != null)
                foreach (var config in OlapDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (ElasticSearchDestinations != null)
                foreach (var config in ElasticSearchDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (QueueDestinations != null)
                foreach (var config in QueueDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (SnowflakeDestinations != null)
                foreach (var config in SnowflakeDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);
        }

        public IEnumerable<string> GetAiProcessNamesFromRecord()
        {
            if (EmbeddingsGenerationDestinations != null)
                foreach (var config in EmbeddingsGenerationDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);

            if (GenAiDestinations != null)
                foreach (var config in GenAiDestinations)
                    foreach (var transform in config.Transforms)
                        yield return EtlProcess.GetProcessName(config.Name, transform.Name);
        }

        public void Initialize(DatabaseRecord record)
        {
            LoadProcesses(record, record.RavenEtls, record.SqlEtls, record.OlapEtls, record.ElasticSearchEtls, record.QueueEtls, record.SnowflakeEtls, record.EmbeddingsGenerations, record.GenAis, toRemove: null, null, null);
        }

        public event Action<EtlProcess> ProcessAdded;

        public event Action<EtlProcess> ProcessRemoved;

        private void OnProcessAdded(EtlProcess process)
        {
            ProcessAdded?.Invoke(process);
        }

        private void OnProcessRemoved(EtlProcess process)
        {
            ProcessRemoved?.Invoke(process);
        }

        private void LoadProcesses(DatabaseRecord record,
            List<RavenEtlConfiguration> newRavenDestinations,
            List<SqlEtlConfiguration> newSqlDestinations,
            List<OlapEtlConfiguration> newOlapDestinations,
            List<ElasticSearchEtlConfiguration> newElasticSearchDestinations,
            List<QueueEtlConfiguration> newQueueDestinations,
            List<SnowflakeEtlConfiguration> newSnowflakeDestinations,
            List<EmbeddingsGenerationConfiguration> newEmbeddingsGenerationDestinations,
            List<GenAiConfiguration> newGenAiDestinations,
            List<EtlProcess> toRemove, Dictionary<string, string> responsibleNodes,
            List<string> explanations)
        {
            lock (_loadProcessedLock)
            {
                _databaseRecord = record;
                RavenDestinations = _databaseRecord.RavenEtls;
                SqlDestinations = _databaseRecord.SqlEtls;
                OlapDestinations = _databaseRecord.OlapEtls;
                ElasticSearchDestinations = _databaseRecord.ElasticSearchEtls;
                QueueDestinations = _databaseRecord.QueueEtls;
                SnowflakeDestinations = _databaseRecord.SnowflakeEtls;
                EmbeddingsGenerationDestinations = _databaseRecord.EmbeddingsGenerations;
                GenAiDestinations = _databaseRecord.GenAis;

                var processes = new List<EtlProcess>(_processes);

                if (toRemove != null && toRemove.Count > 0)
                {
                    foreach (var process in toRemove)
                    {
                        processes.Remove(process);
                        _uniqueConfigurationNames.Remove(process.ConfigurationName);

                        OnProcessRemoved(process);
                    }
                }

                var ensureUniqueConfigurationNames = _uniqueConfigurationNames.ToHashSet(StringComparer.OrdinalIgnoreCase);

                var newProcesses = new List<EtlProcess>();
                if (newRavenDestinations != null && newRavenDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<RavenEtlConfiguration, RavenConnectionString>(newRavenDestinations, ensureUniqueConfigurationNames));

                if (newSqlDestinations != null && newSqlDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<SqlEtlConfiguration, SqlConnectionString>(newSqlDestinations, ensureUniqueConfigurationNames));

                if (newOlapDestinations != null && newOlapDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<OlapEtlConfiguration, OlapConnectionString>(newOlapDestinations, ensureUniqueConfigurationNames));

                if (newElasticSearchDestinations != null && newElasticSearchDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<ElasticSearchEtlConfiguration, ElasticSearchConnectionString>(newElasticSearchDestinations, ensureUniqueConfigurationNames));

                if (newQueueDestinations != null && newQueueDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<QueueEtlConfiguration, QueueConnectionString>(newQueueDestinations, ensureUniqueConfigurationNames));
                
                if (newSnowflakeDestinations != null && newSnowflakeDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<SnowflakeEtlConfiguration, SnowflakeConnectionString>(newSnowflakeDestinations, ensureUniqueConfigurationNames));
                
                if (newEmbeddingsGenerationDestinations != null && newEmbeddingsGenerationDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<EmbeddingsGenerationConfiguration, AiConnectionString>(newEmbeddingsGenerationDestinations, ensureUniqueConfigurationNames));

                if (newGenAiDestinations != null && newGenAiDestinations.Count > 0)
                    newProcesses.AddRange(GetRelevantProcesses<GenAiConfiguration, AiConnectionString>(newGenAiDestinations, ensureUniqueConfigurationNames));

                processes.AddRange(newProcesses);
                _processes = processes.ToArray();

                HandleChangesSubscriptions();

                foreach (var process in newProcesses)
                {
                    var reason = GetStartReason(responsibleNodes, explanations, process);

                    process.Start(reason);

                    OnProcessAdded(process);

                    _uniqueConfigurationNames.Add(process.ConfigurationName);
                }
            }
        }

        private void HandleChangesSubscriptions()
        {
            // this is supposed to be called only under lock

            if (_processes.Length > 0)
            {
                if (_isSubscribedToDocumentChanges == false)
                {
                    _database.Changes.OnDocumentChange += OnDocumentChange;
                    _isSubscribedToDocumentChanges = true;
                }

                var needToWatchCounters = _processes.Any(x => x.ShouldTrackCounters());

                if (needToWatchCounters)
                {
                    if (_isSubscribedToCounterChanges == false)
                    {
                        _database.Changes.OnCounterChange += OnCounterChange;
                        _isSubscribedToCounterChanges = true;
                    }
                }
                else
                {
                    _database.Changes.OnCounterChange -= OnCounterChange;
                    _isSubscribedToCounterChanges = false;
                }

                var needToWatchTimeSeries = _processes.Any(x => x.ShouldTrackTimeSeries());
                if (needToWatchTimeSeries)
                {
                    if (_isSubscribedToTimeSeriesChanges == false)
                    {
                        _database.Changes.OnTimeSeriesChange += OnTimeSeriesChange;
                        _isSubscribedToTimeSeriesChanges = true;
                    }
                }
                else
                {
                    _database.Changes.OnTimeSeriesChange -= OnTimeSeriesChange;
                    _isSubscribedToTimeSeriesChanges = false;
                }
            }
            else
            {
                _database.Changes.OnDocumentChange -= OnDocumentChange;
                _isSubscribedToDocumentChanges = false;

                _database.Changes.OnCounterChange -= OnCounterChange;
                _isSubscribedToCounterChanges = false;

                _database.Changes.OnTimeSeriesChange -= OnTimeSeriesChange;
                _isSubscribedToTimeSeriesChanges = false;
            }
        }

        private IEnumerable<EtlProcess> GetRelevantProcesses<T, TConnectionString>(List<T> configurations, HashSet<string> uniqueNames) where T : EtlConfiguration<TConnectionString> where TConnectionString : ConnectionString
        {
            foreach (var config in configurations)
            {
                SqlEtlConfiguration sqlConfig = null;
                RavenEtlConfiguration ravenConfig = null;
                OlapEtlConfiguration olapConfig = null;
                ElasticSearchEtlConfiguration elasticSearchConfig = null;
                QueueEtlConfiguration queueConfig = null;
                SnowflakeEtlConfiguration snowflakeConfig = null;
                EmbeddingsGenerationConfiguration embeddingsGenerationConfig = null;
                GenAiConfiguration genAiConfig = null;

                var connectionStringNotFound = false;

                switch (config.EtlType)
                {
                    case EtlType.Raven:
                        ravenConfig = config as RavenEtlConfiguration;
                        if (_databaseRecord.RavenConnectionStrings.TryGetValue(config.ConnectionStringName, out var ravenConnection))
                            ravenConfig.Initialize(ravenConnection);
                        else
                            connectionStringNotFound = true;

                        break;

                    case EtlType.Sql:
                        sqlConfig = config as SqlEtlConfiguration;
                        if (_databaseRecord.SqlConnectionStrings.TryGetValue(config.ConnectionStringName, out var sqlConnection))
                            sqlConfig.Initialize(sqlConnection);
                        else
                            connectionStringNotFound = true;

                        break;
                    
                    case EtlType.Olap:
                        olapConfig = config as OlapEtlConfiguration;
                        if (_databaseRecord.OlapConnectionStrings.TryGetValue(config.ConnectionStringName, out var olapConnection))
                            olapConfig.Initialize(olapConnection);
                        else
                            connectionStringNotFound = true;
                        break;
                    case EtlType.ElasticSearch:
                        elasticSearchConfig = config as ElasticSearchEtlConfiguration;
                        if (_databaseRecord.ElasticSearchConnectionStrings.TryGetValue(config.ConnectionStringName, out var elasticSearchConnection))
                            elasticSearchConfig.Initialize(elasticSearchConnection);
                        else
                            connectionStringNotFound = true;
                        break;
                    case EtlType.Queue:
                        queueConfig = config as QueueEtlConfiguration;
                        if (_databaseRecord.QueueConnectionStrings.TryGetValue(config.ConnectionStringName, out var queueConnection))
                            queueConfig.Initialize(queueConnection);
                        else
                            connectionStringNotFound = true;
                        break;
                    
                    case EtlType.Snowflake:
                        snowflakeConfig = config as SnowflakeEtlConfiguration;
                        if (_databaseRecord.SnowflakeConnectionStrings.TryGetValue(config.ConnectionStringName, out var snowflakeConnection))
                            snowflakeConfig.Initialize(snowflakeConnection);
                        else
                            connectionStringNotFound = true;

                        break;
                    
                    case EtlType.EmbeddingsGeneration:
                        embeddingsGenerationConfig = config as EmbeddingsGenerationConfiguration;
                        
                        if (_databaseRecord.AiConnectionStrings.TryGetValue(config.ConnectionStringName, out var embeddingsConStr))
                            embeddingsGenerationConfig.Initialize(embeddingsConStr);
                        else
                            connectionStringNotFound = true;
                        
                        break;
                    
                    case EtlType.GenAi:
                        genAiConfig = config as GenAiConfiguration;
                        
                        if (_databaseRecord.AiConnectionStrings.TryGetValue(config.ConnectionStringName, out var genAiConStr))
                            genAiConfig.Initialize(genAiConStr);
                        else
                            connectionStringNotFound = true;
                        
                        break;

                    default:
                        ThrownUnknownEtlConfiguration(config.GetType());
                        break;
                }

                if (connectionStringNotFound)
                {
                    LogConfigurationError(config,
                        new List<string>
                        {
                            $"Connection string named '{config.ConnectionStringName}' was not found for {config.EtlType} ETL"
                        });

                    continue;
                }

                if (ValidateConfiguration(config, uniqueNames) == false)
                    continue;

                var processState = GetProcessState(config.Transforms, _database, config.Name);
                var whoseTaskIsIt = OngoingTasksUtils.WhoseTaskIsIt(_serverStore, _databaseRecord.Topology, config, processState, _database.NotificationCenter);
                if (whoseTaskIsIt != _serverStore.NodeTag)
                    continue;

                foreach (var transform in config.Transforms)
                {
                    EtlProcess process = null;

                    if (sqlConfig != null)
                        process = new SqlEtl(transform, sqlConfig, _database, _serverStore);
                    if (ravenConfig != null)
                        process = new RavenEtl(transform, ravenConfig, _database, _serverStore);
                    if (olapConfig != null)
                        process = new OlapEtl(transform, olapConfig, _database, _serverStore);
                    if (elasticSearchConfig != null)
                        process = new ElasticSearchEtl(transform, elasticSearchConfig, _database, _serverStore);
                    if (queueConfig != null)
                        process = QueueEtl<QueueItem>.CreateInstance(transform, queueConfig, _database, _serverStore);
                    if (snowflakeConfig != null)
                        process = new SnowflakeEtl(transform, snowflakeConfig, _database, _serverStore);
                    if (embeddingsGenerationConfig != null)
                        process = new EmbeddingsGenerationTask(transform, embeddingsGenerationConfig, _database, _serverStore);
                    if (genAiConfig != null)
                        process = new GenAiTask(transform, genAiConfig, _database, _serverStore);
                    yield return process;
                }
            }
        }

        public static EtlProcessState GetProcessState(List<Transformation> configTransforms, DocumentDatabase database, string configurationName)
        {
            EtlProcessState processState = null;

            foreach (var transform in configTransforms)
            {
                if (transform.Name == null)
                    continue;

                processState = EtlProcess.GetProcessState(database, configurationName, transform.Name);
                if (processState.NodeTag != null)
                    break;
            }

            return processState ?? new EtlProcessState();
        }

        [DoesNotReturn]
        public static void ThrownUnknownEtlConfiguration(Type type)
        {
            throw new InvalidOperationException($"Unknown config type: {type}");
        }

        private bool ValidateConfiguration<T>(EtlConfiguration<T> config, HashSet<string> uniqueNames) where T : ConnectionString
        {
            if (config.Validate(out List<string> errors) == false)
            {
                LogConfigurationError(config, errors);
                return false;
            }

            if (_databaseRecord.Encrypted && config.UsingEncryptedCommunicationChannel() == false && config.AllowEtlOnNonEncryptedChannel == false)
            {
                if (config.AllowEtlOnNonEncryptedChannel == false)
                {
                    LogConfigurationError(config,
                        new List<string>
                        {
                            $"{_database.Name} is encrypted, but connection to ETL destination {config.GetDestination()} does not use encryption, so ETL is not allowed. " +
                            $"You can change this behavior by setting {nameof(config.AllowEtlOnNonEncryptedChannel)} when creating the ETL configuration"
                        });
                    return false;
                }

                LogConfigurationWarning(config,
                    new List<string>
                    {
                        $"{_database.Name} is encrypted and connection to ETL destination {config.GetDestination()} does not use encryption, " +
                        $"but {nameof(config.AllowEtlOnNonEncryptedChannel)} is set to true, so ETL is allowed"
                    });
            }

            if (_databaseRecord.Encrypted && config is ElasticSearchEtlConfiguration esConfig && esConfig.Connection.Authentication == null)
            {
                LogConfigurationWarning(config,
                    new List<string>
                    {
                        $"{_database.Name} is encrypted and connection to ETL destination {config.GetDestination()} does not use authentication, but ETL is allowed."
                    });
            }

            if (uniqueNames.Add(config.Name) == false)
            {
                LogConfigurationError(config,
                    new List<string>
                    {
                        $"ETL with name '{config.Name}' is already defined"
                    });
                return false;
            }

            return true;
        }

        private void LogConfigurationError<T>(EtlConfiguration<T> config, List<string> errors) where T : ConnectionString
        {
            var errorMessage = $"Invalid ETL configuration for '{config.Name}'{(config.Connection != null ? $" ({config.GetDestination()})" : string.Empty)}. " +
                               $"Reason{(errors.Count > 1 ? "s" : string.Empty)}: {string.Join(";", errors)}.";

            if (Logger.IsInfoEnabled)
                Logger.Info(errorMessage);

            var alert = AlertRaised.Create(_database.Name, AlertTitle, errorMessage, AlertReason.Etl_Error, NotificationSeverity.Error);

            _database.NotificationCenter.Add(alert);
        }

        private void LogConfigurationWarning<T>(EtlConfiguration<T> config, List<string> warnings) where T : ConnectionString
        {
            var warnMessage = $"Warning about ETL configuration for '{config.Name}'{(config.Connection != null ? $" ({config.GetDestination()})" : string.Empty)}. " +
                               $"Reason{(warnings.Count > 1 ? "s" : string.Empty)}: {string.Join(";", warnings)}.";

            if (Logger.IsInfoEnabled)
                Logger.Info(warnMessage);

            var alert = AlertRaised.Create(_database.Name, AlertTitle, warnMessage, AlertReason.Etl_Warning, NotificationSeverity.Warning);

            _database.NotificationCenter.Add(alert);
        }

        private void OnCounterChange(CounterChange change) => NotifyAboutWork(change);

        private void OnDocumentChange(DocumentChange change) => NotifyAboutWork(change);

        private void OnTimeSeriesChange(TimeSeriesChange change) => NotifyAboutWork(change);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NotifyAboutWork(DatabaseChange change)
        {
            var processes = _processes;

            // ReSharper disable once ForCanBeConvertedToForeach
            for (var i = 0; i < processes.Length; i++)
            {
                try
                {
                    processes[i].NotifyAboutWork(change);
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }

        public void Dispose()
        {
            _database.Changes.OnDocumentChange -= OnDocumentChange;
            _database.Changes.OnCounterChange -= OnCounterChange;

            var ea = new ExceptionAggregator(Logger, "Could not dispose ETL loader");

            Parallel.ForEach(_processes, x => ea.Execute(x.Dispose));

            ea.Execute(() => _database.TombstoneCleaner.Unsubscribe(this));

            ea.ThrowIfNeeded();
        }

        private bool IsMyEtlTask<T, TConnectionString>(DatabaseRecord record, T etlTask, ref Dictionary<string, string> responsibleNodes, out List<string> explanations)
            where TConnectionString : ConnectionString
            where T : EtlConfiguration<TConnectionString>
        {
            var processState = GetProcessState(etlTask.Transforms, _database, etlTask.Name);
            explanations = new List<string>();
            var whoseTaskIsIt = OngoingTasksUtils.WhoseTaskIsIt(_serverStore, record.Topology, etlTask, processState, _database.NotificationCenter, explanations);

            responsibleNodes[etlTask.Name] = whoseTaskIsIt;

            return whoseTaskIsIt == _serverStore.NodeTag;
        }

        public void HandleDatabaseRecordChange(DatabaseRecord record)
        {
            if (record == null)
                return;

            var myRavenEtl = new List<RavenEtlConfiguration>();
            var mySqlEtl = new List<SqlEtlConfiguration>();
            var myOlapEtl = new List<OlapEtlConfiguration>();
            var myElasticSearchEtl = new List<ElasticSearchEtlConfiguration>();
            var myQueueEtl = new List<QueueEtlConfiguration>();
            var mySnowflakeEtl = new List<SnowflakeEtlConfiguration>();
            var myEmbeddingsGenerationEtl = new List<EmbeddingsGenerationConfiguration>();
            var myGenAiEtl = new List<GenAiConfiguration>();

            var responsibleNodes = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

            List<string> explanations = null;

            foreach (var config in record.RavenEtls)
            {
                if (IsMyEtlTask<RavenEtlConfiguration, RavenConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myRavenEtl.Add(config);
                }
            }

            foreach (var config in record.SqlEtls)
            {
                if (IsMyEtlTask<SqlEtlConfiguration, SqlConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    mySqlEtl.Add(config);
                }
            }

            foreach (var config in record.OlapEtls)
            {
                if (IsMyEtlTask<OlapEtlConfiguration, OlapConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myOlapEtl.Add(config);
                }
            }

            foreach (var config in record.ElasticSearchEtls)
            {
                if (IsMyEtlTask<ElasticSearchEtlConfiguration, ElasticSearchConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myElasticSearchEtl.Add(config);
                }
            }

            foreach (var config in record.QueueEtls)
            {
                if (IsMyEtlTask<QueueEtlConfiguration, QueueConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myQueueEtl.Add(config);
                }
            }
            
            foreach (var config in record.SnowflakeEtls)
            {
                if (IsMyEtlTask<SnowflakeEtlConfiguration, SnowflakeConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    mySnowflakeEtl.Add(config);
                }
            }

            foreach (var config in record.EmbeddingsGenerations)
            {
                if (IsMyEtlTask<EmbeddingsGenerationConfiguration, AiConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myEmbeddingsGenerationEtl.Add(config);
                }
            }
            
            foreach (var config in record.GenAis)
            {
                if (IsMyEtlTask<GenAiConfiguration, AiConnectionString>(record, config, ref responsibleNodes, out explanations))
                {
                    myGenAiEtl.Add(config);
                }
            }

            var toRemove = _processes.GroupBy(x => x.ConfigurationName).ToDictionary(x => x.Key, x => x.ToList());

            foreach (var processesPerConfig in _processes.GroupBy(x => x.ConfigurationName))
            {
                var process = processesPerConfig.First();

                Debug.Assert(processesPerConfig.All(x => x.GetType() == process.GetType()));

                switch (process)
                {
                    case RavenEtl ravenEtl:
                        {
                            RavenEtlConfiguration existing = null;

                            foreach (var config in myRavenEtl)
                            {
                                var diff = ravenEtl.Configuration.Compare(config, record.RavenConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }

                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                myRavenEtl.Remove(existing);
                            }

                            break;
                        }
                    case SqlEtl sqlEtl:
                        {
                            SqlEtlConfiguration existing = null;
                            foreach (var config in mySqlEtl)
                            {
                                var diff = sqlEtl.Configuration.Compare(config, record.SqlConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }
                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                mySqlEtl.Remove(existing);
                            }

                            break;
                        }
                    case OlapEtl olapEtl:
                        {
                            OlapEtlConfiguration existing = null;

                            foreach (var config in myOlapEtl)
                            {
                                var diff = olapEtl.Configuration.Compare(config, record.OlapConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }

                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                myOlapEtl.Remove(existing);
                            }

                            break;
                        }
                    case KafkaEtl kafkaEtl:
                        {
                            QueueEtlConfiguration existing = null;

                            foreach (var config in myQueueEtl)
                            {
                                var diff = kafkaEtl.Configuration.Compare(config, record.QueueConnectionStrings);;

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }

                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                myQueueEtl.Remove(existing);
                            }

                            break;
                        }
                    case RabbitMqEtl rabbitMqEtl:
                        {
                            QueueEtlConfiguration existing = null;

                            foreach (var config in myQueueEtl)
                            {
                                var diff = rabbitMqEtl.Configuration.Compare(config, record.QueueConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }

                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                myQueueEtl.Remove(existing);
                            }

                            break;
                        }
                    case AzureQueueStorageEtl azureQueueStorageEtl:
                    {
                        QueueEtlConfiguration existing = null;

                        foreach (var config in myQueueEtl)
                        {
                            var diff = azureQueueStorageEtl.Configuration.Compare(config, record.QueueConnectionStrings);;

                            if (diff == EtlConfigurationCompareDifferences.None)
                            {
                                existing = config;
                                break;
                            }
                        }

                        if (existing != null)
                        {
                            toRemove.Remove(processesPerConfig.Key);
                            myQueueEtl.Remove(existing);
                        }

                        break;
                    }
                    case ElasticSearchEtl elasticSearchEtl:
                        {
                            ElasticSearchEtlConfiguration existing = null;
                            foreach (var config in myElasticSearchEtl)
                            {
                                var diff = elasticSearchEtl.Configuration.Compare(config, record.ElasticSearchConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }
                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                myElasticSearchEtl.Remove(existing);
                            }

                            break;
                        }
                    
                    case SnowflakeEtl snowflakeEtl:
                        {
                            SnowflakeEtlConfiguration existing = null;
                            foreach (var config in mySnowflakeEtl)
                            {
                                var diff = snowflakeEtl.Configuration.Compare(config, record.SnowflakeConnectionStrings);

                                if (diff == EtlConfigurationCompareDifferences.None)
                                {
                                    existing = config;
                                    break;
                                }
                            }
                            if (existing != null)
                            {
                                toRemove.Remove(processesPerConfig.Key);
                                mySnowflakeEtl.Remove(existing);
                            }

                            break;
                        }
                    case AmazonSqsEtl amazonSqsEtl:
                    {
                        QueueEtlConfiguration existing = null;

                        foreach (var config in myQueueEtl)
                        {
                            var diff = amazonSqsEtl.Configuration.Compare(config, record.QueueConnectionStrings);

                            if (diff == EtlConfigurationCompareDifferences.None)
                            {
                                existing = config;
                                break;
                            }
                        }

                        if (existing != null)
                        {
                            toRemove.Remove(processesPerConfig.Key);
                            myQueueEtl.Remove(existing);
                        }
                        
                        break;
                    }
                    case EmbeddingsGenerationTask embeddingsGenerationEtl:
                    {
                        EmbeddingsGenerationConfiguration existing = null;

                        foreach (var config in myEmbeddingsGenerationEtl)
                        {
                            var diff = embeddingsGenerationEtl.Configuration.Compare(config, record.AiConnectionStrings);;

                            if (diff == EtlConfigurationCompareDifferences.None)
                            {
                                existing = config;
                                break;
                            }
                        }

                        if (existing != null)
                        {
                            toRemove.Remove(processesPerConfig.Key);
                            myEmbeddingsGenerationEtl.Remove(existing);
                        }

                        break;
                    }
                    case GenAiTask genAiTask:
                    {
                        GenAiConfiguration existing = null;

                        foreach (var config in myGenAiEtl)
                        {
                            var diff = genAiTask.Configuration.Compare(config, record.AiConnectionStrings);

                            if (diff == EtlConfigurationCompareDifferences.None)
                            {
                                existing = config;
                                break;
                            }
                        }

                        if (existing != null)
                        {
                            toRemove.Remove(processesPerConfig.Key);
                            myGenAiEtl.Remove(existing);
                        }

                        break;
                    }
                    default:
                        throw new InvalidOperationException($"Unknown ETL process type: {process.GetType()}");
                }
            }

            LoadProcesses(record, myRavenEtl, mySqlEtl, myOlapEtl, myElasticSearchEtl, myQueueEtl, mySnowflakeEtl, myEmbeddingsGenerationEtl, myGenAiEtl, toRemove.SelectMany(x => x.Value).ToList(), responsibleNodes, explanations);

            if (toRemove.Count == 0)
                return;

            DeleteErrorsForRemovedTasks(record, toRemove);

            ThreadPool.QueueUserWorkItem(_ =>
            {
                Parallel.ForEach(toRemove, x =>
                {
                    foreach (var process in x.Value)
                    {
                        var sp = Stopwatch.StartNew();

                        try
                        {
                            if (_database.DatabaseShutdown.IsCancellationRequested)
                                return;

                            using (process)
                            {
                                string reason = GetStopReason(process, record, myRavenEtl, mySqlEtl, myOlapEtl, myElasticSearchEtl, myQueueEtl, mySnowflakeEtl, myEmbeddingsGenerationEtl, myGenAiEtl, responsibleNodes, explanations);
                                process.Stop(reason);
                            }
                        }
                        catch (ObjectDisposedException)
                        {
                        }
                        catch (Exception e)
                        {
                            if (Logger.IsInfoEnabled)
                                Logger.Info($"Failed to dispose ETL process {process.Name} on the database record change", e);
                        }
                        finally
                        {
                            LogLongRunningDisposeIfNeeded(sp, process.Name);
                        }
                    }
                });
            });
        }
        
        private void DeleteErrorsForRemovedTasks(DatabaseRecord record, Dictionary<string, List<EtlProcess>> toRemove)
        {
            var existingProcessNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            AddProcessNames<RavenEtlConfiguration, RavenConnectionString>(record.RavenEtls);
            AddProcessNames<SqlEtlConfiguration, SqlConnectionString>(record.SqlEtls);
            AddProcessNames<OlapEtlConfiguration, OlapConnectionString>(record.OlapEtls);
            AddProcessNames<ElasticSearchEtlConfiguration, ElasticSearchConnectionString>(record.ElasticSearchEtls);
            AddProcessNames<QueueEtlConfiguration, QueueConnectionString>(record.QueueEtls);
            AddProcessNames<SnowflakeEtlConfiguration, SnowflakeConnectionString>(record.SnowflakeEtls);
            AddProcessNames<EmbeddingsGenerationConfiguration, AiConnectionString>(record.EmbeddingsGenerations);
            AddProcessNames<GenAiConfiguration, AiConnectionString>(record.GenAis);

            foreach (var processGroup in toRemove)
            {
                foreach (var process in processGroup.Value)
                {
                    if (existingProcessNames.Contains(process.Name))
                        continue;

                    _database.TaskErrorsStorage.DeleteTaskErrorsTablesForTask(process.Name, TaskTypeExtensions.GetTaskCategoryFromEtlType(process.EtlType));
                }
            }

            return;

            void AddProcessNames<TConfig, TConnection>(IEnumerable<TConfig> configs)
                where TConnection : ConnectionString
                where TConfig : EtlConfiguration<TConnection>
            {
                foreach (var config in configs)
                    foreach (var transform in config.Transforms)
                        existingProcessNames.Add(EtlProcess.GetProcessName(config.Name, transform.Name));
            }
        }

        private void LogLongRunningDisposeIfNeeded(Stopwatch sp, string processName)
        {
            try
            {
                if (sp == null || Logger.IsWarnEnabled == false)
                    return;

                sp.Stop();

                if (sp.Elapsed <= TimeSpan.FromSeconds(15))
                    return;

                var msg = $"Dispose of ETL process {processName} on the database record change was running for a very long time {sp.Elapsed}";
                Logger.Warn(msg);

#if !RELEASE
                Console.WriteLine(msg);
#endif
            }
            catch
            {
                // nothing that we can do
            }
        }

        private static string GetStopReason(
            EtlProcess process,
            DatabaseRecord record,
            List<RavenEtlConfiguration> myRavenEtl,
            List<SqlEtlConfiguration> mySqlEtl,
            List<OlapEtlConfiguration> myOlapEtl,
            List<ElasticSearchEtlConfiguration> myElasticSearchEtl,
            List<QueueEtlConfiguration> myQueueEtl,
            List<SnowflakeEtlConfiguration> mySnowflakeEtl,
            List<EmbeddingsGenerationConfiguration> myEmbeddingsGenerationEtl,
            List<GenAiConfiguration> myGenAiEtl,
            Dictionary<string, string> responsibleNodes,
            List<string> explanations)
        {
            EtlConfigurationCompareDifferences? differences = null;
            var transformationDiffs = new List<(string TransformationName, EtlConfigurationCompareDifferences Difference)>();

            var reason = "Database record change. ";

            if (process is RavenEtl ravenEtl)
            {
                var existing = myRavenEtl.FirstOrDefault(x => x.Name.Equals(ravenEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = ravenEtl.Configuration.Compare(existing, record.RavenConnectionStrings, transformationDiffs);
            }
            else if (process is SqlEtl sqlEtl)
            {
                var existing = mySqlEtl.FirstOrDefault(x => x.Name.Equals(sqlEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = sqlEtl.Configuration.Compare(existing, record.SqlConnectionStrings, transformationDiffs);
            }
            else if (process is OlapEtl olapEtl)
            {
                var existing = myOlapEtl.FirstOrDefault(x => x.Name.Equals(olapEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = olapEtl.Configuration.Compare(existing, record.OlapConnectionStrings, transformationDiffs);
            }
            else if (process is ElasticSearchEtl elasticSearchEtl)
            {
                var existing = myElasticSearchEtl.FirstOrDefault(x => x.Name.Equals(elasticSearchEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = elasticSearchEtl.Configuration.Compare(existing, record.ElasticSearchConnectionStrings, transformationDiffs);
            }
            else if (process is KafkaEtl kafkaEtl)
            {
                var existing = myQueueEtl.FirstOrDefault(x => x.Name.Equals(kafkaEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = kafkaEtl.Configuration.Compare(existing, record.QueueConnectionStrings, transformationDiffs);
            }
            else if (process is RabbitMqEtl rabbitMqEtl)
            {
                var existing = myQueueEtl.FirstOrDefault(x => x.Name.Equals(rabbitMqEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = rabbitMqEtl.Configuration.Compare(existing, record.QueueConnectionStrings, transformationDiffs);
            }
            else if (process is AzureQueueStorageEtl azureQueueStorageEtl)
            {
                var existing = myQueueEtl.FirstOrDefault(x => x.Name.Equals(azureQueueStorageEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = azureQueueStorageEtl.Configuration.Compare(existing, record.QueueConnectionStrings, transformationDiffs);
            }
            else if (process is SnowflakeEtl snowflakeEtl)
            {
                var existing = mySnowflakeEtl.FirstOrDefault(x => x.Name.Equals(snowflakeEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = snowflakeEtl.Configuration.Compare(existing, record.SnowflakeConnectionStrings, transformationDiffs);
            }
            else if (process is AmazonSqsEtl amazonSqsEtl)
            {
                var existing = myQueueEtl.FirstOrDefault(x => x.Name.Equals(amazonSqsEtl.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = amazonSqsEtl.Configuration.Compare(existing, record.QueueConnectionStrings, transformationDiffs);
            }
            else if (process is EmbeddingsGenerationTask embeddingsGenerationTask)
            {
                var existing = myEmbeddingsGenerationEtl.FirstOrDefault(x => x.Name.Equals(embeddingsGenerationTask.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = embeddingsGenerationTask.Configuration.Compare(existing, record.AiConnectionStrings, transformationDiffs);
            }
            else if (process is GenAiTask genAiTask)
            {
                var existing = myGenAiEtl.FirstOrDefault(x => x.Name.Equals(genAiTask.ConfigurationName, StringComparison.OrdinalIgnoreCase));

                if (existing != null)
                    differences = genAiTask.Configuration.Compare(existing, record.AiConnectionStrings, transformationDiffs);
            }
            else
            {
                throw new InvalidOperationException($"Unknown ETL process type: " + process.GetType().FullName);
            }

            if (differences != null)
            {
                reason += $"Configuration changes: {differences}. Details: ";

                foreach (var transformationDiff in transformationDiffs)
                {
                    reason += $"Script '{transformationDiff.TransformationName}' - {transformationDiff.Difference}. ";
                }
            }
            else
            {
                if (responsibleNodes.TryGetValue(process.ConfigurationName, out var responsibleNode))
                {
                    reason += "ETL was moved to another node. ";

                    if (string.IsNullOrEmpty(responsibleNode) == false)
                        reason += $"Responsible node is: {responsibleNode}. ";

                    if (explanations != null)
                        reason += $"(Node switch explanation: {string.Join(". ", explanations)}) ";
                }
                else
                {
                    reason += $"ETL was deleted or moved to another node (no configuration named '{process.ConfigurationName}' was found). ";
                }
            }

            return reason;
        }

        private string GetStartReason(Dictionary<string, string> responsibleNodes, List<string> explanations, EtlProcess process)
        {
            string reason;

            if (responsibleNodes?.TryGetValue(process.ConfigurationName, out var responsibleNode) == true)
            {
                if (responsibleNode == _serverStore.NodeTag)
                    reason = "The node is responsible for this task ";
                else
                    reason = $"Node {responsibleNode} should handle this task";

                if (explanations is { Count: > 0 })
                    reason += $"(Node selection explanation: {string.Join(". ", explanations)}) ";
            }
            else
            {
                reason = "Initialize";
            }

            return reason;
        }

        public void HandleDatabaseValueChanged(string type, object changeState)
        {
            if (type != nameof(RemoveEtlProcessStateCommand))
                return;

            // the state was removed by Reset ETL, an update with reset or a task deletion
            var removedState = (RemoveEtlProcessStateCommand.RemoveEtlProcessStateCommandState)changeState;

            foreach (var process in _processes)
            {
                var sameConfiguration = string.Equals(process.ConfigurationName, removedState.ConfigurationName, StringComparison.OrdinalIgnoreCase);
                var sameTransformation = string.Equals(process.TransformationName, removedState.TransformationName, StringComparison.OrdinalIgnoreCase);

                if (sameConfiguration && sameTransformation)
                {
                    process.Reset();
                }
            }
        }

        public string TombstoneCleanerIdentifier => $"ETL loader for {_database.Name}";

        public Dictionary<string, long> GetLastProcessedTombstonesPerCollection(ITombstoneAware.TombstoneType tombstoneType, Dictionary<string, LastTombstoneInfo> lastProcessedTombstonesInfo = null)
        {
            var lastProcessedTombstones = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);

            var ravenEtls = _databaseRecord.RavenEtls;
            if (tombstoneType == ITombstoneAware.TombstoneType.TimeSeries)
            {
                foreach (var config in ravenEtls)
                    MarkTimeSeriesTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.RavenEtl);
            }
            else if (tombstoneType == ITombstoneAware.TombstoneType.Counters)
            {
                foreach (var config in ravenEtls)
                    MarkCounterTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.RavenEtl);
            }
            else
            {
                var sqlEtls = _databaseRecord.SqlEtls;
                var elasticSearchEtls = _databaseRecord.ElasticSearchEtls;
                var snowflakeEtls = _databaseRecord.SnowflakeEtls;

                foreach (var config in ravenEtls)
                    MarkDocumentTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.RavenEtl);

                foreach (var config in sqlEtls)
                    MarkDocumentTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.SqlEtl);

                foreach (var config in elasticSearchEtls)
                    MarkDocumentTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.ElasticSearchEtl);
                
                foreach (var config in snowflakeEtls)
                    MarkDocumentTombstonesForDeletion(config, lastProcessedTombstones, lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType.SnowflakeEtl);

            }
            return lastProcessedTombstones;
        }

        public Dictionary<TombstoneDeletionBlockageSource, HashSet<string>> GetDisabledSubscribersCollections(HashSet<string> tombstoneCollections)
        {
            var dict = new Dictionary<TombstoneDeletionBlockageSource, HashSet<string>>();

            foreach (var config in ElasticSearchDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.ElasticSearchEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }

            foreach (var config in OlapDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.OlapEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }

            foreach (var config in QueueDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.QueueEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }

            foreach (var config in RavenDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.RavenEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }

            foreach (var config in SqlDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.SqlEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }
            
            foreach (var config in SnowflakeDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.SnowflakeEtl, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }
            
            foreach (var config in EmbeddingsGenerationDestinations.Where(config => config.Disabled))
            {
                var source = new TombstoneDeletionBlockageSource(ITombstoneAware.TombstoneDeletionBlockerType.EmbeddingsGeneration, config.Name, config.TaskId);
                dict[source] = tombstoneCollections;
            }

            return dict;
        }

        private void MarkDocumentTombstonesForDeletion<T>(EtlConfiguration<T> config, Dictionary<string, long> lastProcessedTombstones,
            Dictionary<string, LastTombstoneInfo> lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType type) where T : ConnectionString
        {
            foreach (var transform in config.Transforms)
            {
                var state = EtlProcess.GetProcessState(_database, config.Name, transform.Name);
                var etag = ChangeVectorUtils.GetEtagById(state.ChangeVector, _database.DbBase64Id);

                // the default in this case is '0', which means that nothing of this node was consumed and therefore we cannot delete anything
                if (transform.ApplyToAllDocuments)
                {
                    AddOrUpdate(lastProcessedTombstones, Constants.Documents.Collections.AllDocumentsCollection, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, Constants.Documents.Collections.AllDocumentsCollection, etag, type);
                    continue;
                }

                foreach (var collection in transform.Collections)
                {
                    AddOrUpdate(lastProcessedTombstones, collection, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, collection, etag, type);
                }

                if (typeof(T) == typeof(RavenConnectionString))
                {
                    if (RavenEtl.ShouldTrackAttachmentTombstones(transform))
                    {
                        AddOrUpdate(lastProcessedTombstones, Schemas.Attachments.AttachmentsTombstones, etag);
                        AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, Schemas.Attachments.AttachmentsTombstones, etag, type);
                }
            }
        }
        }

        private void MarkTimeSeriesTombstonesForDeletion<T>(EtlConfiguration<T> config, Dictionary<string, long> lastProcessedTombstones,
            Dictionary<string, LastTombstoneInfo> lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType type) where T : ConnectionString
        {
            foreach (var transform in config.Transforms)
            {
                var state = EtlProcess.GetProcessState(_database, config.Name, transform.Name);
                var etag = ChangeVectorUtils.GetEtagById(state.ChangeVector, _database.DbBase64Id);

                if (transform.ApplyToAllDocuments)
                {
                AddOrUpdate(lastProcessedTombstones, Constants.TimeSeries.All, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, Constants.TimeSeries.All, etag, type);
                    continue;
            }

                foreach (var collection in transform.Collections)
                {
                    AddOrUpdate(lastProcessedTombstones, collection, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, collection, etag, type);
        }
            }
        }

        private void MarkCounterTombstonesForDeletion<T>(EtlConfiguration<T> config, Dictionary<string, long> lastProcessedTombstones,
            Dictionary<string, LastTombstoneInfo> lastProcessedTombstonesInfo, ITombstoneAware.TombstoneDeletionBlockerType type) where T : ConnectionString
        {
            foreach (var transform in config.Transforms)
            {
                var state = EtlProcess.GetProcessState(_database, config.Name, transform.Name);
                var etag = ChangeVectorUtils.GetEtagById(state.ChangeVector, _database.DbBase64Id);

                if (transform.ApplyToAllDocuments)
                {
                AddOrUpdate(lastProcessedTombstones, Constants.Counters.All, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, Constants.Counters.All, etag, type);
                    continue;
            }

                foreach (var collection in transform.Collections)
                {
                    AddOrUpdate(lastProcessedTombstones, collection, etag);
                    AddOrUpdateInfo(lastProcessedTombstonesInfo, config.Name, collection, etag, type);
        }
            }
        }

        private void AddOrUpdate(Dictionary<string, long> dic, string key, long value)
        {
            if (dic.TryGetValue(key, out var old) == false)
            {
                dic[key] = value;
                return;
            }

            var min = Math.Min(value, old);
            dic[key] = min;
        }
        private void AddOrUpdateInfo(Dictionary<string, LastTombstoneInfo> dic, string name, string collection, long value, ITombstoneAware.TombstoneDeletionBlockerType type)
        {
            if (dic == null)
                return;
            var key = $"{name}/{collection}";
            if (dic.TryGetValue(key, out var old) == false)
            {
                dic[key] = new LastTombstoneInfo(name, collection, value, type);
    }
            else if (value < old.Etag)
            {
                old.Etag = value;
}
        }
    }
}
