using System;
using Raven.Client.Documents.Changes;
using Raven.Server.Logging;
using Raven.Server.ServerWide.Context;
using Sparrow.Logging;
using Sparrow.Server.Logging;

namespace Raven.Server.Documents.Changes
{
    public sealed class DocumentsChanges : DocumentsChangesBase<ChangesClientConnection, DocumentsOperationContext>
    {
        private readonly RavenLogger _logger;

        public DocumentsChanges(string databaseName)
        {
            _logger = RavenLogManager.Instance.GetLoggerForDatabase<DocumentsChanges>(databaseName);
        }

        public event Action<DocumentChange> OnDocumentChange;

        public event Action<CounterChange> OnCounterChange;

        public event Action<TimeSeriesChange> OnTimeSeriesChange;

        public event Action<IndexChange> OnIndexChange;

        public void RaiseNotifications(IndexChange indexChange)
        {
            OnIndexChange?.Invoke(indexChange);

            if (HasConnections == false)
                return;

            foreach (var connection in Connections)
            {
                if (connection.Value.IsDisposed)
                    continue;

                try
                {
                    connection.Value.SendIndexChanges(indexChange);
                }
                catch (Exception e)
                {
                    if (connection.Value.IsDisposed)
                        continue;

                    if (_logger.IsInfoEnabled)
                        _logger.Info($"Failed to send the '{indexChange.Type}' notification of index '{indexChange.Name}' to changes connection {connection.Key}", e);
                }
            }
        }

        public void RaiseInternalDocumentChangeNotification(DocumentChange documentChange)
        {
            OnDocumentChange?.Invoke(documentChange);
        }

        public void SendDocumentChangeToConnections(DocumentChange documentChange)
        {
            foreach (var connection in Connections)
            {
                connection.Value.SendDocumentChanges(documentChange);
            }
        }

        public void RaiseInternalCounterChangeNotification(CounterChange counterChange)
        {
            OnCounterChange?.Invoke(counterChange);
        }

        public void SendCounterChangeToConnections(CounterChange counterChange)
        {
            foreach (var connection in Connections)
            {
                connection.Value.SendCounterChanges(counterChange);
            }
        }

        public void RaiseInternalTimeSeriesChangeNotification(TimeSeriesChange timeSeriesChange)
        {
            OnTimeSeriesChange?.Invoke(timeSeriesChange);
        }

        public void SendTimeSeriesChangeToConnections(TimeSeriesChange timeSeriesChange)
        {
            foreach (var connection in Connections)
            {
                connection.Value.SendTimeSeriesChanges(timeSeriesChange);
            }
        }
    }
}
