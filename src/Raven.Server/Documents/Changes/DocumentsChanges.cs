using System;
using Raven.Client.Documents.Changes;
using Raven.Server.ServerWide.Context;
using Sparrow.Logging;

namespace Raven.Server.Documents.Changes
{
    public sealed class DocumentsChanges : DocumentsChangesBase<ChangesClientConnection, DocumentsOperationContext>
    {
        private readonly Logger _logger;

        public DocumentsChanges(string databaseName)
        {
            _logger = LoggingSource.Instance.GetLogger<DocumentsChanges>(databaseName);
        }

        public event Action<DocumentChange> OnDocumentChange;

        public event Action<CounterChange> OnCounterChange;

        public event Action<TimeSeriesChange> OnTimeSeriesChange;

        public event Action<IndexChange> OnIndexChange;

        public void RaiseNotifications(IndexChange indexChange)
        {
            OnIndexChange?.Invoke(indexChange);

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

                    if (_logger.IsOperationsEnabled)
                        _logger.Operations($"Failed to send the '{indexChange.Type}' notification of index '{indexChange.Name}' to changes connection {connection.Key}", e);
                }
            }
        }

        public void RaiseNotifications(DocumentChange documentChange)
        {
            OnDocumentChange?.Invoke(documentChange);

            foreach (var connection in Connections)
            {
                if (!connection.Value.IsDisposed)
                    connection.Value.SendDocumentChanges(documentChange);
            }
        }

        public void RaiseNotifications(CounterChange counterChange)
        {
            OnCounterChange?.Invoke(counterChange);

            foreach (var connection in Connections)
            {
                if (!connection.Value.IsDisposed)
                    connection.Value.SendCounterChanges(counterChange);
            }
        }

        public void RaiseNotifications(TimeSeriesChange timeSeriesChange)
        {
            OnTimeSeriesChange?.Invoke(timeSeriesChange);

            foreach (var connection in Connections)
            {
                if (!connection.Value.IsDisposed)
                    connection.Value.SendTimeSeriesChanges(timeSeriesChange);
            }
        }
    }
}
