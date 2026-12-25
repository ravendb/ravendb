using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Raven.Server.Documents.Handlers.Processors.Replication;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Json;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues
{
    public class RavenDB_28453 : NoDisposalNeeded
    {
        public RavenDB_28453(ITestOutputHelper output) : base(output)
        {
        }

        private static IncomingConnectionInfo Connection() => new IncomingConnectionInfo
        {
            SourceDatabaseId = "source-id",
            SourceDatabaseName = "Source",
            SourceUrl = "http://a.example:8080",
            SourceMachineName = "machine-a",
            SourceTag = "A",
            RemoteIp = "10.0.0.1"
        };

        [RavenFact(RavenTestCategory.Replication)]
        public void Incoming_last_activity_times_are_read_back_as_written()
        {
            DateTime lastActivity = new DateTime(2026, 12, 17, 10, 30, 0, DateTimeKind.Utc);
            ReplicationIncomingLastActivityTimePreview written = new ReplicationIncomingLastActivityTimePreview
            {
                Stats = new Dictionary<IncomingConnectionInfo, DateTime> { [Connection()] = lastActivity }
            };

            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            using (BlittableJsonReaderObject json = context.ReadObject(written.ToJson(), "preview"))
            {
                ReplicationIncomingLastActivityTimePreview read = JsonDeserializationServer.ReplicationIncomingLastActivityTimePreview(json);

                KeyValuePair<IncomingConnectionInfo, DateTime> stat = Assert.Single(read.Stats);
                AssertConnection(stat.Key);
                Assert.Equal(lastActivity, stat.Value);
            }
        }

        [RavenFact(RavenTestCategory.Replication)]
        public void Incoming_rejection_info_is_read_back_as_written()
        {
            ReplicationLoader.IncomingConnectionRejectionInfo rejection = new ReplicationLoader.IncomingConnectionRejectionInfo { Reason = "Database is shutting down" };
            ReplicationIncomingRejectionInfoPreview written = new ReplicationIncomingRejectionInfoPreview
            {
                Stats = new Dictionary<IncomingConnectionInfo, ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>>
                {
                    [Connection()] = new ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>([rejection])
                }
            };

            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            using (BlittableJsonReaderObject json = context.ReadObject(written.ToJson(), "preview"))
            {
                ReplicationIncomingRejectionInfoPreview read = JsonDeserializationServer.ReplicationIncomingRejectionInfoPreview(json);

                KeyValuePair<IncomingConnectionInfo, ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>> stat = Assert.Single(read.Stats);
                AssertConnection(stat.Key);
                ReplicationLoader.IncomingConnectionRejectionInfo readRejection = Assert.Single(stat.Value);
                Assert.Equal(rejection.Reason, readRejection.Reason);
                Assert.Equal(rejection.When, readRejection.When);
            }
        }

        private static void AssertConnection(IncomingConnectionInfo connection)
        {
            IncomingConnectionInfo expected = Connection();
            Assert.Equal(expected.SourceDatabaseId, connection.SourceDatabaseId);
            Assert.Equal(expected.SourceDatabaseName, connection.SourceDatabaseName);
            Assert.Equal(expected.SourceUrl, connection.SourceUrl);
            Assert.Equal(expected.SourceMachineName, connection.SourceMachineName);
            Assert.Equal(expected.SourceTag, connection.SourceTag);
            Assert.Equal(expected.RemoteIp, connection.RemoteIp);
        }
    }
}
