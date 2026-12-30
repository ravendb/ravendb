using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Json;
using Tests.Infrastructure;
using Voron;
using Voron.Data.RawData;
using Voron.Data.Tables;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27880(ITestOutputHelper output) : RavenTestBase(output)
{
    // The deletion of a database removes it from the permissions of every certificate while it seeks over the certificates table. When that
    // moves the row of a certificate (here from the large to the small section of the table), the write changes the trees of the seek.
    [RavenFact(RavenTestCategory.Security | RavenTestCategory.Cluster)]
    public async Task DeletingADatabaseRemovesItFromTheCertificatePermissionsWhenTheRowMoves()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server, DeleteDatabaseOnDispose = false });

        var certificate = Certificates.GenerateAndSaveSelfSignedCertificate(createNew: true).ServerCertificate.Value;
        var thumbprint = certificate.Thumbprint;
        var hash = certificate.GetPublicKeyPinningHash();
        var certificateBase64 = Convert.ToBase64String(certificate.Export(X509ContentType.Cert));

        async Task PutCertificate(int nameLength, bool withPermission)
        {
            var permissions = new Dictionary<string, DatabaseAccess>();
            if (withPermission)
                permissions[store.Database] = DatabaseAccess.ReadWrite;

            var (index, _) = await server.ServerStore.PutValueInClusterAsync(new PutCertificateCommand(thumbprint, new CertificateDefinition
            {
                Name = new string('n', nameLength),
                Certificate = certificateBase64,
                Permissions = permissions,
                SecurityClearance = SecurityClearance.ValidUser,
                Thumbprint = thumbprint,
                PublicKeyPinningHash = hash,
                NotAfter = DateTime.UtcNow.AddYears(1)
            }, RaftIdGenerator.NewId()));
            await server.ServerStore.Cluster.WaitForIndexNotification(index);
        }

        int RowSize()
        {
            using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            using (Slice.From(context.Allocator, thumbprint.ToLowerInvariant(), out Slice key))
            {
                var table = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.CertificatesSchema, ClusterStateMachine.CertificatesSlice);
                Assert.True(table.ReadByKey(key, out TableValueReader reader));
                return reader.Size;
            }
        }

        static bool InSmallSection(int rowSize) => rowSize + Unsafe.SizeOf<RawDataSection.RawDataEntrySizes>() < RawDataSection.MaxItemSize;

        // the shortest name that puts the row in the large section, so the row is there only because of the permission
        await PutCertificate(1, withPermission: true);
        var nameLength = Math.Max(1, RawDataSection.MaxItemSize - RowSize() - 64);
        while (true)
        {
            Assert.True(nameLength < RawDataSection.MaxItemSize, "no name length moves the row to the large section");

            await PutCertificate(nameLength, withPermission: true);
            if (InSmallSection(RowSize()) == false)
                break;

            nameLength += 4;
        }

        await PutCertificate(nameLength, withPermission: false);
        Assert.True(InSmallSection(RowSize()));
        await PutCertificate(nameLength, withPermission: true);

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true));

        var removed = await WaitForValueAsync(() =>
        {
            using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
                if (ClusterStateMachine.DatabaseExists(context, store.Database))
                    return false;

                var definition = server.ServerStore.Cluster.GetCertificateByThumbprint(context, thumbprint);
                Assert.True(definition.TryGet(nameof(CertificateDefinition.Permissions), out BlittableJsonReaderObject permissions));
                return permissions.GetPropertyIndex(store.Database) == -1;
            }
        }, true, timeout: 30_000);

        Assert.True(removed);
        Assert.True(InSmallSection(RowSize()));
    }
}
