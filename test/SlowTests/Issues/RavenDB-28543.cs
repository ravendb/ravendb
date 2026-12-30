using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Server.Config;
using Raven.Server.Monitoring.Snmp;
using Raven.Server.ServerWide.Commands;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28543 : RavenTestBase
{
    public RavenDB_28543(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Monitoring | RavenTestCategory.Certificates, LicenseRequired = true)]
    public async Task Snmp_Should_List_Names_Of_Expiring_Certificates()
    {
        UseNewLocalServer(new Dictionary<string, string>
        {
            [RavenConfiguration.GetKey(x => x.Monitoring.Snmp.Enabled)] = "true",
            [RavenConfiguration.GetKey(x => x.Monitoring.Snmp.Port)] = "0"
        });

        // SNMP is available only after the cluster is bootstrapped
        using (GetDocumentStore())
        {
        }

        Assert.Equal(string.Empty, GetSnmpValue(SnmpOids.Server.CertificateExpiringNames));

        await PutCertificate("valid", expiresInDays: 60);
        await PutCertificate("expired", expiresInDays: -1);
        await PutCertificate("backup-agent", expiresInDays: 1);
        await PutCertificate("zażółć-app", expiresInDays: 13); // the default threshold is 14 days

        Assert.Equal("zażółć-app;backup-agent", GetSnmpValue(SnmpOids.Server.CertificateExpiringNames)); // the latest expiration goes first
        Assert.Equal("2", GetSnmpValue(SnmpOids.Server.CertificateExpiringCount));
        Assert.Equal("1", GetSnmpValue(SnmpOids.Server.CertificateExpiredCount));
    }

    private string GetSnmpValue(string oid) => Server.SnmpWatcher.GetData(SnmpOids.Root + oid).ToString();

    private async Task PutCertificate(string name, int expiresInDays)
    {
        var (index, _) = await Server.ServerStore.PutValueInClusterAsync(new PutCertificateCommand(name, new CertificateDefinition
        {
            Name = name,
            Thumbprint = name,
            Certificate = "certificate",
            PublicKeyPinningHash = name,
            NotAfter = DateTime.UtcNow.AddDays(expiresInDays)
        }, Guid.NewGuid().ToString()));

        await Server.ServerStore.Cluster.WaitForIndexNotification(index);
    }
}
