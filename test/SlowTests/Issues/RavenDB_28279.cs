using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.Util;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28279 : RavenTestBase
{
    public RavenDB_28279(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task RequestWithoutCertificateGetsSameResponseWhetherDatabaseExistsOrNot()
    {
        var setup = SetupSecuredServer();

        foreach (var acceptHtml in new[] { false, true })
        {
            var existing = await SendAsync(StatsUrl(setup.ExistingDatabase), certificate: null, acceptHtml);
            var sharded = await SendAsync(StatsUrl(setup.ShardedDatabase), certificate: null, acceptHtml);
            var missing = await SendAsync(StatsUrl(setup.MissingDatabase), certificate: null, acceptHtml);

            var expectedStatus = acceptHtml ? HttpStatusCode.Redirect : HttpStatusCode.Forbidden;
            AssertSameResponse(expectedStatus, existing, setup.ExistingDatabase, missing, setup.MissingDatabase);
            AssertSameResponse(expectedStatus, sharded, setup.ShardedDatabase, missing, setup.MissingDatabase);

            if (acceptHtml == false)
                Assert.Contains("InvalidAuth", missing.Body);
        }
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task CertificateWithoutAccessGetsSameResponseWhetherDatabaseExistsOrNot()
    {
        var setup = SetupSecuredServer();

        var existing = await SendAsync(StatsUrl(setup.ExistingDatabase), setup.UserCertificate);
        var sharded = await SendAsync(StatsUrl(setup.ShardedDatabase), setup.UserCertificate);
        var missing = await SendAsync(StatsUrl(setup.MissingDatabase), setup.UserCertificate);

        AssertSameResponse(HttpStatusCode.Forbidden, existing, setup.ExistingDatabase, missing, setup.MissingDatabase);
        AssertSameResponse(HttpStatusCode.Forbidden, sharded, setup.ShardedDatabase, missing, setup.MissingDatabase);
        Assert.Contains("InvalidAuth", missing.Body);

        // sanity: the same certificate can access the database it was granted
        var allowed = await SendAsync(StatsUrl(setup.AllowedDatabase), setup.UserCertificate);
        Assert.Equal(HttpStatusCode.OK, allowed.Status);
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task UnauthorizedRequestDoesNotLoadDatabase()
    {
        var setup = SetupSecuredServer();
        var landlord = Server.ServerStore.DatabasesLandlord;

        Assert.True(landlord.UnloadDirectly(setup.ExistingDatabase));
        Assert.False(landlord.DatabasesCache.TryGetValue(setup.ExistingDatabase, out _));

        foreach (var certificate in new[] { null, setup.UserCertificate })
        {
            var response = await SendAsync(StatsUrl(setup.ExistingDatabase), certificate);

            Assert.Equal(HttpStatusCode.Forbidden, response.Status);
            Assert.False(landlord.DatabasesCache.TryGetValue(setup.ExistingDatabase, out _),
                $"An unauthorized request (certificate: {certificate?.Thumbprint ?? "none"}) loaded database '{setup.ExistingDatabase}'.");
        }

        // sanity: an authorized request does load it
        var asAdmin = await SendAsync(StatsUrl(setup.ExistingDatabase), setup.AdminCertificate);
        Assert.Equal(HttpStatusCode.OK, asAdmin.Status);
        Assert.True(landlord.DatabasesCache.TryGetValue(setup.ExistingDatabase, out _));
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task AuthorizedCertificateStillGetsDatabaseDoesNotExist()
    {
        var setup = SetupSecuredServer();

        // ClusterAdmin
        var asAdmin = await SendAsync(StatsUrl(setup.MissingDatabase), setup.AdminCertificate);
        Assert.Equal(HttpStatusCode.InternalServerError, asAdmin.Status);
        Assert.Contains("DatabaseDoesNotExistException", asAdmin.Body);

        // a ValidUser certificate that lists the (missing) database
        var asUserWithAccess = await SendAsync(StatsUrl(setup.MissingDatabaseTheUserCanAccess), setup.UserCertificate);
        Assert.Equal(HttpStatusCode.InternalServerError, asUserWithAccess.Status);
        Assert.Contains("DatabaseDoesNotExistException", asUserWithAccess.Body);
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task RequestThatFailsToResolveDatabaseDoesNotUpdateLastRequestTimes()
    {
        var setup = SetupSecuredServer();
        var statistics = Server.Statistics;
        var thumbprint = setup.UserCertificate.Thumbprint;

        // authorized (the certificate lists the database), but the database doesn't exist
        var missing = await SendAsync(StatsUrl(setup.MissingDatabaseTheUserCanAccess), setup.UserCertificate);
        Assert.Equal(HttpStatusCode.InternalServerError, missing.Status);

        Assert.Null(statistics.LastAuthorizedNonClusterAdminRequestTime);
        Assert.False(statistics.LastRequestTimePerCertificate.ContainsKey(thumbprint));

        // sanity: a request that reaches the database is counted
        var allowed = await SendAsync(StatsUrl(setup.AllowedDatabase), setup.UserCertificate);
        Assert.Equal(HttpStatusCode.OK, allowed.Status);

        Assert.NotNull(statistics.LastAuthorizedNonClusterAdminRequestTime);
        Assert.True(statistics.LastRequestTimePerCertificate.ContainsKey(thumbprint));
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task RemoteTaskTcpGetsSameResponseWhetherDatabaseExistsOrNot()
    {
        var setup = SetupSecuredServer();

        foreach (var certificate in new[] { setup.UserCertificate, setup.UnregisteredCertificate })
        {
            var existing = await SendAsync(RemoteTaskTcpUrl(setup.ExistingDatabase), certificate);
            var missing = await SendAsync(RemoteTaskTcpUrl(setup.MissingDatabase), certificate);

            AssertSameResponse(HttpStatusCode.Forbidden, existing, setup.ExistingDatabase, missing, setup.MissingDatabase);
        }

        string RemoteTaskTcpUrl(string database) => $"{Server.WebUrl}/info/remote-task/tcp?database={database}&remote-task=hub&verify-database=true";
    }

    [RavenFact(RavenTestCategory.Security | RavenTestCategory.Sharding)]
    public async Task FindBucketRequiresAccessToDatabase()
    {
        var setup = SetupSecuredServer();

        foreach (var database in new[] { setup.ShardedDatabase, setup.ExistingDatabase, setup.MissingDatabase })
        {
            var response = await SendAsync(FindBucketUrl(database), setup.UserCertificate);
            Assert.True(HttpStatusCode.Forbidden == response.Status, $"Database '{database}': expected 403, got {(int)response.Status}. {response.Body}");
        }

        // sanity: an authorized caller still gets the bucket
        var asAdmin = await SendAsync(FindBucketUrl(setup.ShardedDatabase), setup.AdminCertificate);
        Assert.Equal(HttpStatusCode.OK, asAdmin.Status);
        Assert.Contains("Bucket", asAdmin.Body);

        string FindBucketUrl(string database) => $"{Server.WebUrl}/debug/sharding/find/bucket?id=users/1&name={database}";
    }

    private string StatsUrl(string database) => $"{Server.WebUrl}/databases/{database}/stats";

    private SecuredServerSetup SetupSecuredServer()
    {
        var certificates = Certificates.SetupServerAuthentication();

        var existingDatabase = GetDatabaseName();
        var shardedDatabase = GetDatabaseName();
        var allowedDatabase = GetDatabaseName();
        var missingDatabase = GetDatabaseName();
        var missingDatabaseTheUserCanAccess = GetDatabaseName();

        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin, certificateName: "admin");
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess>
            {
                [allowedDatabase] = DatabaseAccess.ReadWrite,
                [missingDatabaseTheUserCanAccess] = DatabaseAccess.ReadWrite
            }, certificateName: "user");

        // the stores are only used to create the databases, the tests talk to the server over raw HTTP
        using (GetDocumentStore(CreateDatabaseOptions(adminCertificate, existingDatabase)))
        using (GetDocumentStore(CreateDatabaseOptions(adminCertificate, allowedDatabase)))
        using (Sharding.GetDocumentStore(CreateDatabaseOptions(adminCertificate, shardedDatabase)))
        {
        }

        return new SecuredServerSetup
        {
            AdminCertificate = adminCertificate,
            UserCertificate = userCertificate,
            UnregisteredCertificate = certificates.ClientCertificate3.Value,
            ExistingDatabase = existingDatabase,
            ShardedDatabase = shardedDatabase,
            AllowedDatabase = allowedDatabase,
            MissingDatabase = missingDatabase,
            MissingDatabaseTheUserCanAccess = missingDatabaseTheUserCanAccess
        };
    }

    private static Options CreateDatabaseOptions(X509Certificate2 adminCertificate, string database) => new Options
    {
        AdminCertificate = adminCertificate,
        ClientCertificate = adminCertificate,
        ModifyDatabaseName = _ => database,
        DeleteDatabaseOnDispose = false
    };

    private static void AssertSameResponse(HttpStatusCode expectedStatus,
        (HttpStatusCode Status, string Body, string Location) existing, string existingDatabase,
        (HttpStatusCode Status, string Body, string Location) missing, string missingDatabase)
    {
        Assert.True(expectedStatus == existing.Status, $"Database '{existingDatabase}' exists: expected {(int)expectedStatus}, got {(int)existing.Status}. {existing.Body}");
        Assert.True(expectedStatus == missing.Status, $"Database '{missingDatabase}' does not exist: expected {(int)expectedStatus}, got {(int)missing.Status}. {missing.Body}");

        // the database name may be echoed back, so compare the responses without it
        Assert.Equal(Normalize(existing.Body, existingDatabase), Normalize(missing.Body, missingDatabase));
        Assert.Equal(Normalize(existing.Location, existingDatabase), Normalize(missing.Location, missingDatabase));

        static string Normalize(string value, string database) => value?.Replace(database, "{database}", StringComparison.OrdinalIgnoreCase);
    }

    private static async Task<(HttpStatusCode Status, string Body, string Location)> SendAsync(string url, X509Certificate2 certificate, bool acceptHtml = false)
    {
        using var handler = new HttpClientHandler
        {
            ServerCertificateCustomValidationCallback = (_, _, _, _) => true,
            SslProtocols = TcpUtils.SupportedSslProtocols,
            AllowAutoRedirect = false
        };

        if (certificate != null)
            handler.ClientCertificates.Add(certificate);

        using var client = new HttpClient(handler);
        using var request = new HttpRequestMessage(HttpMethod.Get, url);

        if (acceptHtml)
            request.Headers.Accept.ParseAdd("text/html");

        using var response = await client.SendAsync(request);
        var body = await response.Content.ReadAsStringAsync();
        return (response.StatusCode, body, response.Headers.Location?.ToString());
    }

    private sealed class SecuredServerSetup
    {
        public X509Certificate2 AdminCertificate;
        public X509Certificate2 UserCertificate;
        public X509Certificate2 UnregisteredCertificate;
        public string ExistingDatabase;
        public string ShardedDatabase;
        public string AllowedDatabase;
        public string MissingDatabase;
        public string MissingDatabaseTheUserCanAccess;
    }
}
