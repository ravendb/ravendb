using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.Util;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28280 : RavenTestBase
{
    private const string StackFrameMarker = "   at ";

    public RavenDB_28280(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task UnauthenticatedCallerGetsErrorWithoutStackTrace()
    {
        var certificates = Certificates.SetupServerAuthentication();
        X509Certificate2 unregisteredCertificate = certificates.ClientCertificate3.Value;

        // a route that doesn't exist fails before authorization
        var unknownRoute = await SendAsync($"{Server.WebUrl}/this-route-does-not-exist?name=value", certificate: null);
        AssertNoStackTrace(HttpStatusCode.BadRequest, "Raven.Client.Exceptions.Routing.RouteNotFoundException", unknownRoute);

        // a route open to unauthenticated clients that throws (the server is already set up)
        var setup = await SendAsync($"{Server.WebUrl}/setup/parameters", certificate: null);
        AssertNoStackTrace(HttpStatusCode.Forbidden, "Raven.Client.Exceptions.Security.AuthorizationException", setup);

        // a route that lets an unfamiliar certificate through and throws before checking it (required query string is missing)
        var remoteTask = await SendAsync($"{Server.WebUrl}/info/remote-task/topology", unregisteredCertificate);
        Assert.False(remoteTask.Status == HttpStatusCode.OK, remoteTask.Body);
        AssertNoStackTrace(remoteTask.Status, expectedType: null, remoteTask);
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task AuthenticatedCallerStillGetsStackTrace()
    {
        var certificates = Certificates.SetupServerAuthentication();

        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin, certificateName: "admin");
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess>
            {
                [GetDatabaseName()] = DatabaseAccess.Read
            }, certificateName: "user");

        foreach (X509Certificate2 certificate in new[] { adminCertificate, userCertificate })
        {
            var response = await SendAsync($"{Server.WebUrl}/this-route-does-not-exist", certificate);
            AssertStackTrace(HttpStatusCode.BadRequest, response);
        }
    }

    [RavenFact(RavenTestCategory.Security)]
    public async Task UnsecuredServerStillReturnsStackTrace()
    {
        var response = await SendAsync($"{Server.WebUrl}/this-route-does-not-exist", certificate: null);
        AssertStackTrace(HttpStatusCode.BadRequest, response);
    }

    private static void AssertNoStackTrace(HttpStatusCode expectedStatus, string expectedType, (HttpStatusCode Status, string Body) response)
    {
        Assert.True(expectedStatus == response.Status, $"Expected {(int)expectedStatus}, got {(int)response.Status}. {response.Body}");

        var error = ReadError(response.Body);
        if (expectedType != null)
            Assert.Equal(expectedType, error.Type);

        Assert.Equal($"{error.Type}: {error.Message}", error.Error);
        Assert.DoesNotContain(StackFrameMarker, response.Body);
    }

    private static void AssertStackTrace(HttpStatusCode expectedStatus, (HttpStatusCode Status, string Body) response)
    {
        Assert.True(expectedStatus == response.Status, $"Expected {(int)expectedStatus}, got {(int)response.Status}. {response.Body}");

        var error = ReadError(response.Body);
        Assert.StartsWith($"{error.Type}: {error.Message}", error.Error);
        Assert.Contains(StackFrameMarker, error.Error);
    }

    private static (string Type, string Message, string Error) ReadError(string body)
    {
        using JsonDocument json = JsonDocument.Parse(body);
        JsonElement root = json.RootElement;
        return (root.GetProperty("Type").GetString(), root.GetProperty("Message").GetString(), root.GetProperty("Error").GetString());
    }

    private static async Task<(HttpStatusCode Status, string Body)> SendAsync(string url, X509Certificate2 certificate)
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
        using var response = await client.GetAsync(url);
        var body = await response.Content.ReadAsStringAsync();
        return (response.StatusCode, body);
    }
}
