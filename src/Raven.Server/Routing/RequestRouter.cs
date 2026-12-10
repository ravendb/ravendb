using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Sparrow.Utils;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Http.Features.Authentication;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Routing;
using Raven.Client.Properties;
using Raven.Client.Util;
using Raven.Server.Extensions;
using Raven.Server.Logging;
using Raven.Server.ServerWide;
using Raven.Server.Utils;
using Raven.Server.Web;
using Raven.Server.Utils.Metrics;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Server.Logging;
using static Raven.Server.RavenServer;
using HttpMethods = Raven.Client.Util.HttpMethods;

namespace Raven.Server.Routing
{
    public sealed class RequestRouter
    {
        public List<RouteInformation> AllRoutes;

        private static readonly string BrowserCertificateMessage = Environment.NewLine + "Your certificate store may be cached by the browser. " +
            "Create a new private browsing tab, which will not cache any certificates. (Ctrl+Shift+N in Chrome, Ctrl+Shift+P in Firefox)";

        public static readonly TimeSpan LastRequestTimeUpdateFrequency = TimeSpan.FromSeconds(15);
        private readonly RavenServer _ravenServer;
        private readonly MetricCounters _serverMetrics;
        private readonly RouteMatcher<RouteInformation> _routes;
        private static readonly long LastRequestTimeUpdateFrequencyInNanoseconds = (long)LastRequestTimeUpdateFrequency.TotalMilliseconds * Clock.NanosecondsInMillisecond;

        // Clock.Nanoseconds of the last update, far enough in the past for the first request to update
        private long _lastAuthorizedNonClusterAdminRequestTimeNanoseconds = long.MinValue / 2;
        private long _lastRequestTimeUpdatedNanoseconds = long.MinValue / 2;
        private static readonly RavenLogger RequestLogger = RavenLogManager.Instance.GetLoggerForServer<RequestRouter>();

        public RequestRouter(Dictionary<string, RouteInformation> routes, RavenServer ravenServer)
        {
            _routes = new RouteMatcher<RouteInformation>(routes.Values.Select(x => (x.Method, x.Path, x)));
            _ravenServer = ravenServer;
            _serverMetrics = ravenServer.Metrics;
            AllRoutes = new List<RouteInformation>(routes.Values);
        }

        public static void AssertClientVersion(HttpContext context, Exception innerException)
        {
            // client in this context could be also a follower sending a command to his leader.
            if (TryGetClientVersion(context, out var clientVersion) == false)
                return;

            if (CheckClientVersionAndWrapException(clientVersion, ref innerException) == false)
                throw innerException;
        }

        public static bool CheckClientVersionAndWrapException(Version clientVersion, ref Exception innerException)
        {
            var currentServerVersion = RavenVersionAttribute.Instance;

            if (currentServerVersion.MajorVersion == clientVersion.Major &&
                currentServerVersion.BuildVersion >= clientVersion.Revision &&
                currentServerVersion.BuildVersion != ServerVersion.DevBuildNumber)
                return true;

            innerException = new ClientVersionMismatchException(
                $"Failed to make a request from a newer client with build version {clientVersion} to an older server with build version {RavenVersionAttribute.Instance.AssemblyVersion}.{Environment.NewLine}" +
                $"Upgrading this node might fix this issue.",
                innerException);
            return false;
        }

        public static bool TryGetClientVersion(HttpContext context, out Version version)
        {
            version = null;

            if (context.Request.Headers.TryGetValue(Constants.Headers.ClientVersion, out var versionHeader) == false)
                return false;

            return Version.TryParse(versionHeader, out version);
        }

        public RouteInformation GetRoute(string method, string path, out RouteMatch match)
        {
            _routes.TryMatch(method, path, out match, out RouteInformation route);
            return route;
        }

        // databaseName is a segment of the URL: it's turned into a string only when a check needs it, see CanAccessRoute
        internal async ValueTask<(bool Authorized, AuthenticationStatus Status, string CertificateThumbprint)> TryAuthorizeAsync(RouteInformation route, HttpContext context, StringSegment databaseName)
        {
            var feature = context.Features.Get<IHttpAuthenticationFeature>() as AuthenticateConnection;

            if (feature.WrittenToAuditLog == 0) // intentionally racy, we'll check it again later
            {
                if (RavenLogManager.Instance.IsAuditEnabled)
                {
                    var auditLog = RavenLogManager.Instance.GetAuditLoggerForServer();

                    // only one thread will win it, technically, there can't really be threading
                    // here, because there is a single connection, but better to be safe
                    if (Interlocked.CompareExchange(ref feature.WrittenToAuditLog, 1, 0) == 0)
                    {
                        var remoteAddr = $"{context.Connection.RemoteIpAddress}:{context.Connection.RemotePort}";
                        var ipInfo = remoteAddr;
                        var (clientIp, proxyIp) = SsoForwardedForHelper.GetIps(context, feature);
                        if (proxyIp != null) // SSO-authenticated connection with a valid forwarded chain
                            ipInfo = $"{remoteAddr}, {Constants.Headers.XForwardedFor}: {clientIp}";

                        if (feature.WrongProtocolMessage != null)
                        {
                            auditLog.Audit($"Connection from {ipInfo} " +
                                           $"used the wrong protocol and will be rejected. {feature.WrongProtocolMessage}");
                        }
                        else
                        {
                            auditLog.Audit($"Connection from {ipInfo} " +
                                $"with certificate '{feature.Certificate?.GetDisplayName()} ({feature.Certificate?.Thumbprint})', status: {feature.StatusForAudit}, " +
                                $"databases: [{string.Join(", ", feature.AuthorizedDatabases.Keys)}]");

                            var conLifetime = context.Features.Get<IConnectionLifetimeFeature>();
                            if (conLifetime != null)
                            {
                                var msg = $"Connection {ipInfo} closed. Was used with: " +
                                 $"certificate '{feature.Certificate?.GetDisplayName()} ({feature.Certificate?.Thumbprint})', status: {feature.StatusForAudit}, " +
                                 $"databases: [{string.Join(", ", feature.AuthorizedDatabases.Keys)}]";

                                CancellationTokenRegistration cancellationTokenRegistration = default;

                                cancellationTokenRegistration = conLifetime.ConnectionClosed.Register(() =>
                                {
                                    auditLog.Audit(msg);
                                    cancellationTokenRegistration.Dispose();
                                });
                            }
                        }
                    }
                }
            }

            if (CanAccessRoute(route, context, databaseName, feature) == false)
            {
                if (ShouldRetryToAuthenticateConnection(feature))
                {
                    var httpConnectionFeature = context.Features.Get<IHttpConnectionFeature>();

                    feature = _ravenServer.AuthenticateConnectionCertificate(feature.Certificate, httpConnectionFeature);
                    context.Features.Set<IHttpAuthenticationFeature>(feature);

                    if (CanAccessRoute(route, context, databaseName, feature))
                        return (true, feature.Status, feature.CertificateThumbprint);
                }


                await UnlikelyFailAuthorizationAsync(context, databaseName.Value, feature, route.AuthorizationStatus);
                return (false, feature.Status, feature.CertificateThumbprint);
            }

            if (feature.RequiresTwoFactor && _ravenServer.TwoFactor.ValidateTwoFactorRequestLimits(route, context, feature.TwoFactorAuthRegistration, out var twoFactorMsg) == false)
            {
                if (RavenLogManager.Instance.IsAuditEnabled)
                {
                    RequestHandler.LogAuditForServer("AUTH", $"Rejected request {context.Request.Method} {context.Request.GetFullUrl()} because: {twoFactorMsg}", context);
                }

                feature.WaitingForTwoFactorAuthentication();

                await UnlikelyFailAuthorizationAsync(context, databaseName.Value, feature, route.AuthorizationStatus);

                return (false, AuthenticationStatus.TwoFactorAuthFromInvalidLimit, feature.CertificateThumbprint);
            }

            return (true, feature.Status, feature.CertificateThumbprint);
        }


        internal bool CanAccessRoute(RouteInformation route, HttpContext context, StringSegment databaseName, AuthenticateConnection feature)
        {
            switch (route.AuthorizationStatus)
            {
                case AuthorizationStatus.UnauthenticatedClients:
                    var userWantsToAccessStudioMainPage = context.Request.Path == "/studio/index.html";
                    if (userWantsToAccessStudioMainPage)
                    {
                        switch (feature.Status)
                        {
                            case AuthenticationStatus.NoCertificateProvided:
                            case AuthenticationStatus.Expired:
                            case AuthenticationStatus.NotYetValid:
                            case AuthenticationStatus.None:
                            case AuthenticationStatus.UnfamiliarCertificate:
                            case AuthenticationStatus.UnfamiliarIssuer:
                                return false;
                        }
                    }

                    return true;

                case AuthorizationStatus.ClusterAdmin:
                case AuthorizationStatus.Operator:
                case AuthorizationStatus.ValidUser:
                case AuthorizationStatus.DatabaseAdmin:
                case AuthorizationStatus.RestrictedAccess:
                    switch (feature.Status)
                    {
                        case AuthenticationStatus.TwoFactorAuthFromInvalidLimit:
                        case AuthenticationStatus.TwoFactorAuthNotProvided:
                        case AuthenticationStatus.NoCertificateProvided:
                        case AuthenticationStatus.Expired:
                        case AuthenticationStatus.NotYetValid:
                        case AuthenticationStatus.None:
                            return false;

                        case AuthenticationStatus.UnfamiliarCertificate:
                        case AuthenticationStatus.UnfamiliarIssuer:
                            // we allow an access to the restricted endpoints with an unfamiliar certificate, since we will authorize it at the endpoint level
                            if (route.AuthorizationStatus == AuthorizationStatus.RestrictedAccess)
                                return true;

                            goto case AuthenticationStatus.None;

                        case AuthenticationStatus.Allowed:
                            if (route.AuthorizationStatus == AuthorizationStatus.Operator || route.AuthorizationStatus == AuthorizationStatus.ClusterAdmin)
                                goto case AuthenticationStatus.None;

                            if (databaseName.HasValue == false)
                                return true;
                            // only this status needs the name as a string; Operator and ClusterAdmin never allocate it
                            if (feature.CanAccess(databaseName.Value, route.AuthorizationStatus == AuthorizationStatus.DatabaseAdmin, route.EndpointType == EndpointType.Write))
                                return true;

                            goto case AuthenticationStatus.None;
                        case AuthenticationStatus.Operator:
                            if (route.AuthorizationStatus == AuthorizationStatus.ClusterAdmin)
                                goto case AuthenticationStatus.None;
                            return true;

                        case AuthenticationStatus.ClusterAdmin:
                            return true;

                        default:
                            throw new ArgumentOutOfRangeException();
                    }
                default:
                    ThrowUnknownAuthStatus(route);
                    return false; // never hit
            }
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        public async ValueTask HandlePath(RequestHandlerContext reqCtx)
        {
            var context = reqCtx.HttpContext;
            if (_routes.TryMatch(context.Request.Method, context.Request.Path.Value, out RouteMatch match, out RouteInformation route) == false)
            {
                // CONNECT (https://developer.mozilla.org/en-US/docs/Web/HTTP/Methods/CONNECT)
                // starting from .NET 7 can be used by WS connections to establish a communication
                if (string.Equals(context.Request.Method, HttpMethods.Connect.Method, StringComparison.OrdinalIgnoreCase) == false ||
                    _routes.TryMatch(HttpMethods.Get.Method, context.Request.Path.Value, out match, out route) == false)
                {
                    var exception = new RouteNotFoundException($"There is no handler for path: {context.Request.Method} {context.Request.Path.Value}{context.Request.QueryString}");
                    AssertClientVersion(context, exception);
                    throw exception;
                }
            }

            reqCtx.RavenServer = _ravenServer;
            reqCtx.RouteMatch = match;
            reqCtx.CheckForChanges = route.CheckForChanges;

            // We defer all throughput accounting until the request actually completes so the
            // reported rates track true throughput rather than arrival pressure.
            var requestStartNs = Clock.Nanoseconds;
            reqCtx.RequestStartNanoseconds = requestStartNs;

            var concurrentRequest = _serverMetrics.Requests.ConcurrentRequests.Apply(1);

            try
            {
                var skipAuthorization = false;

                if (route.CorsMode != CorsMode.None)
                {
                    RequestHandler.SetupCORSHeaders(context, reqCtx.RavenServer.ServerStore, route.CorsMode);

                    // don't authorize preflight requests: https://www.w3.org/Protocols/rfc2616/rfc2616-sec9.html
                    skipAuthorization = context.Request.Method == "OPTIONS";
                }

                if (RequestHandler.CheckCSRF(context, reqCtx.RavenServer.ServerStore) == false)
                {
                    context.Response.StatusCode = (int)HttpStatusCode.Forbidden;
                    return;
                }

                var status = AuthenticationStatus.ClusterAdmin;
                string certificateThumbprint = null;
                bool resolveHandler = false;

                try
                {
                    if (_ravenServer.Configuration.Security.AuthenticationEnabled && skipAuthorization == false)
                    {
                        // Authorize before the database is resolved (TryGetHandler, below), so a caller who may not access it
                        // can't tell whether it exists and can't make us load it (RavenDB-28279). Use the name from the URL.
                        StringSegment databaseName = route.TypeOfRoute == RouteInformation.RouteType.Databases
                            ? reqCtx.RouteMatch.GetCapture()
                            : default;

                        var (authorized, authorizationStatus, thumbprint) = await TryAuthorizeAsync(route, context, databaseName);
                        status = authorizationStatus;
                        certificateThumbprint = thumbprint;

                        if (authorized == false)
                            return;
                    }

                    resolveHandler = true;
                }
                finally
                {
                    // a request that goes on is counted only once its handler (and database) is resolved below,
                    // so a request that fails to resolve them doesn't count as activity (RavenDB-28279)
                    if (resolveHandler == false)
                        UpdateLastRequestTimes(route, requestStartNs, status, certificateThumbprint, skipAuthorization);
                }

                var (handler, pendingHandler) = route.TryGetHandler(reqCtx);
                handler ??= await pendingHandler;

                if (handler == null)
                {
                    if (RavenLogManager.Instance.IsAuditEnabled)
                    {
                        var auditLog = RavenLogManager.Instance.GetAuditLoggerForServer();

                        auditLog.Audit($"Invalid request {context.Request.Method} {context.Request.Path} by " +
                            $"(Cert: {context.Connection.ClientCertificate?.GetDisplayName()} ({context.Connection.ClientCertificate?.Thumbprint}) {context.Connection.RemoteIpAddress}:{context.Connection.RemotePort})");
                    }

                    context.Response.StatusCode = (int)HttpStatusCode.BadRequest;
                    using (var ctx = JsonOperationContext.ShortTermSingleUse())
                    await using (var writer = new AsyncBlittableJsonTextWriter(ctx, context.Response.Body))
                    {
                        ctx.Write(writer,
                            new DynamicJsonValue
                            {
                                ["Type"] = "Error",
                                ["Message"] = $"There is no handler for {context.Request.Method} {context.Request.Path}"
                            });
                    }

                    return;
                }

                UpdateLastRequestTimes(route, requestStartNs, status, certificateThumbprint, skipAuthorization);

                context.Response.Headers[Constants.Headers.ServerVersion] = RavenServerStartup.ServerVersionHeaderValue;
                context.Response.Headers[Constants.Headers.DatabaseClusterTransactionId] = reqCtx.ClusterTransactionId;

                if (reqCtx.Database != null)
                {
                    if (route.DisableOnCpuCreditsExhaustion &&
                        _ravenServer.CpuCreditsBalance.FailoverAlertRaised.IsRaised())
                    {
                        await RejectRequestBecauseOfCpuThresholdAsync(context);
                        return;
                    }

                    using (reqCtx.Database.DatabaseInUse(route.SkipUsagesCount))
                    {
                        if (context.Request.Headers.TryGetValue(Constants.Headers.LastKnownClusterTransactionIndex, out var value)
                            && long.TryParse(value, out var index)
                            && index > reqCtx.Database.ClusterWideTransactionIndexWaiter.LastIndex)
                        {
                            Stopwatch sp = null;
                            if (RequestLogger.IsInfoEnabled)
                            {
                                sp = Stopwatch.StartNew();
                            }

                            await reqCtx.Database.ClusterWideTransactionIndexWaiter.WaitAsync(index, context.RequestAborted);

                            if (RequestLogger.IsInfoEnabled && sp != null)
                            {
                                RequestLogger.Info($"Took {sp} to wait for cluster transaction {index} (connId: {context.Connection.Id})");
                            }
                        }

                        await handler(reqCtx);
                    }
                }
                else
                {
                    await handler(reqCtx);
                }
            }
            finally
            {
                concurrentRequest.Apply(-1);

                // PERF: a single clock read for the duration and for both meters
                var requestEndNs = Clock.Nanoseconds;
                var elapsedNs = requestEndNs - requestStartNs;
                if (elapsedNs < 0)
                    elapsedNs = 0;

                var elapsedMilliseconds = elapsedNs / (double)Clock.NanosecondsInMillisecond;

                var duration = reqCtx.HttpContext.WebSockets.IsWebSocketRequest ? 0L : (long)elapsedMilliseconds;
                _serverMetrics.Requests.RecordRequest(duration, requestEndNs);
                reqCtx.DatabaseMetrics?.Requests.RecordRequest(duration, requestEndNs);
            }
        }

        private void UpdateLastRequestTimes(RouteInformation route, long requestStartNs, AuthenticationStatus status, string certificateThumbprint, bool skipAuthorization)
        {
            if (route.SkipLastRequestTimeUpdate)
                return;

            // PERF: these statistics move only every LastRequestTimeUpdateFrequency, so instead of reading the wall clock
            // on every request, we read it when an update is due (or when there is a certificate to track)
            var lastRequestTimeDue = requestStartNs - _lastRequestTimeUpdatedNanoseconds >= LastRequestTimeUpdateFrequencyInNanoseconds;
            var lastAuthorizedNonClusterAdminRequestTimeDue = skipAuthorization == false &&
                                                              requestStartNs - _lastAuthorizedNonClusterAdminRequestTimeNanoseconds >= LastRequestTimeUpdateFrequencyInNanoseconds;

            DateTime now = default;
            if (lastRequestTimeDue || lastAuthorizedNonClusterAdminRequestTimeDue || certificateThumbprint != null)
                now = SystemTime.UtcNow;

            if (lastRequestTimeDue)
            {
                _ravenServer.Statistics.LastRequestTime = now;
                _lastRequestTimeUpdatedNanoseconds = requestStartNs;
            }

            _ravenServer.Statistics.UpdateLastCertificateRequestTime(certificateThumbprint, now);

            if (lastAuthorizedNonClusterAdminRequestTimeDue)
            {
                switch (status)
                {
                    case AuthenticationStatus.Allowed:
                    case AuthenticationStatus.Operator:
                        {
                            _ravenServer.Statistics.LastAuthorizedNonClusterAdminRequestTime = now;
                            _lastAuthorizedNonClusterAdminRequestTimeNanoseconds = requestStartNs;
                            break;
                        }
                    case AuthenticationStatus.None:
                    case AuthenticationStatus.NoCertificateProvided:
                    case AuthenticationStatus.UnfamiliarCertificate:
                    case AuthenticationStatus.UnfamiliarIssuer:
                    case AuthenticationStatus.ClusterAdmin:
                    case AuthenticationStatus.Expired:
                    case AuthenticationStatus.NotYetValid:
                    case AuthenticationStatus.TwoFactorAuthNotProvided:
                    case AuthenticationStatus.TwoFactorAuthFromInvalidLimit:
                        break;

                    default:
                        ThrowUnknownAuthStatus(status);
                        break;
                }
            }
        }

        private static async ValueTask DrainRequestAsync(JsonOperationContext ctx, HttpContext context)
        {
            if (context.Response.Headers.TryGetValue("Connection", out Microsoft.Extensions.Primitives.StringValues value) && value == "close")
                return; // don't need to drain it, the connection will close

            using (ctx.GetMemoryBuffer(out var buffer))
            {
                var requestBody = context.Request.Body;
                while (true)
                {
                    var read = await requestBody.ReadAsync(buffer.Memory.Memory);
                    if (read == 0)
                        break;
                }
            }
        }

        private static async ValueTask RejectRequestBecauseOfCpuThresholdAsync(HttpContext context)
        {
            context.Response.StatusCode = (int)HttpStatusCode.ServiceUnavailable;
            using (var ctx = JsonOperationContext.ShortTermSingleUse())
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, context.Response.Body))
            {
                ctx.Write(writer,
                    new DynamicJsonValue
                    {
                        ["Type"] = "Error",
                        ["Message"] = $"The request has been rejected because the CPU credits balance on this instance has been exhausted. See /debug/cpu-credits endpoint for details."
                    });
            }
        }

        public static async ValueTask UnlikelyFailAuthorizationAsync(HttpContext context, string database,
            AuthenticateConnection feature,
            AuthorizationStatus authorizationStatus)
        {
            using (var ctx = JsonOperationContext.ShortTermSingleUse())
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, context.Response.Body))
            {
                await DrainRequestAsync(ctx, context);

                var resourceType = string.IsNullOrWhiteSpace(database)
                    ? ResourceType.Server
                    : ResourceType.Database;

                if (RavenServerStartup.IsHtmlAcceptable(context))
                {
                    context.Response.StatusCode = (int)HttpStatusCode.Redirect;
                    context.Response.Headers["Location"] = $"/auth-error.html?ae={(int?)feature?.Status}&ao={(int)authorizationStatus}&rt={resourceType}";
                    return;
                }

                var message = GetFailedAuthorizationMessage(context, resourceType, database, feature, feature?.Status ?? AuthenticationStatus.None, authorizationStatus, out var statusCode);

                context.Response.StatusCode = (int)statusCode;

                ctx.Write(writer, new DynamicJsonValue
                {
                    ["Type"] = "InvalidAuth",
                    ["Message"] = message
                });
            }
        }

        public static string GetFailedAuthorizationMessage(HttpContext context, ResourceType resourceType, string database, AuthenticateConnection feature, AuthenticationStatus authenticationStatus, AuthorizationStatus authorizationStatus, out HttpStatusCode statusCode)
        {
            var certificate = feature?.Certificate;
            string message;
            statusCode = HttpStatusCode.Forbidden;
            if (certificate == null || authenticationStatus is AuthenticationStatus.None or AuthenticationStatus.NoCertificateProvided)
            {
                message = "This server requires client certificate for authentication, but none was provided by the client. Did you forget to install the certificate?";
                message += context.Request.IsFromClientApi() == false ? BrowserCertificateMessage : string.Empty;
            }
            else
            {
                var name = certificate.GetDisplayName();
                if (string.IsNullOrWhiteSpace(name))
                    name = certificate.ToString(false);

                var details = $"Thumbprint: {certificate.Thumbprint}";
                if (string.IsNullOrEmpty(feature?.SsoUserIdentity) == false)
                    details += $", SSO identity: {feature.SsoUserIdentity}";

                name += $"({details})";

                if (authenticationStatus == AuthenticationStatus.UnfamiliarCertificate)
                {
                    message = $"The supplied client certificate '{name}' is unknown to the server. In order to register your certificate please contact your system administrator.";
                    message += context.Request.IsFromClientApi() == false ? BrowserCertificateMessage : string.Empty;
                }
                else if (authenticationStatus == AuthenticationStatus.UnfamiliarIssuer)
                {
                    message = $"The supplied client certificate '{name}' is unknown to the server but has a known Public Key Pinning Hash. Will not use it to authenticate because the issuer is unknown. ";
                }
                else if (authenticationStatus == AuthenticationStatus.Allowed)
                {
                    message = $"Could not authorize access to {GetResourceName()} using provided client certificate '{name}'.";
                }
                else if (authenticationStatus == AuthenticationStatus.Operator)
                {
                    message = $"Insufficient security clearance to access {GetResourceName()} using provided client certificate '{name}'.";
                }
                else if (authenticationStatus == AuthenticationStatus.Expired)
                {
                    message = $"The supplied client certificate '{name}' has expired on {certificate.NotAfter:D}. Please contact your system administrator in order to obtain a new one.";
                }
                else if (authenticationStatus == AuthenticationStatus.NotYetValid)
                {
                    message = $"The supplied client certificate '{name}' cannot be used before {certificate.NotBefore:D}";
                }
                else if (authenticationStatus == AuthenticationStatus.TwoFactorAuthNotProvided)
                {
                    statusCode = HttpStatusCode.PreconditionRequired;
                    message = $"The supplied client certificate '{name}' requires two factor authorization to be valid. Please POST the relevant TOTP value to /authentication/2fa";
                }
                else
                {
                    message = "Access to the server was denied.";
                }
            }

            switch (authorizationStatus)
            {
                case AuthorizationStatus.ClusterAdmin:
                    message += " ClusterAdmin access is required but not given to this certificate.";
                    break;

                case AuthorizationStatus.Operator:
                    message += " Operator/ClusterAdmin access is required but not given to this certificate.";
                    break;

                case AuthorizationStatus.DatabaseAdmin:
                    message += " DatabaseAdmin access is required but not given to this certificate.";
                    break;
            }

            return message;

            string GetResourceName()
            {
                return resourceType switch
                {
                    ResourceType.Database => string.IsNullOrWhiteSpace(database) ? "database" : $"database '{database}'",
                    _ => "the server"
                };
            }
        }

        private bool ShouldRetryToAuthenticateConnection(AuthenticateConnection authenticateConnection) =>
            authenticateConnection.Status == AuthenticationStatus.UnfamiliarCertificate &&
            _ravenServer.ServerStore.LastCertificateUpdateTime.HasValue &&
            _ravenServer.ServerStore.LastCertificateUpdateTime.Value > authenticateConnection.CreatedAt;

        [DoesNotReturn]
        private static void ThrowUnknownAuthStatus(RouteInformation route)
        {
            throw new ArgumentOutOfRangeException("Unknown route auth status: " + route.AuthorizationStatus);
        }

        [DoesNotReturn]
        private static void ThrowUnknownAuthStatus(AuthenticationStatus status)
        {
            throw new ArgumentOutOfRangeException("Unknown auth status: " + status);
        }
    }
}
