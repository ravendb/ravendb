using System.Linq;
using Raven.Server.Routing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Server.Documents.AI;

public class AiAssistantMigrationRoutes(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Ai)]
    public void The_proxy_exposes_the_six_cdc_planner_routes_as_post()
    {
        var routes = RouteScanner.Scan(attr => attr.Path.StartsWith("/assistant/migration/")).Values;

        Assert.All(routes, route => Assert.Equal("POST", route.Method));
        Assert.Equal(
        [
            "/assistant/migration/area/ask",
            "/assistant/migration/area/start",
            "/assistant/migration/plan/get",
            "/assistant/migration/plan/save",
            "/assistant/migration/proposal/ask",
            "/assistant/migration/proposal/start"
        ], routes.Select(route => route.Path).Order());
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void The_proxy_exposes_the_six_ai_agent_planner_routes_as_post()
    {
        var routes = RouteScanner.Scan(attr => attr.Path.StartsWith("/assistant/ai-agent-planner/")).Values;

        Assert.All(routes, route => Assert.Equal("POST", route.Method));
        Assert.Equal(
        [
            "/assistant/ai-agent-planner/agent/ask",
            "/assistant/ai-agent-planner/agent/start",
            "/assistant/ai-agent-planner/plan/get",
            "/assistant/ai-agent-planner/plan/save",
            "/assistant/ai-agent-planner/proposal/ask",
            "/assistant/ai-agent-planner/proposal/start"
        ], routes.Select(route => route.Path).Order());
    }
}
