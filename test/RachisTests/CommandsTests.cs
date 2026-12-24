using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.ServerWide;
using Raven.Client.Util;
using Raven.Server.Rachis;
using Raven.Server.ServerWide.Context;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace RachisTests
{
    public class CommandsTests : RachisConsensusTestBase
    {
        public CommandsTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Command_sent_twice_should_not_throw_timeout_error()
        {
            var leader = await CreateNetworkAndGetLeader(3);
            var nonLeader = GetRandomFollower();
            long lastIndex;
            using (leader.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            {
                var guid = RaftIdGenerator.NewId();
                var cmd = new TestCommandWithRaftId("test", guid)
                {
                    RaftCommandIndex = 322
                };

                var cloned = new TestCommandWithRaftId("test", guid)
                {
                    RaftCommandIndex = 322
                };

                var t = leader.SendToLeaderAsync(cmd);
                await leader.SendToLeaderAsync(cloned);

                // this should not throw timeout exception.
                var exception = await Record.ExceptionAsync(async () => await t);
                Assert.Null(exception);

                using (context.OpenReadTransaction())
                    lastIndex = leader.GetLastEntryIndex(context);
            }
            var waitForAllCommits = nonLeader.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, lastIndex);
            Assert.True(await waitForAllCommits.WaitWithoutExceptionAsync(LongWaitTime), "didn't commit in time");
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task When_command_committed_CompletionTaskSource_is_notified()
        {
            const int commandCount = 10;
            const int clusterSize = 3;
            var leader = await CreateNetworkAndGetLeader(clusterSize);
            var nonLeader = GetRandomFollower();
            var tasks = new List<Task>();
            long lastIndex;

            using (leader.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            {
                for (var i = 0; i < commandCount; i++)
                {
                    tasks.Add(leader.SendToLeaderAsync(new TestCommand { Name = "test", Value = i }));
                }
                using (context.OpenReadTransaction())
                    lastIndex = leader.GetLastEntryIndex(context);
            }
            var waitForAllCommits = nonLeader.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, lastIndex);

            Assert.True(await Task.WhenAny(waitForAllCommits, Task.Delay(LongWaitTime)) == waitForAllCommits, "didn't commit in time");
            var waitForNotificationsOnTasks = Task.WhenAll(tasks);
            Assert.True(await Task.WhenAny(waitForNotificationsOnTasks, Task.Delay(LongWaitTime)) == waitForNotificationsOnTasks, "Some commands didn't complete");
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public async Task Command_appended_while_leader_is_being_disposed_should_not_wait_forever()
        {
            var node = await CreateNetworkAndGetLeader(3);
            var leader = node.CurrentLeader;

            using var lockTaken = new ManualResetEventSlim();
            using var releaseLock = new ManualResetEventSlim();

            // Leader.Dispose starts only after it gets this lock, the same way it waits for RefreshAmbassadors
            var holdDispose = Task.Factory.StartNew(() =>
            {
                lock (leader)
                {
                    lockTaken.Set();
                    releaseLock.Wait(LongWaitTime);
                }
            }, TaskCreationOptions.LongRunning);
            Assert.True(lockTaken.Wait(LongWaitTime));

            // the leader loses the majority of the cluster and becomes a candidate, its term stays the same
            var term = node.CurrentTerm;
            DisconnectBiDirectionalFromNode(node);
            Assert.True(await node.WaitForState(RachisState.Candidate, CancellationToken.None).WaitWithoutExceptionAsync(LongWaitTime));
            Assert.Equal(term, node.CurrentTerm);
            Assert.True(leader.Running);

            var disposedInTheMiddle = false;
            node.ForTestingPurposesOnly().ModifyTermBeforeRachisMergedCommandInsertToLeaderLog = (_, currentTerm) =>
            {
                // the command already saw that the leader is running, but it is not in the list of the waiting commands yet
                releaseLock.Set();

                // Dispose cancels this task right before it goes over the waiting commands
                disposedInTheMiddle = SpinWait.SpinUntil(() => leader.WaitForNewEntries().IsCanceled, LongWaitTime);
                Thread.Sleep(100);
                return currentTerm;
            };

            // cluster transactions wait with an infinite timeout too
            var command = leader.PutAsync(new TestCommand { Name = "test", Value = 1 }, Timeout.InfiniteTimeSpan);

            var completed = await Task.WhenAny(command, Task.Delay(LongWaitTime)) == command;
            Assert.True(disposedInTheMiddle, "The leader wasn't disposed while the command was appended");
            Assert.True(completed, "The command is still waiting, although its leader is disposed");
            await Assert.ThrowsAsync<NotLeadingException>(() => command);
            await holdDispose;
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task Command_not_committed_after_timeout_CompletionTaskSource_is_notified()
        {
            const int commandCount = 3;
            const int clusterSize = 3;
            var leader = await CreateNetworkAndGetLeader(clusterSize);
            var nonLeader = GetRandomFollower();
            var tasks = new List<Task>();
            long lastIndex;

            using (leader.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            {
                for (var i = 0; i < commandCount; i++)
                {
                    tasks.Add(leader.SendToLeaderAsync(new TestCommand { Name = "test", Value = i }));
                }
                using (context.OpenReadTransaction())
                    lastIndex = leader.GetLastEntryIndex(context);
            }
            var waitForAllCommits = nonLeader.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, lastIndex);
            Assert.True(await waitForAllCommits.WaitWithoutExceptionAsync(LongWaitTime), "didn't commit in time");

            Assert.True(await Task.WhenAll(tasks).WaitWithoutExceptionAsync(TimeSpan.FromSeconds(15)), $"Some commands didn't complete");
            DisconnectFromNode(leader);
            
            try
            {
                var task = leader.CurrentLeader.PutAsync(new TestCommand { Name = "test", Value = commandCount },
                    TimeSpan.FromMilliseconds(leader.ElectionTimeout.TotalMilliseconds * 10));
                await task;
                Assert.Fail("We should have gotten an error");
            }
            // expecting either one of those
            catch (TimeoutException)
            {
            }
            catch (NotLeadingException)
            {
            }
        }
    }
}
