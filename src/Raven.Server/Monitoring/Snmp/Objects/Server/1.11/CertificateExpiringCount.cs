using System;
using System.Collections.Generic;
using System.Linq;
using Lextm.SharpSnmpLib;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Server.Monitoring.OpenTelemetry;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Monitoring.Snmp.Objects.Server
{
    public sealed class CertificateExpiringCount : ScalarObjectBase<Integer32>, IMetricInstrument<int>
    {
        private readonly ServerStore _store;

        public CertificateExpiringCount(ServerStore store)
            : base(SnmpOids.Server.CertificateExpiringCount)
        {
            _store = store;
        }

        private int Value => GetExpiringCertificateNames(_store).Count();

        protected override Integer32 GetData()
        {
            return new Integer32(Value);
        }

        public static IEnumerable<string> GetExpiringCertificateNames(ServerStore store)
        {
            var now = store.Server.Time.GetUtcNow();
            var expiringThreshold = store.Server.Configuration.Security.CertificateExpiringThreshold.AsTimeSpan;

            // the latest expiration goes first, so an alert can take the first name as the certificate that has just started expiring
            foreach (var (name, notAfter) in GetAllCertificateExpirationDates(store).OrderByDescending(x => x.NotAfter))
            {
                if (now > notAfter)
                    continue; // we do not want to include already expired certificates

                if (now > notAfter.Subtract(expiringThreshold))
                    yield return name;
            }
        }

        public static IEnumerable<(string Name, DateTime NotAfter)> GetAllCertificateExpirationDates(ServerStore store)
        {
            using (store.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
            {

                foreach (var (_, json) in ClusterStateMachine.GetAllCertificatesFromCluster(context, 0, int.MaxValue))
                {
                    json.TryGet(nameof(CertificateDefinition.Name), out string name);

                    if (json.TryGet(nameof(CertificateDefinition.NotAfter), out DateTime notAfter))
                        yield return (name, notAfter);
                }
            }
        }

        public int GetCurrentMeasurement() => Value;
    }
}
