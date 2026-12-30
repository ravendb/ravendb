using System.Text;
using Lextm.SharpSnmpLib;
using Raven.Server.ServerWide;

namespace Raven.Server.Monitoring.Snmp.Objects.Server
{
    public sealed class CertificateExpiringNames : ScalarObjectBase<OctetString>
    {
        private readonly ServerStore _store;

        public CertificateExpiringNames(ServerStore store)
            : base(SnmpOids.Server.CertificateExpiringNames)
        {
            _store = store;
        }

        protected override OctetString GetData()
        {
            return new OctetString(string.Join(";", CertificateExpiringCount.GetExpiringCertificateNames(_store)), Encoding.UTF8);
        }
    }
}
