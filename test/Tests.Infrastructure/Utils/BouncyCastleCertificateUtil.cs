using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading.Tasks;
using Org.BouncyCastle.Asn1;
using Org.BouncyCastle.Asn1.X509;
using Org.BouncyCastle.Crypto;
using Org.BouncyCastle.Crypto.Generators;
using Org.BouncyCastle.Crypto.Operators;
using Org.BouncyCastle.Crypto.Prng;
using Org.BouncyCastle.OpenSsl;
using Org.BouncyCastle.Pkcs;
using Org.BouncyCastle.Security;
using Org.BouncyCastle.X509;
using Org.BouncyCastle.X509.Extension;
using Raven.Client;
using Raven.Client.Documents.Operations;
using Raven.Client.Util;
using Raven.Server.Commercial;
using Raven.Server.Commercial.SetupWizard;
using Raven.Server.Config.Categories;
using Raven.Server.ServerWide;
using Raven.Server.Utils;
using Sparrow.Logging;
using Sparrow.Platform;
using Sparrow.Server.Platform.Posix;
using BigInteger = Org.BouncyCastle.Math.BigInteger;
using OpenFlags = System.Security.Cryptography.X509Certificates.OpenFlags;
using X509Certificate = Org.BouncyCastle.X509.X509Certificate;

namespace Tests.Infrastructure.Utils
{
    public static class BouncyCastleCertificateUtils
    {
        private const int BitsPerByte = 8;

        private static readonly Logger Logger = LoggingSource.Instance.GetLogger("Server", typeof(BouncyCastleCertificateUtils).FullName);

        private static string GenerateCertificateChainDebugLog(X509Chain chain)
        {
            var stringBuilder = new StringBuilder();
            stringBuilder.AppendLine("Certificate Chain (from leaf to CA) (name - pinning hash):");
            foreach (var element in chain.ChainElements)
            {
                var certificate = element.Certificate;
                stringBuilder.AppendLine($"{certificate.GetDisplayName()} - {certificate.GetPublicKeyPinningHash()}");
            }

            return stringBuilder.ToString();
        }

        internal static bool CertHasKnownIssuer(X509Certificate2 userCertificate, X509Certificate2 knownCertificate, SecurityConfiguration securityConfiguration, List<string> explanations = null)
        {
            X509Certificate2 issuerCertificate = null;

            var userChain = new X509Chain();
            // we are not disabling certificate downloads because this method is checking public key pinning hashes
            // in order to do that properly it needs to be able to verify the chain by download the certificates
            // userChain.ChainPolicy.DisableCertificateDownloads = true;

            var knownCertChain = new X509Chain();
            // we are not disabling certificate downloads because this method is checking public key pinning hashes
            // in order to do that properly it needs to be able to verify the chain by download the certificates
            //knownCertChain.ChainPolicy.DisableCertificateDownloads = true;

            explanations?.Add($"Try building client certificate chain - {userCertificate.GetDisplayName()}.");
            try
            {
                userChain.Build(userCertificate);
            }
            catch (Exception e)
            {
                var message = $"Cannot validate new client certificate '{userCertificate.GetDisplayName()} - ({userCertificate.Thumbprint})'," +
                              $" failed to build the chain.";
                explanations?.Add(message);
                if (Logger.IsInfoEnabled) 
                    Logger.Info(message, e);

                return false;
            }

            try
            {
                issuerCertificate = userChain.ChainElements.Count > 1
                    ? userChain.ChainElements[1].Certificate
                    : userChain.ChainElements[0].Certificate;
            }
            catch (Exception e)
            {
                var message = $"Cannot extract pinning hash from the client certificate's issuer '{issuerCertificate?.FriendlyName} {issuerCertificate?.Thumbprint}'.";
                explanations?.Add(message);
                if (Logger.IsInfoEnabled) 
                    Logger.Info(message, e);

                return false;
            }

            explanations?.Add($"Try building know certificate chain - {knownCertificate.GetDisplayName()}.");
            try
            {
                knownCertChain.Build(knownCertificate);
            }
            catch (Exception e)
            {
                var message = $"Cannot validate new client certificate '{userCertificate.GetDisplayName()} {userCertificate.Thumbprint}'." +
                              $" Found a known certificate '{knownCertificate.Thumbprint}' with the same hash but failed to build its chain.";
                explanations?.Add(message);
                if (Logger.IsInfoEnabled) 
                    Logger.Info(message, e);

                return false;
            }

            explanations?.Add("Comparing certificates (leafs):\n" +
                              $"Client certificate - {userCertificate.GetDisplayName()} - {userCertificate.GetPublicKeyPinningHash()}\n" +
                              $"Known certificate - {knownCertificate.GetDisplayName()} - {knownCertificate.GetPublicKeyPinningHash()}");
            // client certificates (leafs) Public Key pinning hashes must match
            if (userCertificate.GetPublicKeyPinningHash() != knownCertificate.GetPublicKeyPinningHash())
            {
                explanations?.Add("Client Certificate Public Key pinning hashes does not match");
                return false;
            }

            // support self-signed certs
            if (knownCertChain.ChainElements.Count == 1 && userChain.ChainElements.Count == 1)
            {
                explanations?.Add("Client certificate and known certificate are self-signed and have matching public key pinning hashes.");
                return true;
            }

            if (explanations != null)
            {
                explanations.Add("Comparing issuers pinning hashes of client certificate and known certificate.");
                explanations.Add($"Client certificate chain info:\n{GenerateCertificateChainDebugLog(userChain)}");
                explanations.Add($"Known certificate chain info:\n{GenerateCertificateChainDebugLog(knownCertChain)}");
            }
            
            // compare issuers pinning hashes starting from top of the chain (CA) since it's least likely to change
            // chain may have additional elements due to cross-signing, that's why we compare every issuer with each other
            for (var i = knownCertChain.ChainElements.Count - 1; i > 0; i--)
            {
                var knownPinningHash = knownCertChain.ChainElements[i].Certificate.GetPublicKeyPinningHash();
                for (int j = userChain.ChainElements.Count - 1; j > 0; j--)
                {
                    if (knownPinningHash == userChain.ChainElements[j].Certificate.GetPublicKeyPinningHash())
                    {
                        explanations?.Add($"Client certificate has issuer with matching public key pinning hash - {userChain.ChainElements[j].Certificate.FriendlyName}");
                        return true;
                    }
                }
            }

            explanations?.Add("None of the issuers Public Key pinning hashes match.");
            return false;
        }

        public class CertificateHolder : IDisposable
        {
            public string ServerCertificateForClients { get; private set; }
            public X509Certificate2 ServerCertificate { get; }
            public X509Certificate2 ClientCertificate { get; } // this is cert with client EKU and server cert key pair
            public SslStreamCertificateContext ServerCertificateContext { get; private set; }
            public readonly AsymmetricKeyEntry PrivateKey;

            private CertificateHolder()
            {
            }

            public CertificateHolder(X509Certificate2 serverCertificate, AsymmetricKeyEntry privateKey)
            {
                ServerCertificate = serverCertificate ?? throw new ArgumentNullException(nameof(serverCertificate));
                PrivateKey = privateKey ?? throw new ArgumentNullException(nameof(privateKey));
                ServerCertificateContext = SslStreamCertificateContext.Create(ServerCertificate, additionalCertificates: null);
                ServerCertificateForClients = Convert.ToBase64String(ServerCertificate.Export(X509ContentType.Cert));

                if (SecretProtection.HasCertificateClientAuthEnhancedKeyUsage(ServerCertificate))
                {
                    ClientCertificate = serverCertificate;
                }
                else
                {
                    var clientCertificate = CreateClientCertificateFromServerCertificate(serverCertificate, out _);
                    ClientCertificate = clientCertificate;
                }
            }

            public void Dispose()
            {
                ServerCertificate?.Dispose();
                ClientCertificate?.Dispose();
            }

            public static CertificateHolder CreateEmpty() => new();
        }

        public static byte[] CreateSelfSignedTestCertificate(string commonNameValue, string issuerName, StringBuilder log = null, bool with2Eku = true)
        {
            // Note this is for tests only!
            CreateCertificateAuthorityCertificate(commonNameValue + " CA", out var ca, out var caSubjectName, log);
            CreateSelfSignedCertificateBasedOnPrivateKey(commonNameValue, caSubjectName, ca, false, false, DateTime.UtcNow.Date.AddMonths(3), out var certBytes, log: log, sans: [commonNameValue, "localhost", $"*.{commonNameValue}"], with2Eku: with2Eku);
            var selfSignedCertificateBasedOnPrivateKey = CertificateLoaderUtil.CreateCertificate(certBytes);
            selfSignedCertificateBasedOnPrivateKey.Verify();

            // We had a problem where we didn't cleanup the user store in Linux (~/.dotnet/corefx/cryptography/x509stores/ca)
            // and it exploded with thousands of certificates. This caused ssl handshakes to fail on that machine, because it would timeout when
            // trying to match one of these certs to validate the chain
            RemoveOldTestCertificatesFromOsStore(commonNameValue);
            return certBytes;
        }

        public static (byte[], byte[]) CreateTwoTestCertificatesWithSameKey(string commonNameValue, string issuerName, StringBuilder log = null)
        {
            CreateCertificateAuthorityCertificate(commonNameValue + " CA", out var ca, out var caSubjectName, log);

            var existingKeyPair = GetRsaKey();
            CreateSelfSignedCertificateBasedOnPrivateKey(commonNameValue, caSubjectName, ca, false, false, DateTime.UtcNow.Date.AddMonths(3), out var certBytes1, existingKeyPair, log);
            var selfSignedCertificateBasedOnPrivateKey1 = CertificateLoaderUtil.CreateCertificate(certBytes1);
            selfSignedCertificateBasedOnPrivateKey1.Verify();

            CreateSelfSignedCertificateBasedOnPrivateKey(commonNameValue, caSubjectName, ca, false, false, DateTime.UtcNow.Date.AddMonths(3), out var certBytes2, existingKeyPair, log);
            var selfSignedCertificateBasedOnPrivateKey2 = CertificateLoaderUtil.CreateCertificate(certBytes2);
            selfSignedCertificateBasedOnPrivateKey2.Verify();

            RemoveOldTestCertificatesFromOsStore(commonNameValue);
            return (certBytes1, certBytes2);
        }

        private static void RemoveOldTestCertificatesFromOsStore(string commonNameValue)
        {
            // We have the same logic in AddCertificateChainToTheUserCertificateAuthorityStoreAndCleanExpiredCerts when the server starts
            // and when we renew a certificate. There we delete certificates only if expired but here in the tests we delete them all and keep
            // just the ones from the last couple days
            var storeName = PlatformDetails.RunningOnMacOsx ? StoreName.My : StoreName.CertificateAuthority;
            using (var userIntermediateStore = new X509Store(storeName, StoreLocation.CurrentUser, OpenFlags.ReadWrite))
            {
                var twoDaysAgo = DateTime.Today.AddDays(-2);
                var existingCerts = userIntermediateStore.Certificates.Find(X509FindType.FindBySubjectName, commonNameValue, false);
                foreach (var c in existingCerts)
                {
                    if (c.NotBefore.ToUniversalTime() > twoDaysAgo)
                        continue;

                    var chain = new X509Chain();
                    chain.ChainPolicy.DisableCertificateDownloads = true;

                    chain.Build(c);

                    foreach (var element in chain.ChainElements)
                    {
                        if (element.Certificate.NotBefore.ToUniversalTime() > twoDaysAgo)
                            continue;
                        try
                        {
                            userIntermediateStore.Remove(element.Certificate);
                        }
                        catch (CryptographicException)
                        {
                            // Access denied?
                        }
                    }
                }
            }
        }

        public static X509Certificate2 CreateSelfSignedClientCertificate(string commonNameValue, X509Certificate2 certificate, AsymmetricKeyParameter privateKey, out byte[] certBytes, DateTime notAfter)
        {
            var serverCertBytes = certificate.Export(X509ContentType.Cert);
            var readCertificate = new X509CertificateParser().ReadCertificate(serverCertBytes);
            CreateSelfSignedCertificateBasedOnPrivateKey(
                commonNameValue,
                readCertificate.SubjectDN,
                (privateKey, readCertificate.GetPublicKey()),
                true,
                false,
                notAfter,
                out certBytes);

            ValidateNoPrivateKeyInServerCert(serverCertBytes);

            // create new pfx store
            Pkcs12Store store = new Pkcs12StoreBuilder().BuildWithoutOracleOids();
            var serverCert = DotNetUtilities.FromX509Certificate(certificate);

            // add client certificate to the store
            store.Load(new MemoryStream(certBytes), Array.Empty<char>());
            // add server certificate to the store
            store.SetCertificateEntry(certificate.GetDisplayName(), new X509CertificateEntry(serverCert));

            // save pfx store to the memory stream
            var memoryStream = new MemoryStream();
            store.Save(memoryStream, Array.Empty<char>(), GetSeededSecureRandom());
            certBytes = memoryStream.ToArray();

            var cert = CertificateLoaderUtil.CreateCertificate(certBytes, flags: CertificateLoaderUtil.FlagsForPersist);
            return cert;
        }

        private static void ValidateNoPrivateKeyInServerCert(byte[] serverCertBytes)
        {
            var collection = new X509Certificate2Collection();
            // without the server private key here
            CertificateLoaderUtil.Import(collection, serverCertBytes);

            if (new X509Certificate2Collection(collection).OfType<X509Certificate2>().FirstOrDefault(x => x.HasPrivateKey) != null)
                throw new InvalidOperationException("After export of CERT, still have private key from signer in certificate, should NEVER happen");
        }

        public static X509Certificate2 CreateSelfSignedExpiredClientCertificate(string commonNameValue, X509Certificate2 serverCertificate, AsymmetricKeyParameter privateKey)
        {
            var readCertificate = new X509CertificateParser().ReadCertificate(serverCertificate.Export(X509ContentType.Cert));

            CreateSelfSignedCertificateBasedOnPrivateKey(
                commonNameValue,
                readCertificate.SubjectDN,
                (privateKey, readCertificate.GetPublicKey()),
                true,
                false,
                DateTime.UtcNow.Date.AddYears(-1),
                out var certBytes);

            return CertificateLoaderUtil.CreateCertificate(certBytes);
        }

        public static void CreateSelfSignedCertificateBasedOnPrivateKey(string commonNameValue,
            X509Name issuerCN,
            (AsymmetricKeyParameter PrivateKey, AsymmetricKeyParameter PublicKey) issuerKeyPair,
            bool isClientCertificate,
            bool isCaCertificate,
            DateTime notAfter,
            out byte[] certBytes,
            AsymmetricCipherKeyPair subjectKeyPair = null,
            StringBuilder log = null,
            IEnumerable<string> sans = null,
            bool with2Eku = false,
            byte[] issuerCertBytes = null)
        {
            log?.AppendLine("CreateSelfSignedCertificateBasedOnPrivateKey:");

            // Generating Random Numbers
            var random = GetSeededSecureRandom();
            ISignatureFactory signatureFactory = new Asn1SignatureFactory("SHA512WITHRSA", issuerKeyPair.PrivateKey, random);

            // The Certificate Generator
            X509V3CertificateGenerator certificateGenerator = new X509V3CertificateGenerator();
            var authorityKeyIdentifier = X509ExtensionUtilities.CreateAuthorityKeyIdentifier(issuerKeyPair.PublicKey);
            certificateGenerator.AddExtension(X509Extensions.AuthorityKeyIdentifier.Id, false, authorityKeyIdentifier);
            certificateGenerator.AddExtension(X509Extensions.KeyUsage.Id, true, new KeyUsage(KeyUsage.DigitalSignature | KeyUsage.KeyEncipherment));
            if (with2Eku)
            {
                certificateGenerator.AddExtension(X509Extensions.ExtendedKeyUsage.Id, true,
                    new ExtendedKeyUsage(KeyPurposeID.id_kp_clientAuth, KeyPurposeID.id_kp_serverAuth));
            }
            else
            {
                certificateGenerator.AddExtension(X509Extensions.ExtendedKeyUsage.Id, true,
                    isClientCertificate ? new ExtendedKeyUsage(KeyPurposeID.id_kp_clientAuth) : new ExtendedKeyUsage(KeyPurposeID.id_kp_serverAuth));
            }

            if (isCaCertificate)
            {
                certificateGenerator.AddExtension(X509Extensions.BasicConstraints.Id, true, new BasicConstraints(0));
                certificateGenerator.AddExtension(X509Extensions.KeyUsage.Id, false,
                    new X509KeyUsage(X509KeyUsage.KeyCertSign | X509KeyUsage.CrlSign));
            }
            
            var names = new List<GeneralName>();
            if (sans != null)
            {
                names.AddRange(sans.Select(san => new GeneralName(GeneralName.DnsName, san)));
            }
            if (names.Count > 0)
            {
                var subjectAlternativeNames = new GeneralNames(names.ToArray());
                certificateGenerator.AddExtension(
                    X509Extensions.SubjectAlternativeName.Id,
                    false,
                    subjectAlternativeNames);
            }
            
            if (issuerCertBytes is { Length: > 0 })
            {
                certificateGenerator.AddExtension(
                    new DerObjectIdentifier(Constants.Certificates.ServerCertExtensionOid),
                    false,
                    new DerOctetString(issuerCertBytes));
            }

            // Serial Number
            var serialNumberBytes = new byte[20];
            random.NextBytes(serialNumberBytes);
            var serialNumber = new BigInteger(serialNumberBytes).Abs();
            certificateGenerator.SetSerialNumber(serialNumber);
            log?.AppendLine($"serialNumber = {serialNumber}");

            // Issuer and Subject Name

            X509Name subjectDN = new X509Name("CN=" + commonNameValue);
            certificateGenerator.SetIssuerDN(issuerCN);
            certificateGenerator.SetSubjectDN(subjectDN);
            log?.AppendLine($"issuerDN = {issuerCN}");
            log?.AppendLine($"subjectDN = {subjectDN}");

            // Valid For
            DateTime notBefore = DateTime.UtcNow.Date.AddDays(-7);

            certificateGenerator.SetNotBefore(notBefore);
            certificateGenerator.SetNotAfter(notAfter.ToUniversalTime());
            log?.AppendLine($"notBefore = {notBefore}");
            log?.AppendLine($"notAfter = {notAfter}");

            if (subjectKeyPair == null)
                subjectKeyPair = GetRsaKey();

            certificateGenerator.SetPublicKey(subjectKeyPair.Public);

            X509Certificate certificate = certificateGenerator.Generate(signatureFactory);
            var store = new Pkcs12StoreBuilder().BuildWithoutOracleOids();
            var certificateEntry = new X509CertificateEntry(certificate);
            var keyEntry = new AsymmetricKeyEntry(subjectKeyPair.Private);

            log?.AppendLine($"certificateEntry.Certificate = {certificateEntry.Certificate}");

            store.SetCertificateEntry(commonNameValue, certificateEntry);
            store.SetKeyEntry(commonNameValue, keyEntry, new[] { certificateEntry });
            var stream = new MemoryStream();
            store.Save(stream, new char[0], random);

            certBytes = stream.ToArray();

            log?.AppendLine($"certBytes.Length = {certBytes.Length}");
            log?.AppendLine($"cert in base64 = {Convert.ToBase64String(certBytes)}");
        }

        public static X509Certificate2 CreateCertificateAuthorityCertificate(string commonNameValue,
            out (AsymmetricKeyParameter PrivateKey, AsymmetricKeyParameter PublicKey) ca,
            out X509Name name, StringBuilder log = null)
        {
            log?.AppendLine("CreateCertificateAuthorityCertificate:");
            var random = GetSeededSecureRandom();

            // The Certificate Generator
            X509V3CertificateGenerator certificateGenerator = new X509V3CertificateGenerator();

            // Serial Number
            BigInteger serialNumber = new BigInteger(20 * BitsPerByte, random);
            log?.AppendLine($"serialNumber = {serialNumber}");
            certificateGenerator.SetSerialNumber(serialNumber);

            // Issuer and Subject Name
            X509Name subjectDN = new X509Name("CN=" + commonNameValue);
            X509Name issuerDN = subjectDN;
            certificateGenerator.SetIssuerDN(issuerDN);
            certificateGenerator.SetSubjectDN(subjectDN);
            log?.AppendLine($"issuerDN = {issuerDN}");
            log?.AppendLine($"subjectDN = {subjectDN}");

            certificateGenerator.AddExtension(
                X509Extensions.BasicConstraints.Id, true, new BasicConstraints(true));
            certificateGenerator.AddExtension(X509Extensions.KeyUsage.Id, true,
                new KeyUsage(KeyUsage.DigitalSignature | KeyUsage.CrlSign | KeyUsage.KeyCertSign));
            certificateGenerator.AddExtension(X509Extensions.ExtendedKeyUsage.Id, true,
                new ExtendedKeyUsage(KeyPurposeID.id_kp_serverAuth, KeyPurposeID.id_kp_clientAuth));

            // Valid For
            DateTime notBefore = DateTime.UtcNow.Date.AddDays(-7);
            DateTime notAfter = notBefore.AddYears(2);
            certificateGenerator.SetNotBefore(notBefore);
            certificateGenerator.SetNotAfter(notAfter);
            log?.AppendLine($"notBefore = {notBefore}");
            log?.AppendLine($"notAfter = {notAfter}");

            var subjectKeyPair = new AsymmetricCipherKeyPair(
                PublicKeyFactory.CreateKey(caKeyPair.Value.Public),
                PrivateKeyFactory.CreateKey(caKeyPair.Value.Private)
                );

            certificateGenerator.SetPublicKey(subjectKeyPair.Public);

            // Generating the Certificate
            var issuerKeyPair = subjectKeyPair;
            ISignatureFactory signatureFactory = new Asn1SignatureFactory("SHA512WITHRSA", issuerKeyPair.Private, random);

            var authorityKeyIdentifier =
                X509ExtensionUtilities.CreateAuthorityKeyIdentifier(
                    issuerKeyPair.Public,
                    new GeneralNames(new GeneralName(issuerDN)),
                    serialNumber);
            certificateGenerator.AddExtension(
                X509Extensions.AuthorityKeyIdentifier.Id, false, authorityKeyIdentifier);

            var subjectKeyIdentifier =
                X509ExtensionUtilities.CreateSubjectKeyIdentifier(
                    SubjectPublicKeyInfoFactory.CreateSubjectPublicKeyInfo(subjectKeyPair.Public));
            certificateGenerator.AddExtension(
                X509Extensions.SubjectKeyIdentifier.Id, false, subjectKeyIdentifier);

            // selfsign certificate
            var certificate = certificateGenerator.Generate(signatureFactory);

            ca = (issuerKeyPair.Private, issuerKeyPair.Public);
            name = certificate.SubjectDN;

            var store = new Pkcs12StoreBuilder().BuildWithoutOracleOids();
            string friendlyName = certificate.SubjectDN.ToString();
            var certificateEntry = new X509CertificateEntry(certificate);
            var keyEntry = new AsymmetricKeyEntry(subjectKeyPair.Private);

            log?.AppendLine($"certificateEntry.Certificate = {certificateEntry.Certificate}");

            store.SetCertificateEntry(friendlyName, certificateEntry);
            store.SetKeyEntry(friendlyName, keyEntry, new[] { certificateEntry });
            var stream = new MemoryStream();
            store.Save(stream, Array.Empty<char>(), random);

#pragma warning disable SYSLIB0057
            return new X509Certificate2(stream.ToArray());
#pragma warning restore SYSLIB0057
        }

        public static X509Certificate2 CreateClientCertificateFromServerCertificate(X509Certificate2 serverCertificate, out byte[] clientCertBytes)
        {
            var rsaPrivateKey = serverCertificate.GetExportableRsaPrivateKey();
            AsymmetricCipherKeyPair kp = DotNetUtilities.GetRsaKeyPair(rsaPrivateKey);

            var subjectName = serverCertificate.GetDisplayName();
            var serverCertBytes = serverCertificate.Export(X509ContentType.Cert);
            var readCertificate = new X509CertificateParser().ReadCertificate(serverCertBytes);
            CreateSelfSignedCertificateBasedOnPrivateKey(
                $"{subjectName.Replace("CN=", "")}-server-communication",
                readCertificate.SubjectDN,
                (kp.Private, kp.Public),
                true,
                false,
                serverCertificate.NotAfter,
                out clientCertBytes,
                new AsymmetricCipherKeyPair(readCertificate.GetPublicKey(),kp.Private),
                issuerCertBytes: serverCertBytes);
            
            var clientCertificate = CertificateLoaderUtil.CreateCertificate(clientCertBytes, null, CertificateLoaderUtil.FlagsForPersist);
            return clientCertificate;
        }
        
        public static X509Certificate2 ExtractServerCertificateFromExtension(X509Certificate2 clientCert)
        {
            // The OID used for the server certificate extension
            const string serverCertExtensionOid = Constants.Certificates.ServerCertExtensionOid;
    
            // Look for our custom extension
            foreach (var extension in clientCert.Extensions)
            {
                if (extension.Oid.Value == serverCertExtensionOid)
                {
                    // The raw data is a DER encoded octet string containing the certificate
                    var octetString = Org.BouncyCastle.Asn1.Asn1OctetString.GetInstance(extension.RawData);
            
                    // Create a certificate from the raw data
                    var rawData = octetString.GetOctets();
                    ValidateNoPrivateKeyInServerCert(rawData);
                    var certificateFromExtension = CertificateLoaderUtil.CreateCertificate(rawData);
                    return certificateFromExtension;
                }
            }
    
            return null; // No server certificate found
        }


        // generating this can take a while, so we cache that at the process level, to significantly speed up the tests

        private static Lazy<(byte[] Private, byte[] Public)>
            caKeyPair = new Lazy<(byte[] Private, byte[] Public)>(GenerateKey);

        private static (byte[] Private, byte[] Public) GenerateKey()
        {
            AsymmetricCipherKeyPair kp = GetRsaKey();

            var privateKeyInfo = PrivateKeyInfoFactory.CreatePrivateKeyInfo(kp.Private);
            var publicKeyInfo = SubjectPublicKeyInfoFactory.CreateSubjectPublicKeyInfo(kp.Public);

            return (privateKeyInfo.ToAsn1Object().GetDerEncoded(), publicKeyInfo.ToAsn1Object().GetDerEncoded());
        }

        private static AsymmetricCipherKeyPair GetRsaKey()
        {
            var keyGenerationParameters = new KeyGenerationParameters(GetSeededSecureRandom(), 4096);
            var keyPairGenerator = new RsaKeyPairGenerator();
            keyPairGenerator.Init(keyGenerationParameters);
            var kp = keyPairGenerator.GenerateKeyPair();
            return kp;
        }

        public static SecureRandom GetSeededSecureRandom()
        {
            return new SecureRandom(new CryptoApiRandomGenerator());
        }

        public static string GetServerUrlFromCertificate(X509Certificate2 cert, SetupInfo setupInfo, string nodeTag, int port, int tcpPort, out string publicTcpUrl, out string domain)
        {
            publicTcpUrl = null;
            var node = setupInfo.NodeSetupInfos[nodeTag];

            var subjectAlternativeNames = GetCertificateAlternativeNames(cert).ToList();
            var subject = subjectAlternativeNames.FirstOrDefault();
            
            // fallback to common name
            if (string.IsNullOrEmpty(subject))
                subject = cert.GetNameInfo(X509NameType.SimpleName, false);
            Debug.Assert(string.IsNullOrEmpty(subject) == false, nameof(subject) + " is null or empty");
            if (subject[0] == '*')
            {
                var parts = subject.Split("*.");
                if (parts.Length != 2)
                    throw new FormatException($"{subject} is not a valid wildcard name for a certificate.");

                domain = parts[1];

                publicTcpUrl = node.ExternalTcpPort != Constants.Network.ZeroValue
                    ? $"tcp://{nodeTag.ToLower()}.{domain}:{node.ExternalTcpPort}"
                    : $"tcp://{nodeTag.ToLower()}.{domain}:{tcpPort}";

                if (setupInfo.NodeSetupInfos[nodeTag].ExternalPort != Constants.Network.ZeroValue)
                    return $"https://{nodeTag.ToLower()}.{domain}:{node.ExternalPort}";

                return port == Constants.Network.DefaultSecuredRavenDbHttpPort
                    ? $"https://{nodeTag.ToLower()}.{domain}"
                    : $"https://{nodeTag.ToLower()}.{domain}:{port}";
            }

            domain = subject; //default for one node case

            foreach (var value in subjectAlternativeNames)
            {
                if (value.StartsWith(nodeTag + ".", StringComparison.OrdinalIgnoreCase) == false)
                    continue;

                domain = value;
                break;
            }

            var url = $"https://{domain}";

            if (node.ExternalPort != Constants.Network.ZeroValue)
                url += ":" + node.ExternalPort;
            else if (port != Constants.Network.DefaultSecuredRavenDbHttpPort)
                url += ":" + port;

            publicTcpUrl = node.ExternalTcpPort != Constants.Network.ZeroValue
                ? $"tcp://{domain}:{node.ExternalTcpPort}"
                : $"tcp://{domain}:{tcpPort}";

            node.PublicServerUrl = url;
            node.PublicTcpServerUrl = publicTcpUrl;

            return url;
        }

        public static IEnumerable<string> GetCertificateAlternativeNames(X509Certificate2 cert)
        {
            // If we have alternative names, find the appropriate url using the node tag
            var sanNames = cert.Extensions["2.5.29.17"];

            if (sanNames == null)
                yield break;

            var generalNames = GeneralNames.GetInstance(Asn1Object.FromByteArray(sanNames.RawData));

            foreach (var certHost in generalNames.GetNames())
            {
                yield return certHost.Name.ToString();
            }
        }

        public static void RegisterClientCertInOs(Action<IOperationProgress> onProgress, SetupProgressAndResult progress, X509Certificate2 clientCert)
        {
            using (var userPersonalStore = new X509Store(StoreName.My, StoreLocation.CurrentUser, OpenFlags.ReadWrite))
            {
                try
                {
                    userPersonalStore.Add(clientCert);
                    progress.AddInfo($"Successfully registered the admin client certificate in the OS Personal CurrentUser Store '{userPersonalStore.Name}'.");
                    onProgress(progress);
                }
                catch (Exception e)
                {
                    if (Logger.IsInfoEnabled)
                        Logger.Info($"Failed to register client certificate in the current user personal store '{userPersonalStore.Name}'.", e);
                }
            }
        }

        public static async Task<X509Certificate2> CompleteAuthorizationAndGetCertificate(CompleteAuthorizationAndGetCertificateParameters parameters, string acmeProfile)
        {
            if (parameters.ChallengeResult.Challange == null && parameters.ChallengeResult.Cache != null)
            {
                return BuildNewPfx(parameters.SetupInfo, parameters.ChallengeResult.Cache.Certificate, parameters.ChallengeResult.Cache.PrivateKey);
            }

            try
            {
                await parameters.Client.CompleteChallenges(parameters.Token);
            }
            catch (Exception e)
            {
                throw new InvalidOperationException("Failed to Complete Let's Encrypt challenge(s).", e);
            }

            parameters.OnValidationSuccessful();

            (X509Certificate2 Cert, RSA PrivateKey) result;
            try
            {
                result = await parameters.Client.GetCertificate(parameters.ExistingPrivateKey, acmeProfile, parameters.Token);
            }
            catch (Exception e)
            {
                throw new InvalidOperationException("Failed to acquire certificate from Let's Encrypt.", e);
            }

            try
            {
                return BuildNewPfx(parameters.SetupInfo, result.Cert, result.PrivateKey);
            }
            catch (Exception e)
            {
                throw new InvalidOperationException("Failed to build certificate from Let's Encrypt.", e);
            }
        }

        private static X509Certificate2 BuildNewPfx(SetupInfo setupInfo, X509Certificate2 certificate, RSA privateKey)
        {
            var certWithKey = certificate.CopyWithPrivateKey(privateKey);

            Pkcs12Store store = new Pkcs12StoreBuilder().BuildWithoutOracleOids();

            var chain = new X509Chain();
            chain.ChainPolicy.DisableCertificateDownloads = true;

            chain.Build(certificate);

            foreach (var item in chain.ChainElements)
            {
                var x509Certificate = DotNetUtilities.FromX509Certificate(item.Certificate);

                if (item.Certificate.Thumbprint == certificate.Thumbprint)
                {
                    var key = new AsymmetricKeyEntry(DotNetUtilities.GetKeyPair(certWithKey.GetRSAPrivateKey()).Private);
                    store.SetKeyEntry(x509Certificate.SubjectDN.ToString(), key, new[] { new X509CertificateEntry(x509Certificate) });
                    continue;
                }

                store.SetCertificateEntry(item.Certificate.Subject, new X509CertificateEntry(x509Certificate));
            }

            var memoryStream = new MemoryStream();
            store.Save(memoryStream, Array.Empty<char>(), new SecureRandom(new CryptoApiRandomGenerator()));
            var certBytes = memoryStream.ToArray();

            Debug.Assert(certBytes != null);
            setupInfo.Certificate = Convert.ToBase64String(certBytes);

            return CertificateLoaderUtil.CreateCertificate(certBytes, flags: CertificateLoaderUtil.FlagsForExport);
        }

        public static string GetBasicCertificateInfo(this X509Certificate2 certificate)
        {
            return $"Thumbprint: {certificate.Thumbprint}, Subject: {certificate.Subject}, Raven Display Name: {certificate.GetDisplayName()}";
        }

        public static string GetDisplayName(this X509Certificate2 certificate)
        {
            if (certificate == null)
                return "(null)";
            
            if (string.IsNullOrEmpty(certificate.Subject) == false)
                return certificate.Subject;
            
            if (string.IsNullOrEmpty(certificate.FriendlyName) == false)
                return certificate.FriendlyName;
            
            var dnsNames = GetCertificateAlternativeNames(certificate).ToList();
            if (dnsNames.Any())
                return string.Join(',', dnsNames);

            return string.Empty;
        }

        public static async Task WriteCertificateAsPemToZipArchiveAsync(string name, byte[] rawBytes, string exportPassword, ZipArchive archive)
        {
            var a = new Pkcs12StoreBuilder().BuildWithoutOracleOids();
            a.Load(new MemoryStream(rawBytes), Array.Empty<char>());

            X509CertificateEntry entry = null;
            AsymmetricKeyEntry key = null;
            foreach (var alias in a.Aliases)
            {
                var aliasKey = a.GetKey(alias.ToString());
                if (aliasKey != null)
                {
                    entry = a.GetCertificate(alias.ToString());
                    key = aliasKey;
                    break;
                }
            }

            if (entry == null)
            {
                throw new InvalidOperationException("Could not find private key.");
            }

            var zipEntryCrt = archive.CreateEntry(name + ".crt");
            zipEntryCrt.ExternalAttributes = ((int)(FilePermissions.S_IRUSR | FilePermissions.S_IWUSR)) << 16;

            await using (var stream = zipEntryCrt.Open())
            await using (var writer = new StreamWriter(stream))
            {
                var pw = new PemWriter(writer);
                pw.WriteObject(entry.Certificate);
            }

            var zipEntryKey = archive.CreateEntry(name + ".key");
            zipEntryKey.ExternalAttributes = ((int)(FilePermissions.S_IRUSR | FilePermissions.S_IWUSR)) << 16;

            await using (var stream = zipEntryKey.Open())
            await using (var writer = new StreamWriter(stream))
            {
                var pw = new PemWriter(writer);

                object privateKey;
                if (exportPassword != null)
                {
                    privateKey = new MiscPemGenerator(
                            key.Key,
                            "DES-EDE3-CBC",
                            exportPassword.ToCharArray(),
                            GetSeededSecureRandom())
                        .Generate();
                }
                else
                {
                    privateKey = key.Key;
                }

                pw.WriteObject(privateKey);

                await writer.FlushAsync();
            }
        }
    }
    
    public static class CertificateExtensions
    {
        public static Pkcs12Store BuildWithoutOracleOids(this Pkcs12StoreBuilder builder)
        {
            return builder.SetEnableOracleTrustedKeyUsage(false).Build();
        }
    }
}
