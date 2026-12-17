using System;
using System.Collections.Generic;
using System.Globalization;
using FastTests;
using Raven.Server.Documents.CdcSink;
using Raven.Server.Documents.CdcSink.Schema;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle reader logic that can be tested without an Oracle server.
    /// </summary>
    public class CdcSinkOracleReaderTests : NoDisposalNeeded
    {
        private static readonly DateTime Noon = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

        public CdcSinkOracleReaderTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// The next read starts from the newest starting point taken at least 10 seconds before the read began, because a newer
        /// one may be past a commit LGWR has not written to the redo log yet. Newer ones stay queued for a later read.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks)]
        public void StartingPoint_MovesToTheLatestOneTakenTenSecondsBeforeTheReadBegan()
        {
            var startingPoints = new Queue<(DateTime TakenAt, long Scn)>();
            startingPoints.Enqueue((Noon, 100));
            startingPoints.Enqueue((Noon.AddSeconds(1), 110));
            startingPoints.Enqueue((Noon.AddSeconds(2), 120));

            long next = OracleCdcSinkProcess.NextStartingPoint(startingPoints, readStartedAt: Noon.AddSeconds(11), readFrom: 90);

            Assert.Equal(110, next);
            Assert.Equal(120, Assert.Single(startingPoints).Scn);
        }

        /// <summary>
        /// The lag is measured from when the read began, so a long read, such as one catching up after a pause, does not use a
        /// starting point taken just before it, however late it ends.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks)]
        public void StartingPoint_TakenJustBeforeTheRead_IsNotUsedByIt()
        {
            var startingPoints = new Queue<(DateTime TakenAt, long Scn)>();
            startingPoints.Enqueue((Noon, 500));

            long next = OracleCdcSinkProcess.NextStartingPoint(startingPoints, readStartedAt: Noon.AddMilliseconds(50), readFrom: 400);

            Assert.Equal(400, next);
            Assert.Single(startingPoints);
        }

        /// <summary>
        /// A starting point can be older than the SCN we already read from, when an open transaction began before it, but the
        /// reads never move back.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks)]
        public void StartingPoint_NeverMovesBack()
        {
            var startingPoints = new Queue<(DateTime TakenAt, long Scn)>();
            startingPoints.Enqueue((Noon, 300));

            long next = OracleCdcSinkProcess.NextStartingPoint(startingPoints, readStartedAt: Noon.AddSeconds(30), readFrom: 400);

            Assert.Equal(400, next);
            Assert.Empty(startingPoints);
        }

        /// <summary>
        /// A number that fits in a decimal is kept exactly, even with 29 digits, and a longer one such as 1/3 is rounded to 28.
        /// The input is MINE_VALUE's text, and the initial load goes through the same conversion.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("12345678901234567890123456789", "12345678901234567890123456789")]
        [InlineData("-12345678901234567890123456789", "-12345678901234567890123456789")]
        [InlineData("79228162514264337593543950335", "79228162514264337593543950335")]
        [InlineData("12345678901234567890.123456789", "12345678901234567890.123456789")]
        [InlineData(".3333333333333333333333333333333333333333", "0.3333333333333333333333333333")]
        [InlineData(".6666666666666666666666666666666666666667", "0.6666666666666666666666666667")]
        public void Number_IsKeptWhenDecimalCanHoldIt_OtherwiseRoundedTo28Digits(string minedText, string expected)
        {
            decimal value = OracleCdcSinkProcess.ToDecimal(OracleCdcSinkProcess.ParseOracleNumber(minedText), "N");

            Assert.Equal(decimal.Parse(expected, CultureInfo.InvariantCulture), value);
        }

        /// <summary>
        /// Text a VARCHAR2 column held before a NUMBER column replaced it. The re-read with the log's definitions parses it as a
        /// number, and it must be refused, not read as another number.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("1 000")]
        [InlineData("1,5")]
        [InlineData("1-2")]
        [InlineData("1.2.3")]
        [InlineData("-")]
        [InlineData(".")]
        [InlineData("n/a")]
        public void Number_TextThatIsNotANumber_IsRefused(string text)
        {
            FormatException e = Assert.Throws<FormatException>(() => OracleCdcSinkProcess.ParseOracleNumber(text));

            Assert.Contains($"'{text}'", e.Message);
        }

        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("79228162514264337593543950336")]
        [InlineData("1000000000000000000000000000000")]
        public void Number_TooBigForDecimal_StopsWithAnErrorNamingTheColumn(string minedText)
        {
            OverflowException e = Assert.Throws<OverflowException>(() => OracleCdcSinkProcess.ToDecimal(OracleCdcSinkProcess.ParseOracleNumber(minedText), "TOTAL"));

            Assert.Contains("'TOTAL'", e.Message);
        }

        /// <summary>
        /// Discovery offers a column for CDC only when the reader can decode its type from the redo log. The type names are as
        /// in ALL_TAB_COLUMNS.DATA_TYPE, where a TIMESTAMP or INTERVAL carries its precision.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("NUMBER", true)]
        [InlineData("FLOAT", true)]
        [InlineData("BINARY_FLOAT", true)]
        [InlineData("BINARY_DOUBLE", true)]
        [InlineData("DATE", true)]
        [InlineData("TIMESTAMP(6)", true)]
        [InlineData("TIMESTAMP(9) WITH TIME ZONE", true)]
        [InlineData("TIMESTAMP(6) WITH LOCAL TIME ZONE", true)]
        [InlineData("INTERVAL DAY(2) TO SECOND(6)", true)]
        [InlineData("INTERVAL YEAR(2) TO MONTH", true)]
        [InlineData("CHAR", true)]
        [InlineData("NCHAR", true)]
        [InlineData("VARCHAR2", true)]
        [InlineData("NVARCHAR2", true)]
        [InlineData("RAW", true)]
        [InlineData("CLOB", true)]
        [InlineData("NCLOB", true)]
        [InlineData("BLOB", true)]
        [InlineData("LONG", false)]
        [InlineData("LONG RAW", false)]
        [InlineData("ROWID", false)]
        [InlineData("UROWID", false)]
        [InlineData("BFILE", false)]
        [InlineData("XMLTYPE", false)]
        [InlineData("JSON", false)]
        [InlineData("BOOLEAN", false)]
        [InlineData("VECTOR", false)]
        [InlineData("SDO_GEOMETRY", false)]
        // a user-defined type whose name starts like a built-in one
        [InlineData("TIMESTAMP_RANGE", false)]
        public void Discovery_OffersForCdcOnlyTheTypesTheReaderTakesFromTheLog(string catalogType, bool expected)
        {
            Assert.Equal(expected, OracleCdcSinkSchemaDiscovery.CanBeReadFromLog(catalogType));
        }

        /// <summary>
        /// LogMiner returns NCHAR, NVARCHAR2 and NCLOB values in the database character set, so on a database that is not
        /// Unicode a character that set does not have comes back as a replacement character. Such a column is not offered there.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("NVARCHAR2", "WE8MSWIN1252", true)]
        [InlineData("NCHAR", "WE8MSWIN1252", true)]
        [InlineData("NCLOB", "WE8MSWIN1252", true)]
        [InlineData("NVARCHAR2", "AL32UTF8", false)]
        [InlineData("NCHAR", "AL32UTF8", false)]
        [InlineData("NCLOB", "AL32UTF8", false)]
        [InlineData("NVARCHAR2", "UTF8", false)]
        [InlineData("VARCHAR2", "WE8MSWIN1252", false)]
        [InlineData("CHAR", "WE8MSWIN1252", false)]
        [InlineData("CLOB", "WE8MSWIN1252", false)]
        public void NationalTextIsLostInTheLogOnlyOnADatabaseThatIsNotUnicode(string catalogType, string databaseCharacterSet, bool expected)
        {
            Assert.Equal(expected, OracleCdcSinkSchemaDiscovery.LosesNationalTextInTheLog(catalogType, databaseCharacterSet));
        }

        /// <summary>
        /// With MAX_STRING_SIZE = EXTENDED a column can be declared longer than what LogMiner's MINE_VALUE returns, and it then
        /// gives bytes of a LOB locator instead of the value, so such a column is not offered.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("VARCHAR2", 4000, false)]
        [InlineData("VARCHAR2", 4001, true)]
        [InlineData("VARCHAR2", 32767, true)]
        [InlineData("NVARCHAR2", 4000, false)]
        [InlineData("NVARCHAR2", 6000, true)]
        [InlineData("RAW", 2000, false)]
        [InlineData("RAW", 2001, true)]
        [InlineData("CLOB", 4000, false)]
        [InlineData("CHAR", 2000, false)]
        public void AColumnDeclaredLongerThanLogMinerReturnsIsNotOffered(string catalogType, long dataLength, bool expected)
        {
            Assert.Equal(expected, OracleCdcSinkSchemaDiscovery.IsTooLongForMineValue(catalogType, dataLength));
        }

        /// <summary>V$DATABASE shows minimal supplemental logging as IMPLICIT once all-column logging is on.</summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("ARCHIVELOG", "YES", "YES")]
        [InlineData("ARCHIVELOG", "IMPLICIT", "YES")]
        public void LogSettings_ArchivedWithTheFullRowLogged_AreAccepted(string logMode, string minimal, string allColumns)
        {
            Assert.Empty(CdcSinkSourceVerifier.FindOracleLogSettingProblems(logMode, minimal, allColumns, redoThreads: 1));
        }

        /// <summary>
        /// Without ARCHIVELOG a change can be overwritten before it is read, without all-column supplemental logging an update
        /// comes without the row's key, and on RAC (more than one redo thread) a transaction open on another instance can be
        /// skipped. The reader throws the same messages at start, which needs a server with the setting off and is not tested
        /// here.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("NOARCHIVELOG", "YES", "YES", 1, "LOG_MODE is 'NOARCHIVELOG'", "ALTER DATABASE ARCHIVELOG;")]
        [InlineData("ARCHIVELOG", "YES", "NO", 1, "all columns 'NO'", "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;")]
        [InlineData("ARCHIVELOG", "NO", "NO", 1, "minimal 'NO'", "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;")]
        [InlineData("ARCHIVELOG", "YES", "YES", 2, "has 2 redo threads, so it runs as RAC", "ALTER DATABASE DISABLE THREAD")]
        public void LogSettings_ThatLoseChanges_AreNamedWithTheCommandForTheDba(string logMode, string minimal, string allColumns, int redoThreads,
            string expectedSetting, string expectedCommand)
        {
            string problem = Assert.Single(CdcSinkSourceVerifier.FindOracleLogSettingProblems(logMode, minimal, allColumns, redoThreads));

            Assert.Contains(expectedSetting, problem);
            Assert.Contains(expectedCommand, problem);
        }

        /// <summary>The age is in seconds, and null when the redo logs hold no LogMiner dictionary build.</summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData(null, true)]
        [InlineData(3600.0, false)]
        [InlineData(86399.0, false)]
        [InlineData(86400.0, true)]
        [InlineData(90000.0, true)]
        public void TableDefinitions_AreDueWhenNoneAreInTheLogOrTheNewestAreADayOld(double? ageInSeconds, bool expected)
        {
            Assert.Equal(expected, OracleCdcSinkProcess.NeedsNewDefinitions(ageInSeconds));
        }

        /// <summary>
        /// A poll step such as DBMS_LOGMNR_D.BUILD takes seconds, so the task counts as stopped only after a minute of silence,
        /// or 3 polls when the poll interval is longer.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData(1, 60)]
        [InlineData(20, 60)]
        [InlineData(30, 90)]
        public void SilentPoll_CountsAsStoppedAfterAMinuteOrThreePolls(int pollIntervalInSeconds, int expectedLimitInSeconds)
        {
            Assert.Equal(TimeSpan.FromSeconds(expectedLimitInSeconds), OracleCdcSinkProcess.SilentPollLimit(TimeSpan.FromSeconds(pollIntervalInSeconds)));
        }

        /// <summary>
        /// A LOB change names its row by the key in its SQL_REDO text. A non-ASCII NVARCHAR2 or NCHAR key appears there as
        /// UNISTR('\05D0\05D1') and must decode to the characters MINE_VALUE gives, or the LOB change finds no row.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData(@"where ""ID"" = 'abc' and ""TITLE"" = 'ascii' for update;", "abc", "ascii")]
        [InlineData(@"where ""ID"" = UNISTR('\05D0\05D1') and ""TITLE"" = 'hebrew' for update;", "אב", "hebrew")]
        [InlineData(@"where ""ID"" = UNISTR('a\\b''c\05D0') and ""TITLE"" = 't' for update;", "a\\b'cא", "t")]
        public void LobRow_KeyInItsSqlText_IsReadAsTheCharactersItStandsFor(string where, string expectedKey, string expectedTitle)
        {
            var locator = OracleRedoText.Locator(@"DECLARE loc_c CLOB; BEGIN select ""BODY"" into loc_c from ""S"".""T"" " + where);

            Assert.NotNull(locator);
            Assert.Equal("BODY", locator.Value.Column);
            Assert.Equal(expectedKey, locator.Value.Where["ID"]);
            // the condition after the key is still read
            Assert.Equal(expectedTitle, locator.Value.Where["TITLE"]);
        }
    }
}
