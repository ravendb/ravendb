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
    /// The Oracle reader's rules that need no Oracle server to check.
    /// </summary>
    public class CdcSinkOracleReaderTests : NoDisposalNeeded
    {
        private static readonly DateTime Noon = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

        public CdcSinkOracleReaderTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// Each queued entry is a starting point: the time it was taken and its SCN (Oracle's change number). The read began 11
        /// seconds after the first was taken, so only the first two are at least 10 seconds old; the newest of those (SCN 110) is
        /// where the next read starts, and the third (taken 9 seconds before the read began) stays queued for a later read.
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
        /// A read that lasts longer than the lag (catching up after a pause) began right after its own starting point was
        /// taken, so that starting point is still too new for it, however late the read ends.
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
        /// A transaction that is still open can start before the point reading already starts at: reading does not go back.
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
        /// A number decimal can hold is kept as it is, also with 29 digits; 1/3, which Oracle keeps with 40 digits, is
        /// rounded to 28. The text is what LogMiner gives for the value; the first copy goes through the same conversion.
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

        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("79228162514264337593543950336")]
        [InlineData("1000000000000000000000000000000")]
        public void Number_TooBigForDecimal_StopsWithAnErrorNamingTheColumn(string minedText)
        {
            OverflowException e = Assert.Throws<OverflowException>(() => OracleCdcSinkProcess.ToDecimal(OracleCdcSinkProcess.ParseOracleNumber(minedText), "TOTAL"));

            Assert.Contains("'TOTAL'", e.Message);
        }

        /// <summary>
        /// Discovery offers a column for CDC only when the reader can take its type from the log. The names are the ones
        /// Oracle's catalog writes (ALL_TAB_COLUMNS.DATA_TYPE): a TIMESTAMP or INTERVAL comes with its precision.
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
        // a customer's own object type whose name starts like a built-in one
        [InlineData("TIMESTAMP_RANGE", false)]
        public void Discovery_OffersForCdcOnlyTheTypesTheReaderTakesFromTheLog(string catalogType, bool expected)
        {
            Assert.Equal(expected, OracleCdcSinkSchemaDiscovery.CanBeReadFromLog(catalogType));
        }

        /// <summary>IMPLICIT is what Oracle shows for minimal logging once every column is logged.</summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("ARCHIVELOG", "YES", "YES")]
        [InlineData("ARCHIVELOG", "IMPLICIT", "YES")]
        public void LogSettings_ArchivedWithTheFullRowLogged_AreAccepted(string logMode, string minimal, string allColumns)
        {
            Assert.Empty(CdcSinkSourceVerifier.FindOracleLogSettingProblems(logMode, minimal, allColumns));
        }

        /// <summary>
        /// The source check reports these, and the reader throws the same messages when it starts (that call needs a server with
        /// the setting off, so it is not tested here): without archived logs a change can be overwritten before it is read, and
        /// without the full row an update arrives without the row's key.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks)]
        [InlineData("NOARCHIVELOG", "YES", "YES", "LOG_MODE is 'NOARCHIVELOG'", "ALTER DATABASE ARCHIVELOG;")]
        [InlineData("ARCHIVELOG", "YES", "NO", "all columns 'NO'", "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;")]
        [InlineData("ARCHIVELOG", "NO", "NO", "minimal 'NO'", "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;")]
        public void LogSettings_ThatLoseChanges_AreNamedWithTheCommandForTheDba(string logMode, string minimal, string allColumns,
            string expectedSetting, string expectedCommand)
        {
            string problem = Assert.Single(CdcSinkSourceVerifier.FindOracleLogSettingProblems(logMode, minimal, allColumns));

            Assert.Contains(expectedSetting, problem);
            Assert.Contains(expectedCommand, problem);
        }

        /// <summary>
        /// The reader writes the table definitions into the Oracle log when none are there or the newest are a day old or more
        /// (the age is in seconds, and null when the log holds none).
        /// </summary>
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
        /// A LOB row names its row by the key's text in LogMiner's SQL text. An NVARCHAR2 or NCHAR key with a non-ASCII
        /// character is written there as UNISTR('\05D0\05D1'), and has to be read as the characters MINE_VALUE gives for
        /// the same key, or the LOB change finds no row. The first two texts are what Oracle 19c wrote.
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
