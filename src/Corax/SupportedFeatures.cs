namespace Corax;

public class SupportedFeatures(bool isPaginationBasedOnEntryIdSupported, bool isNumericalValuesWithoutFrequenciesSupported)
{
    public static readonly SupportedFeatures All = new (true, true);

    public readonly bool PaginationBasedOnEntryId = isPaginationBasedOnEntryIdSupported;
    public readonly bool NumericalValuesWithoutFrequencies = isNumericalValuesWithoutFrequenciesSupported;
}
