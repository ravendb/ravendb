import { useAsync } from "react-async-hook";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";

export function useHasExistingData(): boolean {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { databasesService } = useServices();

    const asyncEssentialStats = useAsync(
        async () => (databaseName ? databasesService.getEssentialStats(databaseName) : null),
        [databaseName]
    );

    return asyncEssentialStats.result?.CountOfDocuments > 0 || asyncEssentialStats.result?.CountOfIndexes > 0;
}
