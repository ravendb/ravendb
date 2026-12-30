import { Fragment, type ReactNode } from "react";
import {
    Breadcrumb,
    BreadcrumbItem,
    BreadcrumbLink,
    BreadcrumbList,
    BreadcrumbSeparator,
} from "@/components/shadcn/ui/breadcrumb";

type BreadcrumbStep = { label: string; onClick: () => void };

export function PlannerBreadcrumb({ items, children }: { items: BreadcrumbStep[]; children: ReactNode }) {
    return (
        <div className="sticky top-0 z-10 -mt-3 flex flex-wrap items-center gap-x-4 gap-y-2 border-b bg-background py-3">
            <Breadcrumb>
                <BreadcrumbList>
                    {items.map((item) => (
                        <Fragment key={item.label}>
                            <BreadcrumbItem>
                                <BreadcrumbLink asChild>
                                    <button type="button" onClick={item.onClick}>
                                        {item.label}
                                    </button>
                                </BreadcrumbLink>
                            </BreadcrumbItem>
                            <BreadcrumbSeparator>/</BreadcrumbSeparator>
                        </Fragment>
                    ))}
                    <BreadcrumbItem>{children}</BreadcrumbItem>
                </BreadcrumbList>
            </Breadcrumb>
        </div>
    );
}
