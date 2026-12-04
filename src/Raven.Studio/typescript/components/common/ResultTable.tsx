import classNames from "classnames";
import Table, { TableProps } from "react-bootstrap/Table";
import "./ResultTable.scss";

export function ResultTable({ className, ...props }: TableProps) {
    return <Table className={classNames("result-table", className)} {...props} />;
}
