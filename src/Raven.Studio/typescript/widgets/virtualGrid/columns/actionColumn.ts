/// <reference path="../../../../typings/tsd.d.ts"/>

import virtualColumn = require("widgets/virtualGrid/columns/virtualColumn");
import virtualRow = require("widgets/virtualGrid/virtualRow");
import virtualGridController = require("widgets/virtualGrid/virtualGridController");
import generalUtils = require("common/generalUtils");

type actionColumnOpts<T> = {
    hide?: (item: T) => boolean;
    extraClass?: (item: T) => string;
    title?: (item:T) => string;
    buttonStyle?: string;
}
type textProvider<T> = (item: T) => string;

class actionColumn<T extends object> implements virtualColumn {
    private readonly action: (obj: T, idx: number, event: JQuery.TriggeredEvent, actionId: string) => void;

    protected gridController: virtualGridController<T>;

    header: string;
    private buttonHtml: (item: T) => string;
    width: string;
    extraClass: string;

    private opts: actionColumnOpts<T>;
    
    actionUniqueId = _.uniqueId("action-");

    constructor(gridController: virtualGridController<T>, action: (obj: T, idx: number, event: JQuery.TriggeredEvent) => void, header: string, staticButtonHtmlOrItemText: string | textProvider<T>, width: string, opts: actionColumnOpts<T> = {}) {
        this.gridController = gridController;
        this.action = action;
        this.header = header;
        this.buttonHtml = typeof staticButtonHtmlOrItemText === "string"
            ? () => staticButtonHtmlOrItemText
            : (item: T) => generalUtils.escapeHtml(staticButtonHtmlOrItemText(item));
        this.width = width;
        this.opts = opts || {};
    }

    get sortable() {
        return false;
    }
    
    get headerTitle() {
        return this.header;
    }

    get headerAsText() {
        return this.header;
    }

    canHandle(actionId: string) {
        return this.actionUniqueId === actionId;
    }

    handle(row: virtualRow, event: JQuery.TriggeredEvent, actionId: string) {
        this.action(row.data as T, row.index, event, actionId);
    }

    renderCell(item: T, isSelected: boolean, isSorted: boolean): string {
        const extraStyle = this.opts.hide ? this.opts.hide(item) ? 'display: none;' : `display: block;` : '';
        const extraButtonHtml = this.opts.title ? ` title="${generalUtils.escapeHtml(this.opts.title(item))}" ` : '';
        const buttonStyle = this.opts.buttonStyle ? generalUtils.escapeHtml(this.opts.buttonStyle) : '';
        let extraCssClasses = this.opts.extraClass ? this.opts.extraClass(item) : '';
        
        if (isSorted) {
           extraCssClasses += " sorted";
        }
        
        return `<div class="cell action-cell padding padding-xs" style="width: ${this.width}; ${extraStyle}">
            <button type="button" ${extraButtonHtml} data-action="${this.actionUniqueId}" class="btn btn-sm btn-block ${extraCssClasses}" style="${buttonStyle}">${this.buttonHtml(item)}</button>
        </div>`;
    }

    toDto(): virtualColumnDto {
        throw new Error("Action column does not support serialization");
    }
}

export = actionColumn;
