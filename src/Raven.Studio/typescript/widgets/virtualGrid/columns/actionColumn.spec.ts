import actionColumn = require("widgets/virtualGrid/columns/actionColumn");

interface Item {
    name: string;
}

const MALICIOUS_NAME = `<img src="x" onerror="alert(1)">`;

function renderButton(column: actionColumn<Item>, item: Item): HTMLButtonElement {
    const container = document.createElement("div");
    container.innerHTML = column.renderCell(item, false, false);
    return container.querySelector("button");
}

describe("actionColumn", () => {
    const noAction = () => {
        // no action needed to render the cell
    };

    it("shows item text as plain text, not as HTML", () => {
        const column = new actionColumn<Item>(null, noAction, "Name", (x) => x.name, "100px");

        const button = renderButton(column, { name: MALICIOUS_NAME });

        expect(button.textContent).toBe(MALICIOUS_NAME);
        expect(button.querySelector("img")).toBeNull();
    });

    it("renders static button HTML", () => {
        const column = new actionColumn<Item>(null, noAction, "Delete", `<i class="icon-trash"></i>`, "35px");

        const button = renderButton(column, { name: MALICIOUS_NAME });

        expect(button.querySelector("i.icon-trash")).not.toBeNull();
    });
});
