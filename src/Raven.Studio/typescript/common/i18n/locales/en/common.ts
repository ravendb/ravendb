export default {
    save: "Save",
    cancel: "Cancel",
    delete: "Delete",
    refresh: "Refresh",
    loadFromFile: "Load from file",
    usefulLinks: "useful links",
    defaultPlaceholder: "Default ({{value}})",
    back: "Back",
    next: "Next",
    edit: "Edit",
    close: "Close",
    copy: "Copy",
    test: "Test",
    whenToUse: "When to use?",
    connectionTestFailed: "Connection test failed",
    stepsCompleted: "{{completed}}/{{total}} steps completed",
    wizard: {
        missingRequiredFields: "Complete the required fields to continue:",
    },
    responsibleNode: {
        setLabel: "Set responsible node",
        shardedInfo: "This option is not available for sharded databases.",
        noNodesInfo: "The database group has no member nodes to select.",
        nodeOption: "Node {{nodeTag}}",
        nodeOption_notMember: "Node {{nodeTag}} (not a member)",
        pinLabel: "Pin node",
        pinTitle: "Pin the task to the selected node",
        pinnedInfo:
            "The task runs only on the selected node while it's in the database group.<br/>If the node goes down, the task won't run until the node is back.<br/>If the node is removed from the database group, the cluster can assign the task to another node.",
        preferredInfo:
            "The task runs on the selected node when it's available.<br/>If the node goes down and the license includes the highly available tasks feature, the cluster can move the task to another node in the database group until the selected node is back.",
    },
} as const;
