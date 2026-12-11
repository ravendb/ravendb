#!/bin/bash

SCRIPT_FILE_PATH=$0
SCRIPT_DIRECTORY=`dirname $SCRIPT_FILE_PATH`
EXECUTABLE="Raven.Server"
EXECUTABLE_DIR="$SCRIPT_DIRECTORY/Server"
EXECUTABLE_PATH="$EXECUTABLE_DIR/$EXECUTABLE"
VERSION_PATH="$SCRIPT_DIRECTORY/version.txt"
BROWSER_OPEN="xdg-open"

ASSEMBLY_VERSION=$(eval $EXECUTABLE_PATH --version)
VERSION=""

if [[ -f "$VERSION_PATH" ]]; then
    VERSION=$(cat $VERSION_PATH);
fi

if [[ $(uname -s | grep Darwin | wc -l) -gt 0 ]]; then
    BROWSER_OPEN="open"
fi 

NON_INTERACTIVE=0
for arg in "$@"; do
    if [[ "$arg" == "-n" || "$arg" == "--non-interactive" ]]; then
        NON_INTERACTIVE=1
        break
    fi
done

if [[ "$ASSEMBLY_VERSION" != "$VERSION" ]]; then
    echo "$ASSEMBLY_VERSION" > "$VERSION_PATH"
    if [[ "$NON_INTERACTIVE" -eq 0 ]]; then
        ${BROWSER_OPEN} "https://ravendb.net/first-run?type=start&ver=$ASSEMBLY_VERSION";
    fi
fi

pushd $EXECUTABLE_DIR > /dev/null

if [[ $# -eq 0 ]]; then
    sleep 2 # avoid Firefox already open warning preventing from launching the Studio tab
    exec ./$EXECUTABLE --browser
fi

exec ./$EXECUTABLE "$@"
