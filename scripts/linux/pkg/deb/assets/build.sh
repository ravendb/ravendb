#!/bin/bash -x

ASSETS_DIR=/assets
DEST_DIR=/build
release=$(lsb_release -sr | cut -d. -f1)

if [[ $release -ge 22 ]]; then
    mv -v $ASSETS_DIR/ravendb/debian/control_22 $ASSETS_DIR/ravendb/debian/control
else
    apt install dh-systemd
    mv -v $ASSETS_DIR/ravendb/debian/control_legacy $ASSETS_DIR/ravendb/debian/control
fi

rm -v $ASSETS_DIR/ravendb/debian/control_*
export RAVENDB_VERSION_MINOR=$( egrep -o -e '^[0-9]+.[0-9]+' <<< "$RAVENDB_VERSION" )

set -e

# MS_DEB_NAME="/cache/packages-microsoft-prod_${DISTRO_VERSION}.deb"
# if ! (test -f "${MS_DEB_NAME}" \
#     || wget -O "${MS_DEB_NAME}" "https://packages.microsoft.com/config/ubuntu/${DISTRO_VERSION}/packages-microsoft-prod.deb"); then
#      echo "Could not obtain packages-microsoft-prod.deb"
#      exit 1
# fi

# dpkg -i $MS_DEB_NAME
add-apt-repository ppa:dotnet/backports -y
apt update

DOWNLOAD_URL=${DOWNLOAD_URL:-"https://daily-builds.s3.amazonaws.com/RavenDB-${RAVENDB_VERSION}-${RAVEN_PLATFORM}.tar.bz2"}

export TARBALL="ravendb-${RAVENDB_VERSION}-${RAVEN_PLATFORM}.tar.bz2"
export CACHED_TARBALL="${TARBALL_CACHE_DIR}/${TARBALL}"

if ! (test -f "${CACHED_TARBALL}" || wget -O ${CACHED_TARBALL} -N --progress=dot:mega ${DOWNLOAD_URL}); then
    echo "Failed to download $DOWNLOAD_URL"
    exit 1
fi

DOTNET_FULL_VERSION=$(tar xf ${CACHED_TARBALL} RavenDB/runtime.txt -O | sed 's/\r$//' | sed -n "s/.NET Core Runtime: \([0-9.]\)/\1/p" )
DOTNET_VERSION_MINOR=$(egrep -o -e '^[0-9]+.[0-9]+' <<< $DOTNET_FULL_VERSION)
export DOTNET_DEPS_VERSION="$DOTNET_FULL_VERSION"
export DOTNET_RUNTIME_VERSION="$DOTNET_VERSION_MINOR"


# Microsoft does not provide deb package for arm32 architecture
if [[ $RAVEN_PLATFORM == "raspberry-pi" ]]; then
    case $release in 
        22) DOTNET_RUNTIME_DEPS="libicu70"
            ;;
        24) DOTNET_RUNTIME_DEPS="libicu74"
            ;;
        26) DOTNET_RUNTIME_DEPS="libicu78"
            ;;
    esac
    DOTNET_RUNTIME_DEPS+=", libc6 (>= 2.38), libgcc-s1 (>= 3.0), liblttng-ust1t64 (>= 2.13.0), libssl3t64 (>= 3.0.0), libstdc++6 (>= 13.1), zlib1g (>= 1:1.1.4)"
elif [[ $release -eq 24 ]]; then
    # package for ubuntu 24 is not yet available in canonical apt repository
    DOTNET_RUNTIME_DEPS="libicu74, libbrotli1 (>= 0.6.0), libc6 (>= 2.34), libgcc-s1 (>= 3.0), liblttng-ust1 (>= 2.13.0), libssl3 (>= 3.0.0~~alpha1), libstdc++6 (>= 12), libunwind8, zlib1g (>= 1:1.2.3.4)"
else
    DOTNET_RUNTIME_DEPS_PKG="dotnet-runtime-$DOTNET_RUNTIME_VERSION"
    # display available packages
    apt-cache search dotnet-runtime

    # a distro packages a new .NET only some time after its release (Ubuntu 26.04 had no dotnet-runtime-11.0
    # at .NET 11 GA), so fall back to the newest runtime it packages, whose native dependencies are the same
    if ! apt-cache show $DOTNET_RUNTIME_DEPS_PKG > /dev/null 2>&1; then
        DOTNET_RUNTIME_DEPS_PKG=$(apt-cache search --names-only '^dotnet-runtime-[0-9]+\.[0-9]+$' | cut -d ' ' -f 1 | sort -V | tail -n 1)
        echo "There is no dotnet-runtime-$DOTNET_RUNTIME_VERSION package, using the dependencies of $DOTNET_RUNTIME_DEPS_PKG"
    fi

    # get depenencies and remove dotnet-host* dependencies
    DOTNET_RUNTIME_DEPS=$(apt show $DOTNET_RUNTIME_DEPS_PKG 2>/dev/null | sed -n -e 's/Depends: //p' | sed -E 's/(^|, )dotnet-host[^,]*(, |$)/\1/; s/, $//')
    if [ -z "$DOTNET_RUNTIME_DEPS" ]; then
        echo "Could not extract dependencies from $DOTNET_RUNTIME_DEPS_PKG package."
        exit 1
    fi
fi


export DEB_DEPS="${DOTNET_RUNTIME_DEPS}, libc6-dev (>= 2.27), adduser"

echo ".NET Runtime: $DOTNET_FULL_VERSION"
echo "Package dependencies: $DEB_DEPS"

case $RAVEN_PLATFORM in

    linux-x64)
        export DEB_ARCHITECTURE="amd64"
        ;;

    linux-arm64)
        export DEB_ARCHITECTURE="arm64"
        ;;

    raspberry-pi)
        export DEB_ARCHITECTURE="armhf"
        ;;
    
    *)
        echo "Unsupported platform $RAVEN_PLATFORM for building a DEB package for."
        exit 1

esac

export VERSION=$RAVENDB_VERSION
export PACKAGE_REVISION="${PACKAGE_REVISION:-0}"
export PACKAGEVERSION="${VERSION}-${PACKAGE_REVISION}"
export GENERATEDFILENAME="ravendb_${PACKAGEVERSION}_${DEB_ARCHITECTURE}.deb"
export PACKAGEFILENAME="ravendb_${PACKAGEVERSION}_ubuntu.${DISTRO_VERSION}_${DEB_ARCHITECTURE}.deb"

export DEBCHANGELOGDATE=$(date +"%a, %d %b %Y %H:%M:%S %z")
export COPYRIGHT_YEAR=$(date +"%Y")

for asset in /assets/ravendb/debian/{control,copyright,changelog}
do
    dest="$DEST_DIR/ravendb/debian/$(basename $asset)"
    mkdir -p $(dirname $dest)
    envsubst < $asset > $dest
done

find /build -type d -exec chmod 755 {} +
find /build -type f -exec chmod 644 {} +

dpkg-buildpackage -us -uc -b 

cp -v "/build/$GENERATEDFILENAME" "$OUTPUT_DIR/$PACKAGEFILENAME"
chmod a+rw "$OUTPUT_DIR/$PACKAGEFILENAME"

echo "Package contents:"
dpkg -c "${OUTPUT_DIR}/${PACKAGEFILENAME}" | tee $OUTPUT_DIR/deb_contents.txt

echo "Package info:"
dpkg -I "${OUTPUT_DIR}/${PACKAGEFILENAME}" | tee $OUTPUT_DIR/deb_info.txt
