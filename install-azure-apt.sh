#!/bin/sh
set -eu
export LC_ALL=C DEBIAN_FRONTEND=noninteractive

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

lock=${1:?usage: install-azure-apt.sh LOCKFILE}
[ "$(dpkg --print-architecture)" = amd64 ] || fail 'The Azure APT lock requires linux/amd64.'

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
chmod 0755 "$work"
mkdir "$work/bootstrap" "$work/lists" "$work/archives"
chown _apt "$work/bootstrap"

# The base has no TLS roots. Authenticate the immutable release-pocket CA .deb
# by the SHA256 from signed noble/main metadata before extracting its roots.
# This is a transport bootstrap only; the package is not installed.
bootstrap="$work/bootstrap/ca-certificates.deb"
bootstrap_hash=641de77d8f142cfd62a1a6f964ba67b20754d3337c480efb529d086075a06c9a
/usr/lib/apt/apt-helper download-file \
    http://archive.ubuntu.com/ubuntu/pool/main/c/ca-certificates/ca-certificates_20240203_all.deb \
    "$bootstrap" "SHA256:$bootstrap_hash"
printf '%s  %s\n' "$bootstrap_hash" "$bootstrap" | sha256sum --check

dpkg-deb --extract "$bootstrap" "$work/roots"
cat "$work/roots/usr/share/ca-certificates/mozilla/"*.crt > "$work/ca.pem"

cat > "$work/ubuntu.sources" <<'EOF'
Types: deb
URIs: https://snapshot.ubuntu.com/ubuntu/20261214T171329Z
Suites: noble noble-updates noble-security
Components: main universe
Architectures: amd64
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
EOF

apt_locked() {
    apt-get -o "Dir::Etc::sourcelist=$work/ubuntu.sources" \
        -o 'Dir::Etc::sourceparts=-' \
        -o "Dir::State::lists=$work/lists" \
        -o "Dir::Cache::archives=$work/archives" \
        -o "Acquire::https::CAInfo=$work/ca.pem" \
        "$@"
}

inventory() {
    dpkg-query -W -f='${db:Status-Status} ${Package} ${Architecture} ${Version}\n' > "$work/status"
    awk '$1 == "installed" {print $2, $3, $4}' "$work/status"
}

install_phase() {
    phase=$1
    awk -v phase="$phase" '$1 == phase {print $2, $3, $4, $5}' "$lock" > "$work/expected"
    sort -o "$work/expected" "$work/expected"
    set --
    while read -r package _arch version _hash; do
        set -- "$@" "$package=$version"
    done < "$work/expected"
    [ "$#" -gt 0 ] || fail "No packages in the Azure APT lock for phase: $phase"
    set -- install -y --no-install-recommends --no-remove "$@"

    # Let APT authenticate the download, then check every archive (including
    # transitive dependencies) against the committed identity and SHA256.
    apt_locked --download-only "$@"
    for archive in "$work/archives/"*.deb; do
        [ -f "$archive" ] || break
        identity=$(dpkg-deb --show --showformat='${Package} ${Architecture} ${Version}' "$archive")
        hash=$(sha256sum "$archive")
        printf '%s %s\n' "$identity" "${hash%% *}"
    done > "$work/downloaded"
    sort -o "$work/downloaded" "$work/downloaded"
    diff -u "$work/expected" "$work/downloaded" || fail "Azure APT archive lock mismatch: $phase"

    apt_locked --no-download "$@"
    rm -f "$work/archives/"*.deb
}

inventory > "$work/base"
apt_locked -o APT::Update::Error-Mode=any update
install_phase upgrade
install_phase runtime

# Verify the entire installed set: package deltas from the lock and all
# other packages unchanged from the digest-pinned base.
awk '
    FNR == NR {packages[$1] = $0; next}
    $1 == "upgrade" || $1 == "runtime" {packages[$2] = $2 " " $3 " " $4}
    END {for (pkg in packages) print packages[pkg]}
' "$work/base" "$lock" > "$work/expected"
inventory > "$work/installed"
sort -o "$work/expected" "$work/expected"
sort -o "$work/installed" "$work/installed"
diff -u "$work/expected" "$work/installed" || fail 'Azure APT installed package inventory differs from the lock.'
