#!/bin/sh
# Installs dbt-bigquery-adbc, the dbt that tools/dbt-build builds, from bigquery-adbc's GitHub
# releases. `dbt-bigquery-adbc system update` runs the latest release's copy of this script.
# Usage: curl -fsSL https://raw.githubusercontent.com/fornwall/bigquery-adbc/main/tools/dbt-build/install.sh | sh -s -- --update
#
# Adapted from dbt's installer, crates/dbt-common/assets/install.sh at dbt-labs/dbt commit
# 327f5269737bfec2440f10e07702f8280dfec1e9, Copyright 2026 dbt Labs, Inc., licensed under the
# Apache License, Version 2.0. Changed to install bigquery-adbc's releases, checked against their
# dbt-SHA256SUMS, as dbt-bigquery-adbc beside dbt, and restructured.
set -eu

# sh imports the environment as variables, so an inherited tmp_dir would be what the trap removes,
# and an inherited prefix or version would choose the installation.
version="" target="" prefix="" dest="" update=false tmp_dir="" staged=""
trap 'rm -rf ${tmp_dir:+"$tmp_dir"} ${staged:+"$staged"}' EXIT

RELEASES_URL="${BIGQUERY_ADBC_RELEASES_URL:-https://github.com/fornwall/bigquery-adbc/releases}"
BINARY=dbt-bigquery-adbc

log() {
    printf "install.sh: %s\n" "$1"
}

fail() {
    printf "ERROR: %s\n" "$1" >&2
    exit 1
}

help() {
    cat <<EOF
Usage: install.sh [options]

Options:
  --update, -u       Update to the latest or specified version
  --version VER      Install version VER (default: latest)
  --target TARGET    Override platform detection (e.g. aarch64-apple-darwin or macos-aarch64)
  --prefix PREFIX    Install $BINARY into PREFIX/bin (default: \$HOME/.local)
  --to DEST          Install $BINARY into DEST
  --help, -h         Show this help text
EOF
}

while [ $# -gt 0 ]; do
    case $1 in
    --update | -u) update=true ;;
    --help | -h)
        help
        exit 0
        ;;
    --version | --target | --prefix | --to)
        case ${2:-} in
        '' | --*) fail "$1 requires a value" ;;
        esac
        case $1 in
        --version) version=${2#v} ;;
        --target) target=$2 ;;
        --prefix) prefix=$2 ;;
        --to) dest=$2 ;;
        esac
        shift
        ;;
    *) fail "Unknown option: $1 - Run with --help for usage" ;;
    esac
    shift
done

if [ -z "$dest" ]; then
    dest=${prefix:-$HOME/.local}
    dest=${dest%/}/bin
elif [ -n "$prefix" ]; then
    fail "--prefix and --to cannot be combined"
fi
case $dest in
/*) ;;
*) dest=$PWD/$dest ;;
esac

# Accept dbt's Rust target triples as well as the release archive's platform names.
case ${target:-$(uname -s)-$(uname -m)} in
x86_64-unknown-linux-gnu | linux-x86_64 | Linux-x86_64) target=linux-x86_64 ;;
aarch64-unknown-linux-gnu | linux-aarch64 | Linux-aarch64 | Linux-arm64) target=linux-aarch64 ;;
x86_64-apple-darwin | macos-x86_64 | Darwin-x86_64)
    # A shell under Rosetta reports x86_64 on Apple Silicon, where the native build runs.
    [ "$(sysctl -n sysctl.proc_translated 2>/dev/null)" = 1 ] || fail "Intel Macs are not supported"
    target=macos-aarch64
    ;;
aarch64-apple-darwin | macos-aarch64 | Darwin-arm64) target=macos-aarch64 ;;
*) fail "Unsupported target: ${target:-$(uname -s) $(uname -m)}" ;;
esac

if [ -z "$version" ] || [ "$version" = latest ]; then
    # GitHub redirects the latest release to its tag, so this needs no API or JSON parser.
    latest_url=$(curl -sLI -f -o /dev/null -w '%{url_effective}' "$RELEASES_URL/latest") ||
        fail "Failed to fetch the latest release from $RELEASES_URL/latest"
    version=${latest_url##*/v}
    case $version in
    '' | *[!0-9.]*) fail "Failed to parse the latest version from $latest_url" ;;
    esac
fi

# Empty if nothing is installed, or a binary that is not this build of dbt.
current_version=$("$dest/$BINARY" --version 2>/dev/null |
    sed -n 's/^dbt (modified with bigquery-adbc \([^)]*\)).*/\1/p')
if [ "$current_version" = "$version" ]; then
    log "$BINARY version $version is already installed"
    exit 0
fi
if [ -e "$dest/$BINARY" ] && [ "$update" = false ]; then
    fail "$BINARY already exists in $dest, use the --update flag to reinstall"
fi

name=$BINARY-$version-$target
download=$RELEASES_URL/download/v$version
log "Installing $download/$name.tar.gz to $dest"
tmp_dir=$(mktemp -d)
cd "$tmp_dir"
curl -sLf -O "$download/$name.tar.gz" ||
    fail "Failed to download $BINARY version $version for $target. Check $RELEASES_URL and try again."
curl -sLf -O "$download/dbt-SHA256SUMS" || fail "Failed to download the checksums of $BINARY version $version."
if command -v sha256sum >/dev/null; then
    actual=$(sha256sum "$name.tar.gz")
else
    actual=$(shasum -a 256 "$name.tar.gz")
fi
# Both tools print the hash and name as the file has them.
grep -F -x -q "$actual" dbt-SHA256SUMS || fail "The downloaded $name.tar.gz does not match dbt-SHA256SUMS."
tar -xzf "$name.tar.gz" || fail "Failed to extract $name.tar.gz"

# Copy the binary beside its destination, then rename it, so that a failure leaves the previous one.
mkdir -p "$dest" || fail "Cannot create $dest"
staged=$dest/.$BINARY.tmp.$$
install -m 755 "$name/$BINARY" "$staged" || fail "Cannot write to $dest"
mv -f "$staged" "$dest/$BINARY" || fail "Cannot replace $dest/$BINARY"
log "Successfully installed $("$dest/$BINARY" --version) to $dest/$BINARY"

# Add dest to PATH in the shell's startup file, with the line dbt's installer adds, unless the file
# already has it.
line="export PATH=\"\$PATH:$dest\""
case $(basename "${SHELL:-sh}") in
zsh) config_file=$HOME/.zshrc ;;
bash) config_file=$HOME/.bashrc ;;
fish) config_file=$HOME/.config/fish/config.fish line="fish_add_path $dest" ;;
*) config_file="" ;;
esac
if [ -z "$config_file" ] || ! {
    grep -F -q "$line" "$config_file" 2>/dev/null ||
        printf '\n# Added by the bigquery-adbc dbt installer\n%s\n' "$line" >>"$config_file"
}; then
    log "To run $BINARY by name, add $dest to your PATH: $line"
    exit 0
fi
case ":$PATH:" in
*":$dest:"*) ;;
*) log "New terminal sessions find $BINARY. To use it in this one, run: . $config_file" ;;
esac
