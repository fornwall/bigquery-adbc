#!/usr/bin/env bash
# Builds dbt at a pinned commit, patched to use this repository's BigQuery driver. See README.md.
set -euo pipefail

# dbt's main branch, with Cargo.lock beside this script because dbt only commits one on release
# tags. Move them together.
readonly DBT_COMMIT=2aaa2a33164a318858a32dcf57aa3f67a45e7678
readonly DBT_REPOSITORY=https://github.com/dbt-labs/dbt.git
readonly RELEASES=https://github.com/fornwall/bigquery-adbc/releases/download

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$root/target/dbt-build
output=$root/dist
driver_archive=
driver_url=

usage() {
  echo "usage: $0 [--driver-archive PATH] [--driver-url URL] [--output-dir DIR] [--work-dir DIR]" >&2
  exit 2
}

while [ $# -gt 0 ]; do
  [ $# -ge 2 ] || usage
  case $1 in
    --driver-archive) driver_archive=$(cd "$(dirname "$2")" && pwd)/$(basename "$2") ;;
    --driver-url) driver_url=$2 ;;
    --output-dir) output=$2 ;;
    --work-dir) work=$2 ;;
    *) usage ;;
  esac
  shift 2
done

# Windows runs this in Git Bash, where uname -s reads like MINGW64_NT-10.0-26100.
exe=
case $(uname -s)-$(uname -m) in
  Linux-x86_64) platform=linux-x86_64 library=libadbc_driver_bigquery.so ;;
  Linux-aarch64) platform=linux-aarch64 library=libadbc_driver_bigquery.so ;;
  Darwin-x86_64) platform=macos-x86_64 library=libadbc_driver_bigquery.dylib ;;
  Darwin-arm64) platform=macos-aarch64 library=libadbc_driver_bigquery.dylib ;;
  MINGW64_NT-*-x86_64) platform=windows-x86_64 library=adbc_driver_bigquery.dll exe=.exe ;;
  *)
    echo "error: unsupported platform $(uname -s)-$(uname -m)" >&2
    exit 1
    ;;
esac

# Windows archives are zip files, which Windows' own tar reads and writes. It is a native program,
# so it takes Windows paths.
windows_tar() {
  "$(cygpath -S)/tar.exe" "$@"
}

# Copies members of the driver archive, named relative to its top directory, into a directory.
copy_from_driver_archive() {
  local destination=$1 extracted=$work/driver-archive top member
  shift
  rm -rf "$extracted"
  mkdir -p "$extracted"
  if [ -n "$exe" ]; then
    top=$(basename "$driver_archive" .zip)
    windows_tar -x -f "$(cygpath -m "$driver_archive")" -C "$(cygpath -m "$extracted")" "${@/#/$top/}"
  else
    top=$(basename "$driver_archive" .tar.gz)
    tar -xzf "$driver_archive" -C "$extracted" "${@/#/$top/}"
  fi
  for member in "$@"; do
    cp "$extracted/$top/$member" "$destination/"
  done
}

mkdir -p "$work" "$output"
work=$(cd "$work" && pwd)
output=$(cd "$output" && pwd)

# A release tag gives exactly its version, such as 0.3.0. Any other commit gives a name that
# identifies it, such as 0.3.0-2-g5f7f5be, and a modified checkout adds -dirty.
driver_version=$(git -C "$root" describe --tags --dirty --match 'v[0-9]*.[0-9]*.[0-9]*')
driver_version=${driver_version#v}

if [ -z "$driver_url" ] && [[ $driver_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  asset=${library%.*}-$driver_version-$platform.${library##*.}.zst
  driver_url=$RELEASES/v$driver_version/$asset
fi

name=dbt-bigquery-adbc-$driver_version-$platform
stage=$work/stage/$name
rm -rf "$work/stage"
mkdir -p "$stage/licenses/dbt/patches" "$stage/licenses/bigquery-adbc"

# The variables are compile-time switches, so a value inherited from the caller would change the
# build. A release build downloads its library, so it hashes the published bytes; anything else
# carries its library in lib/bigquery-adbc/, apart from the lib/dbt/ of stock dbt installs.
unset BIGQUERY_ADBC_DRIVER_URL BIGQUERY_ADBC_DRIVER_VERSION BIGQUERY_ADBC_DRIVER_SHA256
if [ -n "$driver_url" ]; then
  curl --proto '=https,http' --fail --silent --show-error --location "$driver_url" \
    --output "$work/driver.zst"
  if command -v sha256sum > /dev/null; then
    driver_sha256=$(sha256sum "$work/driver.zst")
  else
    driver_sha256=$(shasum -a 256 "$work/driver.zst")
  fi
  export BIGQUERY_ADBC_DRIVER_URL=$driver_url
  export BIGQUERY_ADBC_DRIVER_VERSION=$driver_version
  export BIGQUERY_ADBC_DRIVER_SHA256=${driver_sha256%% *}
else
  if [ -z "$driver_archive" ]; then
    if [ -n "$exe" ]; then
      echo "error: on Windows, pass --driver-archive" >&2
      exit 2
    fi
    driver_archive=$(
      cd "$root"
      uv run --project python --locked python tools/package_native.py \
        --output-dir "$work/driver" | tail -n 1
    )
  fi
  mkdir -p "$stage/lib/bigquery-adbc"
  copy_from_driver_archive "$stage/lib/bigquery-adbc" "$library"
fi

# The driver's notices are those its archive carries. A release build without an archive downloads
# the library the tag published, so this checkout generates the notices for the same lockfile.
licenses=(LICENSE NOTICE licenses/THIRD_PARTY_LICENSES.txt licenses/RUST-STD.html)
if [ -n "$driver_archive" ]; then
  copy_from_driver_archive "$stage/licenses/bigquery-adbc" "${licenses[@]}"
else
  (cd "$root" && uv run --project python --locked python tools/generate_licenses.py > /dev/null)
  cp "${licenses[@]/#/$root/python/}" "$stage/licenses/bigquery-adbc/"
fi

source_dir=$work/dbt
patches=("$root"/tools/dbt-build/patches/*.patch)
git init --quiet "$source_dir"
# The patches apply to dbt's files as committed, and its paths outgrow Windows' default limit.
git -C "$source_dir" config core.autocrlf false
git -C "$source_dir" config core.longpaths true
# Reapplying would touch the patched files and rebuild most of the dbt workspace.
if [ "$(git -C "$source_dir" rev-parse --verify --quiet HEAD)" != "$DBT_COMMIT" ] ||
  ! git -C "$source_dir" apply --reverse --check "${patches[@]}" 2> /dev/null; then
  git -C "$source_dir" fetch --quiet --depth=1 "$DBT_REPOSITORY" "$DBT_COMMIT"
  git -C "$source_dir" checkout --quiet --force --detach FETCH_HEAD
  git -C "$source_dir" clean --quiet --force -d
  git -C "$source_dir" apply "${patches[@]}"
fi
cp "$root/tools/dbt-build/Cargo.lock" "$source_dir/Cargo.lock"

dbt_date=$(git -C "$source_dir" show --no-patch --format=%cs HEAD)
identifier="(modified with bigquery-adbc $driver_version) ${DBT_COMMIT:0:10} $dbt_date"

# dbt pins its own toolchain, which rustup selects from the checkout it runs in.
(
  cd "$source_dir"
  # dbt's Rust 1.96 strips macOS dylibs into images that macOS 27 refuses to load (UP-152), so
  # every proc macro fails with "can't find crate". Rust 1.98 fixes it. The system strip below
  # still strips the binary.
  if [ "$(uname -s)" = Darwin ]; then
    export CARGO_PROFILE_RELEASE_STRIP=false
  fi
  rustup toolchain install
  BIGQUERY_ADBC_DBT_IDENTIFIER=$identifier \
    cargo build --release --locked --bin dbt --target-dir "$work/target"
)

# Not named dbt, so that it can sit beside dbt Labs' dbt on PATH.
binary=$stage/dbt-bigquery-adbc$exe
cp "$work/target/release/dbt$exe" "$binary"
# MSVC writes a Windows binary's debug information to a separate .pdb, leaving nothing to strip.
if [ -z "$exe" ]; then
  strip "$binary"
fi
if [ "$(uname -s)" = Darwin ]; then
  # Stripping invalidates the linker's ad-hoc signature, and arm64 macOS kills unsigned binaries.
  codesign --force --sign - "$binary"
fi
cp "$source_dir/LICENSE" "$stage/licenses/dbt/"
cp "${patches[@]}" "$stage/licenses/dbt/patches/"

reported=$("$binary" --version)
if [ "$reported" != "dbt $identifier" ]; then
  echo "error: dbt --version reported '$reported', expected 'dbt $identifier'" >&2
  exit 1
fi

# dbt loads its driver only to connect. The smoke profile's key makes this driver fail with an error
# that names one of its options, before sending a request, so the error proves that dbt loaded this
# driver and passed it options. A release build downloads the driver first. The fresh cache makes it
# download every time, except on Windows, whose cache folder cannot be moved.
smoke=$work/smoke
rm -rf "$smoke"
mkdir -p "$smoke/cache"
cp "$root"/tools/dbt-build/smoke/*.yml "$smoke/"
if (
  cd "$smoke"
  export DO_NOT_TRACK=1 HOME=$smoke/cache XDG_CACHE_HOME=$smoke/cache
  "$binary" debug --project-dir . --profiles-dir . --log-path logs --no-version-check
) > "$smoke/output.txt" 2>&1; then
  echo "error: dbt debug connected with a key that cannot work" >&2
  exit 1
fi
if ! grep -F -q bigquery.allow_untrusted_endpoint "$smoke/output.txt"; then
  cat "$smoke/output.txt" >&2
  echo "error: dbt debug did not reach this repository's driver" >&2
  exit 1
fi

if [ -n "$exe" ]; then
  archive=$output/$name.zip
  windows_tar -a -c -f "$(cygpath -m "$archive")" -C "$(cygpath -m "$work/stage")" "$name"
else
  archive=$output/$name.tar.gz
  tar -czf "$archive" -C "$work/stage" "$name"
fi
echo "$archive"
