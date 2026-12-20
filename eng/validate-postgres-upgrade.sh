#!/usr/bin/env bash
set -euo pipefail

: "${KUBEJOB_TEST_POSTGRES:?Point KUBEJOB_TEST_POSTGRES to an isolated PostgreSQL test server with CREATEDB rights.}"
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
# Pin the former main revision, the last schema V15 baseline before PR #29.
baseline=f72f7dfe9f4a239246a5226ad744d1ed7a572c40
temp=$(mktemp -d)
database="kubejob_upgrade_$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
created=0

cleanup() {
    local status=$?
    if (( created )) && ! dotnet "$temp/current/bin/Release/net10.0/PostgresUpgrade.dll" drop "$database"; then
        echo "Failed to drop disposable PostgreSQL database $database." >&2
        status=1
    fi
    rm -rf -- "$temp"
    exit "$status"
}
trap cleanup EXIT

if ! git -C "$root" cat-file -e "$baseline^{commit}" 2>/dev/null; then
    git -C "$root" fetch --no-tags --depth=1 origin "$baseline"
fi
mkdir -p "$temp/baseline" "$temp/legacy" "$temp/current"
git -C "$root" archive "$baseline" | tar -xf - -C "$temp/baseline"

for version in legacy current; do
    cp "$root/eng/fixtures/PostgresUpgrade/"{Program.cs,PostgresUpgrade.csproj} "$temp/$version/"
    source_path="$root"
    if [[ $version == legacy ]]; then
        source_path="$temp/baseline"
    fi
    dotnet build "$temp/$version/PostgresUpgrade.csproj" --configuration Release -p:KubeJobSource="$source_path"
done

current="$temp/current/bin/Release/net10.0/PostgresUpgrade.dll"
legacy="$temp/legacy/bin/Release/net10.0/PostgresUpgrade.dll"
dotnet "$current" create "$database"
created=1
dotnet "$legacy" seed "$database" "$temp/state.json"
dotnet "$current" verify "$database" "$temp/state.json"
