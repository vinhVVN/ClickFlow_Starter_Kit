#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

source runtime/phase3.env

if [[ "${1:-}" == "stage" ]]; then
    file="${2:?Missing CSV name}"

    case "$file" in
        2019-Oct.csv|2019-Nov.csv|2019-Dec.csv|2020-Jan.csv|2020-Feb.csv)
            ;;
        *)
            echo "Unexpected CSV: $file"
            exit 1
            ;;
    esac

    mkdir -p data/cosmetics

    if [[ ! -f "data/cosmetics/$file" ]]; then
        TMPDIR_SOURCE=$(mktemp -d "$ROOT/data/cosmetics/.fetch.XXXXXX")
        hdfs dfs -get "/lakehouse/source/cosmetics/$file" "$TMPDIR_SOURCE/$file"
        mv "$TMPDIR_SOURCE/$file" "data/cosmetics/$file"
        rmdir "$TMPDIR_SOURCE"
    fi
fi

exec bash orchestration/phase3_worker.sh "$@"
