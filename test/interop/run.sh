#!/bin/sh
set -eu

# Requires a fresh database, Node dependencies, the Python SDK dependencies, and Go, Rust, Bun.
# Set TAMMARPG_INTEROP_DATABASE to the test database and use the usual PG* connection variables.
: "${TAMMARPG_INTEROP_DATABASE:?set TAMMARPG_INTEROP_DATABASE to a fresh test database}"
case "$TAMMARPG_INTEROP_DATABASE" in
    *[!a-zA-Z0-9_-]*) printf '%s\n' 'Expected a database name, not a connection string' >&2; exit 2 ;;
esac
export PGDATABASE="$TAMMARPG_INTEROP_DATABASE"
export PGHOST=${PGHOST:-127.0.0.1} PGPORT=${PGPORT:-5432} PGUSER=${PGUSER:-$(id -un)}

test_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$test_dir/../.." && pwd)
query() { psql -XqAt -v ON_ERROR_STOP=1 "$@"; }

empty=$(query <<'SQL'
SELECT NOT EXISTS (
    SELECT FROM pg_namespace WHERE nspname NOT IN ('pg_catalog', 'pg_toast', 'information_schema', 'public')
      AND nspname !~ '^pg_(toast_)?temp_'
) AND NOT EXISTS (
    SELECT FROM pg_class WHERE relnamespace = 'public'::regnamespace
) AND NOT EXISTS (
    SELECT FROM pg_proc WHERE pronamespace = 'public'::regnamespace
);
SQL
)
if [ "$empty" != t ]; then
    printf 'Database %s must be empty before this test installs the schema\n' "$PGDATABASE" >&2
    exit 2
fi

scratch=$(mktemp -d "${TMPDIR:-/tmp}/tammarpg-interop.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
npm --prefix "$root" run build
"${GO:-go}" -C "$root/sdk/go" build -o "$scratch/go" "$test_dir/interop.go"
# Build the Rust test in scratch space so Cargo can write a lockfile there.
mkdir -p "$scratch/test/interop" "$scratch/sdk"
cp "$test_dir/Cargo.toml" "$test_dir/interop.rs" "$scratch/test/interop/"
ln -s "$root/sdk/rust" "$scratch/sdk/rust"
target=${CARGO_TARGET_DIR:-$scratch/target}
mkdir -p "$target"
target=$(CDPATH= cd -- "$target" && pwd)
"${CARGO:-cargo}" build --quiet --manifest-path "$scratch/test/interop/Cargo.toml" --target-dir "$target"
export PYTHONPATH="$root/sdk/python/src${PYTHONPATH:+:$PYTHONPATH}" PYTHONDONTWRITEBYTECODE=1

run_sdk() {
    sdk=$1
    shift
    case "$sdk" in
        node) "${NODE:-node}" "$test_dir/interop.mjs" "$@" ;;
        bun) "${BUN:-bun}" "$test_dir/interop.mjs" "$@" ;;
        python) PYTHONOPTIMIZE=0 "${PYTHON:-python3}" "$test_dir/interop.py" "$@" ;;
        go) "$scratch/go" "$@" ;;
        rust) "$target/debug/tammarpg-interop" "$@" ;;
    esac
}

query -f "$root/sql/install.sql" >/dev/null
sdks='node bun python go rust'
# The lane IDs exceed JavaScript's safe integer range.
lane=9007199254740993
for producer in $sdks; do
    for method in bulk auto; do
        query -c "INSERT INTO tammarpg.lane(lane_id) VALUES($lane)" >/dev/null
        for consumer in $sdks; do
            [ "$consumer" != "$producer" ] || continue
            query -c "SELECT tammarpg.create_consumer_group($lane,'$consumer')" >/dev/null
        done
        run_sdk "$producer" "$method" "$lane"
        frames=$(query -c "SELECT count(DISTINCT pack_id) FROM tammarpg.shared_event WHERE lane_id=$lane AND frame_index IS NOT NULL")
        if [ "$frames" != 2 ]; then
            printf '%s %s stored %s compressed frames, expected 2\n' "$producer" "$method" "$frames" >&2
            exit 1
        fi
        for consumer in $sdks; do
            [ "$consumer" != "$producer" ] || continue
            run_sdk "$consumer" read "$lane" "$consumer"
            settled=$(query <<SQL
SELECT (SELECT count(*) FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='acked'),
       (SELECT coalesce(sum(p.item_count),0) FROM tammarpg.consumer_pack p WHERE p.group_id=g.group_id AND p.state='acked')
FROM tammarpg.consumer_group g WHERE g.lane_id=$lane AND g.group_name='$consumer';
SQL
)
            if [ "$settled" != '64|64' ]; then
                printf '%s %s -> %s settled %s split and packed deliveries, expected 64|64\n' \
                    "$producer" "$method" "$consumer" "$settled" >&2
                exit 1
            fi
            printf 'PASS %s %s -> %s\n' "$producer" "$method" "$consumer"
        done
        lane=$((lane + 1))
    done
done
