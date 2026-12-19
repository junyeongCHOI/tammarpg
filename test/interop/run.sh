#!/bin/sh
set -eu

# Requires a fresh database, Node dependencies, the Python SDK dependencies, and Go, Rust, Bun.
# Set TAMMARPG_INTEROP_DATABASE to the test database and use the usual PG* connection variables.
# TAMMARPG_INTEROP_SDKS limits the run to a subset, for example "node bun python".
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
sdks=${TAMMARPG_INTEROP_SDKS:-node bun python go rust}
case " $sdks " in *" go "*)
    "${GO:-go}" -C "$root/sdk/go" build -o "$scratch/go" "$test_dir/interop.go" ;;
esac
case " $sdks " in *" rust "*)
    # Build the Rust test in scratch space so Cargo can write a lockfile there.
    mkdir -p "$scratch/test/interop" "$scratch/sdk"
    cp "$test_dir/Cargo.toml" "$test_dir/interop.rs" "$scratch/test/interop/"
    ln -s "$root/sdk/rust" "$scratch/sdk/rust"
    target=${CARGO_TARGET_DIR:-$scratch/target}
    mkdir -p "$target"
    target=$(CDPATH= cd -- "$target" && pwd)
    "${CARGO:-cargo}" build --quiet --manifest-path "$scratch/test/interop/Cargo.toml" --target-dir "$target" ;;
esac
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
# The lane IDs exceed JavaScript's safe integer range.
lane=9007199254740993
for producer in $sdks; do
    others=$(printf '%s\n' $sdks | grep -vx "$producer" | paste -sd, -)
    # "late" publishes before any consumer registers, naming them all as required.
    for method in bulk auto late-bulk late-auto; do
        query -c "INSERT INTO tammarpg.lane(lane_id) VALUES($lane)" >/dev/null
        case "$method" in
            late-*)
                (export TAMMARPG_INTEROP_REQUIRED="$others"; run_sdk "$producer" "${method#late-}" "$lane")
                held=$(query -c "SELECT count(*) FILTER (WHERE provisional AND paused) FROM tammarpg.consumer_group WHERE lane_id=$lane")
                expected=$(printf '%s\n' $sdks | grep -cvx "$producer")
                if [ "$held" != "$expected" ]; then
                    printf '%s %s held %s unregistered consumers, expected %s\n' "$producer" "$method" "$held" "$expected" >&2
                    exit 1
                fi
                ;;
            *)
                for consumer in $sdks; do
                    [ "$consumer" != "$producer" ] || continue
                    query -c "SELECT tammarpg.create_consumer_group($lane,'$consumer')" >/dev/null
                done
                run_sdk "$producer" "$method" "$lane" ;;
        esac
        frames=$(query -c "SELECT count(DISTINCT pack_id) FROM tammarpg.shared_event WHERE lane_id=$lane AND frame_index IS NOT NULL")
        if [ "$frames" != 2 ]; then
            printf '%s %s stored %s compressed frames, expected 2\n' "$producer" "$method" "$frames" >&2
            exit 1
        fi
        for consumer in $sdks; do
            [ "$consumer" != "$producer" ] || continue
            case "$method" in
                late-*)
                    # Earlier consumers have settled. Maintenance must keep this one's payloads.
                    query -c 'SELECT tammarpg.maintain_consumer_events()' >/dev/null
                    query -c "SELECT tammarpg.create_consumer_group($lane,'$consumer',ARRAY[]::text[])" >/dev/null ;;
            esac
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

# Exercise SDK-assisted compaction one frame at a time. SQL settles the
# acknowledged members first so each SDK's maintenance call has one frame to rewrite.
query -c 'CALL tammarpg.run_consumer_maintenance(0)' >/dev/null
frame_size() {
    query -c "SELECT octet_length(f.data) FROM tammarpg.shared_frame f
              WHERE f.remaining=1 AND f.pending=$1 AND EXISTS (
                  SELECT FROM tammarpg.shared_event e WHERE e.lane_id=$lane AND e.pack_id=f.frame_id)"
}
for compactor in $sdks; do
    query -c "INSERT INTO tammarpg.lane(lane_id) VALUES($lane);
              SELECT tammarpg.create_consumer_group($lane,'$compactor')" >/dev/null
    run_sdk node prepare-compaction "$lane" "$compactor"
    query -c 'SELECT tammarpg.maintain_consumer_events()' >/dev/null
    before=$(frame_size true)
    if [ -z "$before" ]; then
        printf '%s has no partial compressed frame pending compaction\n' "$compactor" >&2
        exit 1
    fi
    run_sdk "$compactor" compact-and-recover "$lane" "$compactor"
    after=$(frame_size false)
    if [ -z "$after" ] || [ "$after" -ge "$before" ]; then
        printf '%s expected a compacted frame smaller than %s bytes, got "%s"\n' "$compactor" "$before" "$after" >&2
        exit 1
    fi
    query -c 'SELECT tammarpg.maintain_consumer_events()' >/dev/null
    remaining=$(query -c "SELECT count(*) FROM tammarpg.shared_frame f WHERE EXISTS (
                          SELECT FROM tammarpg.shared_event e WHERE e.lane_id=$lane AND e.pack_id=f.frame_id)")
    if [ "$remaining" != 0 ]; then
        printf '%s retained %s compressed frames after the last ACK\n' "$compactor" "$remaining" >&2
        exit 1
    fi
    printf 'PASS %s frame compaction %s -> %s bytes and redrive\n' "$compactor" "$before" "$after"
    lane=$((lane + 1))
done
