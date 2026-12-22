set ignore-comments

[default]
_default:
    @just --list

# Lists open backlog items and files new ones
[group('backlog')]
mod backlog '.config/just/backlog.just'

alias bl := backlog

# Run the tests of the crates this fork patches
[group('test')]
test:
    cargo test -p hiveplane-core -p hiveplane-proxy
    cargo test -p hiveplane-operator --lib

# Check that the proxy reads the pi-native format of an omp binary (default: the omp on PATH)
[group('test')]
omp-format-check omp_bin=`command -v omp`:
    cargo build -p hiveplane-proxy
    OMP_BIN={{ quote(omp_bin) }} PROXY_BIN=target/debug/hiveplane-proxy python3 scripts/omp-format-check.py
