default:
    @just --list

build:
    go build -o mastbench ./cmd/mastbench

test:
    go test -race -v ./... -covermode=atomic -coverprofile=coverage.out

lint:
    golangci-lint run -c .golangci.yml

tidy:
    go mod tidy

# A quick run against a broker on localhost.
smoke BROKER="tcp://127.0.0.1:1883":
    go run ./cmd/mastbench connect --broker {{ BROKER }} --clients 200 --hold 5s
    go run ./cmd/mastbench throughput --broker {{ BROKER }} --publishers 5 --rate 100 --duration 10s

# The same throughput run split across N local processes, which is the
# fastest way to confirm the coordinated mode still meets and merges. One
# host means one clock, so every delivery's latency counts.
smoke-workers BROKER="tcp://127.0.0.1:1883" N="3":
    #!/usr/bin/env bash
    set -euo pipefail
    go build -o mastbench ./cmd/mastbench
    run=smoke-$$
    for i in $(seq 1 $(({{ N }} - 1))); do
        ./mastbench throughput --broker {{ BROKER }} --publishers 6 --subscribers 6 --rate 100 \
            --duration 10s --workers {{ N }} --worker-index "$i" --run-id "$run" --trust-clocks &
    done
    ./mastbench throughput --broker {{ BROKER }} --publishers 6 --subscribers 6 --rate 100 \
        --duration 10s --workers {{ N }} --worker-index 0 --run-id "$run" --trust-clocks
    wait
