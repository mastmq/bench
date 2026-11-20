# bench

Load and latency benchmarks for MQTT brokers. Named for mast, but **nothing here is mast-specific** — it runs against any broker, and keeping it that way is the point. A benchmark that only measures your own broker measures nothing.

Go, module `github.com/mastmq/bench`, binary `mastbench`.

## Why this exists instead of an off-the-shelf tool

Both reasons were learned by trying.

**Coordinated omission.** Most benchmark tools sleep between sends. That makes a slow broker look fast: the loop issues fewer messages, measured latency stays flat, and the number that actually matters — how far behind the intended rate the system fell — disappears. `internal/infra/load` paces against a **fixed schedule**, so a backlog shows up as latency rather than as a quietly reduced rate.

**If you change the pacing to sleep-between-sends, you have deleted the reason this tool exists.**

**Knowing what failed.** An ad-hoc run against a real cluster reported zero messages and looked like a broker fault. The real cause was `unknown option '-s'` in a CLI flag. A harness you can read beats one you have to trust.

## Correctness rules for the reporting

**`expected` counts deliveries, not publishes.** With five subscribers, one publish is five deliveries. Comparing arrivals against `sent` reports a 400% surplus rather than no loss. That field exists specifically to prevent that bug — do not "simplify" it away.

**Percentiles, never averages.** A mean of 3ms is perfectly compatible with one message in a hundred taking a second, and it is that message somebody gets paged about. Report p50/p95/p99/max.

**Latency is measured from a timestamp inside the payload**, so it covers publisher → broker → subscriber, not the local socket write.

**Merge histograms, never percentiles.** A run split over several workers (`--workers`) is merged on worker 0 from each worker's counts and latency histogram (`internal/domain/report`, `Histogram` and `Merge`). Averaging per-worker p99s, or taking the worst, produces a number no run had. The histogram is log-linear with 8 bits of precision: values under 256ns are exact and a percentile is reported at most 1/128 above the truth. It also replaced the raw sample slice, which was preallocated at subscribers × rate × duration and was one of the things that made a single generator give up first.

**`expected` is computed after the merge.** Every message from any worker reaches every subscriber on every worker, so it is total sent × total subscribers. A worker's own sent × its own subscribers is wrong by a factor of the worker count.

**Latency only from the clock that stamped it.** The payload carries the publishing worker's index after the timestamp. A worker records latency only for its own messages unless `--trust-clocks` is set, and counts every delivery for loss either way. Pods on different nodes disagree by whatever NTP leaves, and that would show up as broker latency. The report notes how many deliveries the latency covers.

**A worker without publishers still waits out the run.** In `fanout` only worker 0 publishes. The others once returned from `publish` at once and took their count three seconds in, which reported a clean run as 42% loss.

## Coordinating workers

`internal/infra/coord` uses the broker under test as the only channel: control topics under `bench/control/<run-id>`, so a split run needs nothing a single one did not. Workers repeat their ready and result messages until worker 0 confirms with go and done. Repeating rather than retaining is deliberate: pods start in any order, and a broker under test may not keep retained messages. Worker 0 refuses a worker that announces a different `--workers`, and fails the run naming the missing workers after `--rendezvous-timeout`, because a run missing a worker has produced a wrong result, not a smaller one. Client ids come from the global index (`internal/domain/shard`), so they are the same whether a run used one process or ten.

The coordination tests run against an in-process mochi broker, which is the one reason mochi is in `go.mod`. It is a test dependency, not a sign that the harness has become mast-specific.

## The three scenarios ask different questions

| Scenario | Question |
| --- | --- |
| `connect` | how fast can N connections be established, and what does steady-state memory look like while they are held |
| `throughput` | at a driven rate, what arrived and how late |
| `fanout` | one publisher to many subscribers |

`connect` is the one that matters when replacing a broker: the cutover *is* a reconnect storm, because everything that was connected arrives at once. It reports connections per second, and holding the connections is what lets you watch steady-state memory rather than the peak during the dial.

`fanout` is not a variant of `throughput`. A broker comfortable with 10k msg/s across a hundred subscribers can struggle badly with one publisher and ten thousand, because the per-message work is the fan-out, not the parse.

Every scenario takes `--qos 0|1|2` and `--json`. New scenarios keep both.

## Running it honestly

**Run it inside the cluster.** A `kubectl port-forward` funnels every client through one tunnel, so you measure the tunnel. `deployments/job.yaml` is there for this.

**If the broker authenticates over HTTP, a connection storm is a load test of the auth service, not the broker.** mast's own deployment sits behind one limited to 10m of CPU, which a few hundred connections per second will flatten. Use an unauthenticated internal listener for connection-scale work if the broker has one, and say which you used when reporting a number.

**One generator is not the broker's ceiling.** The first results had the generator pod giving up while the broker sat near 200m of CPU. Use `--workers` (`deployments/job-workers.yaml`) before reading any figure as where a broker stops.

**On one host, stay under about 16k clients in total.** macOS gives every outgoing connection a port from one shared range of 16,384, whatever the destination. Past it, dials wait out their timeout instead of failing fast, so a run reports a steady loss of connections that looks exactly like a broker limit — it was taken for one, and a wrong fix was built for it. `--sub-broker` and `--workers` do not change this: every process on the host draws from the same range.

**A namespace LimitRange can throttle the generator without saying so.** `deployments/job.yaml` sets an explicit CPU limit because the namespace it first ran in injected 200m onto any container without one, and a bench pod at 200m reported a p99 of a second against a broker sitting at 30m of CPU. Check the pod's effective limits (`kubectl get pod -o jsonpath='{.spec.containers[0].resources}'`) before trusting a tail, and check the broker's too: the mast chart sets a request and no limit, so it gets the same default.

**Comparing two builds locally needs an idle gap between runs.** Storming a fresh core-plus-edges cluster within seconds of killing the previous one produced 319/8,000 connections on one run and 8,000/8,000 on the next, on whichever build ran second, and that is how RESULTS.md came to record a 6.5× regression that did not exist. Kill the previous brokers by exact name and verify they are gone, start the core and then each edge behind a health check, let `TIME_WAIT` drain, wait a minute, then storm. A result that does not reproduce after the gap was measuring the teardown.

**A run against a shared namespace is visible to everyone else in it.** `--prefix` exists so your clients are identifiable in someone else's logs. Use it.

## RESULTS.md

Records real runs. Its existing entries include a correction — the first headline number was wrong, and the note explaining why is more valuable than the number was. Keep that habit: when a result turns out to be measuring the harness, the tunnel or the auth service, write down what it was actually measuring rather than quietly replacing the figure.

Always record the broker version, the shape it was running in, where the load generator ran, and the QoS.

## Layout and tooling

Same conventions as `mastmq/mast`: `cmd/` → `internal/cmd` → `internal/domain` (pure) + `internal/infra` (I/O), golangci-lint v2 with `default: all`, `just test` / `just lint` / `just smoke`.

`just smoke` runs a short `connect` and `throughput` pair against `tcp://127.0.0.1:1883`, which is the fastest way to confirm a change did not break the harness itself. `just smoke-workers` does the same split over several local processes.

## Conventions

Conventional commits, body in prose explaining why. Markdown one paragraph per line.
