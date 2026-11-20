<img src="https://raw.githubusercontent.com/mastmq/.github/main/assets/mark-256.png" alt="mast" width="88" align="right">

# bench

Part of [mast](https://mastmq.github.io/), a multi-tenant MQTT broker built on core NATS.

Load and latency benchmarks for [mast](https://github.com/mastmq/mast). Any MQTT broker works; nothing here is mast-specific.

## Why not an off-the-shelf tool

Two reasons, both learned by trying.

**Pacing.** Most benchmark tools sleep between sends. That makes a slow broker look fast: the loop simply issues fewer messages, measured latency stays flat, and the number that matters — how far behind the intended rate the system fell — vanishes. This paces against a fixed schedule instead, so a backlog shows up as latency rather than as a quietly reduced rate. The name for the thing being avoided is coordinated omission.

**Knowing what failed.** An ad-hoc run against a real cluster reported zero messages and looked like a broker fault; the real cause was `unknown option '-s'` in a CLI flag. A harness you can read is worth more than one you have to trust.

## Scenarios

```console
$ mastbench connect    --broker tcp://broker:1883 --clients 5000 --concurrency 100
$ mastbench throughput --broker tcp://broker:1883 --publishers 50 --rate 200 --subscribers 50
$ mastbench fanout     --broker tcp://broker:1883 --subscribers 2000 --rate 20
```

**connect** opens N connections as fast as it can and holds them. This is the scenario that matters when replacing a broker, because the cutover is itself a reconnect storm: everything that was connected arrives at once. It reports connections per second and, while holding, lets you watch steady-state memory rather than the peak during the dial.

**throughput** drives a target rate and reports what arrived and how late. Latency is measured from a timestamp inside the payload, so it covers the whole path — publisher, broker, subscriber — rather than the local socket write.

**fanout** is one publisher to many subscribers. It asks a different question from throughput: a broker comfortable with 10k messages a second across a hundred subscribers can struggle badly with one publisher and ten thousand, because the per-message work is the fan-out, not the parse.

Every scenario takes `--qos 0|1|2` and `--json`.

## More than one generator

One process runs out of CPU, sockets or memory well before a broker does, so a result from one process is the generator's ceiling rather than the broker's. Every scenario can be split over several processes or pods with `--workers`:

```console
$ mastbench throughput --broker tcp://broker:1883 --publishers 40 --subscribers 40 --rate 100 --workers 4 --worker-index 1 &
$ mastbench throughput --broker tcp://broker:1883 --publishers 40 --subscribers 40 --rate 100 --workers 4 --worker-index 2 &
$ mastbench throughput --broker tcp://broker:1883 --publishers 40 --subscribers 40 --rate 100 --workers 4 --worker-index 3 &
$ mastbench throughput --broker tcp://broker:1883 --publishers 40 --subscribers 40 --rate 100 --workers 4 --worker-index 0
```

Counts are totals for the whole run: each worker takes an even share of the publishers, subscribers or connections, and client ids stay the same as in a single-process run, so two workers never collide. Every worker gets the same flags; only `--worker-index` differs. In `fanout` the one publisher is on worker 0 and the subscribers are shared.

The workers coordinate through the broker being measured, on control topics under `bench/control/<run-id>` (`--run-id`, defaulting to `--prefix`). Each one connects its subscribers and announces it is ready; worker 0 waits for all of them and then says go, so every subscriber in the run is listening before the first publish anywhere. At the end each worker sends its counts and its latency histogram to worker 0, which merges them and prints the one result; the others print a line to stderr saying they handed over. A worker that never shows up fails the run after `--rendezvous-timeout` instead of producing a smaller result.

Latency is merged from histograms, not from each worker's percentiles. A p99 of p99s is not a p99 of anything. The histogram reports each percentile at most 0.8% above the true value.

A latency is only as good as the agreement between the clock that stamped the message and the clock that reads it. By default a worker therefore measures latency only on messages it published itself and still counts every delivery for loss; the result says how many deliveries the latency figures cover. When every worker reads the same clock, as processes on one host do, `--trust-clocks` measures all of them. Pods on different nodes are only as close as their NTP sync, so leave it off there.

`deployments/job-workers.yaml` runs this as an Indexed Job: Kubernetes gives each pod its index in `JOB_COMPLETION_INDEX`, which `mastbench` reads as `--worker-index`. `just smoke-workers` runs a short split run against a local broker.

## Reading the output

```
throughput 10pub x200/s -> 5sub qos0 against tcp://broker:1883
  duration   10.005s
  clients    15
  sent       20000 (1999/s)
  delivered  100000 of 100000 expected
  loss       0.00%
  latency    p50 744µs  p95 2.324ms  p99 3.953ms  max 13.014ms
```

`expected` is deliveries, not publishes: with five subscribers one publish is five deliveries. Comparing against `sent` would report a 400% surplus rather than no loss, which is exactly the bug this field exists to prevent.

Percentiles, not averages. A mean of 3ms is compatible with one message in a hundred taking a second, and it is that message somebody gets paged about.

## Running against a cluster

Run it inside the cluster. A `kubectl port-forward` funnels every client through one tunnel, so you end up measuring the tunnel.

```console
$ kubectl -n <namespace> apply -f deployments/job.yaml
$ kubectl -n <namespace> logs -f job/mastbench
```

When one pod is not enough, `deployments/job-workers.yaml` spreads the same run over several, and pod 0 prints the merged result:

```console
$ kubectl -n <namespace> apply -f deployments/job-workers.yaml
$ kubectl -n <namespace> logs -f -l job-name=mastbench-workers,batch.kubernetes.io/job-completion-index=0
```

Two cautions worth reading before pointing this at a shared environment.

If the broker authenticates over HTTP, every CONNECT reaches that service, and a connection storm is a load test of the auth service rather than the broker. Check what it is sized for first — mast's own deployment sits behind one limited to 10m of CPU, which a few hundred connections a second will flatten. Use an unauthenticated internal listener for connection-scale work if there is one.

And a benchmark run against a shared namespace is visible to everyone else in it. `--prefix` exists so your clients are identifiable in someone else's logs.
