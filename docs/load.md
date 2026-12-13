# Measuring the worker report path

Run these commands separately on the same idle host with Go, Docker Compose and the project prerequisites installed.

```sh
make bench ARGS="-workers 100 -rounds 5 -mode staggered"
make bench ARGS="-workers 100 -rounds 5 -mode burst"
```

The wrapper creates a disposable PostgreSQL database named for a random run. The command accepts only its matching loopback connection, checks for existing tables, and claims the database before the controller can open it. The wrapper removes the benchmark Compose stack and volume on exit. Keep the interactive demo separate.

## What runs

Seed worker sessions in one transaction and keep generated tokens in memory. Each worker reports an empty inventory every two seconds with a one-second deadline. The generated client calls the real authenticated gRPC server over one loopback connection capped at 32 concurrent streams. Accepted reports update the PostgreSQL snapshot and run reconciliation. The run includes initial connection setup and excludes database bootstrap, registration and Docker workload creation.

Use 1 to 1,000 workers and 1 to 30 rounds. Staggered mode spaces calls evenly through each window. Burst mode schedules them together at the start. Each worker waits for its previous result. Scheduling follows the original clock even after a slow response.

## Reading a trial

- Compare completed calls with attempts, deadline misses and other errors. A timeout leaves the commit outcome unknown. The command counts a success only after checking the reply identity and sequence.
- Rates use the full scheduled windows plus any final overrun. Successful RPC p99 is the nearest rank among successful calls. A fast p99 with many dropped calls is a failed trial. Generator lag p99 measures delay before each call was issued.
- Begin with 10 workers, then 100, 250, 500 and 1,000. Stop increasing load once successful p99 reaches 500 ms or a request fails. Repeat both arrival patterns at the last healthy step. Record host resources, Go and PostgreSQL versions, exact command and every counter.

The controller serializes updates and writes one JSON snapshot per commit. By default, each commit can include up to 32 reports already waiting for the store. With `-batch=false` each report commits separately. Repeat the same trace both ways to isolate the change. Worker count affects both the arrival rate and transaction size. Check generator lag, host utilization, connection queues and database waits before attributing saturation. This test covers empty worker reports. It cannot establish deployment throughput, resilience during mixed traffic or production cluster capacity.
