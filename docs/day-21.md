# Observability

The `AppendOnlyLogStoreClient` allows callers to put and get key-value pairs. It offers resiliency by maintaining a quorum of three nodes. To ensure that its performance does not degrade over a period of time we need to continuously track it.

The `PerformanceTest` test covers performance of `get` and `put` calls of `AppendOnlyLogStoreClient`. It captures latency distributions of these calls by repeated calling them for a certain number of times. It then asserts that the latencies honour the service level objectives of these calls.

## P99 SLO

- 99% of the `AppendOnlyLogStoreClient.get` calls must complete within 850 microseconds with latency distributions captured over 1 minute window
- 99% of the `AppendOnlyLogStoreClient.put` calls must complete within 450 microseconds with latency distributions captured over 1 minute window
