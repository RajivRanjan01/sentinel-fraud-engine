# SentinelPay

A local fraud monitoring lab for tokenized payments. A 202 means Kafka acknowledged the transaction. Fraud review runs asynchronously. AUTO_BLOCKED is a case label only. No payment network or issuer is connected.

~~~mermaid
flowchart LR
 Client --> API[Ingestion 8082]
 API --> Redis
 API --> Raw[Kafka transactions.raw]
 API --> DLQ[transactions.dlq]
 Raw --> Job[Flink keyed by card]
 Job --> RocksDB
 Job --> Alerts[Kafka fraud.alerts]
 Alerts --> Cases[Cases 8083]
 Cases --> PostgreSQL
 Cases --> Redis
 Cases -->|SSE| Desk[Risk desk]
 Desk -->|PATCH| Cases
~~~

~~~mermaid
sequenceDiagram
 participant Client
 participant API
 participant Kafka
 participant Flink
 participant Cases
 participant DB
 participant Desk
 Client->>API: Payment and idempotency key
 API->>API: Reserve key in Redis
 API->>Kafka: Publish by card token
 API-->>Client: 202 or duplicate 409
 Kafka->>Flink: Raw transaction
 Flink->>Flink: Wait for watermark and update state
 Flink->>Kafka: One masked event per triggered rule
 Kafka->>Cases: Deliver at least once
 Cases->>DB: Insert unique case and audit in one transaction
 Cases-->>Desk: SSE after commit
 Desk->>Cases: Resolve case
 Cases->>DB: Lock row, change status and append audit
~~~

## Java 21 reactor

Build all seven modules with JDK 21. The Spring Boot services, DLQ CLI, virtual-thread load generator and integration tests target Java 21. The event contracts and Flink job target Java 17 bytecode to run inside the Flink 1.20.5 Java 17 image. Only the browser dashboard uses JavaScript.

| Module | Responsibility |
|---|---|
| common-events | Shared transaction and alert records, masking |
| transaction-ingestion-service | HTTP validation, Redis reservation and Kafka publication |
| fraud-detection-flink-job | Event-time risk rules and checkpointed keyed state |
| alert-management-service | Case lifecycle, Flyway, OTP, SSE and analyst UI |
| dlq-replay-cli | Inspect one Kafka offset and optionally resubmit over HTTP |
| load-generator | Paced synthetic payments with virtual threads |
| integration-tests | Disposable PostgreSQL 16, Redis 7 and Kafka 3.8.0 via Testcontainers |

Start Docker Desktop before Maven. Testcontainers uses random host ports and removes its temporary containers. Tests cover both migrations, append-only audit enforcement, duplicate case delivery, OTP expiry and lockout, exact-offset DLQ selection and replay to a loopback HTTP fixture. The Flink MiniCluster test runs in the job module. The live smoke script separately exercises the Compose stack.

## Run on Windows

Use Docker Desktop in Linux container mode, Maven 3.9 and JDK 21. Skip the clone and directory change if already in the repository root. Set JAVA_HOME to your JDK 21 installation and ensure java and mvn are on PATH. Check for conflicting local services on ports 15432, 6379, 9092, 8081, 8082, 8083 and 8085.

~~~powershell
git clone https://github.com/RajivRanjan01/sentinel-fraud-engine.git
Set-Location sentinel-fraud-engine
java -version
mvn -v
mvn -B clean verify
docker compose up -d
docker compose ps
Invoke-RestMethod http://127.0.0.1:8081/overview
~~~

Wait for a registered TaskManager and Kafka startup. Submit once per fresh cluster. Check the Flink dashboard at http://127.0.0.1:8081 before resubmitting. The script creates the three topics, copies the shaded JAR and runs Flink at parallelism 3 for six Kafka partitions with heap timers and RocksDB keyed state. This version changes the keyed state layout. Start a fresh job from retained Kafka records when upgrading the demo. Do not restore a previous state snapshot.

~~~powershell
.\submit.ps1
Invoke-RestMethod http://127.0.0.1:8081/jobs/overview
~~~

Open two PowerShell windows in the same folder. Run one command per window and keep them open.

~~~powershell
java -Xmx384m -XX:ActiveProcessorCount=4 -jar .\transaction-ingestion-service\target\transaction-ingestion-service-1.0.0-SNAPSHOT.jar
~~~

~~~powershell
java -Xmx256m -XX:ActiveProcessorCount=2 -jar .\alert-management-service\target\alert-management-service-1.0.0-SNAPSHOT-exec.jar
~~~

Open http://127.0.0.1:8083 for the desk and http://127.0.0.1:8085 for Kafka UI. In your original terminal run the following. The demo sends normal traffic, retries an identical key, triggers a burst, jumps 40 degrees in one second and spends 100 after five payments of 10. It advances event time with a final payment. Allow another 10Ã¢â‚¬â€œ20 seconds for idle partitions.

~~~powershell
Invoke-RestMethod http://127.0.0.1:8082/actuator/health
Invoke-RestMethod http://127.0.0.1:8083/actuator/health
. .\demo.ps1
$api='http://127.0.0.1:8083/api/v1/alerts'
Invoke-RestMethod "${api}?page=0&size=30"
Invoke-RestMethod "${api}?maskedCardNumber=3003"
~~~

The dot-sourced demo defines Send-Payment using Invoke-RestMethod. To try each rule manually after that run, use fresh timestamps and tokens.

~~~powershell
$start=[DateTime]::UtcNow
$run=[guid]::NewGuid().ToString()
Send-Payment 1111 0
Send-Payment 1111 0 # expected 409
0..3 | ForEach-Object { Send-Payment 2222 $_ }
Send-Payment 3333 0
Send-Payment 3333 1 10 40
0..4 | ForEach-Object { Send-Payment 4444 $_ }
Send-Payment 4444 5 100
Start-Sleep 12
Send-Payment 5555 12
~~~

For streaming, leave this command running in another terminal. Use Ctrl+C to disconnect. curl.exe avoids PowerShell response buffering.

~~~powershell
curl.exe -N http://127.0.0.1:8083/api/v1/alerts/stream
~~~

Verify the demo burst with a one-time code. Issue once, then verify within 180 seconds. Three incorrect guesses lock the challenge until expiry. Analyst decisions are final. Use CLEARED or CONFIRMED_FRAUD.

~~~powershell
$api='http://127.0.0.1:8083/api/v1/alerts'
$pending=Invoke-RestMethod "${api}?status=PENDING_VERIFICATION&maskedCardNumber=2002"
$id=$pending[0].id
$otp=Invoke-RestMethod "$api/$id/verify-otp" -Method Post -ContentType application/json -Body '{}'
Invoke-RestMethod "$api/$id/verify-otp" -Method Post -ContentType application/json -Body (@{code=$otp.demoCode}|ConvertTo-Json)
(Invoke-RestMethod "$api/$id").history
$blocked=Invoke-RestMethod "${api}?status=AUTO_BLOCKED&maskedCardNumber=3003"
Invoke-RestMethod "$api/$($blocked[0].id)/decision" -Method Patch -ContentType application/json -Body '{"status":"CONFIRMED_FRAUD"}'
~~~

Stop both Java processes with Ctrl+C. Run docker compose down to remove containers. PostgreSQL and checkpoint volumes persist. The Kafka and Redis containers are disposable. For diagnostics run docker compose logs --tail 80 and inspect Flink exceptions and checkpoints. Use mvn -B clean test for all tests or mvn -B -pl integration-tests -am test for container checks and its dependencies. No parent install is needed.

## Design and operational limits

- Flink manages keyed state, timers and coordinated snapshots. A plain Kafka listener would need explicit partition recovery and event ordering. The job and shared contracts target Java 17 for the container. Services target Java 21. RocksDB trades serialization and disk IO for lower heap pressure. Incremental checkpoints run every 10 seconds on a shared local volume. Use durable remote storage and explicit restore procedures for production.
- Five seconds of bounded disorder are allowed. Transactions at or behind the watermark are dropped. During silence the final seconds remain buffered until newer data arrives. For the six overlapping 60-second windows aligned every 10 seconds, the earliest window containing the current transaction contains the most preceding transactions. Comparing the third previous timestamp with that window start detects a fourth hit without six counters and six expiry timers per card. It also compares consecutive coordinates by Haversine speed above 900 km/h and checks spend above four times the prior EMA after five samples. EMA weight is 0.2. State expires after seven days of processing-time inactivity. Use a single currency per card.
- Velocity scores 70, travel 90 and spend 65. Amounts of 1000 or more add 15, capped at 100. Scores 60Ã¢â‚¬â€œ84 require verification and 85+ require analyst intervention. A unique transaction and rule pair absorbs duplicate deliveries. Each Kafka poll inserts cases and their initial audit entries in one PostgreSQL statement. Only newly inserted cases generate SSE events after commit. Flyway owns the schema. JDBC handles conflict inserts and row locking. PostgreSQL rejects updates, deletes and truncation of audit history. SSE is local to one service instance.
- KRaft avoids a separate ZooKeeper deployment. One broker gives no redundancy. Redis SETNX reserves each key for 24 hours from acquisition. A successful Kafka acknowledgement keeps that reservation without another Redis round trip. Publication failure releases it. Redis and Kafka commits are independent, so failures between them can produce retries. DLQ delivery is best effort during broker outages.
- Use synthetic tokens ending in four digits only. Ingestion, raw Kafka, DLQ and keyed state handle the original token. Alert fields are masked. Masking alone does not establish PCI compliance. Local demo credentials, unauthenticated analyst access and returning demoCode are unsuitable for public deployment. Add identity, authorization, TLS, secret management and out-of-band OTP delivery before exposure.

## Operations

Inspect a DLQ partition and offset first. Replay only after checking the original key was the transaction ID, the original did not succeed and the timestamp is still usable. A stale replay may miss the watermark. The CLI never commits consumer offsets.

~~~powershell
$cli = '.\dlq-replay-cli\target\dlq-replay-cli-exec.jar'
java -jar $cli 0 0
java -jar $cli 0 0 --replay-id REPLACE_WITH_INSPECTED_ID
~~~

Use host Prometheus with deploy/prometheus/prometheus.yml. Import deploy/grafana/sentinel.json with Prometheus as the default data source. Both services expose /actuator/prometheus.
### Java virtual-thread load test

Run against the local stack only. Arguments are target requests per second, duration in seconds and optional warmup seconds (default 0, maximum 120). Warmup uses a separate run ID and up to 400 TPS on the same client. Start small and watch CPU, Kafka lag and checkpoints. Each 100-payment group mixes normal traffic, a six-payment burst, a travel pair and a six-payment sequence ending in a tenfold spend increase. The live demo creates persistent synthetic cases.

The generator waits for one of 64 in-flight slots instead of discarding scheduled payments. Accepted TPS divides HTTP 202 responses by elapsed wall time including drain. Latency runs from each scheduled send time through response completion, including slot waits, scheduler delay, serialization and HTTP. Check both throughput and latency. Zero drops alone can hide a growing queue. They do not measure alert delivery. A nonzero exit indicates dropped or failed requests.

~~~powershell
$load = '.\load-generator\target\load-generator-exec.jar'
java -jar $load 20 5
java -Xmx256m -jar $load 1050 60 20
~~~

### Measured performance

The final local run accepted **63,000 of 63,000 payments at 1,047.80 TPS**. Each payment was an individual HTTP request. HTTP 202 follows Kafka acknowledgement with acks=all and a 5 ms producer linger. There were no client retries in the generator.

|Run|Target TPS|Seconds|Accepted|Accepted TPS|p50 ms|p95 ms|p99 ms|Failures|Dropped|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|Original cold burst|1000|2|256|75.97|1861.79|2731.59|2806.25|0|1744|
|Ingestion tuning, early run|1000|15|15000|851.01|3592.83|4149.93|4209.84|0|0|
|Final warmed stack|1050|60|63000|1047.80|73.65|1378.31|1693.23|0|0|

The original generator excluded discarded requests from latency. The revised generator includes scheduling delay. Durations and warmup differ, so these rows are observations rather than a controlled speedup comparison.

The final run used JDK 21 on Windows with an i7-1165G7, Docker Desktop and the services sharing one laptop. The services were already warm. The generator sent 8,000 additional warmup payments over 20 seconds before measurement. The table excludes those payments. This is an average over one minute. Tail latency exceeded one second and cold starts can fall below target. Longer deployments require separate capacity tests.

After the run, wait eight seconds and send one extra payment to advance the watermark in a quiet lab. Allow idle partitions to time out. The extra payment has a separate run ID.

~~~powershell
Start-Sleep 8
java -jar $load 1 1
Start-Sleep 12
$run = Read-Host 'Paste the measurement UUID printed by the generator'
$run = [guid]::Parse($run).ToString()
docker compose exec -T postgres psql -U sentinel -d sentinel_fraud -c "select triggered_rule,count(*) from fraud_alerts where transaction_id like '$run-%' group by triggered_rule"
~~~

For measurement bf39e01f-cd80-4af0-8acd-8470d989d9d7, PostgreSQL held all 5,040 expected cases across 630 groups. The six velocity positions each appeared 630 times, along with 630 travel alerts and 630 spend spikes. Both Kafka groups showed zero lag across all six partitions after drain. Flink sorts payments sharing a millisecond by their full event timestamp before applying the rules. Filter by run ID because earlier synthetic cases remain in the database.

## End-to-end verification

After startup, run `.\smoke.ps1` from the root with no concurrent load generator. It creates synthetic cases, resolves two of its own cases and checks both audit histories. The live stack is required. See [release notes](CHANGES.md) for packaging changes.
