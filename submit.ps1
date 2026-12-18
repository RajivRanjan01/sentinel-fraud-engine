$ErrorActionPreference = 'Stop'
foreach ($topic in 'transactions.raw','transactions.dlq','fraud.alerts') {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 6 --replication-factor 1
    if ($LASTEXITCODE) { throw "Kafka topic setup failed. Check docker compose logs kafka" }
}
docker compose cp ./fraud-detection-flink-job/target/sentinel.jar flink-jobmanager:/tmp/sentinel.jar
if ($LASTEXITCODE) { throw "Cannot copy job" }
docker compose exec -T flink-jobmanager flink run -d -p 3 '-Dstate.backend.rocksdb.timer-service.factory=HEAP' /tmp/sentinel.jar
if ($LASTEXITCODE) { throw "Submission failed" }
