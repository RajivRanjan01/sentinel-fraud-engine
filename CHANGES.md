# Java 21 release notes

- Added Java modules for guarded DLQ replay, virtual-thread load generation and container integration tests.
- Replaced the old standalone utilities and moved the alert tests into integration-tests. Docker is required for the full Maven build.
- The alert service publishes a plain library JAR for integration tests and an executable JAR ending in -exec.jar. Use the executable JAR for local startup.
- The Flink runtime and shared contract bytecode remain compatible with Java 17. All reactor builds use JDK 21.
