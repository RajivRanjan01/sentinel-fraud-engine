# SentinelPay source inventory

M means modified. A means added. Generated build output is excluded.

~~~text
 M alert-management-service/pom.xml
 M common-events/pom.xml
 M docker-compose.yml
 M fraud-detection-flink-job/pom.xml
 M pom.xml
 M transaction-ingestion-service/pom.xml
 M transaction-ingestion-service/src/main/java/com/sentinelpay/ingestion/exception/GlobalExceptionHandler.java
 M transaction-ingestion-service/src/main/java/com/sentinelpay/ingestion/service/TransactionProducerService.java
 M transaction-ingestion-service/src/main/resources/application.yml
 A .gitignore
 A README.md
 A alert-management-service/src/main/java/com/sentinelpay/alerts/Alerts.java
 A alert-management-service/src/main/java/com/sentinelpay/alerts/Cases.java
 A alert-management-service/src/main/java/com/sentinelpay/alerts/Otp.java
 A alert-management-service/src/main/resources/application.properties
 A alert-management-service/src/main/resources/db/migration/V1__init_fraud_alerts.sql
 A alert-management-service/src/main/resources/db/postgres/V2__protect_audit.sql
 A alert-management-service/src/main/resources/static/index.html
 A alert-management-service/src/test/java/com/sentinelpay/alerts/CasesTest.java
 A alert-management-service/src/test/java/com/sentinelpay/alerts/OtpTest.java
 A demo.ps1
 A deploy/grafana/sentinel.json
 A deploy/prometheus/prometheus.yml
 A dlq.py
 A fraud-detection-flink-job/src/main/java/com/sentinelpay/job/Job.java
 A fraud-detection-flink-job/src/test/java/com/sentinelpay/job/JobTest.java
 A load-generator/load.js
 A smoke.ps1
 A submit.ps1
 A transaction-ingestion-service/src/test/java/com/sentinelpay/ingestion/IngestionTest.java
 A CHANGES.md
~~~
