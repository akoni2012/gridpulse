The prebuilt shaded job contains the following dependencies declared or resolved by the Maven build. All list Apache License 2.0 in their upstream artifacts/POMs; the license text and the existing Jackson notices are included under third-party/. Jackson packages are relocated in the shaded JAR to avoid runtime classpath collisions.

- Jackson core, databind, annotations and dataformat-yaml 2.18.1 (FasterXML)
- networknt JSON Schema Validator 1.5.6
- ethlo itu 1.10.3
- SnakeYAML 2.3

Flink, the SQL Kafka connector, Kafka client and logging dependencies are supplied by the existing Flink runtime, not included in this job JAR. See pom.xml and Maven package output for versions. Build source and test source are supplied.
