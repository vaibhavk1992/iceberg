# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build System

Apache Iceberg uses Gradle with Java 11, 17, or 21.

### Common Build Commands

```bash
# Full build with tests
./gradlew build

# Build without tests
./gradlew build -x test -x integrationTest

# Run tests for a specific module
./gradlew :iceberg-core:test

# Run a single test class
./gradlew :iceberg-core:test --tests TestClassName

# Run a single test method
./gradlew :iceberg-core:test --tests TestClassName.testMethodName

# Fix code style for default versions
./gradlew spotlessApply

# Fix code style for all versions (Spark/Hive/Flink)
./gradlew spotlessApply -DallModules

# Check code style
./gradlew spotlessCheck
```

## Code Style

- Uses Google Java Format (version 1.22.0) via Spotless plugin
- Always run `./gradlew spotlessApply` before committing to fix formatting
- Code must pass `spotlessCheck`, `checkstyle`, and `error-prone` checks
- For Scala code in Spark modules, use Scalafmt

## Testing

### Docker Requirement

Tests require Docker to execute. On macOS with Docker Desktop:
```bash
sudo ln -s $HOME/.docker/run/docker.sock /var/run/docker.sock
```

On Linux with SELinux, you may need to set permissive mode:
```bash
sudo setenforce Permissive
./gradlew test
sudo setenforce Enforcing
```

### Test Parallelism

Control test parallelism with:
```bash
./gradlew test -DtestParallelism=auto
./gradlew test -DtestParallelism=4
```

### Integration Tests

Several modules have integration tests:
```bash
./gradlew :iceberg-aws:integrationTest
./gradlew :iceberg-azure:integrationTest
./gradlew :iceberg-gcp:integrationTest
```

## Module Architecture

### Core Library Modules

- `iceberg-api` - Public Iceberg API interfaces
- `iceberg-core` - API implementations and Avro support (processing engines depend on this)
- `iceberg-common` - Utility classes shared across modules
- `iceberg-parquet` - Parquet file format support
- `iceberg-orc` - ORC file format support
- `iceberg-arrow` - Arrow integration for Parquet
- `iceberg-data` - Direct table access from JVM applications

### Engine Integration Modules

- `iceberg-spark` - Spark Datasource V2 implementations (v3.4, v3.5, v4.0)
- `iceberg-flink` - Flink integration (v1.20, v2.0, v2.1)
- `iceberg-mr` - MapReduce/Hive integration

### Storage Backend Modules

- `iceberg-aws` - S3, DynamoDB, Glue support
- `iceberg-azure` - Azure Data Lake Storage support
- `iceberg-gcp` - Google Cloud Storage support
- `iceberg-hive-metastore` - Hive Metastore catalog implementation

### Bundle Modules

Use `-bundle` modules for shaded runtime jars to avoid dependency conflicts:
- `iceberg-aws-bundle`
- `iceberg-azure-bundle`
- `iceberg-gcp-bundle`

## Version Configuration

Default versions are configured in `gradle.properties`:
- Default Spark: 3.4
- Default Flink: 2.1
- Default Scala: 2.12
- Supported Java: 11, 17, 21

### Building with Different Versions

```bash
# Build with all Spark versions
./gradlew build -DsparkVersions=3.4,3.5,4.0

# Build with specific Flink version
./gradlew build -DflinkVersions=2.1

# Build with Scala 2.13
./gradlew build -DscalaVersion=2.13
```

## Project Structure

Tests are organized in standard locations:
- `src/test/java` - Unit tests
- `src/integration/java` - Integration tests (aws, azure, gcp, delta-lake modules)
- `src/testFixtures` - Shared test utilities

## Dependency Management

- Guava is excluded from `compileClasspath` (except `iceberg-bundled-guava`)
- Uses `iceberg-bundled-guava` with relocated packages to avoid conflicts
- Hadoop dependencies are `compileOnly` to avoid forcing versions on users

## Additional Notes

- JDK 17+ requires extra JVM args (automatically configured in `build.gradle`)
- API/ABI compatibility is enforced via RevAPI for core modules
- Build uses Gradle build cache and parallel execution by default
- All file timestamps in archives are normalized for reproducible builds