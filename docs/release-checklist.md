# Release checklist

Complete every required gate before publishing a package. Do not treat skipped
Docker-backed tests as a successful release validation.

## Build and automated tests

- [ ] Restore from the dependency graph intended for release.
- [ ] Audit direct and transitive dependencies and fail on advisory-feed errors:

  ```powershell
  dotnet restore KafkaHighThroughput.sln -p:NuGetAudit=true -p:NuGetAuditMode=all -p:TreatWarningsAsErrors=true
  ```
- [ ] Build the complete solution in Release with warnings treated as errors:

  ```powershell
  dotnet build KafkaHighThroughput.sln --configuration Release --no-restore -p:TreatWarningsAsErrors=true -p:ContinuousIntegrationBuild=true
  ```

- [ ] Run the complete unit-test suite with no failures.
- [ ] Run the Docker-backed Kafka integration suite with
  `KAFKA_INTEGRATION_TESTS=1`; verify that tests execute rather than skip:

  ```powershell
  $env:KAFKA_INTEGRATION_TESTS='1'
  dotnet test tests\KafkaHighThroughput.IntegrationTests\KafkaHighThroughput.IntegrationTests.csproj --configuration Release --no-restore
  ```

- [ ] Confirm the required `kafka-integration` CI job passed for the release commit.

## Package and compatibility

- [ ] Pack the library from the validated Release build and inspect both `.nupkg`
  and `.snupkg` contents.
- [ ] Confirm the `kafka-integration` CI jobs test the exact package in a fresh dependency
  cache on .NET 8 and .NET 10, including the real-Kafka suite.

  The CI jobs link the integration tests into a separate project with a package reference,
  without a source-project reference. Record its package hash and TRX results. Use a supported,
  current patched runtime in production; `net8.0` package targeting does not extend .NET 8 support.
- [ ] Confirm the package contains the README and MIT license and has accurate
  repository/project URLs, description, tags, version, and dependency versions.
- [ ] Verify no unintended breaking public API changes or new production
  dependencies were introduced.

## Documentation and smoke validation

- [ ] Review README examples/defaults against the shipped options and sample config.
- [ ] Smoke-start the Web API sample and verify `/` plus
  `/swagger/v1/swagger.json`.
- [ ] List benchmarks from the built DLL. Run only a short `Dry` smoke job during
  routine validation; real Kafka benchmarks require
  `KAFKA_BENCHMARK_BOOTSTRAP_SERVERS` and an isolated broker.
- [ ] Record build, unit, integration, pack, API-compatibility, and smoke results in
  the release notes, including any accepted risks.
