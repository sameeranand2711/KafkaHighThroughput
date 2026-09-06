# Release checklist

Complete every required gate before publishing a package. Do not treat skipped
Docker-backed tests as a successful release validation.

## Build and automated tests

- [ ] Restore from the dependency graph intended for release.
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
- [ ] Confirm the package contains the README and MIT license and has accurate
  repository/project URLs, description, tags, version, and dependency versions.
- [ ] Build with the public API analyzer enabled and confirm the intended first-release
  surface is recorded in `PublicAPI.Unshipped.txt`.
- [ ] Immediately before publishing the first package, move the approved signatures to
  `PublicAPI.Shipped.txt`. For later releases, review the baseline against the last release.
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
