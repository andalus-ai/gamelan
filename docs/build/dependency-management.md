# Dependency management

Gamelan maintains equivalent dependency alignment in Maven and Gradle without making the portable framework depend on Quarkus.

## Quarkus platform

The Quarkus release is declared once in the Gradle version catalog as the `quarkus` version. The `io.quarkus.platform:quarkus-bom` catalog entry uses that version.

Quarkus extension aliases in the catalog intentionally omit versions. Modules that declare Quarkus extensions opt in to the `buildlogic.quarkus-platform` convention plugin. That plugin adds the Quarkus BOM to the module's `api` configuration, allowing the BOM to select compatible extension versions and exporting the same constraints to downstream consumers.

The shared `buildlogic.java-conventions` plugin does not import the Quarkus BOM. Plain Java modules therefore remain free of Quarkus platform constraints unless they explicitly opt in.

**Portability follow-up:** `framework/gamelan-engine-core` currently declares Quarkus Arc and Vert.x extensions, so it opts in to this BOM alignment. This PR does not remove those existing framework dependencies. A separate refactor should move Quarkus-specific integration behind runtime adapters so the framework can be consumed without Quarkus.

Maven modules use the Quarkus BOM through dependency management in the root Maven POM. Keep the Maven and Gradle Quarkus versions aligned when upgrading the platform.

## Independent libraries

Libraries not managed by the Quarkus BOM keep explicit versions in the Gradle version catalog and Maven dependency management. Do not add an explicit version to a Quarkus extension alias unless there is a documented, temporary compatibility reason and a corresponding test.

## Adding a Quarkus dependency

1. Add the extension alias to `gradle/libs.versions.toml` without a version.
2. Ensure the module applies `buildlogic.quarkus-platform`.
3. Add the equivalent Maven dependency without an independent version; rely on the root Quarkus BOM.
4. Inspect the resolved graph with `./gradlew :module:dependencyInsight --dependency io.quarkus:quarkus-arc --configuration runtimeClasspath` (replace the module and extension as needed).
5. Validate both Gradle profile compilation and the Maven build/test lifecycle.

Avoid applying the Quarkus platform convention globally. Gamelan's framework and embedded usage must remain usable without Quarkus.
