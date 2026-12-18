import org.gradle.api.artifacts.VersionCatalogsExtension

plugins {
    `java-library`
}

val versionCatalogs = extensions.getByType<VersionCatalogsExtension>()
val libs = versionCatalogs.named("libs")
val quarkusBom = libs.findLibrary("io-quarkus-platform-quarkus-bom")
    .orElseThrow { GradleException("Missing io-quarkus-platform-quarkus-bom catalog entry") }

dependencies {
    // Expose the platform constraints to consumers of this Quarkus-backed module.
    add("api", platform(quarkusBom))
}
