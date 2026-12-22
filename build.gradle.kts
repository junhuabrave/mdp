// Shared build conventions for all modules.
// Any module with src/main/sbe/*.xml gets an SBE code generation task wired into compileJava.

import org.gradle.api.artifacts.component.ComponentIdentifier
import org.gradle.api.artifacts.component.ProjectComponentIdentifier
import org.gradle.api.artifacts.result.ResolvedComponentResult
import org.gradle.api.artifacts.result.ResolvedDependencyResult

val sbeVersion: String by project
val junitVersion: String by project

subprojects {
    apply(plugin = "java-library")

    group = "io.mdp"
    version = "0.1.0-SNAPSHOT"

    repositories { mavenCentral() }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(21)
        options.compilerArgs.addAll(listOf("-Xlint:all,-processing,-serial,-this-escape"))
    }

    dependencies {
        "testImplementation"(platform("org.junit:junit-bom:$junitVersion"))
        "testImplementation"("org.junit.jupiter:junit-jupiter")
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        jvmArgs("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        testLogging { events("failed"); exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
    }

    val sbeDir = file("src/main/sbe")
    if (sbeDir.isDirectory) {
        val sbeTool = configurations.create("sbeTool")
        dependencies { add("sbeTool", "uk.co.real-logic:sbe-tool:$sbeVersion") }

        val generatedDir = layout.buildDirectory.dir("generated-src/sbe")
        val generateSbe = tasks.register<JavaExec>("generateSbe") {
            group = "build"
            description = "Generates SBE codecs from src/main/sbe/*.xml"
            val schemas = fileTree(sbeDir) { include("*.xml") }
            inputs.files(schemas)
            outputs.dir(generatedDir)
            mainClass.set("uk.co.real_logic.sbe.SbeTool")
            classpath = sbeTool
            jvmArgs("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
            systemProperty("sbe.output.dir", generatedDir.get().asFile.absolutePath)
            systemProperty("sbe.target.language", "Java")
            systemProperty("sbe.validation.stop.on.error", "true")
            systemProperty("sbe.validation.warnings.fatal", "false")
            systemProperty("sbe.java.generate.interfaces", "true")
            args(schemas.files.map { it.absolutePath }.sorted())
            doFirst { delete(generatedDir) }
        }
        extensions.configure<SourceSetContainer> {
            named("main") { java.srcDir(generateSbe) }
        }
        tasks.withType<JavaCompile>().configureEach {
            // generated code triggers some lint warnings we do not control
            options.compilerArgs.add("-Xlint:-cast,-fallthrough")
        }
    }
}

// The feed and the API share only the wire contract (docs/DESIGN-API-CRYPTO.md §3.5). These rules look at
// everything a module resolves, direct or not, and are part of `check`:
//  - the serving side may use only the modules listed here;
//  - no feed module may use the API.
val servingSide = mapOf(
    ":mdp-client" to setOf(":mdp-schema"),
    ":mdp-api" to setOf(":mdp-client", ":mdp-schema"),
)
subprojects {
    val self = path
    val allowed = servingSide[self]
    val classpaths = listOf("compileClasspath", "runtimeClasspath").map { configurations.named(it) }
    val checkDecoupling = tasks.register("checkDecoupling") {
        group = "verification"
        description = "Fails if the feed and the API depend on each other's code"
        val roots = classpaths.map { c -> c.flatMap { it.incoming.resolutionResult.rootComponent } }
        doLast {
            val used = sortedSetOf<String>()
            val seen = mutableSetOf<ComponentIdentifier>()
            fun visit(component: ResolvedComponentResult) {
                if (!seen.add(component.id)) return
                (component.id as? ProjectComponentIdentifier)?.let { used.add(it.projectPath) }
                component.dependencies.filterIsInstance<ResolvedDependencyResult>().forEach { visit(it.selected) }
            }
            roots.forEach { seen.clear(); visit(it.get()) }
            used.remove(self)
            val forbidden = if (allowed != null) used - allowed else used.filter { it == ":mdp-api" }
            if (forbidden.isNotEmpty()) {
                throw GradleException("$self must not depend on $forbidden: the feed and the API share only the " +
                    "normalized stream (docs/DESIGN-API-CRYPTO.md §3.5)")
            }
        }
    }
    tasks.named("check") { dependsOn(checkDecoupling) }
}
