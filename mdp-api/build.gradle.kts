// Serving layer: client subscriptions over WebSocket, on top of the normalized stream.
// Depends on mdp-client only. The checkDecoupling task (root build) fails the build if feed code gets in.
plugins { application }

val nettyVersion: String by project
val jacksonVersion: String by project
val aeronVersion: String by project

dependencies {
    implementation(project(":mdp-client"))
    implementation("io.netty:netty-codec-http:$nettyVersion")
    implementation("io.netty:netty-handler:$nettyVersion")
    api("com.fasterxml.jackson.core:jackson-databind:$jacksonVersion")
    testImplementation("io.aeron:aeron-driver:$aeronVersion")
}

application {
    mainClass.set("io.mdp.api.ApiMain")
    applicationDefaultJvmArgs = listOf(
        "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "-XX:+UseZGC", "-Xms512m", "-Xmx512m",
    )
}
