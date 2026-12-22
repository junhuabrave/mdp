// Shared building blocks for session-oriented (WebSocket + REST) crypto venues.
val nettyVersion: String by project

dependencies {
    api(project(":mdp-core"))
    api("io.netty:netty-codec-http:$nettyVersion")
    api("io.netty:netty-handler:$nettyVersion")
    testImplementation(project(":mdp-client"))
}
