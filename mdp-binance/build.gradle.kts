plugins { `java-test-fixtures` }

dependencies {
    api(project(":mdp-crypto-core"))
    testImplementation(project(":mdp-client"))
    testFixturesApi("io.netty:netty-codec-http:${property("nettyVersion")}")
}

// Live check against Binance (not run in CI): ./gradlew :mdp-binance:test --tests '*BinanceLiveCheck*' -Dmdp.live=true
tasks.test {
    systemProperty("mdp.live", providers.systemProperty("mdp.live").getOrElse("false"))
    systemProperty("mdp.live.seconds", providers.systemProperty("mdp.live.seconds").getOrElse("60"))
}
