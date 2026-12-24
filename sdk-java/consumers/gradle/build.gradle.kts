// An application on the module path. release.sh adds the sources of the shipping example.
plugins {
    application
}

repositories {
    maven { url = uri("../repository") }
    mavenCentral()
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(27) }
}

// This runs where it is built. To deploy elsewhere, name the platform of the deployment.
val system = System.getProperty("os.name") + " " + System.getProperty("os.arch")
val platform = when (system) {
    "Linux amd64" -> "linux-x86_64"
    "Mac OS X aarch64" -> "macos-aarch64"
    else -> error("the SDK has no native core for $system")
}

dependencies {
    implementation("com.materialize:workflows:0.1.0")
    runtimeOnly("com.materialize:workflows:0.1.0:$platform")
}

tasks.compileJava {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

application {
    mainModule = "example.shipping"
    mainClass = "shipping.ShippingWorker"
    applicationDefaultJvmArgs = listOf("--enable-native-access=com.materialize.workflows")
}
