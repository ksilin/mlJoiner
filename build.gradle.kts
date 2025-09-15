import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar

plugins {
    java
    id("com.github.davidmc24.gradle.plugin.avro") version "1.9.1"
    id("com.github.johnrengelman.shadow") version "7.1.2"
    id("io.quarkus") version "3.20.2"
}

repositories {
    mavenCentral()
    maven {
        url = uri("https://packages.confluent.io/maven/")
    }
}

version = "0.0.1"
group = "com.example"
base.archivesName.set("ml-joiner") // Controls the JAR filename

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

dependencies {
    // Quarkus BOM
    implementation(enforcedPlatform("io.quarkus.platform:quarkus-bom:3.20.2"))
    
    // Quarkus core dependencies
    implementation("io.quarkus:quarkus-core")
    implementation("io.quarkus:quarkus-arc")
    implementation("io.quarkus:quarkus-config-yaml")
    
    // Quarkus gRPC for protobuf support
    implementation("io.quarkus:quarkus-grpc")
    
    // Flink dependencies
    implementation("org.apache.flink:flink-streaming-java:1.20.1")
    implementation("org.apache.flink:flink-connector-base:1.20.1")
    implementation("org.apache.flink:flink-connector-kafka:3.3.0-1.20")
    implementation("org.apache.flink:flink-avro:1.20.1")
    
    // Confluent dependencies
    implementation("io.confluent:kafka-avro-serializer:7.8.0")
    implementation("org.apache.flink:flink-avro-confluent-registry:1.20.1")
    
    // Logging
    implementation("org.slf4j:slf4j-api:2.0.16")
    implementation("ch.qos.logback:logback-classic:1.5.12")
    
    // Lombok for annotations
    compileOnly("org.projectlombok:lombok:1.18.36")
    annotationProcessor("org.projectlombok:lombok:1.18.36")
    
    // MapStruct for DTO mapping
    implementation("org.mapstruct:mapstruct:1.6.3")
    annotationProcessor("org.mapstruct:mapstruct-processor:1.6.3")
    
    // Avro dependencies
    implementation("org.apache.avro:avro:1.12.0")
    
    // HTTP Client for async operations
    implementation("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")
    implementation("com.fasterxml.jackson.core:jackson-core:2.18.2")
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.18.2")
    
    // Test dependencies
    testImplementation("io.quarkus:quarkus-junit5")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testImplementation("org.testcontainers:junit-jupiter:1.20.4")
    testImplementation("org.testcontainers:kafka:1.20.4")
    testImplementation("org.assertj:assertj-core:3.26.3")
    testImplementation("org.mockito:mockito-core:5.14.2")
    testImplementation("org.mockito:mockito-junit-jupiter:5.14.2")
    
    // Flink testing utilities
    testImplementation("org.apache.flink:flink-test-utils:1.20.1")
    testImplementation("org.apache.flink:flink-streaming-java:1.20.1") // For test harnesses
    
    // Async testing utilities
    testImplementation("org.awaitility:awaitility:4.2.2")
    
    // WireMock for HTTP mocking (using v1.5.1 built with Quarkus 3.20.2 - exact match)
    testImplementation("io.quarkiverse.wiremock:quarkus-wiremock-test:1.5.1")
    // Note: WireMock standalone dependency is managed by the quarkus-wiremock extension
    
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

//application {
//    mainClass.set("com.example.FlinkJobMain")
//}

tasks.named<Test>("test") {
    useJUnitPlatform()
    
    // Fix Java module reflection issues for Flink serialization
    jvmArgs(
        "--add-opens", "java.base/java.util=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens", "java.base/java.time=ALL-UNNAMED"
    )
}

// Fix Quarkus and shadow jar task dependencies
tasks.named("compileJava") {
    dependsOn("compileQuarkusGeneratedSourcesJava")
}

val shadowJar: ShadowJar by tasks
shadowJar.apply {
    // Ensure shadow jar depends on main compilation
    dependsOn("compileJava", "processResources")
    
    // Merge service files for proper class loading
    mergeServiceFiles()
    
    // Configure dependencies for Flink fat jar
    dependencies {
        // Exclude all Flink runtime dependencies (provided by Flink cluster)
        exclude(dependency("org.apache.flink:.*"))
        
        // Exclude logging implementations (provided by Flink cluster)  
        exclude(dependency("org.apache.logging.log4j:.*"))
        exclude(dependency("ch.qos.logback:logback-classic"))
        exclude(dependency("ch.qos.logback:logback-core"))
        exclude(dependency("org.slf4j:slf4j-simple"))
        
        // Exclude Quarkus runtime dependencies (not needed for Flink deployment)
        exclude(dependency("io.quarkus:.*"))
        exclude(dependency("io.quarkus.platform:.*"))
        
        // Keep SLF4J API and core dependencies needed by our code
        // Include: Confluent, OkHttp, Jackson, Avro, MapStruct, etc.
    }
    
    // Add transformer to override manifest
    transform(com.github.jengelman.gradle.plugins.shadow.transformers.ManifestResourceTransformer::class.java) {
        attributes(mapOf("Main-Class" to "com.example.FlinkJobMain"))
    }
    
    // Exclude problematic META-INF files
    exclude("META-INF/*.SF")
    exclude("META-INF/*.DSA")
    exclude("META-INF/*.RSA")
    
    archiveClassifier.set("shadow")
    archiveFileName.set("mlJoiner-shadow.jar")
}

tasks {
    build {
        dependsOn(shadowJar)
    }
    
    // Ensure Avro generation happens before compilation
    // Protobuf generation is handled automatically by Quarkus
    compileJava {
        dependsOn(generateAvroJava)
    }
}


// Avro configuration
avro {
    outputCharacterEncoding.set("UTF-8")
    stringType.set("String")
    fieldVisibility.set("PRIVATE")
    isCreateOptionalGetters.set(false)
    isCreateSetters.set(true)
}

// Configure Avro source generation - Protobuf handled by Quarkus
sourceSets {
    main {
        java {
            srcDirs("src/main/java", "build/generated-main-avro-java")
            // Quarkus gRPC automatically handles protobuf source generation
        }
        // proto directory automatically detected by Quarkus at src/main/proto
    }
}

// Please refer to https://docs.gradle.org/8.12/dsl/org.gradle.api.tasks.Copy.html#org.gradle.api.tasks.Copy:duplicatesStrategy for details.
tasks.withType<ProcessResources> {
    duplicatesStrategy = DuplicatesStrategy.INCLUDE
}