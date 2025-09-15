package com.example.http;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Quarkus test resource for managing WireMock server lifecycle during tests.
 */
public class WireMockTestResource implements QuarkusTestResourceLifecycleManager {
    
    private static final Logger log = LoggerFactory.getLogger(WireMockTestResource.class);
    
    private WireMockServer wireMockServer;
    
    @Override
    public Map<String, String> start() {
        // Start WireMock server on a dynamic port
        wireMockServer = new WireMockServer(WireMockConfiguration.options()
            .dynamicPort()
            .usingFilesUnderClasspath("wiremock"));
            
        wireMockServer.start();
        
        int port = wireMockServer.port();
        log.info("WireMock server started on port: {}", port);
        
        // Return configuration properties that will be available to the test
        return Map.of(
            "wiremock.server.port", String.valueOf(port),
            "wiremock.server.url", "http://localhost:" + port
        );
    }
    
    @Override
    public void stop() {
        if (wireMockServer != null && wireMockServer.isRunning()) {
            wireMockServer.stop();
            log.info("WireMock server stopped");
        }
    }
    
    @Override
    public void inject(TestInjector testInjector) {
        // Inject the WireMock server instance into test fields if needed
        testInjector.injectIntoFields(wireMockServer, 
            (field) -> field.getType().equals(WireMockServer.class));
    }
}