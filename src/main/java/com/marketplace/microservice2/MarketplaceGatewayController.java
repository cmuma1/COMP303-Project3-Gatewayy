package com.marketplace.microservice2;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.loadbalancer.LoadBalanced;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;

import reactor.core.publisher.Mono;

@RestController
public class MarketplaceGatewayController {

    private static final List<String> REQUEST_HEADERS = List.of(
            HttpHeaders.ACCEPT, HttpHeaders.AUTHORIZATION, HttpHeaders.CONTENT_TYPE);
    private static final List<String> RESPONSE_HEADERS = List.of(
            HttpHeaders.ALLOW, HttpHeaders.CONTENT_TYPE, HttpHeaders.LOCATION, HttpHeaders.WWW_AUTHENTICATE);

    private final WebClient marketplaceClient;
    private final String serviceUrl;

    MarketplaceGatewayController(@LoadBalanced WebClient.Builder discoveryClient,
            @Value("${marketplace.service1.url}") String directUrl) {
        boolean useDiscovery = directUrl.isBlank();
        this.marketplaceClient = useDiscovery ? discoveryClient.build() : WebClient.create();
        this.serviceUrl = useDiscovery ? "http://Microservice1" : directUrl.replaceFirst("/+$", "");
    }

    @RequestMapping(path = {
            "/api/{resource:sellers|products|customers|orders}",
            "/api/{resource:sellers|products|customers|orders}/{id}",
            "/api/orders/{id}/{action:status|cancel}",
            "/api/products/seller/{sellerId}",
            "/api/orders/customer/{customerId}"
    }, method = {RequestMethod.GET, RequestMethod.POST, RequestMethod.PUT, RequestMethod.DELETE})
    public Mono<ResponseEntity<byte[]>> forward(ServerHttpRequest request,
            @RequestBody(required = false) byte[] body) {
        URI incomingUri = request.getURI();
        String query = incomingUri.getRawQuery();
        URI target = URI.create(serviceUrl + incomingUri.getRawPath() + (query == null ? "" : "?" + query));

        WebClient.RequestBodySpec upstream = marketplaceClient.method(request.getMethod()).uri(target)
                .headers(headers -> copyHeaders(request.getHeaders(), headers, REQUEST_HEADERS));
        WebClient.RequestHeadersSpec<?> outbound = body == null ? upstream : upstream.bodyValue(body);

        return outbound.exchangeToMono(response -> response.toEntity(byte[].class))
                .map(response -> ResponseEntity.status(response.getStatusCode())
                        .headers(headers -> copyHeaders(response.getHeaders(), headers, RESPONSE_HEADERS))
                        .body(response.getBody()))
                .timeout(Duration.ofSeconds(8))
                .onErrorReturn(WebClientRequestException.class,
                        gatewayError(HttpStatus.SERVICE_UNAVAILABLE, "Marketplace service is unavailable"))
                .onErrorReturn(TimeoutException.class,
                        gatewayError(HttpStatus.GATEWAY_TIMEOUT, "Marketplace service did not respond in time"));
    }

    private static void copyHeaders(HttpHeaders source, HttpHeaders target, List<String> names) {
        for (String name : names) {
            List<String> values = source.get(name);
            if (values != null) {
                target.addAll(name, values);
            }
        }
    }

    private static ResponseEntity<byte[]> gatewayError(HttpStatus status, String message) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
                .body(("{\"message\":\"" + message + "\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
