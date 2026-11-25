package edu.swe307.expenses;

import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

@Component
class SparkTotalsClient {
    private final RestClient client;

    SparkTotalsClient() {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
        var factory = new JdkClientHttpRequestFactory(http);
        factory.setReadTimeout(Duration.ofSeconds(15));
        client = RestClient.builder().baseUrl("http://127.0.0.1:8090").requestFactory(factory).build();
    }

    Map<Long, BigDecimal> all() {
        return query("/totals");
    }

    Map<Long, BigDecimal> forEmployee(long id) {
        return query("/totals/" + id);
    }

    private Map<Long, BigDecimal> query(String path) {
        try {
            TotalsResponse response = client.get().uri(path).retrieve().body(TotalsResponse.class);
            if (response == null || response.totals() == null || response.totals().containsValue(null)) {
                throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "Invalid response from the Spark expense query service");
            }
            return response.totals();
        } catch (RestClientResponseException error) {
            if (error.getStatusCode().value() == 504) {
                throw new ApiError(HttpStatus.GATEWAY_TIMEOUT, "Spark expense query timed out");
            }
            throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "Spark expense query service is unavailable or busy");
        } catch (ResourceAccessException error) {
            if (error.getCause() instanceof HttpTimeoutException) {
                throw new ApiError(HttpStatus.GATEWAY_TIMEOUT, "Spark expense query timed out");
            }
            throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "Spark expense query service is unavailable");
        } catch (RestClientException error) {
            throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "Invalid response from the Spark expense query service");
        }
    }

    public record TotalsResponse(Map<Long, BigDecimal> totals) {}
}
