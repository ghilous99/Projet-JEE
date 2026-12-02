package fr.philo.philosopher.graph;

import fr.philo.philosopher.graph.GraphMessages.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.time.Duration;

public class HttpWorkerClient implements WorkerClient {
    private final String url;
    private final RestClient rest;

    public HttpWorkerClient(String url, RestClient.Builder builder, Duration readTimeout) {
        this.url = url;
        SimpleClientHttpRequestFactory f = new SimpleClientHttpRequestFactory();
        f.setConnectTimeout(Duration.ofSeconds(1));
        f.setReadTimeout(readTimeout);
        this.rest = builder.baseUrl(url).requestFactory(f).build();
    }

    @Override
    public String name() {
        return url;
    }

    @Override
    public DegreePartial degree(DegreeTask task) {
        return rest.post().uri("/worker/degree").body(task).retrieve().body(DegreePartial.class);
    }

    @Override
    public void load(PartitionLoad partition) {
        rest.post().uri("/worker/partition").body(partition).retrieve().toBodilessEntity();
    }

    @Override
    public Expanded expand(Expand request) {
        try {
            return rest.post().uri("/worker/expand").body(request).retrieve().body(Expanded.class);
        } catch (HttpClientErrorException.NotFound e) {
            return null;
        }
    }
}
