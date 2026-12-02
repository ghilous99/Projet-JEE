package fr.philo.philosopher.graph;

import fr.philo.philosopher.PhilosopherProperties;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.*;

@RestController
@RequestMapping("/master")
public class MasterController {
    private final PhilosopherProperties props;
    private final RestClient.Builder builder;

    public MasterController(PhilosopherProperties props, RestClient.Builder builder) {
        this.props = props;
        this.builder = builder;
    }

    private List<WorkerClient> workers(int limit) {
        List<String> urls = props.workerUrls();
        int k = limit <= 0 ? urls.size() : Math.min(limit, urls.size());
        List<WorkerClient> list = new ArrayList<>();
        for (int i = 0; i < k; i++) list.add(new HttpWorkerClient(urls.get(i), builder.clone(), Duration.ofSeconds(60)));
        return list;
    }

    @PostMapping("/degree")
    public Master.DegreeResult degree(@RequestParam(defaultValue = "100000") int nodes,
                                      @RequestParam(defaultValue = "1000000") int edges,
                                      @RequestParam(defaultValue = "42") long seed,
                                      @RequestParam(defaultValue = "0") int tasks,
                                      @RequestParam(defaultValue = "0") int workers) throws Exception {
        List<WorkerClient> w = workers(workers);
        Graph g = Graph.random(nodes, edges, seed);
        return new Master(props.taskTimeoutMs()).degrees(g, tasks > 0 ? tasks : Math.max(1, w.size() * 4), w);
    }

    @PostMapping("/reach")
    public Master.ReachResult reach(@RequestParam(defaultValue = "100000") int nodes,
                                    @RequestParam(defaultValue = "300000") int edges,
                                    @RequestParam(defaultValue = "42") long seed,
                                    @RequestParam(defaultValue = "0") int source,
                                    @RequestParam(defaultValue = "-1") int target,
                                    @RequestParam(defaultValue = "0") int workers) throws Exception {
        List<WorkerClient> w = workers(workers);
        Graph g = Graph.random(nodes, edges, seed);
        return new Master(props.taskTimeoutMs()).reach(g, source, target < 0 ? nodes - 1 : target, w, w.size());
    }

    @PostMapping("/benchmark")
    public List<Map<String, Object>> benchmark(@RequestParam(defaultValue = "100000,1000000") List<Integer> sizes,
                                               @RequestParam(defaultValue = "0") int maxWorkers,
                                               @RequestParam(defaultValue = "3") int repeat,
                                               @RequestParam(defaultValue = "0") int work) throws Exception {
        int max = maxWorkers <= 0 ? props.workerUrls().size() : Math.min(maxWorkers, props.workerUrls().size());
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int edges : sizes) {
            Graph g = Graph.random(Math.max(10, edges / 10), edges, 7);
            for (int k = 1; k <= max; k++) {
                List<WorkerClient> w = workers(k);
                long best = Long.MAX_VALUE, seq = 0;
                boolean ok = true;
                for (int r = 0; r < repeat; r++) {
                    Master.DegreeResult res = new Master(props.taskTimeoutMs()).degrees(g, k * 4, w, work);
                    best = Math.min(best, res.millis());
                    seq = res.sequentialMillis();
                    ok &= res.correct();
                }
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("edges", edges);
                row.put("work", work);
                row.put("workers", k);
                row.put("bestMillis", best);
                row.put("sequentialMillis", seq);
                row.put("correct", ok);
                rows.add(row);
            }
        }
        return rows;
    }
}
