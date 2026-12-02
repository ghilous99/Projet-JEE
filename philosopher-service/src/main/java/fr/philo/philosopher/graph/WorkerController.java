package fr.philo.philosopher.graph;

import fr.philo.philosopher.PhilosopherProperties;
import fr.philo.philosopher.graph.GraphMessages.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/worker")
public class WorkerController {
    private record Partition(Map<Integer, Integer> index, int[] offsets, int[] targets) { }

    private final String name;
    private final Map<String, Partition> partitions = new ConcurrentHashMap<>();

    public WorkerController(PhilosopherProperties props) {
        this.name = "P" + props.resolvedId();
    }

    @PostMapping("/degree")
    public DegreePartial degree(@RequestBody DegreeTask t) {
        return computeDegree(t, name);
    }

    static DegreePartial computeDegree(DegreeTask t, String worker) {
        Map<Integer, long[]> acc = new HashMap<>();
        long sink = 0;
        for (int k = 0; k < t.src().length; k++) {
            acc.computeIfAbsent(t.src()[k], x -> new long[1])[0]++;
            acc.computeIfAbsent(t.dst()[k], x -> new long[1])[0]++;
            for (int w = 0; w < t.work(); w++) sink = sink * 6364136223846793005L + t.src()[k] + w;
        }
        if (sink == 42) System.out.print("");
        int[] nodes = new int[acc.size()];
        long[] counts = new long[acc.size()];
        int i = 0;
        for (var e : acc.entrySet()) {
            nodes[i] = e.getKey();
            counts[i++] = e.getValue()[0];
        }
        return new DegreePartial(t.jobId(), t.taskId(), nodes, counts, worker);
    }

    @PostMapping("/partition")
    public void load(@RequestBody PartitionLoad p) {
        Map<Integer, Integer> index = new HashMap<>(p.nodes().length * 2);
        for (int i = 0; i < p.nodes().length; i++) index.put(p.nodes()[i], i);
        partitions.put(p.jobId() + "#" + p.partition(), new Partition(index, p.offsets(), p.targets()));
    }

    @PostMapping("/expand")
    public ResponseEntity<Expanded> expand(@RequestBody Expand e) {
        Partition p = partitions.get(e.jobId() + "#" + e.partition());
        if (p == null) return ResponseEntity.status(404).build();
        int size = 0;
        for (int v : e.frontier()) {
            Integer i = p.index().get(v);
            if (i != null) size += p.offsets()[i + 1] - p.offsets()[i];
        }
        int[] out = new int[size];
        int k = 0;
        for (int v : e.frontier()) {
            Integer i = p.index().get(v);
            if (i == null) continue;
            for (int j = p.offsets()[i]; j < p.offsets()[i + 1]; j++) out[k++] = p.targets()[j];
        }
        return ResponseEntity.ok(new Expanded(out, name));
    }

    @DeleteMapping("/job/{jobId}")
    public void forget(@PathVariable String jobId) {
        partitions.keySet().removeIf(k -> k.startsWith(jobId + "#"));
    }
}
