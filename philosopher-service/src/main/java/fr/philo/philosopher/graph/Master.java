package fr.philo.philosopher.graph;

import fr.philo.philosopher.graph.GraphMessages.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Master {
    private static final Logger log = LoggerFactory.getLogger(Master.class);

    public record DegreeResult(String jobId, int nodes, int edges, int tasks, int workers, long millis,
                               long sequentialMillis, boolean correct, long maxDegree, int speculativeLaunches,
                               int lateDuplicatesIgnored, int failures, List<String> excludedWorkers,
                               Map<String, Integer> tasksPerWorker, int localFallbackTasks) { }

    public record ReachResult(int source, int target, boolean reachable, int distance, int sequentialDistance,
                              boolean correct, int supersteps, long millis, long sequentialMillis, int partitions,
                              int workers, int reassignments) { }

    private final long taskTimeoutMs;

    public Master(long taskTimeoutMs) {
        this.taskTimeoutMs = taskTimeoutMs;
    }

    public DegreeResult degrees(Graph g, int taskCount, List<WorkerClient> workers) throws InterruptedException {
        return degrees(g, taskCount, workers, 0);
    }

    public DegreeResult degrees(Graph g, int taskCount, List<WorkerClient> workers, int work) throws InterruptedException {
        String job = "deg-" + UUID.randomUUID();
        List<DegreeTask> tasks = split(g, Math.max(1, taskCount), job, work);
        int total = tasks.size();

        ConcurrentHashMap<Integer, DegreePartial> results = new ConcurrentHashMap<>();
        LinkedBlockingDeque<Integer> queue = new LinkedBlockingDeque<>();
        for (int i = 0; i < total; i++) queue.add(i);
        ConcurrentHashMap<Integer, Long> lastLaunch = new ConcurrentHashMap<>();
        Map<String, Integer> perWorker = new ConcurrentHashMap<>();
        Set<String> excluded = ConcurrentHashMap.newKeySet();
        AtomicInteger speculative = new AtomicInteger(), duplicates = new AtomicInteger(), failures = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(total);

        ExecutorService pool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "master-" + job);
            t.setDaemon(true);
            return t;
        });
        long t0 = System.nanoTime();
        for (WorkerClient w : workers) {
            pool.submit(() -> {
                int consecutiveFailures = 0;
                while (done.getCount() > 0 && consecutiveFailures < 3) {
                    Integer id = queue.poll(20, TimeUnit.MILLISECONDS);
                    if (id == null || results.containsKey(id)) continue;
                    lastLaunch.put(id, System.nanoTime());
                    try {
                        DegreePartial r = w.degree(tasks.get(id));
                        if (results.putIfAbsent(id, r) == null) {
                            perWorker.merge(w.name(), 1, Integer::sum);
                            done.countDown();
                        } else {
                            duplicates.incrementAndGet();
                        }
                        consecutiveFailures = 0;
                    } catch (Exception e) {
                        failures.incrementAndGet();
                        consecutiveFailures++;
                        if (!results.containsKey(id)) queue.addFirst(id);
                        log.warn("worker {} en échec sur la tâche {} : {}", w.name(), id, e.getMessage());
                    }
                }
                if (consecutiveFailures >= 3) excluded.add(w.name());
                return null;
            });
        }

        int local = 0;
        while (!done.await(20, TimeUnit.MILLISECONDS)) {
            long now = System.nanoTime();
            for (var e : lastLaunch.entrySet()) {
                int id = e.getKey();
                if (!results.containsKey(id) && now - e.getValue() > taskTimeoutMs * 1_000_000 && !queue.contains(id)) {
                    lastLaunch.put(id, now);
                    queue.addFirst(id);
                    speculative.incrementAndGet();
                }
            }
            if (excluded.size() == workers.size() || workers.isEmpty()) {
                Integer id;
                while ((id = queue.poll()) != null) {
                    if (results.putIfAbsent(id, WorkerController.computeDegree(tasks.get(id), "master")) == null) {
                        done.countDown();
                        local++;
                    }
                }
                for (int id2 = 0; id2 < total; id2++) {
                    if (!results.containsKey(id2) && results.putIfAbsent(id2, WorkerController.computeDegree(tasks.get(id2), "master")) == null) {
                        done.countDown();
                        local++;
                    }
                }
            }
        }
        long[] deg = new long[g.n];
        for (DegreePartial p : results.values()) {
            for (int i = 0; i < p.nodes().length; i++) deg[p.nodes()[i]] += p.counts()[i];
        }
        long millis = (System.nanoTime() - t0) / 1_000_000;
        pool.shutdownNow();

        long s0 = System.nanoTime();
        long[] ref = g.degreesSequential();
        long seqMillis = (System.nanoTime() - s0) / 1_000_000;
        long max = Arrays.stream(deg).max().orElse(0);
        return new DegreeResult(job, g.n, g.edges(), total, workers.size(), millis, seqMillis, Arrays.equals(deg, ref),
                max, speculative.get(), duplicates.get(), failures.get(), List.copyOf(excluded), new TreeMap<>(perWorker), local);
    }

    static List<DegreeTask> split(Graph g, int taskCount, String job, int work) {
        int m = g.edges();
        int t = Math.min(taskCount, Math.max(1, m));
        List<DegreeTask> tasks = new ArrayList<>(t);
        for (int i = 0; i < t; i++) {
            int from = (int) ((long) m * i / t), to = (int) ((long) m * (i + 1) / t);
            tasks.add(new DegreeTask(job, i, Arrays.copyOfRange(g.src, from, to), Arrays.copyOfRange(g.dst, from, to), work));
        }
        return tasks;
    }

    public ReachResult reach(Graph g, int s, int t, List<WorkerClient> workers, int partitions) throws Exception {
        if (workers.isEmpty()) throw new IllegalArgumentException("aucun worker");
        String job = "bfs-" + UUID.randomUUID();
        int p = Math.max(1, partitions);
        long t0 = System.nanoTime();

        List<PartitionLoad> loads = partition(g, p, job);
        List<WorkerClient> alive = new CopyOnWriteArrayList<>(workers);
        WorkerClient[] owner = new WorkerClient[p];
        AtomicInteger reassignments = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(Math.min(p, 16), r -> {
            Thread th = new Thread(r, "bfs-" + job);
            th.setDaemon(true);
            return th;
        });
        try {
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < p; i++) {
                int part = i;
                fs.add(pool.submit(() -> {
                    owner[part] = loadSomewhere(loads.get(part), part % alive.size(), alive, reassignments, false);
                    return null;
                }));
            }
            for (Future<?> f : fs) f.get();

            BitSet visited = new BitSet(g.n);
            visited.set(s);
            int[] frontier = {s};
            int level = 0, steps = 0;
            boolean found = s == t;
            while (!found && frontier.length > 0) {
                steps++;
                List<List<Integer>> byPart = new ArrayList<>();
                for (int i = 0; i < p; i++) byPart.add(new ArrayList<>());
                for (int v : frontier) byPart.get(v % p).add(v);
                List<Future<int[]>> parts = new ArrayList<>();
                for (int i = 0; i < p; i++) {
                    if (byPart.get(i).isEmpty()) continue;
                    int part = i;
                    int[] nodes = byPart.get(i).stream().mapToInt(Integer::intValue).toArray();
                    parts.add(pool.submit(() -> expandWithFailover(loads.get(part), nodes, owner, alive, reassignments)));
                }
                IntList next = new IntList();
                for (Future<int[]> f : parts) {
                    for (int v : f.get()) {
                        if (!visited.get(v)) {
                            visited.set(v);
                            next.add(v);
                        }
                    }
                }
                level++;
                found = visited.get(t);
                frontier = next.toArray();
            }
            long millis = (System.nanoTime() - t0) / 1_000_000;
            long s0 = System.nanoTime();
            int ref = g.bfsDistance(s, t);
            long seq = (System.nanoTime() - s0) / 1_000_000;
            int dist = found ? level : -1;
            return new ReachResult(s, t, found, dist, ref, dist == ref, steps, millis, seq, p, workers.size(), reassignments.get());
        } finally {
            pool.shutdownNow();
        }
    }

    private int[] expandWithFailover(PartitionLoad load, int[] nodes, WorkerClient[] owner, List<WorkerClient> alive,
                                     AtomicInteger reassignments) throws Exception {
        Expand req = new Expand(load.jobId(), load.partition(), nodes);
        for (int attempt = 0; attempt < 2 * Math.max(1, alive.size()) + 2; attempt++) {
            WorkerClient w = owner[load.partition()];
            try {
                Expanded r = w.expand(req);
                if (r != null) return r.neighbours();
                w.load(load);
            } catch (Exception e) {
                log.warn("worker {} indisponible pour la partition {} : {}", w.name(), load.partition(), e.getMessage());
                alive.remove(w);
                if (alive.isEmpty()) throw new IllegalStateException("plus aucun worker disponible");
                owner[load.partition()] = loadSomewhere(load, load.partition() % alive.size(), alive, reassignments, true);
            }
        }
        throw new IllegalStateException("partition " + load.partition() + " impossible à traiter");
    }

    private WorkerClient loadSomewhere(PartitionLoad load, int start, List<WorkerClient> alive,
                                       AtomicInteger reassignments, boolean reassign) {
        for (int k = 0; k < alive.size(); k++) {
            WorkerClient w = alive.get((start + k) % alive.size());
            try {
                w.load(load);
                if (reassign || k > 0) reassignments.incrementAndGet();
                return w;
            } catch (Exception e) {
                log.warn("chargement de la partition {} sur {} impossible : {}", load.partition(), w.name(), e.getMessage());
            }
        }
        throw new IllegalStateException("aucun worker ne peut accueillir la partition " + load.partition());
    }

    static List<PartitionLoad> partition(Graph g, int p, String job) {
        int[] off = g.offsets(), tg = g.targets();
        List<PartitionLoad> out = new ArrayList<>(p);
        for (int part = 0; part < p; part++) {
            IntList nodes = new IntList(), targets = new IntList(), offsets = new IntList();
            offsets.add(0);
            for (int v = part; v < g.n; v += p) {
                nodes.add(v);
                for (int i = off[v]; i < off[v + 1]; i++) targets.add(tg[i]);
                offsets.add(targets.size());
            }
            out.add(new PartitionLoad(job, part, nodes.toArray(), offsets.toArray(), targets.toArray()));
        }
        return out;
    }

    static final class IntList {
        private int[] a = new int[16];
        private int size;

        void add(int v) {
            if (size == a.length) a = Arrays.copyOf(a, size * 2);
            a[size++] = v;
        }

        int size() {
            return size;
        }

        int[] toArray() {
            return Arrays.copyOf(a, size);
        }
    }
}
