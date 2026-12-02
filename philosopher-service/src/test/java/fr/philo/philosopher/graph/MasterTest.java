package fr.philo.philosopher.graph;

import fr.philo.philosopher.graph.GraphMessages.*;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class MasterTest {
    static class FakeWorker implements WorkerClient {
        final String name;
        final long delayMs;
        final boolean broken;
        final AtomicInteger calls = new AtomicInteger();
        private final WorkerController impl = new WorkerController(
                new fr.philo.philosopher.PhilosopherProperties(0, 1, fr.philo.common.Mode.GATE, 0, false, 0, 0, 0, 0,
                        "", "none", "", "", 0, 0, "", 0, "", 0, ""));

        FakeWorker(String name, long delayMs, boolean broken) {
            this.name = name;
            this.delayMs = delayMs;
            this.broken = broken;
        }

        public String name() {
            return name;
        }

        private void behave() throws Exception {
            calls.incrementAndGet();
            if (broken) throw new java.io.IOException(name + " injoignable");
            if (delayMs > 0) Thread.sleep(delayMs);
        }

        public DegreePartial degree(DegreeTask t) throws Exception {
            behave();
            return WorkerController.computeDegree(t, name);
        }

        public void load(PartitionLoad p) throws Exception {
            behave();
            impl.load(p);
        }

        public Expanded expand(Expand e) throws Exception {
            behave();
            var r = impl.expand(e);
            return r.getStatusCode().value() == 404 ? null : r.getBody();
        }
    }

    @Test
    void degresSequentielsEtCsr() {
        Graph g = new Graph(4, new int[]{0, 0, 1, 2}, new int[]{1, 2, 2, 3});
        assertThat(g.degreesSequential()).containsExactly(2, 2, 3, 1);
        assertThat(g.bfsDistance(0, 3)).isEqualTo(2);
        assertThat(g.bfsDistance(3, 0)).isEqualTo(-1);
    }

    @Test
    @DisplayName("Chaque arc est dans exactement une tâche (pas de double comptage)")
    void decoupageSansRecouvrement() {
        Graph g = Graph.random(1000, 10_007, 1);
        List<DegreeTask> tasks = Master.split(g, 13, "j", 0);
        assertThat(tasks.stream().mapToInt(t -> t.src().length).sum()).isEqualTo(10_007);
    }

    @ParameterizedTest(name = "{0} workers, {1} tâches")
    @CsvSource({"1,1", "3,12", "5,50", "4,1000"})
    void degresDistribuesCorrects(int workers, int tasks) throws Exception {
        Graph g = Graph.random(5_000, 50_000, workers);
        List<WorkerClient> w = java.util.stream.IntStream.range(0, workers)
                .mapToObj(i -> (WorkerClient) new FakeWorker("W" + i, 0, false)).toList();
        Master.DegreeResult r = new Master(2_000).degrees(g, tasks, w);
        assertThat(r.correct()).isTrue();
        assertThat(r.tasksPerWorker().values().stream().mapToInt(Integer::intValue).sum()).isEqualTo(r.tasks());
    }

    @Test
    @DisplayName("Worker en panne : tâches redistribuées, worker exclu, résultat exact")
    void workerEnPanne() throws Exception {
        Graph g = Graph.random(2_000, 20_000, 3);
        FakeWorker dead = new FakeWorker("mort", 0, true);
        Master.DegreeResult r = new Master(2_000).degrees(g, 20, List.of(new FakeWorker("ok", 0, false), dead));
        assertThat(r.correct()).isTrue();
        assertThat(r.excludedWorkers()).containsExactly("mort");
        assertThat(r.failures()).isGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("Worker lent : relance spéculative, résultat tardif ignoré, résultat exact")
    void workerLent() throws Exception {
        Graph g = Graph.random(2_000, 20_000, 4);
        FakeWorker slow = new FakeWorker("lent", 1_500, false);
        Master.DegreeResult r = new Master(200).degrees(g, 10, List.of(slow, new FakeWorker("rapide", 0, false)));
        assertThat(r.correct()).isTrue();
        assertThat(r.speculativeLaunches()).isGreaterThanOrEqualTo(1);
        assertThat(r.millis()).isLessThan(1_500);
    }

    @Test
    @DisplayName("Tous les workers en panne : le Master termine seul")
    void secoursLocal() throws Exception {
        Graph g = Graph.random(500, 3_000, 5);
        Master.DegreeResult r = new Master(500).degrees(g, 6, List.of(new FakeWorker("a", 0, true), new FakeWorker("b", 0, true)));
        assertThat(r.correct()).isTrue();
        assertThat(r.localFallbackTasks()).isEqualTo(6);
    }

    @Test
    @DisplayName("Mockito : le Master réessaie une tâche dont le premier appel échoue")
    void reessaiAvecMock() throws Exception {
        Graph g = Graph.random(100, 500, 6);
        WorkerClient w = mock(WorkerClient.class);
        when(w.name()).thenReturn("mock");
        when(w.degree(any())).thenThrow(new RuntimeException("timeout"))
                .thenAnswer(inv -> WorkerController.computeDegree(inv.getArgument(0), "mock"));
        Master.DegreeResult r = new Master(1_000).degrees(g, 1, List.of(w));
        assertThat(r.correct()).isTrue();
        verify(w, times(2)).degree(any());
    }

    @ParameterizedTest(name = "graphe {0} nœuds / {1} arcs, {2} workers")
    @CsvSource({"200,600,1", "2000,6000,3", "5000,4000,4", "1000,30000,5"})
    void accessibiliteCorrecte(int n, int m, int workers) throws Exception {
        Graph g = Graph.random(n, m, n + m);
        List<WorkerClient> w = java.util.stream.IntStream.range(0, workers)
                .mapToObj(i -> (WorkerClient) new FakeWorker("W" + i, 0, false)).toList();
        for (int t : new int[]{0, 1, n / 2, n - 1}) {
            Master.ReachResult r = new Master(1_000).reach(g, 0, t, w, workers);
            assertThat(r.correct()).as("s=0 t=%d", t).isTrue();
            assertThat(r.distance()).isEqualTo(g.bfsDistance(0, t));
        }
    }

    @Test
    @DisplayName("Accessibilité : un worker tombe, sa partition est rechargée ailleurs")
    void accessibiliteAvecPanne() throws Exception {
        Graph g = Graph.random(3_000, 9_000, 9);
        FakeWorker ok = new FakeWorker("ok", 0, false);
        WorkerClient flaky = spy(new FakeWorker("flaky", 0, false));
        doCallRealMethod().doThrow(new java.io.IOException("panne")).when(flaky).expand(any());
        Master.ReachResult r = new Master(1_000).reach(g, 0, 2_999, List.of(ok, flaky), 2);
        assertThat(r.correct()).isTrue();
        assertThat(r.reassignments()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void cibleInaccessible() throws Exception {
        Graph g = new Graph(4, new int[]{0, 1}, new int[]{1, 0});
        Master.ReachResult r = new Master(1_000).reach(g, 0, 3, List.of(new FakeWorker("w", 0, false)), 1);
        assertThat(r.reachable()).isFalse();
        assertThat(r.correct()).isTrue();
    }
}
