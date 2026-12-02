package fr.philo.it;

import fr.philo.philosopher.strategy.ZooKeeperStrategy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class ZooKeeperIT {
    private static TestingServer zk;

    @BeforeAll
    static void startZk() throws Exception {
        zk = new TestingServer(true);
    }

    @AfterAll
    static void stopZk() throws Exception {
        zk.close();
    }

    @Test
    @DisplayName("5 philosophes, verrous ZooKeeper : tous mangent, aucune violation")
    void cluster() throws Exception {
        try (Cluster c = new Cluster(5)) {
            c.monitor(Map.of());
            c.philosophers(5, "ZOOKEEPER", Map.of("philo.meals", 6, "philo.zookeeper", zk.getConnectString(),
                    "philo.think-min-ms", 0, "philo.think-max-ms", 5));
            c.startAll(5);
            await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(300)).until(() -> c.allStopped(5));
            await().atMost(Duration.ofSeconds(10)).until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == 30);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
        }
    }

    @Test
    @DisplayName("Panne d'un détenteur : sa session expire, ses verrous éphémères disparaissent, le voisin mange")
    void panneDuDetenteur() throws Exception {
        try (CuratorFramework a = client(); CuratorFramework b = client()) {
            ZooKeeperStrategy p0 = new ZooKeeperStrategy(a, 0, 5);
            ZooKeeperStrategy p1 = new ZooKeeperStrategy(b, 1, 5);
            assertThat(p0.acquire(1)).containsExactly(0, 1);
            ExecutorService p1Thread = Executors.newSingleThreadExecutor();
            Future<List<Integer>> waiting = p1Thread.submit(() -> p1.acquire(1));
            Thread.sleep(500);
            assertThat(waiting).isNotDone();
            a.getZookeeperClient().getZooKeeper().getTestable().injectSessionExpiration();
            assertThat(waiting.get(15, TimeUnit.SECONDS)).containsExactly(1, 2);
            p1Thread.submit(() -> p1.release(List.of(1, 2))).get(5, TimeUnit.SECONDS);
            p1Thread.shutdown();
        }
    }

    private static CuratorFramework client() {
        CuratorFramework c = CuratorFrameworkFactory.builder().connectString(zk.getConnectString())
                .sessionTimeoutMs(4000).connectionTimeoutMs(4000).retryPolicy(new RetryOneTime(200)).build();
        c.start();
        return c;
    }
}
