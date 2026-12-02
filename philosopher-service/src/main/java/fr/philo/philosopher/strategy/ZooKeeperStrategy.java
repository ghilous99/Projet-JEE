package fr.philo.philosopher.strategy;

import fr.philo.common.ForkRules;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.locks.InterProcessMultiLock;

import java.util.List;

public class ZooKeeperStrategy implements ForkStrategy {
    private final CuratorFramework zk;
    private final int id;
    private final int n;
    private InterProcessMultiLock current;

    public ZooKeeperStrategy(CuratorFramework zk, int id, int n) {
        this.zk = zk;
        this.id = id;
        this.n = n;
    }

    @Override
    public List<Integer> acquire(int meal) throws InterruptedException {
        List<Integer> forks = ForkRules.neighbours(id, n);
        InterProcessMultiLock lock = new InterProcessMultiLock(zk,
                forks.stream().map(f -> "/philo/forks/F" + f).toList());
        try {
            lock.acquire();
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("ZooKeeper indisponible", e);
        }
        current = lock;
        return forks;
    }

    @Override
    public List<Long> useNumbers(List<Integer> forks) {
        try {
            List<Long> uses = new java.util.ArrayList<>();
            for (int f : forks) {
                String path = "/philo/uses/F" + f;
                try {
                    zk.create().creatingParentsIfNeeded().forPath(path, "0".getBytes());
                } catch (org.apache.zookeeper.KeeperException.NodeExistsException ignored) {
                }
                long next = Long.parseLong(new String(zk.getData().forPath(path))) + 1;
                zk.setData().forPath(path, String.valueOf(next).getBytes());
                uses.add(next);
            }
            return uses;
        } catch (Exception e) {
            return List.of();
        }
    }

    @Override
    public void release(List<Integer> forks) {
        try {
            if (current != null) current.release();
        } catch (Exception e) {
            throw new IllegalStateException("libération ZooKeeper impossible", e);
        } finally {
            current = null;
        }
    }
}
