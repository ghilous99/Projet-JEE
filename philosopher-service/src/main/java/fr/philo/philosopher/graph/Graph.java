package fr.philo.philosopher.graph;

import java.util.*;

public final class Graph {
    public final int n;
    public final int[] src;
    public final int[] dst;
    private int[] offsets;
    private int[] targets;

    public Graph(int n, int[] src, int[] dst) {
        if (src.length != dst.length) throw new IllegalArgumentException("src/dst de tailles différentes");
        this.n = n;
        this.src = src;
        this.dst = dst;
    }

    public static Graph random(int n, int m, long seed) {
        SplittableRandom r = new SplittableRandom(seed);
        int[] s = new int[m], d = new int[m];
        for (int k = 0; k < m; k++) {
            int u = r.nextInt(n), v;
            do v = r.nextInt(n); while (v == u && n > 1);
            s[k] = u;
            d[k] = v;
        }
        return new Graph(n, s, d);
    }

    public int edges() {
        return src.length;
    }

    public long[] degreesSequential() {
        long[] deg = new long[n];
        for (int k = 0; k < src.length; k++) {
            deg[src[k]]++;
            deg[dst[k]]++;
        }
        return deg;
    }

    public synchronized int[] offsets() {
        buildCsr();
        return offsets;
    }

    public synchronized int[] targets() {
        buildCsr();
        return targets;
    }

    private void buildCsr() {
        if (offsets != null) return;
        offsets = new int[n + 1];
        for (int u : src) offsets[u + 1]++;
        for (int v = 0; v < n; v++) offsets[v + 1] += offsets[v];
        targets = new int[src.length];
        int[] pos = Arrays.copyOf(offsets, n);
        for (int k = 0; k < src.length; k++) targets[pos[src[k]]++] = dst[k];
    }

    public int bfsDistance(int s, int t) {
        int[] off = offsets(), tg = targets();
        int[] dist = new int[n];
        Arrays.fill(dist, -1);
        ArrayDeque<Integer> q = new ArrayDeque<>();
        dist[s] = 0;
        q.add(s);
        while (!q.isEmpty()) {
            int u = q.poll();
            if (u == t) return dist[u];
            for (int i = off[u]; i < off[u + 1]; i++) {
                int v = tg[i];
                if (dist[v] < 0) {
                    dist[v] = dist[u] + 1;
                    q.add(v);
                }
            }
        }
        return -1;
    }
}
