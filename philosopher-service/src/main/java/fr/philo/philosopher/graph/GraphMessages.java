package fr.philo.philosopher.graph;

public final class GraphMessages {
    private GraphMessages() {
    }

    public record DegreeTask(String jobId, int taskId, int[] src, int[] dst, int work) { }

    public record DegreePartial(String jobId, int taskId, int[] nodes, long[] counts, String worker) { }

    public record PartitionLoad(String jobId, int partition, int[] nodes, int[] offsets, int[] targets) { }

    public record Expand(String jobId, int partition, int[] frontier) { }

    public record Expanded(int[] neighbours, String worker) { }
}
