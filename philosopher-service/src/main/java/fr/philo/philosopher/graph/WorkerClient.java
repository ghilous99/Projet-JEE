package fr.philo.philosopher.graph;

import fr.philo.philosopher.graph.GraphMessages.*;

public interface WorkerClient {
    String name();

    DegreePartial degree(DegreeTask task) throws Exception;

    void load(PartitionLoad partition) throws Exception;

    Expanded expand(Expand request) throws Exception;
}
