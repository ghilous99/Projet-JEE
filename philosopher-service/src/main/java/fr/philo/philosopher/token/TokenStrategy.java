package fr.philo.philosopher.token;

import fr.philo.philosopher.strategy.ForkStrategy;

import java.util.List;

public class TokenStrategy implements ForkStrategy {
    private final TokenProtocol protocol;
    private final TokenTransport transport;
    private final long retransmitMs;

    public TokenStrategy(TokenProtocol protocol, TokenTransport transport, long retransmitMs) {
        this.protocol = protocol;
        this.transport = transport;
        this.retransmitMs = retransmitMs;
    }

    @Override
    public List<Integer> acquire(int meal) throws InterruptedException {
        if (!protocol.hasRequest()) transport.send(protocol.requestToEat());
        while (!protocol.awaitEating(retransmitMs)) {
            transport.send(protocol.retransmit());
        }
        return protocol.myForks();
    }

    @Override
    public List<Long> useNumbers(List<Integer> forks) {
        return forks.stream().map(protocol::uses).toList();
    }

    @Override
    public void release(List<Integer> forks) {
        transport.send(protocol.doneEating());
    }

    @Override
    public void close() {
        transport.close();
    }
}
