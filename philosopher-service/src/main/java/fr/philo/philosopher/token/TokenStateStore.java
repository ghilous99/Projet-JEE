package fr.philo.philosopher.token;

import com.fasterxml.jackson.databind.ObjectMapper;
import fr.philo.philosopher.token.TokenMessages.Transfer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public interface TokenStateStore {
    record TokenRecord(int fork, long seq, long uses) { }

    record State(int id, long clock, List<TokenRecord> tokens, long[] seqSeen, long[] released,
                 List<Transfer> outbox, Long pendingRequestTs) { }

    void save(State s);

    Optional<State> load();

    TokenStateStore NONE = new TokenStateStore() {
        public void save(State s) {
        }

        public Optional<State> load() {
            return Optional.empty();
        }
    };

    final class InMemory implements TokenStateStore {
        private final AtomicReference<State> state = new AtomicReference<>();

        public void save(State s) {
            state.set(s);
        }

        public Optional<State> load() {
            return Optional.ofNullable(state.get());
        }
    }

    final class FileStore implements TokenStateStore {
        private final Path file;
        private final ObjectMapper json;

        public FileStore(Path file, ObjectMapper json) {
            this.file = file;
            this.json = json;
        }

        public void save(State s) {
            try {
                Files.createDirectories(file.getParent());
                Path tmp = Files.createTempFile(file.getParent(), file.getFileName().toString(), ".tmp");
                json.writeValue(tmp.toFile(), s);
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                throw new UncheckedIOException("état du protocole non persisté", e);
            }
        }

        public Optional<State> load() {
            try {
                return Files.exists(file) ? Optional.of(json.readValue(file.toFile(), State.class)) : Optional.empty();
            } catch (IOException e) {
                throw new UncheckedIOException("état du protocole illisible", e);
            }
        }
    }
}
