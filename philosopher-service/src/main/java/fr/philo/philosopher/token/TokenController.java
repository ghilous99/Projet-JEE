package fr.philo.philosopher.token;

import fr.philo.philosopher.ModeManager;
import fr.philo.philosopher.token.TokenMessages.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.function.Function;

@RestController
@RequestMapping("/token")
public class TokenController {
    private final ModeManager modes;

    public TokenController(ModeManager modes) {
        this.modes = modes;
    }

    @PostMapping("/request")
    public ResponseEntity<Void> request(@RequestBody Request r, @RequestParam(defaultValue = "0") long epoch) {
        return handle(epoch, p -> p.onRequest(r));
    }

    @PostMapping("/release")
    public ResponseEntity<Void> release(@RequestBody Release r, @RequestParam(defaultValue = "0") long epoch) {
        return handle(epoch, p -> p.onRelease(r));
    }

    @PostMapping("/transfer")
    public ResponseEntity<Void> transfer(@RequestBody Transfer t, @RequestParam(defaultValue = "0") long epoch) {
        return handle(epoch, p -> p.onTransfer(t));
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        TokenProtocol p = modes.token();
        return p == null ? Map.of("mode", String.valueOf(modes.mode())) : p.snapshot();
    }

    private ResponseEntity<Void> handle(long epoch, Function<TokenProtocol, java.util.List<Outgoing>> action) {
        TokenProtocol p = modes.token();
        TokenTransport t = modes.transport();
        if (epoch != modes.epoch()) return ResponseEntity.ok().build();
        if (p == null || t == null) return ResponseEntity.status(409).build();
        t.send(action.apply(p));
        return ResponseEntity.ok().build();
    }
}
