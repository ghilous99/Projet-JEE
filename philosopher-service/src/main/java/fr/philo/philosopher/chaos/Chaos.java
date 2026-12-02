package fr.philo.philosopher.chaos;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Component
@RestController
public class Chaos implements HandlerInterceptor {
    private volatile double dropRate;
    private volatile long delayMs;
    private volatile boolean down;
    private final AtomicLong dropped = new AtomicLong();

    public Chaos(@Value("${philo.chaos.drop-rate:0}") double dropRate,
                 @Value("${philo.chaos.delay-ms:0}") long delayMs) {
        this.dropRate = dropRate;
        this.delayMs = delayMs;
    }

    @PostMapping("/chaos")
    public Map<String, Object> configure(@RequestParam(required = false) Double dropRate,
                                         @RequestParam(required = false) Long delayMs,
                                         @RequestParam(required = false) Boolean down) {
        if (dropRate != null) this.dropRate = dropRate;
        if (delayMs != null) this.delayMs = delayMs;
        if (down != null) this.down = down;
        return state();
    }

    @GetMapping("/chaos")
    public Map<String, Object> state() {
        return Map.of("dropRate", dropRate, "delayMs", delayMs, "down", down, "dropped", dropped.get());
    }

    @Override
    public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) throws Exception {
        if (down || (dropRate > 0 && ThreadLocalRandom.current().nextDouble() < dropRate)) {
            dropped.incrementAndGet();
            res.sendError(503, "chaos : message perdu");
            return false;
        }
        if (delayMs > 0) Thread.sleep(delayMs);
        return true;
    }
}
