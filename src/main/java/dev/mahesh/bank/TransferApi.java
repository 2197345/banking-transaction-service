package dev.mahesh.bank;

import java.net.URI;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import static dev.mahesh.bank.Transfers.*;

@RestController
@RequestMapping("/api")
class TransferApi {
    private final Transfers service;

    TransferApi(Transfers service) {
        this.service = service;
    }

    @GetMapping("/accounts")
    List<Account> accounts() {
        return service.accounts();
    }

    @GetMapping("/transfers/{id}")
    Receipt transfer(@PathVariable String id) {
        return service.find(id);
    }

    @PostMapping("/transfers")
    ResponseEntity<Receipt> submit(@RequestHeader("Idempotency-Key") String key,
                                   @RequestBody Order order) {
        Result result = service.submit(key, order);
        return ResponseEntity.status(result.replay() ? 200 : 201)
                .location(URI.create("/api/transfers/" + result.receipt().id()))
                .header("Idempotent-Replay", Boolean.toString(result.replay()))
                .body(result.receipt());
    }

    @ExceptionHandler(Failure.class)
    ResponseEntity<Map<String, String>> error(Failure failure) {
        return ResponseEntity.status(failure.status).body(Map.of("error", failure.getMessage()));
    }
}
