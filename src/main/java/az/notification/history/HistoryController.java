package az.notification.history;

import az.notification.security.CurrentUser;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;

@RestController
public class HistoryController {
    private final HistoryService history;

    HistoryController(HistoryService history) {
        this.history = history;
    }

    @GetMapping("/notifications/history")
    public HistoryPage list(@CurrentUser long userId, @RequestParam Instant from, @RequestParam Instant to,
                            @RequestParam(defaultValue = "50") int limit, @RequestParam(required = false) String cursor) {
        try {
            return history.page(userId, from, to, limit, cursor);
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalid.getMessage(), invalid);
        }
    }
}
