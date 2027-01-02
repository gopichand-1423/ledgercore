package com.ledgercore.settlement;

import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class SettlementController {

    private final SettlementService settlements;

    SettlementController(SettlementService settlements) {
        this.settlements = settlements;
    }

    @GetMapping("/api/v1/journal-entries/{id}/settlement")
    SettlementResponse get(@PathVariable UUID id) {
        return settlements.get(id);
    }
}
