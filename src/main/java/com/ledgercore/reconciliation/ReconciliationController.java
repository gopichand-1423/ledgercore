package com.ledgercore.reconciliation;

import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/reconciliation/runs")
class ReconciliationController {

    private final ReconciliationService reconciliation;

    ReconciliationController(ReconciliationService reconciliation) {
        this.reconciliation = reconciliation;
    }

    @PostMapping
    ResponseEntity<ReconciliationReport> run() {
        ReconciliationReport report = reconciliation.run();
        return ResponseEntity.created(URI.create("/api/v1/reconciliation/runs/" + report.id())).body(report);
    }

    @GetMapping("/latest")
    ReconciliationReport latest() {
        return reconciliation.latest();
    }

    @GetMapping("/{id}")
    ReconciliationReport get(@PathVariable UUID id) {
        return reconciliation.get(id);
    }
}
