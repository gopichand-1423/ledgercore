package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** A deadlock shows up as a 500 (PostgreSQL aborts a victim), so exact status counts prove there were none. */
class LedgerConcurrencyIT extends ApiTestSupport {

    private static final int THREADS = 16;

    @Test
    void bidirectionalTransfersLoseNoUpdates() throws Exception {
        UUID a = fundedAsset(100_000);
        UUID b = fundedAsset(100_000);

        // Even tasks move 7 from A to B, odd tasks move 3 from B to A. The line
        // order flips with direction, which deadlocks without ordered locking.
        List<Integer> statuses = race(100, i -> i % 2 == 0
                ? postStatus(entry(credit(a, 7), debit(b, 7)))
                : postStatus(entry(credit(b, 3), debit(a, 3))));

        assertThat(statuses).containsOnly(201);
        assertThat(balance(a)).isEqualTo(100_000 - 50 * 7 + 50 * 3);
        assertThat(balance(b)).isEqualTo(100_000 + 50 * 7 - 50 * 3);
        assertThat(balance(a) + balance(b)).isEqualTo(200_000);
    }

    @Test
    void contendedTransfersNeverOverdraw() throws Exception {
        UUID a = fundedAsset(500);
        UUID b = account(AccountType.ASSET, false);

        List<Integer> statuses = race(60, i -> postStatus(entry(credit(a, 100), debit(b, 100))));

        assertThat(statuses).filteredOn(s -> s == 201).hasSize(5);
        assertThat(statuses).filteredOn(s -> s == 422).hasSize(55);
        assertThat(balance(a)).isZero();
        assertThat(balance(b)).isEqualTo(500);
    }

    @Test
    void scarceBidirectionalTransfersConserveFunds() throws Exception {
        UUID a = fundedAsset(100);
        UUID b = fundedAsset(100);

        List<Integer> statuses = race(80, i -> i % 2 == 0
                ? postStatus(entry(credit(a, 60), debit(b, 60)))
                : postStatus(entry(credit(b, 60), debit(a, 60))));

        assertThat(statuses).allMatch(s -> s == 201 || s == 422);
        long aToB = IntStream.range(0, 80).filter(i -> i % 2 == 0 && statuses.get(i) == 201).count();
        long bToA = IntStream.range(0, 80).filter(i -> i % 2 == 1 && statuses.get(i) == 201).count();
        assertThat(balance(a)).isEqualTo(100 - 60 * aToB + 60 * bToA).isNotNegative();
        assertThat(balance(b)).isEqualTo(100 + 60 * aToB - 60 * bToA).isNotNegative();
        assertThat(balance(a) + balance(b)).isEqualTo(200);
    }

    @Test
    void concurrentReversalsSucceedExactlyOnce() throws Exception {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);
        EntryResponse original = post(entry(debit(to, 100), credit(from, 100)));

        List<Integer> statuses = race(12, i -> client.post()
                .uri(ENTRIES + "/{id}/reverse", original.id())
                .header(KEY_HEADER, newKey())
                .exchange()
                .returnResult().getStatus().value());

        assertThat(statuses).filteredOn(s -> s == 201).hasSize(1);
        assertThat(statuses).filteredOn(s -> s == 422).hasSize(11);
        assertThat(balance(from)).isEqualTo(100);
        assertThat(balance(to)).isZero();
    }

    @FunctionalInterface
    private interface Task {
        int run(int index) throws Exception;
    }

    /** Releases all workers at once; results are returned in task order. */
    private static List<Integer> race(int count, Task task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int index = i;
                Callable<Integer> call = () -> {
                    start.await();
                    return task.run(index);
                };
                futures.add(pool.submit(call));
            }
            start.countDown();
            List<Integer> results = new ArrayList<>();
            for (Future<Integer> future : futures) {
                results.add(future.get(60, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }
}
