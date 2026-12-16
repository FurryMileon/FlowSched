package com.ishland.flowsched.scheduler;

import com.ishland.flowsched.scheduler.support.TestContext;
import com.ishland.flowsched.scheduler.support.TestItem;
import com.ishland.flowsched.scheduler.support.TestSchedulerImpl;
import com.ishland.flowsched.scheduler.support.TestStatus;
import io.reactivex.rxjava3.core.Completable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class SchedulerTest {

    @Test
    public void testSimple() {
        final TestSchedulerImpl scheduler = new TestSchedulerImpl();
        long startTime = System.nanoTime();

        final long key = 1024L;
        AtomicBoolean spamLoaderRunning = new AtomicBoolean(true);
        ArrayList<CompletableFuture<Void>> spammedFutures = new ArrayList<>();

        Thread spamLoader = new Thread(() -> {
            Random random = new Random();
            while (spamLoaderRunning.get()) {
                long victim = random.nextLong(key - 1);
                ItemHolder<Long, TestItem, TestContext, Void> holder = scheduler.addTicket(victim, TestStatus.STATE_8, (Runnable) null);
                CompletableFuture<Void> future = holder.getFutureForStatus0(TestStatus.STATE_8);
                if (future.isCompletedExceptionally()) {
                    Assertions.fail();
                }
                spammedFutures.add(future);
                scheduler.removeTicket(victim, TestStatus.STATE_8);
                LockSupport.parkNanos(1_000L);
            }
        });
        spamLoader.start();

        scheduler.addTicket(key, TestStatus.STATE_7, () -> {
            System.out.println("reached STATE_7 after " + (System.nanoTime() - startTime) + "ns");
            scheduler.removeTicket(key, TestStatus.STATE_7);

            new Thread(() -> {
                LockSupport.parkNanos(100_000_000);
                long start2 = System.nanoTime();
                scheduler.addTicket(key, TestStatus.STATE_8, () -> {
                    System.out.println("reached STATE_8 after " + (System.nanoTime() - startTime) + "ns");
                    scheduler.removeTicket(key, TestStatus.STATE_8);
                    spamLoaderRunning.set(false);
                });
                scheduler.getHolder(key).getFutureForStatus0(TestStatus.STATE_8).whenComplete((unused, throwable) -> {
                    if (throwable != null) throwable.printStackTrace();
                    System.out.println("reached STATE_8 (future) after " + (System.nanoTime() - startTime) + "ns");
                });
//                scheduler.waitTickSync();
                System.out.println("task 2 initial submission took " + (System.nanoTime() - start2) + "ns");
            }).start();
        });
        scheduler.getHolder(key).getFutureForStatus0(TestStatus.STATE_7).whenComplete((unused, throwable) -> {
            if (throwable != null) throwable.printStackTrace();
            System.out.println("reached STATE_7 (future) after " + (System.nanoTime() - startTime) + "ns");
        });

//        scheduler.waitTickSync();
        System.out.println("task 1 initial submission took " + (System.nanoTime() - startTime) + "ns");

        for (TestStatus value : TestStatus.values()) {
            if (value.ordinal() == 0) continue;
            scheduler.getHolder(key).getFutureForStatus(value).thenRun(() -> {
                System.out.println("reached " + value + " after " + (System.nanoTime() - startTime) + "ns");
            });
        }

        while (scheduler.itemCount() != 0) {
            LockSupport.parkNanos(1_000_000L);
        }

        System.out.println("All unloaded after " + (System.nanoTime() - startTime) + "ns");

        for (CompletableFuture<Void> spammedFuture : spammedFutures) {
            if (!spammedFuture.isDone()) {
                Assertions.fail();
            }
        }


//        scheduler.shutdown();
    }

    @Test
    public void testCancelledWaiterCanReissueTicket() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final int key = 1;
        final var holder = scheduler.addTicket(key, WaiterStatus.BASE, null);
        final var retained = holder.getFutureForStatus(WaiterStatus.BASE);
        Assertions.assertFalse(retained.isDone());

        final List<String> callbacks = new ArrayList<>();
        scheduler.addTicket(key, WaiterStatus.READY, () -> callbacks.add("cancelled"));
        final var full = holder.getFutureForStatus(WaiterStatus.FULL);
        final var ready = holder.getFutureForStatus(WaiterStatus.READY);
        Assertions.assertFalse(full.isDone());
        Assertions.assertFalse(ready.isDone());

        final var reissued = full.exceptionallyCompose(failure -> {
            scheduler.addTicket(key, WaiterStatus.READY, () -> callbacks.add("reissued"));
            final var replacement = holder.getFutureForStatus(WaiterStatus.READY);
            Assertions.assertFalse(replacement.isDone(), "Reissued status has not been reached yet");
            return replacement;
        });

        scheduler.removeTicket(key, WaiterStatus.READY);
        scheduler.drain();

        for (var cancelled : List.of(full, ready)) {
            final var failure = Assertions.assertThrows(CompletionException.class, () -> cancelled.getNow(null));
            Assertions.assertSame(ItemHolder.UNLOADED_EXCEPTION, failure.getCause());
        }
        Assertions.assertTrue(retained.isDone(), "Retained waiter did not complete");
        retained.join();
        Assertions.assertTrue(reissued.isDone(), "Reissued waiter did not complete");
        reissued.join();
        Assertions.assertEquals(List.of("reissued"), callbacks);

        scheduler.removeTicket(key, WaiterStatus.READY);
        scheduler.removeTicket(key, WaiterStatus.BASE);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    private static final class QueuedScheduler extends StatusAdvancingScheduler<Integer, Void, Integer, Void> {
        private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();

        @Override
        protected Executor getBackgroundExecutor() {
            return tasks::addLast;
        }

        @Override
        protected WaiterStatus getUnloadedStatus() {
            return WaiterStatus.OFF;
        }

        @Override
        protected Integer makeContext(ItemHolder<Integer, Void, Integer, Void> holder, ItemStatus<Integer, Void, Integer> status,
                                      KeyStatusPair<Integer, Void, Integer>[] dependencies, boolean isUpgrade) {
            return holder.getKey();
        }

        private void drain() {
            for (int i = 0; !tasks.isEmpty(); i++) {
                Assertions.assertTrue(i < 64, "Scheduler did not settle");
                tasks.removeFirst().run();
            }
        }
    }

    private enum WaiterStatus implements ItemStatus<Integer, Void, Integer> {
        OFF, BASE, FULL, READY;

        private static final WaiterStatus[] ALL = values();

        @Override
        public WaiterStatus[] getAllStatuses() {
            return ALL;
        }

        @Override
        public Completable upgradeToThis(Integer context, Cancellable cancellable) {
            return Completable.complete();
        }

        @Override
        public Completable postUpgradeToThis(Integer context) {
            return Completable.complete();
        }

        @Override
        public Completable preDowngradeFromThis(Integer context, Cancellable cancellable) {
            return Completable.complete();
        }

        @Override
        public Completable downgradeFromThis(Integer context, Cancellable cancellable) {
            return Completable.complete();
        }

        @Override
        @SuppressWarnings("unchecked")
        public KeyStatusPair<Integer, Void, Integer>[] getDependencies(ItemHolder<Integer, Void, Integer, ?> holder) {
            return EMPTY_DEPENDENCIES;
        }
    }
}
