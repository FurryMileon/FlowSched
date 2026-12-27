package com.ishland.flowsched.scheduler;

import com.ishland.flowsched.scheduler.support.TestContext;
import com.ishland.flowsched.scheduler.support.TestItem;
import com.ishland.flowsched.scheduler.support.TestSchedulerImpl;
import com.ishland.flowsched.scheduler.support.TestStatus;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.subjects.CompletableSubject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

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

        // Nothing is loaded for a moment between the two requests, so wait for the loader to be told to stop too.
        while (spamLoaderRunning.get() || scheduler.itemCount() != 0) {
            LockSupport.parkNanos(1_000_000L);
        }
        try {
            spamLoader.join();
        } catch (InterruptedException e) {
            Assertions.fail(e);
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

    @Test
    public void testDependencyBelowOneStillPendingWaitsAndSurvivesItsRelease() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var dependent = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();

        final AtomicInteger high = new AtomicInteger();
        final AtomicInteger low = new AtomicInteger();
        final var highDeps = dependencies(0, WaiterStatus.READY);
        dependent.addDependencyTickets(scheduler, WaiterStatus.READY, highDeps, countingTicket(1, high));
        dependent.addDependencyTickets(scheduler, WaiterStatus.FULL, dependencies(0, WaiterStatus.BASE), countingTicket(1, low));
        Assertions.assertEquals(0, low.get(), "Lower dependency fired before the item reached it");
        scheduler.drain();
        Assertions.assertEquals(1, high.get());
        Assertions.assertEquals(1, low.get());

        releaseAndSettle(scheduler, dependent, WaiterStatus.READY, highDeps);
        Assertions.assertEquals(WaiterStatus.BASE, scheduler.getHolder(0).getStatus());
    }

    @Test
    public void testReachedDependencyCoveredByHigherTicketKeepsItemLoaded() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var dependent = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();

        final var highDeps = dependencies(0, WaiterStatus.READY);
        final var lowDeps = dependencies(0, WaiterStatus.FULL);
        dependent.addDependencyTickets(scheduler, WaiterStatus.READY, highDeps, countingTicket(1, new AtomicInteger()));
        scheduler.drain();

        final AtomicInteger low = new AtomicInteger();
        dependent.addDependencyTickets(scheduler, WaiterStatus.FULL, lowDeps, countingTicket(1, low));
        Assertions.assertEquals(1, low.get(), "Reached dependency must fire at once");
        Assertions.assertSame(scheduler.getHolder(0), dependent.getDependencyHolders(WaiterStatus.FULL)[0]);

        releaseAndSettle(scheduler, dependent, WaiterStatus.READY, highDeps);
        Assertions.assertEquals(WaiterStatus.FULL, scheduler.getHolder(0).getStatus());

        releaseAndSettle(scheduler, dependent, WaiterStatus.FULL, lowDeps);
        Assertions.assertNull(scheduler.getHolder(0), "Item still loaded after its last dependency went");
        scheduler.removeTicket(1, WaiterStatus.BASE);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testSharedTopDependencyKeepsCoveredStatusUntilLastRelease() {
        final Step[] steps = new Step[64];
        for (int i = 0; i < steps.length; i++) {
            steps[i] = new Step(steps, i, (all, status, key, reached) -> dependencies());
        }
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var owner = scheduler.addTicket(1, steps[1], null);
        scheduler.drain();

        final AtomicInteger ready = new AtomicInteger();
        final var top = dependencies(0, steps[63]);
        final var lower = dependencies(0, steps[32]);
        owner.addDependencyTickets(scheduler, steps[1], top, countingTicket(1, ready));
        scheduler.drain();
        owner.addDependencyTickets(scheduler, steps[2], top, countingTicket(1, ready));
        owner.addDependencyTickets(scheduler, steps[3], lower, countingTicket(1, ready));
        Assertions.assertEquals(3, ready.get());

        releaseAndSettle(scheduler, owner, steps[1], top);
        Assertions.assertSame(steps[63], scheduler.getHolder(0).getStatus());
        releaseAndSettle(scheduler, owner, steps[2], top);
        Assertions.assertSame(steps[32], scheduler.getHolder(0).getStatus());
        releaseAndSettle(scheduler, owner, steps[3], lower);
        Assertions.assertNull(scheduler.getHolder(0));
        scheduler.removeTicket(1, steps[1]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testEqualSizeDependencyRequestsFollowChangedKeysAndReloadedNeighbours() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var owner = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();

        final AtomicInteger ready = new AtomicInteger();
        final var left = dependencies(0, WaiterStatus.FULL);
        final var right = dependencies(2, WaiterStatus.FULL);
        owner.addDependencyTickets(scheduler, WaiterStatus.FULL, left, countingTicket(1, ready));
        owner.addDependencyTickets(scheduler, WaiterStatus.READY, right, countingTicket(1, ready));
        scheduler.drain();
        final var oldRight = scheduler.getHolder(2);
        Assertions.assertNotNull(oldRight);
        Assertions.assertSame(oldRight, owner.getDependencyHolders(WaiterStatus.READY)[0]);
        releaseAndSettle(scheduler, owner, WaiterStatus.READY, right);
        Assertions.assertNull(scheduler.getHolder(2));
        Assertions.assertSame(WaiterStatus.FULL, scheduler.getHolder(0).getStatus());

        owner.addDependencyTickets(scheduler, WaiterStatus.READY, right, countingTicket(1, ready));
        scheduler.drain();
        Assertions.assertEquals(3, ready.get());
        Assertions.assertSame(WaiterStatus.FULL, scheduler.getHolder(2).getStatus());
        Assertions.assertNotSame(oldRight, owner.getDependencyHolders(WaiterStatus.READY)[0]);

        releaseAndSettle(scheduler, owner, WaiterStatus.FULL, left);
        releaseAndSettle(scheduler, owner, WaiterStatus.READY, right);
        scheduler.removeTicket(1, WaiterStatus.BASE);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testDependencyViewExpiresBeforeNeighbourCanUnload() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var owner = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();
        final var deps = dependencies(0, WaiterStatus.BASE);
        owner.addDependencyTickets(scheduler, WaiterStatus.FULL, deps, new ItemTicket(
                ItemTicket.TicketType.DEPENDENCY, 1, () -> owner.setPinnedDependencyView(scheduler.getHolder(0))));
        scheduler.drain();
        final var neighbour = scheduler.getHolder(0);
        Assertions.assertNotNull(neighbour);
        owner.removeDependencyTickets(WaiterStatus.FULL, deps);
        // An intervening upgrade can still use the pinned neighbour without another request.
        Assertions.assertSame(neighbour, owner.getPinnedDependencyView());
        owner.scheduleFlushDependencyCache(scheduler);
        scheduler.drain();
        Assertions.assertNull(scheduler.getHolder(0));
        Assertions.assertNull(owner.getPinnedDependencyView());
        scheduler.removeTicket(1, WaiterStatus.BASE);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testWithdrawnDependencyTicketsAreNotRetained() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var neighbour = scheduler.addTicket(0, WaiterStatus.BASE, null);
        scheduler.drain();
        neighbour.setFlag(ItemHolder.FLAG_BROKEN); // it stays at BASE, so FULL keeps its waiters
        final var waiting = scheduler.addTicket(1, WaiterStatus.BASE, null);
        final var churning = scheduler.addTicket(2, WaiterStatus.BASE, null);
        scheduler.drain();

        final AtomicInteger kept = new AtomicInteger();
        final AtomicInteger withdrawn = new AtomicInteger();
        final var deps = dependencies(0, WaiterStatus.FULL);
        waiting.addDependencyTickets(scheduler, WaiterStatus.FULL, deps, countingTicket(1, kept));
        for (int i = 0; i < 100; i++) {
            churning.addDependencyTickets(scheduler, WaiterStatus.FULL, deps, countingTicket(2, withdrawn));
            releaseAndSettle(scheduler, churning, WaiterStatus.FULL, deps);
        }

        // Every ticket the neighbour still keeps is consumed once it gets there.
        neighbour.clearFlag(ItemHolder.FLAG_BROKEN);
        neighbour.markDirty(scheduler);
        scheduler.drain();
        Assertions.assertEquals(WaiterStatus.FULL, neighbour.getStatus());
        Assertions.assertEquals(1, kept.get());
        Assertions.assertEquals(0, withdrawn.get(), "Withdrawn tickets were still held");
    }

    @Test
    public void testDependencyAddedAfterUpgradeIsStillAwaited() {
        dependencyAddedAfterUpgradeIsAwaited(false);
    }

    @Test
    public void testDependencyAddedAfterUpgradeIsStillAwaitedOnceWaitersAreIndexed() {
        dependencyAddedAfterUpgradeIsAwaited(true);
    }

    private void dependencyAddedAfterUpgradeIsAwaited(boolean indexWaiters) {
        final CompletableSubject gate = CompletableSubject.create();
        final Step[] steps = Step.create(new Rules() {
            @Override
            public KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached) {
                // NEAR asks for the neighbour only once it has been reached, and DONE needs the same before it starts
                if (key == 1 && (status == 2 || status == 1 && reached >= 1)) return SchedulerTest.dependencies(0, all[2]);
                return SchedulerTest.dependencies();
            }

            @Override
            public Completable upgrade(int status, int key) {
                return key == 0 && status == 2 ? gate : Completable.complete();
            }
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final AtomicInteger other = new AtomicInteger();
        final var deps = dependencies(0, steps[2]);
        ItemHolder<Integer, Void, Integer, Void> keeping = null;
        if (indexWaiters) { // withdrawing one of two waiters indexes the neighbour's list by source
            keeping = scheduler.addTicket(2, steps[1], null);
            final var withdrawing = scheduler.addTicket(3, steps[1], null);
            scheduler.drain();
            keeping.addDependencyTickets(scheduler, steps[2], deps, countingTicket(2, other));
            withdrawing.addDependencyTickets(scheduler, steps[2], deps, countingTicket(3, new AtomicInteger()));
            withdrawing.removeDependencyTickets(steps[2], deps);
            withdrawing.scheduleFlushDependencyCache(scheduler);
            scheduler.drain();
            scheduler.removeTicket(3, steps[1]);
        }
        final var holder = scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        Assertions.assertEquals(steps[1], holder.getStatus(), "Upgraded while its dependency was still pending");

        gate.onComplete();
        scheduler.drain();
        Assertions.assertEquals(steps[2], holder.getStatus());

        scheduler.removeTicket(1, steps[2]);
        if (keeping != null) {
            Assertions.assertEquals(1, other.get());
            keeping.removeDependencyTickets(steps[2], deps);
            keeping.scheduleFlushDependencyCache(scheduler);
            scheduler.removeTicket(2, steps[1]);
        }
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testBatchRetainsOnlyChangedDependenciesUntilDowngrade() {
        final Step[] steps = Step.create((all, status, key, reached) -> {
            if (key != 1 || status != 1) return dependencies();
            return new KeyStatusPair[]{new KeyStatusPair<>(2, all[1]), new KeyStatusPair<>(reached < 1 ? 3 : 4, all[1])};
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var owner = scheduler.addTicket(1, steps[1], null);
        scheduler.drain();
        Assertions.assertSame(steps[1], owner.getStatus());
        Assertions.assertNull(scheduler.getHolder(3));
        Assertions.assertSame(steps[1], scheduler.getHolder(2).getStatus());
        Assertions.assertSame(steps[1], scheduler.getHolder(4).getStatus());
        scheduler.removeTicket(1, steps[1]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testBatchMayBeReleasedBeforeLastWaiterFires() {
        final CompletableSubject gate = CompletableSubject.create();
        final Step[] steps = Step.create(new Rules() {
            @Override
            public KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached) {
                if (key != 1 || status != 2 || reached >= 2) return SchedulerTest.dependencies();
                return new KeyStatusPair[]{new KeyStatusPair<>(2, all[1]), new KeyStatusPair<>(3, all[1])};
            }

            @Override
            public Completable upgrade(int status, int key) {
                return key == 3 ? gate : Completable.complete();
            }
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var owner = scheduler.addTicket(1, steps[1], null);
        final AtomicInteger fired = new AtomicInteger();
        scheduler.addTicket(1, steps[2], fired::incrementAndGet);
        scheduler.drain();
        Assertions.assertSame(steps[1], owner.getStatus());
        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();
        Assertions.assertNull(scheduler.getHolder(2));
        scheduler.addTicket(1, steps[2], fired::incrementAndGet);
        scheduler.drain();
        Assertions.assertEquals(0, fired.get());
        gate.onComplete();
        scheduler.drain();
        Assertions.assertEquals(1, fired.get());
        Assertions.assertSame(steps[2], owner.getStatus());
        scheduler.removeTicket(1, steps[2]);
        scheduler.removeTicket(1, steps[1]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testFailureWhileAddingDependenciesBreaksTheItemAndReleasesThem() {
        final Step[] steps = Step.create((all, status, key, reached) -> key == 1 && status == 2
                ? new KeyStatusPair[]{new KeyStatusPair<>(2, all[1]), new KeyStatusPair<>(0, all[1])}
                : dependencies());
        final IllegalStateException failure = new IllegalStateException("cannot create the second neighbour");
        final List<Throwable> failures = new ArrayList<>();
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]) {
            @Override
            protected void onItemConstruct(ItemHolder<Integer, Void, Integer, Void> holder) {
                if (holder.getKey() == 0) throw failure;
            }

            @Override
            protected ExceptionHandlingAction handleTransactionException(ItemHolder<Integer, Void, Integer, Void> holder,
                                                                         ItemStatus<Integer, Void, Integer> nextStatus,
                                                                         boolean isUpgrade, Throwable throwable) {
                failures.add(throwable);
                return ExceptionHandlingAction.MARK_BROKEN;
            }
        };
        final var holder = scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        Assertions.assertEquals(List.of(failure), failures);
        Assertions.assertTrue((holder.getFlags() & ItemHolder.FLAG_BROKEN) != 0, "Failed item is not marked broken");
        Assertions.assertNull(scheduler.getHolder(2), "Dependency added before the failure is still held");

        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testRepeatedlyCancelledRequestsForAnUnawaitedDependencyDoNotPileUp() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var neighbour = scheduler.addTicket(0, WaiterStatus.BASE, null);
        scheduler.drain();
        neighbour.setFlag(ItemHolder.FLAG_BROKEN); // stalled below FULL
        final var dependent = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();
        dependent.addDependencyTicket(scheduler, 0, WaiterStatus.FULL, countingTicket(1, new AtomicInteger()));

        final AtomicInteger withdrawn = new AtomicInteger();
        final var deps = dependencies(0, WaiterStatus.FULL);
        for (int i = 0; i < 100; i++) {
            dependent.addDependencyTickets(scheduler, WaiterStatus.READY, deps, countingTicket(1, withdrawn));
            releaseAndSettle(scheduler, dependent, WaiterStatus.READY, deps);
        }
        // a live request naming the neighbour twice still waits, and fires once
        final AtomicInteger live = new AtomicInteger();
        final KeyStatusPair<Integer, Void, Integer>[] twice = new KeyStatusPair[]{deps[0], deps[0]};
        dependent.addDependencyTickets(scheduler, WaiterStatus.READY, twice,
                new ItemTicket(ItemTicket.TicketType.DEPENDENCY, 1, live::incrementAndGet, 2));
        Assertions.assertEquals(0, live.get());

        neighbour.clearFlag(ItemHolder.FLAG_BROKEN);
        neighbour.markDirty(scheduler);
        scheduler.drain();
        Assertions.assertEquals(1, live.get());
        Assertions.assertEquals(0, withdrawn.get(), "Cancelled requests were still waiting");
    }

    @Test
    public void testFailedPostUpgradeDependencyChangeReleasesEverything() {
        final Step[] steps = Step.create((all, status, key, reached) -> {
            if (key != 1 || status != 1) return dependencies();
            if (reached < 1) return dependencies(2, all[1]);
            return new KeyStatusPair[]{new KeyStatusPair<>(0, all[1]), new KeyStatusPair<>(2, all[1])};
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]) {
            @Override
            protected void onItemConstruct(ItemHolder<Integer, Void, Integer, Void> holder) {
                if (holder.getKey() == 0) throw new IllegalStateException("cannot create the added neighbour");
            }
        };
        final var holder = scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        Assertions.assertTrue((holder.getFlags() & ItemHolder.FLAG_BROKEN) != 0);
        Assertions.assertNull(scheduler.getHolder(2), "Previous dependency is still held");

        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testBrokenUpgradeReleasesItsDependencies() {
        final Step[] steps = Step.create(new Rules() {
            @Override
            public KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached) {
                return key == 1 && status == 2 ? SchedulerTest.dependencies(0, all[1]) : SchedulerTest.dependencies();
            }

            @Override
            public Completable upgrade(int status, int key) {
                return key == 1 && status == 2 ? Completable.error(new IllegalStateException("broken")) : Completable.complete();
            }
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var holder = scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        Assertions.assertTrue((holder.getFlags() & ItemHolder.FLAG_BROKEN) != 0);
        Assertions.assertNull(scheduler.getHolder(0), "Broken item still pins its neighbour");

        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testWaiterFailedByDowngradeCanReissueTicket() {
        final QueuedScheduler scheduler = new QueuedScheduler();
        final var holder = scheduler.addTicket(1, WaiterStatus.BASE, null);
        scheduler.drain();
        scheduler.addTicket(1, WaiterStatus.READY, null);
        final var reissued = holder.getFutureForStatus(WaiterStatus.READY).exceptionallyCompose(failure -> {
            scheduler.addTicket(1, WaiterStatus.READY, null);
            return holder.getFutureForStatus(WaiterStatus.READY);
        });
        scheduler.removeTicket(1, WaiterStatus.READY);
        scheduler.removeTicket(1, WaiterStatus.BASE);
        scheduler.drain();

        Assertions.assertTrue(reissued.isDone(), "Reissued waiter did not complete");
        reissued.join();
        scheduler.removeTicket(1, WaiterStatus.READY);
        scheduler.drain();
        Assertions.assertEquals(0, scheduler.itemCount());
    }

    @Test
    public void testTicketAddedWhileACancelledDowngradeFiresTicketsIsFired() {
        final AtomicBoolean block = new AtomicBoolean(true);
        final Step[] steps = Step.create(new Rules() {
            @Override
            public KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached) {
                return SchedulerTest.dependencies();
            }

            @Override
            public Completable downgrade(int status, Cancellable cancellable) {
                return status == 2 && block.getAndSet(false) ? blockedUntilCancelled(cancellable) : Completable.complete();
            }
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var holder = scheduler.addTicket(1, steps[1], null);
        scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();
        Assertions.assertEquals(steps[1], holder.getStatus()); // downgrade applied, not finished

        final AtomicInteger late = new AtomicInteger();
        scheduler.addTicket(1, ItemTicket.TicketType.EXTERNAL, "first", steps[2],
                () -> scheduler.addTicket(1, ItemTicket.TicketType.EXTERNAL, "second", steps[2], late::incrementAndGet));
        scheduler.drain();
        Assertions.assertEquals(steps[2], holder.getStatus());
        Assertions.assertEquals(1, late.get(), "Ticket added during the restore was never fired");
    }

    @Test
    public void testSwappedTicketWaitsForTheRunningDowngrade() {
        final AtomicBoolean block = new AtomicBoolean(true);
        final Step[] steps = Step.create(new Rules() {
            @Override
            public KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached) {
                return SchedulerTest.dependencies();
            }

            @Override
            public Completable preDowngrade(int status, Cancellable cancellable) {
                return status == 2 && block.getAndSet(false) ? blockedUntilCancelled(cancellable) : Completable.complete();
            }
        });
        final QueuedScheduler scheduler = new QueuedScheduler(steps[0]);
        final var holder = scheduler.addTicket(1, steps[1], null);
        scheduler.addTicket(1, steps[2], null);
        scheduler.drain();
        scheduler.removeTicket(1, steps[2]);
        scheduler.drain();

        final AtomicInteger fired = new AtomicInteger();
        scheduler.swapTicket(1, steps[1], new ItemTicket(ItemTicket.TicketType.EXTERNAL, 1, null),
                steps[2], new ItemTicket(ItemTicket.TicketType.EXTERNAL, "swapped", fired::incrementAndGet));
        Assertions.assertEquals(0, fired.get(), "Fired while the item was on its way down");
        scheduler.drain();
        Assertions.assertEquals(1, fired.get());
        Assertions.assertEquals(steps[2], holder.getStatus());
    }

    @Test
    @Timeout(20)
    public void testFailedConstructionDoesNotLeaveTheItemMapLocked() throws InterruptedException {
        final CountDownLatch insideWriteLock = new CountDownLatch(1);
        final CountDownLatch leaveWriteLock = new CountDownLatch(1);
        final QueuedScheduler scheduler = new QueuedScheduler() {
            @Override
            protected void onItemConstruct(ItemHolder<Integer, Void, Integer, Void> holder) {
                if (holder.getKey() == 2) throw new IllegalStateException("cannot create");
            }

            @Override
            protected void onItemCreation(ItemHolder<Integer, Void, Integer, Void> holder) {
                if (holder.getKey() != 1) return;
                insideWriteLock.countDown();
                try {
                    leaveWriteLock.await();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        };
        final Thread writer = daemon(() -> scheduler.addTicket(1, WaiterStatus.BASE, null));
        insideWriteLock.await();
        // finds the map write locked, so it looks the key up again under the read lock and constructs from there
        final Thread failing = daemon(() -> Assertions.assertThrows(RuntimeException.class,
                () -> scheduler.addTicket(2, WaiterStatus.BASE, null)));
        while (failing.getState() != Thread.State.WAITING) Thread.onSpinWait();
        leaveWriteLock.countDown();
        writer.join();
        failing.join();

        final Thread later = daemon(() -> scheduler.addTicket(3, WaiterStatus.BASE, null));
        later.join(5_000);
        Assertions.assertFalse(later.isAlive(), "The item map stayed locked");
    }

    private static Thread daemon(Runnable body) {
        final Thread thread = new Thread(body);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static Completable blockedUntilCancelled(Cancellable cancellable) {
        final CompletableSubject subject = CompletableSubject.create();
        cancellable.setup(() -> subject.onError(new CancellationException()));
        return subject;
    }

    @SuppressWarnings("unchecked")
    private static KeyStatusPair<Integer, Void, Integer>[] dependencies(int key, ItemStatus<Integer, Void, Integer> status) {
        return new KeyStatusPair[]{new KeyStatusPair<>(key, status)};
    }

    @SuppressWarnings("unchecked")
    private static KeyStatusPair<Integer, Void, Integer>[] dependencies() {
        return ItemStatus.EMPTY_DEPENDENCIES;
    }

    private static ItemTicket countingTicket(int source, AtomicInteger fired) {
        return new ItemTicket(ItemTicket.TicketType.DEPENDENCY, source, fired::incrementAndGet);
    }

    private static void releaseAndSettle(QueuedScheduler scheduler, ItemHolder<Integer, Void, Integer, Void> dependent,
                                         ItemStatus<Integer, Void, Integer> status, KeyStatusPair<Integer, Void, Integer>[] dependencies) {
        dependent.removeDependencyTickets(status, dependencies);
        dependent.scheduleFlushDependencyCache(scheduler);
        scheduler.drain();
    }

    /**
     * Ticket operations are seeded; thread interleavings and the random cancellations in TestStatus are not.
     * <p>
     * Each round leaves some tickets held and then changes nothing until the scheduler settles, so a lost tick
     * or an unflushed dependency cannot be rescued by a later ticket change.
     */
    @Test
    @Timeout(20)
    public void testRandomTicketChurnSettlesAndUnloads() throws InterruptedException {
        final long seed = 0x5EEDL;
        final int threads = 4;
        final int rounds = 40;
        final int opsPerRound = 60;
        final int keys = 12; // key n depends on all keys below it
        final int maxHeldPerThread = 3;

        final Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        final TestSchedulerImpl scheduler = new TestSchedulerImpl() {
            @Override
            protected ExceptionHandlingAction handleTransactionException(ItemHolder<Long, TestItem, TestContext, Void> holder,
                                                                         ItemStatus<Long, TestItem, TestContext> nextStatus,
                                                                         boolean isUpgrade, Throwable throwable) {
                failures.add(throwable);
                return super.handleTransactionException(holder, nextStatus, isUpgrade, throwable);
            }
        };
        final Queue<CompletableFuture<Void>> requested = new ConcurrentLinkedQueue<>();
        final Random[] randoms = new Random[threads];
        final List<List<HeldTicket>> held = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            randoms[t] = new Random(seed + t);
            held.add(new ArrayList<>());
        }

        for (int round = 0; round < rounds; round++) {
            final Thread[] workers = new Thread[threads];
            for (int t = 0; t < threads; t++) {
                final Random random = randoms[t];
                final List<HeldTicket> mine = held.get(t);
                workers[t] = new Thread(() -> {
                    for (int op = 0; op < opsPerRound; op++) {
                        if (mine.size() == maxHeldPerThread || (!mine.isEmpty() && random.nextBoolean())) {
                            release(scheduler, mine.remove(random.nextInt(mine.size())));
                        } else {
                            final long key = random.nextInt(keys);
                            final TestStatus status = TestStatus.values()[1 + random.nextInt(TestStatus.values().length - 1)];
                            final Object source = new Object();
                            final AtomicBoolean fired = new AtomicBoolean();
                            final var holder = scheduler.addTicket(key, ItemTicket.TicketType.EXTERNAL, source, status, () -> fired.set(true));
                            final CompletableFuture<Void> future = holder.getFutureForStatus0(status);
                            requested.add(future);
                            mine.add(new HeldTicket(key, status, source, fired, future));
                        }
                        // jitter only, to land ticket changes in the middle of transitions
                        if (random.nextInt(4) == 0) LockSupport.parkNanos(random.nextInt(50_000));
                    }
                });
                workers[t].setDaemon(true);
                workers[t].setUncaughtExceptionHandler((thread, throwable) -> failures.add(throwable));
                workers[t].start();
            }
            for (Thread worker : workers) {
                worker.join(5_000L);
                Assertions.assertFalse(worker.isAlive(), "Ticket thread is stuck");
            }
            Assertions.assertTrue(failures.isEmpty(), () -> "Failures: " + failures);

            final int currentRound = round;
            await(() -> isSettled(scheduler, keys, held),
                    () -> "Round " + currentRound + " (seed " + seed + ") did not settle:\n" + describe(scheduler, keys));
        }

        for (List<HeldTicket> mine : held) {
            for (HeldTicket ticket : mine) {
                release(scheduler, ticket);
            }
        }
        await(() -> scheduler.itemCount() == 0,
                () -> "Items not unloaded (seed " + seed + "):\n" + describe(scheduler, keys));
        await(() -> requested.stream().allMatch(CompletableFuture::isDone),
                () -> "Requested futures left incomplete (seed " + seed + "): "
                        + requested.stream().filter(future -> !future.isDone()).count());
        Assertions.assertTrue(failures.isEmpty(), () -> "Failures: " + failures);
    }

    private record HeldTicket(long key, TestStatus status, Object source, AtomicBoolean fired,
                              CompletableFuture<Void> future) {
    }

    private static void release(TestSchedulerImpl scheduler, HeldTicket ticket) {
        Assertions.assertFalse(ticket.future().isCompletedExceptionally(), "Future of a held ticket failed");
        scheduler.removeTicket(ticket.key(), ItemTicket.TicketType.EXTERNAL, ticket.source(), ticket.status());
    }

    private static boolean isSettled(TestSchedulerImpl scheduler, int keys, List<List<HeldTicket>> held) {
        for (long key = 0; key < keys; key++) {
            final var holder = scheduler.getHolder(key);
            if (holder == null) continue;
            synchronized (holder) {
                if (!holder.isOpen() || holder.isBusy()) return false;
                if (holder.getTargetStatus() == TestStatus.STATE_0 || holder.getStatus() != holder.getTargetStatus()) return false;
            }
            if (holder.isDependencyDirty()) return false;
        }
        for (List<HeldTicket> mine : held) {
            for (HeldTicket ticket : mine) {
                final var holder = scheduler.getHolder(ticket.key());
                if (holder == null || !ticket.fired().get()) return false;
                final CompletableFuture<Void> future = holder.getFutureForStatus0(ticket.status());
                if (!future.isDone() || future.isCompletedExceptionally()) return false;
            }
        }
        return true;
    }

    private static String describe(TestSchedulerImpl scheduler, int keys) {
        final StringBuilder builder = new StringBuilder();
        for (long key = 0; key < keys; key++) {
            final var holder = scheduler.getHolder(key);
            if (holder == null) continue;
            synchronized (holder) {
                if (!holder.isOpen()) continue;
                builder.append("key ").append(key)
                        .append(": status=").append(holder.getStatus())
                        .append(" target=").append(holder.getTargetStatus())
                        .append(" busy=").append(holder.isBusy())
                        .append(" flags=").append(holder.getFlags());
            }
            builder.append(" dirty=").append(holder.isDependencyDirty()).append('\n');
        }
        return builder.toString();
    }

    private static void await(BooleanSupplier condition, Supplier<String> message) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0) Assertions.fail(message.get());
            LockSupport.parkNanos(100_000L);
        }
    }

    private static class QueuedScheduler extends StatusAdvancingScheduler<Integer, Void, Integer, Void> {
        private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
        private final ItemStatus<Integer, Void, Integer> unloaded;

        private QueuedScheduler() {
            this(WaiterStatus.OFF);
        }

        private QueuedScheduler(ItemStatus<Integer, Void, Integer> unloaded) {
            this.unloaded = unloaded;
        }

        @Override
        protected Executor getBackgroundExecutor() {
            return tasks::addLast;
        }

        @Override
        protected ItemStatus<Integer, Void, Integer> getUnloadedStatus() {
            return unloaded;
        }

        @Override
        protected Integer makeContext(ItemHolder<Integer, Void, Integer, Void> holder, ItemStatus<Integer, Void, Integer> status,
                                      KeyStatusPair<Integer, Void, Integer>[] dependencies, boolean isUpgrade) {
            return holder.getKey();
        }

        void drain() {
            for (int i = 0; !tasks.isEmpty(); i++) {
                Assertions.assertTrue(i < 64, "Scheduler did not settle");
                tasks.removeFirst().run();
            }
        }
    }

    private interface Rules {
        KeyStatusPair<Integer, Void, Integer>[] dependencies(Step[] all, int status, int key, int reached);

        default Completable upgrade(int status, int key) {
            return Completable.complete();
        }

        default Completable preDowngrade(int status, Cancellable cancellable) {
            return Completable.complete();
        }

        default Completable downgrade(int status, Cancellable cancellable) {
            return Completable.complete();
        }
    }

    /** OFF, NEAR and DONE statuses whose dependencies and upgrades a test scripts. */
    private static final class Step implements ItemStatus<Integer, Void, Integer> {
        private final Step[] all;
        private final int ordinal;
        private final Rules rules;

        private Step(Step[] all, int ordinal, Rules rules) {
            this.all = all;
            this.ordinal = ordinal;
            this.rules = rules;
        }

        private static Step[] create(Rules rules) {
            final Step[] all = new Step[3];
            for (int i = 0; i < all.length; i++) {
                all[i] = new Step(all, i, rules);
            }
            return all;
        }

        @Override
        public Step[] getAllStatuses() {
            return all;
        }

        @Override
        public int ordinal() {
            return ordinal;
        }

        @Override
        public Completable upgradeToThis(Integer context, Cancellable cancellable) {
            return rules.upgrade(ordinal, context);
        }

        @Override
        public Completable postUpgradeToThis(Integer context) {
            return Completable.complete();
        }

        @Override
        public Completable preDowngradeFromThis(Integer context, Cancellable cancellable) {
            return rules.preDowngrade(ordinal, cancellable);
        }

        @Override
        public Completable downgradeFromThis(Integer context, Cancellable cancellable) {
            return rules.downgrade(ordinal, cancellable);
        }

        @Override
        public KeyStatusPair<Integer, Void, Integer>[] getDependencies(ItemHolder<Integer, Void, Integer, ?> holder) {
            return rules.dependencies(all, ordinal, holder.getKey(), holder.getStatus().ordinal());
        }

        @Override
        public boolean hasUniqueDependencyKeys() {
            return true;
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
