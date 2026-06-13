package com.rxjava.schedulers;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulerTest {

    @Test
    void singleSchedulerTest() throws InterruptedException {
        String threadName = runAndGetThreadName(new SingleThreadScheduler());

        assertTrue(threadName.startsWith("single-thread"),
                "задача должна выполниться в single-thread, а не: " + threadName);
    }

    @Test
    void ioSchedulerTest() throws InterruptedException {
        String threadName = runAndGetThreadName(new IOThreadScheduler());

        assertTrue(threadName.startsWith("io-thread"),
                "задача должна выполниться в io-thread, а не: " + threadName);
    }

    @Test
    void computationSchedulerTest() throws InterruptedException {
        String threadName = runAndGetThreadName(new ComputationScheduler());

        assertTrue(threadName.startsWith("computation-thread"),
                "задача должна выполниться в computation-thread, а не: " + threadName);
    }

    @Test
    void schedulersFactoryTest() {
        assertInstanceOf(IOThreadScheduler.class, Schedulers.io());
        assertInstanceOf(ComputationScheduler.class, Schedulers.computation());
        assertInstanceOf(SingleThreadScheduler.class, Schedulers.single());
    }

    private static String runAndGetThreadName(Scheduler scheduler) throws InterruptedException {
        AtomicReference<String> threadName = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);

        scheduler.execute(() -> {
            threadName.set(Thread.currentThread().getName());
            done.countDown();
        });

        assertTrue(done.await(2, TimeUnit.SECONDS), "планировщик не успел выполнить задачу");
        return threadName.get();
    }
}
