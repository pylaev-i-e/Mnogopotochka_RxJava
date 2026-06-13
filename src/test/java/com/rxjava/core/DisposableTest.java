package com.rxjava.core;

import com.rxjava.schedulers.IOThreadScheduler;
import com.rxjava.schedulers.Scheduler;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DisposableTest {

    @Test
    void disposableTest() {
        Disposable disposable = Observable.just(1, 2, 3).subscribe(item -> {
        });

        assertFalse(disposable.isDisposed());
        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

}
