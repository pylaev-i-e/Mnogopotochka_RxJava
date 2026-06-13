package com.rxjava.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableBasicTest {

    @Test
    void createBasicTest() {
        Observable<Integer> source = Observable.create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        });

        List<Integer> received = new ArrayList<>();
        List<String> events = new ArrayList<>();

        source.subscribe(received::add,
                error -> events.add("error"),
                () -> events.add("complete"));

        assertEquals(List.of(1, 2, 3), received);
        assertEquals(List.of("complete"), events);
    }

    @Test
    void waitForSubscriptionTest() {
        AtomicInteger subscriptions = new AtomicInteger(0);
        List<String> received = new ArrayList<>();
        Observable<String> source = Observable.create(observer -> {
            subscriptions.incrementAndGet();
            observer.onNext("hello");
            observer.onComplete();
        });

        assertEquals(0, subscriptions.get(), "без подписки источник не должен выполняться");

        source.subscribe(received::add);
        source.subscribe(received::add);

        assertEquals(2, subscriptions.get(), "каждая подписка запускает источник заново");
        assertEquals(List.of("hello", "hello"), received);
    }

    @Test
    void multiThreadTest() {
        List<String> received = new ArrayList<>();
        List<String> events = new ArrayList<>();

        Observable.just("a", "b", "c").subscribe(
                received::add,
                error -> events.add("error"),
                () -> events.add("complete"));

        assertEquals(List.of("a", "b", "c"), received);
        assertEquals(List.of("complete"), events);
    }

    @Test
    void closeTest() {
        List<Integer> received = new ArrayList<>();
        Observable<Integer> source = Observable.create(observer -> {
            observer.onNext(1);
            observer.onComplete();
            observer.onNext(2);
        });

        source.subscribe(received::add);

        assertEquals(List.of(1), received);
    }

    @Test
    void subscriberFailTest() {
        List<Throwable> errors = new ArrayList<>();

        Observable.just(1, 2, 3).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                throw new IllegalStateException("сбой в обработчике");
            }

            @Override
            public void onError(Throwable t) {
                errors.add(t);
            }

            @Override
            public void onComplete() {
                throw new AssertionError("onComplete не ожидался после ошибки");
            }
        });

        assertEquals(1, errors.size());
        assertTrue(errors.get(0) instanceof IllegalStateException,
                "исключение из onNext должно попасть в onError");
    }
}
