package com.rxjava.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class ErrorHandlingTest {

    @Test
    void sourceErrorTest() {
        List<Throwable> errors = new ArrayList<>();

        Observable<Integer> source = Observable.create(observer -> {
            observer.onNext(1);
            throw new RuntimeException("источник сломался");
        });

        source.subscribe(item -> {
        }, errors::add);

        assertEquals(1, errors.size());
        assertEquals("источник сломался", errors.get(0).getMessage());
    }

    @Test
    void mappErrorTest() {
        List<Integer> received = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();

        Observable.just(1, 2, 0, 4)
                .map(x -> 100 / x) // деление на ноль на третьем элементе
                .subscribe(received::add, errors::add);

        assertEquals(List.of(100, 50), received);
        assertEquals(1, errors.size());
        assertInstanceOf(ArithmeticException.class, errors.get(0));
    }

    @Test
    void observableErrorTest() {
        List<Throwable> errors = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.<Integer>error(new IllegalArgumentException("плохой аргумент"))
                .subscribe(item -> {
                }, errors::add, () -> completed.set(true));

        assertEquals(1, errors.size());
        assertInstanceOf(IllegalArgumentException.class, errors.get(0));
        assertFalse(completed.get(), "после onError не должно быть onComplete");
    }

    @Test
    void errorStopStreamTest() {
        List<Integer> received = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();

        Observable<Integer> source = Observable.create(observer -> {
            observer.onNext(1);
            observer.onError(new RuntimeException("стоп"));
            observer.onNext(2); // должно быть проигнорировано
            observer.onComplete();
        });

        source.subscribe(received::add, errors::add);

        assertEquals(List.of(1), received);
        assertNotNull(errors.get(0));
    }
}
