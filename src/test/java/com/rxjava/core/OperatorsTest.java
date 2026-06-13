package com.rxjava.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OperatorsTest {

    @Test
    void mapTest() {
        List<String> received = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(x -> "число-" + x * 10)
                .subscribe(received::add);

        assertEquals(List.of("число-10", "число-20", "число-30"), received);
    }

    @Test
    void filterTest() {
        List<Integer> received = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x % 2 == 0)
                .subscribe(received::add);

        assertEquals(List.of(2, 4, 6), received);
    }

    @Test
    void chainTest() {
        List<Integer> received = new ArrayList<>();
        List<String> events = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .map(x -> x * x) // 1, 4, 9, 16, 25
                .filter(x -> x > 5) // 9, 16, 25
                .subscribe(received::add,
                        error -> events.add("error"),
                        () -> events.add("complete"));

        assertEquals(List.of(9, 16, 25), received);
        assertEquals(List.of("complete"), events);
    }

    @Test
    void flatMapTest() {
        List<Integer> received = new ArrayList<>();

        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10))
                .subscribe(received::add);

        assertEquals(List.of(1, 10, 2, 20, 3, 30), received);
    }

    @Test
    void flatMapEndTest() {
        List<Integer> received = new ArrayList<>();
        List<String> events = new ArrayList<>();

        Observable.just(1, 2)
                .flatMap(x -> Observable.just(x, x + 100))
                .subscribe(received::add,
                        error -> events.add("error"),
                        () -> events.add("complete"));

        assertEquals(List.of(1, 101, 2, 102), received);
        assertEquals(List.of("complete"), events);
    }
}
