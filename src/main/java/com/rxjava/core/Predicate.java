package com.rxjava.core;

@FunctionalInterface
public interface Predicate<T> {

    boolean test(T t) throws Throwable;
}
