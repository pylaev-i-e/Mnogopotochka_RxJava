package com.rxjava.core;

// своя функция, а не java.util.function.Function, чтобы apply мог бросать исключения
@FunctionalInterface
public interface Function<T, R> {

    R apply(T t) throws Throwable;
}
