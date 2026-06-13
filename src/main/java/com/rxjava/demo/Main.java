package com.rxjava.demo;

import com.rxjava.core.Disposable;
import com.rxjava.core.Observable;
import com.rxjava.schedulers.ComputationScheduler;
import com.rxjava.schedulers.IOThreadScheduler;
import com.rxjava.schedulers.SingleThreadScheduler;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        demoBasic();
        demoOperators();
        demoErrorHandling();
        demoSchedulers();
        demoDispose();
    }

    private static void demoBasic() {
        System.out.println("1. Базовый поток");

        Observable.create(observer -> {
            observer.onNext("Привет");
            observer.onNext("RxJava");
            observer.onComplete();
        }).subscribe(
                item -> System.out.println("onNext: " + item),
                error -> System.out.println("onError: " + error.getMessage()),
                () -> System.out.println("onComplete"));

        System.out.println();
    }

    private static void demoOperators() {
        System.out.println("2. Операторы map, filter, flatMap");

        Observable.just(1, 2, 3, 4)
                .filter(x -> x % 2 == 0)
                .map(x -> x * 10)
                .flatMap(x -> Observable.just(x, x + 1))
                .subscribe(item -> System.out.println("value: " + item));

        System.out.println();
    }

    private static void demoErrorHandling() {
        System.out.println("3. Обработка ошибок");

        Observable.just(10, 0)
                .map(x -> 100 / x)
                .subscribe(
                        item -> System.out.println("result: " + item),
                        error -> System.out.println("error: " + error.getMessage()));

        System.out.println();
    }

    private static void demoSchedulers() throws InterruptedException {
        System.out.println("4. Переключение потоков");

        Observable.just(1, 2, 3)
                .subscribeOn(new IOThreadScheduler())
                .observeOn(new ComputationScheduler())
                .subscribe(item -> System.out.println(
                        "item: " + item + ", thread: " + Thread.currentThread().getName()));

        Thread.sleep(500);
        System.out.println();
    }

    private static void demoDispose() throws InterruptedException {
        System.out.println("5. Отмена подписки");

        Disposable disposable = Observable.create(observer -> {
                    int i = 0;
                    while (true) {
                        observer.onNext(i++);
                        Thread.sleep(100);
                    }
                })
                .subscribeOn(new SingleThreadScheduler())
                .subscribe(item -> System.out.println("value: " + item));

        Thread.sleep(250);
        disposable.dispose();
        System.out.println("disposed: " + disposable.isDisposed());
    }
}
