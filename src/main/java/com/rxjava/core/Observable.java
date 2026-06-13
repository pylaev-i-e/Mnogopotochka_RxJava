package com.rxjava.core;

import com.rxjava.schedulers.Scheduler;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        if (source == null) {
            throw new NullPointerException("source не может быть null");
        }
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    public static <T> Observable<T> error(Throwable error) {
        return create(observer -> observer.onError(error));
    }

    public Disposable subscribe(Observer<T> observer) {
        BooleanDisposable disposable = new BooleanDisposable();
        SafeObserver<T> safeObserver = new SafeObserver<>(observer, disposable);
        try {
            source.subscribe(safeObserver);
        } catch (Throwable t) {
            safeObserver.onError(t);
        }
        return disposable;
    }

    public Disposable subscribe(Consumer<T> onNext) {
        return subscribe(onNext, error -> {
        }, () -> {
        });
    }

    public Disposable subscribe(Consumer<T> onNext, Consumer<Throwable> onError) {
        return subscribe(onNext, onError, () -> {
        });
    }

    public Disposable subscribe(Consumer<T> onNext,
            Consumer<Throwable> onError,
            Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(downstream -> subscribe(
                item -> {
                    try {
                        downstream.onNext(mapper.apply(item));
                    } catch (Throwable t) {
                        downstream.onError(t);
                    }
                },
                downstream::onError,
                downstream::onComplete));
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return create(downstream -> subscribe(
                item -> {
                    try {
                        if (predicate.test(item)) {
                            downstream.onNext(item);
                        }
                    } catch (Throwable t) {
                        downstream.onError(t);
                    }
                },
                downstream::onError,
                downstream::onComplete));
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(downstream -> {
            AtomicInteger active = new AtomicInteger(1);

            subscribe(
                    item -> {
                        Observable<R> inner;
                        try {
                            inner = mapper.apply(item);
                        } catch (Throwable t) {
                            downstream.onError(t);
                            return;
                        }

                        active.incrementAndGet();

                        inner.subscribe(
                                value -> {
                                    synchronized (downstream) {
                                        downstream.onNext(value);
                                    }
                                },
                                innerError -> {
                                    synchronized (downstream) {
                                        downstream.onError(innerError);
                                    }
                                },
                                () -> {
                                    if (active.decrementAndGet() == 0) {
                                        downstream.onComplete();
                                    }
                                });
                    },

                    error -> {
                        synchronized (downstream) {
                            downstream.onError(error);
                        }
                    },

                    () -> {
                        if (active.decrementAndGet() == 0) {
                            downstream.onComplete();
                        }
                    });
        });

    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(downstream -> scheduler.execute(() -> subscribe(downstream)));
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(
                downstream -> subscribe(
                        item -> scheduler.execute(() -> downstream.onNext(item)),
                        error -> scheduler.execute(() -> downstream.onError(error)),
                        () -> scheduler.execute(downstream::onComplete)));
    }
}
