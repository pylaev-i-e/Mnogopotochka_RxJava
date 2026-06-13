package com.rxjava.core;

// обёртка над Observer: следит за контрактом потока и реагирует на dispose
class SafeObserver<T> implements Observer<T> {

    private final Observer<T> downstream;
    private final Disposable disposable;
    private volatile boolean done = false;

    SafeObserver(Observer<T> downstream, Disposable disposable) {
        this.downstream = downstream;
        this.disposable = disposable;
    }

    @Override
    public void onNext(T item) {
        if (done || disposable.isDisposed()) {
            return;
        }
        try {
            downstream.onNext(item);
        } catch (Throwable t) {
            onError(t);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (done) {
            return;
        }
        done = true;
        if (!disposable.isDisposed()) {
            downstream.onError(t);
        }
    }

    @Override
    public void onComplete() {
        if (done) {
            return;
        }
        done = true;
        if (!disposable.isDisposed()) {
            downstream.onComplete();
        }
    }
}
