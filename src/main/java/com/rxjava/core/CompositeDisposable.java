package com.rxjava.core;

import java.util.ArrayList;
import java.util.List;

// контейнер из нескольких Disposable, нужен для flatMap
public class CompositeDisposable implements Disposable {

    private final List<Disposable> disposables = new ArrayList<>();
    private boolean disposed = false;

    public synchronized void add(Disposable disposable) {
        if (disposable == null) {
            return;
        }
        if (disposed) {
            disposable.dispose();
            return;
        }
        disposables.add(disposable);
    }

    @Override
    public synchronized void dispose() {
        if (disposed) {
            return;
        }
        disposed = true;
        for (Disposable d : disposables) {
            d.dispose();
        }
        disposables.clear();
    }

    @Override
    public synchronized boolean isDisposed() {
        return disposed;
    }
}
