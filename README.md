# Custom RxJava

## Запуск

```bash
mvn compile
java -cp target/classes com.rxjava.demo.Main
```

## Тесты
```bash
mvn test
```


## Пример использования

```java
Observable.just(1, 2, 3, 4, 5, 6)
        .filter(x -> x % 2 == 0)
        .map(x -> x * x)
        .subscribeOn(new IOThreadScheduler())
        .observeOn(new SingleThreadScheduler())
        .subscribe(
                item  -> System.out.println("получено: " + item),
                error -> System.err.println("ошибка: " + error),
                ()    -> System.out.println("готово"));
```

Отчет - в файле [REPORT.md](REPORT.md).
