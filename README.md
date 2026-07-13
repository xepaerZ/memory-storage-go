# memory-storage-go

Потокобезопасный in-memory кэш с поддержкой TTL для записей и ограничением по размеру

## Реализация
- Настройка кеша через функциональные опции
- Возможность установить авто обновление TTL для элемента
- Потокобезопасный, через mutex
- При достижении максимального размера вытесняется значение, к которому обращались дольше всего (LRU)
- LRU реализован через двусвязный список, что уменьшает кол-во аллокаций, нагрузки на GC
- Покрытие тестами

## Пример использования

Чтобы начать использовать, необходимо вызвать конструктор и передать в него контекст

```go
func main() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    cache, err := memory_storage_go.NewCache(ctx)
    if err != nil {
        log.Fatal(err)
    }
}
```

Изначально заданны следующие параметры:
- Интервал очистки элементов в одну минуту
- Лимит размера кеша отсутствует
- Авто обновления ttl в 5 минут

Чтобы изменить параметры, необходимо их передать через функциональные опции

```go
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, err := memory_storage_go.NewCache(ctx,
            memory_storage_go.WithCleanupInterval(5 * time.Minute),
            memory_storage_go.WithMaxSize(1024),
            memory_storage_go.WithUpdateTTL(5 * time.Minute))
	if err != nil {
		log.Fatal(err)
	}
}
```

`memory_storage_go.WithCleanupInterval(5 * time.Minute)` - устанавливает интервал очистки

`memory_storage_go.WithMaxSize(1024)` - устанавливает размер кеша. Если хотите явно указать отсутствие лимита по размеру кеша, то ставьте 0

`memory_storage_go.WithUpdateTTL(5 * time.Minute)` - устанавливает время на которое нужно обновить элемент с авто обновлением

> [!NOTE]
> Если вы хотите сами контролировать очистку просроченных элементов, то ставьте 0 через функциональную опцию `memory_storage_go.WithCleanupInterval(0)`

В `memory_storage_go.Cache` имеются следующие методы: `Get`, `Set`, `Delete`, `Exists`, `Keys`, `Cleanup`

> [!NOTE]
> Если необходимо, через аргумент метода `Set` можно установить авто обновление TTL. Обновление происходит на время, которое было указано при инициализации кеша

> [!WARNING]
> Метод `Exists` не ставит элемент в "первую позицию" => он может быть удален при отсутствии места в кеше и если он давно не использовался

> [!IMPORTANT]
> Метод `Keys` возвращает ключи в порядке их добавления и если элементы не просрочены

## Полный пример использования
```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	ms "github.com/xepaerZ/memory-storage-go/storage"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, err := ms.NewCache(ctx, ms.WithCleanupInterval(5*time.Minute), ms.WithMaxSize(1024), ms.WithUpdateTTL(5*time.Minute))
	if err != nil {
		log.Fatal(err)
	}

	err = cache.Set("key_1", "value_1", 10*time.Minute, false)
	if err != nil {
		log.Fatal(err)
	}

	err = cache.Set("key_2", "value_2", 25*time.Minute, false)
	if err != nil {
		log.Fatal(err)
	}

	err = cache.Set("key_3", "value_3", 15*time.Minute, true) // <- TTL будет обновляться на 5 минут при Get
	if err != nil {
		log.Fatal(err)
	}

	k1, ok := cache.Get("key_1")
	if ok {
		fmt.Println("key_1", k1)
	}

	ok = cache.Exists("key_2")
	fmt.Println("key_2 exists:", ok)

	cache.Delete("key_1")

	err = cache.Set("key_2", "value_4", 10*time.Minute, true) // <- перезапишет значение и установит новый TTL с авто обновлением
	if err != nil {
		log.Fatal(err)
	}

	k2, ok := cache.Get("key_2")
	fmt.Println("key_2 value:", k2)

	kAll := cache.Keys()
	fmt.Println("All keys:")
	for _, k := range kAll {
		fmt.Printf("  %s\n", k)
	}
}
```


