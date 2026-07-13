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
