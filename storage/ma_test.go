package storage

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkCache_Set тест на использование памяти и аллокации.
// Запуск go test -bench=BenchmarkCache_Set -benchmem
func BenchmarkCache_Set(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	capacity := 10000

	cache, err := NewCache(ctx, WithMaxSize(capacity), WithCleanupInterval(0))
	if err != nil {
		b.Fatalf("failed to create cache: %v", err)
	}

	keys := make([]string, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_ = cache.Set(keys[i], i, 5*time.Minute, false)
	}
}
