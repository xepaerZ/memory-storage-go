package storage

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	ms "github.com/xepaerZ/memory-storage-go"
	"go.uber.org/goleak"
)

func TestNewCache_NegativeCapacity(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, err := NewCache(ctx, WithMaxSize(-1))
	require.Nil(t, cache)
	require.EqualError(t, err, "negative cache capacity")
}

func TestSet_InvalidTTL(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	require.Equal(t, ms.ErrInvalidTTL, cache.Set("k", "v", 0, false))
	require.Equal(t, ms.ErrInvalidTTL, cache.Set("k", "v", -time.Second, false))
}

func TestBasicOperations(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	cache.Set("foo", "bar", time.Hour, false)
	val, ok := cache.Get("foo")
	require.True(t, ok)
	require.Equal(t, "bar", val)

	cache.Set("foo", "baz", time.Hour, false)
	val, _ = cache.Get("foo")
	require.Equal(t, "baz", val)

	cache.Delete("foo")
	_, ok = cache.Get("foo")
	require.False(t, ok)

	_, ok = cache.Get("noexist")
	require.False(t, ok)

	cache.Delete("noexist")
}

func TestTTLExpiration(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	cache.Set("exp", "val", 50*time.Millisecond, false)
	_, ok := cache.Get("exp")
	require.True(t, ok)

	time.Sleep(80 * time.Millisecond)
	_, ok = cache.Get("exp")
	require.False(t, ok)
	require.False(t, cache.Exists("exp"))
}

func TestLRUEviction(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0), WithMaxSize(2))

	cache.Set("a", 1, time.Hour, false)
	cache.Set("b", 2, time.Hour, false)
	cache.Get("a")
	cache.Set("c", 3, time.Hour, false)

	_, ok := cache.Get("b")
	require.False(t, ok, "b should be evicted")

	_, ok = cache.Get("a")
	require.True(t, ok, "a was accessed, should stay")
	_, ok = cache.Get("c")
	require.True(t, ok)

	require.Len(t, cache.Keys(), 2)
}

func TestCleanup(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	cache.Set("short1", 1, 30*time.Millisecond, false)
	cache.Set("short2", 2, 30*time.Millisecond, false)
	cache.Set("long", 3, time.Hour, false)

	time.Sleep(60 * time.Millisecond)
	cache.Cleanup()

	keys := cache.Keys()
	require.Len(t, keys, 1)
	require.Equal(t, "long", keys[0])
}

func TestConcurrentWrites(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	const workers = 50
	const perWorker = 100

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < perWorker; i++ {
				k := fmt.Sprintf("w%d_k%d", id, i)
				v := fmt.Sprintf("w%d_v%d", id, i)
				if err := cache.Set(k, v, time.Hour, false); err != nil {
					errs <- err
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	require.Len(t, cache.Keys(), workers*perWorker)

	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			k := fmt.Sprintf("w%d_k%d", w, i)
			v := fmt.Sprintf("w%d_v%d", w, i)
			got, ok := cache.Get(k)
			require.True(t, ok, "missing key %s", k)
			require.Equal(t, v, got)
		}
	}
}

func TestConcurrentReads(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	const numKeys = 100
	for i := 0; i < numKeys; i++ {
		cache.Set(fmt.Sprintf("k%d", i), i, time.Hour, false)
	}

	const readers = 50
	const reads = 500

	var wg sync.WaitGroup
	errs := make(chan error, readers)
	start := make(chan struct{})

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < reads; i++ {
				idx := i % numKeys
				k := fmt.Sprintf("k%d", idx)
				v, ok := cache.Get(k)
				if !ok {
					errs <- fmt.Errorf("key %s missing", k)
					continue
				}
				if v != idx {
					errs <- fmt.Errorf("key %s: got %v, want %d", k, v, idx)
				}
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

func TestConcurrentMixed(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0), WithMaxSize(500))

	const (
		writers  = 30
		readers  = 30
		deleters = 10
		ops      = 300
	)

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	start := make(chan struct{})

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("k%d", i%100)
				if err := cache.Set(k, id*1000+i, time.Hour, false); err != nil {
					errs <- err
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				cache.Get(fmt.Sprintf("k%d", i%100))
			}
		}()
	}

	for d := 0; d < deleters; d++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				cache.Delete(fmt.Sprintf("k%d", i%100))
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	keys := cache.Keys()
	require.LessOrEqual(t, len(keys), 500)

	seen := make(map[string]bool)
	for _, k := range keys {
		require.False(t, seen[k], "duplicate key: %s", k)
		seen[k] = true
		_, ok := cache.Get(k)
		require.True(t, ok)
	}
}

func TestConcurrentHighContention(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0))

	const goroutines = 100
	const opsEach = 500
	const numKeys = 3

	var wg sync.WaitGroup
	var sets, gets int64
	errs := make(chan error, goroutines)
	start := make(chan struct{})

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < opsEach; i++ {
				k := fmt.Sprintf("hot%d", i%numKeys)
				if i%2 == 0 {
					cache.Set(k, id, time.Hour, false)
					atomic.AddInt64(&sets, 1)
				} else {
					v, ok := cache.Get(k)
					if ok {
						atomic.AddInt64(&gets, 1)
						if v == nil {
							errs <- fmt.Errorf("nil value for existing key %s", k)
						}
					}
				}
			}
		}(g)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, numKeys, len(cache.Keys()))
	require.Greater(t, sets, int64(0))
	require.Greater(t, gets, int64(0))
}

func TestConcurrentWithCleanup(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(30*time.Millisecond))

	const workers = 20
	const ops = 200

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("w%d_i%d", id, i)
				ttl := 20 * time.Millisecond
				if i%5 == 0 {
					ttl = time.Hour
				}
				if err := cache.Set(k, i, ttl, false); err != nil {
					errs <- err
				}
				cache.Get(k)
			}
		}(w)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	time.Sleep(100 * time.Millisecond)

	keys := cache.Keys()
	for _, k := range keys {
		_, ok := cache.Get(k)
		require.True(t, ok, "key %s in Keys() but Get returns false", k)
	}
}

func TestStress(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0), WithMaxSize(1000))

	const (
		writers  = 100
		readers  = 100
		deleters = 50
		ops      = 1000
	)

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	start := make(chan struct{})

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("s%d_%d", i%200, id)
				if err := cache.Set(k, i, time.Hour, false); err != nil {
					errs <- err
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				cache.Get(fmt.Sprintf("s%d_%d", i%200, id%writers))
			}
		}(r)
	}

	for d := 0; d < deleters; d++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				cache.Delete(fmt.Sprintf("s%d_%d", i%200, id%writers))
			}
		}(d)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	keys := cache.Keys()
	require.LessOrEqual(t, len(keys), 1000)

	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		require.False(t, seen[k])
		seen[k] = true
		_, ok := cache.Get(k)
		require.True(t, ok)
	}
}

func TestListIntegrity(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache, _ := NewCache(ctx, WithCleanupInterval(0), WithMaxSize(50))

	const workers = 20
	const ops = 100

	var wg sync.WaitGroup
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("li%d", i%30)
				cache.Set(k, id, time.Hour, false)
				cache.Get(k)
				if i%7 == 0 {
					cache.Delete(k)
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()

	require.Equal(t, len(cache.items), listLen(cache))

	require.Nil(t, cache.head.Prev)
	require.Nil(t, cache.tail.Next)

	cur := cache.head.Next
	for cur != cache.tail {
		require.NotNil(t, cur.Prev)
		require.NotNil(t, cur.Next)
		require.Equal(t, cur, cur.Prev.Next)
		require.Equal(t, cur, cur.Next.Prev)
		cur = cur.Next
	}
}

func listLen(c *Cache) int {
	n := 0
	cur := c.head.Next
	for cur != c.tail {
		n++
		cur = cur.Next
	}
	return n
}
