package storage

import (
	"context"
	"log"
	"sync"
	"time"

	ms "github.com/xepaerZ/memory-storage-go"
)

type Cache struct {
	mu              sync.Mutex
	cleanupInterval time.Duration
	capacity        int
	updateTTL       time.Duration
	items           map[string]*ms.CacheItem
	head            *ms.CacheItem
	tail            *ms.CacheItem
	freeItem        *ms.CacheItem
}

func NewCache(ctx context.Context, opt ...func(*Cache)) (*Cache, error) {
	cache := &Cache{
		cleanupInterval: time.Minute,
		updateTTL:       5 * time.Minute,
		capacity:        0,
		items:           make(map[string]*ms.CacheItem),
		head:            &ms.CacheItem{},
		tail:            &ms.CacheItem{},
	}

	cache.head.Next = cache.tail
	cache.tail.Prev = cache.head

	for _, o := range opt {
		o(cache)
	}

	if cache.capacity < 0 {
		return nil, ms.ErrInvalidCapacity
	}

	if cache.capacity > 0 {
		cache.items = make(map[string]*ms.CacheItem, cache.capacity)
	}

	if cache.updateTTL <= 0 {
		return nil, ms.ErrInvalidUpdateTTL
	}

	if cache.cleanupInterval > 0 {
		cache.runCleaner(ctx)
	}

	return cache, nil
}

// WithCleanupInterval устанавливает интервал очистки элементов
func WithCleanupInterval(interval time.Duration) func(*Cache) {
	return func(cache *Cache) {
		cache.cleanupInterval = interval
	}
}

// WithMaxSize устанавливает максимальный размер кэша. Если size = 0, то лимита не будет
func WithMaxSize(size int) func(*Cache) {
	return func(cache *Cache) {
		cache.capacity = size
	}
}

// WithUpdateTTL устанавливает ttl при авто обновлении
func WithUpdateTTL(ttl time.Duration) func(*Cache) {
	return func(cache *Cache) {
		cache.updateTTL = ttl
	}
}

// Set записывает в кэш значение по ключу с TTL
func (c *Cache) Set(key string, val interface{}, ttl time.Duration, autoUpdateTTL bool) error {
	if ttl <= 0 {
		return ms.ErrInvalidTTL
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	expiresAt := time.Now().Add(ttl)

	if it, ok := c.items[key]; ok {
		it.Value = val
		it.AutoUpdateTTL = autoUpdateTTL
		it.ExpiresAt = expiresAt
		c.moveToHead(it)
		return nil
	}

	if len(c.items) >= c.capacity && c.capacity > 0 {
		c.ejectTail()
	}

	var newItem *ms.CacheItem
	if c.freeItem != nil {
		newItem = c.freeItem
		c.freeItem = c.freeItem.Next

		newItem.Next = nil
		newItem.Prev = nil
	} else {
		newItem = &ms.CacheItem{}
	}

	newItem.Key = key
	newItem.Value = val
	newItem.AutoUpdateTTL = autoUpdateTTL
	newItem.ExpiresAt = expiresAt

	c.items[key] = newItem
	c.addToHead(newItem)
	return nil
}

// Get получает значение по ключу
func (c *Cache) Get(key string) (val interface{}, isExist bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	it, ok := c.items[key]
	if !ok {
		return nil, false
	}

	if time.Now().After(it.ExpiresAt) {
		return nil, false
	}

	if it.AutoUpdateTTL {
		it.ExpiresAt = time.Now().Add(c.updateTTL)
	}
	val = it.Value
	c.moveToHead(it)

	return val, true
}

// Delete удаляет элемент из кэша по ключу
func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if it, ok := c.items[key]; ok {
		c.removeAndEjectItem(it)
	}
}

// Exists проверяет, есть ли элемент в кэше с таким ключом
func (c *Cache) Exists(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	it, ok := c.items[key]
	if !ok {
		return false
	}

	if time.Now().After(it.ExpiresAt) {
		return false
	}

	return true
}

// Keys возвращает все ключи элементов в кэше
func (c *Cache) Keys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	keys := make([]string, 0, len(c.items))

	for key, it := range c.items {
		if time.Now().After(it.ExpiresAt) {
			continue
		}
		keys = append(keys, key)
	}

	return keys
}

// Cleanup удаляет элементы у которых истек TTL
func (c *Cache) Cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()

	current := c.tail.Prev
	for current != c.head {
		nextTarget := current.Prev
		if time.Now().After(current.ExpiresAt) {
			c.removeAndEjectItem(current)
		}
		current = nextTarget
	}
}

func (c *Cache) addToHead(item *ms.CacheItem) {
	item.Next = c.head.Next
	item.Prev = c.head
	if c.head.Next != nil {
		c.head.Next.Prev = item
	}
	c.head.Next = item
}

func (c *Cache) removeItem(item *ms.CacheItem) {
	if item.Prev != nil {
		item.Prev.Next = item.Next
	}
	if item.Next != nil {
		item.Next.Prev = item.Prev
	}
}

func (c *Cache) moveToHead(item *ms.CacheItem) {
	c.removeItem(item)
	c.addToHead(item)
}

func (c *Cache) removeAndEjectItem(item *ms.CacheItem) {
	c.removeItem(item)
	delete(c.items, item.Key)

	var zeroKey string
	var zeroValue interface{}
	item.Key = zeroKey
	item.Value = zeroValue

	item.Next = c.freeItem
	item.Prev = nil
	c.freeItem = item
}

func (c *Cache) ejectTail() {
	lastNode := c.tail.Prev
	if lastNode == nil || lastNode == c.head {
		return
	}
	c.removeAndEjectItem(lastNode)
}

func (c *Cache) runCleaner(ctx context.Context) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("recovered from panic in goroutine: %v", r)
			}
		}()

		ticker := time.NewTicker(c.cleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.Cleanup()
			case <-ctx.Done():
				return
			}
		}
	}()
}
