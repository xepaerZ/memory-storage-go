package memory_storage_go

import "time"

type CacheItem struct {
	Key           string
	Value         interface{}
	AutoUpdateTTL bool
	ExpiresAt     time.Time
	Prev          *CacheItem
	Next          *CacheItem
}
