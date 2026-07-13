package storage

import (
	"time"
)

type Contract interface {
	Set(key string, val interface{}, ttl time.Duration, autoUpdateTTL bool) error
	Get(key string) (val interface{}, exists bool)
	Delete(key string)
	Exists(key string) bool
	Keys() []string
	Cleanup()
}
