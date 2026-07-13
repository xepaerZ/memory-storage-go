package memory_storage_go

import "errors"

var (
	ErrInvalidCapacity  = errors.New("negative cache capacity")
	ErrInvalidTTL       = errors.New("ttl must be greater than 0")
	ErrInvalidUpdateTTL = errors.New("update ttl must be greater than 0")
)
