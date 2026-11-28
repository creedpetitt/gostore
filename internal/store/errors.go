package store

import (
	"errors"
)

var ErrKeyDoesNotExist = errors.New("Key does not exist")
var ErrEmptyKey = errors.New("Key cannot be empty")
var ErrFullCapacity = errors.New("Capacity has been reached")
