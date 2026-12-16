// Package store implements a thread-safe in-memory key-value store.
package store

import (
	"errors"
	"maps"
	"sync"
)

// ErrNotFound is returned when a key does not exist in the store.
var ErrNotFound = errors.New("key not found")

// Store is an in-memory key-value store that is safe for concurrent use
// by multiple goroutines.
type Store struct {
	mu   sync.Mutex
	data map[string]string
}

// New returns an empty Store ready to use.
func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Set stores value under key, replacing any existing value.
func (s *Store) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Get returns the value stored under key, or ErrNotFound if the key does not exist.
func (s *Store) Get(key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.data[key]
	if !ok {
		return "", ErrNotFound
	}
	return value, nil
}

// Delete removes key from the store, or returns ErrNotFound if the key does not exist.
func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[key]; !ok {
		return ErrNotFound
	}
	delete(s.data, key)
	return nil
}

// Copy returns a copy of every key and value, taken at a single moment.
// Later changes to the store do not affect the copy.
func (s *Store) Copy() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.data)
}

// Len returns the number of keys in the store.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}
