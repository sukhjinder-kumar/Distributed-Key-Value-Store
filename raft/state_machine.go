package raft

import (
	"sync"
)

// KVStore defines the interface for our key-value state machine.
type KVStore interface {
	Get(key string) (string, bool)
	Set(key string, value string)
	Delete(key string)
	GetAll() map[string]string
}

// InMemoryKVStore is a thread-safe, in-memory implementation of KVStore.
type InMemoryKVStore struct {
	mu    sync.RWMutex
	store map[string]string
}

// NewInMemoryKVStore initializes a new empty key-value store.
func NewInMemoryKVStore() *InMemoryKVStore {
	return &InMemoryKVStore{
		store: make(map[string]string),
	}
}

// Get retrieves a value by key.
func (s *InMemoryKVStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.store[key]
	return val, ok
}

// Set stores a key-value pair.
func (s *InMemoryKVStore) Set(key string, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.store[key] = value
}

// Delete removes a key.
func (s *InMemoryKVStore) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.store, key)
}

// GetAll returns a copy of all current key-value pairs (useful for debugging/logging).
func (s *InMemoryKVStore) GetAll() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	copyMap := make(map[string]string, len(s.store))
	for k, v := range s.store {
		copyMap[k] = v
	}
	return copyMap
}
