package kv

import (
	"encoding/json"
	"sync"
)

// Command represents a KV operation
type Command struct {
	Op    string `json:"op"`    // "SET" or "DELETE"
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Store is an in-memory key-value store
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewStore creates a new KV store
func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

// Apply applies a command to the store
func (s *Store) Apply(cmd Command) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd.Op {
	case "SET":
		s.data[cmd.Key] = cmd.Value
	case "DELETE":
		delete(s.data, cmd.Key)
	}
}

// Get retrieves a value by key
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	val, ok := s.data[key]
	return val, ok
}

// Snapshot returns a copy of the current state
func (s *Store) Snapshot() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := make(map[string]string, len(s.data))
	for k, v := range s.data {
		snapshot[k] = v
	}
	return snapshot
}

// Restore replaces the store's state with the given snapshot
func (s *Store) Restore(snapshot map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data = make(map[string]string, len(snapshot))
	for k, v := range snapshot {
		s.data[k] = v
	}
}

// Size returns the number of keys in the store
func (s *Store) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.data)
}

// EncodeCommand serializes a command to JSON bytes
func EncodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// DecodeCommand deserializes a command from JSON bytes
func DecodeCommand(data []byte) (Command, error) {
	var cmd Command
	err := json.Unmarshal(data, &cmd)
	return cmd, err
}

// Made with Bob
