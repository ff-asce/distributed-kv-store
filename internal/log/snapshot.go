package log

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Snapshot represents a point-in-time snapshot of the KV store
type Snapshot struct {
	LastIncludedIndex int               `json:"last_included_index"`
	LastIncludedTerm  int               `json:"last_included_term"`
	Data              map[string]string `json:"data"`
}

// SnapshotManager manages snapshots
type SnapshotManager struct {
	mu  sync.RWMutex
	dir string
}

// NewSnapshotManager creates a new snapshot manager
func NewSnapshotManager(dir string) (*SnapshotManager, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create snapshot directory: %w", err)
	}

	return &SnapshotManager{
		dir: dir,
	}, nil
}

// Save saves a snapshot to disk
func (sm *SnapshotManager) Save(snapshot Snapshot) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Serialize snapshot
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	// Write to temporary file first
	tempPath := filepath.Join(sm.dir, "snapshot.tmp")
	if err := os.WriteFile(tempPath, data, 0644); err != nil {
		return fmt.Errorf("write temp snapshot: %w", err)
	}

	// Atomic rename
	snapshotPath := filepath.Join(sm.dir, "snapshot.json")
	if err := os.Rename(tempPath, snapshotPath); err != nil {
		return fmt.Errorf("rename snapshot: %w", err)
	}

	return nil
}

// Load loads the latest snapshot from disk
func (sm *SnapshotManager) Load() (*Snapshot, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	snapshotPath := filepath.Join(sm.dir, "snapshot.json")
	
	// Check if snapshot exists
	if _, err := os.Stat(snapshotPath); os.IsNotExist(err) {
		return nil, nil // No snapshot exists
	}

	// Read snapshot file
	data, err := os.ReadFile(snapshotPath)
	if err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}

	// Deserialize snapshot
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot: %w", err)
	}

	return &snapshot, nil
}

// Exists checks if a snapshot exists
func (sm *SnapshotManager) Exists() bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	snapshotPath := filepath.Join(sm.dir, "snapshot.json")
	_, err := os.Stat(snapshotPath)
	return err == nil
}

// Delete removes the snapshot file
func (sm *SnapshotManager) Delete() error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	snapshotPath := filepath.Join(sm.dir, "snapshot.json")
	if err := os.Remove(snapshotPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("delete snapshot: %w", err)
	}
	return nil
}

// Made with Bob
