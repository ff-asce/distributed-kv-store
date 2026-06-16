package log

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Entry represents a log entry
type Entry struct {
	Term    int    `json:"term"`
	Index   int    `json:"index"`
	Command []byte `json:"command"`
}

// WAL is a write-ahead log
type WAL struct {
	mu       sync.RWMutex
	file     *os.File
	dir      string
	entries  []Entry
	lastIndex int
	lastTerm  int
}

// NewWAL creates a new write-ahead log
func NewWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create log directory: %w", err)
	}

	logPath := filepath.Join(dir, "raft.log")
	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}

	wal := &WAL{
		file:    file,
		dir:     dir,
		entries: make([]Entry, 0),
	}

	// Replay existing log
	if err := wal.replay(); err != nil {
		file.Close()
		return nil, fmt.Errorf("replay log: %w", err)
	}

	return wal, nil
}

// Append adds entries to the log
func (w *WAL) Append(entries []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, entry := range entries {
		// Serialize entry
		data, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("marshal entry: %w", err)
		}

		// Write length prefix (4 bytes) + data
		length := uint32(len(data))
		if err := binary.Write(w.file, binary.LittleEndian, length); err != nil {
			return fmt.Errorf("write length: %w", err)
		}
		if _, err := w.file.Write(data); err != nil {
			return fmt.Errorf("write data: %w", err)
		}

		// Sync to disk for durability
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("sync: %w", err)
		}

		// Add to in-memory log
		w.entries = append(w.entries, entry)
		w.lastIndex = entry.Index
		w.lastTerm = entry.Term
	}

	return nil
}

// GetEntry retrieves an entry by index (1-based)
func (w *WAL) GetEntry(index int) (Entry, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if index < 1 || index > len(w.entries) {
		return Entry{}, false
	}
	return w.entries[index-1], true
}

// GetEntries retrieves entries from startIndex (inclusive) to end
func (w *WAL) GetEntries(startIndex int) []Entry {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if startIndex < 1 || startIndex > len(w.entries) {
		return nil
	}
	
	// Return a copy to avoid race conditions
	result := make([]Entry, len(w.entries)-startIndex+1)
	copy(result, w.entries[startIndex-1:])
	return result
}

// GetEntriesRange retrieves entries in range [start, end] (inclusive, 1-based)
func (w *WAL) GetEntriesRange(start, end int) []Entry {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if start < 1 || end > len(w.entries) || start > end {
		return nil
	}

	result := make([]Entry, end-start+1)
	copy(result, w.entries[start-1:end])
	return result
}

// LastIndex returns the index of the last entry
func (w *WAL) LastIndex() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastIndex
}

// LastTerm returns the term of the last entry
func (w *WAL) LastTerm() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastTerm
}

// Len returns the number of entries
func (w *WAL) Len() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.entries)
}

// TruncateAfter removes entries after the given index (inclusive)
func (w *WAL) TruncateAfter(index int) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if index < 0 || index > len(w.entries) {
		return nil
	}

	// Truncate in-memory log
	w.entries = w.entries[:index]
	
	// Update last index/term
	if len(w.entries) > 0 {
		last := w.entries[len(w.entries)-1]
		w.lastIndex = last.Index
		w.lastTerm = last.Term
	} else {
		w.lastIndex = 0
		w.lastTerm = 0
	}

	// Rewrite log file
	return w.rewriteLog()
}

// Close closes the log file
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

// replay reads and replays the log file
func (w *WAL) replay() error {
	// Seek to beginning
	if _, err := w.file.Seek(0, 0); err != nil {
		return fmt.Errorf("seek: %w", err)
	}

	for {
		// Read length prefix
		var length uint32
		if err := binary.Read(w.file, binary.LittleEndian, &length); err != nil {
			if err == io.EOF {
				break
			}
			return fmt.Errorf("read length: %w", err)
		}

		// Read entry data
		data := make([]byte, length)
		if _, err := io.ReadFull(w.file, data); err != nil {
			return fmt.Errorf("read data: %w", err)
		}

		// Deserialize entry
		var entry Entry
		if err := json.Unmarshal(data, &entry); err != nil {
			return fmt.Errorf("unmarshal entry: %w", err)
		}

		w.entries = append(w.entries, entry)
		w.lastIndex = entry.Index
		w.lastTerm = entry.Term
	}

	return nil
}

// rewriteLog rewrites the entire log file (used after truncation)
func (w *WAL) rewriteLog() error {
	// Close current file
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("close file: %w", err)
	}

	// Create new file
	logPath := filepath.Join(w.dir, "raft.log")
	file, err := os.Create(logPath)
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}
	w.file = file

	// Write all entries
	for _, entry := range w.entries {
		data, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("marshal entry: %w", err)
		}

		length := uint32(len(data))
		if err := binary.Write(w.file, binary.LittleEndian, length); err != nil {
			return fmt.Errorf("write length: %w", err)
		}
		if _, err := w.file.Write(data); err != nil {
			return fmt.Errorf("write data: %w", err)
		}
	}

	return w.file.Sync()
}

// Made with Bob
