package raft

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
)

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	Index   int64  `json:"index"`
	Term    int64  `json:"term"`
	Command string `json:"command"` // e.g., "SET:foo:bar" or "DEL:foo"
}

// PersistentState holds the state that must be persisted to stable storage
// before responding to RPCs.
type PersistentState struct {
	CurrentTerm int64      `json:"current_term"`
	VotedFor    string     `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}

// Storage handles saving and loading the persistent Raft state on disk.
type Storage struct {
	mu       sync.Mutex
	filePath string
}

// NewStorage creates a new Storage instance at the specified filepath.
func NewStorage(filePath string) *Storage {
	return &Storage{
		filePath: filePath,
	}
}

// Save writes the persistent state to disk atomically.
func (s *Storage) Save(state *PersistentState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal state: %w", err)
	}

	// Write to a temporary file first, then rename to ensure atomic write.
	tmpFile := s.filePath + ".tmp"
	err = os.WriteFile(tmpFile, data, 0644)
	if err != nil {
		return fmt.Errorf("failed to write temporary state file: %w", err)
	}

	err = os.Rename(tmpFile, s.filePath)
	if err != nil {
		// Clean up temporary file on failure
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed to commit persistent state file: %w", err)
	}

	return nil
}

// Load reads the persistent state from disk. Returns a default state if file does not exist.
func (s *Storage) Load() (*PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.Open(s.filePath)
	if os.IsNotExist(err) {
		// If no persistent state exists, return a default state with a sentinel log entry at index 0.
		// Raft log indexes are 1-based, making log[0] a convenient empty sentinel.
		return &PersistentState{
			CurrentTerm: 0,
			VotedFor:    "",
			Log: []LogEntry{
				{Index: 0, Term: 0, Command: ""},
			},
		}, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to open persistent state file: %w", err)
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("failed to read persistent state file: %w", err)
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("failed to parse persistent state file: %w", err)
	}

	// Double check that we have at least the sentinel
	if len(state.Log) == 0 {
		state.Log = []LogEntry{{Index: 0, Term: 0, Command: ""}}
	}

	return &state, nil
}
