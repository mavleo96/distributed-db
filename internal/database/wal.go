package database

import (
	"bufio"
	"encoding/json"
	"os"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
)

// WAL represents a Write-Ahead Log
type WAL struct {
	mutex  sync.Mutex
	file   *os.File
	writer *bufio.Writer
}

// Entry is a single log entry
type WALEntry struct {
	SequenceNum int64  `json:"sequence_num"`
	Operation   string `json:"operation"`
	Key         int64  `json:"key,omitempty"`
	OldValue    any    `json:"old_value,omitempty"`
	NewValue    any    `json:"new_value,omitempty"`
}

// Append writes a new entry to the WAL
func (w *WAL) Append(entry WALEntry) error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	_, err = w.writer.Write(append(data, '\n'))
	if err != nil {
		return err
	}

	return w.writer.Flush()
}

// ReadAll reads all WAL entries
func (w *WAL) ReadAll() ([]WALEntry, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	// Flush pending writes first
	if err := w.writer.Flush(); err != nil {
		return nil, err
	}

	// Rewind file to start
	if _, err := w.file.Seek(0, 0); err != nil {
		return nil, err
	}

	scanner := bufio.NewScanner(w.file)
	var entries []WALEntry
	for scanner.Scan() {
		var e WALEntry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

// Truncate clears the WAL
func (w *WAL) Truncate() error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if err := w.file.Truncate(0); err != nil {
		return err
	}
	_, err := w.file.Seek(0, 0)
	if err != nil {
		return err
	}
	w.writer.Reset(w.file)
	return nil
}

// TruncateStaleEntries truncates the WAL to only include the active entries
func (w *WAL) TruncateStaleEntries() error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	// Flush pending writes first
	if err := w.writer.Flush(); err != nil {
		return err
	}

	// Rewind file to start
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	// Read all entries (without additional locking since we already hold the lock)
	scanner := bufio.NewScanner(w.file)
	var entries []WALEntry
	for scanner.Scan() {
		var e WALEntry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			return err
		}
		entries = append(entries, e)
	}

	// Get the active sequence numbers
	activeSeqNum := utils.NewSet[int64]()
	for _, entry := range entries {
		if entry.Operation == "start" {
			activeSeqNum.Add(entry.SequenceNum)
		}
		if entry.Operation == "commit" {
			activeSeqNum.Remove(entry.SequenceNum)
		}
		if entry.Operation == "abort" {
			activeSeqNum.Remove(entry.SequenceNum)
		}
	}

	// Filter out active entries
	var entriesToKeep []WALEntry
	for _, entry := range entries {
		if activeSeqNum.Contains(entry.SequenceNum) {
			entriesToKeep = append(entriesToKeep, entry)
		}
	}

	// Truncate the file
	if err := w.file.Truncate(0); err != nil {
		return err
	}

	// Seek back to start
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	// Reset writer
	w.writer.Reset(w.file)

	// Write back the entries to keep
	for _, entry := range entriesToKeep {
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if _, err := w.writer.Write(append(data, '\n')); err != nil {
			return err
		}
	}

	// Flush the writer
	return w.writer.Flush()
}

// Close closes the WAL file
func (w *WAL) Close() error {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Close()
}

// CreateWAL creates or opens a WAL file
func CreateWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{
		file:   file,
		writer: bufio.NewWriter(file),
	}, nil
}
