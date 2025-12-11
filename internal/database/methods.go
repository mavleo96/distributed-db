package database

import (
	"slices"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/bbolt"
)

// UpdateTransaction processes a transaction by updating the balances of the sender and receiver.
// It returns true if the transaction was successful, or false if the sender had insufficient funds.
func (d *Database) UpdateTransaction(senderIDs map[int64]int64, receiverIDs map[int64]int64, amounts map[int64]int64, phases map[int64]paxospb.PhaseType) (map[int64]int64, error) {
	// Get the balances of the sender and receiver
	accountIDs := utils.NewSet[int64]()
	accountIDsInDB, _ := d.GetAccountIDs()
	for _, accountID := range senderIDs {
		if slices.Contains(accountIDsInDB, accountID) {
			accountIDs.Add(accountID)
		}
	}
	for _, accountID := range receiverIDs {
		if slices.Contains(accountIDsInDB, accountID) {
			accountIDs.Add(accountID)
		}
	}
	balances, err := d.GetBalances(accountIDs.Elements())
	if err != nil {
		return nil, err
	}

	results := make(map[int64]int64)

	// Make updates to the balances; write to WAL
	for sequenceNum := range amounts {
		phase := phases[sequenceNum]
		amount := amounts[sequenceNum]
		senderPresent := slices.Contains(accountIDsInDB, senderIDs[sequenceNum])
		receiverPresent := slices.Contains(accountIDsInDB, receiverIDs[sequenceNum])

		// Low balance: fail
		if !d.walIsTransactionInWal(sequenceNum) && senderPresent && balances[senderIDs[sequenceNum]] < amount {
			d.walUpdateRecordStart(sequenceNum)
			d.walUpdateRecordCommit(sequenceNum)
			results[sequenceNum] = 0
			continue
		}

		// Intracluster: no need to write to WAL
		if phase == paxospb.PhaseType_PHASE_NULL {
			balances[senderIDs[sequenceNum]] = balances[senderIDs[sequenceNum]] - amount
			balances[receiverIDs[sequenceNum]] = balances[receiverIDs[sequenceNum]] + amount
			results[sequenceNum] = 1
			continue
		}

		// Intercluster: write to WAL
		if phase == paxospb.PhaseType_PHASE_PREPARE {
			// Update wal first
			d.walUpdateRecordStart(sequenceNum)
			if senderPresent {
				sender := senderIDs[sequenceNum]
				oldValue := balances[sender]
				newValue := oldValue - amount
				d.walUpdateRecordWrite(sequenceNum, sender, oldValue, newValue)
				balances[sender] = newValue
			}
			if receiverPresent {
				receiver := receiverIDs[sequenceNum]
				oldValue := balances[receiver]
				newValue := oldValue + amount
				d.walUpdateRecordWrite(sequenceNum, receiver, oldValue, newValue)
				balances[receiver] = newValue
			}
			results[sequenceNum] = -1000 // This value is to detect bugs in the code
			continue
		}

		// Intercluster: commit
		if phase == paxospb.PhaseType_PHASE_COMMIT {
			// Check if transaction is in wal
			if !d.walIsTransactionInWal(sequenceNum) {
				d.walUpdateRecordStart(sequenceNum)
				if senderPresent {
					sender := senderIDs[sequenceNum]
					oldValue := balances[sender]
					newValue := oldValue - amount
					d.walUpdateRecordWrite(sequenceNum, sender, oldValue, newValue)
					balances[sender] = newValue
				}
				if receiverPresent {
					receiver := receiverIDs[sequenceNum]
					oldValue := balances[receiver]
					newValue := oldValue + amount
					d.walUpdateRecordWrite(sequenceNum, receiver, oldValue, newValue)
					balances[receiver] = newValue
				}
			}
			d.walUpdateRecordCommit(sequenceNum)
			results[sequenceNum] = 1
			continue
		}

		// Intercluster: abort
		if phase == paxospb.PhaseType_PHASE_ABORT {
			// Check if transaction is in wal; else not need to abort + undo redo
			if d.walIsTransactionInWal(sequenceNum) {
				d.walUpdateRecordAbort(sequenceNum)
				walEntries, _ := d.wal.ReadAll()
				abortByUndoRedo(balances, walEntries)
			}
			results[sequenceNum] = -1
			continue
		}
		log.Fatalf("[UpdateTransaction] Unknown phase: %s", phase.String())
	}

	// Update balances in database
	err = d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))

		for accountID, balance := range balances {
			err := b.Put(utils.Int64ToBytes(accountID), utils.Int64ToBytes(balance))
			if err != nil {
				return err
			}
		}
		return nil
	})

	// // Truncate stale entries
	// d.wal.TruncateStaleEntries()

	return results, err
}

// Undo and Redo methods
func abortByUndoRedo(balances map[int64]int64, entry []WALEntry) error {
	// Go through the entries in reverse order; UNDO
	abortedSet := utils.NewSet[int64]()
	for i := len(entry) - 1; i >= 0; i-- {
		e := entry[i]
		if e.Operation == "abort" {
			abortedSet.Add(e.SequenceNum)
		}
		if e.Operation == "write" {
			balances[e.Key] = convertToInt64(e.OldValue)
		}
	}

	// Go through the entries in reverse order; REDO
	for i := range entry {
		e := entry[i]
		if abortedSet.Contains(e.SequenceNum) {
			continue
		}
		if e.Operation == "write" {
			balances[e.Key] = convertToInt64(e.NewValue)
		}
	}
	return nil
}

func convertToInt64(value any) int64 {
	switch v := value.(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case int:
		return int64(v)
	}
	return 0
}

// WAL Helper internal methods

func (d *Database) walUpdateRecordStart(sequenceNum int64) error {
	return d.wal.Append(WALEntry{
		SequenceNum: sequenceNum,
		Operation:   "start",
	})
}

func (d *Database) walUpdateRecordWrite(sequenceNum int64, accountID int64, oldValue int64, newValue int64) error {
	return d.wal.Append(WALEntry{
		SequenceNum: sequenceNum,
		Operation:   "write",
		Key:         accountID,
		OldValue:    oldValue,
		NewValue:    newValue,
	})
}

func (d *Database) walUpdateRecordCommit(sequenceNum int64) error {
	return d.wal.Append(WALEntry{
		SequenceNum: sequenceNum,
		Operation:   "commit",
	})
}

func (d *Database) walUpdateRecordAbort(sequenceNum int64) error {
	return d.wal.Append(WALEntry{
		SequenceNum: sequenceNum,
		Operation:   "abort",
	})
}

func (d *Database) walIsTransactionInWal(sequenceNum int64) bool {
	entries, _ := d.wal.ReadAll()
	for _, entry := range entries {
		if entry.SequenceNum == sequenceNum {
			return true
		}
	}
	return false
}
