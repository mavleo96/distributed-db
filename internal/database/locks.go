package database

import (
	"encoding/hex"
	"slices"
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/crypto"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

// LockManager is a manager for locks
type LockManager struct {
	mu          sync.Mutex
	locks       map[int64]*sync.Mutex // map[accountID]lock
	activeLocks map[[32]byte][]int64  // map[transactionHash]accountIDs
}

// InitLocks initializes the locks for the given account IDs.
func (lm *LockManager) CreateLocks(accountIDs []int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, id := range accountIDs {
		lm.locks[id] = &sync.Mutex{}
	}
}

// DeleteLocks deletes the locks for the given account IDs.
func (lm *LockManager) DeleteLocks(accountIDs []int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, id := range accountIDs {
		delete(lm.locks, id)
	}
}

// AcquireLocks acquires the lock for the given transaction.
func (lm *LockManager) AcquireLocks(req *bankpb.TransactionRequest) bool {
	t := req.Transaction
	// Skip locking for YCSB transaction types
	if t.Type == bankpb.Type_TYPE_YCSB_WRITE || t.Type == bankpb.Type_TYPE_YSCB_UPDATE ||
		t.Type == bankpb.Type_TYPE_YCSB_DELETE || t.Type == bankpb.Type_TYPE_YCSB_READ ||
		t.Type == bankpb.Type_TYPE_YCSB_SCAN {
		return true
	}

	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		return true
	}

	accountIDs := []int64{}
	locksInMap := utils.Keys(lm.locks)
	if slices.Contains(locksInMap, t.Sender) {
		accountIDs = append(accountIDs, t.Sender)
	}
	if slices.Contains(locksInMap, t.Receiver) { // This should skip nil receiver
		accountIDs = append(accountIDs, t.Receiver)
	}
	if len(accountIDs) == 0 {
		log.Fatalf("[AcquireLocks] No account IDs to acquire locks for")
		return false
	}
	for i, id := range accountIDs {
		lock, ok := lm.locks[id]
		if !ok {
			log.Fatalf("[AcquireLocks] Lock not found for account ID %d", id)
			return false
		}
		if !lock.TryLock() {
			for j := range i {
				lm.locks[accountIDs[j]].Unlock()
			}
			return false
		}
	}
	lm.activeLocks[hash] = accountIDs
	log.Infof("[LockManager] Acquired locks for transaction %s: %v", hex.EncodeToString(hash[:]), accountIDs)
	return true
}

// ReleaseLocks releases the locks for the given transaction.
func (lm *LockManager) ReleaseLocks(req *bankpb.TransactionRequest) {
	t := req.Transaction
	// Skip unlocking for YCSB transaction types
	if t.Type == bankpb.Type_TYPE_YCSB_WRITE || t.Type == bankpb.Type_TYPE_YSCB_UPDATE ||
		t.Type == bankpb.Type_TYPE_YCSB_DELETE || t.Type == bankpb.Type_TYPE_YCSB_READ ||
		t.Type == bankpb.Type_TYPE_YCSB_SCAN {
		return
	}

	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		for _, id := range lm.activeLocks[hash] {
			lm.locks[id].Unlock()
		}
		log.Infof("[LockManager] Released locks for transaction %s: %v", hex.EncodeToString(hash[:]), lm.activeLocks[hash])
		delete(lm.activeLocks, hash)
	}
}

// ReleaseStaleLocks releases the stale locks.
func (lm *LockManager) ReleaseStaleLocks() {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	// for hash, lockSlice := range lm.activeLocks {
	// 	for _, id := range lockSlice {
	// 		lm.locks[id].Unlock()
	// 	}
	// }
	// delete(lm.activeLocks, hash)
}

// ReleaseAllLocks releases all locks.
func (lm *LockManager) ReleaseAllLocks() {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for hash, lockSlice := range lm.activeLocks {
		for _, id := range lockSlice {
			lm.locks[id].Unlock()
		}
		delete(lm.activeLocks, hash)
	}
}

// CreateLockManager creates a new lock manager.
func CreateLockManager() *LockManager {
	return &LockManager{
		mu:          sync.Mutex{},
		locks:       make(map[int64]*sync.Mutex),
		activeLocks: make(map[[32]byte][]int64),
	}
}
