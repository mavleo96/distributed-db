package database

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/crypto"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
)

type LockManager struct {
	mu          sync.Mutex
	locks       map[int64]*sync.Mutex // map[accountID]lock
	activeLocks map[[32]byte][]int64  // map[transactionHash]accountIDs
}

// InitLocks initializes the locks for the given account IDs.
func (lm *LockManager) InitLocks(accountIDs []int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, id := range accountIDs {
		lm.locks[id] = &sync.Mutex{}
	}
}

// AcquireLock acquires the lock for the given transaction.
func (lm *LockManager) AcquireLocks(req *bankpb.TransactionRequest) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		return true
	}

	t := req.Transaction
	accountIDs := []int64{t.Sender, t.Receiver}
	for i, id := range accountIDs {
		if !lm.locks[id].TryLock() {
			for j := range i {
				lm.locks[accountIDs[j]].Unlock()
			}
			return false
		}
	}
	lm.activeLocks[hash] = accountIDs
	return true
}

// ReleaseLocks releases the locks for the given transaction.
func (lm *LockManager) ReleaseLocks(req *bankpb.TransactionRequest) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		for _, id := range lm.activeLocks[hash] {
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
