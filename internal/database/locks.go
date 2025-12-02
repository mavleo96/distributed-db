package database

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/crypto"
	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

type lockManager struct {
	mu          sync.Mutex
	locks       map[int64]*sync.Mutex // map[accountID]lock
	activeLocks map[[32]byte][]int64  // map[transactionHash]accountIDs
}

// initLocks initializes the locks for the given account IDs.
func (lm *lockManager) initLocks(accountIDs []int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, id := range accountIDs {
		lm.locks[id] = &sync.Mutex{}
	}
}

// acquireLocks acquires the lock for the given transaction.
func (lm *lockManager) acquireLocks(req *bankpb.TransactionRequest) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		return true
	}

	t := req.Transaction
	accountIDs := []int64{t.Sender}
	if t.Receiver != 0 {
		accountIDs = append(accountIDs, t.Receiver)
	}
	for i, id := range accountIDs {
		if !lm.locks[id].TryLock() {
			for j := range i {
				lm.locks[accountIDs[j]].Unlock()
			}
			return false
		}
	}
	lm.activeLocks[hash] = accountIDs
	log.Infof("[LockManager] Acquired locks for transaction %s: %v", hash, accountIDs)
	return true
}

// releaseLocks releases the locks for the given transaction.
func (lm *lockManager) releaseLocks(req *bankpb.TransactionRequest) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	hash := utils.To32Byte(crypto.DigestAny(req))
	if _, ok := lm.activeLocks[hash]; ok {
		for _, id := range lm.activeLocks[hash] {
			lm.locks[id].Unlock()
		}
		log.Infof("[LockManager] Released locks for transaction %s: %v", hash, lm.activeLocks[hash])
		delete(lm.activeLocks, hash)
	}
}

// releaseAllLocks releases all locks.
func (lm *lockManager) releaseAllLocks() {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for hash, lockSlice := range lm.activeLocks {
		for _, id := range lockSlice {
			lm.locks[id].Unlock()
		}
		delete(lm.activeLocks, hash)
	}
}

// createLockManager creates a new lock manager.
func createLockManager() *lockManager {
	return &lockManager{
		mu:          sync.Mutex{},
		locks:       make(map[int64]*sync.Mutex),
		activeLocks: make(map[[32]byte][]int64),
	}
}
