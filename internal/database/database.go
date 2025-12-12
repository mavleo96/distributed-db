package database

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	"go.etcd.io/bbolt"
)

// Database represents the database
type Database struct {
	mu  sync.Mutex
	db  *bbolt.DB
	lm  *LockManager
	wal *WAL
}

// Init initializes the database and the lock manager.
func (d *Database) Init(dbPath string, walPath string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Create locks for each account
	d.lm = CreateLockManager()

	// Open the database
	boltDB, err := bbolt.Open(dbPath, 0600, nil)
	if err != nil {
		return err
	}
	d.db = boltDB

	// Create the WAL
	wal, err := CreateWAL(walPath)
	if err != nil {
		return err
	}
	d.wal = wal

	// Update the database
	err = d.db.Update(func(tx *bbolt.Tx) error {
		// Create the "balances" bucket
		_, err := tx.CreateBucket([]byte("balances"))
		if err != nil {
			d.db.Close()
			return err
		}

		return nil
	})
	return err
}

// CreateAccounts creates the accounts in the database.
func (d *Database) CreateAccounts(accounts map[int64]int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Create locks for each account
	d.lm = CreateLockManager()
	d.lm.CreateLocks(utils.Keys(accounts))

	// Create accounts in the database
	return d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		for id, balance := range accounts {
			b.Put(utils.Int64ToBytes(id), utils.Int64ToBytes(balance))
		}
		return nil
	})
}

// RemoveAccounts removes the accounts in the database and returns the balances of the removed accounts
func (d *Database) RemoveAllAccounts() (map[int64]int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Get the balances of all accounts
	balances := make(map[int64]int64)
	d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		b.ForEach(func(k, v []byte) error {
			balances[utils.BytesToInt64(k)] = utils.BytesToInt64(v)
			return nil
		})
		return nil
	})

	// Remove all accounts from the database
	d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		b.ForEach(func(k, v []byte) error {
			b.Delete(k)
			return nil
		})
		return nil
	})

	// Delete locks for all accounts
	d.lm.DeleteLocks(utils.Keys(balances))

	// Return the balances of the removed accounts
	return balances, nil
}

// Close closes the database
func (d *Database) Close() error {
	return d.db.Close()
}

// Methods to expose to server

func (d *Database) AcquireLocks(req *bankpb.TransactionRequest) bool {
	return d.lm.AcquireLocks(req)
}

func (d *Database) ReleaseLocks(req *bankpb.TransactionRequest) {
	d.lm.ReleaseLocks(req)
}

func (d *Database) ReleaseAllLocks() {
	d.lm.ReleaseAllLocks()
}

func (d *Database) CreateLocks(accountIDs []int64) {
	d.lm.CreateLocks(accountIDs)
}

// Builder methods

// Reset resets the database by setting the initial balance for all accounts to the given value.
func (d *Database) Reset(initBalance int64) error {
	return d.resetDB(initBalance)
}

// CreateDatabase creates a new database.
func CreateDatabase(dbPath string, walPath string) (*Database, error) {
	db := &Database{
		mu:  sync.Mutex{},
		db:  nil,
		lm:  nil,
		wal: nil,
	}
	err := db.Init(dbPath, walPath)
	if err != nil {
		return nil, err
	}
	return db, nil
}
