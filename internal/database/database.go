package database

import (
	"sync"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	"go.etcd.io/bbolt"
)

// Database represents the database
type Database struct {
	mu sync.Mutex
	db *bbolt.DB
	lm *lockManager
}

// Init initializes the database and the lock manager.
func (d *Database) Init(dbPath string, accountIDs []int64, initBalance int64) error {
	// Create locks for each account
	d.lm = createLockManager()
	d.lm.initLocks(accountIDs)

	// Open the database
	boltDB, err := bbolt.Open(dbPath, 0600, nil)
	if err != nil {
		return err
	}
	d.db = boltDB

	// Update the database
	err = d.db.Update(func(tx *bbolt.Tx) error {
		// Create the "balances" bucket
		_, err := tx.CreateBucket([]byte("balances"))
		if err != nil {
			d.db.Close()
			return err
		}

		// Add each account with an initial balance
		b := tx.Bucket([]byte("balances"))
		for _, id := range accountIDs {
			if err = b.Put(utils.Int64ToBytes(id), utils.Int64ToBytes(initBalance)); err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

// Close closes the database
func (d *Database) Close() error {
	return d.db.Close()
}

// Methods to expose to server

func (d *Database) AcquireLocks(req *bankpb.TransactionRequest) bool {
	return d.lm.acquireLocks(req)
}

func (d *Database) ReleaseLocks(req *bankpb.TransactionRequest) {
	d.lm.releaseLocks(req)
}

func (d *Database) ReleaseAllLocks() {
	d.lm.releaseAllLocks()
}

// Builder methods

// Reset resets the database by setting the initial balance for all accounts to the given value.
func (d *Database) Reset(initBalance int64) error {
	return d.resetDB(initBalance)
}

// CreateDatabase creates a new database.
func CreateDatabase(dbPath string, accountIDs []int64, initBalance int64) (*Database, error) {
	db := &Database{
		mu: sync.Mutex{},
		db: nil,
		lm: nil,
	}
	err := db.Init(dbPath, accountIDs, initBalance)
	if err != nil {
		return nil, err
	}
	return db, nil
}
