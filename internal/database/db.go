package database

import (
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	"go.etcd.io/bbolt"
)

// GetAccounts gets the account IDs in balances bucket.
func (d *Database) GetAccountIDs() ([]int64, error) {
	accountIDs := make([]int64, 0)
	err := d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.ForEach(func(k, _ []byte) error {
			accountIDs = append(accountIDs, utils.BytesToInt64(k))
			return nil
		})
	})
	return accountIDs, err
}

// GetBalances gets the balances of the given accounts.
// If an account doesn't exist, it returns 0 for that account instead of an error.
func (d *Database) GetBalances(accountIDs []int64) (map[int64]int64, error) {
	balances := make(map[int64]int64)
	err := d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		for _, accountID := range accountIDs {
			balanceBytes := b.Get(utils.Int64ToBytes(accountID))
			if balanceBytes == nil {
				// Account doesn't exist, default to 0
				balances[accountID] = 0
			} else {
				balances[accountID] = utils.BytesToInt64(balanceBytes)
			}
		}
		return nil
	})
	return balances, err
}

// GetBalance gets the balance of the given account.
func (d *Database) GetBalance(accountID int64) (int64, error) {
	balances, err := d.GetBalances([]int64{accountID})
	if err != nil {
		return -1, err
	}
	return balances[accountID], nil
}

// SetBalances sets the balances of the given accounts.
func (d *Database) SetBalances(balances map[int64]int64) error {
	return d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		for accountID, balance := range balances {
			return b.Put(utils.Int64ToBytes(accountID), utils.Int64ToBytes(balance))
		}
		return nil
	})
}

// GetDBState gets the current state of the database.
func (d *Database) GetDBState() (map[int64]int64, error) {
	dbState := make(map[int64]int64)

	err := d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.ForEach(func(k, v []byte) error {
			id := utils.BytesToInt64(k)
			val := utils.BytesToInt64(v)
			dbState[id] = val
			return nil
		})
	})
	return dbState, err
}

// resetDB resets the database by setting the initial balance for all accounts to the given value.
func (d *Database) resetDB(initBalance int64) error {
	err := d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.ForEach(func(k, _ []byte) error {
			return b.Put(k, utils.Int64ToBytes(initBalance))
		})
	})
	return err
}
