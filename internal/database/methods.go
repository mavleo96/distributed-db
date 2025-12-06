package database

import (
	"errors"

	"github.com/mavleo96/2pc-mavleo96/internal/utils"
	"go.etcd.io/bbolt"
)

// UpdateTransaction processes a transaction by updating the balances of the sender and receiver.
// It returns true if the transaction was successful, or false if the sender had insufficient funds.
func (d *Database) UpdateTransaction(sender int64, receiver int64, amount int64) (bool, error) {
	success := false
	err := d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))

		// Retrieve sender and receiver balances
		senderBalBytes := b.Get(utils.Int64ToBytes(sender))
		if senderBalBytes == nil {
			return nil
		}

		receiverBalBytes := b.Get(utils.Int64ToBytes(receiver))
		if receiverBalBytes == nil {
			return nil
		}
		senderBal := utils.BytesToInt64(senderBalBytes)
		receiverBal := utils.BytesToInt64(receiverBalBytes)

		// Check if amount is valid and sender has sufficient balance
		if amount <= 0 {
			return nil
		}
		if senderBal < amount {
			return nil
		}

		// Update balances
		err := b.Put(utils.Int64ToBytes(sender), utils.Int64ToBytes(senderBal-amount))
		if err != nil {
			return err
		}
		err = b.Put(utils.Int64ToBytes(receiver), utils.Int64ToBytes(receiverBal+amount))
		if err != nil {
			return err
		}
		success = true
		return nil
	})
	return success, err
}

// GetBalance retrieves the balance of the given account.
func (d *Database) GetBalance(accountID int64) (int64, error) {
	var balance int64
	err := d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		balanceBytes := b.Get(utils.Int64ToBytes(accountID))
		if balanceBytes == nil {
			return errors.New("account not found")
		}
		val := utils.BytesToInt64(balanceBytes)
		balance = val
		return nil
	})
	return balance, err
}

// BatchGetBalances gets the balances of the given accounts.
func (d *Database) BatchGetBalances(accountIDs []int64) (map[int64]int64, error) {
	balances := make(map[int64]int64)
	err := d.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		for _, accountID := range accountIDs {
			balanceBytes := b.Get(utils.Int64ToBytes(accountID))
			if balanceBytes == nil {
				return errors.New("account not found")
			}
			balances[accountID] = utils.BytesToInt64(balanceBytes)
		}
		return nil
	})
	return balances, err
}

// SetBalance sets the balance of the given account.
func (d *Database) SetBalance(accountID int64, balance int64) error {
	return d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.Put(utils.Int64ToBytes(accountID), utils.Int64ToBytes(balance))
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

// BatchSetBalances sets the balances of the given accounts.
func (d *Database) BatchSetBalances(balances map[int64]int64) error {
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
