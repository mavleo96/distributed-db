package database

import (
	"errors"
	"strconv"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	"go.etcd.io/bbolt"
)

type Database struct {
	db *bbolt.DB
}

// InitDB initializes the database with "balances" bucket and adds accounts
// for the given account IDs, setting their initial balance.
func (d *Database) InitDB(dbPath string, accountIDs []int64, initBalance int64) (err error) {
	boltDB, err := bbolt.Open(dbPath, 0600, nil)
	if err != nil {
		return err
	}
	d.db = boltDB

	return d.db.Update(func(tx *bbolt.Tx) error {
		// Create the "balances" bucket
		_, err := tx.CreateBucket([]byte("balances"))
		if err != nil {
			d.db.Close()
			return err
		}

		// Add each account with an initial balance
		b := tx.Bucket([]byte("balances"))
		for _, id := range accountIDs {
			idStr := strconv.FormatInt(id, 10)
			if err := b.Put([]byte(idStr), []byte(strconv.FormatInt(initBalance, 10))); err != nil {
				return err
			}
		}
		return nil
	})
}

// ResetDB resets the database by setting the initial balance for all accounts to the given value.
func (d *Database) ResetDB(initBalance int64) (err error) {
	return d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.ForEach(func(k, _ []byte) error {
			return b.Put([]byte(string(k)), []byte(strconv.FormatInt(initBalance, 10)))
		})
	})
}

// UpdateDB processes a transaction by updating the balances of the sender and receiver.
// It returns true if the transaction was successful, or false if the sender had insufficient funds.
func (d *Database) UpdateDB(t *bankpb.Transaction) (bool, error) {
	var success bool
	err := d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))

		sender := strconv.FormatInt(t.Sender, 10)
		receiver := strconv.FormatInt(t.Receiver, 10)

		// Retrieve sender and receiver balances
		senderBalBytes := b.Get([]byte(sender))
		if senderBalBytes == nil {
			success = false
			return nil
		}

		receiverBalBytes := b.Get([]byte(receiver))
		if receiverBalBytes == nil {
			success = false
			return nil
		}
		senderBal, err := strconv.Atoi(string(senderBalBytes))
		if err != nil {
			return err
		}
		receiverBal, err := strconv.Atoi(string(receiverBalBytes))
		if err != nil {
			return err
		}

		// Check if amount is valid and sender has sufficient balance
		amount := int(t.Amount)
		if amount <= 0 {
			success = false
			return nil
		}
		if senderBal < amount {
			success = false
			return nil
		}

		// Update balances
		err = b.Put([]byte(sender), []byte(strconv.Itoa(senderBal-amount)))
		if err != nil {
			return err
		}
		err = b.Put([]byte(receiver), []byte(strconv.Itoa(receiverBal+amount)))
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
		accountStr := strconv.FormatInt(accountID, 10)
		balanceBytes := b.Get([]byte(accountStr))
		if balanceBytes == nil {
			return errors.New("account not found")
		}
		val, err := strconv.ParseInt(string(balanceBytes), 10, 64)
		if err != nil {
			return err
		}
		balance = val
		return nil
	})
	return balance, err
}

// SetBalance sets the balance of the given account.
func (d *Database) SetBalance(accountID int64, balance int64) error {
	accountStr := strconv.FormatInt(accountID, 10)
	return d.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("balances"))
		if b == nil {
			return errors.New("balances bucket not found")
		}
		return b.Put([]byte(accountStr), []byte(strconv.FormatInt(balance, 10)))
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
			val, err := strconv.ParseInt(string(v), 10, 64)
			if err != nil {
				return err
			}
			id, err := strconv.ParseInt(string(k), 10, 64)
			if err != nil {
				return err
			}
			dbState[id] = val
			return nil
		})
	})
	return dbState, err
}

// Close closes the database
func (d *Database) Close() error {
	return d.db.Close()
}
