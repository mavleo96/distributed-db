package executor

import (
	"fmt"

	bankpb "github.com/mavleo96/2pc-mavleo96/pb/bank"
	log "github.com/sirupsen/logrus"
)

// ExecuteBenchmarkTransaction is the routine for executing YCSB benchmark transactions
func (e *Executor) ExecuteBenchmarkTransaction(request *bankpb.TransactionRequest) (any, error) {
	// Execute transaction
	var result any
	var err error
	switch request.Transaction.Type {
	case bankpb.Type_TYPE_YCSB_READ:
		// Key-value read operation
		table := request.Transaction.Table
		key := request.Transaction.Key
		fields := request.Transaction.Fields

		if table == "" || key == "" {
			err = fmt.Errorf("table and key are required for read operation")
			break
		}

		// Get value from database
		value, err := e.db.GetKeyValue(table, key)
		if err != nil {
			log.Warnf("Read operation failed: %v", err)
			// Return empty map on error (key not found)
			result = make(map[string][]byte)
		} else {
			// Return result as map[string][]byte
			// If fields are specified, only return those fields
			if len(fields) > 0 {
				resultMap := make(map[string][]byte)
				for _, field := range fields {
					// For now, return the value for all requested fields
					// In a real implementation, you'd decode and extract specific fields
					resultMap[field] = value
				}
				result = resultMap
			} else {
				// Return all data (decoded value)
				result = map[string][]byte{"data": value}
			}
		}
		return result, err

	case bankpb.Type_TYPE_YCSB_WRITE, bankpb.Type_TYPE_YSCB_UPDATE:
		// Key-value write/update operations
		table := request.Transaction.Table
		key := request.Transaction.Key
		values := request.Transaction.Values

		if table == "" || key == "" {
			err = fmt.Errorf("table and key are required for write/update operations")
			break
		}

		// Get encoded data from values map
		encodedData, ok := values["data"]
		if !ok || len(encodedData) == 0 {
			err = fmt.Errorf("no data provided for write/update")
			break
		}

		if request.Transaction.Type == bankpb.Type_TYPE_YCSB_WRITE {
			err = e.db.PutKeyValue(table, key, encodedData)
		} else {
			err = e.db.UpdateKeyValue(table, key, encodedData)
		}

		if err != nil {
			log.Warnf("Write/Update operation failed: %v", err)
			result = false
		} else {
			result = true
		}

	case bankpb.Type_TYPE_YCSB_DELETE:
		table := request.Transaction.Table
		key := request.Transaction.Key

		if table == "" || key == "" {
			err = fmt.Errorf("table and key are required for delete operation")
			break
		}

		err = e.db.DeleteKeyValue(table, key)
		if err != nil {
			log.Warnf("Delete operation failed: %v", err)
			result = false
		} else {
			result = true
		}

	case bankpb.Type_TYPE_YCSB_SCAN:
		table := request.Transaction.Table
		startKey := request.Transaction.StartKey
		count := request.Transaction.ScanCount

		results, err := e.db.ScanKeyValue(table, startKey, int(count))
		if err != nil {
			log.Warnf("Scan operation failed: %v", err)
			// Send empty results on error
		} else {
			// Convert []struct{Key, Value} to []map[string][]byte for easier handling
			scanResults := make([]map[string][]byte, 0, len(results))
			for _, r := range results {
				scanResults = append(scanResults, map[string][]byte{"value": r.Value})
			}
			result = scanResults
		}
	default:
		err = fmt.Errorf("unknown transaction type: %s", request.Transaction.Type)
	}

	return result, err
}
