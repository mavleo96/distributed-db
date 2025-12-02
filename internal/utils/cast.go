package utils

import (
	"encoding/binary"
)

// Convert bool to int64
func BoolToInt64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// Convert int64 to bool
func Int64ToBool(i int64) bool {
	return i != 0
}

// Convert int64 to bytes
func Int64ToBytes(n int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(n))
	return b
}

// Convert bytes to int64
func BytesToInt64(b []byte) int64 {
	return int64(binary.BigEndian.Uint64(b))
}

// Convert bytes to 32 byte
func To32Byte(b []byte) [32]byte {
	return [32]byte(b)
}
