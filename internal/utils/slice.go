package utils

import (
	"cmp"
	"errors"
)

// LastElement returns the last element of a slice of any type
func LastElement[T any](slice []T) T {
	if len(slice) == 0 {
		return *new(T)
	}
	return slice[len(slice)-1]
}

// Pop returns the last element of a slice and the slice without the last element
func Pop[T any](slice []T) (T, []T) {
	if len(slice) == 0 {
		return *new(T), slice
	}
	return slice[len(slice)-1], slice[:len(slice)-1]
}

// Max returns the maximum value of a slice
func Max[T cmp.Ordered](slice []T) T {
	if len(slice) == 0 {
		return *new(T)
	}
	max := slice[0]
	for _, v := range slice {
		if cmp.Compare(v, max) > 0 {
			max = v
		}
	}
	return max
}

// Min returns the minimum value of a slice
func Min[T cmp.Ordered](slice []T) T {
	if len(slice) == 0 {
		return *new(T)
	}
	min := slice[0]
	for _, v := range slice {
		if cmp.Compare(v, min) < 0 {
			min = v
		}
	}
	return min
}

// Sum returns the sum of a slice
func Sum[T cmp.Ordered](slice []T) T {
	sum := *new(T)
	for _, v := range slice {
		sum += v
	}
	return sum
}

// Range returns a slice of integers from start to end
func Range[T int | int64](start, end T) []T {
	slice := make([]T, end-start)
	for i := range slice {
		slice[i] = start + T(i)
	}
	return slice
}

// Keys returns the keys of a map
func Keys[K comparable, V any](m map[K]V) []K {
	keys := make([]K, 0)
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// Values returns the values of a map
func Values[K comparable, V any](m map[K]V) []V {
	values := make([]V, 0)
	for _, v := range m {
		values = append(values, v)
	}
	return values
}

// Count returns the number of occurrences of each element in a slice
func Count[T comparable](slice []T) map[T]int {
	m := make(map[T]int)
	for _, v := range slice {
		m[v]++
	}
	return m
}

// MergeMaps merges multiple maps into a new map without conflicting keys
func MergeMaps[K comparable, V any](mapsIn ...map[K]V) (map[K]V, error) {
	res := make(map[K]V)

	for _, m := range mapsIn {
		for k, v := range m {
			if _, exists := res[k]; exists {
				return nil, errors.New("duplicate key")
			}
			res[k] = v
		}
	}

	return res, nil
}
