package utils

type Set[T comparable] map[T]struct{}

func NewSet[T comparable](elements ...T) Set[T] {
	s := make(Set[T], len(elements))
	for _, element := range elements {
		s.Add(element)
	}
	return s
}

func (s Set[T]) Add(element T)    { s[element] = struct{}{} }
func (s Set[T]) Remove(element T) { delete(s, element) }
func (s Set[T]) Contains(element T) bool {
	_, ok := s[element]
	return ok
}
func (s Set[T]) Len() int { return len(s) }

func (s Set[T]) Elements() []T {
	elements := make([]T, 0)
	for element := range s {
		elements = append(elements, element)
	}
	return elements
}

func (s Set[T]) Union(other Set[T]) Set[T] {
	union := make(Set[T])
	for element := range s {
		union.Add(element)
	}
	for element := range other {
		union.Add(element)
	}
	return union
}
func (s Set[T]) Intersection(other Set[T]) Set[T] {
	intersection := make(Set[T])
	for element := range s {
		if other.Contains(element) {
			intersection.Add(element)
		}
	}
	return intersection
}

func (s Set[T]) Difference(other Set[T]) Set[T] {
	difference := make(Set[T])
	for element := range s {
		if !other.Contains(element) {
			difference.Add(element)
		}
	}
	return difference
}

func (s Set[T]) IsSubsetOf(other Set[T]) bool {
	for element := range s {
		if !other.Contains(element) {
			return false
		}
	}
	return true
}

func (s Set[T]) IsSupersetOf(other Set[T]) bool {
	return other.IsSubsetOf(s)
}

func (s Set[T]) IsEqual(other Set[T]) bool {
	return s.IsSubsetOf(other) && other.IsSubsetOf(s)
}
