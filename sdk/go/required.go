package tammarpg

import (
	"errors"
	"slices"
	"strings"
	"sync"
)

// RequiredConsumers names up to 64 consumers that must each receive an event
// regardless of filters. A copy for a name not yet on the lane waits until
// CreateConsumerGroup or CreateSubscription adopts it. Build a set once with
// NewRequiredConsumers, reuse it, and compare sets with Equal, not ==. The zero
// value names no consumers.
type RequiredConsumers struct{ set *requiredSet }

type requiredSet struct {
	// Canonical text[] literal of the sorted distinct names, also the cache key.
	literal string
	// literal boxed once; pgx sends strings as text, skipping array encoding.
	param any
	count int
}

const (
	maxRequiredConsumers = 64
	// A full table resets; equal sets rebuilt afterwards only miss older batches.
	requiredCacheLimit = 4096
	requiredCacheBytes = 1 << 20
)

var requiredSets struct {
	sync.RWMutex
	sets  map[string]*requiredSet
	bytes int
}

var (
	errMixedRequired = errors.New("events in one PublishEvents call must name the same required consumers")
	errRequiredCount = errors.New("expected 0..64 required consumer names")
)

// NewRequiredConsumers validates each name like a consumer group name, then
// removes duplicates and sorts them. No names returns the zero value.
func NewRequiredConsumers(names ...string) (RequiredConsumers, error) {
	if len(names) == 0 {
		return RequiredConsumers{}, nil
	}
	if len(names) > maxRequiredConsumers {
		return RequiredConsumers{}, errRequiredCount
	}
	sorted := names
	if !sortedDistinct(names) {
		// Sort a copy: the caller's slice stays as it was.
		var local [8]string
		sorted = append(local[:0], names...)
		slices.Sort(sorted)
		sorted = slices.Compact(sorted)
	}
	var space [256]byte
	literal := appendTextArray(space[:0], sorted)
	// A hit skips validation: literals are injective and only validated sets are cached.
	requiredSets.RLock()
	set := requiredSets.sets[string(literal)]
	requiredSets.RUnlock()
	if set != nil {
		return RequiredConsumers{set}, nil
	}
	for _, name := range sorted {
		if err := checkConsumerName(name); err != nil {
			return RequiredConsumers{}, err
		}
	}
	text := string(literal)
	created := &requiredSet{literal: text, param: text, count: len(sorted)}
	requiredSets.Lock()
	defer requiredSets.Unlock()
	if set := requiredSets.sets[text]; set != nil {
		return RequiredConsumers{set}, nil
	}
	if requiredSets.sets == nil || len(requiredSets.sets) >= requiredCacheLimit ||
		requiredSets.bytes+len(text) > requiredCacheBytes {
		requiredSets.sets, requiredSets.bytes = make(map[string]*requiredSet), 0
	}
	requiredSets.sets[text] = created
	requiredSets.bytes += len(text)
	return RequiredConsumers{created}, nil
}

func sortedDistinct(names []string) bool {
	for i := 1; i < len(names); i++ {
		if names[i-1] >= names[i] {
			return false
		}
	}
	return true
}

// appendTextArray writes PostgreSQL's text[] input syntax. Quoting every
// element keeps names such as NULL, "a,b" or "{x}" literal.
func appendTextArray(dst []byte, names []string) []byte {
	dst = append(dst, '{')
	for i, name := range names {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		for {
			at := strings.IndexAny(name, `"\`)
			if at < 0 {
				break
			}
			dst = append(append(append(dst, name[:at]...), '\\'), name[at])
			name = name[at+1:]
		}
		dst = append(append(dst, name...), '"')
	}
	return append(dst, '}')
}

// MustRequiredConsumers is like NewRequiredConsumers but panics on error.
func MustRequiredConsumers(names ...string) RequiredConsumers {
	r, err := NewRequiredConsumers(names...)
	if err != nil {
		panic(err)
	}
	return r
}

// Names returns a sorted copy of the distinct names.
func (r RequiredConsumers) Names() []string {
	if r.set == nil {
		return nil
	}
	names := make([]string, 0, r.set.count)
	rest := r.set.literal[1 : len(r.set.literal)-1]
	for len(rest) > 0 {
		// Each element is "...", then a ',' unless it is the last.
		end, escaped := 1, false
		for rest[end] != '"' {
			if rest[end] == '\\' {
				end, escaped = end+1, true
			}
			end++
		}
		name := rest[1:end]
		if escaped {
			var b strings.Builder
			b.Grow(len(name))
			for i := 0; i < len(name); i++ {
				if name[i] == '\\' {
					i++
				}
				b.WriteByte(name[i])
			}
			name = b.String()
		}
		names = append(names, name)
		rest = rest[min(end+2, len(rest)):]
	}
	return names
}

// Len is the number of distinct names.
func (r RequiredConsumers) Len() int {
	if r.set == nil {
		return 0
	}
	return r.set.count
}

// Equal reports whether both name the same consumers.
func (r RequiredConsumers) Equal(other RequiredConsumers) bool {
	return r.set == other.set || r.set != nil && other.set != nil && r.set.literal == other.set.literal
}
