package tammarpg

import (
	"errors"
	"slices"
	"strings"
	"sync"
)

// RequiredConsumers names up to 64 consumers that must each receive an event,
// whatever their filters, including a name that has not registered on the lane
// yet. Its copy waits, payload included, until CreateConsumerGroup or
// CreateSubscription adopts the name.
//
// Build a set once with NewRequiredConsumers and reuse it. Validation, sorting
// and deduplication happen there, never per publish, and equal sets usually
// share one value, so their events share automatic batches. Compare sets with
// Equal: == also tells apart equal sets built before and after the shared
// table was reset. The zero value names no consumers and publishes exactly as
// before.
type RequiredConsumers struct{ set *requiredSet }

type requiredSet struct {
	// literal is the canonical text[] literal: the distinct names sorted by
	// byte, each double-quoted with '"' and '\' escaped. Distinct sets have
	// distinct literals, so it is also the cache key.
	literal string
	// param is literal, boxed once. pgx sends a string argument in text
	// format as is, so a publish neither allocates nor encodes the array.
	param any
	count int
}

const (
	maxRequiredConsumers = 64
	// Distinct sets are few in practice. After a reset, an equal set built
	// again gets a new value, which only keeps it out of older batches. The
	// byte budget bounds the table at about 2 MiB even for 64 long names.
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
	// A hit skips validation: the literal encodes the names injectively, and
	// only validated sets enter the table.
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

// MustRequiredConsumers is NewRequiredConsumers for package-level sets. It
// panics on an invalid name.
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
