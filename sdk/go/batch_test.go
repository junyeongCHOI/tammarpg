package tammarpg

import "testing"

func TestEarlyDispatchLeavesPartialFramePending(t *testing.T) {
	key := bucketKey{kind: eventSend, lane: 1}
	group := &bucket{bucketKey: key, events: make([]Event, frameMembers+1), checking: true}
	b := &batcher{pending: map[bucketKey]*bucket{key: group}, active: make(map[*bucket]struct{})}

	b.commitPending(group, true)

	if b.pending[key] != group || len(b.active) != 0 {
		t.Fatal("early dispatch committed an unfinished frame")
	}
	if group.checking {
		t.Fatal("next full frame cannot schedule an early dispatch")
	}
}
