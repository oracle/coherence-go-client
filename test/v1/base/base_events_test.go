/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package base

import (
	"context"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"sync/atomic"
	"testing"
	"time"
)

const (
	value10 = "value-10"
)

// TestMapEvents tests basic map events functions for key listeners.
func TestMapEventsKeyListenerBase(t *testing.T) {
	var (
		g     = gomega.NewWithT(t)
		ctx   = context.Background()
		cache = "test-events-1"
		err   error
	)

	session := getTestSession(t, g)
	defer session.Close()

	_ = ensureCache(g, session, cache)

	// create key and value
	key := ensureSerializedInt32(g, 32)

	// clear the cache
	err = coherence.TestClearCache(ctx, session, cache)
	g.Expect(err).Should(gomega.BeNil())

	keyOrFilterKey := &pb1.KeyOrFilter_Key{Key: key}
	keyOrFilter := &pb1.KeyOrFilter{KeyOrFilter: keyOrFilterKey}

	// create a Key listener
	err = coherence.TestMapListenerRequest(ctx, session, cache, true /* subscribe */, keyOrFilter,
		false, /* lite */
		false, /* sync */
		false /* priming */, 0)
	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))

	// we should have one key listener

	err = coherence.TestMapListenerRequest(ctx, session, cache, false /* subscribe */, keyOrFilter,
		false, /* lite */
		false, /* sync */
		false /* priming */, 0)

	g.Expect(err).To(gomega.Not(gomega.HaveOccurred()))
	// should have unsubscribed
}

func DoTestMapEventsKeyListener(t *testing.T, g *gomega.WithT, cache string, lite bool) {
	ctx := context.Background()

	session := getTestSession(t, g)
	defer session.Close()

	namedMap, err := coherence.GetNamedMap[int, string](session, cache)
	g.Expect(err).Should(gomega.BeNil())

	err = coherence.TestClearCache(ctx, session, cache)
	g.Expect(err).Should(gomega.BeNil())

	listener := NewTestMapListener[int, string]("test1")
	err = namedMap.AddKeyListener(ctx, listener.listener, 10)
	g.Expect(err).Should(gomega.BeNil())

	// should have 1 entry for key 10
	validateKeyListenerMapSize[int, string](g, namedMap, 1)

	// should have 1 map listener
	validateKeyMapListenerSize[int, string](g, namedMap, 10, 1)

	// put a value, should receive an update event
	_, err = namedMap.Put(ctx, 10, value10)
	g.Expect(err).Should(gomega.BeNil())
	g.Eventually(func() int32 {
		return atomic.LoadInt32(&listener.insertCount)
	}).Should(gomega.Equal(int32(1)), "insertCount to equal 1")

	// add a new map listener on the same key
	listener2 := NewTestMapListener[int, string]("test2")
	if lite {
		err = namedMap.AddKeyListenerLite(ctx, listener2.listener, 10)
	} else {
		err = namedMap.AddKeyListener(ctx, listener2.listener, 10)
	}
	g.Expect(err).Should(gomega.BeNil())

	// should have an event on both listeners
	_, err = namedMap.Put(ctx, 10, "value-11")
	g.Expect(err).Should(gomega.BeNil())
	g.Eventually(func() int32 {
		return atomic.LoadInt32(&listener.updateCount)
	}).Should(gomega.Equal(int32(1)), "updateCount to equal 1")

	g.Eventually(func() int32 {
		return atomic.LoadInt32(&listener2.updateCount)
	}).Should(gomega.Equal(int32(1)), "updateCount to equal 1")

	// should have 1 entry for key 10
	validateKeyListenerMapSize[int, string](g, namedMap, 1)
	// should have 2 map listeners on that key
	validateKeyMapListenerSize[int, string](g, namedMap, 10, 2)

	// add a new map listener on a different key
	listener3 := NewTestMapListener[int, string]("test3")
	err = namedMap.AddKeyListener(ctx, listener3.listener, 11)
	g.Expect(err).Should(gomega.BeNil())

	// should have 2 keys
	validateKeyListenerMapSize[int, string](g, namedMap, 2)
	// should have 2 map listeners on that key
	validateKeyMapListenerSize[int, string](g, namedMap, 11, 1)

	err = namedMap.RemoveKeyListener(ctx, listener.listener, 10)
	g.Expect(err).Should(gomega.BeNil())

	err = namedMap.RemoveKeyListener(ctx, listener2.listener, 10)
	g.Expect(err).Should(gomega.BeNil())

	err = namedMap.RemoveKeyListener(ctx, listener3.listener, 11)
	g.Expect(err).Should(gomega.BeNil())

	validateKeyMapListenerSize[int, string](g, namedMap, 10, 0)
	validateKeyMapListenerSize[int, string](g, namedMap, 11, 0)
	validateKeyListenerMapSize[int, string](g, namedMap, 0)
}

func DoTestMapEventsListenerValue(t *testing.T, g *gomega.WithT, cache string, keyFilter bool, f filters.Filter, lite bool) {
	ctx := context.Background()
	const value10New = "value-10-new"

	session := getTestSession(t, g)
	defer session.Close()

	namedMap, err := coherence.GetNamedMap[int, string](session, cache)
	g.Expect(err).Should(gomega.BeNil())

	err = coherence.TestClearCache(ctx, session, cache)
	g.Expect(err).Should(gomega.BeNil())

	// A successful mutation can return before the asynchronous callback.
	// Observe each complete event, including lite events with no values.
	events := make(chan coherence.MapEvent[int, string], 4)
	listener := coherence.NewMapListener[int, string]().OnAny(func(event coherence.MapEvent[int, string]) {
		events <- event
	})
	if keyFilter {
		if lite {
			err = namedMap.AddKeyListenerLite(ctx, listener, 10)
		} else {
			err = namedMap.AddKeyListener(ctx, listener, 10)
		}
	} else {
		if lite {
			err = namedMap.AddFilterListenerLite(ctx, listener, f)
		} else {
			err = namedMap.AddFilterListener(ctx, listener, f)
		}
	}
	g.Expect(err).Should(gomega.BeNil())

	checkEvent := func(kind coherence.MapEventType, wantOld, wantNew *string) {
		t.Helper()
		var event coherence.MapEvent[int, string]
		g.Eventually(events).Should(gomega.Receive(&event))
		g.Expect(event.Type()).To(gomega.Equal(kind))
		oldValue, err := event.OldValue()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		newValue, err := event.NewValue()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if !lite || oldValue != nil {
			g.Expect(oldValue).To(gomega.Equal(wantOld))
		}
		if !lite || newValue != nil {
			g.Expect(newValue).To(gomega.Equal(wantNew))
		}
	}

	first, second := value10, value10New
	_, err = namedMap.Put(ctx, 10, first)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	checkEvent(coherence.EntryInserted, nil, &first)

	_, err = namedMap.Put(ctx, 10, second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	checkEvent(coherence.EntryUpdated, &first, &second)

	_, err = namedMap.Remove(ctx, 10)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	checkEvent(coherence.EntryDeleted, &second, nil)

	// Acknowledged removal must take effect before the next put.
	if keyFilter {
		err = namedMap.RemoveKeyListener(ctx, listener, 10)
	} else {
		err = namedMap.RemoveFilterListener(ctx, listener, f)
	}
	g.Expect(err).Should(gomega.BeNil())

	_, err = namedMap.Put(ctx, 10, value10)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Consistently(events, 10*time.Second).ShouldNot(gomega.Receive())
}

func DoTestMapEventsFilterListener(t *testing.T, g *gomega.WithT, cache string, lite bool) {
	ctx := context.Background()

	session := getTestSession(t, g)
	defer session.Close()

	namedCache, err := coherence.GetNamedCache[int, string](session, cache)
	g.Expect(err).Should(gomega.BeNil())

	err = coherence.TestClearCache(ctx, session, cache)
	g.Expect(err).Should(gomega.BeNil())

	listener := NewTestMapListener[int, string]("test1")
	f := filters.Always()
	f2 := filters.Never()
	err = namedCache.AddFilterListener(ctx, listener.listener, f)
	g.Expect(err).Should(gomega.BeNil())

	// should have 1 entry for filter f
	validateFilterListenerMapSize[int, string](g, namedCache, 1)

	// should have 1 map listener
	validateFilterMapListenerSize[int, string](g, namedCache, f, 1)

	// put a value, should receive an update event
	_, err = namedCache.Put(ctx, 10, value10)
	g.Expect(err).Should(gomega.BeNil())
	g.Eventually(func() int32 {
		return atomic.LoadInt32(&listener.insertCount)
	}).Should(gomega.Equal(int32(1)), "insertCount to equal 1")

	// add a new map listener on the same filter
	listener2 := NewTestMapListener[int, string]("test2")
	if lite {
		err = namedCache.AddFilterListenerLite(ctx, listener2.listener, f)
	} else {
		err = namedCache.AddFilterListener(ctx, listener2.listener, f)
	}
	g.Expect(err).Should(gomega.BeNil())

	// should have 1 entry for filter f
	validateFilterListenerMapSize[int, string](g, namedCache, 1)
	// should have 2 map listeners on same filter
	validateFilterMapListenerSize[int, string](g, namedCache, f, 2)

	// add a new map listener on a different filter
	listener3 := NewTestMapListener[int, string]("test3")
	err = namedCache.AddFilterListener(ctx, listener3.listener, f2)
	g.Expect(err).Should(gomega.BeNil())

	// should have 2 entries
	validateFilterListenerMapSize[int, string](g, namedCache, 2)
	// should have 2 map listeners on that key
	validateFilterMapListenerSize[int, string](g, namedCache, f, 2)

	err = namedCache.RemoveFilterListener(ctx, listener.listener, f)
	g.Expect(err).Should(gomega.BeNil())

	err = namedCache.RemoveFilterListener(ctx, listener2.listener, f)
	g.Expect(err).Should(gomega.BeNil())

	err = namedCache.RemoveFilterListener(ctx, listener3.listener, f2)
	g.Expect(err).Should(gomega.BeNil())

	validateFilterMapListenerSize[int, string](g, namedCache, f, 0)
	validateFilterMapListenerSize[int, string](g, namedCache, f2, 0)
	validateFilterListenerMapSize[int, string](g, namedCache, 0)
}

// TestMapEventsKeyListenerValue tests basic key listeners.
func TestMapEventsListenerValue(t *testing.T) {
	DoTestMapEventsListenerValue(t, gomega.NewWithT(t), "test-key-listeners-value-lite", true, nil, true)
	DoTestMapEventsListenerValue(t, gomega.NewWithT(t), "test-key-listeners-value", true, nil, false)
	DoTestMapEventsListenerValue(t, gomega.NewWithT(t), "test-filter-listeners-value-lite", false, filters.Always(), true)
	DoTestMapEventsListenerValue(t, gomega.NewWithT(t), "test-filter-listeners-value", false, filters.Always(), false)
}

// TestMapEventsKeyListenerLite tests basic key listeners.
func TestMapEventsKeyListenerLite(t *testing.T) {
	DoTestMapEventsKeyListener(t, gomega.NewWithT(t), "test-key-listeners-lite", true)
}

// TestMapEventsKeyListenerLite tests basic key listeners.
func TestMapEventsKeyListener(t *testing.T) {
	DoTestMapEventsKeyListener(t, gomega.NewWithT(t), "test-key-listeners", false)
}

// TestMapEventsFilterListenerLite tests basic key listeners.
func TestMapEventsFilterListenerLite(t *testing.T) {
	DoTestMapEventsFilterListener(t, gomega.NewWithT(t), "test-filter-listeners-lite", true)
}

// TestMapEventsFilterListener tests basic key listeners.
func TestMapEventsFilterListener(t *testing.T) {
	DoTestMapEventsFilterListener(t, gomega.NewWithT(t), "test-filter-listeners", false)
}

func validateKeyListenerMapSize[K comparable, V any](g *gomega.WithT, namedMap coherence.NamedMap[K, V], size int) {
	keyListenerGroupMap := coherence.GetKeyListenerGroupMap[K, V](namedMap)
	g.Expect(keyListenerGroupMap).Should(gomega.Not(gomega.BeNil()))
	g.Expect(len(keyListenerGroupMap)).To(gomega.Equal(size))
}

func validateKeyMapListenerSize[K comparable, V any](g *gomega.WithT, namedMap coherence.NamedMap[K, V], key K, size int) {
	keyListenerGroupMap := coherence.GetKeyListenerGroupListeners[K, V](namedMap, key)
	g.Expect(keyListenerGroupMap).Should(gomega.Not(gomega.BeNil()))
	g.Expect(len(keyListenerGroupMap)).To(gomega.Equal(size))
}

func validateFilterListenerMapSize[K comparable, V any](g *gomega.WithT, namedMap coherence.NamedMap[K, V], size int) {
	keyListenerGroupMap := coherence.GetFilterListenerGroupMap[K, V](namedMap)
	g.Expect(keyListenerGroupMap).Should(gomega.Not(gomega.BeNil()))
	g.Expect(len(keyListenerGroupMap)).To(gomega.Equal(size))
}

func validateFilterMapListenerSize[K comparable, V any](g *gomega.WithT, namedMap coherence.NamedMap[K, V], f filters.Filter, size int) {
	keyListenerGroupMap := coherence.GetFilterListenerGroupListeners[K, V](namedMap, f)
	g.Expect(keyListenerGroupMap).Should(gomega.Not(gomega.BeNil()))
	g.Expect(len(keyListenerGroupMap)).To(gomega.Equal(size))
}

type TestMapListener[K comparable, V any] struct {
	name        string
	insertCount int32
	deleteCount int32
	updateCount int32
	listener    coherence.MapListener[K, V]
}

func NewTestMapListener[K comparable, V any](name string) *TestMapListener[K, V] {
	reconnectingListener := TestMapListener[K, V]{
		name:     name,
		listener: coherence.NewMapListener[K, V](),
	}

	reconnectingListener.listener.OnInserted(func(_ coherence.MapEvent[K, V]) {
		atomic.AddInt32(&reconnectingListener.insertCount, 1)
	}).OnDeleted(func(_ coherence.MapEvent[K, V]) {
		atomic.AddInt32(&reconnectingListener.deleteCount, 1)
	}).OnUpdated(func(_ coherence.MapEvent[K, V]) {
		atomic.AddInt32(&reconnectingListener.updateCount, 1)
	})

	return &reconnectingListener
}
