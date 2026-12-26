/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"container/list"
	"context"
	"errors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"io"
	"sync"
)

var (
	_ keyPageIterator[int, string]   = &streamedKeyIterator[int, string]{}
	_ entryPageIterator[int, string] = &streamedEntryIterator[int, string]{}
	_ valuePageIterator[int, string] = &streamedValueIterator[int, string]{}

	// ErrDone indicates that there are no more entries to return.
	ErrDone = errors.New("iterator done")
)

// keyPageIterator defines an iterator of type K which is used to return
// values from KeySet() function. This iterator pages data internally so that
// if this iterator is called on a large cache it does not end up returning
// every key at once and potentially causing memory pressure.
//
// You can keep calling .Next() until err returns coherence.ErrDone, which indicates no more keys to iterate.
// This is an internal type only.
type keyPageIterator[K comparable, V any] interface {
	// Next returns the next key and error, if error is ErrDone then this means
	// there are no more keys, otherwise it means an actual error.
	Next() (*K, error)
}

type streamedKeyIterator[K comparable, V any] struct {
	exhausted bool
	dataList  *list.List
	ctx       context.Context
	bc        *baseClient[K, V]
	cookie    []byte
	sync.RWMutex
}

func newKeyPageIterator[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) keyPageIterator[K, V] {
	iter := &streamedKeyIterator[K, V]{
		exhausted: false,
		dataList:  list.New(),
		ctx:       ctx,
		bc:        bc,
		cookie:    make([]byte, 0),
	}

	return iter
}

func (it *streamedKeyIterator[K, V]) Next() (*K, error) {
	it.Lock()
	defer it.Unlock()

	// attempt to get next page of data if we have none
	for it.dataList.Len() == 0 && !it.exhausted {
		if err := it.getNextPage(); err != nil {
			// could not get next page of data
			return nil, err
		}
	}

	// if we are exhausted and no data, indicate this in error
	if it.exhausted && it.dataList.Len() == 0 {
		return nil, ErrDone
	}

	// we have at least 1 entry in dataList
	first := it.dataList.Front()
	key := first.Value.(K)

	// remove the first entry
	it.dataList.Remove(first)

	return &key, nil
}

// getNextPage retrieves the next page of data from the gRPC connection and sets the
// current state to reflect the result of the operation.
func (it *streamedKeyIterator[K, V]) getNextPage() error {
	var (
		err      = it.bc.ensureClientConnection()
		client   pb.NamedCacheService_NextKeySetPageClient
		m        = new(wrapperspb.BytesValue)
		response *K
		first    = true
	)

	if err != nil {
		return err
	}

	newCtx, cancel := it.bc.session.ensureContext(it.ctx)
	if cancel == nil {
		// Decode failures can leave unread messages even with a caller deadline.
		newCtx, cancel = context.WithCancel(newCtx)
	}
	defer cancel()

	request := &pb.PageRequest{Scope: it.bc.sessionOpts.Scope, Cache: it.bc.name, Format: it.bc.format, Cookie: it.cookie}

	if client, err = it.bc.client.NextKeySetPage(newCtx, request); err != nil {
		return err
	}

	// reset the data
	it.dataList = list.New()

	for {
		m, err = client.Recv()
		if err == io.EOF {
			// end of stream
			break
		} else if err != nil {
			return err
		}

		if first {
			// first entry will always be the cookie so store back in 'it.cookie' to be sent with next request
			it.cookie = m.Value
			if len(it.cookie) == 0 {
				it.exhausted = true
			}
			first = false
		} else {
			// no error so deserialize the key
			if response, err = decodePageKey(it.bc.keySerializer, m.Value); err != nil {
				return err
			}

			it.dataList.PushBack(*response)
		}
	}

	if first {
		it.exhausted = true
	}

	return nil
}

func decodePageKey[K comparable](serializer Serializer[K], data []byte) (*K, error) {
	key, err := serializer.Deserialize(data)
	if err == nil && key == nil {
		return nil, errors.New("missing key in page response")
	}
	return key, err
}

// entryPageIterator defines an iterator of type Entry which is used to return
// entries from EntrySet() function. This iterator pages data internally so that
// if this iterator is called on a large cache it does not end up returning
// every entry at once and potentially causing memory pressure.
//
// You can keep calling .Next() until err returns coherence.ErrDone, which indicates no more entries to iterate.
// This is an internal type only.
type entryPageIterator[K comparable, V any] interface {
	// Next returns the next entry and error, if error is ErrDone then this means
	// there are no more entries, otherwise it means an actual error.
	Next() (*Entry[K, *V], error)
}

func newEntryPageIterator[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) entryPageIterator[K, V] {
	iter := &streamedEntryIterator[K, V]{
		exhausted: false,
		dataList:  list.New(),
		ctx:       ctx,
		bc:        bc,
		cookie:    make([]byte, 0),
	}

	return iter
}

type streamedEntryIterator[K comparable, V any] struct {
	exhausted bool
	dataList  *list.List
	ctx       context.Context
	bc        *baseClient[K, V]
	cookie    []byte
	sync.RWMutex
}

func (it *streamedEntryIterator[K, V]) Next() (*Entry[K, *V], error) {
	it.Lock()
	defer it.Unlock()

	// attempt to get next page of data if we have none
	for it.dataList.Len() == 0 && !it.exhausted {
		if err := it.getNextPage(); err != nil {
			// could not get next page of data
			return nil, err
		}
	}

	// if we are exhausted and no data, indicate this in error
	if it.exhausted && it.dataList.Len() == 0 {
		return nil, ErrDone
	}

	// we have at least 1 entry in dataList
	first := it.dataList.Front()
	entry := first.Value
	entryValue := entry.(Entry[K, *V])

	// remove the first entry
	it.dataList.Remove(first)

	return &entryValue, nil
}

// getNextPage retrieves the next page of data from the gRPC connection and sets the
// current state to reflect the result of the operation.
func (it *streamedEntryIterator[K, V]) getNextPage() error {
	var (
		err    = it.bc.ensureClientConnection()
		client pb.NamedCacheService_NextEntrySetPageClient
		m      = new(pb.EntryResult)
		key    *K
		value  *V
		first  = true
	)

	if err != nil {
		return err
	}

	newCtx, cancel := it.bc.session.ensureContext(it.ctx)
	if cancel == nil {
		// Decode failures can leave unread messages even with a caller deadline.
		newCtx, cancel = context.WithCancel(newCtx)
	}
	defer cancel()

	request := &pb.PageRequest{Scope: it.bc.sessionOpts.Scope, Cache: it.bc.name, Format: it.bc.format, Cookie: it.cookie}

	if client, err = it.bc.client.NextEntrySetPage(newCtx, request); err != nil {
		return err
	}

	// reset the data
	it.dataList = list.New()

	for {
		m, err = client.Recv()
		if err == io.EOF {
			// end of stream
			break
		} else if err != nil {
			return err
		}

		if first {
			// first entry will always be the cookie so store back in 'it.cookie' to be sent with next request
			it.cookie = m.Cookie
			if len(it.cookie) == 0 {
				it.exhausted = true
			}
			first = false
		} else {
			// no error so deserialize the key
			if key, err = decodePageKey(it.bc.keySerializer, m.Key); err != nil {
				return err
			}

			if value, err = it.bc.valueSerializer.Deserialize(m.Value); err != nil {
				return err
			}

			it.dataList.PushBack(Entry[K, *V]{Key: *key, Value: value})
		}
	}

	if first {
		it.exhausted = true
	}

	return nil
}

// valuePageIterator defines an iterator of type V which is used to return
// values from Values() function. This iterator pages data internally so that
// if this iterator is called on a large cache it does not end up returning
// every value at once and potentially causing memory pressure.
//
// You can keep calling .Next() until err returns coherence.ErrDone, which indicates no more entries to iterate.
// This is an internal type only.
type valuePageIterator[K comparable, V any] interface {
	// Next returns the next value and error, if error is ErrDone then this means
	// there are no more keys, otherwise it means an actual error.
	Next() (*V, error)
}

type streamedValueIterator[K comparable, V any] struct {
	entryIterator *streamedEntryIterator[K, V]
}

func newValuePageIterator[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) valuePageIterator[K, V] {
	internalIter := &streamedEntryIterator[K, V]{
		exhausted: false,
		dataList:  list.New(),
		ctx:       ctx,
		bc:        bc,
		cookie:    make([]byte, 0),
	}

	// use an streamedEntryIterator but only return the value
	iter := &streamedValueIterator[K, V]{entryIterator: internalIter}

	return iter
}

func (it *streamedValueIterator[K, V]) Next() (*V, error) {
	// call the entry iterator but only return the value
	entry, err := it.entryIterator.Next()

	if err != nil {
		return nil, err
	}
	return entry.Value, nil
}
