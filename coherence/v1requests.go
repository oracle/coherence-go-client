/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"fmt"
	pb1topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"os"
	"runtime"
	"time"
)

var (
	emptyByte = make([]byte, 0)
)

func (m *streamManagerV1) newInitRequest() *pb1.ProxyRequest {
	req := pb1.InitRequest{
		ClientUuid:               m.session.sessionID[:],
		Scope:                    m.session.sessOpts.Scope,
		Format:                   m.session.sessOpts.Format,
		ProtocolVersion:          protocolVersion,
		SupportedProtocolVersion: protocolVersion,
		Protocol:                 string(m.proxyProtocol),
		Identity:                 generateClientMemberIdentity(),
	}

	if m.continuous {
		req.ProtocolVersion = 2
	}

	pr := pb1.ProxyRequest{
		Id: m.session.NextRequestID(),
		Request: &pb1.ProxyRequest_Init{
			Init: &req,
		},
	}

	return &pr
}

func generateClientMemberIdentity() *pb1.ClientMemberIdentity {
	processID := fmt.Sprintf("PID=%d, OS=%v, Arch=%v", os.Getpid(), runtime.GOOS, runtime.GOARCH)
	hostname, _ := os.Hostname()
	clusterName := getEnvOrNil("COHERENCE_CLUSTER")
	rackName := getEnvOrNil("COHERENCE_RACK")
	siteName := getEnvOrNil("COHERENCE_SITE")

	return &pb1.ClientMemberIdentity{
		ProcessName: &processID,
		MachineName: &hostname,
		ClusterName: clusterName,
		RackName:    rackName,
		SiteName:    siteName,
	}
}

func getEnvOrNil(key string) *string {
	value := getStringValueFromEnvVarOrDefault(key, "")
	if value == "" {
		return nil
	}
	return &value
}

func (m *streamManagerV1) newEnsureCacheRequest(cache string) (*cacheRequest, error) {
	req := &pb1.EnsureCacheRequest{
		Cache: cache,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest("", pb1.NamedCacheRequestType_EnsureCache, anyReq)
}

func (m *streamManagerV1) newEnsureQueueRequest(queue string, queueType NamedQueueType) (*pb1.ProxyRequest, error) {
	req := &pb1.EnsureQueueRequest{
		Queue: queue,
		Type:  getQueueType(queueType),
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyQueueRequest(nil, pb1.NamedQueueRequestType_EnsureQueue, anyReq)
}

func (m *streamManagerV1) newEnsureTopicRequest(topicName string) (*pb1.ProxyRequest, error) {
	req := &pb1topics.EnsureTopicRequest{
		Topic: topicName,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyTopicsRequest("", pb1topics.TopicServiceRequestType_EnsureTopic, anyReq)
}

func (m *streamManagerV1) newEnsureTopicChannelRequest(topicName string, channelCount int32) (*pb1.ProxyRequest, error) {
	req := &pb1topics.EnsureChannelCountRequest{
		Topic:         &topicName,
		ChannelCount:  &channelCount,
		RequiredCount: channelCount,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyTopicsRequest("", pb1topics.TopicServiceRequestType_EnsureChannelCount, anyReq)
}

func (m *streamManagerV1) newPublishRequest(proxyID int32, publishChannel int32, values [][]byte) (*pb1.ProxyRequest, error) {
	req := &pb1topics.PublishRequest{
		Channel: publishChannel,
		Values:  values,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyPublisherRequest(proxyID, pb1topics.TopicServiceRequestType_Publish, anyReq)
}

func getQueueType(queueType NamedQueueType) pb1.NamedQueueType {
	if queueType == Queue {
		return pb1.NamedQueueType_Queue
	}
	if queueType == PagedQueue {
		return pb1.NamedQueueType_PagedQueue
	}
	return pb1.NamedQueueType_Deque
}

func (m *streamManagerV1) newGenericNamedCacheRequest(cache string, requestType pb1.NamedCacheRequestType) (*cacheRequest, error) {
	return m.newWrapperProxyRequest(cache, requestType, nil)
}

func (m *streamManagerV1) newGetRequest(cache string, key []byte) (*cacheRequest, error) {
	return m.newSingleValueBasedRequest(pb1.NamedCacheRequestType_Get, cache, key)
}

func (m *streamManagerV1) newRemoveRequest(cache string, key []byte) (*cacheRequest, error) {
	return m.newSingleValueBasedRequest(pb1.NamedCacheRequestType_Remove, cache, key)
}

func (m *streamManagerV1) newContainsKeyRequest(cache string, key []byte) (*cacheRequest, error) {
	return m.newSingleValueBasedRequest(pb1.NamedCacheRequestType_ContainsKey, cache, key)
}

func (m *streamManagerV1) newContainsValueRequest(cache string, value []byte) (*cacheRequest, error) {
	return m.newSingleValueBasedRequest(pb1.NamedCacheRequestType_ContainsValue, cache, value)
}

// newSingleValueBasedRequest creates a request where the message contains a single bytes value.
func (m *streamManagerV1) newSingleValueBasedRequest(reqType pb1.NamedCacheRequestType, cache string, key []byte) (*cacheRequest, error) {
	keyBytes := wrapperspb.Bytes(key)

	anyReq, err := anypb.New(keyBytes)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, reqType, anyReq)
}

func (m *streamManagerV1) newRemoveMappingRequest(cache string, key []byte, value []byte) (*cacheRequest, error) {
	return m.newKeyAndValueBasedRequest(pb1.NamedCacheRequestType_RemoveMapping, cache, key, value)
}

func (m *streamManagerV1) newReplaceRequest(cache string, key []byte, value []byte) (*cacheRequest, error) {
	return m.newKeyAndValueBasedRequest(pb1.NamedCacheRequestType_Replace, cache, key, value)
}

func (m *streamManagerV1) newContainsEntryRequest(cache string, key []byte, value []byte) (*cacheRequest, error) {
	return m.newKeyAndValueBasedRequest(pb1.NamedCacheRequestType_ContainsEntry, cache, key, value)
}

// newKeyAndValueBasedRequest creates a request where the message contains a BinaryKeyAndValue
func (m *streamManagerV1) newKeyAndValueBasedRequest(reqType pb1.NamedCacheRequestType, cache string, key []byte, value []byte) (*cacheRequest, error) {
	request := &pb1.BinaryKeyAndValue{
		Key:   key,
		Value: value,
	}

	anyReq, err := anypb.New(request)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, reqType, anyReq)
}

// newPageOfEntriesRequest creates a request for a page of entries using the given cookie
func (m *streamManagerV1) newPageOfEntriesRequest(cache string, cookie []byte) (*cacheRequest, error) {
	anyReq, err := anypb.New(wrapperspb.Bytes(cookie))
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_PageOfEntries, anyReq)
}

// newPageOfEntriesRequest creates a request for a page of keys using the given cookie
func (m *streamManagerV1) newPageOfKeysRequest(cache string, cookie []byte) (*cacheRequest, error) {
	anyReq, err := anypb.New(wrapperspb.Bytes(cookie))
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_PageOfKeys, anyReq)
}

func (m *streamManagerV1) newPutRequest(reqType pb1.NamedCacheRequestType, cache string, key []byte, value []byte, ttl time.Duration) (*cacheRequest, error) {
	millis := ttl.Milliseconds()
	putRequest := &pb1.PutRequest{
		Key:   key,
		Value: value,
		Ttl:   &millis,
	}

	anyReq, err := anypb.New(putRequest)
	if err != nil {
		return nil, err
	}

	return m.wrapCacheRequest(cache, reqType, anyReq, ttl)
}

func (m *streamManagerV1) newMapListenerRequest(cache string, subscribe bool, keyOrFilter *pb1.KeyOrFilter, filterID int64,
	lite bool, synchronous bool, priming bool, trigger []byte) (*cacheRequest, error) {
	mapListenerRequest := &pb1.MapListenerRequest{
		Subscribe:   subscribe,
		KeyOrFilter: keyOrFilter,
		FilterId:    filterID,
		Lite:        lite,
		Synchronous: synchronous,
		Priming:     priming,
		Trigger:     trigger,
	}

	anyReq, err := anypb.New(mapListenerRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_MapListener, anyReq)
}

func (m *streamManagerV1) newIndexRequest(cache string, add bool, binExtractor []byte, sorted *bool, binComparator []byte) (*cacheRequest, error) {
	indexRequest := &pb1.IndexRequest{
		Add:        add,
		Extractor:  binExtractor,
		Sorted:     sorted,
		Comparator: binComparator,
	}

	anyReq, err := anypb.New(indexRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_Index, anyReq)
}

func (m *streamManagerV1) newAggregateRequest(cache string, agent []byte, keysOrFilter *pb1.KeysOrFilter) (*cacheRequest, error) {
	aggregateRequest := &pb1.ExecuteRequest{
		Agent: agent,
		Keys:  keysOrFilter,
	}

	anyReq, err := anypb.New(aggregateRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_Aggregate, anyReq)
}

func (m *streamManagerV1) newPutAllRequest(cache string, entries []*pb1.BinaryKeyAndValue, ttl time.Duration) (*cacheRequest, error) {
	millis := ttl.Milliseconds()
	putAllRequest := &pb1.PutAllRequest{
		Entries: entries,
		Ttl:     &millis,
	}

	anyReq, err := anypb.New(putAllRequest)
	if err != nil {
		return nil, err
	}

	return m.wrapCacheRequest(cache, pb1.NamedCacheRequestType_PutAll, anyReq, ttl)
}

func (m *streamManagerV1) newGetAllRequest(cache string, keys [][]byte) (*cacheRequest, error) {
	getAllRequest := &pb1.CollectionOfBytesValues{
		Values: keys,
	}

	anyReq, err := anypb.New(getAllRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_GetAll, anyReq)
}

func (m *streamManagerV1) newInvokeRequest(cache string, agent []byte, keysOrFilter *pb1.KeysOrFilter) (*cacheRequest, error) {
	invokeRequest := &pb1.ExecuteRequest{
		Agent: agent,
		Keys:  keysOrFilter,
	}

	anyReq, err := anypb.New(invokeRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_Invoke, anyReq)
}

func (m *streamManagerV1) newEntrySetRequest(cache string, filter []byte, comparator []byte) (*cacheRequest, error) {
	entrySetRequest := &pb1.QueryRequest{
		Filter:     filter,
		Comparator: comparator,
	}

	anyReq, err := anypb.New(entrySetRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_QueryEntries, anyReq)
}

func (m *streamManagerV1) newValuesFilterRequest(cache string, filter []byte, comparator []byte) (*cacheRequest, error) {
	entrySetRequest := &pb1.QueryRequest{
		Filter:     filter,
		Comparator: comparator,
	}

	anyReq, err := anypb.New(entrySetRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_QueryValues, anyReq)
}

func (m *streamManagerV1) newKeySetRequest(cache string, filter []byte) (*cacheRequest, error) {
	entrySetRequest := &pb1.QueryRequest{
		Filter: filter,
	}

	anyReq, err := anypb.New(entrySetRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_QueryKeys, anyReq)
}

func (m *streamManagerV1) newReplaceMappingRequest(cache string, key []byte, prevValue []byte, newValue []byte) (*cacheRequest, error) {
	replaceMappingRequest := &pb1.ReplaceMappingRequest{
		Key:           key,
		PreviousValue: prevValue,
		NewValue:      newValue,
	}

	anyReq, err := anypb.New(replaceMappingRequest)
	if err != nil {
		return nil, err
	}

	return m.newWrapperProxyRequest(cache, pb1.NamedCacheRequestType_ReplaceMapping, anyReq)
}

func (m *streamManagerV1) newProxyRequest(message *anypb.Any) *pb1.ProxyRequest {
	req := &pb1.ProxyRequest{}
	m.initProxyRequest(req, message)
	return req
}

func (m *streamManagerV1) initProxyRequest(req *pb1.ProxyRequest, message *anypb.Any) {
	req.Id = m.session.NextRequestID()
	req.Request = &pb1.ProxyRequest_Message{Message: message}
}

// Retain the cache ID captured when building the request. Looking it up
// by name on reply can select a replacement handle. Unpacking the request
// again would copy potentially large keys and values.
type cacheRequest struct {
	pb1.ProxyRequest
	mutation *mutationDispatch
	cacheID  int32
}

func (m *streamManagerV1) newCacheRequest(cacheID *int32, reqType pb1.NamedCacheRequestType, message *anypb.Any) (*cacheRequest, error) {
	req := &pb1.NamedCacheRequest{Type: reqType, CacheId: cacheID, Message: message}
	envelope, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	call := &cacheRequest{cacheID: req.GetCacheId(), mutation: cacheMutation(reqType)}
	m.initProxyRequest(&call.ProxyRequest, envelope)
	return call, nil
}

func newNamedQueueRequest(queueID *int32, reqType pb1.NamedQueueRequestType, message *anypb.Any) (*anypb.Any, error) {
	req := &pb1.NamedQueueRequest{
		Type:    reqType,
		QueueId: queueID,
		Message: message,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return anyReq, nil
}

func (m *streamManagerV1) newWrapperProxyRequest(cache string, requestType pb1.NamedCacheRequestType, message *anypb.Any) (*cacheRequest, error) {
	return m.wrapCacheRequest(cache, requestType, message, 0)
}

func (m *streamManagerV1) wrapCacheRequest(cache string, requestType pb1.NamedCacheRequestType, message *anypb.Any, ttl time.Duration) (*cacheRequest, error) {
	var cacheID *int32

	// Keep lookup and request ID allocation in the same generation.
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	// Serialization may have crossed a reconnect. Check the actual stream
	// under the same lock as ID allocation. submitRequest fences this ID
	// if the stream changes again before dispatch.
	if ttl != 0 {
		if err := m.eventStream.info.checkExpiry(requestType); err != nil {
			return nil, err
		}
	}
	// validate the cache ID if it is not an ensure cache request
	if cache != "" {
		if m.view != nil {
			cacheID = &m.view.cacheID
		} else {
			cacheID = m.session.getCacheID(cache)
		}
		if cacheID == nil {
			return nil, getCacheIDMessage(cache)
		}
	}

	return m.newCacheRequest(cacheID, requestType, message)
}

func (m *streamManagerV1) newWrapperProxyQueueRequest(queueID *int32, requestType pb1.NamedQueueRequestType, message *anypb.Any) (*pb1.ProxyRequest, error) {
	ncRequest, err := newNamedQueueRequest(queueID, requestType, message)

	if err != nil {
		return nil, err
	}

	return m.newProxyRequest(ncRequest), nil
}
