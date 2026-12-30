/*
 * Copyright (c) 2022, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	pb1topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	"github.com/oracle/coherence-go-client/v2/proto/v1"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"io"
	"log"
	"strings"
	"sync"
	"time"
)

// V1ProxyProtocol defines the types of proxy protocols such as "CacheService" or "QueueService".
type V1ProxyProtocol string

type logLevel int

var (
	ERROR   logLevel = 1
	WARNING logLevel = 2
	INFO    logLevel = 3 // Default
	DEBUG   logLevel = 4
	ALL     logLevel = 5 // all messages

	// current log level
	logLevelMutex   sync.RWMutex
	currentLogLevel int
)

const (
	protocolVersion                           = 1
	cacheServiceProtocol      V1ProxyProtocol = "CacheService"
	queueServiceProtocol      V1ProxyProtocol = "QueueService"
	topicServiceProtocol      V1ProxyProtocol = "TopicService"
	errorFormat                               = "error: %v"
	namedCacheResponseTypeURL                 = "type.googleapis.com/coherence.cache.v1.NamedCacheResponse"
	namedQueueResponseTypeURL                 = "type.googleapis.com/coherence.concurrent.queue.v1.NamedQueueResponse"
	namedTopicResponseTypeURL                 = "type.googleapis.com/coherence.topic.v1.TopicServiceResponse"
)

// responseMessages is a response received by a waiting client.
type responseMessage struct {
	message            *anypb.Any
	namedCacheResponse *pb1.NamedCacheResponse
	namedQueueResponse *pb1.NamedQueueResponse
	namedTopicResponse *pb1topics.TopicServiceResponse
	complete           bool
	err                *string
}

func (rm responseMessage) String() string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("responseMessage{complete=%v, err=%v", rm.complete, rm.err))

	if rm.namedCacheResponse != nil {
		sb.WriteString(fmt.Sprintf(", cacheId=%v", rm.namedCacheResponse.CacheId))
	} else if rm.namedTopicResponse != nil {
		sb.WriteString(fmt.Sprintf(", proxyID=%v", rm.namedTopicResponse.ProxyId))
	} else if rm.namedQueueResponse != nil {
		sb.WriteString(fmt.Sprintf(", queueId=%v", rm.namedQueueResponse.QueueId))
	}

	sb.WriteString("}")
	return sb.String()
}

// proxyRequestChannel holds response messages channel.
type proxyRequestChannel struct {
	messaging *messagingRequest
	done      chan struct{}
	stream    *eventStreamV1
	ack       chan error
	ch        chan responseMessage
	sendErr   chan error
}

// streamManagerV1 holds the data for a gRPC V1 connection.
type streamManagerV1 struct {
	// Queue IDs have stream scope. Both fields are guarded by session.clientMutex.
	queueNames            map[int32]string
	queueCalls            int
	writer                requestGate
	messagingBytes        int
	view                  *viewObserver
	session               *Session
	mutex                 sync.RWMutex
	eventStream           *eventStreamV1
	fence                 int64
	proxyProtocol         V1ProxyProtocol
	requests              map[int64]proxyRequestChannel
	serverVersion         string
	serverProtocolVersion int32
	continuous            bool // one-shot CacheService protocol 2 operation
	serverProxyMemberID   int32
}

type eventStreamV1 struct {
	info   CacheServiceInfo
	writer requestGate
	listenerStream
	grpcStream v1.ProxyService_SubChannelClient
	cancel     func()
}

func newStreamManagerV1(session *Session, protocol V1ProxyProtocol) (*streamManagerV1, error) {
	ctx, cancel := session.ensureContext(context.Background())
	if cancel != nil {
		defer cancel()
	}
	return openStreamManager(ctx, session, protocol)
}

func openStreamManager(ctx context.Context, session *Session, protocol V1ProxyProtocol) (*streamManagerV1, error) {
	manager := &streamManagerV1{
		session:       session,
		proxyProtocol: protocol,
		requests:      make(map[int64]proxyRequestChannel),
	}
	if err := manager.openStream(ctx); err != nil {
		return nil, err
	}
	return manager, nil
}

// Only the handshake belongs to the caller's context. An established
// stream must survive cancellation of the original NewSession call.
func (m *streamManagerV1) openStream(ctx context.Context) error {
	streamCtx, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(ctx, cancel)
	client, err := pb1.NewProxyServiceClient(m.session.conn).SubChannel(streamCtx)
	var init *pb1.InitResponse
	if err == nil {
		init, err = m.initialize(client)
	}
	if !stop() || ctx.Err() != nil {
		cancel()
		return context.Cause(ctx)
	}
	if err != nil {
		cancel()
		return err
	}

	stream := &eventStreamV1{grpcStream: client, cancel: cancel, listenerStream: newListenerStream()}
	if m.proxyProtocol == cacheServiceProtocol && !m.continuous {
		stream.info = m.session.sessOpts.cacheInfo(init)
	}
	m.mutex.Lock()
	old := m.eventStream
	if old == nil {
		m.setServerInfo(init)
	} else {
		old.cancel()
		// Requests built with an old cache ID cannot cross generations.
		m.fence = m.session.NextRequestID()
		m.session.cacheIDMap.Clear()
	}
	m.eventStream = stream
	m.mutex.Unlock()
	m.session.debugConnection("%s", getInitDescription(init))
	go m.receive(stream)
	return nil
}

func (m *streamManagerV1) initialize(stream pb1.ProxyService_SubChannelClient) (*pb1.InitResponse, error) {
	request := m.newInitRequest()
	m.session.debugConnection("initRequest: %v", request)
	// Send can return EOF before Recv supplies the actual gRPC status.
	if err := stream.Send(request); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	response, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	if (m.continuous || m.proxyProtocol != cacheServiceProtocol) && response.GetId() != request.Id {
		return nil, errors.New("unexpected service Init response ID")
	}
	if failure := response.GetError(); failure != nil {
		return nil, fmt.Errorf("proxy initialization failed: %s", failure.Message)
	}
	init := response.GetInit()
	if m.continuous && init.GetProtocolVersion() == protocolVersion {
		return nil, ErrContinuousAggregationUnsupported
	}
	if init == nil || init.GetProtocolVersion() != request.GetInit().GetProtocolVersion() {
		return nil, errors.New("did not receive a supported InitResponse")
	}
	return init, nil
}

func (m *streamManagerV1) receive(stream *eventStreamV1) {
	if m.proxyProtocol == queueServiceProtocol || m.proxyProtocol == topicServiceProtocol {
		defer m.retireMessaging()
	}
	defer close(stream.done)
	defer stream.cancel()
	if m.view != nil {
		defer func() { m.view.lost(stream.err) }()
	}
	for {
		response, err := stream.grpcStream.Recv()
		if err != nil {
			stream.err = err
			if !errors.Is(err, io.EOF) && status.Code(err) != codes.Canceled {
				logMessage(WARNING, "event stream recv failed: %s", err)
			}
			return
		}
		if h := response.GetHeartbeat(); h != nil {
			m.session.debugConnection("received heartbeat: %v", h)
			continue
		}
		resp := responseMessage{complete: response.GetComplete() != nil, message: response.GetMessage()}
		if failure := response.GetError(); failure != nil {
			resp.err = &failure.Message
		}
		m.processResponseMessage(response.GetId(), &resp)
	}
}

func (m *streamManagerV1) processResponseMessage(id int64, resp *responseMessage) {
	if resp.message != nil {
		// Use TypeUrl to determine the message type and unmarshal accordingly
		switch resp.message.TypeUrl {
		case namedCacheResponseTypeURL:
			var namedCacheResponse pb1.NamedCacheResponse
			if err := resp.message.UnmarshalTo(&namedCacheResponse); err != nil {
				m.rejectMalformedResponse(id, getUnmarshallError("namedCacheResponse", err))
				return
			}
			resp.namedCacheResponse = &namedCacheResponse
		case namedQueueResponseTypeURL:
			var namedQueueResponse pb1.NamedQueueResponse
			if err := resp.message.UnmarshalTo(&namedQueueResponse); err != nil {
				m.rejectMalformedResponse(id, getUnmarshallError("namedQueueResponse", err))
				return
			}
			resp.namedQueueResponse = &namedQueueResponse
		case namedTopicResponseTypeURL:
			var namedTopicResponse pb1topics.TopicServiceResponse
			if err := resp.message.UnmarshalTo(&namedTopicResponse); err != nil {
				m.rejectMalformedResponse(id, getUnmarshallError("namedTopicResponse", err))
				return
			}
			resp.namedTopicResponse = &namedTopicResponse

		default:
			m.rejectMalformedResponse(id, fmt.Errorf("unknown message type: %v", resp.message.TypeUrl))
			return
		}
	}

	m.processResponse(id, resp)
}

// A malformed row followed by Complete must never publish a partial query.
func (m *streamManagerV1) rejectMalformedResponse(id int64, err error) {
	logMessage(WARNING, "%v", err)
	if m.view != nil {
		m.view.lost(err)
		return
	}
	m.mutex.RLock()
	route := m.requests[id]
	m.mutex.RUnlock()
	if route.ch != nil || route.ack != nil || route.messaging != nil {
		message := err.Error()
		m.processResponse(id, &responseMessage{err: &message})
	}
}

// logMessage logs a message only if the level <= currentLogLevel
func logMessage(level logLevel, format string, args ...any) {
	logLevelMutex.RLock()
	defer logLevelMutex.RUnlock()

	if int(level) <= currentLogLevel {
		log.Println(getLogMessage(level, format, args...))
	}
}

func getLogMessage(level logLevel, format string, args ...any) string {
	return fmt.Sprintf("%v ", level) + fmt.Sprintf(format, args...)
}

func (l logLevel) String() string {
	switch l {
	case ERROR:
		return "ERROR"
	case WARNING:
		return "WARNING"
	case INFO:
		return "INFO"
	case DEBUG:
		return "DEBUG"
	case ALL:
		return "ALL"
	default:
		return fmt.Sprintf("logLevel(%d)", int(l))
	}
}

func (m *streamManagerV1) setServerInfo(r *pb1.InitResponse) {
	m.serverVersion = r.GetVersion()
	m.serverProtocolVersion = r.GetProtocolVersion()
	m.serverProxyMemberID = r.GetProxyMemberId()
}

func (m *streamManagerV1) String() string {
	return fmt.Sprintf("Coherence version: %s, serverProtocolVersion: %d, proxyMemberId: %d", m.serverVersion, m.serverProtocolVersion, m.serverProxyMemberID)
}

func (m *streamManagerV1) processResponse(reqID int64, resp *responseMessage) {
	// This short-lived stream has its own cache IDs and no listeners.
	// It must not dispatch lifecycle events into the ordinary cache session.
	if reqID == 0 && m.continuous {
		return
	}
	if reqID == 0 && resp.namedCacheResponse != nil && m.proxyProtocol == cacheServiceProtocol {
		if m.view != nil {
			m.view.receive(resp.namedCacheResponse)
			return
		}
		// this is a map event or cache lifecycle event for named cache so dispatch it
		m.session.debugConnection("Event, CacheId: %v, Type %v", resp.namedCacheResponse.CacheId, resp.namedCacheResponse.Type)

		// for a map event we must get the cache name and then looking the base client, so
		// we can send the event to the right place
		cacheID := resp.namedCacheResponse.CacheId
		if cacheID == 0 {
			logMessage(WARNING, "received an event %v with cacheID = 0", resp.namedCacheResponse.Type)
			return
		}

		cacheName := m.session.getCacheNameFromCacheID(cacheID)
		if cacheName == nil {
			logMessage(WARNING, "unable to find cache name from cache id %v it may have been released or destroyed", cacheID)
			return
		}

		if resp.namedCacheResponse.Type == pb1.ResponseType_Destroyed {
			m.session.cacheDestroyed(*cacheName, cacheID)
			return
		}

		// Both handles can share a v1 cache ID. Invalidate the sibling
		// before the first handle can deliver a reentrant user callback.
		cache := m.session.getNamedCacheClient(*cacheName)
		namedMap := m.session.getNamedMapClient(*cacheName)
		kind := resp.namedCacheResponse.Type
		var event *pb1.MapEventMessage
		if kind == pb1.ResponseType_MapEvent {
			var err error
			event, err = unwrapMapEvent(resp.namedCacheResponse)
			if err != nil {
				logMessage(WARNING, "unable to unwrap MapEvent: %v", err)
				// A corrupt envelope is a gap. Restore subscriptions before
				// permitting local reads again.
				m.session.cacheRecovery.disconnect()
				return
			}
		}
		if cache != nil {
			if target, ok := namedMap.(nearInvalidator); ok && target.usesInvalidation() {
				switch kind {
				case pb1.ResponseType_MapEvent:
					target.invalidateNear([][]byte{event.Key})
				case pb1.ResponseType_Truncated:
					target.invalidateNear(nil)
				}
			}
		}
		for _, client := range []any{cache, namedMap} {
			if submitter, ok := client.(EventSubmitter); ok {
				switch kind {
				case pb1.ResponseType_Truncated:
					submitter.generateMapLifecycleEvent(client, Truncated)
				case pb1.ResponseType_MapEvent:
					submitter.generateMapEvent(client, event)
				}
			}
		}
		return
	}

	// process queue event
	if reqID == 0 && resp.namedQueueResponse != nil {
		m.queueEvent(resp.namedQueueResponse)
		return
	}

	// process topic event
	if reqID == 0 && resp.namedTopicResponse != nil {
		processTopicEvent(m, resp)
		return
	}

	m.session.debugConnection("id: %v Response: %v", reqID, resp)

	// received a named cache or queue response, so write the response to the channel for the originating request
	m.mutex.Lock()
	e, ok := m.requests[reqID]
	if e.messaging != nil {
		m.dispatchMessaging(reqID, e.messaging, resp)
		m.mutex.Unlock()
		return
	}
	if e.ch != nil {
		m.mutex.Unlock()
		// Cancellation can race delivery. The waiter retires its own
		// route, never the response channel or the whole subchannel.
		select {
		case e.ch <- *resp:
		case <-e.done:
		}
		return
	}
	defer m.mutex.Unlock()

	if !ok {
		m.session.debugConnection("discarding late response for request %v", reqID)
		return
	}
	// Intermediate messages do not acknowledge a request.
	if e.ack != nil && (resp.err != nil || resp.complete) {
		delete(m.requests, reqID)
		var err error
		if resp.err != nil {
			err = errors.New(*resp.err)
		}
		e.ack <- err
	}
}

// processTopicEvent processes a topic event.
func processTopicEvent(m *streamManagerV1, resp *responseMessage) {
	// Resolve the proxy ID and handle together so a late event cannot
	// accidentally target a replacement with the same name.
	m.session.clientMutex.RLock()
	if m != m.session.v1StreamManagerTopics {
		m.session.clientMutex.RUnlock()
		return
	}
	topicName := m.session.topicIDMap.KeyFromValue(resp.namedTopicResponse.ProxyId)
	if topicName != nil {
		client := m.session.topics[*topicName]
		m.session.clientMutex.RUnlock()
		submitter, ok := client.(TopicEventSubmitter)
		if !ok || resp.namedTopicResponse.Type != pb1topics.ResponseType_Event {
			return
		}
		event := &pb1topics.NamedTopicEvent{}
		if err := resp.namedTopicResponse.Message.UnmarshalTo(event); err != nil {
			m.session.debugConnection("cannot unmarshal topic event for %v: %v", *topicName, err)
		} else if event.Type == pb1topics.TopicEventType_TopicDestroyed {
			submitter.generateTopicLifecycleEvent(client, TopicDestroyed)
		}
		return
	}

	// search for publisher ID via ProxyID
	publisherID := m.session.publisherIDMap.KeyFromValue(resp.namedTopicResponse.ProxyId)
	if publisherID != nil {
		client := m.session.publishers[*publisherID]
		m.session.clientMutex.RUnlock()
		processPublisherEvent(m, resp, publisherID, client)
		return
	}

	// search for subscriber ID for ProxyID
	subscriberID := m.session.subscriberIDMap.KeyFromValue(resp.namedTopicResponse.ProxyId)
	if subscriberID != nil {
		client := m.session.subscribers[*subscriberID]
		m.session.clientMutex.RUnlock()
		processSubscriberEvent(m, resp, subscriberID, client)
		return
	}

	m.session.clientMutex.RUnlock()
	m.session.debugConnection("cannot find topic, subscriber or publisher for message ID %v and type %v",
		resp.namedTopicResponse.ProxyId, resp.namedTopicResponse.Type)
}

func processPublisherEvent(m *streamManagerV1, resp *responseMessage, publisherID *int64, client any) {
	m.session.debugConnection("Received message type %v for publisher id %v", resp.namedTopicResponse.Type, *publisherID)
	submitter, ok := client.(PublisherEventSubmitter)
	if !ok || resp.namedTopicResponse.Type != pb1topics.ResponseType_Event {
		return
	}
	var eventType = &pb1topics.PublisherEvent{}
	if err := resp.namedTopicResponse.Message.UnmarshalTo(eventType); err != nil {
		err = getUnmarshallError("processPublisherEvent response", err)
		m.session.debugConnection("cannot unmarshal topic event for publisher %v: %v", *publisherID, err)
		return
	}
	switch eventType.Type {
	case pb1topics.PublisherEventType_PublisherDestroyed:
		submitter.generatePublisherLifecycleEvent(client, PublisherDestroyed)
	case pb1topics.PublisherEventType_PublisherConnected:
		submitter.generatePublisherLifecycleEvent(client, PublisherConnected)
	case pb1topics.PublisherEventType_PublisherDisconnected:
		submitter.generatePublisherLifecycleEvent(client, PublisherDisconnected)
	case pb1topics.PublisherEventType_PublisherChannelsFreed:
		submitter.generatePublisherLifecycleEvent(client, PublisherChannelsFreed)
	}
}

func processSubscriberEvent(m *streamManagerV1, resp *responseMessage, subscriberID *int64, client any) {
	m.session.debugConnection("Received message type %v for subscriber id %v", resp.namedTopicResponse.Type, *subscriberID)
	submitter, ok := client.(SubscriberEventSubmitter)
	if !ok || resp.namedTopicResponse.Type != pb1topics.ResponseType_Event {
		return
	}
	var eventType = &pb1topics.SubscriberEvent{}
	if err := resp.namedTopicResponse.Message.UnmarshalTo(eventType); err != nil {
		err = getUnmarshallError("processSubscriberEvent response", err)
		m.session.debugConnection("cannot unmarshal topic event for subscriber %v: %v", *subscriberID, err)
		return
	}
	switch eventType.Type {
	case pb1topics.SubscriberEventType_SubscriberChannelAllocation:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberChannelAllocation)
	case pb1topics.SubscriberEventType_SubscriberChannelHead:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberChannelHead)
	case pb1topics.SubscriberEventType_SubscriberChannelPopulated:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberChannelPopulated)
	case pb1topics.SubscriberEventType_SubscriberChannelsLost:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberChannelsLost)
	case pb1topics.SubscriberEventType_SubscriberDestroyed:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberDestroyed)
	case pb1topics.SubscriberEventType_SubscriberDisconnected:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberDisconnected)
	case pb1topics.SubscriberEventType_SubscriberGroupDestroyed:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberGroupDestroyed)
	case pb1topics.SubscriberEventType_SubscriberUnsubscribed:
		submitter.generateSubscriberLifecycleEvent(client, SubscriberUnsubscribed)
	}
}

// ensureCache issues the ensure cache request. This must be done before any requests to access caches can be issued.
func (m *streamManagerV1) ensureCache(ctx context.Context, cache string) (*int32, error) {
	req, err := m.newEnsureCacheRequest(cache)
	if err != nil {
		return nil, err
	}
	response, err := m.cacheResponse(ctx, req, pb1.NamedCacheRequestType_EnsureCache)
	if err != nil {
		return nil, err
	}
	id := response.CacheId
	m.session.cacheIDMap.Add(cache, id)
	return &id, nil
}

// truncateCache issues a truncate cache request.
func (m *streamManagerV1) truncateCache(ctx context.Context, cache string) error {
	return m.genericCacheRequest(ctx, pb1.NamedCacheRequestType_Truncate, cache)
}

// clearCache issues a clear cache request.
func (m *streamManagerV1) clearCache(ctx context.Context, cache string) error {
	return m.genericCacheRequest(ctx, pb1.NamedCacheRequestType_Clear, cache)
}

// genericCacheRequest issues a generic request that is further defined by the reqType.
func (m *streamManagerV1) genericCacheRequest(ctx context.Context, reqType pb1.NamedCacheRequestType, cache string) error {
	req, err := m.newGenericNamedCacheRequest(cache, reqType)
	if err != nil {
		return err
	}
	_, err = m.cacheResponse(ctx, req, reqType)
	return err
}

// size returns the size of a cache
func (m *streamManagerV1) size(ctx context.Context, cache string) (int32, error) {
	req, err := m.newGenericNamedCacheRequest(cache, pb1.NamedCacheRequestType_Size)
	if err != nil {
		return 0, err
	}

	result, err := m.cacheValue(ctx, req, pb1.NamedCacheRequestType_Size)
	if err != nil {
		return 0, err
	}
	var size wrapperspb.Int32Value
	if err = result.UnmarshalTo(&size); err != nil {
		return 0, getUnmarshallError("sizeResponse", err)
	}
	return size.Value, nil
}

func (m *streamManagerV1) isEmpty(ctx context.Context, cache string) (bool, error) {
	return m.genericBoolValue(ctx, pb1.NamedCacheRequestType_IsEmpty, cache)
}

func (m *streamManagerV1) isReady(ctx context.Context, cache string) (bool, error) {
	return m.genericBoolValue(ctx, pb1.NamedCacheRequestType_IsReady, cache)
}

// genericBoolValue returns a boolean value based upon a request type.
func (m *streamManagerV1) genericBoolValue(ctx context.Context, reqType pb1.NamedCacheRequestType, cache string) (bool, error) {
	req, err := m.newGenericNamedCacheRequest(cache, reqType)
	if err != nil {
		return false, err
	}

	return m.boolRequest(ctx, reqType, req)
}

// get issues a get request for a given key and returns the bytes value which could be nil.
func (m *streamManagerV1) get(ctx context.Context, cache string, key []byte) (*[]byte, error) {
	req, err := m.newGetRequest(cache, key)
	if err != nil {
		return nil, err
	}

	result, err := m.cacheValue(ctx, req, pb1.NamedCacheRequestType_Get)
	if err != nil {
		return nil, err
	}
	var message = &pb1.OptionalValue{}
	if err = result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("getResponse", err)
		return nil, err
	}
	// set the return value based upon the optional
	if message.Present {
		return &message.Value, nil
	}
	// no value present, return nil
	return nil, nil
}

// sendListener registers a response route before sending the request.
func (m *streamManagerV1) sendListener(ctx context.Context, cache string, subscribe bool, keyOrFilter *pb1.KeyOrFilter,
	lite, synchronous, priming bool, filterID int64) (*pendingAck, error) {
	req, err := m.newMapListenerRequest(cache, subscribe, keyOrFilter, filterID, lite, synchronous, priming, nil)
	if err != nil {
		return nil, err
	}

	return m.sendForAck(ctx, req, pb1.NamedCacheRequestType_MapListener)
}

func (m *streamManagerV1) replaceMapping(ctx context.Context, cache string, key []byte, prevValue []byte, newValue []byte) (bool, error) {
	req, err := m.newReplaceMappingRequest(cache, key, prevValue, newValue)
	if err != nil {
		return false, err
	}

	return m.boolRequest(ctx, pb1.NamedCacheRequestType_ReplaceMapping, req)
}

// remove issues a get request for a given key and returns the bytes value which could be nil.
func (m *streamManagerV1) remove(ctx context.Context, cache string, key []byte) (*[]byte, error) {
	req, err := m.newRemoveRequest(cache, key)
	if err != nil {
		return nil, err
	}

	return m.genericRequest(ctx, req, pb1.NamedCacheRequestType_Remove)
}

func (m *streamManagerV1) genericRequest(ctx context.Context, req *cacheRequest, namedCacheReqType pb1.NamedCacheRequestType) (*[]byte, error) {
	result, err := m.cacheValue(ctx, req, namedCacheReqType)
	if err != nil {
		return nil, err
	}
	return unwrapBytes(result)
}

func (m *streamManagerV1) aggregate(ctx context.Context, cache string, agent []byte, keyOrFilter *pb1.KeysOrFilter) (*[]byte, error) {
	req, err := m.newAggregateRequest(cache, agent, keyOrFilter)
	if err != nil {
		return nil, err
	}

	return m.genericRequest(ctx, req, pb1.NamedCacheRequestType_Aggregate)
}

func (m *streamManagerV1) replace(ctx context.Context, cache string, key []byte, value []byte) (*[]byte, error) {
	req, err := m.newReplaceRequest(cache, key, value)
	if err != nil {
		return nil, err
	}

	return m.genericRequest(ctx, req, pb1.NamedCacheRequestType_Replace)
}

func (m *streamManagerV1) removeMapping(ctx context.Context, cache string, key []byte, value []byte) (bool, error) {
	req, err := m.newRemoveMappingRequest(cache, key, value)
	if err != nil {
		return false, err
	}

	return m.boolRequest(ctx, pb1.NamedCacheRequestType_RemoveMapping, req)
}

func (m *streamManagerV1) containsValue(ctx context.Context, cache string, value []byte) (bool, error) {
	req, err := m.newContainsValueRequest(cache, value)
	if err != nil {
		return false, err
	}
	return m.boolRequest(ctx, pb1.NamedCacheRequestType_ContainsValue, req)
}

func (m *streamManagerV1) containsEntry(ctx context.Context, cache string, key []byte, value []byte) (bool, error) {
	req, err := m.newContainsEntryRequest(cache, key, value)
	if err != nil {
		return false, err
	}
	return m.boolRequest(ctx, pb1.NamedCacheRequestType_ContainsEntry, req)
}

// containsKey issues a containsKey request for a given key and returns a bool indicating if the key exists.
func (m *streamManagerV1) containsKey(ctx context.Context, cache string, key []byte) (bool, error) {
	req, err := m.newContainsKeyRequest(cache, key)
	if err != nil {
		return false, err
	}

	return m.boolRequest(ctx, pb1.NamedCacheRequestType_ContainsKey, req)
}

// boolRequest decodes a completed boolean operation.
func (m *streamManagerV1) boolRequest(ctx context.Context, reqType pb1.NamedCacheRequestType, req *cacheRequest) (bool, error) {
	result, err := m.cacheValue(ctx, req, reqType)
	if err != nil {
		return false, err
	}
	return unwrapBool(result)
}

func (m *streamManagerV1) put(ctx context.Context, cache string, key []byte, value []byte, ttl time.Duration) (*[]byte, error) {
	return m.putGenericRequest(ctx, pb1.NamedCacheRequestType_Put, cache, key, value, ttl)
}

func (m *streamManagerV1) putAll(ctx context.Context, cache string, entries []*pb1.BinaryKeyAndValue, ttl time.Duration) error {
	req, err := m.newPutAllRequest(cache, entries, ttl)
	if err != nil {
		return err
	}

	_, err = m.cacheResponse(ctx, req, pb1.NamedCacheRequestType_PutAll)
	return err
}

func (m *streamManagerV1) addIndex(ctx context.Context, cache string, binExtractor []byte, sorted *bool, binComparator []byte) error {
	return m.index(ctx, cache, true, binExtractor, sorted, binComparator)
}

func (m *streamManagerV1) removeIndex(ctx context.Context, cache string, binExtractor []byte) error {
	return m.index(ctx, cache, false, binExtractor, nil, emptyByte)
}

func (m *streamManagerV1) index(ctx context.Context, cache string, add bool, binExtractor []byte, sorted *bool, binComparator []byte) error {
	req, err := m.newIndexRequest(cache, add, binExtractor, sorted, binComparator)
	if err != nil {
		return err
	}

	_, err = m.cacheResponse(ctx, req, pb1.NamedCacheRequestType_Index)
	return err
}

func (m *streamManagerV1) putIfAbsent(ctx context.Context, cache string, key []byte, value []byte, ttl time.Duration) (*[]byte, error) {
	return m.putGenericRequest(ctx, pb1.NamedCacheRequestType_PutIfAbsent, cache, key, value, ttl)
}

// putGenericRequest created a generic put requests, used by put and putIfAbsent.
func (m *streamManagerV1) putGenericRequest(ctx context.Context, reqType pb1.NamedCacheRequestType, cache string, key []byte, value []byte, ttl time.Duration) (*[]byte, error) {
	req, err := m.newPutRequest(reqType, cache, key, value, ttl)
	if err != nil {
		return nil, err
	}

	return m.genericRequest(ctx, req, reqType)
}

// BinaryKeyAndValue is an internal type exported only for serialization.
type BinaryKeyAndValue struct {
	Key    []byte
	Value  []byte
	Err    error
	Cookie []byte
}

// BinaryKey is an internal type exported only for serialization.
type BinaryKey struct {
	Key    []byte
	Err    error
	Cookie []byte
}

// BinaryValue is an internal type exported only for serialization.
type BinaryValue struct {
	Value  []byte
	Err    error
	Cookie []byte
}

func (m *streamManagerV1) getAll(ctx context.Context, cache string, keys [][]byte) (<-chan BinaryKeyAndValue, error) {
	req, err := m.newGetAllRequest(cache, keys)
	if err != nil {
		return nil, err
	}

	return m.binaryRows(ctx, req, pb1.NamedCacheRequestType_GetAll), nil
}

func (m *streamManagerV1) invoke(ctx context.Context, cache string, agent []byte, keyOrFilter *pb1.KeysOrFilter) (<-chan BinaryKeyAndValue, error) {
	req, err := m.newInvokeRequest(cache, agent, keyOrFilter)
	if err != nil {
		return nil, err
	}

	return m.binaryRows(ctx, req, pb1.NamedCacheRequestType_Invoke), nil
}

// binaryRows adapts the normal response route for the integration helpers.
func (m *streamManagerV1) binaryRows(ctx context.Context, req *cacheRequest, kind pb1.NamedCacheRequestType) <-chan BinaryKeyAndValue {
	out := make(chan BinaryKeyAndValue, 1)
	ctx, cancel := m.session.ensureContext(ctx)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		err := m.streamEntries(ctx, req, kind, func(k, v []byte) error {
			select {
			case out <- BinaryKeyAndValue{Key: k, Value: v}:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
		if err != nil {
			sendQueryError(ctx, out, err, func(e error) BinaryKeyAndValue { return BinaryKeyAndValue{Err: e} })
		}
	}()
	return out
}

// addLifecycleListener adds the specified [MapLifecycleListener].
func (bc *baseClient[K, V]) addLifecycleListener(listener MapLifecycleListener[K, V]) {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	for _, e := range bc.lifecycleListenersV1 {
		if *e == listener {
			return
		}
	}
	bc.lifecycleListenersV1 = append(bc.lifecycleListenersV1, &listener)
}

// removeLifecycleListener removes the specified [MapLifecycleListener].
func (bc *baseClient[K, V]) removeLifecycleListener(listener MapLifecycleListener[K, V]) {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	idx := -1
	listeners := bc.lifecycleListenersV1
	for i, c := range listeners {
		if *c == listener {
			idx = i
			break
		}
	}
	if idx != -1 {
		result := append(listeners[:idx], listeners[idx+1:]...)
		bc.lifecycleListenersV1 = result
	}
}

func unwrapBool(result *anypb.Any) (bool, error) {
	var message = &wrapperspb.BoolValue{}
	if err := result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("unwrapBool", err)
		return false, err
	}

	return message.Value, nil
}

func unwrapBytes(result *anypb.Any) (*[]byte, error) {
	var message = &wrapperspb.BytesValue{}

	if err := result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("unwrapBytes", err)
		return nil, err
	}

	return &message.Value, nil
}

func unwrapMapEvent(result *pb1.NamedCacheResponse) (*pb1.MapEventMessage, error) {
	var message = &pb1.MapEventMessage{}
	if result.GetMessage() == nil {
		return nil, fmt.Errorf("missing map event")
	}

	if err := result.Message.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("unwrapMapEvent", err)
		return nil, err
	}

	return message, nil
}

func unwrapBinaryKeyAndValue(result *anypb.Any) (*[]byte, *[]byte, error) {
	var message = &pb1.BinaryKeyAndValue{}
	if err := result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("unwrapBinaryKeyAndValue", err)
		return nil, nil, err
	}

	return &message.Key, &message.Value, nil
}

func getInitDescription(r *pb1.InitResponse) string {
	return fmt.Sprintf("initResponse{version=%s, protocolVersion=%d, proxyMemberId=%d}",
		r.GetVersion(), r.GetProtocolVersion(), r.GetProxyMemberId())
}

func getCacheIDMessage(cache string) error {
	return fmt.Errorf("unable to find cache id for cache named [%s]", cache)
}

func getTopicIDMessage(topic string) error {
	return fmt.Errorf("unable to find topic id for topic named [%s]", topic)
}

func getUnmarshallError(message string, err error) error {
	return fmt.Errorf("unable to unpack %v message %v", message, err)
}
