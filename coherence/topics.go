/*
 * Copyright (c) 2025, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"github.com/oracle/coherence-go-client/v2/coherence/subscribergroup"
	"github.com/oracle/coherence-go-client/v2/coherence/topic"
	pb1topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	defaultChannelCount = 17
)

var (
	_ Publisher[string]  = &topicPublisher[string]{}
	_ NamedTopic[string] = &baseTopicsClient[string]{}
	_ Subscriber[string] = &topicSubscriber[string]{}

	ErrTopicDestroyedOrReleased = errors.New("this topic has been destroyed or released")
	ErrTopicsNoSupported        = errors.New("the coherence server version must support protocol version 1 or above to use topic")
	ErrTopicFull                = errors.New("unable to publish, this topic is full")
	ErrPublisherClosed          = errors.New("publisher has been closed and is no longer usable")

	// ErrPeekUnsupported is returned without issuing a consuming receive.
	ErrPeekUnsupported     = errors.New("v1 simple subscribers do not support non-consuming peek")
	ErrSubscriberClosed    = errors.New("subscriber has been closed and is no longer usable")
	ErrChannelExhausted    = errors.New("channel is exhausted")
	ErrChannelNotAllocated = errors.New("channel is not allocated")
	ErrUnknownSubscriber   = errors.New("unknown subscriber")

	ErrAlreadyCommitted = errors.New("already committed")
	ErrCommitRejected   = errors.New("commit rejected")
	ErrCommitUnowned    = errors.New("commit unowned")
	ErrNothingToCommit  = errors.New("nothing to commit")
)

// NamedTopic defines the APIs to interact with Coherence topic allowing to publish and
// subscribe from Go client.
//
// The type parameter is V = type of the value.
type NamedTopic[V any] interface {
	// Destroy waits for the server to confirm destruction. After success the
	// handle is unusable and the name can be reused immediately. Cancellation
	// after sending the request does not guarantee the topic still exists.
	Destroy(ctx context.Context) error

	// Close closes a topic and releases the resources associated with it on the client only.
	Close(ctx context.Context) error

	// CreatePublisher creates a Publisher with the specified options.
	CreatePublisher(ctx context.Context, options ...func(o *publisher.Options)) (Publisher[V], error)

	// CreateSubscriber creates a Subscriber with the specified options.
	// Note: If you wish to create a Subscriber with a transformer, you should use the helper
	// function CreatSubscriberWithTransformer.
	CreateSubscriber(ctx context.Context, options ...func(o *subscriber.Options)) (Subscriber[V], error)

	// CreateSubscriberGroup creates a subscriber group with the given options.
	CreateSubscriberGroup(ctx context.Context, subscriberGroup string, options ...func(o *subscribergroup.Options)) error

	// DestroySubscriberGroup destroys a subscriber group.
	DestroySubscriberGroup(ctx context.Context, subscriberGroup string) error

	// AddLifecycleListener adds a [TopicLifecycleListener] to this topic.
	AddLifecycleListener(listener TopicLifecycleListener[V]) error

	// RemoveLifecycleListener removes a [TopicLifecycleListener] from this topic.
	RemoveLifecycleListener(listener TopicLifecycleListener[V]) error

	// GetName returns the name of this topic.
	GetName() string
}

// Publisher provides the means to publish messages to a [NamedTopic].
type Publisher[V any] interface {
	GetProxyID() int32
	GetPublisherID() int64
	GetChannelCount() int32

	// Publish publishes one message. A non-nil status identifies a confirmed
	// position, even if the proxy also reports that the topic is full.
	Publish(ctx context.Context, value V) (*publisher.PublishStatus, error)

	// Close closes a publisher and releases all resources associated with it in the client
	// and on the server.
	Close(ctx context.Context) error

	// AddLifecycleListener adds a [PublisherLifecycleListener] to this topic.
	AddLifecycleListener(listener PublisherLifecycleListener[V]) error

	// RemoveLifecycleListener removes a [PublisherLifecycleListener] from this topic.
	RemoveLifecycleListener(listener PublisherLifecycleListener[V]) error
}

// Subscriber subscribes directly to a [NamedTopic], or to a subscriber group of a [NamedTopic].
type Subscriber[V any] interface {
	// Close closes a subscriber and releases all resources associated with it in the client
	// and on the server.
	Close(ctx context.Context) error

	// Receive attempts to receive messages. Messages must be committed to be considered processed unless autoCommit is set.
	// An empty result with no error means no messages were available.
	// An automatic commit failure returns the decoded batch and a *subscriber.AutoCommitError.
	Receive(ctx context.Context) ([]*subscriber.ReceiveResponse[V], error)

	// Commit commits a channel and position meaning the message will not be get redelivered if the subscriber gets disconnected.
	Commit(ctx context.Context, channel int32, position *pb1topics.TopicPosition) (*subscriber.CommitResponse, error)

	// Peek returns ErrPeekUnsupported on v1 simple subscribers. It never consumes or commits.
	Peek(ctx context.Context) ([]*subscriber.ReceiveResponse[V], error)

	// DestroySubscriberGroup destroys a subscriber group created by this subscriber.
	DestroySubscriberGroup(ctx context.Context, subscriberGroup string) error

	// AddLifecycleListener adds a [SubscriberLifecycleListener] to this subscriber.
	AddLifecycleListener(listener SubscriberLifecycleListener[V]) error

	// RemoveLifecycleListener removes a [SubscriberLifecycleListener] from this subscriber.
	RemoveLifecycleListener(listener SubscriberLifecycleListener[V]) error
}

// GetNamedTopic gets a [NamedTopic] of the generic type specified or if a topic already exists with the
// same type parameters, it will return it otherwise it will create a new one.
func GetNamedTopic[V any](ctx context.Context, session *Session, topicName string, options ...func(cache *topic.Options)) (NamedTopic[V], error) {
	if err := checkMessageType[V](session); err != nil {
		return nil, err
	}
	topicOptions := &topic.Options{
		ChannelCount: defaultChannelCount,
	}

	// apply any topic options
	for _, f := range options {
		f(topicOptions)
	}

	ctx, cancel := session.messagingContext(ctx)
	defer cancel()
	leave, err := session.topicGate.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if session.extend != nil {
		return extendNamedTopic[V](ctx, session, topicName, topicOptions)
	}
	m, err := session.openMessaging(ctx, topicServiceProtocol)
	if err != nil {
		return nil, err
	}
	session.clientMutex.Lock()
	if existing, ok := session.topics[topicName]; ok {
		defer session.clientMutex.Unlock()
		t, ok := existing.(*namedTopic[V])
		if !ok {
			return nil, getExistingError("NamedTopic", topicName)
		}
		if t.destroying {
			return nil, ErrTopicDestroyedOrReleased
		}
		return t, nil
	}

	session.clientMutex.Unlock()
	req, err := m.newEnsureTopicRequest(topicName)
	if err != nil {
		return nil, err
	}
	r, err := m.messagingCall(ctx, req, replyID, nil)
	if err != nil {
		return nil, err
	}
	if err = m.ensureTopicChannels(ctx, topicName, topicOptions.ChannelCount); err != nil {
		return nil, err
	}
	bt := &baseTopicsClient[V]{manager: m, session: session, name: topicName, topicID: r.id,
		valueSerializer: messageSerializer[V](session), topicOpts: topicOptions}
	session.clientMutex.Lock()
	defer session.clientMutex.Unlock()
	if session.IsClosed() {
		return nil, ErrClosed
	}
	if session.v1StreamManagerTopics != m {
		return nil, ErrMessagingDisconnected
	}
	session.topicIDMap.Add(topicName, r.id)
	newTopic := &namedTopic[V]{baseTopicsClient: bt}
	session.topics[topicName] = newTopic
	return newTopic, nil
}

type topicPublisher[V any] struct {
	native               *extend.TopicChannel
	manager              *streamManagerV1
	session              *Session
	topicName            string
	proxyID              int32
	publisherID          int64
	channelCount         int32
	defaultOrderingSeed  int32
	options              *publisher.Options
	valueSerializer      Serializer[V]
	mutex                sync.RWMutex
	lifecycleListenersV1 []*PublisherLifecycleListener[V]
}

func (tp *topicPublisher[V]) GetProxyID() int32 {
	return tp.proxyID
}

func (tp *topicPublisher[V]) GetPublisherID() int64 {
	return tp.publisherID
}

func (tp *topicPublisher[V]) GetChannelCount() int32 {
	return tp.channelCount
}

func (tp *topicPublisher[V]) Publish(ctx context.Context, value V) (*publisher.PublishStatus, error) {
	statuses, err := tp.publish(ctx, []V{value})
	if len(statuses) == 0 {
		return nil, err
	}
	return statuses[0], err
}

func (tp *topicPublisher[V]) isClosed() bool {
	s := tp.session
	s.clientMutex.RLock()
	defer s.clientMutex.RUnlock()
	return s.publishers[tp.publisherID] != tp || tp.native != nil && tp.native.Closed()
}

func (tp *topicPublisher[V]) detach() bool {
	s := tp.session
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.publishers[tp.publisherID] != tp {
		return false
	}
	delete(s.publishers, tp.publisherID)
	s.publisherIDMap.Remove(tp.publisherID)
	return true
}

func (tp *topicPublisher[V]) Close(ctx context.Context) error {
	if !tp.detach() {
		return ErrPublisherClosed
	}
	if tp.native != nil {
		tp.native.Close()
	}
	tp.generatePublisherLifecycleEvent(tp, PublisherReleased)
	if tp.native != nil {
		return nil
	}
	return tp.manager.destroyPublisherOrSubscriber(ctx, tp.proxyID, pb1topics.TopicServiceRequestType_DestroyPublisher)
}

func (tp *topicPublisher[V]) String() string {
	return fmt.Sprintf("publisher{publisherID=%d, topicName=%s, proxyID=%d, channelCount=%d, %v, destroyed=%v}",
		tp.publisherID, tp.topicName, tp.proxyID, tp.channelCount, tp.options, tp.isClosed())
}

// ensureTopicChannel returns the channel to publish to based upon the [publisher.Options].
func (tp *topicPublisher[V]) ensureTopicChannel() int32 {
	channel := tp.options.GetOrdering().GetPublishHash() % tp.channelCount
	if channel < 0 {
		channel += tp.channelCount
	}
	return channel
}

type baseTopicsClient[V any] struct {
	native               *extend.TopicChannel
	manager              *streamManagerV1
	session              *Session
	valueSerializer      Serializer[V]
	name                 string
	topicID              int32
	destroying           bool // guarded by session.clientMutex
	topicOpts            *topic.Options
	lifecycleListenersV1 []*TopicLifecycleListener[V]
}

type namedTopic[V any] struct {
	*baseTopicsClient[V]
}

func (bt *baseTopicsClient[V]) Destroy(ctx context.Context) error {
	s := bt.session
	s.clientMutex.Lock()
	if bt.currentTopic() == nil || bt.destroying {
		s.clientMutex.Unlock()
		return ErrTopicDestroyedOrReleased
	}
	bt.destroying = true
	s.clientMutex.Unlock()

	// TopicDestroyed can arrive on the response stream before Complete.
	// Neither the handle table nor a lifecycle callback may block that stream.
	var err error
	if bt.native != nil {
		ctx, cancel := s.messagingContext(ctx)
		defer cancel()
		err = bt.native.Destroy(ctx)
	} else {
		err = bt.manager.destroyTopic(ctx, bt.name)
	}
	if err != nil {
		s.clientMutex.Lock()
		bt.destroying = false
		s.clientMutex.Unlock()
		return err
	}
	// An earlier event may already have detached this handle.
	_ = bt.detach(TopicDestroyed)
	if bt.native != nil {
		bt.native.Close()
	}
	return nil
}

func (bt *baseTopicsClient[V]) GetName() string {
	return bt.name
}

func (bt *baseTopicsClient[V]) Close(ctx context.Context) error {
	return bt.detach(TopicReleased)
}

func (bt *baseTopicsClient[V]) String() string {
	bt.session.clientMutex.RLock()
	released := bt.currentTopic() == nil
	bt.session.clientMutex.RUnlock()
	return fmt.Sprintf("topic{name=%s, topicID=%d, isReleased=%v, %v}", bt.name, bt.topicID, released, bt.topicOpts)
}

// Operations that delegate by name must not target a new handle after reuse.
func (bt *baseTopicsClient[V]) active() bool {
	bt.session.clientMutex.RLock()
	defer bt.session.clientMutex.RUnlock()
	return bt.currentTopic() != nil && !bt.destroying && (bt.native == nil || !bt.native.Closed())
}

func (bt *baseTopicsClient[V]) CreatePublisher(ctx context.Context, options ...func(cache *publisher.Options)) (Publisher[V], error) {
	if !bt.active() {
		return nil, ErrTopicDestroyedOrReleased
	}
	return createPublisher[V](ctx, bt.session, bt, bt.name, options...)
}

func (bt *baseTopicsClient[V]) CreateSubscriber(ctx context.Context, options ...func(cache *subscriber.Options)) (Subscriber[V], error) {
	if !bt.active() {
		return nil, ErrTopicDestroyedOrReleased
	}
	return createSubscriber[V](ctx, bt.session, bt, bt.name, options...)
}

func (bt *baseTopicsClient[V]) CreateSubscriberGroup(ctx context.Context, subscriberGroup string, options ...func(o *subscribergroup.Options)) error {
	if !bt.active() {
		return ErrTopicDestroyedOrReleased
	}
	if bt.native != nil {
		return extendGroup(ctx, bt.session, bt.native, subscriberGroup, true, options...)
	}
	return createSubscriberGroup(ctx, bt.session, bt.manager, bt.name, subscriberGroup, options...)
}

func (bt *baseTopicsClient[V]) DestroySubscriberGroup(ctx context.Context, subscriberGroup string) error {
	if !bt.active() {
		return ErrTopicDestroyedOrReleased
	}
	if bt.native != nil {
		return extendGroup(ctx, bt.session, bt.native, subscriberGroup, false)
	}
	return bt.manager.destroySubscriberGroup(ctx, bt.topicID, subscriberGroup)
}

// currentTopic requires session.clientMutex. Check handle identity, not just
// the name, because an event can precede its destroy request's completion.
func (bt *baseTopicsClient[V]) currentTopic() *namedTopic[V] {
	t, ok := bt.session.topics[bt.name].(*namedTopic[V])
	if !ok || t.baseTopicsClient != bt {
		return nil
	}
	return t
}

func newPublisher[V any](session *Session, m *streamManagerV1, native *extend.TopicChannel, result *publisher.EnsurePublisherResult, topicName string, options *publisher.Options) (Publisher[V], error) {
	if result.ChannelCount <= 0 || result.ProxyID == 0 {
		return nil, errors.New("invalid publisher response")
	}
	tp := &topicPublisher[V]{native: native,
		manager:             m,
		publisherID:         result.PublisherID,
		session:             session,
		options:             options,
		valueSerializer:     messageSerializer[V](session),
		topicName:           topicName,
		proxyID:             result.ProxyID,
		defaultOrderingSeed: -1,
		channelCount:        result.ChannelCount,
	}

	ordering := options.GetOrdering()
	if _, ok := ordering.(*publisher.OrderByDefault); ok {
		// set the defaultOrderSeed to a non -1 value which means to use this number for the channel
		// hash all the time.
		// #nosec G404 -- math/rand is fine here for non-security use
		tp.defaultOrderingSeed = rand.Int32() % tp.channelCount
	}

	session.clientMutex.Lock()
	defer session.clientMutex.Unlock()
	if session.IsClosed() {
		return nil, ErrClosed
	}
	if m != session.v1StreamManagerTopics {
		return nil, ErrMessagingDisconnected
	}
	if native != nil && session.publishers[result.PublisherID] != nil {
		return nil, errors.New("duplicate Extend publisher ID")
	}
	session.publishers[result.PublisherID] = tp
	if native != nil {
		native.Start(tp.extendEvent)
		return tp, nil
	}

	session.publisherIDMap.Add(tp.publisherID, tp.proxyID)
	return tp, nil
}

func newSubscriber[V any](session *Session, m *streamManagerV1, native *extend.TopicChannel, result *subscriber.EnsureSubscriberResult, topicName string, options *subscriber.Options) (Subscriber[V], error) {
	if result.ProxyID == 0 {
		return nil, errors.New("invalid subscriber response")
	}
	ts := &topicSubscriber[V]{native: native,
		manager:         m,
		SubscriberID:    result.SubscriberID,
		UUID:            result.UUID,
		session:         session,
		options:         options,
		valueSerializer: messageSerializer[V](session),
		topicName:       topicName,
		proxyID:         result.ProxyID,
		disconnected:    true,
	}

	session.clientMutex.Lock()
	defer session.clientMutex.Unlock()
	if session.IsClosed() {
		return nil, ErrClosed
	}
	if m != session.v1StreamManagerTopics {
		return nil, ErrMessagingDisconnected
	}
	if native != nil && session.subscribers[result.SubscriberID] != nil {
		return nil, errors.New("duplicate Extend subscriber ID")
	}
	session.subscribers[result.SubscriberID] = ts
	if native != nil {
		native.Start(ts.extendEvent)
		return ts, nil
	}

	session.subscriberIDMap.Add(ts.SubscriberID, ts.proxyID)

	return ts, nil
}

type topicSubscriber[V any] struct {
	native               *extend.TopicChannel
	receives             requestGate
	manager              *streamManagerV1
	session              *Session
	topicName            string
	proxyID              int32
	SubscriberID         int64
	SubscriberGroupID    int64
	channelCount         int32
	options              *subscriber.Options
	valueSerializer      Serializer[V]
	UUID                 string
	mutex                sync.RWMutex
	disconnected         bool
	lifecycleListenersV1 []*SubscriberLifecycleListener[V]
}

func (ts *topicSubscriber[V]) String() string {
	return fmt.Sprintf("subscriber{subscriberID=%d, subscriberGroup=%d, topicName=%s, channelCount=%d, options=%v}", ts.SubscriberID, ts.SubscriberGroupID,
		ts.topicName, ts.channelCount, ts.options)
}

func (ts *topicSubscriber[V]) isClosed() bool {
	s := ts.session
	s.clientMutex.RLock()
	defer s.clientMutex.RUnlock()
	return s.subscribers[ts.SubscriberID] != ts || ts.native != nil && ts.native.Closed()
}

func (ts *topicSubscriber[V]) detach() bool {
	s := ts.session
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.subscribers[ts.SubscriberID] != ts {
		return false
	}
	delete(s.subscribers, ts.SubscriberID)
	s.subscriberIDMap.Remove(ts.SubscriberID)
	return true
}

func (ts *topicSubscriber[V]) Close(ctx context.Context) error {
	if !ts.detach() {
		return ErrSubscriberClosed
	}
	if ts.native != nil {
		ts.native.Close()
	}
	ts.generateSubscriberLifecycleEvent(ts, SubscriberReleased)
	if ts.native != nil {
		return nil
	}
	return ts.manager.destroyPublisherOrSubscriber(ctx, ts.proxyID, pb1topics.TopicServiceRequestType_DestroySubscriber)
}

func commitInternal[V any](ctx context.Context, ts *topicSubscriber[V], channel int32, position *pb1topics.TopicPosition) (*subscriber.CommitResponse, error) {
	if ts.isClosed() {
		return nil, ErrSubscriberClosed
	}

	if ts.native != nil {
		return ts.extendCommit(ctx, channel, position)
	}
	return ts.manager.commit(ctx, ts.proxyID, channel, position)
}

func (ts *topicSubscriber[V]) DestroySubscriberGroup(ctx context.Context, subscriberGroup string) error {
	if ts.isClosed() {
		return ErrSubscriberClosed
	}
	if ts.native != nil {
		return ErrUnsupportedOperation
	}
	return ts.manager.destroySubscriberGroup(ctx, ts.proxyID, subscriberGroup)
}

func (ts *topicSubscriber[V]) Peek(ctx context.Context) ([]*subscriber.ReceiveResponse[V], error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if ts.isClosed() {
		return nil, ErrSubscriberClosed
	}
	return nil, ErrPeekUnsupported
}

// Serialize each receive through its last automatic commit. A later batch
// must not commit past an earlier batch still being decoded.
func (ts *topicSubscriber[V]) Receive(ctx context.Context) ([]*subscriber.ReceiveResponse[V], error) {
	ctx, cancel := ts.session.messagingContext(ctx)
	defer cancel()
	leave, err := ts.receives.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if ts.isClosed() {
		return nil, ErrSubscriberClosed
	}
	var rows []*pb1topics.TopicElement
	if ts.native != nil {
		rows, err = ts.extendReceive(ctx)
	} else {
		rows, err = ts.manager.receiveTopic(ctx, ts.proxyID, &ts.options.MaxMessages)
	}
	if err != nil {
		return nil, err
	}
	values, err := ts.decodeAll(rows)
	if err != nil {
		return nil, fmt.Errorf("decode received messages: %w", err)
	}
	if ts.options.AutoCommit && len(values) > 0 {
		return values, ts.commitBatch(ctx, values)
	}
	return values, nil
}

// Commit once per channel in first-seen order, only after validating every row.
// A failure can leave earlier channels committed. Never retry the batch here.
func (ts *topicSubscriber[V]) commitBatch(ctx context.Context, values []*subscriber.ReceiveResponse[V]) error {
	last := make(map[int32]*pb1topics.TopicPosition)
	var channels []int32
	for _, v := range values {
		if _, ok := last[v.Channel]; !ok {
			channels = append(channels, v.Channel)
		}
		last[v.Channel] = v.Position
	}
	for i, channel := range channels {
		_, err := ts.Commit(ctx, channel, last[channel])
		if err != nil {
			return &subscriber.AutoCommitError{Channel: channel, Confirmed: channels[:i:i], Err: err}
		}
	}
	return nil
}

func (ts *topicSubscriber[V]) Commit(ctx context.Context, channel int32, position *pb1topics.TopicPosition) (*subscriber.CommitResponse, error) {
	if channel < 0 || position.GetPosition() == nil || position.Position.TypeUrl == "" {
		return nil, errors.New("commit requires a channel and position")
	}
	return commitInternal(ctx, ts, channel, position)
}

func (ts *topicSubscriber[V]) decodeAll(response []*pb1topics.TopicElement) ([]*subscriber.ReceiveResponse[V], error) {
	var (
		err             error
		valueSerializer = ts.valueSerializer
		values          = make([]*subscriber.ReceiveResponse[V], 0)
		value           *V
	)

	for _, v := range response {
		if v == nil || v.Channel < 0 || v.Position.GetPosition() == nil || v.Position.Position.TypeUrl == "" {
			return nil, errors.New("missing channel or position")
		}
		value, err = valueSerializer.Deserialize(v.Value)
		if err != nil {
			return nil, err
		}
		resp := &subscriber.ReceiveResponse[V]{
			Channel:   v.Channel,
			Value:     value,
			Position:  v.Position,
			Timestamp: v.Timestamp.AsTime(),
		}
		values = append(values, resp)
	}

	return values, nil
}

func ensurePublisherOptions(options ...func(cache *publisher.Options)) *publisher.Options {
	publisherOptions := &publisher.Options{
		ChannelCount: defaultChannelCount,
		Ordering:     &publisher.OrderByDefault{},
	}

	// apply any cache options
	for _, f := range options {
		f(publisherOptions)
	}

	return publisherOptions
}

// CreatePublisher creates a topic publisher when provided a topicName. You do not have to had created
// a topic, but it is equivalent to called CreatePublisher on a [NamedTopic].
func CreatePublisher[V any](ctx context.Context, session *Session, topicName string, options ...func(cache *publisher.Options)) (Publisher[V], error) {
	return createPublisher[V](ctx, session, nil, topicName, options...)
}

func createPublisher[V any](ctx context.Context, session *Session, parent *baseTopicsClient[V], topicName string, options ...func(cache *publisher.Options)) (Publisher[V], error) {
	if err := checkMessageType[V](session); err != nil {
		return nil, err
	}
	publisherOptions := ensurePublisherOptions(options...)
	if publisherOptions.Ordering == nil {
		return nil, errors.New("publisher ordering must not be nil")
	}

	ctx, cancel := session.messagingContext(ctx)
	defer cancel()
	if session.extend != nil {
		return extendPublisher(ctx, session, parent, topicName, publisherOptions)
	}
	m, err := session.topicService(ctx)
	if err != nil {
		return nil, err
	}
	if parent != nil && (parent.manager != m || !parent.active()) {
		return nil, ErrTopicDestroyedOrReleased
	}
	result, err := m.ensurePublisher(ctx, topicName, publisherOptions.ChannelCount)
	if err != nil {
		return nil, err
	}

	return newPublisher[V](session, m, nil, result, topicName, publisherOptions)
}

// CreateSubscriberWithTransformer creates a subscriber which will transform the value from the topic using
// the supplied extractor.
func CreateSubscriberWithTransformer[E any](ctx context.Context, session *Session, topicName string,
	extractor extractors.ValueExtractor[any, E], options ...func(cache *subscriber.Options)) (Subscriber[E], error) {

	if session.sessOpts.Format == "pof" {
		return nil, errPOFSubscription
	}
	binExtractor, err := session.genericSerializer.Serialize(extractor)
	if err != nil {
		return nil, err
	}

	options = append(options, subscriber.WithTransformer(binExtractor))

	return CreateSubscriber[E](ctx, session, topicName, options...)
}

// CreateSubscriber creates a topic subscriber.
func CreateSubscriber[V any](ctx context.Context, session *Session, topicName string, options ...func(cache *subscriber.Options)) (Subscriber[V], error) {
	return createSubscriber[V](ctx, session, nil, topicName, options...)
}

func createSubscriber[V any](ctx context.Context, session *Session, parent *baseTopicsClient[V], topicName string, options ...func(cache *subscriber.Options)) (Subscriber[V], error) {
	if err := checkMessageType[V](session); err != nil {
		return nil, err
	}
	var (
		subscriberOptions = &subscriber.Options{}
		err               error
	)

	// apply any subscriber options
	for _, f := range options {
		f(subscriberOptions)
	}
	if session.sessOpts.Format == "pof" && (subscriberOptions.Filter != nil || subscriberOptions.Extractor != nil) {
		return nil, errPOFSubscription
	}

	ctx, cancel := session.messagingContext(ctx)
	defer cancel()
	if session.extend != nil {
		return extendSubscriber(ctx, session, parent, topicName, subscriberOptions)
	}
	m, err := session.topicService(ctx)
	if err != nil {
		return nil, err
	}
	if parent != nil && (parent.manager != m || !parent.active()) {
		return nil, ErrTopicDestroyedOrReleased
	}
	result, err := m.ensureSubscriber(ctx, topicName, subscriberOptions)
	if err != nil {
		return nil, err
	}

	return newSubscriber[V](session, m, nil, result, topicName, subscriberOptions)
}

// CreateSubscriberGroup creates a topic subscriber group.
func CreateSubscriberGroup(ctx context.Context, session *Session, topicName string, subscriberGroup string, options ...func(cache *subscribergroup.Options)) error {
	return createSubscriberGroup(ctx, session, nil, topicName, subscriberGroup, options...)
}

func createSubscriberGroup(ctx context.Context, session *Session, expected *streamManagerV1, topicName string, subscriberGroup string, options ...func(cache *subscribergroup.Options)) error {
	var (
		subscriberGroupOptions = &subscribergroup.Options{}
		binFilter              []byte
		err                    error
	)

	// apply any subscriber options
	for _, f := range options {
		f(subscriberGroupOptions)
	}
	if session.sessOpts.Format == "pof" && subscriberGroupOptions.Filter != nil {
		return errPOFSubscription
	}

	ctx, cancel := session.messagingContext(ctx)
	defer cancel()
	if session.extend != nil {
		return createExtendGroup(ctx, session, topicName, subscriberGroup)
	}
	m, err := session.topicService(ctx)
	if err != nil {
		return err
	}
	if expected != nil && expected != m {
		return ErrTopicDestroyedOrReleased
	}
	if subscriberGroupOptions.Filter != nil {
		binFilter, err = session.genericSerializer.Serialize(subscriberGroupOptions.Filter)
		if err != nil {
			return err
		}
	}

	return m.ensureSubscriberGroup(ctx, topicName, subscriberGroup, binFilter)
}

// DestroySubscriberGroup destroys a subscriber group.
func DestroySubscriberGroup(ctx context.Context, session *Session, proxyID int32, subscriberGroup string) error {
	ctx, cancel := session.messagingContext(ctx)
	defer cancel()
	m, err := session.topicService(ctx)
	if err != nil {
		return err
	}
	return m.destroySubscriberGroup(ctx, proxyID, subscriberGroup)
}

// ensurePublisher ensures a publisher.
func (m *streamManagerV1) ensurePublisher(ctx context.Context, topicName string, channelCount int32) (*publisher.EnsurePublisherResult, error) {
	req, err := m.newEnsurePublisherRequest(topicName, channelCount)
	if err != nil {
		return nil, err
	}

	result, err := m.messagingValue(ctx, req, nil)
	if err != nil {
		return nil, err
	}

	var message = &pb1topics.EnsurePublisherResponse{}
	if err = result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("ensure publisher response", err)
		return nil, err
	}

	return &publisher.EnsurePublisherResult{
		PublisherID:  message.PublisherId,
		ProxyID:      message.ProxyId,
		ChannelCount: message.ChannelCount,
	}, nil
}

// ensureSubscriber ensures a subscriber.
func (m *streamManagerV1) ensureSubscriber(ctx context.Context, topicName string, options *subscriber.Options) (*subscriber.EnsureSubscriberResult, error) {
	req, err := m.newEnsureSubscriberRequest(topicName, options)
	if err != nil {
		return nil, err
	}

	result, err := m.messagingValue(ctx, req, nil)
	if err != nil {
		return nil, err
	}

	var message = &pb1topics.EnsureSubscriberResponse{}
	if err = result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("ensure subscriber response", err)
		return nil, err
	}

	s := subscriber.EnsureSubscriberResult{ProxyID: message.ProxyId}

	if message.SubscriberId != nil {
		s.SubscriberID = message.SubscriberId.Id
		s.UUID = string(message.SubscriberId.Uuid)
	}

	return &s, nil
}

func (m *streamManagerV1) receiveTopic(ctx context.Context, proxyID int32, maxMessages *int32) ([]*pb1topics.TopicElement, error) {
	req, err := m.newSubscriberReceiveRequest(proxyID, maxMessages)
	if err != nil {
		return nil, err
	}

	result, err := m.messagingValue(ctx, req, nil)
	if err != nil {
		return nil, err
	}

	return decodeReceiveResponse(result)
}

func decodeReceiveResponse(response *anypb.Any) ([]*pb1topics.TopicElement, error) {
	var message = &pb1topics.SimpleReceiveResponse{}
	if err := response.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("receive subscriber response", err)
		return nil, err
	}

	if message.Status == pb1topics.ReceiveStatus_ChannelExhausted {
		return nil, ErrChannelExhausted
	} else if message.Status == pb1topics.ReceiveStatus_ChannelNotAllocatedChannel {
		return nil, ErrChannelNotAllocated
	} else if message.Status == pb1topics.ReceiveStatus_UnknownSubscriber {
		return nil, ErrUnknownSubscriber
	}

	if message.Status != pb1topics.ReceiveStatus_ReceiveSuccess {
		return nil, fmt.Errorf("unknown receive status %d", message.Status)
	}
	return message.Values, nil
}

// commit calls commit for a subscriber.
func (m *streamManagerV1) commit(ctx context.Context, proxyID int32, channel int32, position *pb1topics.TopicPosition) (*subscriber.CommitResponse, error) {
	req, err := m.newSubscriberCommitRequest(proxyID, channel, position)
	if err != nil {
		return nil, err
	}

	result, err := m.messagingValue(ctx, req, &mutationDispatch{})
	if err != nil {
		return nil, err
	}

	reply, err := decodeCommitResponse(result)
	if err != nil {
		return nil, err
	}
	if reply.Channel != channel || !proto.Equal(reply.Position, position) {
		return nil, errors.New("commit response did not match channel and position")
	}
	return reply, nil
}

func decodeCommitResponse(response *anypb.Any) (*subscriber.CommitResponse, error) {
	var message = &pb1topics.CommitResponse{}
	if err := response.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("receive subscriber response", err)
		return nil, err
	}

	var failure error
	switch message.Status {
	case pb1topics.CommitResponseStatus_Committed:
	case pb1topics.CommitResponseStatus_AlreadyCommitted:
		failure = ErrAlreadyCommitted
	case pb1topics.CommitResponseStatus_Rejected:
		failure = ErrCommitRejected
	case pb1topics.CommitResponseStatus_Unowned:
		failure = ErrCommitUnowned
	case pb1topics.CommitResponseStatus_NothingToCommit:
		failure = ErrNothingToCommit
	default:
		failure = fmt.Errorf("unknown commit status %d", message.Status)
	}
	if message.Error != nil {
		if failure == nil {
			failure = ErrCommitRejected
		}
		failure = fmt.Errorf("%w: %s", failure, message.Error.Message)
	}
	if failure != nil {
		return nil, failure
	}
	r := &subscriber.CommitResponse{
		Channel:  message.Channel,
		Head:     message.Head,
		Position: message.Position,
	}

	return r, nil
}

// ensureSubscriber ensures a subscriber.
func (m *streamManagerV1) ensureSubscriberGroup(ctx context.Context, topicName string, subscriberGroup string, binFilter []byte) error {
	req, err := m.newEnsureSubscriberGroupRequest(topicName, subscriberGroup, binFilter)
	if err != nil {
		return err
	}

	_, err = m.messagingCall(ctx, req, replyAck, &mutationDispatch{})
	return err
}

// destroySubscriberGroup destroys a subscriber group.
func (m *streamManagerV1) destroySubscriberGroup(ctx context.Context, proxyID int32, subscriberGroup string) error {
	req, err := m.newDestroySubscriberGroupRequest(proxyID, subscriberGroup)
	if err != nil {
		return err
	}

	_, err = m.messagingCall(ctx, req, replyAck, &mutationDispatch{})
	return err
}

// destroyPublisher destroyed a publisher.
func (m *streamManagerV1) destroyPublisherOrSubscriber(ctx context.Context, proxyID int32, reqType pb1topics.TopicServiceRequestType) error {
	req, err := m.newDestroyPublisherOrSubscriberRequest(proxyID, reqType)
	if err != nil {
		return err
	}

	_, err = m.messagingCall(ctx, req, replyAck, &mutationDispatch{})
	return err
}

func (m *streamManagerV1) ensureTopicChannels(ctx context.Context, topicName string, channelCount int32) error {
	req, err := m.newEnsureTopicChannelRequest(topicName, channelCount)
	if err != nil {
		return err
	}
	_, err = m.messagingCall(ctx, req, replyEnvelope, &mutationDispatch{})
	return err
}

func (m *streamManagerV1) newEnsurePublisherRequest(topicName string, channelCount int32) (*pb1.ProxyRequest, error) {
	req := &pb1topics.EnsurePublisherRequest{
		Topic:        topicName,
		ChannelCount: channelCount,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyTopicsRequest(topicName, pb1topics.TopicServiceRequestType_EnsurePublisher, anyReq)
}

func (m *streamManagerV1) newDestroyPublisherOrSubscriberRequest(proxyID int32, requestType pb1topics.TopicServiceRequestType) (*pb1.ProxyRequest, error) {
	req := &wrapperspb.Int32Value{
		Value: proxyID,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyTopicsRequest("", requestType, anyReq)
}

func (m *streamManagerV1) newEnsureSubscriberRequest(topicName string, options *subscriber.Options) (*pb1.ProxyRequest, error) {
	var (
		err       error
		binFilter []byte
	)

	if options.Filter != nil {
		binFilter, err = m.session.genericSerializer.Serialize(options.Filter)
		if err != nil {
			return nil, err
		}
	}

	req := &pb1topics.EnsureSimpleSubscriberRequest{
		Topic:           topicName,
		Filter:          binFilter,
		SubscriberGroup: options.SubscriberGroup,
		Extractor:       options.Extractor,
		Channels:        options.Channels,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyTopicsRequest(topicName, pb1topics.TopicServiceRequestType_EnsureSimpleSubscriber, anyReq)
}

func (m *streamManagerV1) newSubscriberReceiveRequest(ProxyID int32, maxMessages *int32) (*pb1.ProxyRequest, error) {
	req := &pb1topics.SimpleReceiveRequest{
		MaxMessages: maxMessages,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyPublisherRequest(ProxyID, pb1topics.TopicServiceRequestType_SimpleReceive, anyReq)
}

func (m *streamManagerV1) newSubscriberCommitRequest(ProxyID int32, channel int32, position *pb1topics.TopicPosition) (*pb1.ProxyRequest, error) {
	req := &pb1topics.ChannelAndPosition{
		Channel:  channel,
		Position: position,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyPublisherRequest(ProxyID, pb1topics.TopicServiceRequestType_CommitPosition, anyReq)
}

func (m *streamManagerV1) newEnsureSubscriberGroupRequest(topicName string, subscriberGroup string, binFilter []byte) (*pb1.ProxyRequest, error) {
	req := &pb1topics.EnsureSubscriberGroupRequest{
		SubscriberGroup: subscriberGroup,
		Filter:          binFilter,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyTopicsRequest(topicName, pb1topics.TopicServiceRequestType_EnsureSubscriberGroup, anyReq)
}

func (m *streamManagerV1) newDestroySubscriberGroupRequest(proxyID int32, subscriberGroup string) (*pb1.ProxyRequest, error) {
	req := &wrapperspb.StringValue{
		Value: subscriberGroup,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return m.newWrapperProxyPublisherRequest(proxyID, pb1topics.TopicServiceRequestType_DestroySubscriberGroup, anyReq)
}

func (m *streamManagerV1) destroyTopic(ctx context.Context, name string) error {
	ctx, cancel := m.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	value, err := stringToAny(name)
	if err != nil {
		return err
	}
	req, err := m.newWrapperProxyTopicsRequest(name, pb1topics.TopicServiceRequestType_DestroyTopic, value)
	if err != nil {
		return err
	}
	m.session.debugConnection("id: %v submit topic request: DestroyTopic %v", req.Id, req)
	_, err = m.messagingCall(ctx, req, replyAck, &mutationDispatch{})
	return err
}

func (m *streamManagerV1) newWrapperProxyTopicsRequest(topicName string, requestType pb1topics.TopicServiceRequestType, message *anypb.Any) (*pb1.ProxyRequest, error) {
	var (
		topicID         *int32
		zeroTopic       int32
		noTopicRequired = requestType == pb1topics.TopicServiceRequestType_DestroyTopic ||
			requestType == pb1topics.TopicServiceRequestType_EnsurePublisher ||
			requestType == pb1topics.TopicServiceRequestType_EnsureSubscription ||
			requestType == pb1topics.TopicServiceRequestType_EnsureSubscriber ||
			requestType == pb1topics.TopicServiceRequestType_EnsureSimpleSubscriber ||
			requestType == pb1topics.TopicServiceRequestType_DestroySubscriberGroup
	)

	// validate the topic ID if it is not an ensure queue request
	if topicName != "" && !noTopicRequired {
		topicID = m.session.getTopicID(topicName)
		if topicID == nil {
			return nil, getTopicIDMessage(topicName)
		}
	}

	// special cases for topic requests that require no topic
	if noTopicRequired {
		topicID = &zeroTopic
	}

	ncRequest, err := newNamedTopicRequest(topicID, requestType, message)

	if err != nil {
		return nil, err
	}

	return m.newProxyRequest(ncRequest), nil
}

func (m *streamManagerV1) newWrapperProxyPublisherRequest(proxyID int32, requestType pb1topics.TopicServiceRequestType, message *anypb.Any) (*pb1.ProxyRequest, error) {
	ncRequest, err := newNamedTopicRequest(&proxyID, requestType, message)

	if err != nil {
		return nil, err
	}

	return m.newProxyRequest(ncRequest), nil
}

func stringToAny(topicName string) (*anypb.Any, error) {
	strValue := wrapperspb.String(topicName)
	return anypb.New(strValue)
}

func newNamedTopicRequest(topicID *int32, reqType pb1topics.TopicServiceRequestType, message *anypb.Any) (*anypb.Any, error) {
	req := &pb1topics.TopicServiceRequest{
		Type:    reqType,
		ProxyId: topicID,
		Message: message,
	}

	anyReq, err := anypb.New(req)
	if err != nil {
		return nil, err
	}
	return anyReq, nil
}
