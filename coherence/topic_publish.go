/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
)

// ErrInvalidPublishResult indicates an inconsistent acknowledgement. A
// publish may have taken effect even when its position cannot be verified.
var ErrInvalidPublishResult = errors.New("invalid publish acknowledgement")

// PublishBatch sends all values to one channel in one request. The publisher's
// ordering policy selects the channel once for the entire batch. The returned
// slice is in input order, with a non-nil status for each confirmed position.
// On partial acceptance inspect both the slice and the error. A nil status
// alone does not prove that a value can safely be sent again.
func PublishBatch[V any](ctx context.Context, p Publisher[V], values []V) ([]*publisher.PublishStatus, error) {
	client, ok := p.(*topicPublisher[V])
	if !ok || client == nil {
		return nil, errors.New("batch publish requires a Coherence publisher")
	}
	return client.publish(ctx, values)
}

func (tp *topicPublisher[V]) publish(ctx context.Context, values []V) ([]*publisher.PublishStatus, error) {
	ctx, cancel := tp.session.messagingContext(ctx)
	defer cancel()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if tp.isClosed() {
		return nil, ErrPublisherClosed
	}
	if len(values) == 0 {
		return nil, errors.New("publish requires at least one value")
	}
	if len(values) > publisher.MaxBatchValues {
		return nil, ErrMessagingBusy
	}
	encoded := make([][]byte, 0, min(len(values), 256))
	budget := messagingMaxBytes
	for i, v := range values {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		data, err := tp.valueSerializer.Serialize(v)
		if err != nil {
			return nil, fmt.Errorf("serialize value %d: %w", i, err)
		}
		budget -= len(data) + 2
		if budget < 0 {
			return nil, ErrMessagingBusy
		}
		encoded = append(encoded, data)
	}
	channel := tp.defaultOrderingSeed
	if channel == -1 {
		channel = tp.ensureTopicChannel()
	}
	if tp.isClosed() {
		return nil, ErrPublisherClosed
	}
	if tp.native != nil {
		return tp.extendPublish(ctx, channel, encoded)
	}
	return tp.manager.publishValues(ctx, tp.proxyID, channel, encoded)
}

func (m *streamManagerV1) publishValues(ctx context.Context, proxyID, channel int32, values [][]byte) ([]*publisher.PublishStatus, error) {
	req, err := m.newPublishRequest(proxyID, channel, values)
	if err != nil {
		return nil, err
	}
	result, err := m.messagingValue(ctx, req, &mutationDispatch{})
	if err != nil {
		return nil, err
	}
	msg := &topics.PublishResult{}
	if err = result.UnmarshalTo(msg); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPublishResult, err)
	}
	return publishResults(channel, len(values), msg)
}

// A successful transport Complete does not imply successful publication.
// A full page can acknowledge a prefix. Never resubmit the remainder here.
func publishResults(channel int32, count int, r *topics.PublishResult) ([]*publisher.PublishStatus, error) {
	if r == nil || r.Channel != channel || r.AcceptedCount < 0 || int(r.AcceptedCount) > count || len(r.ValueStatus) > count {
		return nil, ErrInvalidPublishResult
	}
	var failures []error
	switch r.Status {
	case topics.PublishStatus_Success:
	case topics.PublishStatus_TopicFull:
		failures = append(failures, ErrTopicFull)
	default:
		return nil, fmt.Errorf("%w: status %d", ErrInvalidPublishResult, r.Status)
	}
	statuses := make([]*publisher.PublishStatus, count)
	for i, v := range r.ValueStatus {
		if failure := v.GetError(); failure != nil {
			failures = append(failures, fmt.Errorf("publish value %d: %s", i, failure.Message))
			continue
		}
		pos := v.GetPosition()
		if pos.GetPosition() == nil || pos.Position.TypeUrl == "" {
			failures = append(failures, fmt.Errorf("%w: value %d missing position", ErrInvalidPublishResult, i))
			continue
		}
		if pos.Position.MessageIs(&topics.PagedPosition{}) {
			var page topics.PagedPosition
			if err := pos.Position.UnmarshalTo(&page); err != nil || page.Page < 0 || page.Offset < 0 {
				failures = append(failures, fmt.Errorf("%w: value %d malformed position", ErrInvalidPublishResult, i))
				continue
			}
		}
		statuses[i] = &publisher.PublishStatus{PublishedChannel: r.Channel, RemainingCapacity: r.RemainingCapacity, Position: pos}
	}
	// Java TopicHelper emits one status per accepted slot, including errors.
	// Only positions confirm publication. A full topic may leave a suffix unreported.
	reported := len(r.ValueStatus)
	if reported != int(r.AcceptedCount) || (reported != count && r.Status == topics.PublishStatus_Success) {
		failures = append(failures, fmt.Errorf("%w: %d statuses for %d accepted of %d", ErrInvalidPublishResult, reported, r.AcceptedCount, count))
	}
	if len(failures) == 1 {
		return statuses, failures[0]
	}
	return statuses, errors.Join(failures...)
}
