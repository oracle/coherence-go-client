/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Run publish, then subscribe, with the same topic and group. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
)

type options struct {
	mode      string
	topic     string
	group     string
	count     int
	timeout   time.Duration
	plaintext bool
}

func main() {
	var o options
	flag.StringVar(&o.mode, "mode", "", "publish, subscribe, or cleanup")
	flag.StringVar(&o.topic, "topic", "go-topic-example", "topic name")
	flag.StringVar(&o.group, "group", "example-group", "durable subscriber group")
	flag.IntVar(&o.count, "count", 10, "number of messages to publish or receive")
	flag.DurationVar(&o.timeout, "timeout", time.Minute, "overall operation deadline")
	flag.BoolVar(&o.plaintext, "plaintext", true, "use plaintext for a local development cluster")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(parent context.Context, o options) (err error) {
	if o.mode != "publish" && o.mode != "subscribe" && o.mode != "cleanup" {
		return errors.New("-mode must be publish, subscribe, or cleanup")
	}
	if o.topic == "" || o.group == "" || o.count <= 0 || o.timeout <= 0 {
		return errors.New("topic and group must be nonempty; count and timeout must be positive")
	}
	ctx, cancel := context.WithTimeout(parent, o.timeout)
	defer cancel()
	opts := []func(*coherence.SessionOptions){
		coherence.WithRequestTimeout(15 * time.Second),
		coherence.WithReadyTimeout(10 * time.Second),
	}
	if o.plaintext {
		opts = append(opts, coherence.WithPlainText())
	}
	session, err := coherence.NewSession(ctx, opts...)
	if err != nil {
		return err
	}
	defer session.Close()
	namedTopic, err := coherence.GetNamedTopic[string](ctx, session, o.topic)
	if err != nil {
		return err
	}
	defer closeResource("topic", namedTopic, &err)

	switch o.mode {
	case "publish":
		// Establish retention for this durable group BEFORE publishing, so a
		// later subscriber can receive after the publisher process has exited.
		if err := namedTopic.CreateSubscriberGroup(ctx, o.group); err != nil {
			return err
		}
		return publish(ctx, namedTopic, o.count)
	case "subscribe":
		return consume(ctx, namedTopic, o.group, o.count)
	default:
		// Explicit cleanup removes this group's subscription and pending data.
		// It does not destroy the topic or other groups.
		if err := namedTopic.DestroySubscriberGroup(ctx, o.group); err != nil {
			return err
		}
		_, err := fmt.Printf("removed group=%q topic=%q\n", o.group, o.topic)
		return err
	}
}

func publish(ctx context.Context, namedTopic coherence.NamedTopic[string], count int) (err error) {
	pub, err := namedTopic.CreatePublisher(ctx)
	if err != nil {
		return err
	}
	defer closeResource("publisher", pub, &err)
	for i := 1; i <= count; i++ {
		value := fmt.Sprintf("message-%d", i)
		status, publishErr := pub.Publish(ctx, value)
		// A confirmed position can accompany an error such as capacity pressure.
		// Report it before checking the error; never replay the publication here.
		if status != nil {
			if _, err := fmt.Printf("published value=%q channel=%d position=%s\n", value, status.PublishedChannel, status.Position); err != nil {
				return errors.Join(publishErr, fmt.Errorf("report confirmed publication: %w", err))
			}
		}
		if publishErr != nil {
			return fmt.Errorf("publish %q: %w; inspect the outcome before retrying", value, publishErr)
		}
		if status == nil {
			return errors.New("publish returned no confirmed position")
		}
	}
	return nil
}

func consume(ctx context.Context, namedTopic coherence.NamedTopic[string], group string, count int) (err error) {
	sub, err := namedTopic.CreateSubscriber(ctx, subscriber.InSubscriberGroup(group), subscriber.WithMaxMessages(1))
	if err != nil {
		return err
	}
	defer closeResource("subscriber", sub, &err)
	for received := 0; received < count; {
		// ReceiveWait backs off only after a successful empty response. Any
		// error stops this example, including a potentially consuming timeout.
		rows, err := coherence.ReceiveWait(ctx, sub)
		if err != nil {
			return fmt.Errorf("receive: %w; inspect the outcome before retrying", err)
		}
		for _, row := range rows {
			if row.Value == nil {
				return errors.New("expected a string message, received null; leaving it uncommitted")
			}
			// Replace this print with application processing. Commit only after
			// processing succeeds; this is not an exactly-once side-effect boundary.
			if _, err := fmt.Printf("received value=%q channel=%d position=%s\n", *row.Value, row.Channel, row.Position); err != nil {
				return fmt.Errorf("process message before commit: %w", err)
			}
			if _, err := sub.Commit(ctx, row.Channel, row.Position); err != nil {
				return fmt.Errorf("commit channel %d: %w; processing may already have occurred", row.Channel, err)
			}
			if _, err := fmt.Printf("committed channel=%d position=%s\n", row.Channel, row.Position); err != nil {
				return fmt.Errorf("report completed commit: %w", err)
			}
			received++
		}
	}
	return nil
}

// Cleanup gets a short independent deadline even if the operation was cancelled.
func closeResource(name string, resource interface{ Close(context.Context) error }, result *error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := resource.Close(ctx); err != nil {
		*result = errors.Join(*result, fmt.Errorf("close %s: %w", name, err))
	}
}
