/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
)

func TestViewHandover(t *testing.T) {
	t.Run("cancellation", func(t *testing.T) {
		c, g := localImage(t)
		next, _ := localImage(t)
		ctx, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("cancel replacement")
		cancel(cause)
		if err := c.handover(ctx, g, next); !errors.Is(err, cause) || c.Status().State != ViewReady {
			t.Fatal(err, c.Status())
		}
	})
	t.Run("candidate interrupted", func(t *testing.T) {
		c, g := localImage(t)
		next, ng := localImage(t)
		ng.lost(errors.New("gap"))
		if err := c.handover(t.Context(), g, next); !errors.Is(err, ErrViewUnavailable) || c.Status().State != ViewReady {
			t.Fatal(err, c.Status())
		}
	})
	t.Run("lost and restored", func(t *testing.T) {
		c, g := localImage(t)
		next, _ := localImage(t)
		g.lost(errors.New("gap"))
		current := c.startGeneration()
		if err := current.reconcile(t.Context(), viewImage{rows: make(map[string]string)}, true); err != nil {
			t.Fatal(err)
		}
		if err := c.handover(t.Context(), g, next); !errors.Is(err, ErrViewUnavailable) || c.Status().State != ViewReady {
			t.Fatal(err, c.Status())
		}
	})
	t.Run("closed", func(t *testing.T) {
		c, g := localImage(t)
		next, _ := localImage(t)
		c.terminate(ViewClosed, ErrViewClosed)
		if err := c.handover(t.Context(), g, next); !errors.Is(err, ErrViewClosed) {
			t.Fatal(err)
		}
	})
	t.Run("single winner", func(t *testing.T) {
		c, g := localImage(t)
		a, _ := localImage(t)
		b, _ := localImage(t)
		done := make(chan error, 2)
		go func() { done <- c.handover(t.Context(), g, a) }()
		go func() { done <- c.handover(t.Context(), g, b) }()
		one, two := <-done, <-done
		if one != nil {
			one, two = two, one
		}
		if one != nil || !errors.Is(two, ErrViewClosed) || c.Status().State != ViewClosed {
			t.Fatal(one, two, c.Status())
		}
	})
}
