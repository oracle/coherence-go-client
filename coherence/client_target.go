/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"net/url"

	"google.golang.org/grpc/resolver"
)

// sessionTarget preserves DialContext's resolver selection when constructing
// a channel with NewClient. Keep recognized URIs intact; grpc-go itself owns
// endpoint escaping, authority and query handling. The coherence resolver is
// installed on this channel rather than in the process-global registry.
func sessionTarget(target string) string {
	parsed, err := url.Parse(target)
	if err == nil && (parsed.Scheme == nsLookupScheme || resolver.Get(parsed.Scheme) != nil) {
		return target
	}
	return resolver.GetDefaultScheme() + ":///" + target
}
