/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Package pofvectors supplies the pinned, offline Java POF fixtures to the
// client unit tests and the separate test module. Production code must not
// import this package.
package pofvectors

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Source: oracle/coherence#225, prj/test/functional/grpc-client-tck/fixtures/pof.
// Update the source commit, revision and digest together with the unmodified manifest.
const (
	JavaCommit = "a2163b9e3d960a980196788d77a8d71c0c643625"
	Revision   = "1.1.0"
	Digest     = "dfff94c06b9dc453cb5e7ffbdc80435aeb95841a749d1aa83bb58c6ebdda3c19"
)

//go:embed testdata/manifest.json
var manifest []byte

// Vector keeps the Java writer input separate from its expected bytes.
// Decode Value according to Type to retain Int32 / Int64 distinctions.
type Vector struct {
	ID, Type          string
	TypeID, Version   int32
	Canonical         bool
	Value             json.RawMessage
	RawHex, FramedHex string
}

// Pack contains the shared identity and schema information needed by the
// offline codec suite and future live compatibility checks.
type Pack struct {
	Artifacts []struct{ Version, SHA256 string }
	Types     []struct {
		ID, Version int32
		Name        string
		Properties  []struct {
			Index      int32
			Name, Type string
		}
	}
	FormatVersion int
	Revision      string
	Vectors       []Vector
	Portable      struct {
		TypeID, Version int32
		Vectors         []struct {
			ID, FramedHex string
			Calls         [][3]json.RawMessage
		}
	}
	Invalid  []struct{ ID, Error, FramedHex string }
	Presence []struct {
		Present           bool
		Vector, FramedHex string
	}
}

// Load checks the artifact before exposing its typed inputs and wire data.
func Load() (*Pack, error) {
	return parse(manifest)
}

func parse(data []byte) (*Pack, error) {
	sum := sha256.Sum256(data)
	if actual := hex.EncodeToString(sum[:]); actual != Digest {
		return nil, fmt.Errorf("unexpected Java POF manifest digest %s, require %s", actual, Digest)
	}
	var pack Pack
	if err := json.Unmarshal(data, &pack); err != nil {
		return nil, err
	}
	if pack.FormatVersion != 1 || pack.Revision != Revision {
		return nil, fmt.Errorf("unsupported Java POF manifest format %d revision %q", pack.FormatVersion, pack.Revision)
	}
	return &pack, nil
}

// Frame returns the exact externalized bytes of a pinned Java fixture.
func Frame(id string) ([]byte, error) {
	pack, err := Load()
	if err != nil {
		return nil, err
	}
	for _, v := range pack.Vectors {
		if v.ID == id {
			return hex.DecodeString(v.FramedHex)
		}
	}
	return nil, fmt.Errorf("unknown POF fixture %q", id)
}
