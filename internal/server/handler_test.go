// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	pb "github.com/datacommonsorg/mixer/internal/proto"
	"github.com/datacommonsorg/mixer/internal/server/datasources"
	"github.com/datacommonsorg/mixer/internal/server/dispatcher"
	"github.com/datacommonsorg/mixer/internal/server/resource"
	"github.com/datacommonsorg/mixer/internal/store"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

type versionTimestampProvider struct {
	timestamp time.Time
	err       error
	expired   bool
}

func (p *versionTimestampProvider) SpannerStalenessTimestamp() (time.Time, error) {
	return p.timestamp, p.err
}

func (p *versionTimestampProvider) IsStalenessTimestampExpired(ts time.Time) bool {
	return p.expired && ts.Equal(p.timestamp)
}

// spannerReadStatus holds the Spanner read status fields of the GetVersion JSON response.
type spannerReadStatus struct {
	Mode      string `json:"spannerReadMode"`
	Timestamp string `json:"spannerStalenessTimestamp"`
}

// Test: GetVersion reports the Spanner read mode and staleness timestamp.
// Situation: The Spanner provider is missing, has no pinned timestamp, has an active pinned timestamp, or has an expired pinned timestamp.
// Expectation: The JSON response has the matching spannerReadMode and spannerStalenessTimestamp, and omits fields that are unset.
func TestGetVersionSpannerReadStatus(t *testing.T) {
	ts := time.Date(2026, time.July, 29, 10, 21, 34, 123456000, time.UTC)
	const tsJSON = "2026-07-29T10:21:34.123456Z"

	for _, tc := range []struct {
		name     string
		provider SpannerStalenessTimestampProvider
		want     spannerReadStatus
	}{
		{
			name: "missing provider",
			want: spannerReadStatus{},
		},
		{
			name:     "no pinned timestamp",
			provider: &versionTimestampProvider{err: errors.New("timestamp unavailable")},
			want:     spannerReadStatus{Mode: "LIVE"},
		},
		{
			name:     "active pinned timestamp",
			provider: &versionTimestampProvider{timestamp: ts},
			want:     spannerReadStatus{Mode: "STALE_TIMESTAMP", Timestamp: tsJSON},
		},
		{
			name:     "expired pinned timestamp",
			provider: &versionTimestampProvider{timestamp: ts, expired: true},
			want:     spannerReadStatus{Mode: "EXPIRED_TIMESTAMP_LIVE_FALLBACK", Timestamp: tsJSON},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := newVersionTestServer(tc.provider).GetVersion(context.Background(), &pb.GetVersionRequest{})
			if err != nil {
				t.Fatalf("GetVersion() error = %v", err)
			}
			jsonResponse, err := protojson.Marshal(resp)
			if err != nil {
				t.Fatalf("protojson.Marshal() error = %v", err)
			}
			var got spannerReadStatus
			if err := json.Unmarshal(jsonResponse, &got); err != nil {
				t.Fatalf("json.Unmarshal() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("GetVersion() Spanner read status mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func newVersionTestServer(provider SpannerStalenessTimestampProvider) *Server {
	sources := datasources.NewDataSources(nil, nil)
	return &Server{
		store:                             &store.Store{},
		metadata:                          &resource.Metadata{},
		dispatcher:                        dispatcher.NewDispatcher(nil, sources),
		flags:                             nil,
		spannerStalenessTimestampProvider: provider,
	}
}

func TestDeprecatedPlaceRankingEndpointsReturnEmpty(t *testing.T) {
	ctx := context.Background()
	// Configure a remote Mixer so that any attempt to federate is recorded.
	transport := &mockRemoteTransport{}
	s := &Server{
		store:      &store.Store{},
		metadata:   &resource.Metadata{RemoteMixerDomain: "http://mock-remote"},
		httpClient: &http.Client{Transport: transport},
	}
	rankingsReq := &pb.GetLocationsRankingsRequest{
		PlaceType:    "County",
		WithinPlace:  "geoId/06",
		StatVarDcids: []string{"Count_Person"},
	}

	for _, tc := range []struct {
		name string
		call func() (proto.Message, error)
		want proto.Message
	}{
		{
			name: "GetLocationsRankings",
			call: func() (proto.Message, error) { return s.GetLocationsRankings(ctx, rankingsReq) },
			want: &pb.GetLocationsRankingsResponse{},
		},
		{
			name: "V2GetLocationsRankings",
			call: func() (proto.Message, error) { return s.V2GetLocationsRankings(ctx, rankingsReq) },
			want: &pb.GetLocationsRankingsResponse{},
		},
		{
			name: "GetRelatedLocations",
			call: func() (proto.Message, error) {
				return s.GetRelatedLocations(ctx, &pb.GetRelatedLocationsRequest{
					Dcid:         "geoId/06085",
					StatVarDcids: []string{"Count_Person"},
				})
			},
			want: &pb.GetRelatedLocationsResponse{},
		},
		// Requests with missing arguments also get an empty response, not an error.
		{
			name: "GetLocationsRankings empty request",
			call: func() (proto.Message, error) {
				return s.GetLocationsRankings(ctx, &pb.GetLocationsRankingsRequest{})
			},
			want: &pb.GetLocationsRankingsResponse{},
		},
		{
			name: "V2GetLocationsRankings empty request",
			call: func() (proto.Message, error) {
				return s.V2GetLocationsRankings(ctx, &pb.GetLocationsRankingsRequest{})
			},
			want: &pb.GetLocationsRankingsResponse{},
		},
		{
			name: "GetRelatedLocations empty request",
			call: func() (proto.Message, error) {
				return s.GetRelatedLocations(ctx, &pb.GetRelatedLocationsRequest{})
			},
			want: &pb.GetRelatedLocationsResponse{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport.lastPath = ""
			got, err := tc.call()
			if err != nil {
				t.Fatalf("%s() error = %v", tc.name, err)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("%s() unexpected diff (-want +got):\n%s", tc.name, diff)
			}
			if transport.lastPath != "" {
				t.Errorf("%s() called remote Mixer path %q, want no remote call", tc.name, transport.lastPath)
			}
		})
	}
}
