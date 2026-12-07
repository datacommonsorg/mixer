// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package remote

import (
	"testing"

	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestUpdateNodeRequestNextToken(t *testing.T) {
	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}
	wrongTypeToken, err := util.EncodeProto(&pbv2.Pagination{
		Info: []*pbv2.Pagination_DataSourceInfo{{
			Id: "remote",
			DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
				SpannerInfo: &pbv2.SpannerInfo{Offset: 10},
			},
		}},
	})
	if err != nil {
		t.Fatalf("util.EncodeProto() error = %v", err)
	}

	for _, c := range []struct {
		req             *pbv2.NodeRequest
		id              string
		wantNextToken   string
		wantIsExhausted bool
		wantCode        codes.Code
	}{
		{
			&pbv2.NodeRequest{},
			"remote",
			"",
			false,
			codes.OK,
		},
		{
			// Token holding entries for other sources only: this source finished
			// on an earlier page.
			&pbv2.NodeRequest{
				NextToken: "H4sIAAAAAAAA/+Li5+IoLkjMy0stMpRi5uhQRxIwkmLmeMEOAAAA//8BAAD//6VaKZYiAAAA",
			},
			"remote",
			"H4sIAAAAAAAA/+Li5+IoLkjMy0stMpRi5uhQRxIwkmLmeMEOAAAA//8BAAD//6VaKZYiAAAA",
			true,
			codes.OK,
		},
		{
			// Token holding a cursor for this source.
			&pbv2.NodeRequest{
				NextToken: "H4sIAAAAAAAA/+Li5+IoLkjMy0stMpRi5uhQ55Lh4kjKTC9JTMpJFRLg4uNiyU6tNBJi42ASYJLgQlJuJMXM8YKdS4qLrSg1N78kVUmgJLW4RKG4pCgzL10hMy8tHwAAAP//AQAA///cX0j1XAAAAA==",
			},
			"remote",
			"test string info",
			false,
			codes.OK,
		},
		{
			// Token with a non-StringInfo oneof for remote returns InvalidArgument.
			&pbv2.NodeRequest{
				NextToken: wrongTypeToken,
			},
			"remote",
			wrongTypeToken,
			false,
			codes.InvalidArgument,
		},
	} {
		isExhausted, err := updateNodeRequestNextToken(c.req, c.id)
		if gotCode := status.Code(err); gotCode != c.wantCode {
			t.Errorf("updateNodeRequestNextToken(%v, %v) code = %v, want %v (err: %v)", c.req, c.id, gotCode, c.wantCode, err)
		}
		if isExhausted != c.wantIsExhausted {
			t.Errorf("updateNodeRequestNextToken(%v, %v) = %t, want %t", c.req, c.id, isExhausted, c.wantIsExhausted)
		}
		if diff := cmp.Diff(c.req.GetNextToken(), c.wantNextToken, cmpOpts); diff != "" {
			t.Errorf("updateNodeRequestNextToken(%v, %v) got nextToken diff: %s", c.req, c.id, diff)
		}
	}
}

func TestUpdateNodeResponseNextToken(t *testing.T) {
	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}

	for _, c := range []struct {
		resp          *pbv2.NodeResponse
		id            string
		wantNextToken string
	}{
		{
			&pbv2.NodeResponse{},
			"remote",
			"",
		},
		{
			&pbv2.NodeResponse{
				NextToken: "test string info",
			},
			"remote",
			"H4sIAAAAAAAA/+KS4mIrSs3NL0lVEihJLS5RKC4pysxLV8jMS8sHAAAA//8BAAD//69wDuAcAAAA",
		},
	} {
		err := updateNodeResponseNextToken(c.resp, c.id)
		if err != nil {
			t.Errorf("Error running updateNodeResponseNextToken(%v, %v)", c.resp, c.id)
		}
		if diff := cmp.Diff(c.resp.GetNextToken(), c.wantNextToken, cmpOpts); diff != "" {
			t.Errorf("updateNodeResponseNextToken(%v, %v) got nextToken diff: %s", c.resp, c.id, diff)
		}
	}
}
