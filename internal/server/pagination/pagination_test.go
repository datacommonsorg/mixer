// Copyright 2022 Google LLC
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

package pagination

import (
	"math"
	"strings"
	"testing"

	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestDecode(t *testing.T) {
	for _, c := range []struct {
		info  *pbv1.PaginationInfo
		token string
	}{
		{
			// One entity scenario.
			&pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{
					{
						Cursors: []*pbv1.Cursor{
							{
								ImportGroup: 0,
								Page:        0,
								Item:        20,
							},
							{
								ImportGroup: 1,
								Page:        1,
								Item:        10,
							},
							{
								ImportGroup: 2,
								Page:        1,
								Item:        10,
							},
							{
								ImportGroup: 3,
								Page:        2,
								Item:        50,
							},
							{
								ImportGroup: 4,
								Page:        1,
								Item:        10,
							},
						},
					},
				},
			},
			"H4sIAAAAAAAA/+JSEWKSEBFi42AUYJTgEmLjYILSzAJMEkZCbBwsID4AAAD//wEAAP//htWoVyYAAAA=",
		},
		{
			// Multiple entity scenario.
			&pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{
					{
						Keys: []string{"geoId/05"},
						Cursors: []*pbv1.Cursor{
							{
								ImportGroup: 0,
								Page:        0,
								Item:        20,
							},
							{
								ImportGroup: 1,
								Page:        1,
								Item:        10,
							},
							{
								ImportGroup: 2,
								Page:        1,
								Item:        10,
							},
							{
								ImportGroup: 3,
								Page:        2,
								Item:        50,
							},
							{
								ImportGroup: 4,
								Page:        1,
								Item:        10,
							},
						},
					},
					{
						Keys: []string{"geoId/06"},
						Cursors: []*pbv1.Cursor{
							{
								ImportGroup: 0,
								Page:        5,
								Item:        200,
							},
							{
								ImportGroup: 1,
								Page:        8,
								Item:        100,
							},
							{
								ImportGroup: 2,
								Page:        7,
								Item:        150,
							},
							{
								ImportGroup: 3,
								Page:        15,
								Item:        60,
							},
							{
								ImportGroup: 4,
								Page:        4,
								Item:        40,
							},
						},
					},
				},
			},
			"H4sIAAAAAAAA/+LS4+JIT833TNE3MBVikhARYuNgFGCU4BJi42CC0swCTBJGQmwcLCA+lxFcvZkQqwCrxAlGsBYOiRQhdg4mAXaJaYxgPfwSNmA9LBIaAAAAAP//AQAA//82b3t4ZAAAAA==",
		},
	} {
		info, err := Decode(c.token)
		if err != nil {
			t.Errorf("Decode() got err %v", err)
			continue
		}
		if diff := cmp.Diff(info, c.info, protocmp.Transform()); diff != "" {
			t.Errorf("getScorePb() got diff score %v", diff)
		}
	}
}

func TestDecodeNextToken(t *testing.T) {
	for _, c := range []struct {
		info  *pbv2.Pagination
		token string
	}{
		{
			&pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{
								Offset: 5000,
							},
						},
					},
					{
						Id: "bigtable",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_BigtableInfo{
							BigtableInfo: &pbv1.PaginationInfo{
								CursorGroups: []*pbv1.CursorGroup{
									{
										Keys: []string{"geoId/05"},
										Cursors: []*pbv1.Cursor{
											{
												ImportGroup: 0,
												Page:        0,
												Item:        20,
											},
											{
												ImportGroup: 1,
												Page:        1,
												Item:        10,
											},
											{
												ImportGroup: 2,
												Page:        1,
												Item:        10,
											},
											{
												ImportGroup: 3,
												Page:        2,
												Item:        50,
											},
											{
												ImportGroup: 4,
												Page:        1,
												Item:        10,
											},
										},
									},
									{
										Keys: []string{"geoId/06"},
										Cursors: []*pbv1.Cursor{
											{
												ImportGroup: 0,
												Page:        5,
												Item:        200,
											},
											{
												ImportGroup: 1,
												Page:        8,
												Item:        100,
											},
											{
												ImportGroup: 2,
												Page:        7,
												Item:        150,
											},
											{
												ImportGroup: 3,
												Page:        15,
												Item:        60,
											},
											{
												ImportGroup: 4,
												Page:        4,
												Item:        40,
											},
										},
									},
								},
							},
						},
					},
				},
			},
			"H4sIAAAAAAAA/+Li42IvLkjMy0stkmLm6FDnKuDiSMpML0lMykkVSuHS4+JIT833TNE3MBVikhARYuNgFGCU4BJi42CC0swCTBJGQmwcLCA+lxFcvZkQqwCrxAlGsBYOiRQhdg4mAXaJaYxgPfwSNmA9LBIaAAAAAP//AQAA///R+sYdggAAAA=="},
	} {
		info, err := DecodeNextToken(c.token)
		if err != nil {
			t.Errorf("DecodeNextToken(%v) got err %v", c.token, err)
			continue
		}
		if diff := cmp.Diff(info, c.info, protocmp.Transform()); diff != "" {
			t.Errorf("DecodeNextToken(%v) got diff: %s", c.token, diff)
		}
	}
}

func TestDecode_InvalidInput(t *testing.T) {
	for _, token := range []string{"", "invalid-base64!!!", "aW52YWxpZC1nemlw"} {
		_, err := Decode(token)
		if err == nil {
			t.Errorf("Decode(%q) expected error, got nil", token)
			continue
		}
		st, ok := status.FromError(err)
		if !ok || st.Code() != codes.InvalidArgument {
			t.Errorf("Decode(%q) code = %v, want %v", token, st.Code(), codes.InvalidArgument)
		}
	}
}

func TestDecodeNextToken_InvalidInput(t *testing.T) {
	for _, token := range []string{"", "invalid-base64!!!", "aW52YWxpZC1nemlw", "SoME_veRy_L0ng_STrIng"} {
		_, err := DecodeNextToken(token)
		if err == nil {
			t.Errorf("DecodeNextToken(%q) expected error, got nil", token)
			continue
		}
		st, ok := status.FromError(err)
		if !ok || st.Code() != codes.InvalidArgument {
			t.Errorf("DecodeNextToken(%q) code = %v, want %v", token, st.Code(), codes.InvalidArgument)
		}
	}
}

func TestDecode_ZipBombAndOversizedLimits(t *testing.T) {
	// Create a small compressed token (~1 KB) that decompresses to maxPaginationTokenBytes + 1 bytes.
	zipBombPayload := make([]byte, maxPaginationTokenBytes+1)
	zipBombToken, err := util.ZipAndEncode(zipBombPayload)
	if err != nil {
		t.Fatalf("ZipAndEncode() unexpected error: %v", err)
	}
	// Create an uncompressible base64 string whose decoded length exceeds maxPaginationTokenBytes.
	oversizedRawToken := make([]byte, maxPaginationTokenBytes*2)
	for i := range oversizedRawToken {
		oversizedRawToken[i] = 'A'
	}

	for _, tc := range []struct {
		name  string
		token string
	}{
		{"zip_bomb", zipBombToken},
		{"oversized_encoded_string", string(oversizedRawToken)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Decode(tc.token); status.Code(err) != codes.InvalidArgument {
				t.Errorf("Decode(%s) status code = %v, want %v (err: %v)", tc.name, status.Code(err), codes.InvalidArgument, err)
			}
			if _, err := DecodeNextToken(tc.token); status.Code(err) != codes.InvalidArgument {
				t.Errorf("DecodeNextToken(%s) status code = %v, want %v (err: %v)", tc.name, status.Code(err), codes.InvalidArgument, err)
			}
		})
	}
}

func TestDecode_TamperedCursorValidation(t *testing.T) {
	deepRemote := &pbv1.PaginationInfo{}
	curr := deepRemote
	for i := 0; i <= maxRemotePaginationDepth+1; i++ {
		curr.RemotePaginationInfo = &pbv1.PaginationInfo{}
		curr = curr.RemotePaginationInfo
	}

	for _, tc := range []struct {
		name string
		info *pbv1.PaginationInfo
	}{
		{
			name: "negative_import_group",
			info: &pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{{Cursors: []*pbv1.Cursor{{ImportGroup: -1}}}},
			},
		},
		{
			name: "negative_page",
			info: &pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{{Cursors: []*pbv1.Cursor{{Page: -1}}}},
			},
		},
		{
			name: "negative_item",
			info: &pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{{Cursors: []*pbv1.Cursor{{Item: -1}}}},
			},
		},
		{
			name: "negative_offset",
			info: &pbv1.PaginationInfo{
				CursorGroups: []*pbv1.CursorGroup{{Cursors: []*pbv1.Cursor{{Offset: -1}}}},
			},
		},
		{
			name: "excessive_remote_nesting_depth",
			info: deepRemote,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token, err := util.EncodeProto(tc.info)
			if err != nil {
				t.Fatalf("EncodeProto() unexpected error: %v", err)
			}
			_, err = Decode(token)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("Decode(%s) status code = %v, want %v (err: %v)", tc.name, status.Code(err), codes.InvalidArgument, err)
			}
			checkSingleStatusMessage(t, err)
		})
	}
}

func TestDecodeNextToken_TamperedCursorValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		info *pbv2.Pagination
	}{
		{
			name: "negative_spanner_offset",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: -5},
						},
					},
				},
			},
		},
		{
			name: "spanner_offset_exceeds_max",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: MaxSpannerOffset + 1},
						},
					},
				},
			},
		},
		{
			name: "spanner_offset_max_int32",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: math.MaxInt32},
						},
					},
				},
			},
		},
		{
			name: "negative_nested_bigtable_item",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "bigtable",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_BigtableInfo{
							BigtableInfo: &pbv1.PaginationInfo{
								CursorGroups: []*pbv1.CursorGroup{{Cursors: []*pbv1.Cursor{{Item: -1}}}},
							},
						},
					},
				},
			},
		},
		{
			name: "missing_data_source_info_oneof",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id:             "bigtable",
						DataSourceInfo: nil,
					},
				},
			},
		},
		{
			name: "empty_data_source_id",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: 10},
						},
					},
				},
			},
		},
		{
			name: "duplicate_data_source_id",
			info: &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: 10},
						},
					},
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: 20},
						},
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token, err := util.EncodeProto(tc.info)
			if err != nil {
				t.Fatalf("EncodeProto() unexpected error: %v", err)
			}
			_, err = DecodeNextToken(token)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("DecodeNextToken(%s) status code = %v, want %v (err: %v)", tc.name, status.Code(err), codes.InvalidArgument, err)
			}
			checkSingleStatusMessage(t, err)
		})
	}

	// Also verify in-memory nil BigtableInfo (since proto.Marshal converts a nil
	// oneof submessage pointer into an empty submessage on the wire).
	err := validatePagination(&pbv2.Pagination{
		Info: []*pbv2.Pagination_DataSourceInfo{
			{
				Id: "bigtable",
				DataSourceInfo: &pbv2.Pagination_DataSourceInfo_BigtableInfo{
					BigtableInfo: nil,
				},
			},
		},
	})
	if err == nil {
		t.Error("validatePagination(nil BigtableInfo) = nil, want error")
	}
}

func TestDecodeNextToken_MaxSpannerOffsetAllowed(t *testing.T) {
	tests := []struct {
		name   string
		offset int32
	}{
		{name: "zero", offset: 0},
		{name: "exact_max", offset: MaxSpannerOffset},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want := &pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: tc.offset},
						},
					},
				},
			}
			token, err := util.EncodeProto(want)
			if err != nil {
				t.Fatalf("EncodeProto() unexpected error: %v", err)
			}
			got, err := DecodeNextToken(token)
			if err != nil {
				t.Fatalf("DecodeNextToken(%d) unexpected error: %v", tc.offset, err)
			}
			if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
				t.Errorf("DecodeNextToken(%d) mismatch (-want +got):\n%s", tc.offset, diff)
			}
		})
	}
}

func TestFindDataSourceInfo(t *testing.T) {
	spannerEntry := &pbv2.Pagination_DataSourceInfo{
		Id: "spanner",
		DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
			SpannerInfo: &pbv2.SpannerInfo{Offset: 100},
		},
	}
	legacyEntry := &pbv2.Pagination_DataSourceInfo{
		Id: "spanner-projects/p/instances/i/databases/d",
		DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
			SpannerInfo: &pbv2.SpannerInfo{Offset: 200},
		},
	}
	remoteEntry := &pbv2.Pagination_DataSourceInfo{
		Id: "remote",
		DataSourceInfo: &pbv2.Pagination_DataSourceInfo_StringInfo{
			StringInfo: "cursor",
		},
	}

	tests := []struct {
		name      string
		info      []*pbv2.Pagination_DataSourceInfo
		id        string
		legacyID  string
		want      *pbv2.Pagination_DataSourceInfo
		wantFound bool
		wantCode  codes.Code
	}{
		{
			name:      "exact logical id match",
			info:      []*pbv2.Pagination_DataSourceInfo{remoteEntry, spannerEntry},
			id:        "spanner",
			legacyID:  legacyEntry.Id,
			want:      spannerEntry,
			wantFound: true,
		},
		{
			name:      "legacy id fallback match",
			info:      []*pbv2.Pagination_DataSourceInfo{legacyEntry},
			id:        "spanner",
			legacyID:  legacyEntry.Id,
			want:      legacyEntry,
			wantFound: true,
		},
		{
			name:     "ambiguous token with both legacy and logical id rejected",
			info:     []*pbv2.Pagination_DataSourceInfo{legacyEntry, spannerEntry},
			id:       "spanner",
			legacyID: legacyEntry.Id,
			wantCode: codes.InvalidArgument,
		},
		{
			name:      "missing source returns not found",
			info:      []*pbv2.Pagination_DataSourceInfo{remoteEntry},
			id:        "spanner",
			legacyID:  legacyEntry.Id,
			wantFound: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, found, err := FindDataSourceInfo(&pbv2.Pagination{Info: tc.info}, tc.id, tc.legacyID)
			if gotCode := status.Code(err); gotCode != tc.wantCode {
				t.Fatalf("FindDataSourceInfo() code = %v, want %v (err: %v)", gotCode, tc.wantCode, err)
			}
			if tc.wantCode != codes.OK {
				checkSingleStatusMessage(t, err)
				return
			}
			if found != tc.wantFound {
				t.Fatalf("FindDataSourceInfo() found = %v, want %v", found, tc.wantFound)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("FindDataSourceInfo() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// checkSingleStatusMessage verifies that a decode error message starts with the
// "invalid pagination token: " prefix and contains no nested status text.
func checkSingleStatusMessage(t *testing.T, err error) {
	t.Helper()
	const prefix = "invalid pagination token: "
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, prefix) || strings.Contains(msg, "rpc error") {
		t.Errorf("status message = %q, want prefix %q and no nested status", msg, prefix)
	}
}
