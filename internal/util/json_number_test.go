// Copyright 2026 Google LLC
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

package util

import (
	"encoding/json"
	"testing"
)

func TestParseJSONObservationValue(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		want     any
		wantJSON string
	}{
		{
			name:     "trailing zero preserved",
			raw:      "1.50",
			want:     json.Number("1.50"),
			wantJSON: "1.50",
		},
		{
			name:     "small decimal trailing zero preserved",
			raw:      "0.00120",
			want:     json.Number("0.00120"),
			wantJSON: "0.00120",
		},
		{
			name:     "high precision integer beyond float64 preserved",
			raw:      "12345678901234567",
			want:     json.Number("12345678901234567"),
			wantJSON: "12345678901234567",
		},
		{
			name:     "negative decimal with trailing zero",
			raw:      "-42.00",
			want:     json.Number("-42.00"),
			wantJSON: "-42.00",
		},
		{
			name:     "scientific notation preserved",
			raw:      "1.20e-5",
			want:     json.Number("1.20e-5"),
			wantJSON: "1.20e-5",
		},
		{
			name:     "zero with trailing zeros",
			raw:      "0.00",
			want:     json.Number("0.00"),
			wantJSON: "0.00",
		},
		{
			name:     "leading plus falls back to float64",
			raw:      "+1.5",
			want:     float64(1.5),
			wantJSON: "1.5",
		},
		{
			name:     "leading dot falls back to float64",
			raw:      ".50",
			want:     float64(0.5),
			wantJSON: "0.5",
		},
		{
			name:     "leading zero falls back to float64",
			raw:      "01.5",
			want:     float64(1.5),
			wantJSON: "1.5",
		},
		{
			name:     "NaN stays string",
			raw:      "NaN",
			want:     "NaN",
			wantJSON: `"NaN"`,
		},
		{
			name:     "Inf stays string",
			raw:      "Inf",
			want:     "Inf",
			wantJSON: `"Inf"`,
		},
		{
			name:     "non-numeric stays string",
			raw:      "N/A",
			want:     "N/A",
			wantJSON: `"N/A"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseJSONObservationValue(tc.raw)
			if got != tc.want {
				t.Fatalf("ParseJSONObservationValue(%q) = %#v (%T), want %#v (%T)", tc.raw, got, got, tc.want, tc.want)
			}
			marshaled, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("json.Marshal(%#v) error = %v", got, err)
			}
			if string(marshaled) != tc.wantJSON {
				t.Fatalf("json.Marshal(%#v) = %s, want %s", got, string(marshaled), tc.wantJSON)
			}
		})
	}
}
