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
	"math"
	"regexp"
	"strconv"
)

// rfc8259NumberPattern matches the exact JSON number grammar defined in RFC 8259 Section 6.
var rfc8259NumberPattern = regexp.MustCompile(`^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$`)

// ParseJSONObservationValue converts a raw observation value string into a value
// suitable for JSON marshaling while preserving exact significant figures.
//
// If raw is a finite number conforming to the RFC 8259 JSON number grammar
// (e.g., "1.50", "0.00120", "12345678901234567"), it returns json.Number(raw)
// so encoding/json emits the exact numeric token without stripping trailing zeros
// or losing precision beyond float64's 53-bit significand.
//
// If raw parses as a finite float64 but is not a valid RFC 8259 JSON number
// (e.g., "+1.5", ".50", "01.5"), it falls back to float64 so JSON marshaling
// still succeeds. Otherwise (non-numeric or NaN/Inf), it returns raw as a string.
func ParseJSONObservationValue(raw string) any {
	fl, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(fl) || math.IsInf(fl, 0) {
		return raw
	}
	if rfc8259NumberPattern.MatchString(raw) {
		return json.Number(raw)
	}
	return fl
}
