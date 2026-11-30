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

package spanner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	cloudspanner "cloud.google.com/go/spanner"
	pb "github.com/datacommonsorg/mixer/internal/proto"
	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/server/dispatcher"
	"github.com/datacommonsorg/mixer/internal/server/sdmx/datacommons"
	v2 "github.com/datacommonsorg/mixer/internal/server/v2"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

func sdmxComponentConstraint(values ...string) *sdmxpb.SdmxComponentConstraint {
	predicates := make([]*sdmxpb.SdmxPredicate, 0, len(values))
	for _, value := range values {
		predicates = append(predicates, &sdmxpb.SdmxPredicate{Value: value})
	}
	return &sdmxpb.SdmxComponentConstraint{Predicates: predicates}
}

func sdmxContainedInPlaceConstraint(ancestor, childPlaceType string) *sdmxpb.SdmxComponentConstraint {
	return &sdmxpb.SdmxComponentConstraint{
		PropertyConstraints: map[string]*sdmxpb.SdmxPropertyConstraint{
			datacommons.PropertyContainedInPlace: {
				Predicates: []*sdmxpb.SdmxPredicate{{Value: ancestor}},
				Transitive: true,
			},
			datacommons.PropertyTypeOf: {Predicates: []*sdmxpb.SdmxPredicate{{Value: childPlaceType}}},
		},
	}
}

func TestReconstructObservationsUsesStoredFacetID(t *testing.T) {
	observations, err := reconstructObservations([]*rawObservation{
		{
			VariableMeasured: "Count_Person",
			ObservationAbout: "geoId/06",
			FacetId:          "stored-facet-id",
			ProvenanceID: cloudspanner.NullString{
				StringVal: "dc/base/test_import",
				Valid:     true,
			},
			DatesAndValues: []*spannerObservation{
				{Date: "2020", Value: "1"},
			},
			Facets: cloudspanner.NullJSON{
				Value: map[string]interface{}{
					"facetId":    "json-facet-id",
					"importName": "test_import",
				},
				Valid: true,
			},
		},
	})
	if err != nil {
		t.Fatalf("reconstructObservations() = %v", err)
	}

	if got, want := len(observations), 1; got != want {
		t.Fatalf("len(observations) = %d, want %d", got, want)
	}
	if got, want := observations[0].FacetId, "stored-facet-id"; got != want {
		t.Fatalf("observations[0].FacetId = %q, want %q", got, want)
	}
	if got, want := observations[0].ImportName, "test_import"; got != want {
		t.Fatalf("observations[0].ImportName = %q, want %q", got, want)
	}
	if got, want := observations[0].ProvenanceID, "dc/base/test_import"; got != want {
		t.Fatalf("observations[0].ProvenanceID = %q, want %q", got, want)
	}
}

func TestReconstructObservationsSortsDates(t *testing.T) {
	observations, err := reconstructObservations([]*rawObservation{
		{
			VariableMeasured: "Count_Person",
			ObservationAbout: "geoId/06",
			FacetId:          "stored-facet-id",
			DatesAndValues: []*spannerObservation{
				{Date: "2021", Value: "3"},
				{Date: "2019", Value: "1"},
				{Date: "2020", Value: "2"},
			},
		},
	})
	if err != nil {
		t.Fatalf("reconstructObservations() = %v", err)
	}

	got := observations[0].Observations
	want := []struct {
		date  string
		value string
	}{
		{date: "2019", value: "1"},
		{date: "2020", value: "2"},
		{date: "2021", value: "3"},
	}
	if len(got) != len(want) {
		t.Fatalf("len(Observations) = %d, want %d", len(got), len(want))
	}
	for i, expected := range want {
		if got[i].Date != expected.date || got[i].Value != expected.value {
			t.Errorf(
				"Observations[%d] = (%q, %q), want (%q, %q)",
				i,
				got[i].Date,
				got[i].Value,
				expected.date,
				expected.value,
			)
		}
	}
}

func TestReconstructObservationsAttributes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		attributes cloudspanner.NullJSON
		want       map[string]string
	}{
		{
			name: "missing attributes",
		},
		{
			name: "json null attributes",
			attributes: cloudspanner.NullJSON{
				Valid: true,
			},
		},
		{
			name: "empty attributes",
			attributes: cloudspanner.NullJSON{
				Value: map[string]interface{}{},
				Valid: true,
			},
		},
		{
			name: "string attributes",
			attributes: cloudspanner.NullJSON{
				Value: map[string]interface{}{
					"OBS_STATUS": "A",
					"UNIT_MULT":  "6",
				},
				Valid: true,
			},
			want: map[string]string{
				"OBS_STATUS": "A",
				"UNIT_MULT":  "6",
			},
		},
		{
			name: "convert scalar attributes and skip nested values",
			attributes: cloudspanner.NullJSON{
				Value: map[string]interface{}{
					"BOOL_VALUE":   true,
					"FLOAT_VALUE":  float64(1.5),
					"INT_VALUE":    int64(6),
					"NIL_VALUE":    nil,
					"ARRAY_VALUE":  []interface{}{"skip"},
					"OBJECT_VALUE": map[string]interface{}{"skip": "me"},
					"STRING_VALUE": "keep",
				},
				Valid: true,
			},
			want: map[string]string{
				"BOOL_VALUE":   "true",
				"FLOAT_VALUE":  "1.5",
				"INT_VALUE":    "6",
				"STRING_VALUE": "keep",
			},
		},
		{
			name: "only skipped attributes",
			attributes: cloudspanner.NullJSON{
				Value: map[string]interface{}{
					"NIL_VALUE":    nil,
					"ARRAY_VALUE":  []interface{}{"skip"},
					"OBJECT_VALUE": map[string]interface{}{"skip": "me"},
				},
				Valid: true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observations, err := reconstructObservations([]*rawObservation{
				{
					VariableMeasured: "Count_Person",
					ObservationAbout: "geoId/06",
					FacetId:          "stored-facet-id",
					ProvenanceID: cloudspanner.NullString{
						StringVal: "dc/base/test_import",
						Valid:     true,
					},
					DatesAndValues: []*spannerObservation{
						{Date: "2020", Value: "1", Attributes: tc.attributes},
					},
				},
			})
			if err != nil {
				t.Fatalf("reconstructObservations() = %v", err)
			}
			got := observations[0].Observations[0].Attributes
			if len(tc.want) == 0 {
				if got != nil {
					t.Fatalf("Attributes = %v, want nil", got)
				}
				return
			}
			if len(got) != len(tc.want) {
				t.Fatalf("Attributes = %v, want %v", got, tc.want)
			}
			for key, wantValue := range tc.want {
				if gotValue := got[key]; gotValue != wantValue {
					t.Fatalf("Attributes[%q] = %q, want %q", key, gotValue, wantValue)
				}
			}
		})
	}
}

func TestReconstructObservationsInvalidAttributes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		attributes cloudspanner.NullJSON
		want       string
	}{
		{
			name: "top level non object",
			attributes: cloudspanner.NullJSON{
				Value: "not-an-object",
				Valid: true,
			},
			want: "attributes JSON must be an object",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := reconstructObservations([]*rawObservation{
				{
					VariableMeasured: "Count_Person",
					ObservationAbout: "geoId/06",
					FacetId:          "stored-facet-id",
					ProvenanceID: cloudspanner.NullString{
						StringVal: "dc/base/test_import",
						Valid:     true,
					},
					DatesAndValues: []*spannerObservation{
						{Date: "2020", Value: "1", Attributes: tc.attributes},
					},
				},
			})
			if err == nil {
				t.Fatal("reconstructObservations() expected error, got nil")
			}
			if got := err.Error(); !strings.Contains(got, tc.want) {
				t.Fatalf("reconstructObservations() error = %q, want substring %q", got, tc.want)
			}
		})
	}
}

func TestPointStatJSONOmitsMissingAttributes(t *testing.T) {
	jsonBytes, err := protojson.Marshal(&pb.PointStat{Date: "2020"})
	if err != nil {
		t.Fatalf("protojson.Marshal() = %v", err)
	}
	if got := string(jsonBytes); strings.Contains(got, "attributes") {
		t.Fatalf("protojson.Marshal() = %s, want no attributes field", got)
	}

	jsonBytes, err = protojson.Marshal(&pb.PointStat{
		Date: "2020",
		Attributes: map[string]string{
			"OBS_STATUS": "A",
		},
	})
	if err != nil {
		t.Fatalf("protojson.Marshal() = %v", err)
	}
	if got := string(jsonBytes); !strings.Contains(got, `"attributes":{"OBS_STATUS":"A"}`) {
		t.Fatalf("protojson.Marshal() = %s, want attributes object", got)
	}
}

func TestDateValueToPointStatPreservesRawValue(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantFloat float64
	}{
		{name: "trailing zero", raw: "1.50", wantFloat: 1.5},
		{name: "small decimal trailing zero", raw: "0.00120", wantFloat: 0.0012},
		{name: "high precision integer", raw: "12345678901234567", wantFloat: 12345678901234568},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ps, err := dateValueToPointStat(&DateValue{Date: "2020", Value: tc.raw})
			if err != nil {
				t.Fatalf("dateValueToPointStat(%q) error = %v", tc.raw, err)
			}
			if ps.GetValue() != tc.wantFloat {
				t.Errorf("GetValue() = %v, want %v", ps.GetValue(), tc.wantFloat)
			}
			if ps.RawValue == nil || ps.GetRawValue() != tc.raw {
				t.Errorf("GetRawValue() = %q (ptr=%v), want %q", ps.GetRawValue(), ps.RawValue, tc.raw)
			}
			jsonBytes, err := protojson.Marshal(ps)
			if err != nil {
				t.Fatalf("protojson.Marshal() = %v", err)
			}
			wantField := fmt.Sprintf(`"rawValue":"%s"`, tc.raw)
			if got := string(jsonBytes); !strings.Contains(got, wantField) {
				t.Errorf("protojson.Marshal() = %s, want substring %s", got, wantField)
			}
		})
	}
}

func TestPointStatJSONOmitsMissingRawValue(t *testing.T) {
	jsonBytes, err := protojson.Marshal(&pb.PointStat{
		Date:  "2020",
		Value: proto.Float64(1.5),
	})
	if err != nil {
		t.Fatalf("protojson.Marshal() = %v", err)
	}
	if got := string(jsonBytes); strings.Contains(got, "rawValue") {
		t.Fatalf("protojson.Marshal() = %s, want no rawValue field", got)
	}
}

func TestGetObservationsContainedInPlaceInvalidArgsReturnEmpty(t *testing.T) {
	for _, tc := range []struct {
		name             string
		variables        []string
		containedInPlace *v2.ContainedInPlace
	}{
		{
			name:      "nil contained in place",
			variables: []string{"Count_Person"},
		},
		{
			name: "empty variables",
			containedInPlace: &v2.ContainedInPlace{
				Ancestor:       "geoId/06",
				ChildPlaceType: "County",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &spannerDatabaseClient{}

			observations, err := client.GetObservationsContainedInPlace(
				context.Background(),
				tc.variables,
				tc.containedInPlace,
				"",
			)
			if err != nil {
				t.Fatalf("GetObservationsContainedInPlace() returned error: %v", err)
			}
			if got := len(observations); got != 0 {
				t.Fatalf("len(observations) = %d, want 0", got)
			}
		})
	}
}

func TestCoreQueryBuildersDeduplicateParameters(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	variables := []string{"var2", "var1", "var2"}
	entities := []string{"geoId/10", "geoId/06", "geoId/10"}
	statements := map[string]*cloudspanner.Statement{}
	statements["observations"], err = queryBuilder.GetObservationsQuery(variables, entities, "")
	if err != nil {
		t.Fatalf("GetObservationsQuery() error = %v", err)
	}
	statements["contained in place"], err = queryBuilder.GetObservationsContainedInPlaceQuery(
		variables,
		&v2.ContainedInPlace{Ancestor: "geoId/06", ChildPlaceType: "County"},
		"",
	)
	if err != nil {
		t.Fatalf("GetObservationsContainedInPlaceQuery() error = %v", err)
	}
	statements["variable existence"], err = queryBuilder.GetStatVarsByEntityQuery(variables, entities)
	if err != nil {
		t.Fatalf("GetStatVarsByEntityQuery() error = %v", err)
	}

	wantVariables := []string{"var1", "var2"}
	for name, stmt := range statements {
		if diff := cmp.Diff(wantVariables, stmt.Params["variables"]); diff != "" {
			t.Errorf("%s variables mismatch (-want +got):\n%s", name, diff)
		}
	}

	wantEntities := []string{"geoId/06", "geoId/10"}
	for _, name := range []string{"observations", "variable existence"} {
		if diff := cmp.Diff(wantEntities, statements[name].Params["entities"]); diff != "" {
			t.Errorf("%s entities mismatch (-want +got):\n%s", name, diff)
		}
	}
}

func TestContainedInPlaceSelectsAccessPathByPlaceTypeAndUniqueVariableCount(t *testing.T) {
	const (
		variableSeekHint = "FORCE_INDEX=_BASE_TABLE"
		entityScanHint   = "FORCE_INDEX=TimeSeriesByEntity1, SEEKABLE_KEY_SIZE=1"
	)

	for _, tc := range []struct {
		name                 string
		variables            []string
		date                 string
		queryConfig          QueryConfig
		childPlaceType       string
		wantEntityScan       bool
		wantAncestorFirstCTE bool
	}{
		{
			name:           "disabled",
			variables:      []string{"var1", "var2", "var3"},
			queryConfig:    QueryConfig{},
			childPlaceType: "County",
		},
		{
			name:      "configured type below threshold",
			variables: []string{"var1", "var2"},
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "County",
		},
		{
			name:      "duplicates do not reach threshold",
			variables: []string{"var1", "var2", "var2"},
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "County",
		},
		{
			name:      "unconfigured type at threshold",
			variables: []string{"var1", "var2", "var3"},
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"Place"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "Country",
		},
		{
			name:      "configured type with disabled threshold",
			variables: []string{"var1", "var2", "var3"},
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
			},
			childPlaceType: "County",
		},
		{
			name:      "all dates at threshold",
			variables: []string{"var1", "var2", "var3"},
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "County",
			wantEntityScan: true,
		},
		{
			name:      "latest at threshold",
			variables: []string{"var1", "var2", "var3"},
			date:      "latest",
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "County",
			wantEntityScan: true,
		},
		{
			name:      "exact date at threshold",
			variables: []string{"var1", "var2", "var3"},
			date:      "2020",
			queryConfig: QueryConfig{
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType: "County",
			wantEntityScan: true,
		},
		{
			name:      "ancestor first at threshold",
			variables: []string{"var1", "var2", "var3"},
			queryConfig: QueryConfig{
				ContainedInPlaceAncestorFirstTypes:             []string{"Place"},
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"Place"},
				ContainedInPlaceEntityScanMinVariables:         3,
			},
			childPlaceType:       "Place",
			wantEntityScan:       true,
			wantAncestorFirstCTE: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), tc.queryConfig)
			if err != nil {
				t.Fatal(err)
			}
			stmt, err := queryBuilder.GetObservationsContainedInPlaceQuery(
				tc.variables,
				&v2.ContainedInPlace{Ancestor: "geoId/06", ChildPlaceType: tc.childPlaceType},
				tc.date,
			)
			if err != nil {
				t.Fatal(err)
			}

			if got := strings.Contains(stmt.SQL, entityScanHint); got != tc.wantEntityScan {
				t.Errorf("entity scan hint present = %t, want %t\nSQL:\n%s", got, tc.wantEntityScan, stmt.SQL)
			}
			if got := strings.Contains(stmt.SQL, variableSeekHint); got == tc.wantEntityScan {
				t.Errorf("variable seek hint present = %t, want %t\nSQL:\n%s", got, !tc.wantEntityScan, stmt.SQL)
			}
			ancestorFirstCTE := "FROM Edge contained\n\t\t\tJOIN@{FORCE_JOIN_ORDER=TRUE} Edge typed"
			if got := strings.Contains(stmt.SQL, ancestorFirstCTE); got != tc.wantAncestorFirstCTE {
				t.Errorf("ancestor-first CTE present = %t, want %t\nSQL:\n%s", got, tc.wantAncestorFirstCTE, stmt.SQL)
			}
		})
	}
}

func TestContainedInPlaceUsesEmulatorCompatibleHints(t *testing.T) {
	tableConfig := DefaultTableConfig()
	tableConfig.spannerEmulatorCompatibility = true
	queryBuilder, err := NewObservationQueryBuilder(tableConfig, QueryConfig{
		ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"Country"},
		ContainedInPlaceEntityScanMinVariables:         2,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, date := range []string{"", "latest", "2020"} {
		stmt, err := queryBuilder.GetObservationsContainedInPlaceQuery(
			[]string{"var1", "var2"},
			&v2.ContainedInPlace{Ancestor: "Earth", ChildPlaceType: "Country"},
			date,
		)
		if err != nil {
			t.Fatal(err)
		}
		for _, unsupportedHint := range []string{"SCAN_METHOD=COLUMNAR", "EXECUTION_METHOD=BATCH"} {
			if strings.Contains(stmt.SQL, unsupportedHint) {
				t.Errorf("date %q SQL contains unsupported emulator hint %q:\n%s", date, unsupportedHint, stmt.SQL)
			}
		}
		if !strings.Contains(stmt.SQL, "FORCE_INDEX=TimeSeriesByEntity1") {
			t.Errorf("date %q SQL does not retain the selected entity-scan access path:\n%s", date, stmt.SQL)
		}
		if strings.Contains(stmt.SQL, "SEEKABLE_KEY_SIZE") {
			t.Errorf("date %q SQL contains unsupported emulator hint SEEKABLE_KEY_SIZE:\n%s", date, stmt.SQL)
		}
	}
}

func TestQueriesUseEmulatorCompatibleHints(t *testing.T) {
	const nullFilteredIndexBypass = "spanner_emulator.disable_query_null_filtered_index_check=true"
	for _, emulator := range []bool{false, true} {
		tableConfig := DefaultTableConfig()
		tableConfig.spannerEmulatorCompatibility = emulator
		queryBuilder, err := NewObservationQueryBuilder(tableConfig, QueryConfig{})
		if err != nil {
			t.Fatal(err)
		}

		// Date-filtered observation queries use SCAN_METHOD=COLUMNAR and
		// EXECUTION_METHOD=BATCH, both of which the emulator rejects.
		for _, variables := range [][]string{{"var1"}, nil} {
			stmt, err := queryBuilder.GetObservationsQuery(variables, []string{"geoId/06"}, "2020")
			if err != nil {
				t.Fatal(err)
			}
			for _, hint := range []string{"SCAN_METHOD=COLUMNAR", "EXECUTION_METHOD=BATCH"} {
				if got := strings.Contains(stmt.SQL, hint); got == emulator {
					t.Errorf("emulator=%t variables=%v: %s hint present = %t\nSQL:\n%s", emulator, variables, hint, got, stmt.SQL)
				}
			}
		}

		// Queries that force the NULL_FILTERED entity2/entity3 indexes need the
		// emulator bypass hint, and only in the emulator.
		var nullFilteredStatements []*cloudspanner.Statement
		for _, input := range []struct{ variables, entities []string }{
			{[]string{"var1"}, []string{"geoId/06"}},
			{[]string{"var1"}, nil},
			{nil, []string{"geoId/06"}},
		} {
			stmt, err := queryBuilder.GetStatVarsByEntityQuery(input.variables, input.entities)
			if err != nil {
				t.Fatal(err)
			}
			nullFilteredStatements = append(nullFilteredStatements, stmt)
		}
		groupStmt, err := queryBuilder.GetGroupPlaceExistenceQuery([]string{"dc/g/Root"}, []string{"geoId/06"}, "linkedMemberOf")
		if err != nil {
			t.Fatal(err)
		}
		nullFilteredStatements = append(nullFilteredStatements, groupStmt)
		filteredSVGStmt, err := queryBuilder.GetFilteredSVGChildrenQuery(templateSVG, "dc/g/Root", []string{"geoId/06", "geoId/08"}, "", 2, false)
		if err != nil {
			t.Fatal(err)
		}
		nullFilteredStatements = append(nullFilteredStatements, filteredSVGStmt)
		for _, stmt := range nullFilteredStatements {
			if got := strings.Contains(stmt.SQL, nullFilteredIndexBypass); got != emulator {
				t.Errorf("emulator=%t: null-filtered index bypass present = %t\nSQL:\n%s", emulator, got, stmt.SQL)
			}
		}

		// The emulator rejects HASH_JOIN_BUILD_SIDE, so it runs the plain hash join.
		if got := strings.Contains(filteredSVGStmt.SQL, "HASH_JOIN_BUILD_SIDE=BUILD_RIGHT"); got == emulator {
			t.Errorf("emulator=%t: HASH_JOIN_BUILD_SIDE present = %t\nSQL:\n%s", emulator, got, filteredSVGStmt.SQL)
		}
	}
}

func TestEntityScanThresholdDoesNotAffectDirectObservations(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{
		ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"County"},
		ContainedInPlaceEntityScanMinVariables:         1,
	})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := queryBuilder.GetObservationsQuery([]string{"var1"}, []string{"geoId/06"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stmt.SQL, "SEEKABLE_KEY_SIZE") {
		t.Errorf("direct observation SQL unexpectedly contains contained-in-place access hint:\n%s", stmt.SQL)
	}
}

func TestNewQueryBuilderUsesSharedQueryConfig(t *testing.T) {
	for _, emulator := range []bool{false, true} {
		opts := &SpannerClientOptions{
			QueryConfig: QueryConfig{
				ContainedInPlaceAncestorFirstTypes:             []string{"Place"},
				ContainedInPlacePreferTimeSeriesScanPlaceTypes: []string{"Place"},
				ContainedInPlaceEntityScanMinVariables:         50,
			},
			SpannerEmulatorCompatibility: emulator,
		}
		queryConfig, queryBuilder, err := newQueryBuilder(opts, DefaultTableConfig())
		if err != nil {
			t.Fatal(err)
		}
		want := opts.QueryConfig
		want.SpannerEmulatorCompatibility = emulator
		if diff := cmp.Diff(want, queryConfig); diff != "" {
			t.Errorf("emulator=%t: client query config mismatch (-want +got):\n%s", emulator, diff)
		}
		if diff := cmp.Diff(want, queryBuilder.queryConfig); diff != "" {
			t.Errorf("emulator=%t: query builder config mismatch (-want +got):\n%s", emulator, diff)
		}
		if got := queryBuilder.tableConfig.spannerEmulatorCompatibility; got != emulator {
			t.Errorf("emulator=%t: table config emulator compatibility = %t", emulator, got)
		}
	}
}

func TestValidateObservationsRequiresProvenance(t *testing.T) {
	for _, tc := range []struct {
		name       string
		provenance cloudspanner.NullString
	}{
		{
			name: "null provenance",
		},
		{
			name: "empty provenance",
			provenance: cloudspanner.NullString{
				Valid: true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observations, err := reconstructObservations([]*rawObservation{
				{
					VariableMeasured: "Count_Person",
					ObservationAbout: "geoId/06",
					FacetId:          "stored-facet-id",
					ProvenanceID:     tc.provenance,
					DatesAndValues: []*spannerObservation{
						{Date: "2020", Value: "1"},
					},
					Facets: cloudspanner.NullJSON{
						Value: map[string]interface{}{
							"importName": "test_import",
						},
						Valid: true,
					},
				},
			})
			if err != nil {
				t.Fatalf("reconstructObservations() = %v", err)
			}
			err = validateObservations(observations)
			if err == nil {
				t.Fatal("validateObservations() expected error, got nil")
			}
			if got, want := err.Error(), `observation missing provenance: variable="Count_Person" entity="geoId/06" facet_id="stored-facet-id"`; got != want {
				t.Fatalf("validateObservations() error = %q, want %q", got, want)
			}
		})
	}
}

func TestObservationResponseIncludesProvenanceID(t *testing.T) {
	observations, err := reconstructObservations([]*rawObservation{
		{
			VariableMeasured: "Count_Person",
			ObservationAbout: "geoId/06",
			FacetId:          "stored-facet-id",
			ProvenanceID: cloudspanner.NullString{
				StringVal: "dc/base/test_import",
				Valid:     true,
			},
			DatesAndValues: []*spannerObservation{
				{Date: "2020", Value: "1"},
			},
		},
	})
	if err != nil {
		t.Fatalf("reconstructObservations() = %v", err)
	}

	if err := validateObservations(observations); err != nil {
		t.Fatalf("validateObservations() = %v", err)
	}

	resp := generateObsResponse(
		&pbv2.DcidOrExpression{Dcids: []string{"Count_Person"}},
		observations,
		true,  /* includeObs */
		true,  /* includeObsMetadata */
		false, /* shouldFilterInferiorFacets */
	)
	facet := resp.Facets["stored-facet-id"]
	if facet == nil {
		t.Fatal(`resp.Facets["stored-facet-id"] = nil`)
		return
	}
	if got, want := facet.ProvenanceId, "dc/base/test_import"; got != want {
		t.Fatalf("facet.ProvenanceId = %q, want %q", got, want)
	}
}

func TestGetSdmxObservationsNilRequestReturnsError(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxObservations(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxObservations() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX data request cannot be nil"; got != want {
		t.Fatalf("GetSdmxObservations() message = %q, want %q", got, want)
	}
}

func TestGetSdmxObservationsNilConstraintsReturnsError(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxObservations(context.Background(), &sdmxpb.SdmxDataQuery{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxObservations() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX data request constraints cannot be nil"; got != want {
		t.Fatalf("GetSdmxObservations() message = %q, want %q", got, want)
	}
}

func TestGetSdmxObservationsRejectsInvalidVariableMeasured(t *testing.T) {
	tests := []struct {
		name       string
		constraint *sdmxpb.SdmxComponentConstraint
		want       string
	}{
		{
			name: "nil constraint list",
			want: "missing required SDMX component filter variableMeasured",
		},
		{
			name:       "empty value list",
			constraint: &sdmxpb.SdmxComponentConstraint{},
			want:       "missing required SDMX component filter variableMeasured",
		},
		{
			name:       "blank value",
			constraint: sdmxComponentConstraint(" "),
			want:       "SDMX component filter \"variableMeasured\" contains an empty value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &spannerDatabaseClient{}
			_, err := client.GetSdmxObservations(context.Background(), &sdmxpb.SdmxDataQuery{
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: tt.constraint,
				},
			})
			if err == nil {
				t.Fatal("GetSdmxObservations() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("GetSdmxObservations() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.want {
				t.Fatalf("GetSdmxObservations() message = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPrepareSdmxObservationsQuery(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	constraints := map[string]*sdmxpb.SdmxComponentConstraint{
		datacommons.ComponentVariableMeasured:  sdmxComponentConstraint("var2", "var1", "var2"),
		"destinationCountry":                   sdmxComponentConstraint("country/CAN", "country/MEX"),
		"sourceCountry":                        sdmxComponentConstraint("country/USA", "country/IND"),
		datacommons.ComponentUnit:              sdmxComponentConstraint("Count", "Percent"),
		datacommons.ComponentMeasurementMethod: sdmxComponentConstraint("Census", "Survey"),
		datacommons.ComponentObservationPeriod: sdmxComponentConstraint("P1Y", "P1M"),
		datacommons.ComponentProvenance:        sdmxComponentConstraint("dc/base/one", "dc/base/two"),
		datacommons.ComponentFacetID:           sdmxComponentConstraint("facet", "alternate-facet"),
	}

	prepared, err := prepareSdmxObservationsQuery(
		context.Background(),
		constraints,
		func(_ context.Context, ids []string, arc *v2.Arc, pageSize int, offset int) (map[string][]*Edge, error) {
			if diff := cmp.Diff([]string{"var1", "var2"}, ids); diff != "" {
				t.Fatalf("GetNodeEdgesByID() ids mismatch (-want +got):\n%s", diff)
			}
			if arc == nil || !arc.Out || arc.SingleProp != "observationProperties" {
				t.Fatalf("GetNodeEdgesByID() arc = %+v, want outgoing observationProperties", arc)
			}
			if pageSize != minObservationPropertiesPageSize {
				t.Fatalf("GetNodeEdgesByID() pageSize = %d, want %d", pageSize, minObservationPropertiesPageSize)
			}
			if offset != 0 {
				t.Fatalf("GetNodeEdgesByID() offset = %d, want 0", offset)
			}
			return map[string][]*Edge{
				"var1": observationPropertiesEdges("sourceCountry", "destinationCountry"),
				"var2": observationPropertiesEdges("destinationCountry", "sourceCountry"),
			}, nil
		},
		queryBuilder,
	)
	if err != nil {
		t.Fatalf("prepareSdmxObservationsQuery() error = %v", err)
	}

	wantShape := sdmxDataShape([]string{"destinationCountry", "sourceCountry"})
	if diff := cmp.Diff(wantShape, prepared.shape, protocmp.Transform()); diff != "" {
		t.Fatalf("prepareSdmxObservationsQuery() shape mismatch (-want +got):\n%s", diff)
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		"destinationCountry": "entity1",
		"sourceCountry":      "entity2",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, prepared.observationPropertyToEntitySlot); diff != "" {
		t.Fatalf("prepareSdmxObservationsQuery() entity slots mismatch (-want +got):\n%s", diff)
	}
	wantParams := map[string]interface{}{
		datacommons.ComponentVariableMeasured: []string{"var1", "var2"},
		"filter_entity1":                      []string{"country/CAN", "country/MEX"},
		"filter_entity2":                      []string{"country/USA", "country/IND"},
		"filter_unit":                         []string{"Count", "Percent"},
		"filter_measurement_method":           []string{"Census", "Survey"},
		"filter_observation_period":           []string{"P1Y", "P1M"},
		"filter_provenance":                   []string{"dc/base/one", "dc/base/two"},
		"filter_facet_id":                     []string{"facet", "alternate-facet"},
	}
	if diff := cmp.Diff(wantParams, prepared.statement.Params); diff != "" {
		t.Fatalf("prepareSdmxObservationsQuery() params mismatch (-want +got):\n%s", diff)
	}
	if !strings.Contains(prepared.statement.SQL, "t.variable_measured IN UNNEST(@variableMeasured)") {
		t.Fatalf("prepareSdmxObservationsQuery() SQL does not parameterize variableMeasured:\n%s", prepared.statement.SQL)
	}
	if strings.Contains(prepared.statement.SQL, `t.variable_measured =`) {
		t.Fatalf("prepareSdmxObservationsQuery() SQL contains a variableMeasured literal branch:\n%s", prepared.statement.SQL)
	}

	interpolatedSQL := InterpolateSQL(prepared.statement)
	for _, fragment := range []string{
		`t.variable_measured IN ('var1','var2') AND t.entity1 IN ('country/CAN','country/MEX')`,
		`t.entity2 IN ('country/USA','country/IND')`,
		`t.facet_id IN ('facet','alternate-facet')`,
		`t.measurement_method IN ('Census','Survey')`,
		`t.observation_period IN ('P1Y','P1M')`,
		`t.provenance IN ('dc/base/one','dc/base/two')`,
		`t.unit IN ('Count','Percent')`,
	} {
		if !strings.Contains(interpolatedSQL, fragment) {
			t.Errorf("prepareSdmxObservationsQuery() SQL does not contain %q:\n%s", fragment, interpolatedSQL)
		}
	}
	if strings.Contains(prepared.statement.SQL, "remote_places") {
		t.Fatalf("prepareSdmxObservationsQuery() local-only SQL contains remote places parameter:\n%s", prepared.statement.SQL)
	}
}

func TestPrepareSdmxObservationsQueryWithRemoteContainedInPlace(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	relation := datacommons.ContainedInPlaceConstraint{Ancestor: "country/USA", ChildPlaceType: "State"}
	constraints := map[string]*sdmxpb.SdmxComponentConstraint{
		datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Migration"),
		"containedAncestor0":                  sdmxComponentConstraint("country/CAN"),
		"sourceCountry":                       sdmxContainedInPlaceConstraint(relation.Ancestor, relation.ChildPlaceType),
	}
	ctx := dispatcher.WithSdmxContainedInPlaceToRemoteDCIDs(
		context.Background(),
		dispatcher.SdmxContainedInPlaceToRemoteDCIDs{
			relation: {"country/MEX", "country/USA"},
		},
	)
	prepared, err := prepareSdmxObservationsQuery(
		ctx,
		constraints,
		func(_ context.Context, ids []string, arc *v2.Arc, pageSize int, offset int) (map[string][]*Edge, error) {
			return map[string][]*Edge{
				"Count_Migration": observationPropertiesEdges("containedAncestor0", "sourceCountry"),
			}, nil
		},
		queryBuilder,
	)
	if err != nil {
		t.Fatalf("prepareSdmxObservationsQuery() error = %v", err)
	}
	wantParams := map[string]interface{}{
		datacommons.ComponentVariableMeasured: []string{"Count_Migration"},
		"filter_entity1":                      []string{"country/CAN"},
		"containment_0_ancestor":              relation.Ancestor,
		"containment_0_child_place_type":      relation.ChildPlaceType,
		"containment_0_remote_places":         []string{"country/MEX", "country/USA"},
	}
	if diff := cmp.Diff(wantParams, prepared.statement.Params); diff != "" {
		t.Fatalf("prepareSdmxObservationsQuery() params mismatch (-want +got):\n%s", diff)
	}
	for _, fragment := range []string{
		"UNION DISTINCT",
		"FROM UNNEST(@containment_0_remote_places) AS place_id",
		"ON t.entity2 = anchor.place_id",
	} {
		if !strings.Contains(prepared.statement.SQL, fragment) {
			t.Errorf("prepareSdmxObservationsQuery() SQL does not contain %q:\n%s", fragment, prepared.statement.SQL)
		}
	}
}

func TestCompileSdmxConstraintsCanonicalizesObservationPropertyNames(t *testing.T) {
	compile := func(observationProperty string) *compiledSdmxConstraints {
		t.Helper()
		compiled, err := compileSdmxConstraints(
			map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Person"),
				observationProperty:                   sdmxComponentConstraint("country/USA"),
				datacommons.ComponentUnit:             sdmxComponentConstraint("Count"),
			},
			map[string]string{observationProperty: "entity1"},
		)
		if err != nil {
			t.Fatalf("compileSdmxConstraints() error = %v", err)
		}
		return compiled
	}

	beforeUnit := compile("aaaRegion")
	afterUnit := compile("zzzRegion")
	if diff := cmp.Diff(beforeUnit.where, afterUnit.where); diff != "" {
		t.Fatalf("compileSdmxConstraints() SQL depends on observation property name (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(beforeUnit.params, afterUnit.params); diff != "" {
		t.Fatalf("compileSdmxConstraints() params depend on observation property name (-want +got):\n%s", diff)
	}
	if got, want := beforeUnit.where, "t.variable_measured IN UNNEST(@variableMeasured) AND t.entity1 IN UNNEST(@filter_entity1) AND t.unit IN UNNEST(@filter_unit)"; got != want {
		t.Fatalf("compileSdmxConstraints() where = %q, want %q", got, want)
	}
}

func TestGetSdmxObservationsQueryCanonicalizesContainedInPlaceObservationPropertyNames(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	build := func(directComponent, containedComponent string) *cloudspanner.Statement {
		t.Helper()
		statement, err := queryBuilder.GetSdmxObservationsQuery(
			map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Migration"),
				directComponent:                       sdmxComponentConstraint("country/CAN"),
				containedComponent:                    sdmxContainedInPlaceConstraint("northamerica", "Country"),
			},
			map[string]string{
				directComponent:    "entity1",
				containedComponent: "entity2",
			},
			nil,
		)
		if err != nil {
			t.Fatalf("GetSdmxObservationsQuery() error = %v", err)
		}
		return statement
	}

	first := build("destinationCountry", "sourceCountry")
	second := build("arrivalRegion", "originRegion")
	if diff := cmp.Diff(first.SQL, second.SQL); diff != "" {
		t.Fatalf("GetSdmxObservationsQuery() SQL depends on observation property names (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(first.Params, second.Params); diff != "" {
		t.Fatalf("GetSdmxObservationsQuery() params depend on observation property names (-want +got):\n%s", diff)
	}
}

func TestGetSdmxObservationsQueryUsesEmulatorCompatibleHints(t *testing.T) {
	cfg := DefaultTableConfig()
	cfg.spannerEmulatorCompatibility = true
	queryBuilder, err := NewObservationQueryBuilder(cfg, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	statement, err := queryBuilder.GetSdmxObservationsQuery(
		map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Person"),
			"region":                              sdmxContainedInPlaceConstraint("northamerica", "Country"),
		},
		map[string]string{"region": "entity1"},
		nil,
	)
	if err != nil {
		t.Fatalf("GetSdmxObservationsQuery() error = %v", err)
	}
	if !strings.Contains(statement.SQL, "spanner_emulator.disable_query_null_filtered_index_check=true") {
		t.Errorf("GetSdmxObservationsQuery() SQL does not contain the emulator compatibility hint:\n%s", statement.SQL)
	}
	for _, hint := range []string{"SCAN_METHOD=COLUMNAR", "EXECUTION_METHOD=BATCH"} {
		if strings.Contains(statement.SQL, hint) {
			t.Errorf("GetSdmxObservationsQuery() SQL contains unsupported emulator hint %q:\n%s", hint, statement.SQL)
		}
	}
}

func TestPrepareSdmxObservationsQueryWithContainedInPlace(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	constraints := map[string]*sdmxpb.SdmxComponentConstraint{
		datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Migration"),
		"containedAncestor0":                  sdmxComponentConstraint("country/CAN"),
		"sourceCountry":                       sdmxContainedInPlaceConstraint("country/USA", "State"),
	}
	prepared, err := prepareSdmxObservationsQuery(
		context.Background(),
		constraints,
		func(_ context.Context, ids []string, arc *v2.Arc, pageSize int, offset int) (map[string][]*Edge, error) {
			return map[string][]*Edge{
				"Count_Migration": observationPropertiesEdges("containedAncestor0", "sourceCountry"),
			}, nil
		},
		queryBuilder,
	)
	if err != nil {
		t.Fatalf("prepareSdmxObservationsQuery() error = %v", err)
	}
	wantParams := map[string]interface{}{
		datacommons.ComponentVariableMeasured: []string{"Count_Migration"},
		"filter_entity1":                      []string{"country/CAN"},
		"containment_0_ancestor":              "country/USA",
		"containment_0_child_place_type":      "State",
	}
	if diff := cmp.Diff(wantParams, prepared.statement.Params); diff != "" {
		t.Fatalf("prepareSdmxObservationsQuery() params mismatch (-want +got):\n%s", diff)
	}
	for _, fragment := range []string{
		"contained.predicate = 'linkedContainedInPlace'",
		"typed.predicate = 'typeOf'",
		"TimeSeries@{FORCE_INDEX=TimeSeriesByEntity2}",
		"ON t.entity2 = anchor.place_id",
		"t.variable_measured IN UNNEST(@variableMeasured)",
		"t.entity1 IN UNNEST(@filter_entity1)",
		"t.entity2 IS NOT NULL",
	} {
		if !strings.Contains(prepared.statement.SQL, fragment) {
			t.Errorf("prepareSdmxObservationsQuery() SQL does not contain %q:\n%s", fragment, prepared.statement.SQL)
		}
	}
}

func TestPrepareSdmxObservationsQueryRejectsPropertyConstraintOutsideObservationProperties(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = prepareSdmxObservationsQuery(
		context.Background(),
		map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Person"),
			"customEntity":                        sdmxContainedInPlaceConstraint("country/USA", "County"),
		},
		func(_ context.Context, ids []string, arc *v2.Arc, pageSize int, offset int) (map[string][]*Edge, error) {
			return map[string][]*Edge{
				"Count_Person": observationPropertiesEdges(datacommons.ComponentObservationAbout),
			}, nil
		},
		queryBuilder,
	)
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("prepareSdmxObservationsQuery() code = %v, want %v; err = %v", status.Code(err), codes.Unimplemented, err)
	}
}

func TestPrepareSdmxAvailabilityQuery(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	req := &sdmxpb.SdmxAvailabilityQuery{
		ComponentId: "destinationCountry",
		Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured:  sdmxComponentConstraint("var2", "var1", "var2"),
			"destinationCountry":                   sdmxComponentConstraint("country/CAN", "country/MEX"),
			"sourceCountry":                        sdmxComponentConstraint("country/USA", "country/IND"),
			datacommons.ComponentUnit:              sdmxComponentConstraint("Count", "Percent"),
			datacommons.ComponentMeasurementMethod: sdmxComponentConstraint("Census", "Survey"),
			datacommons.ComponentObservationPeriod: sdmxComponentConstraint("P1Y", "P1M"),
			datacommons.ComponentProvenance:        sdmxComponentConstraint("dc/base/one", "dc/base/two"),
		},
	}

	stmt, err := prepareSdmxAvailabilityQuery(
		context.Background(),
		req,
		func(_ context.Context, ids []string, arc *v2.Arc, pageSize int, offset int) (map[string][]*Edge, error) {
			if diff := cmp.Diff([]string{"var1", "var2"}, ids); diff != "" {
				t.Fatalf("GetNodeEdgesByID() ids mismatch (-want +got):\n%s", diff)
			}
			if arc == nil || !arc.Out || arc.SingleProp != "observationProperties" {
				t.Fatalf("GetNodeEdgesByID() arc = %+v, want outgoing observationProperties", arc)
			}
			if pageSize != minObservationPropertiesPageSize || offset != 0 {
				t.Fatalf("GetNodeEdgesByID() pageSize, offset = %d, %d, want %d, 0", pageSize, offset, minObservationPropertiesPageSize)
			}
			return map[string][]*Edge{
				"var1": observationPropertiesEdges("sourceCountry", "destinationCountry"),
				"var2": observationPropertiesEdges("destinationCountry", "sourceCountry"),
			}, nil
		},
		queryBuilder,
	)
	if err != nil {
		t.Fatalf("prepareSdmxAvailabilityQuery() error = %v", err)
	}

	wantParams := map[string]interface{}{
		datacommons.ComponentVariableMeasured: []string{"var1", "var2"},
		"filter_entity1":                      []string{"country/CAN", "country/MEX"},
		"filter_entity2":                      []string{"country/USA", "country/IND"},
		"filter_unit":                         []string{"Count", "Percent"},
		"filter_measurement_method":           []string{"Census", "Survey"},
		"filter_observation_period":           []string{"P1Y", "P1M"},
		"filter_provenance":                   []string{"dc/base/one", "dc/base/two"},
	}
	if diff := cmp.Diff(wantParams, stmt.Params); diff != "" {
		t.Fatalf("prepareSdmxAvailabilityQuery() params mismatch (-want +got):\n%s", diff)
	}
	if !strings.Contains(stmt.SQL, "t.variable_measured IN UNNEST(@variableMeasured)") {
		t.Fatalf("prepareSdmxAvailabilityQuery() SQL does not parameterize variableMeasured:\n%s", stmt.SQL)
	}
	if strings.Contains(stmt.SQL, `t.variable_measured =`) {
		t.Fatalf("prepareSdmxAvailabilityQuery() SQL contains a variableMeasured literal branch:\n%s", stmt.SQL)
	}
	interpolatedSQL := InterpolateSQL(stmt)
	for _, fragment := range []string{
		"SELECT DISTINCT t.entity1 AS value",
		`t.variable_measured IN ('var1','var2') AND t.entity1 IN ('country/CAN','country/MEX')`,
		`t.entity2 IN ('country/USA','country/IND')`,
		`t.measurement_method IN ('Census','Survey')`,
	} {
		if !strings.Contains(interpolatedSQL, fragment) {
			t.Errorf("prepareSdmxAvailabilityQuery() SQL does not contain %q:\n%s", fragment, interpolatedSQL)
		}
	}
}

func TestPrepareSdmxAvailabilityQueryWithRemoteContainedInPlace(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	relation := datacommons.ContainedInPlaceConstraint{Ancestor: "northamerica", ChildPlaceType: "Country"}
	ctx := dispatcher.WithSdmxContainedInPlaceToRemoteDCIDs(
		context.Background(),
		dispatcher.SdmxContainedInPlaceToRemoteDCIDs{relation: {"country/CAN", "country/USA"}},
	)
	stmt, err := prepareSdmxAvailabilityQuery(
		ctx,
		&sdmxpb.SdmxAvailabilityQuery{
			ComponentId: "destinationCountry",
			Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Migration"),
				"sourceCountry":                       sdmxContainedInPlaceConstraint(relation.Ancestor, relation.ChildPlaceType),
			},
		},
		func(context.Context, []string, *v2.Arc, int, int) (map[string][]*Edge, error) {
			return map[string][]*Edge{
				"Count_Migration": observationPropertiesEdges("destinationCountry", "sourceCountry"),
			}, nil
		},
		queryBuilder,
	)
	if err != nil {
		t.Fatalf("prepareSdmxAvailabilityQuery() error = %v", err)
	}
	wantParams := map[string]interface{}{
		datacommons.ComponentVariableMeasured: []string{"Count_Migration"},
		"containment_0_ancestor":              relation.Ancestor,
		"containment_0_child_place_type":      relation.ChildPlaceType,
		"containment_0_remote_places":         []string{"country/CAN", "country/USA"},
	}
	if diff := cmp.Diff(wantParams, stmt.Params); diff != "" {
		t.Fatalf("prepareSdmxAvailabilityQuery() params mismatch (-want +got):\n%s", diff)
	}
	for _, fragment := range []string{
		"UNION DISTINCT",
		"FROM UNNEST(@containment_0_remote_places) AS place_id",
		"ON t.entity2 = anchor.place_id",
		"SELECT DISTINCT t.value AS value",
	} {
		if !strings.Contains(stmt.SQL, fragment) {
			t.Errorf("prepareSdmxAvailabilityQuery() SQL does not contain %q:\n%s", fragment, stmt.SQL)
		}
	}
}

func TestPrepareSdmxAvailabilityQueryValidation(t *testing.T) {
	queryBuilder, err := NewObservationQueryBuilder(DefaultTableConfig(), QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name       string
		req        *sdmxpb.SdmxAvailabilityQuery
		edges      map[string][]*Edge
		wantErrSub string
	}{
		{
			name: "target absent from shape",
			req: &sdmxpb.SdmxAvailabilityQuery{
				ComponentId: datacommons.ComponentObservationAbout,
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				},
			},
			edges:      map[string][]*Edge{"var1": observationPropertiesEdges("destinationCountry", "sourceCountry")},
			wantErrSub: "unsupported SDMX availability component \"observationAbout\"",
		},
		{
			name: "filter absent from shape",
			req: &sdmxpb.SdmxAvailabilityQuery{
				ComponentId: "destinationCountry",
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
					"customEntity":                        sdmxComponentConstraint("country/USA"),
				},
			},
			edges:      map[string][]*Edge{"var1": observationPropertiesEdges("destinationCountry", "sourceCountry")},
			wantErrSub: "unsupported SDMX component filter \"customEntity\"",
		},
		{
			name: "facet ID filter unsupported",
			req: &sdmxpb.SdmxAvailabilityQuery{
				ComponentId: datacommons.ComponentObservationAbout,
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
					datacommons.ComponentFacetID:          sdmxComponentConstraint("facet"),
				},
			},
			edges:      map[string][]*Edge{"var1": nil},
			wantErrSub: "unsupported SDMX component filter \"facetId\"",
		},
		{
			name: "incompatible stat var shapes",
			req: &sdmxpb.SdmxAvailabilityQuery{
				ComponentId: "destinationCountry",
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1", "var2"),
				},
			},
			edges: map[string][]*Edge{
				"var1": observationPropertiesEdges("destinationCountry", "sourceCountry"),
				"var2": nil,
			},
			wantErrSub: "incompatible observationProperties",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := prepareSdmxAvailabilityQuery(
				context.Background(),
				tt.req,
				func(context.Context, []string, *v2.Arc, int, int) (map[string][]*Edge, error) {
					return tt.edges, nil
				},
				queryBuilder,
			)
			if err == nil {
				t.Fatal("prepareSdmxAvailabilityQuery() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("prepareSdmxAvailabilityQuery() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if !strings.Contains(status.Convert(err).Message(), tt.wantErrSub) {
				t.Fatalf("prepareSdmxAvailabilityQuery() message = %q, want substring %q", status.Convert(err).Message(), tt.wantErrSub)
			}
		})
	}
}

func TestPrepareSdmxShapeMetadataError(t *testing.T) {
	_, err := prepareSdmxShape(
		context.Background(),
		map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
		},
		func(context.Context, []string, *v2.Arc, int, int) (map[string][]*Edge, error) {
			return nil, errors.New("metadata unavailable")
		},
	)
	if err == nil {
		t.Fatal("prepareSdmxShape() error = nil, want error")
	}
	if got := status.Code(err); got != codes.Internal {
		t.Fatalf("prepareSdmxShape() code = %v, want %v; err = %v", got, codes.Internal, err)
	}
	if got, want := status.Convert(err).Message(), "Internal server error occurred while processing the request."; got != want {
		t.Fatalf("prepareSdmxShape() message = %q, want %q", got, want)
	}
}

func TestSdmxBackendError(t *testing.T) {
	for _, backendCode := range []codes.Code{codes.InvalidArgument, codes.PermissionDenied} {
		t.Run(backendCode.String(), func(t *testing.T) {
			err := sdmxBackendError("SDMX backend failed", status.Error(backendCode, "backend details"))
			if got := status.Code(err); got != codes.Internal {
				t.Fatalf("sdmxBackendError() code = %v, want %v", got, codes.Internal)
			}
			if got, want := status.Convert(err).Message(), "Internal server error occurred while processing the request."; got != want {
				t.Fatalf("sdmxBackendError() message = %q, want %q", got, want)
			}
		})
	}

	for _, requestCode := range []codes.Code{codes.Canceled, codes.DeadlineExceeded} {
		t.Run(requestCode.String(), func(t *testing.T) {
			backendErr := status.Error(requestCode, "request stopped")
			if got := sdmxBackendError("SDMX backend failed", backendErr); got != backendErr {
				t.Fatalf("sdmxBackendError() = %v, want original request error %v", got, backendErr)
			}
		})
	}
}

func TestSelectSdmxAvailabilityDateJoinPlan(t *testing.T) {
	for _, tc := range []struct {
		name    string
		context sdmxAvailabilityDateJoinContext
		want    sdmxAvailabilityDateJoinPlan
	}{
		{
			name: "ordered broad scan",
			context: sdmxAvailabilityDateJoinContext{
				seriesOrderedByFullKey: true,
				broadSeriesScan:        true,
			},
			want: sdmxAvailabilityDateJoinMergeBaseTable,
		},
		{
			name: "ordered selective scan",
			context: sdmxAvailabilityDateJoinContext{
				seriesOrderedByFullKey: true,
				broadSeriesScan:        false,
			},
			want: sdmxAvailabilityDateJoinAutomatic,
		},
		{
			name: "unordered broad scan",
			context: sdmxAvailabilityDateJoinContext{
				seriesOrderedByFullKey: false,
				broadSeriesScan:        true,
			},
			want: sdmxAvailabilityDateJoinAutomatic,
		},
		{
			name:    "unordered selective scan",
			context: sdmxAvailabilityDateJoinContext{},
			want:    sdmxAvailabilityDateJoinAutomatic,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := selectSdmxAvailabilityDateJoinPlan(tc.context); got != tc.want {
				t.Fatalf("selectSdmxAvailabilityDateJoinPlan() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsBroadSdmxAvailabilitySeriesScan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		constraints map[string]*sdmxpb.SdmxComponentConstraint
		want        bool
	}{
		{
			name: "multiple variables and time period",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1", "var2"),
				datacommons.ComponentTimePeriod:       sdmxComponentConstraint("2020", "2023"),
			},
			want: true,
		},
		{
			name: "additional series constraint",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentTimePeriod:       sdmxComponentConstraint("2020"),
				"unit":                                sdmxComponentConstraint("Count"),
			},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isBroadSdmxAvailabilitySeriesScan(tc.constraints); got != tc.want {
				t.Fatalf("isBroadSdmxAvailabilitySeriesScan() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestSdmxAvailabilityValueExpressionValidation(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		componentID                     string
		observationPropertyToEntitySlot map[string]string
		want                            string
	}{
		{
			name:        "missing component mapping",
			componentID: "destinationCountry",
			want:        `unsupported SDMX availability component "destinationCountry"`,
		},
		{
			name:        "empty component mapping",
			componentID: "destinationCountry",
			observationPropertyToEntitySlot: map[string]string{
				"destinationCountry": "",
			},
			want: `unsupported SDMX availability component "destinationCountry"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdmxAvailabilityValueExpression(tc.componentID, tc.observationPropertyToEntitySlot)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("sdmxAvailabilityValueExpression() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tc.want {
				t.Fatalf("sdmxAvailabilityValueExpression() message = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGetSdmxAvailabilityNilRequestReturnsError(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxAvailability(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX availability request cannot be nil"; got != want {
		t.Fatalf("GetSdmxAvailability() message = %q, want %q", got, want)
	}
}

func TestGetSdmxAvailabilityRejectsTimePeriodComponent(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{
		ComponentId: datacommons.ComponentTimePeriod,
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.Unimplemented, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX TIME_PERIOD availability is not implemented yet"; got != want {
		t.Fatalf("GetSdmxAvailability() message = %q, want %q", got, want)
	}
}

func TestGetSdmxAvailabilityRejectsLatestTimePeriod(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{
		ComponentId: datacommons.ComponentObservationAbout,
		Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Person"),
			datacommons.ComponentTimePeriod:       sdmxComponentConstraint("latest"),
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX TIME_PERIOD filter LATEST is not valid for availability; use explicit dates"; got != want {
		t.Fatalf("GetSdmxAvailability() message = %q, want %q", got, want)
	}
}

func TestGetSdmxAvailabilityNilConstraintsReturnsError(t *testing.T) {
	client := &spannerDatabaseClient{}
	_, err := client.GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	if got, want := status.Convert(err).Message(), "SDMX availability request constraints cannot be nil"; got != want {
		t.Fatalf("GetSdmxAvailability() message = %q, want %q", got, want)
	}
}

func TestSdmxRejectsUnsupportedOperator(t *testing.T) {
	constraint := &sdmxpb.SdmxComponentConstraint{
		Predicates: []*sdmxpb.SdmxPredicate{{
			Operator: sdmxpb.SdmxOperator(1),
			Value:    "var1",
		}},
	}
	endpoints := []struct {
		name string
		call func(*spannerDatabaseClient, *sdmxpb.SdmxComponentConstraint) error
	}{
		{
			name: "data",
			call: func(client *spannerDatabaseClient, constraint *sdmxpb.SdmxComponentConstraint) error {
				_, err := client.GetSdmxObservations(context.Background(), &sdmxpb.SdmxDataQuery{
					Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
						datacommons.ComponentVariableMeasured: constraint,
					},
				})
				return err
			},
		},
		{
			name: "availability",
			call: func(client *spannerDatabaseClient, constraint *sdmxpb.SdmxComponentConstraint) error {
				_, err := client.GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{
					ComponentId: datacommons.ComponentVariableMeasured,
					Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
						datacommons.ComponentVariableMeasured: constraint,
					},
				})
				return err
			},
		},
	}

	for _, endpoint := range endpoints {
		t.Run(endpoint.name, func(t *testing.T) {
			err := endpoint.call(&spannerDatabaseClient{}, constraint)
			if status.Code(err) != codes.Unimplemented {
				t.Fatalf("SDMX backend code = %v, want %v; err = %v", status.Code(err), codes.Unimplemented, err)
			}
			if got, want := status.Convert(err).Message(), "SDMX operators other than EQ are not implemented yet"; got != want {
				t.Fatalf("SDMX backend message = %q, want %q", got, want)
			}
		})
	}
}

func TestSdmxAvailabilityRejectsIncompletePropertyConstraints(t *testing.T) {
	_, err := (&spannerDatabaseClient{}).GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{
		ComponentId: datacommons.ComponentObservationAbout,
		Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
			datacommons.ComponentVariableMeasured: sdmxComponentConstraint("Count_Person"),
			datacommons.ComponentObservationAbout: {
				PropertyConstraints: map[string]*sdmxpb.SdmxPropertyConstraint{
					"typeOf": {Predicates: []*sdmxpb.SdmxPredicate{{Value: "County"}}},
				},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
}

func TestGetSdmxAvailabilityRejectsInvalidVariableMeasured(t *testing.T) {
	tests := []struct {
		name       string
		constraint *sdmxpb.SdmxComponentConstraint
		want       string
	}{
		{
			name: "nil constraint list",
			want: "missing required SDMX component filter variableMeasured",
		},
		{
			name:       "empty value list",
			constraint: &sdmxpb.SdmxComponentConstraint{},
			want:       "missing required SDMX component filter variableMeasured",
		},
		{
			name:       "blank value",
			constraint: sdmxComponentConstraint(" "),
			want:       "SDMX component filter \"variableMeasured\" contains an empty value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &spannerDatabaseClient{}
			_, err := client.GetSdmxAvailability(context.Background(), &sdmxpb.SdmxAvailabilityQuery{
				ComponentId: datacommons.ComponentVariableMeasured,
				Constraints: map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: tt.constraint,
				},
			})
			if err == nil {
				t.Fatal("GetSdmxAvailability() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("GetSdmxAvailability() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.want {
				t.Fatalf("GetSdmxAvailability() message = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPopulateSdmxFacetComponents(t *testing.T) {
	series := &sdmxpb.SdmxTimeSeries{
		Dimensions: map[string]string{
			datacommons.ComponentVariableMeasured: "Count_Person",
			datacommons.ComponentObservationAbout: "country/USA",
			datacommons.ComponentProvenance:       "dc/base/test_import",
		},
	}
	populateSdmxFacetComponents(series, map[string]interface{}{
		datacommons.ComponentUnit:              "Person",
		datacommons.ComponentMeasurementMethod: "Census",
		datacommons.ComponentObservationPeriod: "P1Y",
		datacommons.ComponentScalingFactor:     "0",
		datacommons.ComponentVariableMeasured:  "Count_Dropped",
		datacommons.ComponentObservationAbout:  "country/DROPPED",
		datacommons.ComponentProvenance:        "dc/dropped",
		datacommons.ComponentTimePeriod:        "2020",
		datacommons.ComponentObservationValue:  "99",
		datacommons.ComponentFacetID:           "json-facet-id",
		"customFacet":                          "drop",
		"nestedFacet":                          map[string]interface{}{"drop": "me"},
	})

	wantDimensionValues := map[string]string{
		datacommons.ComponentVariableMeasured:  "Count_Person",
		datacommons.ComponentObservationAbout:  "country/USA",
		datacommons.ComponentProvenance:        "dc/base/test_import",
		datacommons.ComponentUnit:              "Person",
		datacommons.ComponentMeasurementMethod: "Census",
		datacommons.ComponentObservationPeriod: "P1Y",
	}
	if len(series.Dimensions) != len(wantDimensionValues) {
		t.Fatalf("Dimensions = %v, want %v", series.Dimensions, wantDimensionValues)
	}
	for key, want := range wantDimensionValues {
		if got := series.Dimensions[key]; got != want {
			t.Fatalf("Dimensions[%q] = %q, want %q", key, got, want)
		}
	}

	wantAttributes := map[string]string{
		datacommons.ComponentScalingFactor: "0",
	}
	if len(series.Attributes) != len(wantAttributes) {
		t.Fatalf("Attributes = %v, want %v", series.Attributes, wantAttributes)
	}
	for key, want := range wantAttributes {
		if got := series.Attributes[key]; got != want {
			t.Fatalf("Attributes[%q] = %q, want %q", key, got, want)
		}
	}
}

func TestPopulateSdmxFacetID(t *testing.T) {
	for _, tc := range []struct {
		name       string
		attributes map[string]string
		facetID    string
		want       map[string]string
	}{
		{
			name: "empty facet ID",
		},
		{
			name:    "without existing attributes",
			facetID: "stored-facet-id",
			want: map[string]string{
				datacommons.ComponentFacetID: "stored-facet-id",
			},
		},
		{
			name: "with existing attributes",
			attributes: map[string]string{
				datacommons.ComponentScalingFactor: "0",
			},
			facetID: "stored-facet-id",
			want: map[string]string{
				datacommons.ComponentScalingFactor: "0",
				datacommons.ComponentFacetID:       "stored-facet-id",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			series := &sdmxpb.SdmxTimeSeries{Attributes: tc.attributes}

			populateSdmxFacetID(series, tc.facetID)

			if diff := cmp.Diff(tc.want, series.Attributes); diff != "" {
				t.Fatalf("Attributes mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSdmxDataShapeFacetID(t *testing.T) {
	shape := sdmxDataShape([]string{datacommons.ComponentObservationAbout})
	var facetIDComponent *sdmxpb.SdmxComponent
	for _, component := range shape.GetComponents() {
		if component.GetId() == datacommons.ComponentFacetID {
			facetIDComponent = component
			break
		}
	}

	if facetIDComponent == nil {
		t.Fatal("shape does not contain facet ID")
	}
	if got := facetIDComponent.GetKind(); got != sdmxpb.SdmxComponentKind_SDMX_COMPONENT_KIND_ATTRIBUTE {
		t.Fatalf("facet ID component kind = %v, want attribute", got)
	}
	if got := shape.GetComponents()[len(shape.GetComponents())-1].GetId(); got != datacommons.ComponentFacetID {
		t.Fatalf("last component = %q, want %q", got, datacommons.ComponentFacetID)
	}
}

func TestSdmxFacetComponentKind(t *testing.T) {
	tests := []struct {
		componentID string
		wantKind    datacommons.ComponentKind
		wantOK      bool
	}{
		{
			componentID: datacommons.ComponentUnit,
			wantKind:    datacommons.ComponentKindDimension,
			wantOK:      true,
		},
		{
			componentID: datacommons.ComponentScalingFactor,
			wantKind:    datacommons.ComponentKindAttribute,
			wantOK:      true,
		},
		{
			componentID: datacommons.ComponentProvenance,
		},
	}

	for _, tc := range tests {
		t.Run(tc.componentID, func(t *testing.T) {
			gotKind, gotOK := sdmxFacetComponentKind(tc.componentID)
			if gotOK != tc.wantOK {
				t.Fatalf("sdmxFacetComponentKind(%q) ok = %v, want %v", tc.componentID, gotOK, tc.wantOK)
			}
			if gotKind != tc.wantKind {
				t.Fatalf("sdmxFacetComponentKind(%q) kind = %q, want %q", tc.componentID, gotKind, tc.wantKind)
			}
		})
	}
}

func TestResolveSdmxEntityShape(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": {
			nil, // nil edge
			// Input order is intentionally non-alphabetical; sorted properties define entity slots.
			{
				Predicate: "observationProperties",
				Value:     " sourceCountry ",
			},
			{
				Predicate: "observationProperties",
				Value:     "destinationCountry",
			},
			{
				Predicate: "observationProperties",
				Value:     "destinationCountry",
			},
			{
				Predicate: "observationProperties",
				Value:     "",
			},
			{
				Predicate: "otherPredicate",
				Value:     "ignoredCountry",
			},
		},
		"var2": {
			{
				Predicate: "observationProperties",
				Value:     "",
			},
		},
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err := resolveSdmxEntityShape([]string{"var1"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}
	wantObservationProperties := []string{"destinationCountry", "sourceCountry"}
	if len(gotObservationProperties) != len(wantObservationProperties) {
		t.Fatalf("observationProperties = %v, want %v", gotObservationProperties, wantObservationProperties)
	}
	for i, want := range wantObservationProperties {
		if gotObservationProperties[i] != want {
			t.Fatalf("observationProperties = %v, want %v", gotObservationProperties, wantObservationProperties)
		}
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		"destinationCountry": "entity1",
		"sourceCountry":      "entity2",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err = resolveSdmxEntityShape([]string{"var2"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}
	wantObservationProperties = []string{datacommons.ComponentObservationAbout}
	if len(gotObservationProperties) != len(wantObservationProperties) || gotObservationProperties[0] != wantObservationProperties[0] {
		t.Fatalf("observationProperties = %v, want %v", gotObservationProperties, wantObservationProperties)
	}
	wantObservationPropertyToEntitySlot = map[string]string{
		datacommons.ComponentObservationAbout: "entity1",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}
}

func TestResolveSdmxEntityShapeExternalProperties(t *testing.T) {
	tests := []struct {
		name                              string
		statVarIDs                        []string
		statVarToObservationPropertyEdges map[string][]*Edge
		wantProperties                    []string
		wantSlots                         map[string]string
	}{
		{
			name:       "resolves mixed local and external reference edges",
			statVarIDs: []string{"HealthAidFunding"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"HealthAidFunding": {
					{Predicate: "observationProperties", ObjectID: "donorPlace", Value: "donorPlace", Resolved: true},
					{Predicate: "observationProperties", ObjectID: "medicalCondition", Value: "", Resolved: false},
					{Predicate: "observationProperties", ObjectID: "recipientPlace", Value: "recipientPlace", Resolved: true},
				},
			},
			wantProperties: []string{"donorPlace", "medicalCondition", "recipientPlace"},
			wantSlots: map[string]string{
				"donorPlace":       "entity1",
				"medicalCondition": "entity2",
				"recipientPlace":   "entity3",
			},
		},
		{
			name:       "prefers value when populated",
			statVarIDs: []string{"var1"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"var1": {
					{Predicate: "observationProperties", ObjectID: "donorPlace", Value: "  donorPlace  "},
				},
			},
			wantProperties: []string{"donorPlace"},
			wantSlots: map[string]string{
				"donorPlace": "entity1",
			},
		},
		{
			name:       "falls back to object_id when value is empty or whitespace",
			statVarIDs: []string{"var1"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"var1": {
					{Predicate: "observationProperties", ObjectID: "  medicalCondition  ", Value: "   "},
				},
			},
			wantProperties: []string{"medicalCondition"},
			wantSlots: map[string]string{
				"medicalCondition": "entity1",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotProps, gotSlots, err := resolveSdmxEntityShape(tc.statVarIDs, tc.statVarToObservationPropertyEdges)
			if err != nil {
				t.Fatalf("resolveSdmxEntityShape() unexpected error = %v", err)
			}
			if diff := cmp.Diff(tc.wantProperties, gotProps); diff != "" {
				t.Errorf("observationProperties mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantSlots, gotSlots); diff != "" {
				t.Errorf("entity slot mapping mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveSdmxEntityShapeAcceptsSameTwoEntityShapeDifferentOrder(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": observationPropertiesEdges("sourceCountry", "destinationCountry"),
		"var2": observationPropertiesEdges("destinationCountry", "sourceCountry"),
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err := resolveSdmxEntityShape([]string{"var1", "var2"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}

	wantObservationProperties := []string{"destinationCountry", "sourceCountry"}
	if diff := cmp.Diff(wantObservationProperties, gotObservationProperties); diff != "" {
		t.Fatalf("observationProperties mismatch (-want +got):\n%s", diff)
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		"destinationCountry": "entity1",
		"sourceCountry":      "entity2",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}
}

func TestResolveSdmxEntityShapeAcceptsSameThreeEntityShapeDifferentOrder(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": observationPropertiesEdges("sourceCountry", "transportMode", "destinationCountry"),
		"var2": observationPropertiesEdges("transportMode", "destinationCountry", "sourceCountry"),
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err := resolveSdmxEntityShape([]string{"var1", "var2"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}

	wantObservationProperties := []string{"destinationCountry", "sourceCountry", "transportMode"}
	if diff := cmp.Diff(wantObservationProperties, gotObservationProperties); diff != "" {
		t.Fatalf("observationProperties mismatch (-want +got):\n%s", diff)
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		"destinationCountry": "entity1",
		"sourceCountry":      "entity2",
		"transportMode":      "entity3",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}
}

func TestResolveSdmxEntityShapeUsesExplicitObservationAboutProperty(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": observationPropertiesEdges(datacommons.ComponentObservationAbout),
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err := resolveSdmxEntityShape([]string{"var1"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}

	wantObservationProperties := []string{datacommons.ComponentObservationAbout}
	if diff := cmp.Diff(wantObservationProperties, gotObservationProperties); diff != "" {
		t.Fatalf("observationProperties mismatch (-want +got):\n%s", diff)
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		datacommons.ComponentObservationAbout: "entity1",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}
}

func TestResolveSdmxEntityShapeAcceptsObservationAboutInMultiEntityShape(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": observationPropertiesEdges("sourceCountry", datacommons.ComponentObservationAbout, "destinationCountry"),
		"var2": observationPropertiesEdges(datacommons.ComponentObservationAbout, "destinationCountry", "sourceCountry"),
	}

	gotObservationProperties, gotObservationPropertyToEntitySlot, err := resolveSdmxEntityShape([]string{"var1", "var2"}, statVarToObservationPropertyEdges)
	if err != nil {
		t.Fatalf("resolveSdmxEntityShape() error = %v", err)
	}

	wantObservationProperties := []string{"destinationCountry", datacommons.ComponentObservationAbout, "sourceCountry"}
	if diff := cmp.Diff(wantObservationProperties, gotObservationProperties); diff != "" {
		t.Fatalf("observationProperties mismatch (-want +got):\n%s", diff)
	}
	wantObservationPropertyToEntitySlot := map[string]string{
		"destinationCountry":                  "entity1",
		datacommons.ComponentObservationAbout: "entity2",
		"sourceCountry":                       "entity3",
	}
	if diff := cmp.Diff(wantObservationPropertyToEntitySlot, gotObservationPropertyToEntitySlot); diff != "" {
		t.Fatalf("entity slot mapping mismatch (-want +got):\n%s", diff)
	}
}

func TestSdmxSeriesDimensionsUsesEntitySlotMapping(t *testing.T) {
	got := sdmxSeriesDimensions(
		"var1",
		map[string]string{
			"entity1": "country/MEX",
			"entity2": "country/USA",
		},
		map[string]string{
			"destinationCountry":                  "entity1",
			datacommons.ComponentObservationAbout: "entity2",
		},
	)

	want := map[string]string{
		datacommons.ComponentVariableMeasured: "var1",
		"destinationCountry":                  "country/MEX",
		datacommons.ComponentObservationAbout: "country/USA",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("sdmxSeriesDimensions() mismatch (-want +got):\n%s", diff)
	}
}

func TestValidateSdmxDataConstraintComponents(t *testing.T) {
	shape := sdmxDataShape([]string{"destinationCountry", "sourceCountry"})

	tests := []struct {
		name        string
		constraints map[string]*sdmxpb.SdmxComponentConstraint
		wantError   string
	}{
		{
			name: "known static filters pass",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured:  sdmxComponentConstraint("var1"),
				datacommons.ComponentUnit:              sdmxComponentConstraint("USD"),
				datacommons.ComponentMeasurementMethod: sdmxComponentConstraint("Census"),
				datacommons.ComponentObservationPeriod: sdmxComponentConstraint("P1Y"),
				datacommons.ComponentProvenance:        sdmxComponentConstraint("dc/base/test"),
			},
		},
		{
			name: "known entity filter passes",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				"destinationCountry":                  sdmxComponentConstraint("country/USA"),
			},
		},
		{
			name: "filterable attribute passes",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentFacetID:          sdmxComponentConstraint("facet"),
			},
		},
		{
			name: "observationAbout not in shape fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentObservationAbout: sdmxComponentConstraint("country/USA"),
			},
			wantError: "unsupported SDMX component filter \"observationAbout\"; filterable components are [TIME_PERIOD destinationCountry facetId measurementMethod observationPeriod provenance sourceCountry unit variableMeasured]",
		},
		{
			name: "unknown dynamic filter fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				"customEntity":                        sdmxComponentConstraint("country/USA"),
			},
			wantError: "unsupported SDMX component filter \"customEntity\"; filterable components are [TIME_PERIOD destinationCountry facetId measurementMethod observationPeriod provenance sourceCountry unit variableMeasured]",
		},
		{
			name: "time period passes",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentTimePeriod:       sdmxComponentConstraint("2020"),
			},
		},
		{
			name: "measure fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentObservationValue: sdmxComponentConstraint("10"),
			},
			wantError: "unsupported SDMX component filter \"OBS_VALUE\"; filterable components are [TIME_PERIOD destinationCountry facetId measurementMethod observationPeriod provenance sourceCountry unit variableMeasured]",
		},
		{
			name: "attribute fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentScalingFactor:    sdmxComponentConstraint("0"),
			},
			wantError: "unsupported SDMX component filter \"scalingFactor\"; filterable components are [TIME_PERIOD destinationCountry facetId measurementMethod observationPeriod provenance sourceCountry unit variableMeasured]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSdmxDataConstraintComponents(tt.constraints, shape)
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("validateSdmxDataConstraintComponents() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("validateSdmxDataConstraintComponents() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("validateSdmxDataConstraintComponents() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.wantError {
				t.Fatalf("validateSdmxDataConstraintComponents() message = %q, want %q", got, tt.wantError)
			}
		})
	}
}

func TestValidateSdmxAvailabilityConstraintComponents(t *testing.T) {
	shape := sdmxDataShape([]string{"destinationCountry", "sourceCountry"})
	for _, tc := range []struct {
		name        string
		componentID string
		wantError   bool
	}{
		{name: "time period", componentID: datacommons.ComponentTimePeriod},
		{name: "dynamic dimension", componentID: "destinationCountry"},
		{name: "unknown component", componentID: "customEntity", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSdmxAvailabilityConstraintComponents(
				map[string]*sdmxpb.SdmxComponentConstraint{
					datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
					tc.componentID:                        sdmxComponentConstraint("value"),
				},
				shape,
			)
			if tc.wantError {
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("validateSdmxAvailabilityConstraintComponents() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateSdmxAvailabilityConstraintComponents() error = %v, want nil", err)
			}
		})
	}
}

func TestValidateSdmxRequiredObservationProperty(t *testing.T) {
	tests := []struct {
		name                  string
		constraints           map[string]*sdmxpb.SdmxComponentConstraint
		observationProperties []string
		wantError             string
	}{
		{
			name: "one observation property passes",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				"destinationCountry": sdmxComponentConstraint("country/CAN"),
			},
			observationProperties: []string{"destinationCountry", "sourceCountry"},
		},
		{
			name: "multiple observation properties pass",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				"destinationCountry": sdmxComponentConstraint("country/CAN"),
				"sourceCountry":      sdmxComponentConstraint("country/USA"),
			},
			observationProperties: []string{"destinationCountry", "sourceCountry"},
		},
		{
			name: "filterable attribute does not satisfy requirement",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentFacetID:          sdmxComponentConstraint("facet"),
			},
			observationProperties: []string{"destinationCountry", "sourceCountry"},
			wantError:             "SDMX data query must include at least one observation property filter; allowed observation properties are [destinationCountry sourceCountry]",
		},
		{
			name: "fallback observation about is required",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
			},
			observationProperties: []string{datacommons.ComponentObservationAbout},
			wantError:             "SDMX data query must include at least one observation property filter; allowed observation properties are [observationAbout]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSdmxRequiredObservationProperty(tt.constraints, tt.observationProperties)
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("validateSdmxRequiredObservationProperty() error = %v, want nil", err)
				}
				return
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("validateSdmxRequiredObservationProperty() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.wantError {
				t.Fatalf("validateSdmxRequiredObservationProperty() message = %q, want %q", got, tt.wantError)
			}
		})
	}
}

func TestFilterableAttributesHaveStaticDataColumns(t *testing.T) {
	for componentID := range datacommons.FilterableAttributes {
		kind, ok := datacommons.DataComponentKind(componentID)
		if !ok || kind != datacommons.ComponentKindAttribute {
			t.Errorf("filterable attribute %q is not registered as an attribute", componentID)
		}
		column, ok := sdmxStaticDataFilterColumn(componentID)
		if !ok || column == "" {
			t.Errorf("filterable attribute %q has no static data column", componentID)
		}
	}
}

func TestValidateSdmxAvailabilityComponent(t *testing.T) {
	shape := sdmxDataShape([]string{"destinationCountry", "sourceCountry"})
	for _, tt := range []struct {
		name        string
		componentID string
		wantError   bool
	}{
		{name: "variable measured", componentID: datacommons.ComponentVariableMeasured},
		{name: "dynamic dimension", componentID: "destinationCountry"},
		{name: "fixed dimension", componentID: datacommons.ComponentUnit},
		{name: "dimension absent from shape", componentID: datacommons.ComponentObservationAbout, wantError: true},
		{name: "time period", componentID: datacommons.ComponentTimePeriod, wantError: true},
		{name: "measure", componentID: datacommons.ComponentObservationValue, wantError: true},
		{name: "attribute", componentID: datacommons.ComponentScalingFactor, wantError: true},
		{name: "facet ID attribute", componentID: datacommons.ComponentFacetID, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSdmxAvailabilityComponent(tt.componentID, shape)
			if tt.wantError && status.Code(err) != codes.InvalidArgument {
				t.Fatalf("validateSdmxAvailabilityComponent() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if !tt.wantError && err != nil {
				t.Fatalf("validateSdmxAvailabilityComponent() error = %v, want nil", err)
			}
		})
	}
}

func TestValidateSdmxConstraintValues(t *testing.T) {
	tests := []struct {
		name        string
		constraints map[string]*sdmxpb.SdmxComponentConstraint
		wantError   string
	}{
		{
			name: "multiple values pass",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1", "var2"),
				datacommons.ComponentUnit:             sdmxComponentConstraint("Count", "Percent"),
			},
		},
		{
			name:        "missing variable measured fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{},
			wantError:   "SDMX component filter variableMeasured must be specified",
		},
		{
			name: "nil values fail",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentUnit:             nil,
			},
			wantError: "SDMX component filter \"unit\" must have at least one value",
		},
		{
			name: "empty values fail",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentUnit:             {},
			},
			wantError: "SDMX component filter \"unit\" must have at least one value",
		},
		{
			name: "blank value fails",
			constraints: map[string]*sdmxpb.SdmxComponentConstraint{
				datacommons.ComponentVariableMeasured: sdmxComponentConstraint("var1"),
				datacommons.ComponentUnit:             sdmxComponentConstraint(" "),
			},
			wantError: "SDMX component filter \"unit\" contains an empty value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSdmxConstraintValues(tt.constraints)
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("validateSdmxConstraintValues() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("validateSdmxConstraintValues() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("validateSdmxConstraintValues() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.wantError {
				t.Fatalf("validateSdmxConstraintValues() message = %q, want %q", got, tt.wantError)
			}
		})
	}
}

func TestResolveSdmxEntityShapeTooManyProperties(t *testing.T) {
	statVarToObservationPropertyEdges := map[string][]*Edge{
		"var1": {
			{Predicate: "observationProperties", Value: "destinationCountry"},
			{Predicate: "observationProperties", Value: "intermediaryCountry"},
			{Predicate: "observationProperties", Value: "sourceCountry"},
			{Predicate: "observationProperties", Value: "transportMode"},
		},
	}

	_, _, err := resolveSdmxEntityShape([]string{"var1"}, statVarToObservationPropertyEdges)
	if err == nil {
		t.Fatal("resolveSdmxEntityShape() error = nil, want error")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("resolveSdmxEntityShape() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
	}
	want := "resolveSdmxEntityShape: stat var \"var1\" has 4 observationProperties; max supported entity slots is 3"
	if got := status.Convert(err).Message(); got != want {
		t.Fatalf("resolveSdmxEntityShape() message = %q, want %q", got, want)
	}
}

func TestResolveSdmxEntityShapeIncompatibleVariables(t *testing.T) {
	tests := []struct {
		name                              string
		vars                              []string
		statVarToObservationPropertyEdges map[string][]*Edge
		want                              string
	}{
		{
			name: "single and multi",
			vars: []string{"multi", "single"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"single": nil,
				"multi":  observationPropertiesEdges("destinationCountry", "sourceCountry"),
			},
			want: "resolveSdmxEntityShape: incompatible observationProperties for stat var \"single\": got [observationAbout], want [destinationCountry sourceCountry] from stat var \"multi\"",
		},
		{
			name: "same count different property",
			vars: []string{"var1", "var2"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"var1": observationPropertiesEdges("destinationCountry", "sourceCountry"),
				"var2": observationPropertiesEdges("destinationCountry", "originCountry"),
			},
			want: "resolveSdmxEntityShape: incompatible observationProperties for stat var \"var2\": got [destinationCountry originCountry], want [destinationCountry sourceCountry] from stat var \"var1\"",
		},
		{
			name: "different property count",
			vars: []string{"var1", "var2"},
			statVarToObservationPropertyEdges: map[string][]*Edge{
				"var1": observationPropertiesEdges("destinationCountry", "sourceCountry"),
				"var2": observationPropertiesEdges("destinationCountry", "sourceCountry", "transportMode"),
			},
			want: "resolveSdmxEntityShape: incompatible observationProperties for stat var \"var2\": got [destinationCountry sourceCountry transportMode], want [destinationCountry sourceCountry] from stat var \"var1\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := resolveSdmxEntityShape(tt.vars, tt.statVarToObservationPropertyEdges)
			if err == nil {
				t.Fatal("resolveSdmxEntityShape() error = nil, want error")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("resolveSdmxEntityShape() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			if got := status.Convert(err).Message(); got != tt.want {
				t.Fatalf("resolveSdmxEntityShape() message = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestResolveSdmxEntityShapeRejectsReservedObservationProperties(t *testing.T) {
	reservedComponents := []string{
		datacommons.ComponentVariableMeasured,
		datacommons.ComponentUnit,
		datacommons.ComponentMeasurementMethod,
		datacommons.ComponentObservationPeriod,
		datacommons.ComponentProvenance,
		datacommons.ComponentTimePeriod,
		datacommons.ComponentObservationValue,
		datacommons.ComponentScalingFactor,
	}

	for _, componentID := range reservedComponents {
		t.Run(componentID, func(t *testing.T) {
			_, _, err := resolveSdmxEntityShape(
				[]string{"var1"},
				map[string][]*Edge{"var1": observationPropertiesEdges(componentID)},
			)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("resolveSdmxEntityShape() code = %v, want %v; err = %v", status.Code(err), codes.InvalidArgument, err)
			}
			want := fmt.Sprintf("reserved observationProperty %q", componentID)
			if got := status.Convert(err).Message(); !strings.Contains(got, want) {
				t.Fatalf("resolveSdmxEntityShape() message = %q, want substring %q", got, want)
			}
		})
	}
}

func observationPropertiesEdges(properties ...string) []*Edge {
	edges := make([]*Edge, 0, len(properties))
	for _, property := range properties {
		edges = append(edges, &Edge{
			Predicate: "observationProperties",
			Value:     property,
		})
	}
	return edges
}

func TestObservationPropertiesEntityMappingPageSize(t *testing.T) {
	tests := []struct {
		name          string
		variableCount int
		want          int
	}{
		{
			name:          "uses minimum page size for small requests",
			variableCount: 1,
			want:          minObservationPropertiesPageSize,
		},
		{
			name:          "uses minimum page size at boundary",
			variableCount: 25,
			want:          minObservationPropertiesPageSize,
		},
		{
			name:          "scales past minimum",
			variableCount: 26,
			want:          104,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := observationPropertiesPageSize(tc.variableCount); got != tc.want {
				t.Fatalf("observationPropertiesPageSize(%d) = %d, want %d", tc.variableCount, got, tc.want)
			}
		})
	}
}
