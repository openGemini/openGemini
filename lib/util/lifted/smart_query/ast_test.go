package smart_query

import (
	"testing"

	"github.com/openGemini/openGemini/lib/util/lifted/influx/influxql"
)

func TestCheckSourcePreservesQualifiedDatabaseAndRP(t *testing.T) {
	source, ok := CheckSource(influxql.Sources{&influxql.Measurement{
		Database:        "db0",
		RetentionPolicy: "autogen",
		Name:            "tab",
	}})
	if !ok {
		t.Fatal("expected qualified source to be accepted")
	}
	if source.Database != "db0" || source.RetentionPolicy != "autogen" || source.Name != "tab" {
		t.Fatalf("unexpected source: %+v", source)
	}
}

func TestCheckCondMarksUnboundedQueryAsWholeTimeRange(t *testing.T) {
	_, timeRange, ok := CheckCond(nil, nil)
	if !ok {
		t.Fatal("expected nil condition to parse")
	}
	if timeRange != &WholeTimeRange {
		t.Fatalf("expected WholeTimeRange for unbounded query, got %+v", timeRange)
	}
}
