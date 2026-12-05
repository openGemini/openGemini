// Copyright 2026 openGemini Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package executor_test

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/openGemini/openGemini/engine/executor"
	"github.com/openGemini/openGemini/engine/hybridqp"
	"github.com/openGemini/openGemini/lib/util/lifted/influx/influxql"
	"github.com/stretchr/testify/require"
)

func buildSeriesLimitRowDataType() hybridqp.RowDataType {
	return hybridqp.NewRowDataTypeImpl(
		influxql.VarRef{Val: "f", Type: influxql.Float},
		influxql.VarRef{Val: "s", Type: influxql.String},
	)
}

// seriesLimitRows is the expected content of one tag group of a chunk.
type seriesLimitRows struct {
	tags      string
	times     []int64
	intervals []int // interval indexes relative to the first row of the group
	floats    []interface{}
	strings   []interface{}
}

// buildSeriesLimitChunk builds a chunk with one tag group per element of rows.
// A nil value in floats or strings is a null.
func buildSeriesLimitChunk(name string, rows ...seriesLimitRows) executor.Chunk {
	c := executor.NewChunkBuilder(buildSeriesLimitRowDataType()).NewChunk(name)
	for _, r := range rows {
		base := c.Len()
		c.AppendTagsAndIndex(*ParseChunkTags(r.tags), base)
		for _, idx := range r.intervals {
			c.AppendIntervalIndex(base + idx)
		}
		c.AppendTimes(r.times)
		for _, v := range r.floats {
			if v == nil {
				c.Column(0).AppendNil()
				continue
			}
			c.Column(0).AppendFloatValue(v.(float64))
			c.Column(0).AppendNotNil()
		}
		for _, v := range r.strings {
			if v == nil {
				c.Column(1).AppendNil()
				continue
			}
			c.Column(1).AppendStringValue(v.(string))
			c.Column(1).AppendNotNil()
		}
	}
	return c
}

func seriesLimitColumnValues(c executor.Chunk) ([]interface{}, []interface{}) {
	floats := make([]interface{}, 0, c.Len())
	strs := make([]interface{}, 0, c.Len())
	floatIdx, strIdx := 0, 0
	for i := 0; i < c.Len(); i++ {
		if c.Column(0).IsNilV2(i) {
			floats = append(floats, nil)
		} else {
			floats = append(floats, c.Column(0).FloatValue(floatIdx))
			floatIdx++
		}
		if c.Column(1).IsNilV2(i) {
			strs = append(strs, nil)
		} else {
			strs = append(strs, c.Column(1).StringValue(strIdx))
			strIdx++
		}
	}
	return floats, strs
}

func runSeriesLimitTransform(t *testing.T, limit, offset int, inChunks []executor.Chunk) []executor.Chunk {
	rowDataType := buildSeriesLimitRowDataType()
	source := NewSourceFromMultiChunk(rowDataType, inChunks)
	trans := executor.NewSeriesLimitTransform([]hybridqp.RowDataType{rowDataType}, []hybridqp.RowDataType{rowDataType}, limit, offset)
	sink := NewNilSink(rowDataType)
	require.NoError(t, executor.Connect(source.Output, trans.Inputs[0]))
	require.NoError(t, executor.Connect(trans.Outputs[0], sink.Input))

	processors := executor.Processors{source, trans, sink}
	executors := executor.NewPipelineExecutor(processors)
	require.NoError(t, executors.Execute(context.Background()))
	executors.Release()
	return sink.Chunks
}

func assertSeriesLimitChunks(t *testing.T, expected, actual []executor.Chunk) {
	require.Equal(t, len(expected), len(actual), "number of chunks")
	for i := range expected {
		require.Equal(t, expected[i].Name(), actual[i].Name())
		require.Equal(t, expected[i].Tags(), actual[i].Tags())
		require.Equal(t, expected[i].TagIndex(), actual[i].TagIndex())
		require.Equal(t, expected[i].IntervalIndex(), actual[i].IntervalIndex())
		require.Equal(t, expected[i].Time(), actual[i].Time())

		expFloats, expStrings := seriesLimitColumnValues(expected[i])
		actFloats, actStrings := seriesLimitColumnValues(actual[i])
		require.Equal(t, expFloats, actFloats)
		require.Equal(t, expStrings, actStrings)
	}
}

// The input has the series host=a, host=b, host=c and host=d. host=c spans
// both chunks.
var (
	seriesLimitHostA = seriesLimitRows{tags: "host=a", times: []int64{1, 2}, intervals: []int{0, 1},
		floats: []interface{}{1.0, nil}, strings: []interface{}{"a1", "a2"}}
	seriesLimitHostB = seriesLimitRows{tags: "host=b", times: []int64{3}, intervals: []int{0},
		floats: []interface{}{3.0}, strings: []interface{}{nil}}
	seriesLimitHostC1 = seriesLimitRows{tags: "host=c", times: []int64{4, 5}, intervals: []int{0, 1},
		floats: []interface{}{nil, 5.0}, strings: []interface{}{"c4", "c5"}}
	seriesLimitHostC2 = seriesLimitRows{tags: "host=c", times: []int64{6}, intervals: []int{0},
		floats: []interface{}{6.0}, strings: []interface{}{"c6"}}
	seriesLimitHostD = seriesLimitRows{tags: "host=d", times: []int64{7, 8}, intervals: []int{0, 1},
		floats: []interface{}{7.0, 8.0}, strings: []interface{}{nil, "d8"}}
)

func buildSeriesLimitInput() []executor.Chunk {
	return []executor.Chunk{
		buildSeriesLimitChunk("mst", seriesLimitHostA, seriesLimitHostB, seriesLimitHostC1),
		buildSeriesLimitChunk("mst", seriesLimitHostC2, seriesLimitHostD),
	}
}

func TestSeriesLimitTransform(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int
		offset   int
		expected []executor.Chunk
	}{
		{
			name:  "slimit keeps the first series",
			limit: 2,
			expected: []executor.Chunk{
				buildSeriesLimitChunk("mst", seriesLimitHostA, seriesLimitHostB),
			},
		},
		{
			name:   "series spanning two chunks",
			limit:  1,
			offset: 2,
			expected: []executor.Chunk{
				buildSeriesLimitChunk("mst", seriesLimitHostC1),
				buildSeriesLimitChunk("mst", seriesLimitHostC2),
			},
		},
		{
			name:   "slimit and soffset across the chunk boundary",
			limit:  2,
			offset: 1,
			expected: []executor.Chunk{
				buildSeriesLimitChunk("mst", seriesLimitHostB, seriesLimitHostC1),
				buildSeriesLimitChunk("mst", seriesLimitHostC2),
			},
		},
		{
			name:   "soffset without slimit",
			offset: 3,
			expected: []executor.Chunk{
				buildSeriesLimitChunk("mst", seriesLimitHostD),
			},
		},
		{
			name:     "slimit larger than the number of series",
			limit:    10,
			expected: buildSeriesLimitInput(),
		},
		{
			name:     "soffset beyond the last series",
			limit:    1,
			offset:   4,
			expected: []executor.Chunk{},
		},
		{
			name:   "slimit at the largest integer with soffset",
			limit:  math.MaxInt,
			offset: 1,
			expected: []executor.Chunk{
				buildSeriesLimitChunk("mst", seriesLimitHostB, seriesLimitHostC1),
				buildSeriesLimitChunk("mst", seriesLimitHostC2, seriesLimitHostD),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := runSeriesLimitTransform(t, tc.limit, tc.offset, buildSeriesLimitInput())
			assertSeriesLimitChunks(t, tc.expected, actual)
		})
	}
}

func TestSeriesLimitTransform_MeasurementName(t *testing.T) {
	// Rows of different measurements belong to different series, even if
	// their tags are the same.
	rows := seriesLimitRows{tags: "host=a", times: []int64{1}, intervals: []int{0},
		floats: []interface{}{1.0}, strings: []interface{}{"a1"}}
	input := []executor.Chunk{
		buildSeriesLimitChunk("mst1", rows),
		buildSeriesLimitChunk("mst2", rows),
	}

	actual := runSeriesLimitTransform(t, 1, 1, input)
	assertSeriesLimitChunks(t, []executor.Chunk{buildSeriesLimitChunk("mst2", rows)}, actual)
}

func TestSeriesLimitTransform_RecycledInput(t *testing.T) {
	// Upstream operators reuse a chunk once it has been read, so the chunks
	// sent by the transform must not share storage with its input.
	rowDataType := buildSeriesLimitRowDataType()
	trans := executor.NewSeriesLimitTransform([]hybridqp.RowDataType{rowDataType}, []hybridqp.RowDataType{rowDataType}, 2, 0)
	input := executor.NewChunkPort(rowDataType)
	output := executor.NewChunkPort(rowDataType)
	require.NoError(t, executor.Connect(input, trans.Inputs[0]))
	require.NoError(t, executor.Connect(trans.Outputs[0], output))

	done := make(chan error, 1)
	go func() {
		done <- trans.Work(context.Background())
	}()

	for _, tc := range []struct {
		name     string
		input    []seriesLimitRows
		expected []seriesLimitRows
	}{
		{
			name:     "all series kept",
			input:    []seriesLimitRows{seriesLimitHostA},
			expected: []seriesLimitRows{seriesLimitHostA},
		},
		{
			name:     "some series kept",
			input:    []seriesLimitRows{seriesLimitHostB, seriesLimitHostC1},
			expected: []seriesLimitRows{seriesLimitHostB},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := buildSeriesLimitChunk("mst", tc.input...)
			input.State <- c
			actual := <-output.State

			// Refill the input chunk the way a CircularChunkPool reuses it.
			c.Reset()
			buildSeriesLimitChunk("mst", seriesLimitHostD).CopyTo(c)

			assertSeriesLimitChunks(t, []executor.Chunk{buildSeriesLimitChunk("mst", tc.expected...)}, []executor.Chunk{actual})
		})
	}

	input.Close()
	_, ok := <-output.State
	require.False(t, ok)
	require.NoError(t, <-done)
}

func TestLogicalSeriesLimit(t *testing.T) {
	schema := createQuerySchema()
	reader := executor.NewLogicalReader(executor.NewLogicalSeries(schema), schema)

	seriesLimit := executor.NewLogicalSeriesLimit(reader, schema, 2, 1)
	limit, offset := seriesLimit.LimitAndOffset()
	require.Equal(t, 2, limit)
	require.Equal(t, 1, offset)
	require.Equal(t, reader.RowDataType().Fields(), seriesLimit.RowDataType().Fields())
	require.Equal(t, "LogicalSeriesLimit", seriesLimit.String())

	rowLimit := executor.NewLogicalLimit(reader, schema, executor.LimitTransformParameters{Limit: 2, Offset: 1})
	require.NotEqual(t, rowLimit.Digest(), seriesLimit.Digest())

	clone := seriesLimit.Clone().(*executor.LogicalSeriesLimit)
	require.NotEqual(t, seriesLimit.ID(), clone.ID())
	limit, offset = clone.LimitAndOffset()
	require.Equal(t, []int{2, 1}, []int{limit, offset})

	renewed := seriesLimit.New([]hybridqp.QueryNode{reader}, schema, nil).(*executor.LogicalSeriesLimit)
	limit, offset = renewed.LimitAndOffset()
	require.Equal(t, []int{2, 1}, []int{limit, offset})

	planWriter := executor.NewLogicalPlanWriterImpl(&strings.Builder{})
	seriesLimit.Explain(planWriter)
	require.Contains(t, planWriter.String(), "LogicalSeriesLimit(slimit=[2],soffset=[1]")
}
