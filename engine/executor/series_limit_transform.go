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

package executor

import (
	"bytes"
	"context"

	"github.com/openGemini/openGemini/engine/hybridqp"
	"github.com/openGemini/openGemini/lib/tracing"
	"github.com/openGemini/openGemini/lib/util/lifted/influx/query"
)

// SeriesLimitTransform implements SLIMIT and SOFFSET. A series is a run of
// rows with the same measurement name and tags, the same unit in which the
// rows are returned to the client. The series are counted in the order in
// which they arrive, so the transform must run above the merge of all inputs.
type SeriesLimitTransform struct {
	BaseProcessor

	Inputs  ChunkPorts
	Outputs ChunkPorts

	limit  int
	offset int

	// seriesNum is the number of series seen so far, including the current
	// series, whose name and tags are kept in currName and currTags.
	seriesNum int
	currName  string
	currTags  []byte
	keep      []bool

	coProcessor CoProcessor
	chunkPool   *CircularChunkPool
	param       *IteratorParams

	dag     *TransformDag
	vertex  *TransformVertex
	aborted bool

	ppSeriesLimitCost *tracing.Span
}

func NewSeriesLimitTransform(inRowDataType []hybridqp.RowDataType, outRowDataType []hybridqp.RowDataType, limit, offset int) *SeriesLimitTransform {
	if len(inRowDataType) != 1 || len(outRowDataType) != 1 {
		panic("NewSeriesLimitTransform raise error: the Inputs and Outputs should be 1")
	}

	trans := &SeriesLimitTransform{
		Inputs:      make(ChunkPorts, 0, len(inRowDataType)),
		Outputs:     make(ChunkPorts, 0, len(outRowDataType)),
		limit:       limit,
		offset:      offset,
		coProcessor: FixedColumnsIteratorHelper(outRowDataType[0]),
		chunkPool:   NewCircularChunkPool(CircularChunkNum, NewChunkBuilder(outRowDataType[0])),
		param:       &IteratorParams{},
	}

	for _, schema := range inRowDataType {
		trans.Inputs = append(trans.Inputs, NewChunkPort(schema))
	}

	for _, schema := range outRowDataType {
		trans.Outputs = append(trans.Outputs, NewChunkPort(schema))
	}

	return trans
}

type SeriesLimitTransformCreator struct {
}

func (c *SeriesLimitTransformCreator) Create(plan LogicalPlan, _ *query.ProcessorOptions) (Processor, error) {
	limit, offset := plan.(*LogicalSeriesLimit).LimitAndOffset()
	p := NewSeriesLimitTransform([]hybridqp.RowDataType{plan.Children()[0].RowDataType()}, []hybridqp.RowDataType{plan.RowDataType()}, limit, offset)
	return p, nil
}

var _ = RegistryTransformCreator(&LogicalSeriesLimit{}, &SeriesLimitTransformCreator{})

func (trans *SeriesLimitTransform) SetDag(dag *TransformDag) {
	trans.dag = dag
}

func (trans *SeriesLimitTransform) SetVertex(vertex *TransformVertex) {
	trans.vertex = vertex
}

func (trans *SeriesLimitTransform) Name() string {
	return "SeriesLimitTransform"
}

func (trans *SeriesLimitTransform) Explain() []ValuePair {
	return nil
}

func (trans *SeriesLimitTransform) Close() {
	for _, output := range trans.Outputs {
		output.Close()
	}
}

func (trans *SeriesLimitTransform) Work(ctx context.Context) error {
	span := trans.StartSpan("[SeriesLimit]TotalWorkCost", false)
	trans.ppSeriesLimitCost = tracing.Start(span, "series_limit_cost", false)
	defer func() {
		tracing.Finish(span, trans.ppSeriesLimitCost)
	}()

	runnable := func() {
		for {
			select {
			case c, ok := <-trans.Inputs[0].State:
				if !ok {
					return
				}
				tracing.StartPP(span)
				trans.work(c)
				tracing.EndPP(span)
			case <-ctx.Done():
				return
			}
		}
	}

	runnable()

	trans.Close()

	return nil
}

func (trans *SeriesLimitTransform) work(c Chunk) {
	tracing.StartPP(trans.ppSeriesLimitCost)
	defer tracing.EndPP(trans.ppSeriesLimitCost)

	tags, tagIndex := c.Tags(), c.TagIndex()
	trans.keep = trans.keep[:0]
	kept := 0
	for i := range tagIndex {
		start, end := tagRange(c, i)
		keep := start < end && trans.selectSeries(c.Name(), tags[i].GetTag())
		trans.keep = append(trans.keep, keep)
		if keep {
			kept++
		}
	}

	// The input chunk is copied instead of forwarded: its producer reuses it
	// once it has been read, while the consumers may still be reading it.
	switch kept {
	case 0:
	case len(tagIndex):
		newChunk := trans.chunkPool.GetChunk()
		c.CopyTo(newChunk)
		trans.sendChunk(newChunk)
	default:
		trans.sendChunk(trans.keepSelectedSeries(c))
	}

	if trans.limit > 0 && trans.seriesNum-trans.offset > trans.limit {
		trans.abortSinkTransform()
	}
}

// selectSeries counts the series of the rows with the given name and tags and
// reports whether the series is within SOFFSET and SLIMIT.
func (trans *SeriesLimitTransform) selectSeries(name string, tags []byte) bool {
	if trans.seriesNum == 0 || name != trans.currName || !bytes.Equal(tags, trans.currTags) {
		trans.seriesNum++
		trans.currName = name
		trans.currTags = append(trans.currTags[:0], tags...)
	}
	if trans.seriesNum <= trans.offset {
		return false
	}
	// seriesNum-offset cannot overflow, unlike offset+limit.
	return trans.limit == 0 || trans.seriesNum-trans.offset <= trans.limit
}

// keepSelectedSeries copies the rows of the tag groups marked in trans.keep
// into a new chunk.
func (trans *SeriesLimitTransform) keepSelectedSeries(c Chunk) Chunk {
	newChunk := trans.chunkPool.GetChunk()
	newChunk.SetName(c.Name())
	newChunk.SetGraph(c.GetGraph())

	intervalIndex := c.IntervalIndex()
	j := 0
	for i, keep := range trans.keep {
		if !keep {
			continue
		}
		start, end := tagRange(c, i)
		base := newChunk.Len()
		newChunk.AppendTagsAndIndex(c.Tags()[i], base)
		newChunk.AppendIntervalIndex(base)
		for ; j < len(intervalIndex) && intervalIndex[j] < end; j++ {
			if intervalIndex[j] > start {
				newChunk.AppendIntervalIndex(base + intervalIndex[j] - start)
			}
		}

		newChunk.AppendTimes(c.Time()[start:end])
		trans.param.chunkLen, trans.param.start, trans.param.end = base, start, end
		trans.coProcessor.WorkOnChunk(c, newChunk, trans.param)
	}
	return newChunk
}

// tagRange returns the rows [start, end) of the i-th tag group of the chunk.
func tagRange(c Chunk, i int) (int, int) {
	tagIndex := c.TagIndex()
	if i == len(tagIndex)-1 {
		return tagIndex[i], c.Len()
	}
	return tagIndex[i], tagIndex[i+1]
}

func (trans *SeriesLimitTransform) sendChunk(c Chunk) {
	trans.Outputs[0].State <- c
}

// abortSinkTransform stops the remote readers once all the selected series
// have been read, because the rows that follow are dropped anyway.
func (trans *SeriesLimitTransform) abortSinkTransform() {
	if trans.aborted || trans.dag == nil || trans.vertex == nil {
		return
	}
	trans.aborted = true

	if !trans.dag.canAbortFromLimit(trans.vertex) {
		return
	}

	go func() {
		trans.dag.DepthFirstWalkVertex(trans, trans.vertex)
	}()
}

func (trans *SeriesLimitTransform) Visit(vertex *TransformVertex) TransformVertexVisitor {
	if !vertex.transform.IsSink() {
		return trans
	}

	if rpc, ok := vertex.transform.(*RPCReaderTransform); ok {
		rpc.Abort()
	}

	return trans
}

func (trans *SeriesLimitTransform) GetOutputs() Ports {
	ports := make(Ports, 0, len(trans.Outputs))

	for _, output := range trans.Outputs {
		ports = append(ports, output)
	}
	return ports
}

func (trans *SeriesLimitTransform) GetInputs() Ports {
	ports := make(Ports, 0, len(trans.Inputs))

	for _, input := range trans.Inputs {
		ports = append(ports, input)
	}
	return ports
}

func (trans *SeriesLimitTransform) GetOutputNumber(port Port) int {
	for i, output := range trans.Outputs {
		if output == port {
			return i
		}
	}
	return INVALID_NUMBER
}

func (trans *SeriesLimitTransform) GetInputNumber(port Port) int {
	for i, input := range trans.Inputs {
		if input == port {
			return i
		}
	}
	return INVALID_NUMBER
}
