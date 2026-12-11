// Copyright 2026 The Agent Substrate Authors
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

package atepg

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

// queryTracer is a pgx QueryTracer and BatchTracer that opens one client span
// per statement or batch, so an RPC trace shows where its time went inside
// PostgreSQL. Statements are parameterized ($1, $2, ...), so db.query.text
// carries no argument values.
//
// Spans follow the OpenTelemetry database semantic conventions: the span name
// is the query summary ("SELECT actors", "UPDATE workers", "commit", "BATCH"),
// and the connection-level attributes are computed once from the pool
// configuration.
type queryTracer struct {
	tracer trace.Tracer
	// attrs holds db.system.name, server.address, server.port and
	// db.namespace, which are the same for every statement on the pool.
	attrs []attribute.KeyValue
}

var (
	_ pgx.QueryTracer = (*queryTracer)(nil)
	_ pgx.BatchTracer = (*queryTracer)(nil)
)

// newQueryTracer builds the tracer for pools opened from cc. The tracer is
// resolved once here rather than per statement.
func newQueryTracer(tp trace.TracerProvider, cc *pgx.ConnConfig) *queryTracer {
	return &queryTracer{
		tracer: tp.Tracer("atepg"),
		attrs: []attribute.KeyValue{
			semconv.DBSystemNamePostgreSQL,
			semconv.ServerAddress(cc.Host),
			semconv.ServerPort(int(cc.Port)),
			semconv.DBNamespace(cc.Database),
		},
	}
}

// querySpanKey marks a context whose statement span was opened by
// TraceQueryStart, so TraceQueryEnd never ends a span it did not start.
type querySpanKey struct{}

// batchSpanKey marks a context whose batch span was opened by
// TraceBatchStart, so TraceBatchQuery and TraceBatchEnd never touch a span
// they did not start.
type batchSpanKey struct{}

type batchSpanState struct {
	span  trace.Span
	mu    sync.Mutex
	err   error
	ended bool
}

func (t *queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	// Join sampled traces only. Statements issued from background work
	// (outbox polling, lease maintenance) carry no span, and opening a root
	// span for each would flood the backend with single-span traces. An
	// unsampled parent is skipped too: every sampler serverboot installs is
	// ParentBased, so its children could never be sampled, and skipping
	// them saves the non-recording span and context wrap per statement.
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ctx
	}
	name, attrs := t.statementSpanAttributes(data.SQL)
	ctx, span := t.tracer.Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...))
	return context.WithValue(ctx, querySpanKey{}, span)
}

func (*queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span, ok := ctx.Value(querySpanKey{}).(trace.Span)
	if !ok {
		return
	}
	// pgx.ErrNoRows never arrives here: pgx synthesizes it for the caller
	// after the rows are closed, so a lookup miss ends the span cleanly.
	if data.Err != nil {
		recordSpanError(span, data.Err)
	}
	span.End()
}

func (t *queryTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ctx
	}
	var queries []*pgx.QueuedQuery
	if data.Batch != nil {
		queries = data.Batch.QueuedQueries
	}
	name, attrs := t.batchSpanAttributes(queries)
	ctx, span := t.tracer.Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...))
	return context.WithValue(ctx, batchSpanKey{}, &batchSpanState{span: span})
}

func (*queryTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if data.Err == nil {
		return
	}
	state, ok := ctx.Value(batchSpanKey{}).(*batchSpanState)
	if !ok {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.ended && state.err == nil {
		state.err = data.Err
	}
}

func (*queryTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	state, ok := ctx.Value(batchSpanKey{}).(*batchSpanState)
	if !ok {
		return
	}
	state.mu.Lock()
	if state.ended {
		state.mu.Unlock()
		return
	}
	state.ended = true
	// Prefer the first statement error captured in TraceBatchQuery (preserving
	// SQLSTATE even if Close reports nil or a secondary transport error), and
	// fall back to TraceBatchEndData.Err for early SendBatch/close failures.
	err := state.err
	if err == nil {
		err = data.Err
	}
	state.mu.Unlock()

	if err != nil {
		recordSpanError(state.span, err)
	}
	state.span.End()
}

func (t *queryTracer) statementSpanAttributes(sql string) (string, []attribute.KeyValue) {
	operation, collection := querySummary(sql)
	attrs := make([]attribute.KeyValue, 0, len(t.attrs)+4)
	attrs = append(attrs, t.attrs...)
	attrs = append(attrs, semconv.DBQueryText(sql))
	name := "postgresql"
	if operation != "" {
		name = formatQuerySummary(operation, collection)
		attrs = append(attrs, semconv.DBOperationName(operation))
		if collection != "" {
			attrs = append(attrs, semconv.DBCollectionName(collection))
		}
		attrs = append(attrs, semconv.DBQuerySummary(name))
	}
	return name, attrs
}

func (t *queryTracer) batchSpanAttributes(queries []*pgx.QueuedQuery) (string, []attribute.KeyValue) {
	// Per OTel DB semconv, db.operation.batch.size should never be 1; treat a
	// single-statement batch identically to a single statement.
	if len(queries) == 1 {
		return t.statementSpanAttributes(queries[0].SQL)
	}
	attrs := make([]attribute.KeyValue, 0, len(t.attrs)+5)
	attrs = append(attrs, t.attrs...)
	if len(queries) == 0 {
		attrs = append(attrs, semconv.DBOperationName("BATCH"), semconv.DBQuerySummary("BATCH"))
		return "BATCH", attrs
	}

	firstSQL := queries[0].SQL
	firstOp, firstColl := querySummary(firstSQL)
	firstSummary := formatQuerySummary(firstOp, firstColl)
	sameSQL := true
	sameOp := firstOp != ""
	sameColl := firstColl != ""
	sameSummary := firstSummary != ""
	sqls := make([]string, len(queries))
	for i, q := range queries {
		sqls[i] = q.SQL
		if i == 0 {
			continue
		}
		if q.SQL != firstSQL {
			sameSQL = false
		}
		op, coll := querySummary(q.SQL)
		if op != firstOp {
			sameOp = false
		}
		if coll != firstColl {
			sameColl = false
		}
		if formatQuerySummary(op, coll) != firstSummary {
			sameSummary = false
		}
	}

	queryText := firstSQL
	if !sameSQL {
		queryText = strings.Join(sqls, "; ")
	}
	attrs = append(attrs,
		semconv.DBOperationBatchSize(len(queries)),
		semconv.DBQueryText(queryText),
	)

	opName := "BATCH"
	if sameOp {
		opName = "BATCH " + firstOp
	}
	attrs = append(attrs, semconv.DBOperationName(opName))
	if sameColl {
		attrs = append(attrs, semconv.DBCollectionName(firstColl))
	}
	summary := "BATCH"
	if sameSummary {
		summary = "BATCH " + firstSummary
	}
	attrs = append(attrs, semconv.DBQuerySummary(summary))
	return summary, attrs
}

func formatQuerySummary(operation, collection string) string {
	if operation == "" {
		return ""
	}
	if collection == "" {
		return operation
	}
	return operation + " " + collection
}

func recordSpanError(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	if code := pgErrCode(err); code != "" {
		// SQLSTATE is both the server's status code and the most
		// useful low-cardinality error class.
		span.SetAttributes(semconv.DBResponseStatusCode(code), semconv.ErrorTypeKey.String(code))
	} else {
		span.SetAttributes(semconv.ErrorTypeKey.String(fmt.Sprintf("%T", err)))
	}
}

// querySummary extracts the db.operation.name and db.collection.name of a
// statement: the leading keyword, and the single table it acts on. Both are
// returned as written, without case normalization, as the conventions ask.
//
// The store issues one hand-written statement per call, so a keyword scan is
// enough: the table follows INTO for INSERT, UPDATE for UPDATE, TABLE for
// LOCK, and the first FROM for SELECT and DELETE. A statement that reads
// several tables (any JOIN), none (SELECT clock_timestamp()) or only a
// subquery's (SELECT EXISTS(SELECT 1 FROM t)) has no collection, and DDL and
// transaction control report only their keyword.
func querySummary(sql string) (operation, collection string) {
	fields := strings.Fields(sql)
	if len(fields) == 0 {
		return "", ""
	}
	operation = fields[0]
	var marker string
	switch strings.ToUpper(operation) {
	case "SELECT", "DELETE":
		marker = "FROM"
	case "INSERT":
		marker = "INTO"
	case "LOCK":
		marker = "TABLE"
	case "UPDATE":
		return operation, collectionToken(fields, 1)
	default:
		return operation, ""
	}
	at := -1
	for i, f := range fields[1:] {
		switch {
		case strings.EqualFold(f, "JOIN"):
			return operation, ""
		case at < 0 && opensSubquery(f):
			// A subquery opened before the marker owns the first FROM,
			// as in SELECT EXISTS(SELECT 1 FROM t): the outer statement
			// reads no table of its own.
			return operation, ""
		case at < 0 && strings.EqualFold(f, marker):
			at = i + 2
		}
	}
	if at < 0 {
		return operation, ""
	}
	return operation, collectionToken(fields, at)
}

// opensSubquery reports whether a whitespace-delimited token starts a nested
// SELECT: "SELECT", "(SELECT" or "EXISTS(SELECT".
func opensSubquery(tok string) bool {
	return strings.EqualFold(tok[strings.LastIndexByte(tok, '(')+1:], "SELECT")
}

// collectionToken returns fields[i] stripped of surrounding punctuation, or
// "" when it is absent or is not a table identifier (a subquery or function
// call).
func collectionToken(fields []string, i int) string {
	if i >= len(fields) || strings.ContainsRune(fields[i], '(') {
		return ""
	}
	tok := strings.Trim(fields[i], "(),;")
	if tok == "" || strings.EqualFold(tok, "SELECT") {
		return ""
	}
	return tok
}
