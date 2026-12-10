package legacy

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

const testUUID = "6f9619ff-8b86-d011-b42d-00c04fc964ff"

type fakeRows struct {
	rows [][]any
	i    int
	err  error
}

func (f *fakeRows) Next() bool {
	if f.i >= len(f.rows) {
		return false
	}
	f.i++
	return true
}

func (f *fakeRows) Values() []any { return f.rows[f.i-1] }
func (f *fakeRows) Err() error    { return f.err }
func (f *fakeRows) Close() error  { return nil }

type fakeQuerier struct {
	queries []string
	args    [][]any
	results [][][]any
	err     error
}

func (q *fakeQuerier) Query(_ context.Context, query string, args ...any) (RowIterator, error) {
	q.queries = append(q.queries, query)
	q.args = append(q.args, args)
	if q.err != nil {
		return nil, q.err
	}
	i := len(q.queries) - 1
	if i >= len(q.results) {
		return &fakeRows{}, nil
	}
	return &fakeRows{rows: q.results[i]}, nil
}

func namedArg(t *testing.T, args []any, name string) any {
	t.Helper()
	for _, a := range args {
		if n, ok := a.(sql.NamedArg); ok && n.Name == name {
			return n.Value
		}
	}
	t.Fatalf("missing named argument %q", name)
	return nil
}

func testEntity() *semantic.Entity {
	return &semantic.Entity{
		Name:            "customer",
		LegacyTable:     "Customers",
		LegacyPK:        "CustomerID",
		IdentityColumn:  "global_id",
		Detection:       semantic.DetectionRowVersion,
		WatermarkColumn: "rv",
		BatchSize:       2,
		PollInterval:    semantic.Duration(time.Millisecond),
		Fields: []semantic.Field{
			{Column: "Name", Name: "name", Type: semantic.TypeString},
			{Column: "CreditLimit", Name: "credit_limit", Type: semantic.TypeDecimal},
		},
	}
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPollerEmitsChangesAndAdvancesWatermark(t *testing.T) {
	row := []any{"1", testUUID, int64(10), time.Unix(1700000000, 0).UTC(), "Acme", "25000.00"}
	q := &fakeQuerier{results: [][][]any{{row}, {}}}
	entity := testEntity()
	p := NewPoller(q, entity, "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())

	var batches []*syncv1.ChangeBatch
	emit := func(_ context.Context, b *syncv1.ChangeBatch) error {
		batches = append(batches, b)
		return nil
	}

	n, err := p.pollOnce(context.Background(), emit)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if n != 1 || len(batches) != 1 || len(batches[0].Changes) != 1 {
		t.Fatalf("n=%d batches=%d", n, len(batches))
	}

	ch := batches[0].Changes[0]
	if ch.Op != syncv1.Op_OP_UPSERT {
		t.Errorf("op = %v", ch.Op)
	}
	if ch.LegacyPk != "1" || ch.EntityType != "customer" || ch.LegacyTable != "Customers" {
		t.Errorf("identity fields wrong: %+v", ch)
	}
	if ch.EntityVersion != 10 {
		t.Errorf("version = %d", ch.EntityVersion)
	}
	if ch.Origin.NodeId != "agent-1" || ch.Origin.Seq != 1 {
		t.Errorf("origin = %+v", ch.Origin)
	}
	if got := ch.Row.Fields["name"].GetS(); got != "Acme" {
		t.Errorf("name = %q", got)
	}
	if got := ch.Row.Fields["credit_limit"].GetDecimalStr(); got != "25000.00" {
		t.Errorf("credit_limit = %q", got)
	}
	if len(ch.EntityId) != 16 {
		t.Errorf("entity id length = %d", len(ch.EntityId))
	}
	if len(ch.ContentHash) != 32 || ch.ChangeId == "" {
		t.Errorf("hash/id not set")
	}
	if batches[0].LastSeq != 1 {
		t.Errorf("batch seq = %d", batches[0].LastSeq)
	}

	if _, err := p.pollOnce(context.Background(), emit); err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("empty poll emitted a batch")
	}
	wm := namedArg(t, q.args[1], "wm").([]byte)
	if got := rowversionToUint(t, wm); got != 10 {
		t.Errorf("second poll watermark = %d, want 10", got)
	}
}

func rowversionToUint(t *testing.T, b []byte) uint64 {
	t.Helper()
	if len(b) != 8 {
		t.Fatalf("rowversion width = %d", len(b))
	}
	var n uint64
	for _, x := range b {
		n = n<<8 | uint64(x)
	}
	return n
}

func TestPollerDoesNotAdvanceWatermarkWhenEmitFails(t *testing.T) {
	row := []any{"1", testUUID, int64(10), time.Unix(1700000000, 0).UTC(), "Acme", "1.00"}
	q := &fakeQuerier{results: [][][]any{{row}, {row}}}
	p := NewPoller(q, testEntity(), "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())

	calls := 0
	failing := func(_ context.Context, _ *syncv1.ChangeBatch) error {
		calls++
		return errors.New("stream down")
	}

	if _, err := p.pollOnce(context.Background(), failing); err == nil {
		t.Fatal("expected emit error")
	}
	if _, err := p.pollOnce(context.Background(), failing); err == nil {
		t.Fatal("expected emit error")
	}
	if calls != 2 {
		t.Fatalf("emit calls = %d", calls)
	}
	for i, args := range q.args {
		if got := rowversionToUint(t, namedArg(t, args, "wm").([]byte)); got != 0 {
			t.Errorf("poll %d watermark advanced to %d despite emit failure", i, got)
		}
	}
}

func TestPollerTimestampUsesTupleWatermark(t *testing.T) {
	entity := testEntity()
	entity.Detection = semantic.DetectionTimestamp
	entity.WatermarkColumn = "UpdatedAt"

	ts := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	row := []any{"7", testUUID, ts, ts, "Acme", "1.00"}
	q := &fakeQuerier{results: [][][]any{{row}, {}}}
	p := NewPoller(q, entity, "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())

	emit := func(_ context.Context, _ *syncv1.ChangeBatch) error { return nil }
	if _, err := p.pollOnce(context.Background(), emit); err != nil {
		t.Fatal(err)
	}
	if _, err := p.pollOnce(context.Background(), emit); err != nil {
		t.Fatal(err)
	}

	args := q.args[1]
	if got := namedArg(t, args, "pk"); got != "7" {
		t.Errorf("pk watermark = %v, want 7", got)
	}
	if got := namedArg(t, args, "wm").(time.Time); !got.Equal(ts) {
		t.Errorf("ts watermark = %v, want %v", got, ts)
	}
	if got := q.queries[0]; !strings.Contains(got, "UpdatedAt") || !strings.Contains(got, "ORDER BY") {
		t.Errorf("unexpected query: %s", got)
	}
}

func TestJournalDropsSelfOriginAndAdvances(t *testing.T) {
	reg, err := semantic.Load("../../config/semantic/*.yaml")
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	rows := [][]any{
		{int64(1), "7", "Customers", testUUID, "agent-1", int64(0), time.Now()},
		{int64(2), "8", "Customers", testUUID, "agent-2", int64(0), time.Now()},
	}
	q := &fakeQuerier{results: [][][]any{rows}}
	d := NewJournalDrainer(q, reg, "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())

	var batches []*syncv1.ChangeBatch
	emit := func(_ context.Context, b *syncv1.ChangeBatch) error {
		batches = append(batches, b)
		return nil
	}

	n, err := d.drainOnce(context.Background(), emit)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if n != 1 || len(batches) != 1 || len(batches[0].Changes) != 1 {
		t.Fatalf("n=%d batches=%d", n, len(batches))
	}
	ch := batches[0].Changes[0]
	if ch.Op != syncv1.Op_OP_DELETE || ch.LegacyPk != "8" {
		t.Errorf("change = %+v", ch)
	}
	if ch.EntityType != "customer" {
		t.Errorf("entity type = %q", ch.EntityType)
	}
	if d.lastID != 2 {
		t.Errorf("lastID = %d, want 2", d.lastID)
	}

	if _, err := d.drainOnce(context.Background(), emit); err != nil {
		t.Fatal(err)
	}
	if got := namedArg(t, q.args[1], "last"); got != int64(2) {
		t.Errorf("second drain watermark = %v", got)
	}
}

func TestSnapshotEmitsEOS(t *testing.T) {
	row := []any{"1", testUUID, int64(10), time.Unix(1700000000, 0).UTC(), "Acme", "1.00"}
	q := &fakeQuerier{results: [][][]any{{row}}}
	s := NewSnapshotter(q, testEntity(), "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())

	var batches []*syncv1.ChangeBatch
	emit := func(_ context.Context, b *syncv1.ChangeBatch) error {
		batches = append(batches, b)
		return nil
	}

	if err := s.Run(context.Background(), emit); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("batches = %d", len(batches))
	}
	b := batches[0]
	if !b.EosSnapshot || b.SnapshotTable != "Customers" {
		t.Errorf("eos=%v table=%q", b.EosSnapshot, b.SnapshotTable)
	}
	if b.Changes[0].Op != syncv1.Op_OP_SNAPSHOT {
		t.Errorf("op = %v", b.Changes[0].Op)
	}
}

func TestCaptureWatermarkRowversion(t *testing.T) {
	q := &fakeQuerier{results: [][][]any{{{int64(42)}}}}
	s := NewSnapshotter(q, testEntity(), "agent-1", NewSequencer(0), NewSequencer(0), quietLogger())
	wm, err := s.CaptureWatermark(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if wm.rv != 42 {
		t.Errorf("watermark = %d", wm.rv)
	}
}
