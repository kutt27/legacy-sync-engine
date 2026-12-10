package legacy

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/dedup"
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

type Emitter func(context.Context, *syncv1.ChangeBatch) error

type watermark struct {
	rv uint64
	ts time.Time
	pk string
}

type layout struct {
	exprs []string
}

func newLayout(e *semantic.Entity) *layout {
	exprs := []string{
		fmt.Sprintf("CONVERT(nvarchar(128), [%s])", e.LegacyPK),
		fmt.Sprintf("CONVERT(nvarchar(36), [%s])", e.IdentityColumn),
	}
	if e.Detection == semantic.DetectionRowVersion {
		exprs = append(exprs, fmt.Sprintf("CONVERT(bigint, [%s])", e.WatermarkColumn))
	} else {
		exprs = append(exprs, fmt.Sprintf("[%s]", e.WatermarkColumn))
	}
	exprs = append(exprs, "[UpdatedAt]")
	for _, f := range e.Fields {
		switch f.Type {
		case semantic.TypeDecimal:
			exprs = append(exprs, fmt.Sprintf("CONVERT(nvarchar(64), [%s])", f.Column))
		case semantic.TypeUUID:
			exprs = append(exprs, fmt.Sprintf("CONVERT(nvarchar(36), [%s])", f.Column))
		default:
			exprs = append(exprs, fmt.Sprintf("[%s]", f.Column))
		}
	}
	return &layout{exprs: exprs}
}

type rowCodec struct {
	entity    *semantic.Entity
	nodeID    string
	originSeq *Sequencer
	layout    *layout
}

func (c *rowCodec) decode(vals []any) (*syncv1.Change, watermark, error) {
	want := 4 + len(c.entity.Fields)
	if len(vals) != want {
		return nil, watermark{}, fmt.Errorf("%s: got %d columns, want %d", c.entity.LegacyTable, len(vals), want)
	}

	pk := textOf(vals[0])
	entityID, err := uuidBytes(vals[1])
	if err != nil {
		return nil, watermark{}, fmt.Errorf("%s.%s: %w", c.entity.LegacyTable, c.entity.IdentityColumn, err)
	}

	fields := &syncv1.FieldSet{Fields: make(map[string]*syncv1.Value, len(c.entity.Fields))}
	for i, f := range c.entity.Fields {
		value, err := encodeField(vals[4+i], f.Type)
		if err != nil {
			return nil, watermark{}, fmt.Errorf("%s.%s: %w", c.entity.LegacyTable, f.Column, err)
		}
		fields.Fields[f.Name] = value
	}

	var (
		version uint64
		source  time.Time
		next    watermark
	)

	if t, ok := vals[3].(time.Time); ok {
		source = t
	}

	if c.entity.Detection == semantic.DetectionRowVersion {
		n, err := int64Of(vals[2])
		if err != nil {
			return nil, watermark{}, fmt.Errorf("%s.%s: %w", c.entity.LegacyTable, c.entity.WatermarkColumn, err)
		}
		version = uint64(n)
		next.rv = version
	} else {
		t, ok := vals[2].(time.Time)
		if !ok {
			return nil, watermark{}, fmt.Errorf("%s.%s: expected timestamp, got %T", c.entity.LegacyTable, c.entity.WatermarkColumn, vals[2])
		}
		version = uint64(t.UnixNano())
		source = t
		next.ts = t
		next.pk = pk
	}

	if source.IsZero() {
		source = time.Now()
	}

	hash := dedup.ContentHash(fields)
	change := &syncv1.Change{
		ChangeId:      dedup.ChangeID(c.entity.Name, pk, version, hash),
		EntityId:      entityID,
		EntityType:    c.entity.Name,
		LegacyTable:   c.entity.LegacyTable,
		LegacyPk:      pk,
		Op:            syncv1.Op_OP_UPSERT,
		EntityVersion: version,
		ContentHash:   hash,
		Row:           fields,
		Origin:        &syncv1.Origin{NodeId: c.nodeID, Seq: c.originSeq.Next()},
		Hlc:           &syncv1.Hlc{WallMs: time.Now().UnixMilli(), NodeId: c.nodeID},
		SourceTs:      timestamppb.New(source),
	}
	return change, next, nil
}

type Poller struct {
	q         Querier
	codec     *rowCodec
	entity    *semantic.Entity
	batch     int
	interval  time.Duration
	batchSeq  *Sequencer
	log       *slog.Logger
	watermark watermark
}

func NewPoller(q Querier, entity *semantic.Entity, nodeID string, batchSeq, originSeq *Sequencer, log *slog.Logger) *Poller {
	return &Poller{
		q:        q,
		codec:    &rowCodec{entity: entity, nodeID: nodeID, originSeq: originSeq, layout: newLayout(entity)},
		entity:   entity,
		batch:    entity.BatchSize,
		interval: entity.PollInterval.Std(),
		batchSeq: batchSeq,
		log:      log.With("table", entity.LegacyTable, "entity", entity.Name),
	}
}

func (p *Poller) SetWatermark(wm watermark) { p.watermark = wm }

func (p *Poller) Run(ctx context.Context, emit Emitter) error {
	interval := p.interval
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}

		n, err := p.pollOnce(ctx, emit)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			p.log.Warn("poll failed", "err", err)
		}

		wait := interval
		if n >= p.batch {
			wait = 0
		}
		timer.Reset(wait)
	}
}

func (p *Poller) pollOnce(ctx context.Context, emit Emitter) (int, error) {
	query, args := p.selectQuery()
	rows, err := p.q.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var (
		changes []*syncv1.Change
		next    = p.watermark
	)
	for rows.Next() {
		change, wm, err := p.codec.decode(rows.Values())
		if err != nil {
			return 0, err
		}
		changes = append(changes, change)
		next = wm
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(changes) == 0 {
		return 0, nil
	}

	seq := p.batchSeq.Next()
	batch := &syncv1.ChangeBatch{
		FirstSeq: seq,
		LastSeq:  seq,
		Changes:  changes,
		SentAt:   timestamppb.Now(),
	}
	if err := emit(ctx, batch); err != nil {
		return 0, err
	}

	p.watermark = next
	return len(changes), nil
}

func (p *Poller) selectQuery() (string, []any) {
	table := p.entity.LegacyTable
	wmCol := p.entity.WatermarkColumn
	exprs := strings.Join(p.codec.layout.exprs, ", ")

	if p.entity.Detection == semantic.DetectionRowVersion {
		query := fmt.Sprintf(
			"SELECT TOP (@batch) %s FROM [dbo].[%s] WITH (NOLOCK) WHERE [%s] > @wm ORDER BY [%s]",
			exprs, table, wmCol, wmCol,
		)
		return query, []any{
			sql.Named("batch", p.batch),
			sql.Named("wm", rowversionBytes(p.watermark.rv)),
		}
	}

	query := fmt.Sprintf(
		"SELECT TOP (@batch) %s FROM [dbo].[%s] WITH (NOLOCK) "+
			"WHERE ([%s] > @wm OR ([%s] = @wm AND [%s] > @pk)) ORDER BY [%s], [%s]",
		exprs, table, wmCol, wmCol, p.entity.LegacyPK, wmCol, p.entity.LegacyPK,
	)
	ts := p.watermark.ts
	if ts.IsZero() {
		ts = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return query, []any{
		sql.Named("batch", p.batch),
		sql.Named("wm", ts),
		sql.Named("pk", p.watermark.pk),
	}
}
