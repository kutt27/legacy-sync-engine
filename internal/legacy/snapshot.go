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
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

type Snapshotter struct {
	q        Querier
	codec    *rowCodec
	entity   *semantic.Entity
	batch    int
	batchSeq *Sequencer
	log      *slog.Logger
}

func NewSnapshotter(q Querier, entity *semantic.Entity, nodeID string, batchSeq, originSeq *Sequencer, log *slog.Logger) *Snapshotter {
	return &Snapshotter{
		q:        q,
		codec:    &rowCodec{entity: entity, nodeID: nodeID, originSeq: originSeq, layout: newLayout(entity)},
		entity:   entity,
		batch:    entity.BatchSize,
		batchSeq: batchSeq,
		log:      log.With("table", entity.LegacyTable, "source", "snapshot"),
	}
}

func (s *Snapshotter) CaptureWatermark(ctx context.Context) (watermark, error) {
	table := s.entity.LegacyTable
	col := s.entity.WatermarkColumn

	var query string
	if s.entity.Detection == semantic.DetectionRowVersion {
		query = fmt.Sprintf(
			"SELECT ISNULL(CONVERT(bigint, MAX([%s])), 0) FROM [dbo].[%s] WITH (NOLOCK)", col, table)
	} else {
		query = fmt.Sprintf(
			"SELECT ISNULL(MAX([%s]), CONVERT(datetime2(3), '0001-01-01')) FROM [dbo].[%s] WITH (NOLOCK)", col, table)
	}

	rows, err := s.q.Query(ctx, query)
	if err != nil {
		return watermark{}, err
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return watermark{}, err
		}
		return watermark{}, fmt.Errorf("%s: watermark query returned no rows", table)
	}
	vals := rows.Values()
	if len(vals) != 1 {
		return watermark{}, fmt.Errorf("%s: watermark query returned %d columns", table, len(vals))
	}

	if s.entity.Detection == semantic.DetectionRowVersion {
		n, err := int64Of(vals[0])
		if err != nil {
			return watermark{}, err
		}
		return watermark{rv: uint64(n)}, nil
	}

	ts, ok := vals[0].(time.Time)
	if !ok {
		return watermark{}, fmt.Errorf("%s: watermark is %T, want time.Time", table, vals[0])
	}
	return watermark{ts: ts}, nil
}

func (s *Snapshotter) Run(ctx context.Context, emit Emitter) error {
	var lastPK string
	for {
		query := fmt.Sprintf(
			"SELECT TOP (@batch) %s FROM [dbo].[%s] WITH (NOLOCK) WHERE [%s] > @last ORDER BY [%s]",
			strings.Join(s.codec.layout.exprs, ", "), s.entity.LegacyTable, s.entity.LegacyPK, s.entity.LegacyPK,
		)
		rows, err := s.q.Query(ctx, query,
			sql.Named("batch", s.batch),
			sql.Named("last", lastPK),
		)
		if err != nil {
			return err
		}

		var (
			changes []*syncv1.Change
			nextPK  = lastPK
		)
		for rows.Next() {
			change, _, err := s.codec.decode(rows.Values())
			if err != nil {
				_ = rows.Close()
				return err
			}
			change.Op = syncv1.Op_OP_SNAPSHOT
			changes = append(changes, change)
			nextPK = change.LegacyPk
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()

		if len(changes) == 0 {
			return nil
		}

		eos := len(changes) < s.batch
		seq := s.batchSeq.Next()
		batch := &syncv1.ChangeBatch{
			FirstSeq:      seq,
			LastSeq:       seq,
			Changes:       changes,
			SentAt:        timestamppb.Now(),
			EosSnapshot:   eos,
			SnapshotTable: s.entity.LegacyTable,
		}
		if err := emit(ctx, batch); err != nil {
			return err
		}

		lastPK = nextPK
		if eos {
			return nil
		}
	}
}
