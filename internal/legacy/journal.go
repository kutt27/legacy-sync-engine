package legacy

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/dedup"
	"github.com/kutt27/legacy-sync-engine/internal/observability"
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

const deleteJournalQuery = `
SELECT TOP (@batch)
    journal_id,
    CONVERT(nvarchar(128), legacy_pk),
    legacy_table,
    CASE WHEN entity_id IS NULL THEN NULL ELSE CONVERT(nvarchar(36), entity_id) END,
    ISNULL(origin_node, N''),
    ISNULL(origin_seq, 0),
    deleted_at
FROM dbo.sync_delete_journal WITH (NOLOCK)
WHERE journal_id > @last
ORDER BY journal_id`

type JournalDrainer struct {
	q         Querier
	registry  *semantic.Registry
	nodeID    string
	batch     int
	interval  time.Duration
	batchSeq  *Sequencer
	originSeq *Sequencer
	lastID    int64
	log       *slog.Logger
}

func NewJournalDrainer(q Querier, registry *semantic.Registry, nodeID string, batchSeq, originSeq *Sequencer, log *slog.Logger) *JournalDrainer {
	return &JournalDrainer{
		q:         q,
		registry:  registry,
		nodeID:    nodeID,
		batch:     500,
		interval:  200 * time.Millisecond,
		batchSeq:  batchSeq,
		originSeq: originSeq,
		log:       log.With("source", "delete_journal"),
	}
}

func (d *JournalDrainer) Run(ctx context.Context, emit Emitter) error {
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}

		n, err := d.drainOnce(ctx, emit)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			d.log.Warn("drain failed", "err", err)
		}

		wait := d.interval
		if n >= d.batch {
			wait = 0
		}
		timer.Reset(wait)
	}
}

func (d *JournalDrainer) drainOnce(ctx context.Context, emit Emitter) (int, error) {
	rows, err := d.q.Query(ctx, deleteJournalQuery,
		sql.Named("batch", d.batch),
		sql.Named("last", d.lastID),
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var (
		changes []*syncv1.Change
		next    = d.lastID
	)
	for rows.Next() {
		vals := rows.Values()

		id, err := int64Of(vals[0])
		if err != nil {
			return 0, fmt.Errorf("journal id: %w", err)
		}
		next = id

		pk := textOf(vals[1])
		table := textOf(vals[2])
		originNode := textOf(vals[4])

		if originNode == d.nodeID {
			observability.DedupeSuppressed.WithLabelValues("agent", "self_origin_delete").Inc()
			continue
		}

		var entityID []byte
		if vals[3] != nil {
			entityID, err = uuidBytes(vals[3])
			if err != nil {
				return 0, fmt.Errorf("journal %d entity id: %w", id, err)
			}
		}

		entityType := table
		if e, ok := d.registry.ByTable(table); ok {
			entityType = e.Name
		}

		fields := &syncv1.FieldSet{Fields: map[string]*syncv1.Value{}}
		hash := dedup.ContentHash(fields)
		version := uint64(id)

		changes = append(changes, &syncv1.Change{
			ChangeId:      dedup.ChangeID(entityType, pk, version, hash),
			EntityId:      entityID,
			EntityType:    entityType,
			LegacyTable:   table,
			LegacyPk:      pk,
			Op:            syncv1.Op_OP_DELETE,
			EntityVersion: version,
			ContentHash:   hash,
			Row:           fields,
			Origin:        &syncv1.Origin{NodeId: d.nodeID, Seq: d.originSeq.Next()},
			Hlc:           &syncv1.Hlc{WallMs: time.Now().UnixMilli(), NodeId: d.nodeID},
			SourceTs:      timestamppb.Now(),
		})
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	if len(changes) == 0 {
		d.lastID = next
		return 0, nil
	}

	seq := d.batchSeq.Next()
	batch := &syncv1.ChangeBatch{
		FirstSeq: seq,
		LastSeq:  seq,
		Changes:  changes,
		SentAt:   timestamppb.Now(),
	}
	if err := emit(ctx, batch); err != nil {
		return 0, err
	}

	d.lastID = next
	return len(changes), nil
}
