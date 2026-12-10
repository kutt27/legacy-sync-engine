package legacy

import (
	"context"
	"log/slog"

	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

func Bootstrap(ctx context.Context, q Querier, entity *semantic.Entity, nodeID string,
	batchSeq, originSeq *Sequencer, log *slog.Logger, emit Emitter) error {

	log = log.With("table", entity.LegacyTable, "entity", entity.Name)

	snap := NewSnapshotter(q, entity, nodeID, batchSeq, originSeq, log)
	wm, err := snap.CaptureWatermark(ctx)
	if err != nil {
		return err
	}
	log.Info("snapshot start", "watermark_rv", wm.rv, "watermark_ts", wm.ts)

	if err := snap.Run(ctx, emit); err != nil {
		return err
	}
	log.Info("snapshot complete, switching to watermark polling")

	poller := NewPoller(q, entity, nodeID, batchSeq, originSeq, log)
	poller.SetWatermark(wm)
	return poller.Run(ctx, emit)
}
