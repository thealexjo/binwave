package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/config"
	"github.com/thealexjo/binwave/internal/pipeline"
	chsink "github.com/thealexjo/binwave/internal/sink/clickhouse"
)

// openStore opens the position store without creating anything, and returns what closes it.
func (e *Engine) openStore(ctx context.Context) (pipeline.Store, func(), error) {
	cp := e.cfg.Checkpoint
	if cp.Store == config.CheckpointFile {
		return checkpoint.NewFile(cp.FilePath), func() {}, nil
	}
	sink, err := chsink.Open(ctx, e.cfg.Target.ClickHouse, chsink.Options{Logger: e.log})
	if err != nil {
		return nil, nil, classify(fmt.Errorf("open ClickHouse: %w", err))
	}
	store := checkpoint.NewClickHouse(sink.Conn(), e.cfg.Target.ClickHouse.Database, cp.Table, nil)
	return store, func() { _ = sink.Close() }, nil
}

// Quarantined returns the tables that are set aside in the saved state, of those the configuration
// replicates, as the service lists them. A running service is asked over its control socket instead
// (control.Client).
func (e *Engine) Quarantined(ctx context.Context) ([]checkpoint.Quarantined, error) {
	store, closeStore, err := e.openStore(ctx)
	if err != nil {
		return nil, err
	}
	defer closeStore()

	pos, found, err := store.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("load the saved state: %w", err)
	}
	if !found {
		return nil, nil
	}
	entries, err := checkpoint.DecodeQuarantine(pos.Quarantine)
	if err != nil {
		return nil, fmt.Errorf("load the saved state: %w", err)
	}
	router := pipeline.NewRouter(e.cfg.Tables)
	return slices.DeleteFunc(entries, func(q checkpoint.Quarantined) bool { return !router.Replicates(q.Table) }), nil
}
