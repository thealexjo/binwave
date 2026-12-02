package engine

import (
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/config"
)

// TestTheSavedQuarantineListsOnlyTablesTheConfigurationReplicates: read from the saved state without a
// service, the quarantine leaves out a table that tables.exclude no longer replicates, as the service
// does; its entry stays saved.
func TestTheSavedQuarantineListsOnlyTablesTheConfigurationReplicates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	saved := checkpoint.Position{GTIDSet: "u:1-7", Quarantine: checkpoint.EncodeQuarantine([]checkpoint.Quarantined{
		{Table: "shop.items", Reason: "r1"}, {Table: "shop.gone", Reason: "r2"},
	})}
	if err := checkpoint.NewFile(path).Save(t.Context(), saved); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	cfg.Tables.Include = []string{"shop.*"}
	cfg.Tables.Exclude = []string{"shop.gone"}
	cfg.Checkpoint = config.Checkpoint{Store: config.CheckpointFile, FilePath: path}

	got, err := New(cfg, slog.New(slog.DiscardHandler)).Quarantined(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Table != "shop.items" {
		t.Errorf("Quarantined() = %+v, want only shop.items", got)
	}
}
