package cli

import (
	"forgecache/cache"
	"forgecache/internal/contract"
)

type migrateReceipt struct {
	Version int `json:"version"`
	cache.Migration
}

func runMigrate(a app, args []string) error {
	flags := a.flags("migrate", "Upgrade validated v1 action index records to the v2 index generation. Bad records are reported and left untouched.")
	dryRun := flags.Bool("dry-run", false, "report what would be adopted without writing the v2 index")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	report, err := store.MigrateActions(a.ctx, *dryRun, nil)
	return a.emit(migrateReceipt{Version: contract.Version, Migration: report}, err)
}
