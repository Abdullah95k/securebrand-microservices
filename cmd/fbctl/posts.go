package main

import (
	"context"
	"errors"
	"flag"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/persist"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/pg"
)

// postsOneTime counts what is stored under another time than its post's
// and, with --apply, repairs it (persist.OneTime). It prints counts only.
func postsOneTime(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("posts one-time", flag.ExitOnError)
	apply := fs.Bool("apply", false, "move everything to its post's time and delete the rows too many; without it, only count")
	_ = fs.Parse(args)
	if fs.NArg() != 0 {
		return errors.New("usage: fbctl posts one-time [--apply]")
	}
	db, err := pg.Open(ctx, cfg.Postgres.DSN, 2)
	if err != nil {
		return err
	}
	defer db.Close()
	o := persist.OneTime{DB: db}
	out := struct {
		Applied bool                `json:"applied"`
		Found   persist.TimeCounts  `json:"found"`
		Left    *persist.TimeCounts `json:"left,omitempty"`
	}{Applied: *apply}
	if out.Found, err = o.Count(ctx); err != nil {
		return err
	}
	if *apply {
		if err := o.Apply(ctx); err != nil {
			printJSON(out)
			return err
		}
		left, err := o.Count(ctx)
		if err != nil {
			return err
		}
		out.Left = &left
	}
	printJSON(out)
	if out.Left != nil && out.Left.Left() {
		return errors.New("posts one-time: some rows came back while it ran: is an older persister still running? Run it again once it is gone")
	}
	return nil
}
