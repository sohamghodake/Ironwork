// Package retention runs the leader-only sweep that deletes finished jobs
// (with their timelines and dispatch commands) once they are older than the
// configured retention, so a long-running public demo does not grow without
// bound.
package retention

import (
	"context"
	"time"

	"github.com/rs/zerolog"
)

// Store is the slice of store.Store the sweep needs.
type Store interface {
	DeleteFinishedBefore(ctx context.Context, cutoff time.Time) (int64, error)
}

// Leadership gates the sweep to the Raft leader.
type Leadership interface {
	IsLeader() bool
}

// Run deletes jobs finished more than keep ago, every interval while this
// scheduler leads, until ctx is done. keep <= 0 disables the sweep.
func Run(ctx context.Context, st Store, lead Leadership, keep, interval time.Duration, log zerolog.Logger) {
	if keep <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !lead.IsLeader() {
				continue
			}
			n, err := st.DeleteFinishedBefore(ctx, time.Now().Add(-keep))
			if err != nil {
				log.Error().Err(err).Msg("retention sweep failed")
				continue
			}
			if n > 0 {
				log.Info().Int64("jobs", n).Dur("retention", keep).Msg("retention sweep deleted finished jobs")
			}
		}
	}
}
