package intake

import (
	"context"
	"errors"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"strings"
	"testing"
)

func TestCommitUnknownOutranksEveryRecoverableClassification(t *testing.T) {
	for _, phase := range []string{"discover", "position", "restart", "claim", "import", "reject", "retry"} {
		for _, cause := range []error{context.DeadlineExceeded, ErrIncomplete, pgstore.ErrNoImportWork, pgstore.ErrImportConflict} {
			t.Run(phase+"/"+cause.Error(), func(t *testing.T) {
				r, s, a, l := fixture(t)
				err := fmt.Errorf("%w: %w", pgstore.ErrCommitUnknown, cause)
				s.queues[1] = append(s.queues[1], s.queues[0][0])
				switch phase {
				case "position":
					s.positionErr = err
				case "discover":
					s.discoverErr = err
				case "restart":
					s.position.Continuation = "old"
					a.listErr = archiveio.ErrContinuationExpired
					s.discoverErr = err
				case "claim":
					s.claimErr = err
				case "import":
					s.importErr = err
				case "reject":
					a.fetchErr = archiveio.ErrObject
					s.rejectErr = err
				case "retry":
					a.fetchErr = archiveio.ErrFetch
					s.retryErr = err
				}
				out, e := r.Run(t.Context(), l)
				if !errors.Is(e, pgstore.ErrCommitUnknown) || strings.Contains(strings.Join(s.called, ","), "audit") || out.Inserted != 0 || out.Imported != 0 || out.Quarantined != 0 {
					t.Fatal(out, e, s.called)
				}
			})
		}
	}
}
func TestCompositeVerificationTimeoutRetriesInsteadOfRejecting(t *testing.T) {
	for _, failure := range []error{context.DeadlineExceeded, context.Canceled} {
		for _, parentCanceled := range []bool{true, false} {
			t.Run(fmt.Sprint(failure, parentCanceled), func(t *testing.T) {
				r, s, a, l := fixture(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				a.fetch = func(context.Context) error {
					if parentCanceled {
						cancel()
					}
					return errors.Join(archiveio.ErrObject, failure)
				}
				out, e := r.Run(ctx, l)
				if out.Quarantined != 0 || strings.Contains(strings.Join(s.called, ","), "reject") {
					t.Fatal(out, e, s.called)
				}
				if parentCanceled {
					if !errors.Is(e, context.Canceled) || out.Retried != 0 {
						t.Fatal(out, e)
					}
				} else if !errors.Is(e, ErrIncomplete) || out.Retried != 1 {
					t.Fatal(out, e)
				}
			})
		}
	}
}
func TestDiscoveryTransportTimeoutStillProcessesQueue(t *testing.T) {
	r, s, a, l := fixture(t)
	a.listErr = context.DeadlineExceeded
	out, e := r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || out.Imported != 1 || s.importCalls != 1 || out.PageCommitted {
		t.Fatal(out, e)
	}
}
