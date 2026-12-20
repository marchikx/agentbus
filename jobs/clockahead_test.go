package jobs

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// After the wall clock is stepped back, a turn stopped after the step is
// ended later in the queue's order than an end stamped before the step. That
// earlier end now carries a time after "now". EndedTurns pages in end order and
// stops at the first end after atOrBefore, so the later, stopped turns stay
// unrecorded until the clock reaches that earlier end. The clock here is
// injected, as in TestReconcileAfterClockMovesBackDelivers; no host clock moves.
//
// before is how long before the step the first turn ended.
func TestStoppedTurnsAfterAClockStepBackAreRecordedPromptly(t *testing.T) {
	for _, c := range []struct{ step, before time.Duration }{
		{time.Minute, 0},
		{10 * time.Minute, 0},
		{time.Hour, 0},
		{time.Hour, 30 * time.Minute}, // it ended half a step before the step
	} {
		t.Run(fmt.Sprintf("step_%v_ended_%v_before", c.step, c.before), func(t *testing.T) {
			now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
			q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), func() time.Time { return now }, "own_0123456789abcdef")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { q.Close() })
			st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			stop := func() queue.Job {
				t.Helper()
				j, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := q.Cancel(queue.DefaultTeam, j.ID); err != nil {
					t.Fatal(err)
				}
				return j
			}
			var cursor *queue.Job
			sweep := func() {
				t.Helper()
				var err error
				if _, cursor, err = RecordTurnEnds(q, st, cursor, now.Add(-TurnEndedGrace), 200); err != nil {
					t.Fatal(err)
				}
			}

			stop() // a turn ends; the sweep sees it inside the finisher's head start
			sweep()
			now = now.Add(c.before - c.step) // time passes, then the clock is stepped back
			afterStep := now
			stopped := []queue.Job{stop(), stop(), stop()}
			for _, wait := range []time.Duration{10 * time.Second, c.step - c.before - time.Second} {
				now = afterStep.Add(wait)
				sweep()
				got := 0
				for _, j := range stopped {
					if ended, err := st.TurnEnded(j.Turn); err != nil {
						t.Fatal(err)
					} else if ended {
						got++
					}
				}
				if got != len(stopped) {
					t.Errorf("%v after the step: %d of %d stopped turns have turn.ended", wait, got, len(stopped))
				}
			}
		})
	}
}
