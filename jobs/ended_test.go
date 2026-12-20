package jobs

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

const testLease = 30 * time.Second

func openQS(t *testing.T) (*queue.Queue, *store.Store) {
	t.Helper()
	q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close(); st.Close() })
	return q, st
}

// endTurn creates a turn job, runs it on r, and ends it with status/reason
// through q.End directly -- NOT control's finisher. So the job is ended in
// jobs.db with no turn.ended in the record, which is both the non-finisher end
// (a lost runner, a cancel) and the crash window the reconciler must close.
func endTurn(t *testing.T, q *queue.Queue, r queue.Runner, status, reason string) (turn, session string) {
	t.Helper()
	if _, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{}); err != nil {
		t.Fatal(err)
	}
	jb, a, ok, _, err := q.Take(r.ID, testLease, queue.LaneInteractive)
	if err != nil || !ok {
		t.Fatalf("take: ok=%v err=%v", ok, err)
	}
	if _, _, err := q.Start(r.ID, a.ID, a.Number, testLease); err != nil {
		t.Fatal(err)
	}
	res := json.RawMessage(`{"session":"` + jb.Session + `","state":"` + queue.TurnState(status) + `"}`)
	if _, err := q.End(r.ID, a.ID, a.Number, queue.Finish{Status: status, Reason: reason, Result: res}); err != nil {
		t.Fatalf("end %s: %v", status, err)
	}
	return jb.Turn, jb.Session
}

func newRunner(t *testing.T, q *queue.Queue) queue.Runner {
	t.Helper()
	r, err := q.RegisterRunner(queue.DefaultTeam, "r", []string{"agent:claude"}, queue.HashToken(queue.NewID("tok_")), nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// RecordTurnEnds writes turn.ended for every ended turn job whatever its
// outcome (completed, failed, canceled from a cancel), the state mapped as the
// turn's; and it does so for jobs ended without the finisher (the crash and
// lost-runner cases), which have no turn.ended until it runs. A second pass
// stores none (idempotent by job id).
func TestRecordTurnEndsEveryStateIdempotent(t *testing.T) {
	q, st := openQS(t)
	r := newRunner(t, q)
	fin, _ := endTurn(t, q, r, queue.Finished, "")
	fail, _ := endTurn(t, q, r, queue.Failed, queue.ReasonRunnerLost)
	canc, _ := endTurn(t, q, r, queue.Cancelled, "")

	// The finisher never ran, so the record holds no turn.ended yet.
	for _, tn := range []string{fin, fail, canc} {
		if ok, err := st.TurnEnded(tn); err != nil || ok {
			t.Fatalf("turn %s has turn.ended before reconcile: ok=%v err=%v", tn, ok, err)
		}
	}
	n, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50)
	if err != nil || n != 3 {
		t.Fatalf("reconcile: n=%d err=%v; want 3", n, err)
	}
	for _, tn := range []string{fin, fail, canc} {
		if ok, err := st.TurnEnded(tn); err != nil || !ok {
			t.Fatalf("turn %s missing turn.ended after reconcile: ok=%v err=%v", tn, ok, err)
		}
	}
	if n, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil || n != 0 {
		t.Fatalf("second reconcile: n=%d err=%v; want 0 (idempotent)", n, err)
	}
	// Each turn.ended carries the turn's state: cancelled reads as canceled.
	want := map[string]string{fin: "completed", fail: "failed", canc: "canceled"}
	for tn, state := range want {
		recs, err := st.After(0, store.Filter{Turn: tn}, 10)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		for _, rc := range recs {
			if rc.Kind == event.TurnEnded {
				var e event.Event
				if err := json.Unmarshal(rc.Data, &e); err != nil {
					t.Fatal(err)
				}
				got = e.State
			}
		}
		if got != state {
			t.Fatalf("turn %s turn.ended state = %q, want %q", tn, got, state)
		}
	}
}

// turn.ended is keyed on the turn and carries no session, so a turn refused
// before it ran (recorded only as turn.ended, with no run.started or
// turn.started) does NOT make its job's session "known" and does NOT appear as
// a phantom session in the snapshot (review P1, 2026-11-19).
func TestTurnEndedDoesNotCreateSession(t *testing.T) {
	q, st := openQS(t)
	r := newRunner(t, q)
	_, session := endTurn(t, q, r, queue.Failed, queue.ReasonSetup)
	if _, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil {
		t.Fatal(err)
	}
	if known, err := st.Known(session); err != nil || known {
		t.Fatalf("Known(%s) = %v, %v; want false (turn.ended must not create a session)", session, known, err)
	}
	snap, err := st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range snap.Sessions {
		if s.ID == session {
			t.Fatalf("snapshot has a phantom session %s conjured by turn.ended", session)
		}
	}
}

// A first turn cancelled while still queued never starts, so it has no
// turn.started. Its turn.ended still names the job's session, apart from the
// event's own session, and says canceled. A cancelled queued turn of a
// session the record does not hold (a turn refused before its session
// existed) makes no session.
func TestQueuedTurnStoppedEnds(t *testing.T) {
	q, st := openQS(t)
	made := func() queue.Job {
		j, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{})
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	j, none := made(), made()
	if j.Session == "" || j.Session == none.Session {
		t.Fatalf("sessions %q and %q", j.Session, none.Session)
	}
	// POST /api/v0/sessions made j's session; none's is only in jobs.db.
	if _, _, err := st.Append(event.Event{ID: "sc_" + j.Session, Kind: event.SessionCreated, Time: time.Now().UTC(), Session: j.Session}); err != nil {
		t.Fatal(err)
	}
	for _, jb := range []queue.Job{j, none} {
		if _, err := q.Cancel(queue.DefaultTeam, jb.ID); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil || n != 2 {
		t.Fatalf("stored %d turn.ended, err %v; want 2", n, err)
	}
	for _, jb := range []queue.Job{j, none} {
		recs, err := st.After(0, store.Filter{Turn: jb.Turn}, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) != 1 || recs[0].Kind != event.TurnEnded {
			t.Fatalf("turn %s records %+v", jb.Turn, recs)
		}
		var e event.Event
		if err := json.Unmarshal(recs[0].Data, &e); err != nil {
			t.Fatal(err)
		}
		if e.Session != "" || e.JobSession != jb.Session || e.State != queue.TurnCanceled {
			t.Fatalf("turn.ended %+v", e)
		}
	}
	if known, err := st.Known(none.Session); err != nil || known {
		t.Fatalf("Known(%s) = %v, %v; want false", none.Session, known, err)
	}
}

// A turn stopped before it started (here while still queued; on a runner,
// while its copy was being made) has no turn.started. Its turn.ended names the
// workspace control gave its job, so the put-away its end queues for an asked
// or forked workspace finds it (store.EventsOfKind). Before, the end named no
// workspace, its put-away was never queued, and the asked workspace was
// neither put away nor kept (12-16, TestXProcStoppedAskIsPutAway).
func TestTurnStoppedBeforeItStartedNamesItsWorkspace(t *testing.T) {
	q, st := openQS(t)
	const ws = ids.WorkspaceID("ws_a000000000000001")
	j, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi", Workspace: ws, Isolate: true, Asked: true}, queue.Links{})
	if err != nil {
		t.Fatal(err)
	}
	if j.Spec.Workspace != ws {
		t.Fatalf("the job's workspace is %q, want %s", j.Spec.Workspace, ws)
	}
	if _, err := q.Cancel(queue.DefaultTeam, j.ID); err != nil {
		t.Fatal(err)
	}
	if n, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil || n != 1 {
		t.Fatalf("stored %d turn.ended, err %v; want 1", n, err)
	}
	evs, err := st.EventsOfKind(string(event.TurnEnded), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Turn != j.Turn || evs[0].Workspace != string(ws) {
		t.Fatalf("turn.ended as the put-away reads it: %+v, want turn %s in workspace %s", evs, j.Turn, ws)
	}
}

// A turn that ended failed (its runner lost) still delivers its reply: the
// reconciler records turn.ended, and FireOns -- reading the end from the
// record (store.TurnEnded), not from the jobs table -- queues the delivery.
// Nothing delivers until the end is in the record.
func TestFailedTurnStillDelivers(t *testing.T) {
	q, st := openQS(t)
	r := newRunner(t, q)
	turn, session := endTurn(t, q, r, queue.Failed, queue.ReasonRunnerLost)
	q.ReadReplyWith(func(s, tn string) (string, error) {
		if s == session && tn == turn {
			return "it ended: the runner was lost", nil
		}
		return "", nil
	})
	if _, err := q.RegisterOn(queue.DefaultTeam, queue.OnTurnCompleted, turn, "s_target", "", queue.Maker{}); err != nil {
		t.Fatal(err)
	}
	// Before the end is recorded, FireOns reads no end and delivers nothing.
	if n, err := q.FireOns(queue.DefaultTeam, st.TurnEnded, nil, nil, nil); err != nil || n != 0 {
		t.Fatalf("before reconcile: n=%d err=%v; want 0", n, err)
	}
	if _, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil {
		t.Fatal(err)
	}
	if n, err := q.FireOns(queue.DefaultTeam, st.TurnEnded, nil, nil, nil); err != nil || n != 1 {
		t.Fatalf("after reconcile: n=%d err=%v; want 1 (the failed turn delivers)", n, err)
	}
	list, err := q.List(queue.DefaultTeam, queue.Filter{Session: "s_target"}, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for _, j := range list {
		if j.Links.ResultOf != nil {
			got++
		}
	}
	if got != 1 {
		t.Fatalf("deliveries queued in s_target = %d, want 1", got)
	}
}

// A turn's turn.ended carries the job's end number, the queue's order of ends,
// and its job's session.
func TestTurnEndedCarriesEndNumber(t *testing.T) {
	q, st := openQS(t)
	r := newRunner(t, q)
	first, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{})
	if err != nil {
		t.Fatal(err)
	}
	turn, session := first.Turn, first.Session
	// A second request of the session, queued: the first end awaits it.
	if _, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "again", Session: ids.SessionID(session)}, queue.Links{}); err != nil {
		t.Fatal(err)
	}
	jb, a, ok, _, err := q.Take(r.ID, testLease, queue.LaneInteractive)
	if err != nil || !ok || jb.ID != first.ID {
		t.Fatalf("take: %s ok=%v err=%v", jb.ID, ok, err)
	}
	if _, _, err := q.Start(r.ID, a.ID, a.Number, testLease); err != nil {
		t.Fatal(err)
	}
	if _, err := q.End(r.ID, a.ID, a.Number, queue.Finish{Status: queue.Finished,
		Result: json.RawMessage(`{"session":"` + session + `","state":"finished"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := RecordTurnEnds(q, st, nil, time.Now().Add(time.Hour), 50); err != nil {
		t.Fatal(err)
	}
	j, err := q.JobByTurn(queue.DefaultTeam, turn)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := st.After(0, store.Filter{}, 100)
	if err != nil {
		t.Fatal(err)
	}
	var e event.Event
	for _, r := range recs {
		var x event.Event
		if err := json.Unmarshal(r.Data, &x); err != nil {
			t.Fatal(err)
		}
		if x.Kind == event.TurnEnded && x.Turn == turn {
			e = x
		}
	}
	if j.EndSeq == 0 || e.EndSeq != j.EndSeq || e.JobSession != session {
		t.Fatalf("turn.ended end_seq %d session %q; job end number %d, want it and %s", e.EndSeq, e.JobSession, j.EndSeq, session)
	}
}

// clockQS is openQS with a clock the test sets.
func clockQS(t *testing.T, now *time.Time) (*queue.Queue, *store.Store) {
	t.Helper()
	q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), func() time.Time { return *now }, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close(); st.Close() })
	return q, st
}

// stoppedTurn makes a turn and stops it while it is queued: an end the
// finisher never writes.
func stoppedTurn(t *testing.T, q *queue.Queue) queue.Job {
	t.Helper()
	j, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{})
	if err != nil {
		t.Fatal(err)
	}
	if j, err = q.Cancel(queue.DefaultTeam, j.ID); err != nil {
		t.Fatal(err)
	}
	return j
}

// sweeper is the reconciler as control runs it: each sweep reads on from
// where the last one got to, limit ends at most, and leaves the newest ends
// to the finisher.
type sweeper struct {
	t      *testing.T
	q      *queue.Queue
	st     *store.Store
	now    *time.Time
	limit  int
	cursor *queue.Job
}

func (s *sweeper) sweep() int {
	s.t.Helper()
	n, last, err := RecordTurnEnds(s.q, s.st, s.cursor, *s.now, s.limit)
	if err != nil {
		s.t.Fatal(err)
	}
	s.cursor = last
	return n
}

func (s *sweeper) ended(j queue.Job) bool {
	s.t.Helper()
	ok, err := s.st.TurnEnded(j.Turn)
	if err != nil {
		s.t.Fatal(err)
	}
	return ok
}

// A turn that ends after the clock stepped back gets its turn.ended: the
// reconciler walks the ends by the queue's end numbers, so an end stamped
// earlier than one it has already passed is still ahead of it.
func TestRecordTurnEndsAfterTheClockStepsBack(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	q, st := clockQS(t, &now)
	s := &sweeper{t: t, q: q, st: st, now: &now, limit: 50}
	first := stoppedTurn(t, q)
	now = now.Add(2 * TurnEndedGrace)
	if n := s.sweep(); n != 1 {
		t.Fatalf("the first end: stored %d turn.ended, want 1", n)
	}
	// The clock is set back a minute, and a second turn ends.
	now = now.Add(-time.Minute)
	second := stoppedTurn(t, q)
	if !second.Ended.Before(*first.Ended) || second.EndSeq <= first.EndSeq {
		t.Fatalf("the second end is at %s, number %d; the first at %s, number %d", second.Ended, second.EndSeq, first.Ended, first.EndSeq)
	}
	now = now.Add(2 * TurnEndedGrace)
	if n := s.sweep(); n != 1 {
		t.Errorf("the end after the clock stepped back: stored %d turn.ended, want 1", n)
	}
	if !s.ended(second) {
		t.Fatal("the turn that ended after the clock stepped back has no turn.ended")
	}
}

// An end the finisher still has its head start on holds up no end behind it,
// and is not passed. The clock steps back two seconds between two ends, so
// the later end is due first: it is recorded at once, and the earlier one
// when its own time comes, from a cursor that waited before it.
func TestRecordTurnEndsLeavesTheFinishersEndsWithoutPassingThem(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	q, st := clockQS(t, &now)
	s := &sweeper{t: t, q: q, st: st, now: &now, limit: 50}
	first := stoppedTurn(t, q)
	now = now.Add(-2 * time.Second)
	second := stoppedTurn(t, q)
	// A second past the second end's head start, a second short of the
	// first's.
	now = now.Add(TurnEndedGrace + time.Second)
	if n := s.sweep(); n != 1 || !s.ended(second) || s.ended(first) {
		t.Fatalf("stored %d; the second has turn.ended: %v, the first: %v; want 1, true, false", n, s.ended(second), s.ended(first))
	}
	if s.cursor != nil {
		t.Fatalf("the cursor passed %s, an end not recorded yet", s.cursor.Turn)
	}
	now = now.Add(2 * time.Second)
	if n := s.sweep(); n != 1 || !s.ended(first) {
		t.Fatalf("stored %d; the first has turn.ended: %v; want 1, true", n, s.ended(first))
	}
	if s.cursor == nil || s.cursor.ID != second.ID {
		t.Fatalf("the cursor is not on the last end, %s", second.Turn)
	}
	if n := s.sweep(); n != 0 {
		t.Fatalf("a sweep with nothing new stored %d, want 0", n)
	}
}

// An end stamped after the time now, as one is when the clock is set back
// after it, is recorded at once and holds nothing up: its stamp says nothing
// of the finisher's head start, and the cursor would wait before it for as
// long as the clock was set back. With more ends behind it than one sweep
// reads, every one is recorded in the next sweeps, with no time passing.
func TestRecordTurnEndsAnEndStampedAheadOfTheClockHoldsNothingUp(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	q, st := clockQS(t, &now)
	s := &sweeper{t: t, q: q, st: st, now: &now, limit: 2}
	ahead := stoppedTurn(t, q)
	now = now.Add(-time.Hour)
	behind := []queue.Job{stoppedTurn(t, q), stoppedTurn(t, q), stoppedTurn(t, q)}
	now = now.Add(2 * TurnEndedGrace)
	if n := s.sweep(); n != 2 || !s.ended(ahead) {
		t.Fatalf("the first sweep stored %d; the end stamped ahead has turn.ended: %v; want 2, true", n, s.ended(ahead))
	}
	if n := s.sweep(); n != 2 {
		t.Fatalf("the second sweep stored %d, want 2", n)
	}
	for i, j := range behind {
		if !s.ended(j) {
			t.Errorf("end %d behind the one stamped ahead has no turn.ended", i+1)
		}
	}
}

// A left end holds the cursor for the finisher's head start and no longer:
// with more ends behind it than one sweep reads, the ones past the sweep's
// reach wait that long, and are then all recorded.
func TestRecordTurnEndsPastALeftEndWaitOnlyItsHeadStart(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	q, st := clockQS(t, &now)
	s := &sweeper{t: t, q: q, st: st, now: &now, limit: 2}
	left := stoppedTurn(t, q)
	now = now.Add(-2 * time.Second)
	behind := []queue.Job{stoppedTurn(t, q), stoppedTurn(t, q), stoppedTurn(t, q)}
	now = now.Add(TurnEndedGrace + time.Second)
	// The sweep reads the left end and the first behind it, again and again.
	for i := 0; i < 3; i++ {
		if s.sweep(); s.cursor != nil || s.ended(left) || !s.ended(behind[0]) || s.ended(behind[2]) {
			t.Fatalf("sweep %d: the cursor moved: %v; turn.ended of the left end: %v, the first behind: %v, the last behind: %v; want false, false, true, false",
				i+1, s.cursor != nil, s.ended(left), s.ended(behind[0]), s.ended(behind[2]))
		}
	}
	now = now.Add(2 * time.Second)
	s.sweep()
	s.sweep()
	for _, j := range append(behind, left) {
		if !s.ended(j) {
			t.Errorf("%s has no turn.ended once the left end's head start is over", j.Turn)
		}
	}
	if s.cursor == nil || s.cursor.ID != behind[2].ID {
		t.Fatal("the cursor is not on the last end")
	}
}
