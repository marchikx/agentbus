package queue

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A turn ended after the reconciler's cursor is still new work when the
// wall clock steps backward. Its end number, unlike its time, increases.
func TestEndedTurnsAfterClockMovesBack(t *testing.T) {
	q, c := open(t)
	first := job(t, q, "")
	if _, err := q.Cancel(DefaultTeam, first.ID); err != nil {
		t.Fatal(err)
	}
	page, err := q.EndedTurns(nil, c.now(), 1)
	if err != nil || len(page) != 1 || page[0].ID != first.ID {
		t.Fatalf("first page: %+v, %v", page, err)
	}
	c.add(-time.Minute)
	next := job(t, q, "")
	if _, err := q.Cancel(DefaultTeam, next.ID); err != nil {
		t.Fatal(err)
	}
	got, err := q.EndedTurns(&page[0], c.now().Add(time.Hour), 1)
	if err != nil || len(got) != 1 || got[0].ID != next.ID {
		t.Fatalf("a later cancellation disappeared behind the cursor: %+v, %v; want %s", got, err, next.ID)
	}
}

// An end still inside the grace period stops the page, and the cursor does not
// pass it. An end stamped after now (the clock was set back since) is not in
// the grace period: it is listed at once and holds nothing up.
// Unrelated job kinds do not hold up turn/command completion recovery.
func TestEndedTurnsWaitsAtGracePeriod(t *testing.T) {
	q, c := open(t)
	end := func(kind string) Job {
		t.Helper()
		j, _, err := q.Create(DefaultTeam, kind, "", Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, Links{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := q.Cancel(DefaultTeam, j.ID); err != nil {
			t.Fatal(err)
		}
		return j
	}
	first := end(KindTurn)
	c.add(time.Minute)
	_ = end(KindHome) // not part of this completion stream
	recent := end(KindExec)
	c.add(-time.Minute)
	later := end(KindTurn)
	// first ended a second ago by this clock: it is in the grace period.
	if page, err := q.EndedTurns(nil, c.now().Add(-time.Second), 10); err != nil || len(page) != 0 {
		t.Fatalf("page passed an end still in grace: %+v, %v", page, err)
	}
	// Once it is out of it, pages keep the order of commits, including a
	// command and the end stamped a minute ahead of the clock, and skip the
	// unrelated home job.
	var got []string
	var last *Job
	for range 4 {
		page, err := q.EndedTurns(last, c.now(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		got = append(got, page[0].ID)
		last = &page[0]
	}
	if !slices.Equal(got, []string{first.ID, recent.ID, later.ID}) {
		t.Fatalf("pages %v, want %v", got, []string{first.ID, recent.ID, later.ID})
	}
}

// End numbers are database facts, so a saved cursor still works after the
// queue handle is reopened and another job ends at an earlier wall time.
func TestEndedTurnsCursorSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	c := &clock{t: time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)}
	q, err := Open(path, c.now, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { q.Close() }()
	first := job(t, q, "")
	if _, err := q.Cancel(DefaultTeam, first.ID); err != nil {
		t.Fatal(err)
	}
	page, err := q.EndedTurns(nil, c.now(), 1)
	if err != nil || len(page) != 1 {
		t.Fatalf("first page: %+v, %v", page, err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	c.add(-time.Minute)
	reopened, err := Open(path, c.now, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	q = reopened
	next := job(t, q, "")
	if _, err := q.Cancel(DefaultTeam, next.ID); err != nil {
		t.Fatal(err)
	}
	got, err := q.EndedTurns(&page[0], c.now(), 1)
	if err != nil || len(got) != 1 || got[0].ID != next.ID || got[0].EndSeq <= page[0].EndSeq {
		t.Fatalf("reopened cursor missed the later end: %+v, %v", got, err)
	}
}

// A timestamp tie is not an ordering rule either. End the larger id first,
// then the smaller id at the same clock reading, after the first page.
func TestEndedTurnsAfterEqualTime(t *testing.T) {
	q, c := open(t)
	first, next := job(t, q, ""), job(t, q, "")
	if first.ID < next.ID {
		first, next = next, first
	}
	if _, err := q.Cancel(DefaultTeam, first.ID); err != nil {
		t.Fatal(err)
	}
	page, err := q.EndedTurns(nil, c.now(), 1)
	if err != nil || len(page) != 1 {
		t.Fatalf("first page: %+v, %v", page, err)
	}
	if _, err := q.Cancel(DefaultTeam, next.ID); err != nil {
		t.Fatal(err)
	}
	got, err := q.EndedTurns(&page[0], c.now(), 1)
	if err != nil || len(got) != 1 || got[0].ID != next.ID {
		t.Fatalf("a later cancellation at the same time disappeared: %+v, %v; want %s", got, err, next.ID)
	}
}

// A message already given as a note is hidden, not a completion to backfill.
// Even a hidden end still in grace must not block a visible end behind it.
func TestEndedTurnsSkipsHiddenEndBeforeGrace(t *testing.T) {
	q, c := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "also fix the docs"), Links{})
	notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if err != nil || len(notes) != 1 {
		t.Fatalf("steer notes: %+v, %v", notes, err)
	}
	c.add(time.Minute)
	if err := q.NotesDelivered(DefaultTeam, a.Session, a.Turn, []int64{notes[0].ID}); err != nil {
		t.Fatal(err)
	}
	b = get(t, q, b.ID)
	if !b.Hidden() || b.Ended == nil {
		t.Fatalf("delivered message is not a hidden end: %+v", b)
	}
	c.add(-time.Minute)
	visible := job(t, q, "")
	if _, err := q.Cancel(DefaultTeam, visible.ID); err != nil {
		t.Fatal(err)
	}
	page, err := q.EndedTurns(nil, c.now(), 1)
	if err != nil || len(page) != 1 || page[0].ID != visible.ID {
		t.Fatalf("hidden end blocked the visible completion: %+v, %v; want %s", page, err, visible.ID)
	}
	if page, err := q.EndedTurns(&page[0], c.now().Add(time.Hour), 1); err != nil || len(page) != 0 {
		t.Fatalf("hidden end appeared in completion recovery: %+v, %v", page, err)
	}
}
