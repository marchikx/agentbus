package queue

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/ids"
)

// Asked work reports back once, when done (his call, 0.6.11). Traced
// 2026-12-02: 8 of a coordinator's last 20 wake-ups were a builder reading its
// own review, command or gate results. An on over a session that reports done
// holds each ended turn while the session has work of its own in flight, and
// delivers the latest once nothing is.

// reportRig is a coordinator's session and a builder it asked, watched by an
// on that reports as report says, with one runner and a record of ended turns.
type reportRig struct {
	t       *testing.T
	q       *Queue
	r       Runner
	read    RecordReader
	last    func() int64
	coord   Job
	builder Job
	on      On
	clock   *clock // set by manualRig
}

func newReportRig(t *testing.T, report string) *reportRig {
	t.Helper()
	q, _ := open(t)
	x := &reportRig{t: t, q: q, r: runner(t, q, 5)}
	x.read, x.last = endedRecord(t, q)
	q.ReadReplyWith(func(session, turn string) (string, error) { return "reply of " + turn, nil })
	x.coord = job(t, q, "")
	_, ca := take(t, q, x.r)
	if _, _, err := q.Start(x.r.ID, ca.ID, ca.Number, lease); err != nil {
		t.Fatal(err)
	}
	b, err := askTurn(q, asked(x.coord.Session, x.coord.Turn, x.coord.Session, 1), "")
	if err != nil {
		t.Fatal(err)
	}
	x.builder = b
	x.keep(string(b.Session))
	x.on, err = q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: string(b.Session)}, x.coord.Session, report, "",
		Maker{Session: x.coord.Session, Turn: x.coord.Turn}, &testLimits, x.last())
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// keep records session's copy as held by the runner, so the session takes
// more turns after its first.
func (x *reportRig) keep(session string) {
	x.t.Helper()
	if _, err := x.q.db.Exec(`INSERT INTO copies(id, team, runner, kind, folder, created) VALUES(?,?,?,?,?,0)`,
		session, DefaultTeam, x.r.ID, "overlay", "/x"); err != nil {
		x.t.Fatal(err)
	}
}

// start takes and starts the next job, which must be want.
func (x *reportRig) start(want Job) Attempt {
	x.t.Helper()
	j, a := take(x.t, x.q, x.r)
	if j.ID != want.ID {
		x.t.Fatalf("took %s (%s), want %s (%s)", j.ID, j.Session, want.ID, want.Session)
	}
	if _, _, err := x.q.Start(x.r.ID, a.ID, a.Number, lease); err != nil {
		x.t.Fatal(err)
	}
	return a
}

// end ends attempt a with status.
func (x *reportRig) end(a Attempt, j Job, status string) {
	x.t.Helper()
	if _, err := x.q.End(x.r.ID, a.ID, a.Number, Finish{Status: status,
		Result: json.RawMessage(`{"session":"` + j.Session + `","state":"` + status + `"}`)}); err != nil {
		x.t.Fatal(err)
	}
}

// ask has turn by (running in its session) ask for work in a new session,
// watched by an on into by's session, as ask_agent, review_turn and
// run_command do.
func (x *reportRig) ask(by Job, depth int) Job {
	x.t.Helper()
	j, err := askTurn(x.q, asked(string(by.Session), by.Turn, x.coord.Session, depth), "")
	if err != nil {
		x.t.Fatal(err)
	}
	if _, err := x.q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: string(j.Session)}, string(by.Session), "", "",
		Maker{Session: string(by.Session), Turn: by.Turn}, &testLimits, x.last()); err != nil {
		x.t.Fatal(err)
	}
	return j
}

// fire runs the control loop's check twice, as two ticks, and says how many
// turns it queued.
func (x *reportRig) fire() int {
	x.t.Helper()
	n := 0
	for range 2 {
		m, err := x.q.FireWatchOns(DefaultTeam, x.read, nil, nil, nil)
		if err != nil {
			x.t.Fatal(err)
		}
		n += m
	}
	return n
}

// heard is the results delivered into the coordinator.
func (x *reportRig) heard() []Job { return deliveriesOf(x.t, x.q, x.coord.Session) }

// into is the one result delivered into session, which must be of work.
func (x *reportRig) into(session string, work Job) Job {
	x.t.Helper()
	got := deliveriesOf(x.t, x.q, session)
	for _, d := range got {
		if d.Links.ResultOf.Turn == work.Turn {
			return d
		}
	}
	x.t.Fatalf("no result of %s in %s: %+v", work.Turn, session, got)
	return Job{}
}

// A builder asks for a review, reads it, runs a command, reads that, and
// finishes: its asker is woken once, with the final turn's result.
func TestDoneReportsOnceWhenTheWorkIsDone(t *testing.T) {
	x := newReportRig(t, "")
	b1 := x.start(x.builder)
	review := x.ask(x.builder, 2)
	x.end(b1, x.builder, Finished)
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("the builder's turn ended with its review out: %d queued, %d heard, want none", n, len(x.heard()))
	}

	ra := x.start(review)
	x.end(ra, review, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the review ended: %d queued, want 1 (into the builder)", n)
	}
	read1 := x.into(string(x.builder.Session), review)
	a := x.start(read1)
	command := x.ask(read1, 2)
	x.end(a, read1, Finished)
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("the builder read its review and ran a command: %d queued, %d heard, want none", n, len(x.heard()))
	}

	ca := x.start(command)
	x.end(ca, command, Finished)
	if n := x.fire(); n != 1 || len(x.heard()) != 0 {
		t.Fatalf("the command ended: %d queued, %d heard by the coordinator, want 1 into the builder and none heard", n, len(x.heard()))
	}
	read2 := x.into(string(x.builder.Session), command)
	a = x.start(read2)
	x.end(a, read2, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the builder finished: %d queued, want 1", n)
	}
	got := x.heard()
	if len(got) != 1 || got[0].Links.ResultOf.Turn != read2.Turn {
		t.Fatalf("the coordinator heard %+v, want once, the final turn %s", got, read2.Turn)
	}
	if !strings.Contains(got[0].Spec.Prompt, "reply of "+read2.Turn) {
		t.Fatalf("the result's prompt: %s", got[0].Spec.Prompt)
	}
	if n := x.fire(); n != 0 {
		t.Fatalf("a later check queued %d more", n)
	}
}

// report every wakes the asker on each turn, as every on did before 0.6.11.
func TestEveryReportsEachTurn(t *testing.T) {
	x := newReportRig(t, OnReportEvery)
	if x.on.Report != OnReportEvery {
		t.Fatalf("the on reports %q", x.on.Report)
	}
	b1 := x.start(x.builder)
	review := x.ask(x.builder, 2)
	x.end(b1, x.builder, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the builder's first turn: %d queued, want 1", n)
	}
	ra := x.start(review)
	x.end(ra, review, Finished)
	x.fire()
	read1 := x.into(string(x.builder.Session), review)
	a := x.start(read1)
	x.end(a, read1, Finished)
	x.fire()
	got := x.heard()
	if len(got) != 2 || got[0].Links.ResultOf.Turn == got[1].Links.ResultOf.Turn {
		t.Fatalf("the coordinator heard %d, want 2, one per builder turn: %+v", len(got), got)
	}
}

// A command still out when the builder's turn ends holds the result; the
// turn that reads the command's result, with nothing more in flight, sends
// the one message. The command here is the on over one command that POST
// /api/v0/commands recorded before it was removed: it counts as work in
// flight too, until it fires.
func TestDoneWaitsForACommand(t *testing.T) {
	x := newReportRig(t, "")
	b1 := x.start(x.builder)
	cmd, _, err := x.q.CreateCommand(DefaultTeam, "", Spec{Session: ids.SessionID(x.builder.Session), Workspace: ids.WorkspaceID(x.builder.Session), Command: "make gate"},
		asked(string(x.builder.Session), x.builder.Turn, x.coord.Session, 2), testLimits,
		&Delivery{Session: string(x.builder.Session), Maker: Maker{Session: string(x.builder.Session), Turn: x.builder.Turn}})
	if err != nil {
		t.Fatal(err)
	}
	x.end(b1, x.builder, Finished)
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("the builder ended with its command out: %d queued, want none", n)
	}
	// The command ends (stopped here: how it ends does not matter); until
	// its on fires, it is still in flight.
	if _, err := x.q.Cancel(DefaultTeam, cmd.ID); err != nil {
		t.Fatal(err)
	}
	if n := x.fire(); n != 0 {
		t.Fatalf("the command ended, its on not fired: %d queued, want none", n)
	}
	if n, err := x.q.FireOns(DefaultTeam, func(string) (bool, error) { return true, nil }, nil, nil, nil); err != nil || n != 1 {
		t.Fatalf("the command's on: %d %v", n, err)
	}
	if n := x.fire(); n != 0 {
		t.Fatalf("the command's result is not read yet: %d queued, want none", n)
	}
	var read Job
	for _, d := range deliveriesOf(t, x.q, string(x.builder.Session)) {
		if d.Links.ResultOf.Job == cmd.ID {
			read = d
		}
	}
	if read.ID == "" {
		t.Fatal("the command's result never reached the builder")
	}
	a := x.start(read)
	x.end(a, read, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the builder read the command's result: %d queued, want 1", n)
	}
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != read.Turn {
		t.Fatalf("the coordinator heard %+v, want the turn that read the command", got)
	}
}

// A turn that fails, or is stopped, with nothing in flight still reports:
// the asker must hear about a failure. The builder's first turn ends with a
// review out, so it reports nothing; the turn that reads the review then
// fails, or is stopped before it runs, and that is what the asker hears, once.
func TestDoneReportsAFailureAndAStop(t *testing.T) {
	for _, c := range []struct{ how, word string }{{"fails", "failed"}, {"is stopped", "canceled"}} {
		x := newReportRig(t, "")
		b1 := x.start(x.builder)
		review := x.ask(x.builder, 2)
		x.end(b1, x.builder, Finished)
		ra := x.start(review)
		x.end(ra, review, Finished)
		x.fire()
		read := x.into(string(x.builder.Session), review)
		if c.word == "failed" {
			a := x.start(read)
			x.end(a, read, Failed)
		} else if _, err := x.q.Cancel(DefaultTeam, read.ID); err != nil {
			t.Fatal(err)
		}
		x.fire()
		got := x.heard()
		if len(got) != 1 || got[0].Links.ResultOf.Turn != read.Turn || !strings.Contains(got[0].Spec.Prompt, c.word) {
			t.Fatalf("the builder's last turn %s: the coordinator heard %+v, want once, that turn, %s", c.how, got, c.word)
		}
	}
}

// No lost wake-up: when the review's result cannot be delivered into the
// builder (here its asking turn is not in the queue, so its agent is not
// known), nothing more will run in the builder, and the coordinator still
// hears the builder's last turn.
func TestDoneReportsWhenAResultIntoTheSessionIsRefused(t *testing.T) {
	x := newReportRig(t, "")
	b1 := x.start(x.builder)
	review, err := askTurn(x.q, asked(string(x.builder.Session), x.builder.Turn, x.coord.Session, 2), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: string(review.Session)}, string(x.builder.Session), "", "",
		Maker{Session: string(x.builder.Session), Turn: "t_not_in_the_queue"}, &testLimits, x.last()); err != nil {
		t.Fatal(err)
	}
	x.end(b1, x.builder, Finished)
	if n := x.fire(); n != 0 {
		t.Fatalf("the review is out: %d queued, want none", n)
	}
	ra := x.start(review)
	x.end(ra, review, Finished)
	x.fire()
	if got := deliveriesOf(t, x.q, string(x.builder.Session)); len(got) != 0 {
		t.Fatalf("the refused delivery reached the builder: %+v", got)
	}
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != x.builder.Turn {
		t.Fatalf("the coordinator heard %+v, want the builder's turn once", got)
	}
}

// A turn of the builder that ended before the on was made is never the on's
// to read, so it does not hold the on's result back for ever, even at one
// clock reading (the test clock does not move).
func TestDoneIgnoresTurnsEndedBeforeTheOn(t *testing.T) {
	q, _ := open(t)
	r := runner(t, q, 5)
	read, last := endedRecord(t, q)
	q.ReadReplyWith(func(session, turn string) (string, error) { return "reply of " + turn, nil })
	x := &reportRig{t: t, q: q, r: r, read: read, last: last}
	x.coord = job(t, q, "")
	ca := x.start(x.coord)
	x.end(ca, x.coord, Finished)
	// The coordinator's session is watched from now on, into another
	// session, whose turn runs.
	watcher := job(t, q, "")
	x.start(watcher)
	if _, err := q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: x.coord.Session}, watcher.Session, "", "", Maker{}, nil, last()); err != nil {
		t.Fatal(err)
	}
	x.keep(x.coord.Session)
	next, _, err := q.CreateTurnLinked(DefaultTeam, "", Spec{Harness: "claude", Folder: "/x", Session: ids.SessionID(x.coord.Session), Prompt: "again"}, Links{}, testLimits, nil)
	if err != nil {
		t.Fatal(err)
	}
	a := x.start(next)
	x.end(a, next, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the watched session's next turn ended with nothing in flight: %d queued, want 1", n)
	}
}

// An on over a session to the same target with another report is refused,
// rather than a second on delivering beside the first.
func TestOtherReportIsAConflict(t *testing.T) {
	q, _ := open(t)
	if _, err := q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: "s_w"}, "s_to", "", "", Maker{}, nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: "s_w"}, "s_to", OnReportEvery, "", Maker{}, nil, 0); err != ErrOtherReport {
		t.Fatalf("another report: %v, want ErrOtherReport", err)
	}
	if _, err := q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: "s_w"}, "s_to", "sometimes", "", Maker{}, nil, 0); err != ErrBadState {
		t.Fatalf("an unknown report: %v, want ErrBadState", err)
	}
}

// manualRecord is a record of turn.ended events in the order a test appends
// them, as the finisher and the reconciler may write them out of turn order.
type manualRecord struct{ order []string }

func (m *manualRecord) add(turns ...string) { m.order = append(m.order, turns...) }
func (m *manualRecord) last() int64         { return int64(len(m.order)) }
func (m *manualRecord) read(kind string, after int64, limit int) ([]RecordEvent, error) {
	var out []RecordEvent
	for i := after; kind == "turn.ended" && i < int64(len(m.order)) && len(out) < limit; i++ {
		out = append(out, RecordEvent{ID: "te_" + m.order[i], Seq: i + 1, Turn: m.order[i]})
	}
	return out, nil
}

// manualRig is a reportRig whose record is a manualRecord. The builder's turn
// is made but not taken, and no on is registered yet.
func manualRig(t *testing.T) (*reportRig, *manualRecord) {
	t.Helper()
	q, c := open(t)
	m := &manualRecord{}
	x := &reportRig{t: t, q: q, r: runner(t, q, 5), read: m.read, last: m.last, clock: c}
	q.ReadReplyWith(func(session, turn string) (string, error) { return "reply of " + turn, nil })
	x.coord = job(t, q, "")
	x.start(x.coord)
	b, err := askTurn(q, asked(x.coord.Session, x.coord.Turn, x.coord.Session, 1), "")
	if err != nil {
		t.Fatal(err)
	}
	x.builder = b
	x.keep(string(b.Session))
	return x, m
}

// watch registers the coordinator's done on over the builder's session.
func (x *reportRig) watch() {
	x.t.Helper()
	var err error
	x.on, err = x.q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: string(x.builder.Session)}, x.coord.Session, "", "",
		Maker{Session: x.coord.Session, Turn: x.coord.Turn}, &testLimits, x.last())
	if err != nil {
		x.t.Fatal(err)
	}
}

// Codex review t_924bacbfe6696a82, P1 (Fable's P2 too): the reconciler may
// write an older turn's end after a newer one's. The builder's first turn is
// stopped while queued, its next turn runs and finishes, and the record holds
// the second turn's end first. The coordinator hears the latest turn, once.
// The queue's end numbers say which ended last, at one clock reading too,
// where the end times tie (0.6.14: the times picked the turn read last).
func TestDoneDeliversTheLatestTurnWhateverTheRecordOrder(t *testing.T) {
	for _, tick := range []bool{true, false} {
		t.Run(map[bool]string{true: "ends apart", false: "ends at one time"}[tick], func(t *testing.T) {
			deliversTheLatestTurn(t, tick)
		})
	}
}

func deliversTheLatestTurn(t *testing.T, tick bool) {
	x, m := manualRig(t)
	x.watch()
	next, _, err := x.q.CreateTurnLinked(DefaultTeam, "", Spec{Harness: "claude", Folder: "/x", Session: ids.SessionID(x.builder.Session), Prompt: "again"},
		asked(x.coord.Session, x.coord.Turn, x.coord.Session, 1), testLimits, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.Cancel(DefaultTeam, x.builder.ID); err != nil {
		t.Fatal(err)
	}
	if tick {
		x.clock.add(time.Millisecond)
	}
	a := x.start(next)
	x.end(a, next, Finished)
	m.add(next.Turn)
	x.fire()
	m.add(x.builder.Turn) // the stopped turn's end, written late
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != next.Turn {
		t.Fatalf("the coordinator heard %d results (first %+v), want once, the latest turn %s", len(got), got, next.Turn)
	}
}

// Codex review t_924bacbfe6696a82, P1: an on over one command into the
// builder fired, and a stop kept its off from being written. FireOns never
// looks at it again, so it is not work in flight: the builder's end reports.
func TestDoneIgnoresAFiredOneShotOnLeftLive(t *testing.T) {
	x, m := manualRig(t)
	x.watch()
	b := x.start(x.builder)
	cmd, _, err := x.q.CreateCommand(DefaultTeam, "", Spec{Session: ids.SessionID(x.builder.Session), Workspace: ids.WorkspaceID(x.builder.Session), Command: "make gate"},
		asked(string(x.builder.Session), x.builder.Turn, x.coord.Session, 2), testLimits,
		&Delivery{Session: string(x.builder.Session), Maker: Maker{Session: string(x.builder.Session), Turn: x.builder.Turn}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.db.Exec(`INSERT INTO on_fires(on_id, key, job, error, created) SELECT id, subject, '', 'refused', 0 FROM ons WHERE subject = ?`, cmd.Turn); err != nil {
		t.Fatal(err)
	}
	x.end(b, x.builder, Finished)
	m.add(x.builder.Turn)
	if n := x.fire(); n != 1 {
		t.Fatalf("the builder ended with only a fired on left: %d queued, want 1", n)
	}
}

// Codex review t_924bacbfe6696a82, P2: a turn that had ended when the on was
// made, whose turn.ended is written after, is not the on's: it is not
// delivered.
func TestDoneSkipsATurnEndedBeforeTheOnRecordedAfter(t *testing.T) {
	x, m := manualRig(t)
	a := x.start(x.builder)
	x.end(a, x.builder, Finished)
	x.watch()
	m.add(x.builder.Turn)
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("a turn ended before the on: %d queued, %d heard, want none", n, len(x.heard()))
	}
}

// Codex review t_55ddc97f98739a77, P1: a turn queued in the watched session
// after the session was seen idle, before its latest turn is read, is not
// sent before it runs. The result stays held, and the asker hears that turn,
// once, when it has ended.
func TestDoneWaitsForATurnQueuedAsItReleases(t *testing.T) {
	x := newReportRig(t, "")
	a := x.start(x.builder)
	x.end(a, x.builder, Finished)
	var next Job
	x.q.idleSeen = func() {
		if next.ID != "" {
			return
		}
		var err error
		next, _, err = x.q.CreateTurnLinked(DefaultTeam, "", Spec{Harness: "claude", Folder: "/x", Session: ids.SessionID(x.builder.Session), Prompt: "again"},
			asked(x.coord.Session, x.coord.Turn, x.coord.Session, 1), testLimits, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("a turn was queued as the result was released: %d queued, %d heard, want none", n, len(x.heard()))
	}
	x.q.idleSeen = nil
	b := x.start(next)
	x.end(b, next, Finished)
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != next.Turn || !strings.Contains(got[0].Spec.Prompt, "completed") {
		t.Fatalf("the coordinator heard %d results (first %+v), want once, the turn queued as it released, completed", len(got), got)
	}
}

// reopen closes the rig's queue and opens its database again, as control
// does when it restarts, with a record read from the reopened queue. Each of
// change runs on the file once the record is read, before it closes: what an
// older build left, for an upgrade.
func (x *reportRig) reopen(change ...string) {
	x.t.Helper()
	var seq int
	var name, path string
	if err := x.q.db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &path); err != nil {
		x.t.Fatal(err)
	}
	// The record is the event store, which a restart of control keeps: its
	// seqs stay as they were, and a turn that ends after gets the next one.
	known := map[string]bool{}
	m := &manualRecord{}
	for i := int64(0); ; i++ {
		evs, _ := x.read("turn.ended", i, 1)
		if len(evs) == 0 {
			break
		}
		m.add(evs[0].Turn)
		known[evs[0].Turn] = true
	}
	for _, c := range change {
		if _, err := x.q.db.Exec(c); err != nil {
			x.t.Fatalf("%s: %v", c, err)
		}
	}
	reply := x.q.reply
	if err := x.q.Close(); err != nil {
		x.t.Fatal(err)
	}
	q, err := Open(path, x.q.now, "own_0123456789abcdef")
	if err != nil {
		x.t.Fatal(err)
	}
	x.t.Cleanup(func() { q.Close() })
	withRecord(x.t, q)
	q.ReadReplyWith(reply)
	x.q = q
	x.read = func(kind string, after int64, limit int) ([]RecordEvent, error) {
		ended, err := q.EndedTurns(nil, 1000)
		if err != nil {
			return nil, err
		}
		for _, j := range ended {
			if !known[j.Turn] {
				known[j.Turn] = true
				m.add(j.Turn)
			}
		}
		return m.read(kind, after, limit)
	}
	x.last = func() int64 { x.read("turn.ended", 0, 0); return m.last() }
}

// A restart while a result is held, and a restart after the delivery was
// made but before the hold was cleared: the asker hears once, the latest turn.
func TestDoneAcrossARestart(t *testing.T) {
	x := newReportRig(t, "")
	b1 := x.start(x.builder)
	review := x.ask(x.builder, 2)
	x.end(b1, x.builder, Finished)
	x.fire() // the builder's turn is held: its review is out
	x.reopen()
	ra := x.start(review)
	x.end(ra, review, Finished)
	x.fire()
	read := x.into(string(x.builder.Session), review)
	a := x.start(read)
	x.end(a, read, Finished)
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != read.Turn {
		t.Fatalf("after a restart with a result held: the coordinator heard %d (first %+v), want once, %s", len(got), got, read.Turn)
	}
	// A stop between the delivery and the release leaves the hold set.
	if _, err := x.q.db.Exec(`UPDATE ons SET held = ? WHERE id = ?`, read.Turn, x.on.ID); err != nil {
		t.Fatal(err)
	}
	x.reopen()
	x.fire()
	if got := x.heard(); len(got) != 1 {
		t.Fatalf("after a restart between delivery and release: the coordinator heard %d, want 1", len(got))
	}
}

// asOld makes the rig's queue as a build before 0.6.11 left it: its ons over
// a session have no report and no held column, and no turn marked as ended
// before them. Reopening it runs the migration that adds the columns.
func (x *reportRig) asOld() {
	x.t.Helper()
	// An older build had no shared record position nor the indexes that
	// read ons by session and by what they hold (#219).
	for _, q := range []string{`DELETE FROM on_fires WHERE error = '` + beforeOn + `'`,
		`DROP INDEX ons_held`, `DROP INDEX ons_watched`, `DROP TABLE watch_cursors`,
		`ALTER TABLE ons DROP COLUMN report`, `ALTER TABLE ons DROP COLUMN held`} {
		if _, err := x.q.db.Exec(q); err != nil {
			x.t.Fatal(err)
		}
	}
	x.reopen()
}

// Codex review t_a9dc7232d6198eed, P2: a turn ended before an on was made, at
// the same time, is never the on's result. The builder's next turn is queued
// and stopped, the on is made, and the builder's first turn ends at the same
// clock reading: the coordinator hears the first turn.
func TestDoneNeverSendsATurnFromBeforeTheOn(t *testing.T) {
	x, m := manualRig(t)
	a := x.start(x.builder)
	stopped, _, err := x.q.CreateTurnLinked(DefaultTeam, "", Spec{Harness: "claude", Folder: "/x", Session: ids.SessionID(x.builder.Session), Prompt: "again"},
		asked(x.coord.Session, x.coord.Turn, x.coord.Session, 1), testLimits, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.Cancel(DefaultTeam, stopped.ID); err != nil {
		t.Fatal(err)
	}
	x.watch()
	x.end(a, x.builder, Finished)
	m.add(x.builder.Turn)
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != x.builder.Turn {
		t.Fatalf("the coordinator heard %d (first %+v), want once, %s", len(got), got, x.builder.Turn)
	}
}

// Codex review t_a9dc7232d6198eed, P1: the guard rechecks the whole condition,
// work in sessions the watched one asked included. The builder has read its
// review and ended; as its result is released, a follow-up is queued in the
// reviewer's session. Nothing goes to the coordinator until that follow-up's
// result has reached the builder and been read: then once.
func TestDoneWaitsForWorkQueuedBelowAsItReleases(t *testing.T) {
	x := newReportRig(t, "")
	b1 := x.start(x.builder)
	review := x.ask(x.builder, 2)
	x.keep(string(review.Session))
	x.end(b1, x.builder, Finished)
	x.fire()
	ra := x.start(review)
	x.end(ra, review, Finished)
	x.fire()
	read := x.into(string(x.builder.Session), review)
	a := x.start(read)
	x.end(a, read, Finished)
	var follow Job
	x.q.idleSeen = func() {
		if follow.ID != "" {
			return
		}
		var err error
		follow, _, err = x.q.CreateTurnLinked(DefaultTeam, "", Spec{Harness: "claude", Folder: "/x", Session: ids.SessionID(review.Session), Prompt: "more"},
			asked(string(x.builder.Session), x.builder.Turn, x.coord.Session, 2), testLimits, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := x.fire(); n != 0 || len(x.heard()) != 0 {
		t.Fatalf("a follow-up was queued below as the result was released: %d queued, %d heard, want none", n, len(x.heard()))
	}
	x.q.idleSeen = nil
	fa := x.start(follow)
	x.end(fa, follow, Finished)
	x.fire()
	read2 := x.into(string(x.builder.Session), follow)
	a = x.start(read2)
	x.end(a, read2, Finished)
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != read2.Turn {
		t.Fatalf("the coordinator heard %d (first %+v), want once, %s", len(got), got, read2.Turn)
	}
}

// Codex review t_2ab2d1ef5ee47004, P2: a stop after the delivery was written
// and before its release leaves the hold set and the fire's row without the
// delivery. After a restart the delivery is found by its key, released, and
// recorded: the asker hears once.
func TestDoneRestartBetweenDeliveryAndRelease(t *testing.T) {
	x := newReportRig(t, "")
	a := x.start(x.builder)
	x.end(a, x.builder, Finished)
	x.fire()
	got := x.heard()
	if len(got) != 1 {
		t.Fatalf("the coordinator heard %d, want 1", len(got))
	}
	if _, err := x.q.db.Exec(`UPDATE ons SET held = ? WHERE id = ?`, x.builder.Turn, x.on.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.db.Exec(`UPDATE on_fires SET job = '' WHERE on_id = ? AND key = ?`, x.on.ID, x.builder.Turn); err != nil {
		t.Fatal(err)
	}
	x.reopen()
	x.fire()
	if again := x.heard(); len(again) != 1 {
		t.Fatalf("after the restart the coordinator heard %d, want 1", len(again))
	}
	var held sql.NullString
	var job string
	if err := x.q.db.QueryRow(`SELECT held FROM ons WHERE id = ?`, x.on.ID).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if err := x.q.db.QueryRow(`SELECT job FROM on_fires WHERE on_id = ? AND key = ?`, x.on.ID, x.builder.Turn).Scan(&job); err != nil {
		t.Fatal(err)
	}
	if held.Valid || job != got[0].ID {
		t.Fatalf("after the restart: held %v, fire's job %q, want released and %s", held, job, got[0].ID)
	}
}

// An on made before this build has no report, and keeps the behaviour it was
// made with: it reports every turn, so no wake-up its asker waits for can be
// lost. The builder asks a review with it out; the coordinator hears the
// builder's turn then, and the turn that read the review after.
func TestOldOnReportsEveryTurn(t *testing.T) {
	x := newReportRig(t, "")
	x.asOld()
	if on, err := x.q.GetOn(DefaultTeam, x.on.ID); err != nil || on.Report != OnReportEvery {
		t.Fatalf("an old on reads as %q, %v, want every", on.Report, err)
	}
	b1 := x.start(x.builder)
	review := x.ask(x.builder, 2)
	x.end(b1, x.builder, Finished)
	if n := x.fire(); n != 1 {
		t.Fatalf("the builder's turn with its review out: %d queued, want 1", n)
	}
	ra := x.start(review)
	x.end(ra, review, Finished)
	x.fire()
	read := x.into(string(x.builder.Session), review)
	a := x.start(read)
	x.end(a, read, Finished)
	x.fire()
	if got := x.heard(); len(got) != 2 {
		t.Fatalf("the coordinator heard %d, want 2, one per builder turn", len(got))
	}
}

// A done on over the builder, made now, and an on made before this build that
// delivers into the builder from a session with a turn that ended before it
// (no mark: old ons have none). That turn is never read, and must not hold the
// builder's result for ever: the coordinator hears the builder once.
func TestDoneIsNotHeldByAnOldOnBelow(t *testing.T) {
	x := newReportRig(t, "")
	below := job(t, x.q, "")
	ba := x.start(below)
	x.end(ba, below, Finished)
	old, err := x.q.RegisterWatchOn(DefaultTeam, OnTurnCompleted, OnFilter{Session: below.Session}, string(x.builder.Session), "", "",
		Maker{Session: string(x.builder.Session), Turn: x.builder.Turn}, &testLimits, x.last())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.db.Exec(`UPDATE ons SET report = NULL WHERE id = ?`, old.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := x.q.db.Exec(`DELETE FROM on_fires WHERE on_id = ?`, old.ID); err != nil {
		t.Fatal(err)
	}
	a := x.start(x.builder)
	x.end(a, x.builder, Finished)
	x.fire()
	if got := x.heard(); len(got) != 1 || got[0].Links.ResultOf.Turn != x.builder.Turn {
		t.Fatalf("the coordinator heard %d (first %+v), want once, %s", len(got), got, x.builder.Turn)
	}
}
