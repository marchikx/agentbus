package queue

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
)

// steerSpec is a turn of agent a_builder on claude, in session.
func steerSpec(session, prompt string) Spec {
	return Spec{Harness: "claude", AgentID: "a_builder", Folder: "/x", Prompt: prompt, Session: ids.SessionID(session)}
}

// running is a turn of agent a_builder that a runner has started, and the
// runner.
func running(t *testing.T, q *Queue) (Job, Attempt, Runner) {
	t.Helper()
	r := runner(t, q, 1)
	if _, _, err := q.Create(DefaultTeam, KindTurn, "", steerSpec("", "build it"), Links{}); err != nil {
		t.Fatal(err)
	}
	j, a := take(t, q, r)
	if _, _, err := q.Start(r.ID, a.ID, a.Number, lease); err != nil {
		t.Fatal(err)
	}
	return j, a, r
}

// message sends prompt to session, as the person.
func message(t *testing.T, q *Queue, session string, spec Spec, links Links) Job {
	t.Helper()
	spec.Session = ids.SessionID(session)
	j, _, err := q.Create(DefaultTeam, KindTurn, "", spec, links)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// firstEnd is f as the end of a session's first turn j, which records its
// session's copy, as a runner's does.
func firstEnd(j Job, f Finish) Finish {
	f.Session, f.Workspace = j.Session, &Workspace{Kind: WorkspaceCopy, Space: j.ID}
	return f
}

// shown says whether the turn views show job j: the waiting list, the
// turns that ended before they started, and the ends the record is told of.
// A job that runs is in the record's turns, so for one, only Hidden is read.
func shown(t *testing.T, q *Queue, j Job, want bool) {
	t.Helper()
	if want && j.State != Queued && j.Ended == nil {
		if j.Hidden() {
			t.Fatalf("job %s (%s) is hidden", j.ID, j.State)
		}
		return
	}
	in := func(list []Job) bool {
		for _, x := range list {
			if x.ID == j.ID {
				return true
			}
		}
		return false
	}
	waiting, err := q.Waiting(DefaultTeam)
	if err != nil {
		t.Fatal(err)
	}
	never, err := q.NeverStarted(DefaultTeam, "", time.Time{}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	ended, err := q.EndedTurns(nil, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if got := in(waiting) || in(never) || in(ended); got != want || j.Hidden() == want {
		t.Fatalf("job %s (%s %s) shown %v (waiting %v, never started %v, ended %v), hidden %v; want shown %v",
			j.ID, j.State, j.Reason, got, in(waiting), in(never), in(ended), j.Hidden(), want)
	}
}

func get(t *testing.T, q *Queue, id string) Job {
	t.Helper()
	j, err := q.Get(DefaultTeam, id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// The note first: a message to a busy session is offered to its running
// turn on the same agent, as a note that says who sent it; once the record
// holds it as given, the message's own turn ends without running, saying
// which turn was given it, and no runner takes it.
func TestSteerNoteFirst(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "  also fix the README  "), Links{})
	if b.Links.Steer != SteerOffered {
		t.Fatalf("steer %q, want offered", b.Links.Steer)
	}
	if state, _ := MessageState(b); state != MessagePending {
		t.Fatalf("an offered message: %s", state)
	}
	shown(t, q, b, false)
	got, err := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if err != nil || len(got) != 1 {
		t.Fatalf("attempt notes %+v %v", got, err)
	}
	n := got[0]
	if n.Text != "also fix the README" || n.Message != b.Links.Message || n.From == nil || n.From.Kind != SenderPerson {
		t.Fatalf("note %+v", n)
	}
	if err := q.NotesDelivered(DefaultTeam, a.Session, a.Turn, []int64{n.ID}); err != nil {
		t.Fatal(err)
	}
	b = get(t, q, b.ID)
	if state, to := MessageState(b); state != MessageDelivered || to != a.Turn || b.Ended == nil {
		t.Fatalf("delivered message: %s to %q, job %s %s", state, to, b.State, b.Reason)
	}
	shown(t, q, b, false)
	if got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true); len(got) != 0 {
		t.Fatalf("a delivered note is sent again: %+v", got)
	}
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished, Notes: []int64{n.ID}})); err != nil {
		t.Fatal(err)
	}
	if j, _, ok, _ := takeEither(q, r); ok {
		t.Fatalf("the delivered message ran too: %s", j.ID)
	}
}

// The queued job first: a turn that ends without giving the note frees the
// lane, the message runs as the next turn, and its note is withdrawn: that
// turn is never given its own message, and a later word of the note marks
// it given but does not end the job that runs.
func TestSteerQueuedJobFirst(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if len(notes) != 1 {
		t.Fatalf("notes %+v", notes)
	}
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished})); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.PendingNotes(DefaultTeam, a.Session); len(got) != 1 {
		t.Fatalf("the note waits while its job is queued: %+v", got)
	}
	nb, bt := take(t, q, r)
	if nb.ID != b.ID {
		t.Fatalf("took %s, want the message %s", nb.ID, b.ID)
	}
	if _, _, err := q.Start(r.ID, bt.ID, bt.Number, lease); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.AttemptNotes(r.ID, bt.ID, bt.Number, true); len(got) != 0 {
		t.Fatalf("the turn is given its own message: %+v", got)
	}
	nb = get(t, q, b.ID)
	if state, _ := MessageState(nb); state != MessageTurn {
		t.Fatalf("a message that runs: %s", state)
	}
	shown(t, q, nb, true)
	if got, _ := q.PendingNotes(DefaultTeam, a.Session); len(got) != 0 {
		t.Fatalf("a taken job's note still waits: %+v", got)
	}
	if err := q.NotesDelivered(DefaultTeam, a.Session, a.Turn, []int64{notes[0].ID}); err != nil {
		t.Fatal(err)
	}
	if got := get(t, q, b.ID); got.State == Cancelled || got.Ended != nil {
		t.Fatalf("a running job was ended by a late note: %s", got.State)
	}
}

// The turn's end reaches control before its events: the finish names the
// note, and the write that ends the turn ends the message's job, before the
// lane frees. Without Finish.Notes the message would run as well.
func TestSteerFinishNamesNotes(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "stop after the tests"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if len(notes) != 1 {
		t.Fatalf("notes %+v", notes)
	}
	// The context.added has not reached control: only the finish says it.
	ended, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished, Notes: []int64{notes[0].ID}}))
	if err != nil {
		t.Fatal(err)
	}
	if j, _, ok, _ := takeEither(q, r); ok {
		t.Fatalf("the message given at the turn's end ran too: %s", j.ID)
	}
	b = get(t, q, b.ID)
	if state, to := MessageState(b); state != MessageDelivered || to != a.Turn {
		t.Fatalf("message %s to %q", state, to)
	}
	shown(t, q, b, false)
	// The session shows the receiving turn: the delivered job is no turn.
	latestIs(t, q, a.Session, a.Turn, ended.State)
	// The record's word, arriving after, changes nothing.
	if err := q.NotesDelivered(DefaultTeam, a.Session, a.Turn, []int64{notes[0].ID}); err != nil {
		t.Fatal(err)
	}
	if got := get(t, q, b.ID); got.Reason != ReasonDelivered {
		t.Fatalf("after the record's word: %+v", got)
	}
}

// The record says a turn was given the note after that turn ended without
// naming it (its runner was lost) and before a runner took the message: the
// message is delivered, never runs, and the session still shows the
// receiving turn's end.
func TestSteerDeliveredAfterTheTurnEnded(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the changelog"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if len(notes) != 1 {
		t.Fatalf("notes %+v", notes)
	}
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Failed, Reason: "runner_lost"})); err != nil {
		t.Fatal(err)
	}
	if err := q.NotesDelivered(DefaultTeam, a.Session, a.Turn, []int64{notes[0].ID}); err != nil {
		t.Fatal(err)
	}
	b = get(t, q, b.ID)
	if state, to := MessageState(b); state != MessageDelivered || to != a.Turn {
		t.Fatalf("message %s to %q", state, to)
	}
	shown(t, q, b, false)
	latestIs(t, q, a.Session, a.Turn, Failed)
	if j, _, ok, _ := takeEither(q, r); ok {
		t.Fatalf("the delivered message ran too: %s", j.ID)
	}
}

// Only a turn on the message's own agent is given it. A message on another
// agent (a shell line, here) gets no note; one for the same agent is not
// given to a turn of another agent; AgentBus's own notes go to any turn.
func TestSteerSameAgentOnly(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	shell := message(t, q, a.Session, Spec{Harness: "shell", AgentID: "shell", Folder: "/x", Prompt: "ls"}, Links{})
	if shell.Links.Steer != SteerNotSupported {
		t.Fatalf("a shell line: steer %q", shell.Links.Steer)
	}
	other := steerSpec("", "from another agent")
	other.AgentID = "a_other"
	o := message(t, q, a.Session, other, Links{})
	if o.Links.Steer != SteerOffered {
		t.Fatalf("steer %q", o.Links.Steer)
	}
	own, err := q.AddNote(DefaultTeam, a.Turn, "your folder changed")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if len(got) != 1 || got[0].ID != own.ID {
		t.Fatalf("a turn of a_builder got %+v, want only AgentBus's own note", got)
	}
}

// No note: agy (own replay does not serve it), a message over the note
// limit, or a session whose notes are full. Each message only waits. An idle
// session makes no note at all.
func TestSteerNotOffered(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	agy := steerSpec("", "hi")
	agy.Harness = "agy"
	if j := message(t, q, a.Session, agy, Links{}); j.Links.Steer != SteerNotSupported {
		t.Errorf("agy: steer %q", j.Links.Steer)
	}
	if j := message(t, q, a.Session, steerSpec("", strings.Repeat("x", MaxNote+1)), Links{}); j.Links.Steer != SteerTooLong {
		t.Errorf("over the limit: steer %q", j.Links.Steer)
	}
	if j := message(t, q, a.Session, steerSpec("", strings.Repeat("x", MaxNote)), Links{}); j.Links.Steer != SteerOffered {
		t.Errorf("at the limit: steer %q", j.Links.Steer)
	}
	for i := 1; i < MaxNotes; i++ {
		message(t, q, a.Session, steerSpec("", "more"), Links{})
	}
	if j := message(t, q, a.Session, steerSpec("", "one too many"), Links{}); j.Links.Steer != SteerFull {
		t.Errorf("full: steer %q", j.Links.Steer)
	}
	if got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true); len(got) != MaxNotes {
		t.Fatalf("notes %d, want %d", len(got), MaxNotes)
	}
	// An idle session: its turn starts at once, and has no note.
	q2, _ := open(t)
	r2 := runner(t, q2, 1)
	first := message(t, q2, "", steerSpec("", "one"), Links{})
	_, fa := take(t, q2, r2)
	if _, err := q2.End(r2.ID, fa.ID, fa.Number, firstEnd(first, Finish{Status: Finished})); err != nil {
		t.Fatal(err)
	}
	if j := message(t, q2, first.Session, steerSpec("", "two"), Links{}); j.Links.Steer != "" {
		t.Errorf("an idle session: steer %q", j.Links.Steer)
	}
}

// A message cancelled before a turn was given it withdraws its note.
func TestSteerCancelBeforeDelivery(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "never mind"), Links{})
	if _, err := q.Cancel(DefaultTeam, b.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true); len(got) != 0 {
		t.Fatalf("a cancelled message is still offered: %+v", got)
	}
}

// The note names its sender from what control set: an agent's turn, with
// its session and saved agent, or AgentBus for a delivered result.
func TestSteerSender(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	coord := message(t, q, "", Spec{Harness: "claude", AgentID: "a_coord", Folder: "/y", Prompt: "lead"}, Links{})
	message(t, q, a.Session, steerSpec("", "from the coordinator"), Links{Chain: &Chain{Root: coord.Session, By: coord.Turn}})
	message(t, q, a.Session, steerSpec("", "a result"), Links{ResultOf: &ResultOf{Job: coord.ID, Kind: KindTurn, Turn: coord.Turn}})
	got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if len(got) != 2 {
		t.Fatalf("notes %+v", got)
	}
	want := By{Kind: SenderAgent, Session: coord.Session, Turn: coord.Turn, Agent: "a_coord"}
	if got[0].From == nil || *got[0].From != want {
		t.Errorf("an agent's message: from %+v, want %+v", got[0].From, want)
	}
	if got[1].From == nil || got[1].From.Kind != SenderAgentBus {
		t.Errorf("a result: from %+v", got[1].From)
	}
}

// The sender words are the record's.
func TestSenderWords(t *testing.T) {
	for q, e := range map[string]string{SenderPerson: event.ByPerson, SenderAgent: event.ByAgent, SenderAgentBus: event.ByAgentBus} {
		if q != e {
			t.Errorf("%q is %q in the record", q, e)
		}
	}
}

// claim claims the notes for attempt a, and fails the test on an error.
func claim(t *testing.T, q *Queue, r Runner, a Attempt, ids ...int64) []int64 {
	t.Helper()
	got, err := q.ClaimNotes(r.ID, a.ID, a.Number, ids)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A claimed note's job is never taken; a turn that finishes without naming
// it releases the claim, and the message runs next.
func TestSteerClaimHoldsTheJob(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 1 {
		t.Fatalf("claimed %v", got)
	}
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 1 {
		t.Fatalf("a second claim of the same turn: %v", got)
	}
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished})); err != nil {
		t.Fatal(err)
	}
	nb, _ := take(t, q, r)
	if nb.ID != b.ID {
		t.Fatalf("took %s, want the released message %s", nb.ID, b.ID)
	}
}

// A runner lost after a claim (Codex review t_fce357b6dda49306, P1): its
// lease ends the turn with no finish, which cannot say whether a call
// carried the note. The message counts as delivered to that turn and never
// runs, even after the lane frees, and a late record changes nothing.
func TestSteerLostRunnerKeepsTheClaim(t *testing.T) {
	q, c := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "stop after the tests"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	claim(t, q, r, at, notes[0].ID)
	c.add(lease + time.Second)
	if _, err := q.Sweep(); err != nil {
		t.Fatal(err)
	}
	if got := get(t, q, a.ID); got.Reason != ReasonRunnerLost {
		t.Fatalf("the turn: %s %s", got.State, got.Reason)
	}
	b = get(t, q, b.ID)
	if state, to := MessageState(b); state != MessageDelivered || to != a.Turn {
		t.Fatalf("message %s to %q", state, to)
	}
	r2 := runner(t, q, 1)
	if j, _, ok, _ := takeEither(q, r2); ok {
		t.Fatalf("the message ran after a lost runner had claimed it: %s", j.ID)
	}
}

// A lost runner that claimed nothing leaves the message to run.
func TestSteerLostRunnerWithoutClaim(t *testing.T) {
	q, c := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	if notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true); len(notes) != 1 {
		t.Fatalf("notes %+v", notes)
	}
	c.add(lease + time.Second)
	if _, err := q.Sweep(); err != nil {
		t.Fatal(err)
	}
	// A lost first turn ends its session, which ends the message's job as
	// well; what matters is that it was not counted delivered.
	if state, _ := MessageState(get(t, q, b.ID)); state == MessageDelivered {
		t.Fatal("a message no turn claimed was counted delivered")
	}
}

// A cancelled message cannot be claimed: its note is never given, even by a
// runner that cached it from an earlier heartbeat.
func TestSteerCancelRefusesTheClaim(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "never mind"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if _, err := q.Cancel(DefaultTeam, b.ID); err != nil {
		t.Fatal(err)
	}
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 0 {
		t.Fatalf("a cancelled message was claimed: %v", got)
	}
}

// A runner of a protocol before 13 is sent no message's note: it would
// neither claim it nor name its sender. AgentBus's own notes still go.
func TestSteerOldRunnerGetsNoMessageNotes(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	message(t, q, a.Session, steerSpec("", "from the person"), Links{})
	own, err := q.AddNote(DefaultTeam, a.Turn, "your folder changed")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := q.AttemptNotes(r.ID, at.ID, at.Number, false)
	if len(got) != 1 || got[0].ID != own.ID {
		t.Fatalf("an old runner got %+v", got)
	}
}

// A watcher of the session reads the turn that was given the message, never
// the delivered message, which has no turn.ended (Codex review
// t_fce357b6dda49306, P2).
func TestSteerDeliveredIsNotUnread(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	claim(t, q, r, at, notes[0].ID)
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished, Notes: []int64{notes[0].ID}})); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`INSERT INTO ons(id, team, event, subject, session, maker, idem_key, created) VALUES('on_w', ?, 'x', '', '', '{}', '', 0)`, DefaultTeam); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`INSERT INTO on_fires(on_id, key, created) VALUES('on_w', ?, 0)`, a.Turn); err != nil {
		t.Fatal(err)
	}
	if got, err := unread(q.db, DefaultTeam, "on_w", a.Session, false); err != nil || got {
		t.Fatalf("unread %v %v, want false once the receiving turn is read", got, err)
	}
}

// latestIs fails the test unless session's latest turn is turn, in state.
func latestIs(t *testing.T, q *Queue, session, turn, state string) {
	t.Helper()
	got, err := q.LatestTurns(DefaultTeam, []string{session})
	if err != nil {
		t.Fatal(err)
	}
	if j, ok := got[session]; !ok || j.Turn != turn || j.State != state {
		t.Fatalf("latest turn of %s: %s %s, want %s %s", session, j.Turn, j.State, turn, state)
	}
}

// A message offered to the working turn is never the session's latest turn:
// not while it waits, not once delivered. If it runs, it is (0.6.14: a
// session shows its latest turn's state, queue/latest.go).
func TestSteerFallbackIsNeverTheLatestTurn(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	latestIs(t, q, a.Session, a.Turn, Running)
	// Not taken: the turn ends. Until a runner takes the message it is still
	// offered, so the session shows the ended turn; once taken, it is a turn
	// and the latest.
	if _, err := q.End(r.ID, at.ID, at.Number, firstEnd(a, Finish{Status: Finished})); err != nil {
		t.Fatal(err)
	}
	latestIs(t, q, a.Session, a.Turn, Finished)
	if nb, _ := take(t, q, r); nb.ID != b.ID {
		t.Fatalf("took %s, want %s", nb.ID, b.ID)
	}
	latestIs(t, q, a.Session, b.Turn, Taken)
}

// A pending message withdrawn by a stop of its turn id (the cockpit's Cancel
// of a queued message): never given, never run, and no turn of it shows. A
// message whose note a working turn holds (claimed) cannot be withdrawn: it
// may be with the model already, and the turn's end settles it.
func TestSteerStopWithdraws(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "never mind"), Links{})
	held := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	notes, _ := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	var heldNote int64
	for _, n := range notes {
		if n.Message == held.Links.Message {
			heldNote = n.ID
		}
	}
	claim(t, q, r, at, heldNote)
	if _, err := q.Cancel(DefaultTeam, held.ID); !errors.Is(err, ErrClaimed) {
		t.Fatalf("cancel of a held message: %v, want ErrClaimed", err)
	}
	if _, err := q.Cancel(DefaultTeam, b.ID); err != nil {
		t.Fatal(err)
	}
	b = get(t, q, b.ID)
	if state, _ := MessageState(b); state != MessageWithdrawn {
		t.Fatalf("message %s, want withdrawn", state)
	}
	shown(t, q, b, false)
	if got := claim(t, q, r, at, notes[0].ID, notes[1].ID); len(got) != 1 || got[0] != heldNote {
		t.Fatalf("claims after the withdrawal: %v, want only the held one", got)
	}
	latestIs(t, q, a.Session, a.Turn, Running)
}

// The session ends with its first turn (it ended before the session was set
// up): its pending message is withdrawn with it, never shown as a failed
// turn.
func TestSteerSessionEndWithdraws(t *testing.T) {
	q, _ := open(t)
	a, at, r := running(t, q)
	b := message(t, q, a.Session, steerSpec("", "and the docs"), Links{})
	if _, err := q.End(r.ID, at.ID, at.Number, Finish{Status: Failed, Reason: "agent_failed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Sweep(); err != nil {
		t.Fatal(err)
	}
	b = get(t, q, b.ID)
	if b.Ended == nil {
		t.Fatalf("the message's job after its session ended: %s", b.State)
	}
	if state, _ := MessageState(b); state != MessageWithdrawn {
		t.Fatalf("message %s, want withdrawn", state)
	}
	shown(t, q, b, false)
	latestIs(t, q, a.Session, a.Turn, Failed)
}

// A message the agent's mode refuses (ModeRefusal: its workspace gives it
// more room than the mode) makes no job, so no note: it never reaches the
// working turn. Here the agent was narrowed to Copy while its turn works in
// a Direct folder. The same message from a Direct agent is offered.
func TestSteerHeldToTheAgentsMode(t *testing.T) {
	q, _ := open(t)
	a, _, _ := running(t, q)
	narrowed := steerSpec("", "and the docs")
	narrowed.AgentMode = ModeCopy
	narrowed.Session = ids.SessionID(a.Session)
	_, _, err := q.Create(DefaultTeam, KindTurn, "", narrowed, Links{})
	var refused *ModeRefused
	if !errors.As(err, &refused) {
		t.Fatalf("a Copy agent's message in a Direct session: %v, want ModeRefused", err)
	}
	if notes, err := q.PendingNotes(DefaultTeam, string(a.Session)); err != nil || len(notes) != 0 {
		t.Fatalf("notes after a refused message: %+v %v, want none", notes, err)
	}
	direct := steerSpec("", "and the docs")
	direct.AgentMode = ModeDirect
	b := message(t, q, string(a.Session), direct, Links{})
	if b.Links.Steer != SteerOffered {
		t.Fatalf("a Direct agent's message: steer %q, want offered", b.Links.Steer)
	}
}

// barred is a session s_c of workspace ws_c whose first turn a runner has
// started, and what the person sends to it next: next makes each, in order.
func barred(t *testing.T, q *Queue) (r Runner, at Attempt, turn Job, send func(prompt string) Job) {
	t.Helper()
	r = runner(t, q, 64)
	sp := Spec{Harness: "claude", AgentID: "a_builder", Workspace: "ws_c", Session: "s_c", Prompt: "build it"}
	turn, _, err := q.Create(DefaultTeam, KindTurn, "", sp, Links{})
	if err != nil {
		t.Fatal(err)
	}
	_, at = take(t, q, r)
	if _, _, err := q.Start(r.ID, at.ID, at.Number, lease); err != nil {
		t.Fatal(err)
	}
	return r, at, turn, func(prompt string) Job {
		sp.Prompt = prompt
		return message(t, q, "s_c", sp, Links{})
	}
}

// heldCopy records ws_c's copy as r's, as an earlier turn of the workspace
// leaves it: control decides a put-away of it at r's takes.
func heldCopy(t *testing.T, q *Queue, r Runner) {
	t.Helper()
	if _, err := q.db.Exec(`INSERT INTO copies(id, team, runner, kind, folder, created) VALUES(?,?,?,?,?,0)`,
		"ws_c", DefaultTeam, r.ID, "overlay", "/x"); err != nil {
		t.Fatal(err)
	}
}

// A message never passes a discard, update, close or put-away of its
// workspace (barrierKinds), as its turn never does. One made after a barrier
// that waits behind the working turn is not that turn's to take: its runner
// does not hear of the note, and a claim of it is refused. It runs after the
// barrier, as a turn of its own. A note of AgentBus's own is no job of the
// lane and is still given. A put-away is queued as the built-in on queues it
// (for a record event, with a time, of a workspace whose copy a runner
// holds), and here that time has come: control decides it at the take after
// the turn, and the message waiting keeps the copy (KeptBusy), so the
// message's turn runs and nothing is put away.
// (Before, the working turn was given the message. A discard then dropped
// what the turn had done with it, and nothing ran after the discard.)
func TestSteerNeverPassesABarrier(t *testing.T) {
	for _, kind := range []string{KindDiscard, KindUpdate, KindClose, KindPutAway} {
		t.Run(kind, func(t *testing.T) {
			q, c := open(t)
			r, at, turn, send := barred(t, q)
			// The person asks for the barrier while the turn works, then
			// sends the next message.
			var due *time.Time
			links := Links{}
			if kind == KindPutAway {
				q.ReadPutAwayWith(func() bool { return true })
				heldCopy(t, q, r)
				now := c.now()
				due, links = &now, Links{Because: &Because{On: "on_x", Event: "evt_x", Seq: 1}}
			}
			bar, _, err := q.createAt(DefaultTeam, kind, "", Spec{Workspace: "ws_c"}, links, nil, "", nil, due, nil)
			if err != nil {
				t.Fatal(err)
			}
			msg := send("start over, another way")
			if state, _ := MessageState(msg); msg.Links.Steer != SteerOffered || state != MessagePending {
				t.Fatalf("the message: steer %q, %s; want offered and pending", msg.Links.Steer, state)
			}
			own, err := q.AddNote(DefaultTeam, turn.Turn, "your folder changed")
			if err != nil {
				t.Fatal(err)
			}
			notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true)
			if err != nil || len(notes) != 1 || notes[0].ID != own.ID {
				t.Fatalf("the working turn hears of %+v, %v; want AgentBus's own note only, not the message made after the %s", notes, err, kind)
			}
			waiting, err := q.PendingNotes(DefaultTeam, "s_c")
			if err != nil || len(waiting) != 2 || waiting[0].Message != msg.Links.Message {
				t.Fatalf("the session's waiting notes: %+v, %v; want the message's and AgentBus's own", waiting, err)
			}
			if got := claim(t, q, r, at, waiting[0].ID); len(got) != 0 {
				t.Fatalf("the working turn claimed the message made after the %s", kind)
			}
			// The turn ends, the barrier runs, then the message, as a turn.
			if _, err := q.End(r.ID, at.ID, at.Number, Finish{Status: Finished}); err != nil {
				t.Fatal(err)
			}
			if kind == KindPutAway {
				if j, _ := take(t, q, r); j.ID != msg.ID {
					t.Fatalf("after the turn a runner took %s, want the message's turn", j.ID)
				}
				if res, _ := ReadResult(get(t, q, bar.ID).Result); res.Kept != KeptBusy {
					t.Fatalf("the put-away: kept %q, want %q", res.Kept, KeptBusy)
				}
			} else {
				j, ba := take(t, q, r)
				if j.ID != bar.ID {
					t.Fatalf("after the turn a runner took %s, want the %s", j.ID, kind)
				}
				endJobOf(t, q, r, ba)
				if j, _ := take(t, q, r); j.ID != msg.ID {
					t.Fatalf("after the %s a runner took %s, want the message's turn", kind, j.ID)
				}
			}
			if state, _ := MessageState(get(t, q, msg.ID)); state != MessageTurn {
				t.Fatalf("the message after the %s: %s, want a turn of its own", kind, state)
			}
		})
	}
}

// A message's place in its workspace's lane decides, as it does for its turn
// (laneOrder): one made before the barrier is the working turn's to take,
// and a put-away that is not due yet holds no place.
func TestSteerBeforeABarrierIsGiven(t *testing.T) {
	q, _ := open(t)
	r, at, _, send := barred(t, q)
	msg := send("also fix the README")
	if _, _, err := q.create(DefaultTeam, KindDiscard, "", Spec{Workspace: "ws_c"}, Links{}, nil, "", nil); err != nil {
		t.Fatal(err)
	}
	notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if err != nil || len(notes) != 1 || notes[0].Message != msg.Links.Message {
		t.Fatalf("the working turn hears of %+v, %v; want the message made before the discard", notes, err)
	}
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 1 {
		t.Fatalf("the claim of a message made before the discard: %v", got)
	}

	q, c := open(t)
	q.ReadPutAwayWith(func() bool { return true })
	r, at, _, send = barred(t, q)
	heldCopy(t, q, r)
	later := c.now().Add(lease / 3) // within the attempt's lease
	p, _, err := q.createAt(DefaultTeam, KindPutAway, "", Spec{Workspace: "ws_c"}, Links{Because: &Because{On: "on_x", Event: "evt_x", Seq: 1}}, nil, "", nil, &later, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg = send("also fix the README")
	notes, err = q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if err != nil || len(notes) != 1 || notes[0].Message != msg.Links.Message {
		t.Fatalf("the working turn hears of %+v, %v; want the message made while the put-away waits out its time", notes, err)
	}
	// Once the put-away is due it holds its place, before the message.
	c.add(lease / 2)
	if notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true); err != nil || len(notes) != 0 {
		t.Fatalf("the working turn hears of %+v, %v; want none once the put-away is due", notes, err)
	}
	// Until control decides it, at the next take of the runner that holds
	// the copy: the turn still works, so it ends kept, and the message is
	// offered again.
	if _, _, ok, _, err := q.Take(r.ID, lease, LaneInteractive); err != nil || ok {
		t.Fatalf("take: ok %v, %v; want nothing to take", ok, err)
	}
	if res, _ := ReadResult(get(t, q, p.ID).Result); res.Kept != KeptBusy {
		t.Fatalf("the put-away: kept %q, want %q", res.Kept, KeptBusy)
	}
	if notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true); err != nil || len(notes) != 1 || notes[0].Message != msg.Links.Message {
		t.Fatalf("the working turn hears of %+v, %v; want the message once the put-away is kept", notes, err)
	}
}

// A claim outlives a put-away that comes due after it. The turn claimed the
// note while no barrier stood before the message, so the note stays its to
// give: a call the vendor refused can carry it again, and the runner still
// hears of it. (Refusing the turn's own claim made the runner drop the note
// while control still counted it claimed, and a runner lost after that left
// the message marked delivered though no call ever carried it.)
func TestSteerClaimOutlivesAPutAwayComingDue(t *testing.T) {
	q, c := open(t)
	r, at, _, send := barred(t, q)
	later := c.now().Add(lease / 3) // within the attempt's lease
	if _, _, err := q.createAt(DefaultTeam, KindPutAway, "", Spec{Workspace: "ws_c"}, Links{}, nil, "", nil, &later, nil); err != nil {
		t.Fatal(err)
	}
	msg := send("also fix the README")
	notes, err := q.AttemptNotes(r.ID, at.ID, at.Number, true)
	if err != nil || len(notes) != 1 || notes[0].Message != msg.Links.Message {
		t.Fatalf("the working turn hears of %+v, %v; want the message", notes, err)
	}
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 1 {
		t.Fatalf("the first claim: %v", got)
	}
	c.add(lease / 2) // the put-away is due now
	if got := claim(t, q, r, at, notes[0].ID); len(got) != 1 {
		t.Fatalf("the turn's own claim was refused once the put-away came due: %v", got)
	}
	if again, err := q.AttemptNotes(r.ID, at.ID, at.Number, true); err != nil || len(again) != 1 || again[0].ID != notes[0].ID {
		t.Fatalf("the working turn hears of %+v, %v; want the note it holds the claim on", again, err)
	}
}
