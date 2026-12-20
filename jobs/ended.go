package jobs

// turn.ended: control's one record that a turn job ended, whatever its outcome.
// A reactor (the delivery, queue.FireOns) reads it to learn a turn ended from
// the record rather than from the scheduler's jobs table (C0, DESIGN_C0 §1).
//
// It is written in two places, both idempotent by the job's id (endedID), so
// the two never store a second and a crash loses no delivery:
//   - the finisher, as it ends a turn job (endAccepted), for the prompt path;
//   - the sweep's reconciler (RecordTurnEnds), at startup and each tick, for
//     the ends that do not go through the finisher — a lost runner, a cancel —
//     and for any the finisher wrote to jobs.db but could not append before a
//     stop. jobs.db and the record are two files, so the reconciler closes that
//     window: it walks ended turn jobs and appends any turn.ended still missing.

import (
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/queue"
)

// appender is the slice of the record turn.ended needs: one idempotent append.
type appender interface {
	AppendOnce(e event.Event) (bool, error)
}

// endedID is the fixed id of a turn job's turn.ended, so a write done twice
// (the finisher and the reconciler, or a retry) stores it once.
func endedID(jobID string) string { return "evt_tn_" + jobID }

// recordTurnEnded appends turn.ended for turn job j ending in state (one of
// finished, failed, stopped) with reason, at now. It is a no-op for a job that
// is not a turn or never got a turn id (nothing to deliver). AppendOnce makes
// it idempotent by endedID; stored says whether this call wrote it.
//
// turn.ended carries NO session, on purpose: it is control's reactor-trigger
// record, keyed on the turn, not part of a session's event stream. A session is
// established by run.started / turn.started, never by a turn.ended. So a
// turn refused before it ever ran (no such session, missing agent) cannot
// conjure a phantom session or shift a real one's snapshot, because every
// session-derived view keys on the session and this event has none (review P1,
// 2026-11-19). FireOns finds it by turn (store.TurnEnded), which needs no
// session.
//
// It names the job's session in JobSession instead: the one control gave the
// job when it made it, never a runner's word. JobSession is no session
// column, so it makes no session appear.
//
// An exec job (a command an agent handed to AgentBus) gets command.ended in
// its place, from the same two writers: result is the job's result (the
// finish's, as the finisher ends it), read for the exit code and output.
//
// It carries the job's end number (EndSeq), the queue's order of ends, and
// its state is the turn's (queue.TurnState): completed, failed or canceled.
func recordTurnEnded(rec appender, j queue.Job, result []byte, state, reason string, now time.Time) (stored bool, err error) {
	if j.Turn == "" {
		return false, nil
	}
	switch j.Kind {
	case queue.KindTurn:
		return rec.AppendOnce(event.Event{ID: endedID(j.ID), Kind: event.TurnEnded, Time: now,
			Turn: j.Turn, JobSession: j.Session, JobWorkspace: string(j.Spec.Workspace), State: state, Error: reason, AgentID: j.Spec.AgentID, Origin: jobOrigin(j),
			Message: j.Links.Message, EndSeq: j.EndSeq, KeyID: j.Links.KeyID, KeyName: j.Links.KeyName, Policy: PolicyOf(j).Mode})
	case queue.KindExec:
		return rec.AppendOnce(commandEnded(j, result, state, reason, now))
	}
	return false, nil
}

// commandEnded is exec job j's command.ended: its command and how it ended,
// from result.
func commandEnded(j queue.Job, result []byte, state, reason string, now time.Time) event.Event {
	r, _ := queue.ReadResult(result)
	c := &event.Command{ID: j.Turn, Line: j.Spec.Command, Output: r.Output, OutputBytes: r.OutputBytes,
		TimedOut: r.TimedOut, DurationMS: r.DurationMS}
	if r.ExitCode != nil {
		c.ExitCode = *r.ExitCode
	}
	why := reason
	if msg := r.Refused; msg != "" {
		why = msg
	} else if r.Error != "" {
		why = r.Error
	}
	e := event.Event{ID: commandEndedID(j.ID), Kind: event.CommandEnded, Time: now, Turn: j.Turn, State: state,
		Error: why, Command: c}
	if ch := j.Links.Chain; ch != nil && ch.By != "" {
		e.Origin = &event.Origin{Kind: event.OriginAsked, Session: ch.BySession, Turn: ch.By}
	}
	return e
}

// commandEndedID is the fixed id of an exec job's command.ended.
func commandEndedID(jobID string) string { return "evt_cn_" + jobID }

// TurnEndedGrace is how long the reconciler leaves a just-ended turn to the
// finisher's own prompt turn.ended before it would write one itself. It only
// backfills ends older than this (and the ends the finisher never writes: a
// lost runner, a cancel), so the two writers never race on the same job and the
// reconciler never writes turn.ended in the window of an unrelated request.
const TurnEndedGrace = 5 * time.Second

// RecordTurnEnds appends turn.ended for ended turn jobs, in the order they
// ended (the queue's end numbers, never their times: queue.EndedTurns), from
// after (nil to start at the first). It returns how many it stored, and the
// ended turn job to pass back as after next time: the sweep walks forward,
// and startup (after nil) walks every ended turn job once. It is idempotent —
// a job whose turn.ended is already in the record is appended again as a
// no-op (AppendOnce), so a repeated or reset after costs a lookup, never a
// double — which is why it is safe as the backstop for the finisher's window
// and for ends that never reach the finisher.
//
// now is the time now. An end stamped in the TurnEndedGrace before it is
// left to the finisher, for a later call, and after stops before the first
// end left: the ends behind it are recorded now, and read again next time as
// no-ops. An end stamped after now, as one is once the clock is set back, is
// not left: it is recorded now. So an end holds after back for
// TurnEndedGrace of the clock at most, however far the clock moved.
func RecordTurnEnds(q *queue.Queue, rec appender, after *queue.Job, now time.Time, limit int) (int, *queue.Job, error) {
	list, err := q.EndedTurns(after, limit)
	if err != nil {
		return 0, after, err
	}
	n := 0
	last, left := after, false
	for i := range list {
		j := list[i]
		if j.Ended != nil && j.Ended.After(now.Add(-TurnEndedGrace)) && !j.Ended.After(now) {
			left = true
			continue
		}
		stored, err := recordTurnEnded(rec, j, j.Result, queue.TurnState(j.State), j.Reason, endedAt(j))
		if err != nil {
			return n, last, err
		}
		if stored {
			n++
		}
		if !left {
			last = &list[i]
		}
	}
	return n, last, nil
}
