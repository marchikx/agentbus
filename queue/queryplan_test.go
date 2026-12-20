package queue

import (
	"fmt"
	"strings"
	"testing"
)

// Every Get reads its workspace's head (workspaceOf): each of its four
// parts searches jobs_workspace, never every job's JSON (2026-11-28: 4 ms a
// read at 1,000 jobs, and 870 reads at a start, 2.8 s of it).
func TestWorkspaceHeadUsesItsIndex(t *testing.T) {
	q, _ := open(t)
	rows, err := q.db.Query("EXPLAIN QUERY PLAN "+workspaceHeadSQL, DefaultTeam, "ws", DefaultTeam, "ws", DefaultTeam, "ws", DefaultTeam, "ws")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(plan, " | ")
	if n := strings.Count(all, "USING INDEX jobs_workspace (team=? AND <expr>=? AND kind=?)"); n != 4 {
		t.Errorf("%d of the four parts search jobs_workspace:\n%s", n, all)
	}
}

// The triggers that give each end its number read the highest one given, at
// every end. The read searches its partial index from the top, never every
// job (CodeRabbit on 0.6.14 part B: with no IS NOT NULL term SQLite could not
// use jobs_end_seq).
func TestEndNumbersUseTheirIndex(t *testing.T) {
	q, _ := open(t)
	rows, err := q.db.Query("EXPLAIN QUERY PLAN " + maxEndSQL)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(plan, " | ")
	if want := "SEARCH jobs USING COVERING INDEX jobs_end_seq "; !strings.Contains(all, want) || strings.Contains(all, "SCAN") {
		t.Errorf("plan %q, want a search of jobs_end_seq", all)
	}
	for _, trigger := range []string{"jobs_end_n_on_update", "jobs_end_n_on_insert"} {
		var body string
		if err := q.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?`, trigger).Scan(&body); err != nil {
			t.Fatalf("trigger %s: %v", trigger, err)
		}
		if !strings.Contains(body, maxEndSQL) {
			t.Errorf("trigger %s does not read its number with %s:\n%s", trigger, maxEndSQL, body)
		}
	}
}

// The turn list's page reads the turns that ended before they started from
// its own time on, by jobs_ended_created, never every job the queue ever
// held, and needs no sort (2026-12-08: page 1 read all 3000 jobs of a test
// queue, each with its attempts, to keep the last hour's).
func TestNeverStartedUsesItsIndex(t *testing.T) {
	q, _ := open(t)
	rows, err := q.db.Query("EXPLAIN QUERY PLAN "+neverStartedSQL(neverStartedWhere+` AND created >= ?`), DefaultTeam, 5, MaxQueued)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	all := strings.Join(plan, " | ")
	if !strings.Contains(all, "SEARCH jobs USING INDEX jobs_ended_created (team=? AND created>?)") || strings.Contains(all, "TEMP B-TREE") {
		t.Fatalf("plan %q: want a search of jobs_ended_created from the page's time, in order", all)
	}
}

// The sweep asks the queue for lost turns every second (LostTurns). It
// searches jobs_end_seq for the jobs ended from its mark on, never every job.
func TestLostTurnsUsesItsIndex(t *testing.T) {
	q, _ := open(t)
	rows, err := q.db.Query("EXPLAIN QUERY PLAN "+lostTurnsSQL, 5, 9)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(plan, " | ")
	if !strings.HasPrefix(all, "SEARCH j USING INDEX jobs_end_seq (end_seq>? AND end_seq<?)") ||
		!strings.Contains(all, "USING INDEX attempts_job (job=?)") || strings.Contains(all, "SCAN") || strings.Contains(all, "TEMP B-TREE") {
		t.Errorf("plan %q, want a search of jobs_end_seq from the mark, in order, then each job's attempts", all)
	}
}

// The sweep asks the queue for ended turns every second (EndedTurns). It
// searches jobs_end_seq for the jobs ended past its cursor, in order, never
// every job.
func TestEndedTurnsUsesItsIndex(t *testing.T) {
	q, _ := open(t)
	rows, err := q.db.Query("EXPLAIN QUERY PLAN "+endedTurnsSQL, 5, KindTurn, KindExec, 200)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(plan, " | ")
	if !strings.HasPrefix(all, "SEARCH jobs USING INDEX jobs_end_seq (end_seq>?)") || strings.Contains(all, "SCAN") || strings.Contains(all, "TEMP B-TREE") {
		t.Errorf("plan %q, want a search of jobs_end_seq from the cursor, in order", all)
	}
}

// The turn list reads the jobs of its page by turn, and the jobs still
// waiting. Each names its index: with no statistics the planner took
// jobs_message, which reads every job of the team (2026-12-10 audit: 10 ms
// and 6 ms at 5,604 jobs, growing by 330 jobs a day).
func TestTurnListQueueReadsUseTheirIndexes(t *testing.T) {
	q, _ := open(t)
	// A page of the cockpit's: 200 turns. With 2 the planner took jobs_turn
	// by itself; with 200 it did not.
	page := []any{DefaultTeam}
	for i := range 200 {
		page = append(page, fmt.Sprintf("t_%d", i))
	}
	for _, c := range []struct {
		name, query, want string
		args              []any
	}{
		{"JobsByTurns", jobsByTurnsSQL(strings.Repeat(",?", 200)[1:]), "SEARCH jobs USING INDEX jobs_turn (turn=?)", page},
		{"Waiting", waitingSQL, "SEARCH jobs USING INDEX jobs_queue (team=? AND state=?)", []any{DefaultTeam, MaxQueued}},
	} {
		rows, err := q.db.Query("EXPLAIN QUERY PLAN "+c.query, c.args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		all := strings.Join(plan, " | ")
		t.Logf("%s: %s", c.name, all)
		if !strings.HasPrefix(all, c.want) || strings.Contains(all, "jobs_message") || strings.Contains(all, "SCAN jobs") {
			t.Errorf("%s: plan %q, want it to start with %q and read no other index of jobs", c.name, all, c.want)
		}
	}
}
