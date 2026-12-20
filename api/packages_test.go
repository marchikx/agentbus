package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/staysup/agentbus/agents"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/settings"
)

// withPackages gives e's API the fixture registry's packages, and a saved
// agents store whose settings database the test can read.
func withPackages(t *testing.T, e *env) *settings.DB {
	t.Helper()
	set, err := packages.Load(os.DirFS("../packages/testdata/registry"), packages.SourceBuiltin)
	if err != nil {
		t.Fatal(err)
	}
	e.api.cfg.Packages = set
	db, err := settings.OpenDB(filepath.Join(t.TempDir(), settings.DBFile), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if e.api.cfg.Agents, err = agents.Open(db, event.Owner{Kind: event.OwnerPerson, ID: ids.OwnerID(e.store.Owner())}, nil); err != nil {
		t.Fatal(err)
	}
	return db
}

func readJSON(t *testing.T, e *env, path string, v any) int {
	t.Helper()
	resp, raw := do(t, e.req(t, "GET", path, nil))
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal([]byte(raw), v); err != nil {
			t.Fatalf("%s: %v %s", path, err, raw)
		}
	}
	return resp.StatusCode
}

// The list carries facts only, with the first line of each description; the
// read carries the whole package. kind filters, and the singular word is
// the path's.
func TestPackagesListAndRead(t *testing.T) {
	e := newJobsEnv(t)
	withPackages(t, e)
	var list PackageList
	if code := readJSON(t, e, "/api/v0/packages", &list); code != 200 || len(list.Packages) != 2 {
		t.Fatalf("list: %d %+v", code, list)
	}
	lead := list.Packages[0]
	if lead.Package != "test_lead" || lead.Kind != "agent" || lead.Summary != "Leads a test team." || lead.Version != 3 ||
		lead.Source != "builtin" || lead.Title != "Test lead" || len(lead.Uses) != 1 || lead.Uses[0] != "program/start_agent" {
		t.Fatalf("list row %+v", lead)
	}
	resp, raw := do(t, e.req(t, "GET", "/api/v0/packages", nil))
	if resp.StatusCode != 200 || strings.Contains(raw, "The rest of the description") || strings.Contains(raw, "spec") {
		t.Fatalf("the list carries more than facts: %s", raw)
	}
	if code := readJSON(t, e, "/api/v0/packages?kind=agent", &list); code != 200 || len(list.Packages) != 2 {
		t.Fatalf("kind=agent: %d %+v", code, list)
	}
	if code := readJSON(t, e, "/api/v0/packages?kind=program", &list); code != 200 || len(list.Packages) != 0 || list.Packages == nil {
		t.Fatalf("kind=program: %d %+v", code, list)
	}
	for _, q := range []string{"?kind=agents", "?kind=robot", "?kind=harness", "?source=builtin", "?kind=agent&kind=program"} {
		if resp, raw := do(t, e.req(t, "GET", "/api/v0/packages"+q, nil)); resp.StatusCode != 400 {
			t.Errorf("%s: %d %s", q, resp.StatusCode, raw)
		}
	}
	var p packages.Package
	if code := readJSON(t, e, "/api/v0/packages/agent/test_lead", &p); code != 200 || p.Spec["harness"] != "$inputs.harness" ||
		!strings.Contains(p.Spec["description"].(string), "starts one agent per part") || p.Inputs == nil || p.Source != "builtin" {
		t.Fatalf("read: %d %+v", code, p)
	}
	for _, path := range []string{"/api/v0/packages/agents/test_lead", "/api/v0/packages/program/test_lead", "/api/v0/packages/agent/nope"} {
		if resp, raw := do(t, e.req(t, "GET", path, nil)); resp.StatusCode != 404 {
			t.Errorf("%s: %d %s", path, resp.StatusCode, raw)
		}
	}
}

// A service with no packages (a source build not packed) lists none.
func TestPackagesNoneUnpacked(t *testing.T) {
	e := newJobsEnv(t)
	var list PackageList
	if code := readJSON(t, e, "/api/v0/packages", &list); code != 200 || list.Packages == nil || len(list.Packages) != 0 {
		t.Fatalf("list: %d %+v", code, list)
	}
	if resp, _ := do(t, e.req(t, "GET", "/api/v0/packages/agent/test_lead", nil)); resp.StatusCode != 404 {
		t.Fatalf("read: %d", resp.StatusCode)
	}
}

// A key store that fails while the check asks whether the caller's key is
// live answers 500, never a check's result.
func TestPackagesCheckStoreFails(t *testing.T) {
	e := newJobsEnv(t)
	withPackages(t, e)
	e.api.cfg.Keys = &failingWithLive{KeyStore: e.api.cfg.Keys, err: errors.New("queue unavailable")}
	body := `{"package":"test_new","kind":"agent","version":1,"title":"New","description":"New.","spec":{"name":"New","harness":"claude","access":"subscription"}}`
	if resp, raw := do(t, e.req(t, "POST", "/api/v0/packages/check", strings.NewReader(body))); resp.StatusCode != 500 || strings.Contains(raw, "valid") {
		t.Fatalf("store failed: %d %s, want 500", resp.StatusCode, raw)
	}
}

// The check takes YAML or JSON, stores nothing, and names the field of a
// refusal.
func TestPackagesCheck(t *testing.T) {
	e := newJobsEnv(t)
	withPackages(t, e)
	check := func(body string) PackageChecked {
		t.Helper()
		resp, raw := do(t, e.req(t, "POST", "/api/v0/packages/check", strings.NewReader(body)))
		var c PackageChecked
		if resp.StatusCode != 200 || json.Unmarshal([]byte(raw), &c) != nil {
			t.Fatalf("check: %d %s", resp.StatusCode, raw)
		}
		return c
	}
	yamlDoc, _ := os.ReadFile("../packages/testdata/registry/agents/test_lead.yaml")
	if c := check(string(yamlDoc)); !c.Valid || c.Package == nil || c.Package.Package != "test_lead" || c.Package.Source != "" {
		t.Fatalf("yaml: %+v", c)
	}
	jsonDoc := `{"package":"test_new","kind":"agent","version":1,"title":"New","description":"New.","spec":{"name":"New","harness":"claude","access":"subscription"}}`
	if c := check(jsonDoc); !c.Valid {
		t.Fatalf("json: %+v", c)
	}
	// JSON as PHP's json_encode and Python's json.dumps write it: a slash as
	// \/, and a character past U+FFFF as two \u escapes.
	escaped := strings.Replace(jsonDoc, `"description":"New."`, `"description":"Reads docs\/ \ud83d\ude80"`, 1)
	if c := check(escaped); escaped == jsonDoc || !c.Valid || c.Package.Description != "Reads docs/ \U0001F680" {
		t.Fatalf("json with JSON's own escapes: %+v", c)
	}
	if c := check(strings.Replace(jsonDoc, `"access":"subscription"`, `"access":"subscription","api_key":"x"`, 1)); c.Valid || c.Field != "spec.api_key" || !strings.HasPrefix(c.Error, "spec.api_key: ") {
		t.Fatalf("a secret field: %+v", c)
	}
	if c := check(strings.Replace(jsonDoc, `"kind":"agent"`, `"kind":"program"`, 1)); c.Valid || c.Field != "kind" || !strings.Contains(c.Error, "kind program is not supported yet") {
		t.Fatalf("a program: %+v", c)
	}
	resp, raw := do(t, e.req(t, "POST", "/api/v0/packages/check", strings.NewReader(strings.Repeat("#", MaxBody+1))))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("over 64 KiB: %d %s", resp.StatusCode, raw)
	}
	// Nothing was stored: the list is as it was.
	var list PackageList
	if readJSON(t, e, "/api/v0/packages", &list); len(list.Packages) != 2 {
		t.Fatalf("the check stored something: %+v", list)
	}
}

// An agent made from a package: its fields come from the package and with,
// the body's own fields win, the reply, the agent and its settings.changed
// event keep from, and a wrong or missing input is refused with the field
// named.
func TestAgentFromPackage(t *testing.T) {
	e := newJobsEnv(t)
	db := withPackages(t, e)
	post := func(body string) (int, string) {
		t.Helper()
		resp, raw := do(t, e.req(t, "POST", "/api/v0/agents", strings.NewReader(body)))
		return resp.StatusCode, raw
	}
	made := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_lead"},"with":{"harness":"codex"}}`)
	if made.Name != "Test lead" || made.Harness != "codex" || made.Access != "subscription" || made.Mode != "direct" || made.Model != "" ||
		!strings.Contains(made.Description, "Reads a brief, then starts one agent per part of it.") ||
		made.From == nil || *made.From != (event.PackageRef{Package: "test_lead", Version: 3}) {
		t.Fatalf("made %+v", made)
	}
	var got SavedAgent
	if code := readJSON(t, e, "/api/v0/agents/"+string(made.ID), &got); code != 200 || got.From == nil || got.From.Version != 3 {
		t.Fatalf("read back: %d %+v", code, got)
	}
	// from is {package, version} on the wire, and nothing more.
	resp, raw := do(t, e.req(t, "GET", "/api/v0/agents/"+string(made.ID), nil))
	if resp.StatusCode != 200 || !strings.Contains(raw, `"from":{"package":"test_lead","version":3}`) {
		t.Fatalf("from on the wire: %d %s", resp.StatusCode, raw)
	}
	cs, _, err := db.Changes()
	if err != nil || len(cs) == 0 {
		t.Fatal(cs, err)
	}
	ev := SettingsEvent(cs[len(cs)-1])
	if ev.Package == nil || *ev.Package != *made.From || len(ev.Keys) != 1 || ev.Keys[0] != string(made.ID) {
		t.Fatalf("the create's event: %+v", ev)
	}
	if j, _ := json.Marshal(ev); !strings.Contains(string(j), `"package":{"package":"test_lead","version":3}`) {
		t.Fatalf("the event's package on the wire: %s", j)
	}
	// The body's own fields win over the package's.
	tuned := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_lead"},"with":{"harness":"claude","model":"haiku"},"name":"Tuned","mode":"copy","description":"Mine."}`)
	if tuned.Name != "Tuned" || tuned.Mode != "copy" || tuned.Description != "Mine." || tuned.Model != "haiku" || tuned.Harness != "claude" {
		t.Fatalf("tuned %+v", tuned)
	}
	// A key in another case is refused, not taken as the field.
	if code, raw := post(`{"from":{"package":"test_lead"},"with":{"harness":"claude"},"Name":"Audit"}`); code != 400 || !strings.Contains(raw, "Name: is not a field of a new agent") {
		t.Fatalf("Name: %d %s", code, raw)
	}
	// A field sent empty still wins: model "" is the harness's default,
	// and mode "" is refused as on any create.
	cleared := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_lead"},"with":{"harness":"claude","model":"haiku"},"name":"Cleared","model":""}`)
	if cleared.Model != "" {
		t.Fatalf("model sent empty: %+v", cleared)
	}
	if code, raw := post(`{"from":{"package":"test_lead"},"with":{"harness":"claude"},"name":"NoMode","mode":""}`); code != 400 || !strings.Contains(raw, agents.BadMode) {
		t.Fatalf("mode sent empty: %d %s", code, raw)
	}
	// An edit keeps from, and its event names no package.
	edited := saveAgent(t, e, "PUT", "/api/v0/agents/"+string(tuned.ID), `{"name":"Tuned","harness":"claude","access":"subscription","model":"opus"}`)
	cs, _, _ = db.Changes()
	if edited.From == nil || edited.From.Package != "test_lead" || SettingsEvent(cs[len(cs)-1]).Package != nil {
		t.Fatalf("edit: %+v, event %+v", edited, SettingsEvent(cs[len(cs)-1]))
	}

	for _, c := range []struct{ name, body, want string }{
		{"missing input", `{"from":{"package":"test_lead"},"name":"A"}`, "with.harness: is required by package test_lead"},
		{"input not in its enum", `{"from":{"package":"test_lead"},"with":{"harness":"agy"},"name":"A"}`, "with.harness: must be one of claude, codex"},
		{"unknown input", `{"from":{"package":"test_lead"},"with":{"harness":"claude","colour":"red"},"name":"A"}`, "with.colour: is not an input of package test_lead"},
		{"input not a string", `{"from":{"package":"test_lead"},"with":{"harness":1},"name":"A"}`, "with.harness: must be a string"},
		{"input fails the agent check", `{"from":{"package":"test_lead"},"with":{"harness":"claude","model":"bad model"},"name":"A"}`, "with.model: model must match"},
		{"body field fails as today", `{"from":{"package":"test_lead"},"with":{"harness":"claude"},"name":"A","access":"telepathy"}`, `"access must be subscription, openrouter, api or a provider (xai)"`},
		{"no such package", `{"from":{"package":"test_nope"}}`, "from.package: no agent package named"},
		{"with without from", `{"name":"A","harness":"claude","access":"subscription","mode":"copy","with":{"harness":"claude"}}`, "with: is read only with from"},
		{"name taken", `{"from":{"package":"test_lead"},"with":{"harness":"claude"}}`, "an agent named"},
		{"from with a version", `{"from":{"package":"test_lead","version":3},"with":{"harness":"claude"}}`, badNewAgent},
		{"no mode anywhere", `{"from":{"package":"test_plain"},"mode":""}`, agents.BadMode},
	} {
		code, raw := post(c.body)
		if code != http.StatusBadRequest || !strings.Contains(raw, c.want) {
			t.Errorf("%s: %d %s, want 400 with %q", c.name, code, raw, c.want)
		}
	}
	// A package without mode: the body must give one.
	plain := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_plain"},"mode":"sandbox"}`)
	if plain.Mode != "sandbox" || plain.Harness != "codex" {
		t.Fatalf("plain %+v", plain)
	}
}

// home is the caller's on a create from a package too: the agent keeps both
// its from and its home, and an edit can change neither.
func TestAgentFromPackageWithHome(t *testing.T) {
	e := newJobsEnv(t)
	withPackages(t, e)
	made := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_lead"},"with":{"harness":"claude"},"home":"agent"}`)
	if made.Home != agents.HomeAgent || made.From == nil || *made.From != (event.PackageRef{Package: "test_lead", Version: 3}) {
		t.Fatalf("made %+v", made)
	}
	var got SavedAgent
	if code := readJSON(t, e, "/api/v0/agents/"+string(made.ID), &got); code != 200 || got.Home != agents.HomeAgent || got.From == nil || got.From.Package != "test_lead" {
		t.Fatalf("read back: %d %+v", code, got)
	}
	plain := saveAgent(t, e, "POST", "/api/v0/agents", `{"from":{"package":"test_lead"},"with":{"harness":"claude"},"name":"Plain home"}`)
	if plain.Home != agents.HomePerson {
		t.Fatalf("no home sent: %+v", plain)
	}
	resp, raw := do(t, e.req(t, "POST", "/api/v0/agents", strings.NewReader(`{"from":{"package":"test_lead"},"with":{"harness":"claude"},"name":"Bad home","home":"robot"}`)))
	if resp.StatusCode != 400 || !strings.Contains(raw, agents.BadHome) {
		t.Fatalf("bad home: %d %s", resp.StatusCode, raw)
	}
	resp, raw = do(t, e.req(t, "PUT", "/api/v0/agents/"+string(made.ID), strings.NewReader(`{"name":"Test lead","harness":"claude","access":"subscription","home":"person"}`)))
	if resp.StatusCode != 400 || !strings.Contains(raw, agents.HomeFixed) {
		t.Fatalf("home changed by an edit: %d %s", resp.StatusCode, raw)
	}
}

// A body with no from is saved exactly as before: no from in the reply, the
// agent or its event.
func TestAgentWithoutFromUnchanged(t *testing.T) {
	e := newJobsEnv(t)
	db := withPackages(t, e)
	a := saveAgent(t, e, "POST", "/api/v0/agents", `{"name":"Plain","harness":"claude","access":"subscription","mode":"copy","description":"Does things."}`)
	if a.From != nil || a.Description != "Does things." {
		t.Fatalf("saved %+v", a)
	}
	resp, raw := do(t, e.req(t, "GET", "/api/v0/agents/"+string(a.ID), nil))
	if resp.StatusCode != 200 || strings.Contains(raw, `"from"`) {
		t.Fatalf("read: %d %s", resp.StatusCode, raw)
	}
	cs, _, _ := db.Changes()
	if ev := SettingsEvent(cs[len(cs)-1]); ev.Package != nil {
		t.Fatalf("event %+v", ev)
	}
	resp, raw = do(t, e.req(t, "POST", "/api/v0/agents", strings.NewReader(`{"name":"NoMode","harness":"claude","access":"subscription"}`)))
	if resp.StatusCode != 400 || !strings.Contains(raw, agents.BadMode) {
		t.Fatalf("no mode: %d %s", resp.StatusCode, raw)
	}
}

// The description is the role: 16 KiB is taken, one byte more is refused,
// on a create and an edit alike.
func TestAgentDescriptionLimit(t *testing.T) {
	e := newJobsEnv(t)
	withAgents(t, e)
	role := "Reviews changes.\n\n" + strings.Repeat("r", agents.MaxDescription-len("Reviews changes.\n\n"))
	if len(role) != 16<<10 {
		t.Fatalf("role is %d bytes", len(role))
	}
	body := func(name, d string) string {
		return fmt.Sprintf(`{"name":%q,"harness":"claude","access":"subscription","mode":"sandbox","description":%q}`, name, d)
	}
	a := saveAgent(t, e, "POST", "/api/v0/agents", body("Role", role))
	if a.Description != role {
		t.Fatalf("the role came back with %d bytes", len(a.Description))
	}
	resp, raw := do(t, e.req(t, "POST", "/api/v0/agents", strings.NewReader(body("Over", role+"x"))))
	if resp.StatusCode != 400 || !strings.Contains(raw, "description must be at most 16384 bytes") {
		t.Fatalf("one byte over: %d %s", resp.StatusCode, raw)
	}
	resp, raw = do(t, e.req(t, "PUT", "/api/v0/agents/"+string(a.ID), strings.NewReader(body("Role", role+"x"))))
	if resp.StatusCode != 400 || !strings.Contains(raw, "description must be at most 16384 bytes") {
		t.Fatalf("an edit one byte over: %d %s", resp.StatusCode, raw)
	}
}

// The description takes a body with from, and with as strings only.
func TestOpenAPIAgentFromBody(t *testing.T) {
	doc := loadSpec(t)
	schema := doc.Paths.Value("/api/v0/agents").GetOperation("POST").RequestBody.Value.Content.Get("application/json").Schema.Value
	for body, takes := range map[string]bool{
		`{"from":{"package":"test_lead"},"with":{"harness":"claude"}}`:                                      true,
		`{"from":{"package":"test_lead"},"with":{"harness":"claude"},"mode":"copy"}`:                        true,
		`{"from":{"package":"test_lead"},"with":{"harness":1}}`:                                             false,
		`{"from":{"package":"test_lead","version":2}}`:                                                      false,
		`{"from":{"package":"Bad-Name"}}`:                                                                   false,
		`{"with":{"harness":"claude"}}`:                                                                     false,
		`{"name":"A","harness":"claude","access":"subscription","mode":"copy","with":{"harness":"claude"}}`: false,
		`{"name":"A","harness":"claude","access":"subscription","mode":"copy"}`:                             true,
	} {
		var v any
		if err := json.Unmarshal([]byte(body), &v); err != nil {
			t.Fatal(err)
		}
		if err := schema.VisitJSON(v); (err == nil) != takes {
			t.Errorf("%s: %v, want taken %v", body, err, takes)
		}
	}
}
