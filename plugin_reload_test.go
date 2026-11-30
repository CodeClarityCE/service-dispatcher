package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	codeclarity "github.com/CodeClarityCE/utility-types/codeclarity_db"
	plugin_db "github.com/CodeClarityCE/utility-types/plugin_db"
)

// fakeRegistry is a plugins table whose rows and failures the test sets, with a clock it moves.
type fakeRegistry struct {
	mu      sync.Mutex
	plugins []plugin_db.Plugin
	err     error
	loads   int
	clock   time.Time
}

func (f *fakeRegistry) load(context.Context) ([]plugin_db.Plugin, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	return f.plugins, f.err
}

func (f *fakeRegistry) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.clock
}

func (f *fakeRegistry) set(plugins []plugin_db.Plugin, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.plugins, f.err = plugins, err
}

func (f *fakeRegistry) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clock = f.clock.Add(d)
}

func (f *fakeRegistry) loadCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads
}

// startedResolver is a dispatcher resolver after its startup load of the registry.
func startedResolver(t *testing.T, reg *fakeRegistry) *DependencyResolver {
	t.Helper()
	dr := CreateDependencyResolver()
	dr.now = reg.now
	_ = dr.loadFrom(reg.load)
	return dr
}

// sbomDoneNotImported is an analysis whose js-sbom succeeded but whose packages are not imported yet.
func sbomDoneNotImported() *codeclarity.Analysis {
	return &codeclarity.Analysis{Stage: 1, Config: map[string]any{}, Steps: [][]codeclarity.Step{
		{step("js-sbom", codeclarity.SUCCESS)},
		{step("license-finder", "")},
	}}
}

var finders = []plugin_db.Plugin{
	pluginDependingOn("js-sbom"),
	pluginDependingOn("license-finder", "js-sbom"),
}

// The fresh install race: the dispatcher starts before the plugins register.
func TestAPluginRegisteredAfterStartupWaitsForThePackageImport(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0)}
	dr := startedResolver(t, reg)
	reg.set(finders, nil)
	reg.advance(time.Minute)

	ready, err := dr.GetReadyPlugins(sbomDoneNotImported(), 1)
	if err != nil || len(ready) != 0 {
		t.Fatalf("ready = %+v, err = %v; want license-finder to wait for the package import", ready, err)
	}
}

func TestAFailedStartupLoadIsRetried(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0), err: errors.New("plugins database is starting up")}
	dr := startedResolver(t, reg)
	reg.set(finders, nil)
	reg.advance(time.Minute)

	if ready, _ := dr.GetReadyPlugins(sbomDoneNotImported(), 1); len(ready) != 0 {
		t.Fatalf("ready = %+v, want license-finder to wait for the package import", ready)
	}
}

func TestUnknownPluginsReloadTheRegistryAtMostOncePerInterval(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0)}
	dr := startedResolver(t, reg)
	reg.advance(time.Minute)

	for range 5 {
		_, _ = dr.GetReadyPlugins(sbomDoneNotImported(), 1)
	}
	if got := reg.loadCount(); got != 2 {
		t.Fatalf("registry loaded %d times, want the startup load and one reload", got)
	}
	reg.advance(pluginReloadInterval)
	_, _ = dr.GetReadyPlugins(sbomDoneNotImported(), 1)
	if got := reg.loadCount(); got != 3 {
		t.Fatalf("registry loaded %d times, want one more reload after the interval", got)
	}
}

// A plugin that never registers runs as before, so a missing consumer still fails its step.
func TestAPluginMissingAfterTheReloadStillRuns(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0)}
	dr := startedResolver(t, reg)
	reg.advance(time.Minute)

	if ready, _ := dr.GetReadyPlugins(sbomDoneNotImported(), 1); len(ready) != 1 {
		t.Fatalf("ready = %+v, want the unregistered license-finder to run", ready)
	}
}

func TestKnownPluginsDoNotReloadTheRegistry(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0), plugins: finders}
	dr := startedResolver(t, reg)
	reg.advance(time.Minute)

	_, _ = dr.GetReadyPlugins(sbomDoneNotImported(), 1)
	if got := reg.loadCount(); got != 1 {
		t.Fatalf("registry loaded %d times, want only the startup load", got)
	}
}

// The message handlers and the reaper share one resolver; run with -race.
func TestReloadingIsSafeAcrossGoroutines(t *testing.T) {
	reg := &fakeRegistry{clock: time.Unix(0, 0)}
	dr := startedResolver(t, reg)
	reg.set(finders, nil)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				reg.advance(pluginReloadInterval)
				_, _ = dr.GetReadyPlugins(sbomDoneNotImported(), 1)
				_ = dr.HasPendingDependentPlugins(sbomDoneNotImported())
				_ = dr.TopologicalSort(sbomDoneNotImported().Steps[1])
			}
		})
	}
	wg.Wait()
}
