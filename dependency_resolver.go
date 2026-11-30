package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	codeclarity "github.com/CodeClarityCE/utility-types/codeclarity_db"
	plugin_db "github.com/CodeClarityCE/utility-types/plugin_db"
	"github.com/sirupsen/logrus"
	"github.com/uptrace/bun"
)

// pluginReloadInterval is the shortest time between two reloads of the plugins table.
const pluginReloadInterval = 5 * time.Second

// pluginLoader reads every registered plugin.
type pluginLoader func(ctx context.Context) ([]plugin_db.Plugin, error)

// DependencyResolver handles plugin dependency resolution and scheduling.
// The message handlers and the reaper share it, so mu guards its configs.
type DependencyResolver struct {
	mu            sync.Mutex
	pluginConfigs map[string]plugin_db.Plugin
	load          pluginLoader
	lastLoad      time.Time
	now           func() time.Time
}

// CreateDependencyResolver creates a new dependency resolver
func CreateDependencyResolver() *DependencyResolver {
	return &DependencyResolver{
		pluginConfigs: make(map[string]plugin_db.Plugin),
		now:           time.Now,
	}
}

// LoadPluginConfigurations loads all plugin configurations from the database,
// and reloads them later when a step names a plugin that was not registered yet.
func (dr *DependencyResolver) LoadPluginConfigurations(db *bun.DB) error {
	return dr.loadFrom(func(ctx context.Context) ([]plugin_db.Plugin, error) {
		var plugins []plugin_db.Plugin
		err := db.NewSelect().Model(&plugins).Scan(ctx)
		return plugins, err
	})
}

// loadFrom makes load the resolver's source of plugins and loads them once.
func (dr *DependencyResolver) loadFrom(load pluginLoader) error {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	dr.load = load
	return dr.reloadLocked()
}

// reloadLocked reads the plugins again, keeping the known ones if that fails. Needs mu.
func (dr *DependencyResolver) reloadLocked() error {
	dr.lastLoad = dr.now()
	plugins, err := dr.load(context.Background())
	if err != nil {
		return err
	}
	for _, plugin := range plugins {
		dr.pluginConfigs[plugin.Name] = plugin
		log.Printf("Loaded plugin config: %s (depends on: %v)", plugin.Name, plugin.DependsOn)
	}
	log.Printf("Loaded %d plugin configurations", len(dr.pluginConfigs))
	return nil
}

// pluginConfig returns a plugin's config. A plugin not seen yet reloads the
// plugins table first, at most once per pluginReloadInterval.
func (dr *DependencyResolver) pluginConfig(name string) (plugin_db.Plugin, bool) {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	if config, ok := dr.pluginConfigs[name]; ok {
		return config, true
	}
	if dr.load == nil || dr.now().Sub(dr.lastLoad) < pluginReloadInterval {
		return plugin_db.Plugin{}, false
	}
	if err := dr.reloadLocked(); err != nil {
		log.Printf("Warning: Failed to reload plugin configurations: %v", err)
	}
	config, ok := dr.pluginConfigs[name]
	return config, ok
}

// GetReadyPlugins returns plugins from the given stage whose dependencies are satisfied
func (dr *DependencyResolver) GetReadyPlugins(analysis *codeclarity.Analysis, stageIndex int) ([]codeclarity.Step, error) {
	if stageIndex >= len(analysis.Steps) {
		return nil, fmt.Errorf("stage %d does not exist (total stages: %d)", stageIndex, len(analysis.Steps))
	}

	var readyPlugins []codeclarity.Step
	stagePlugins := analysis.Steps[stageIndex]

	for _, step := range stagePlugins {
		// Skip if plugin is already started, completed, or failed
		// Only process plugins that haven't been started yet (empty status)
		if step.Status != "" {
			log.Printf("Plugin %s already has status %s, skipping", step.Name, step.Status)
			continue
		}

		// Check if dependencies are satisfied
		if dr.areDependenciesSatisfied(step.Name, analysis) {
			log.Printf("Plugin %s is ready to run (dependencies satisfied)", step.Name)
			readyPlugins = append(readyPlugins, step)
		} else {
			log.Printf("Plugin %s is waiting for dependencies", step.Name)
		}
	}

	return readyPlugins, nil
}

// areDependenciesSatisfied checks if all dependencies for a plugin are completed
// Only checks for dependencies that are actually present in the current analysis
func (dr *DependencyResolver) areDependenciesSatisfied(pluginName string, analysis *codeclarity.Analysis) bool {
	pluginConfig, exists := dr.pluginConfig(pluginName)
	if !exists {
		log.Printf("Warning: Plugin %s not found in configuration, assuming no dependencies", pluginName)
		return true
	}

	// If no dependencies, plugin is ready
	if len(pluginConfig.DependsOn) == 0 {
		return true
	}

	// Filter dependencies to only include plugins that are actually in this analysis
	actualDependencies := dr.filterDependenciesByAnalysis(pluginConfig.DependsOn, analysis)

	if len(actualDependencies) == 0 {
		log.Printf("Plugin %s has no dependencies in current analysis, ready to run", pluginName)
		return true
	}

	log.Printf("Checking dependencies for %s: %v (filtered from %v)", pluginName, actualDependencies, pluginConfig.DependsOn)

	// Check all previous stages for completed dependencies
	dependencyCount := make(map[string]bool)
	for stageIndex := 0; stageIndex < len(analysis.Steps); stageIndex++ {
		for _, step := range analysis.Steps[stageIndex] {
			// Check if this step is a required dependency
			for _, dependency := range actualDependencies {
				if step.Name == dependency {
					if step.Status != codeclarity.SUCCESS {
						log.Printf("Dependency %s is not completed (status: %s) for plugin %s",
							dependency, step.Status, pluginName)
						return false
					}
					// An SBOM only counts once the follower has imported its packages.
					if !packageImportDone(analysis, dependency) {
						dispatchLog.WithFields(logrus.Fields{"analysisId": analysis.Id.String(), "plugin": pluginName, "dependency": dependency}).
							Info("Waiting for the package follower to import the SBOM's packages")
						return false
					}
					log.Printf("Dependency %s is satisfied for plugin %s", dependency, pluginName)
					dependencyCount[dependency] = true
				}
			}
		}
	}

	// Check if all actual dependencies are satisfied
	for _, dependency := range actualDependencies {
		if !dependencyCount[dependency] {
			log.Printf("Missing dependency %s for plugin %s", dependency, pluginName)
			return false
		}
	}

	log.Printf("All dependencies satisfied for plugin %s", pluginName)
	return true
}

// filterDependenciesByAnalysis filters the dependency list to only include plugins
// that are present in the current analysis and were not skipped
func (dr *DependencyResolver) filterDependenciesByAnalysis(dependencies []string, analysis *codeclarity.Analysis) []string {
	// Build a set of all plugins present in this analysis
	analysisPlugins := make(map[string]bool)
	for _, stage := range analysis.Steps {
		for _, step := range stage {
			if step.Status != codeclarity.SKIPPED {
				analysisPlugins[step.Name] = true
			}
		}
	}

	// Filter dependencies to only include those present in the analysis
	var actualDependencies []string
	for _, dependency := range dependencies {
		if analysisPlugins[dependency] {
			actualDependencies = append(actualDependencies, dependency)
		} else {
			log.Printf("Dependency %s not present in current analysis, skipping", dependency)
		}
	}

	return actualDependencies
}

// HasPendingDependentPlugins checks if there are plugins waiting for dependencies in any stage
func (dr *DependencyResolver) HasPendingDependentPlugins(analysis *codeclarity.Analysis) bool {
	for stageIndex, stage := range analysis.Steps {
		for _, step := range stage {
			if step.Status == "" {
				// Check if this plugin has dependencies that might now be satisfied
				if pluginConfig, exists := dr.pluginConfig(step.Name); exists && len(pluginConfig.DependsOn) > 0 {
					if dr.areDependenciesSatisfied(step.Name, analysis) {
						log.Printf("Found plugin %s in stage %d that is now ready to run", step.Name, stageIndex)
						return true
					}
				}
			}
		}
	}
	return false
}

// TopologicalSort organizes plugins within a stage based on dependencies
func (dr *DependencyResolver) TopologicalSort(plugins []codeclarity.Step) []codeclarity.Step {
	// Simple topological sort implementation
	var sorted []codeclarity.Step
	processed := make(map[string]bool)

	// Keep adding plugins whose dependencies are in the processed set
	for len(sorted) < len(plugins) {
		addedInThisRound := false

		for _, plugin := range plugins {
			if processed[plugin.Name] {
				continue
			}

			// Check if all dependencies are already processed or have no dependencies
			canAdd := true
			if pluginConfig, exists := dr.pluginConfig(plugin.Name); exists {
				for _, dep := range pluginConfig.DependsOn {
					// Only check dependencies within this stage
					depInThisStage := false
					for _, otherPlugin := range plugins {
						if otherPlugin.Name == dep {
							depInThisStage = true
							break
						}
					}

					if depInThisStage && !processed[dep] {
						canAdd = false
						break
					}
				}
			}

			if canAdd {
				sorted = append(sorted, plugin)
				processed[plugin.Name] = true
				addedInThisRound = true
			}
		}

		// If we couldn't add any plugins in this round, we have a circular dependency
		if !addedInThisRound {
			log.Printf("Warning: Possible circular dependency detected, adding remaining plugins")
			for _, plugin := range plugins {
				if !processed[plugin.Name] {
					sorted = append(sorted, plugin)
					processed[plugin.Name] = true
				}
			}
		}
	}

	return sorted
}
