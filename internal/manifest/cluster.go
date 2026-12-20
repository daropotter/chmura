package manifest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Cluster is the declared execution engine and locations of a cluster.
type Cluster struct {
	Version   int
	Runtime   ClusterRuntime
	Locations map[string]Location
}

// ClusterRuntime selects the execution engine for the entire cluster.
type ClusterRuntime struct {
	Engine string `yaml:"engine"`
}

// Location is a declared failure domain. The enclosing map supplies its name.
type Location struct {
	Description string
}

// ParseCluster validates one cluster YAML declaration and returns its model.
func ParseCluster(data []byte) (*Cluster, error) {
	var input struct {
		Version   int                       `yaml:"version"`
		Runtime   ClusterRuntime            `yaml:"runtime"`
		Locations map[string]map[string]any `yaml:"locations"`
	}
	if err := parseDocument(data, "cluster", &input); err != nil {
		return nil, err
	}
	if input.Version != 1 {
		return nil, errors.New("version: expected cluster schema version 1")
	}
	if input.Runtime.Engine != "k3s" {
		return nil, errors.New("runtime.engine: expected k3s")
	}
	if input.Locations == nil {
		return nil, errors.New("locations: an explicit map is required")
	}
	locations := make(map[string]Location, len(input.Locations))
	for _, name := range slices.Sorted(maps.Keys(input.Locations)) {
		location, err := parseLocation(input.Locations[name])
		if err != nil {
			return nil, fmt.Errorf("locations.%s: %w", name, err)
		}
		locations[name] = location
	}
	return &Cluster{Version: input.Version, Runtime: input.Runtime, Locations: locations}, nil
}

func parseLocation(fields map[string]any) (Location, error) {
	if fields == nil {
		return Location{}, errors.New("expected a location object")
	}
	var location Location
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		if key != "description" {
			return Location{}, fmt.Errorf("unknown field %q", key)
		}
		description, ok := fields[key].(string)
		if !ok {
			return Location{}, errors.New("description: expected a string")
		}
		location.Description = description
	}
	return location, nil
}
