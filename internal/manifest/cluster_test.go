package manifest_test

import (
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/manifest"
)

const clusterDeclaration = `version: 1
runtime:
  engine: k3s
locations:
  room-a:
    description: "Main room"
  room-b: {}
  "123": {description: ""}
`

func TestParseClusterPreservesDeclaredLocations(t *testing.T) {
	cluster, err := manifest.ParseCluster([]byte(clusterDeclaration))
	if err != nil {
		t.Fatal(err)
	}
	if cluster == nil || cluster.Version != 1 || cluster.Runtime.Engine != "k3s" || len(cluster.Locations) != 3 {
		t.Fatalf("cluster did not retain the declared runtime and locations: %+v", cluster)
	}
	for name, description := range map[string]string{"room-a": "Main room", "room-b": "", "123": ""} {
		if location, ok := cluster.Locations[name]; !ok || location.Description != description {
			t.Errorf("location %q did not retain its description: %+v", name, location)
		}
	}
	cluster, err = manifest.ParseCluster([]byte("version: 1\nruntime: {engine: k3s}\nlocations: {}\n"))
	if err != nil || cluster == nil || cluster.Locations == nil || len(cluster.Locations) != 0 {
		t.Fatalf("explicitly empty locations: %+v, %v", cluster, err)
	}
}

func TestParseClusterRejectsInvalidDeclarations(t *testing.T) {
	for _, tc := range []struct{ name, input, signal string }{
		{"empty", "# no cluster\n", "document"},
		{"second document", clusterDeclaration + "---\n" + clusterDeclaration, "document"},
		{"missing version", strings.Replace(clusterDeclaration, "version: 1\n", "", 1), "version"},
		{"future version", strings.Replace(clusterDeclaration, "version: 1", "version: 2", 1), "version"},
		{"quoted version", strings.Replace(clusterDeclaration, "version: 1", `version: "1"`, 1), "integer"},
		{"missing runtime", strings.Replace(clusterDeclaration, "runtime:\n  engine: k3s\n", "", 1), "runtime"},
		{"engine unavailable", strings.Replace(clusterDeclaration, "engine: k3s", "engine: other", 1), "runtime.engine"},
		{"missing locations", "version: 1\nruntime: {engine: k3s}\n", "locations"},
		{"null locations", "version: 1\nruntime: {engine: k3s}\nlocations: null\n", "locations"},
		{"location list", "version: 1\nruntime: {engine: k3s}\nlocations: [room-a]\n", "locations"},
		{"null location", strings.Replace(clusterDeclaration, "room-b: {}", "room-b: null", 1), "room-b"},
		{"scalar location", strings.Replace(clusterDeclaration, "room-b: {}", "room-b: west", 1), "room-b"},
		{"blank location name", strings.Replace(clusterDeclaration, "room-b: {}", `" ": {}`, 1), "non-empty"},
		{"numeric location name", strings.Replace(clusterDeclaration, `"123":`, `123:`, 1), "string"},
		{"boolean description", strings.Replace(clusterDeclaration, `description: "Main room"`, `description: false`, 1), "string"},
		{"null description", strings.Replace(clusterDeclaration, `description: "Main room"`, `description: null`, 1), "string"},
		{"duplicate location", clusterDeclaration + "  room-b: {}\n", "room-b"},
		{"unknown location field", strings.Replace(clusterDeclaration, "room-b: {}", "room-b: {region: west}", 1), "region"},
		{"reported nodes", clusterDeclaration + "nodes: {}\n", "nodes"},
		{"ingress not implemented", clusterDeclaration + "ingress: {}\n", "ingress"},
		{"storage not implemented", clusterDeclaration + "storage-pools: {}\n", "storage-pools"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, err := manifest.ParseCluster([]byte(tc.input))
			if err == nil || cluster != nil {
				t.Fatalf("invalid declaration returned %+v, %v", cluster, err)
			}
			if !strings.Contains(err.Error(), tc.signal) {
				t.Errorf("error %q did not identify %q", err, tc.signal)
			}
		})
	}
}
