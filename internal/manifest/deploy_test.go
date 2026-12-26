package manifest_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/daropotter/chmura/internal/manifest"
)

func deployInput(health, deploy string) []byte {
	return []byte("version: 1\nname: shop\napplications:\n  api:\n    source: {image: shop-api}\n    health: " + health + "\n    deploy: " + deploy + "\n")
}

func TestReadinessTimeout(t *testing.T) {
	for _, tc := range []struct {
		name, health, deploy string
		want                 time.Duration
	}{
		{"default", `{}`, `{}`, 5 * time.Minute},
		{"short startup", `{startup-timeout: 10s}`, `{strategy: {}}`, 5 * time.Minute},
		{"long startup", `{startup-timeout: 10m}`, `{}`, 13 * time.Minute},
		{"longer", `{}`, `{strategy: {readiness-timeout: 20m}}`, 20 * time.Minute},
		{"shorter", `{startup-timeout: 20s}`, `{strategy: {readiness-timeout: 30s}}`, 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			project, err := manifest.Parse(deployInput(tc.health, tc.deploy))
			if err != nil {
				t.Fatal(err)
			}
			if got := project.Applications["api"].ReadinessTimeout(); got != tc.want {
				t.Fatalf("readiness-timeout %s, want %s", got, tc.want)
			}
			encoded, err := yaml.Marshal(project)
			if err != nil {
				t.Fatal(err)
			}
			if decoded, err := manifest.Parse(encoded); err != nil || !reflect.DeepEqual(decoded, project) {
				t.Fatalf("serialization changed the manifest: %v", err)
			}
		})
	}
	project, err := manifest.Parse([]byte(imageProject))
	if err != nil || project.Applications["api"].ReadinessTimeout() != 5*time.Minute {
		t.Fatalf("an omitted section has no default: %v", err)
	}
}

func TestRejectsInvalidDeployStrategy(t *testing.T) {
	for _, tc := range []struct{ name, health, deploy, signals string }{
		{"shorter than startup-timeout", `{startup-timeout: 3m}`, `{strategy: {readiness-timeout: 2m}}`, "applications.api.deploy.strategy.readiness-timeout startup-timeout 3m"},
		{"equal to the default startup-timeout", `{}`, `{strategy: {readiness-timeout: 2m}}`, "readiness-timeout startup-timeout 2m"},
		{"zero", `{}`, `{strategy: {readiness-timeout: 0s}}`, "duration"},
		{"numeric", `{}`, `{strategy: {readiness-timeout: 300}}`, "duration"},
		{"not implemented", `{}`, `{strategy: {replace: swap}}`, "replace"},
		{"not a strategy", `{}`, `{readiness-timeout: 10m}`, "readiness-timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := manifest.Parse(deployInput(tc.health, tc.deploy))
			if err == nil {
				t.Fatal("invalid deploy section accepted")
			}
			for _, signal := range strings.Fields(tc.signals) {
				if !strings.Contains(err.Error(), signal) {
					t.Errorf("error = %q, want signal %q", err, signal)
				}
			}
		})
	}
}
