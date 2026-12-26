package manifest

import (
	"fmt"
	"time"
)

// Deploy configures how a new version replaces the running one.
type Deploy struct {
	Strategy Strategy `yaml:"strategy,omitempty"`
}

// Strategy bounds a rollout. A zero ReadinessTimeout remains unspecified.
type Strategy struct {
	ReadinessTimeout Duration `yaml:"readiness-timeout,omitempty"`
}

// ReadinessTimeout is the time that a deploy of a validated application has to
// become ready, including the image pull.
func (a Application) ReadinessTimeout() time.Duration {
	if a.Deploy != nil && a.Deploy.Strategy.ReadinessTimeout != 0 {
		return time.Duration(a.Deploy.Strategy.ReadinessTimeout)
	}
	return DefaultReadinessTimeout(a.Health)
}

// DefaultReadinessTimeout is the time of a deploy that declares none. A long
// startup-timeout, which counts from the process start, keeps its full length
// after a usual image pull.
func DefaultReadinessTimeout(health *Health) time.Duration {
	return max(5*time.Minute, startupTimeout(health)+3*time.Minute)
}

func startupTimeout(health *Health) time.Duration {
	if health == nil {
		health = &Health{}
	}
	return time.Duration(health.Effective().StartupTimeout)
}

func (a Application) validateDeploy(path string) error {
	if a.Deploy == nil || a.Deploy.Strategy.ReadinessTimeout == 0 {
		return nil
	}
	if startup := startupTimeout(a.Health); a.ReadinessTimeout() <= startup {
		return fmt.Errorf("%s.deploy.strategy.readiness-timeout: must be longer than startup-timeout, which is %s, because it includes the image pull", path, startup)
	}
	return nil
}
