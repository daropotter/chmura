package k3s

import (
	"errors"
	"fmt"

	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

// ClientFromKubeconfig builds a client from one explicit file. It uses the
// file's current context and ignores the environment and default locations.
func ClientFromKubeconfig(path string) (coreclient.CoreV1Interface, error) {
	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: path}
	raw, err := rules.Load()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	selected := raw.Contexts[raw.CurrentContext]
	if raw.CurrentContext == "" || selected == nil || raw.Clusters[selected.Cluster] == nil || raw.Clusters[selected.Cluster].Server == "" {
		return nil, errors.New("kubeconfig requires a current context with an explicit cluster server")
	}
	rest, err := clientcmd.NewNonInteractiveClientConfig(*raw, raw.CurrentContext, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("configure runtime access: %w", err)
	}
	client, err := coreclient.NewForConfig(rest)
	if err != nil {
		return nil, fmt.Errorf("create runtime client: %w", err)
	}
	return client, nil
}
