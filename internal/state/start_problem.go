package state

import "slices"

// StartProblem names what keeps an instance from starting its process, as far as
// the node proved it. It explains a deploy or a restart that waits. It never ends
// one, because most problems can go away.
type StartProblem string

const (
	// ImageNotFound means that the registry has no such image or digest. With a
	// mirror on the node it can be the mirror that said so.
	ImageNotFound StartProblem = "image-not-found"
	// ImageAccessDenied means that the registry refused the image. Registries give
	// the same answer for a private image and for a repository that does not exist,
	// and some of them for a node that they do not allow.
	ImageAccessDenied StartProblem = "image-access-denied"
	// ImagePlatformMismatch means that the image has no variant for the node.
	ImagePlatformMismatch StartProblem = "image-platform-mismatch"
	// RegistryUnreachable means that the node got no connection to the registry.
	RegistryUnreachable StartProblem = "registry-unreachable"
	// RegistryRateLimited means that the registry refuses more downloads for now.
	RegistryRateLimited StartProblem = "registry-rate-limited"
	// ImagePullFailed is any other failure to get the image.
	ImagePullFailed StartProblem = "image-pull-failed"
	// InsufficientCapacity means that the node has no room for another instance.
	InsufficientCapacity StartProblem = "insufficient-capacity"
	// NodeRejected means that the node refused the instance for another reason.
	NodeRejected StartProblem = "node-rejected"
	// ContainerNotCreated means that the node has the image, but could not create a
	// container from it.
	ContainerNotCreated StartProblem = "container-not-created"
)

// Known tells whether this release has a name for the problem.
func (p StartProblem) Known() bool {
	return slices.Contains([]StartProblem{ImageNotFound, ImageAccessDenied, ImagePlatformMismatch, RegistryUnreachable, RegistryRateLimited,
		ImagePullFailed, InsufficientCapacity, NodeRejected, ContainerNotCreated}, p)
}
