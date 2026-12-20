package api

// CreateProjectRequest registers an explicitly named project in a space.
type CreateProjectRequest struct {
	Name string `json:"name"`
}

// Project identifies a registered project within a space.
type Project struct {
	ID      string `json:"project-id"`
	Name    string `json:"name"`
	SpaceID string `json:"space-id"`
}
