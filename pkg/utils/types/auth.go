package types

// Auth describes the authentication and optional tag deletion driver configuration
// of a registry or a repository.
type Auth struct {
	Username      string            `json:"username" yaml:"username"`
	Password      string            `json:"password" yaml:"password"`
	Insecure      bool              `json:"insecure" yaml:"insecure"`
	Deleter       string            `json:"deleter,omitempty" yaml:"deleter,omitempty"`
	DeleterConfig map[string]string `json:"deleter_config,omitempty" yaml:"deleter_config,omitempty"`
}
