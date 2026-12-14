// Package discovery resolves the static node list (MVP) and reserves the V2
// nexus .internal discovery interface. It intentionally depends on nothing but
// the standard library so registry can own the concrete NodeSpec type.
package discovery

import "context"

// Spec is one discovered node candidate. Registry converts it to NodeSpec.
type Spec struct {
	ID            string
	Endpoint      string
	TokenRef      string
	Capabilities  map[string]string
	Labels        map[string]string
	MaxConcurrent int
	Weight        float64
}

// Discovery is the V2 extension point from §6.5. MVP uses Static.
type Discovery interface {
	Discover(ctx context.Context) ([]Spec, error)
}

// Static returns a fixed list; configuration is the only MVP registration path.
type Static struct {
	specs []Spec
}

// NewStatic copies specs so callers cannot mutate the discovered set.
func NewStatic(specs []Spec) *Static {
	out := make([]Spec, len(specs))
	copy(out, specs)
	return &Static{specs: out}
}

// Discover returns a copy of the static list.
func (s *Static) Discover(context.Context) ([]Spec, error) {
	out := make([]Spec, len(s.specs))
	copy(out, s.specs)
	return out, nil
}
