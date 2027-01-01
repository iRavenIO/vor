package app

import (
	"context"
	"errors"

	"github.com/iRavenIO/odin/pkg/settings"
	root "github.com/iRavenIO/vor"
	"github.com/iRavenIO/vor/internal/heimdall"
	"github.com/iRavenIO/vor/internal/persons"
)

// named asks Heimdall for the name that goes into an opening.
type named struct{ ask *heimdall.Client }

// Name gives the name of a person or a key as Heimdall shows it today.
func (n named) Name(ctx context.Context, p persons.Person) (name string, err error) {
	if p.Kind == persons.KindKey {
		name, err = n.ask.KeyName(ctx, p.ID)
	} else {
		name, err = n.ask.UserName(ctx, p.ID)
	}
	if errors.Is(err, heimdall.ErrNotFound) {
		return "", persons.ErrNoName
	}
	return name, err
}

// names asks the Heimdall of this installation, with the service key that the owner set.
func (p *program) names() persons.Names {
	return named{&heimdall.Client{Base: p.baseURL, Key: func(ctx context.Context) ([]byte, error) {
		key, err := p.settings.Secret(ctx, root.ServiceKey())
		if errors.Is(err, settings.ErrNotSet) {
			return nil, heimdall.ErrNoKey
		}
		return key, err
	}}}
}
