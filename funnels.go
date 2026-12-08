package foldstream

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"time"
)

// maxWindow is the longest a funnel step's completion may stand.
const maxWindow = 28 * 24 * time.Hour

// FunnelStep is one step of a funnel.
type FunnelStep struct {
	// Results are the aggregate results that complete the step: an event that counts toward any one of them does.
	// In a template, leave the value of each parameter empty, as in Ref("views", "").
	Results []AggregateRef
	// Within is how long a completion of this step stands: the time there is to complete the next step, and the
	// time before the same discriminator values can complete this one again. Whole seconds, at most 28 days.
	Within time.Duration
}

// Step is a FunnelStep completed by any one of results.
func Step(within time.Duration, results ...AggregateRef) FunnelStep {
	return FunnelStep{Results: results, Within: within}
}

type funnelResultJSON struct {
	Aggregate string   `json:"aggregate"`
	Breakout  []string `json:"breakout,omitempty"`
}

type funnelStepJSON struct {
	Results       []funnelResultJSON `json:"results"`
	WindowSeconds int64              `json:"window_seconds"`
}

func (s FunnelStep) MarshalJSON() ([]byte, error) {
	out := funnelStepJSON{
		Results:       make([]funnelResultJSON, len(s.Results)),
		WindowSeconds: int64(s.Within / time.Second),
	}
	for i, ref := range s.Results {
		out.Results[i] = funnelResultJSON{Aggregate: ref.ID, Breakout: ref.Breakout}
	}
	return json.Marshal(out)
}

func (s *FunnelStep) UnmarshalJSON(data []byte) error {
	var in funnelStepJSON
	if err := json.Unmarshal(data, &in); err != nil {
		return err
	}
	s.Within = time.Duration(in.WindowSeconds) * time.Second
	s.Results = make([]AggregateRef, len(in.Results))
	for i, r := range in.Results {
		s.Results[i] = AggregateRef{ID: r.Aggregate, Breakout: r.Breakout}
	}
	return nil
}

// FunnelParams defines a new funnel, or with Parameters a funnel template.
type FunnelParams struct {
	// Name is for people.
	Name string `json:"name"`
	// Discriminators are the event fields that say who is moving through the funnel, such as "user_id"; one to
	// eight of them.
	Discriminators []string `json:"discriminators"`
	// Parameters are breakout fields whose values the steps leave open, such as "shop_id". They make the funnel a
	// template: it counts nothing itself, and Instantiate makes a funnel of it for one shop.
	Parameters []string `json:"parameters,omitempty"`
	// Steps are the funnel's 2 to 32 steps, in order.
	Steps []FunnelStep `json:"steps"`
}

// Funnel is a funnel or a funnel template, with its completions.
type Funnel struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	Discriminators []string `json:"discriminators"`
	// Parameters is empty unless the funnel is a template.
	Parameters []string     `json:"parameters,omitempty"`
	Steps      []FunnelStep `json:"steps"`
	// Completions is how many times each step has been completed. A template counts nothing itself.
	Completions []int64 `json:"completions"`
	// Instances are a template's instances, oldest first, each with its completions.
	Instances []FunnelInstance `json:"instances,omitempty"`
	CreatedAt time.Time        `json:"created_at"`
	// CreatedBy is the console user who created it, or 0 for a backend key.
	CreatedBy int64 `json:"created_by"`
}

// IsTemplate reports whether the funnel is a template, to be instantiated rather than read.
func (f *Funnel) IsTemplate() bool { return len(f.Parameters) > 0 }

// FunnelInstance is a funnel template with its parameters given values: a funnel of its own, read, streamed and
// named in tokens by its ID.
type FunnelInstance struct {
	// ID is "<template>.<digest of the values>".
	ID       string `json:"id"`
	Template string `json:"template"`
	// Arguments are the values of the template's parameters, in the parameters' order.
	Arguments []string `json:"arguments"`
	// Completions is set where instances are listed with their template.
	Completions []int64   `json:"completions,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// FunnelsService manages a project's funnels, funnel templates and their instances. Reach it as Client.Funnels.
type FunnelsService struct{ client *Client }

// List returns every funnel and template of the project, oldest first, with completions; templates with their
// instances.
func (s *FunnelsService) List(ctx context.Context) ([]Funnel, error) {
	var out []Funnel
	if _, err := s.client.call(ctx, http.MethodGet, s.client.projectURL("/funnels", nil), nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// Create defines a funnel, or with Parameters a template. A funnel cannot be changed afterwards, only deleted.
//
// ErrForbidden means the organization's plan allows no more funnels. ErrConflict means others were changing the
// organization at the same moment, and the call can be made again.
func (s *FunnelsService) Create(ctx context.Context, params FunnelParams) (*Funnel, error) {
	for i, step := range params.Steps {
		if step.Within < time.Second || step.Within > maxWindow || step.Within%time.Second != 0 {
			return nil, invalidError("step %d: Within is %v; it must be whole seconds, from 1s to 28 days", i+1, step.Within)
		}
		if len(step.Results) == 0 {
			return nil, invalidError("step %d names no aggregate", i+1)
		}
	}
	var out Funnel
	if _, err := s.client.call(ctx, http.MethodPost, s.client.projectURL("/funnels", nil), params, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes a funnel and discards its completions. With an instance's ID it deletes that instance alone;
// with a template's, the template and every instance of it.
func (s *FunnelsService) Delete(ctx context.Context, id string) error {
	if id == "" {
		return invalidError("name the funnel to delete")
	}
	_, err := s.client.call(ctx, http.MethodDelete, s.client.projectURL("/funnels/"+url.PathEscape(id), nil), nil, nil)
	return err
}

// Instantiate gives each of a template's parameters a value, by parameter name, which makes a funnel of its own
// with its own completions. The same template and values are always the same instance, so call this whenever the
// instance's ID is needed; created reports whether this call made it. Values are rendered as text the way Track
// renders properties.
func (s *FunnelsService) Instantiate(ctx context.Context, template string, values map[string]any) (instance *FunnelInstance, created bool, err error) {
	if template == "" {
		return nil, false, invalidError("name the template to instantiate")
	}
	body := struct {
		Values map[string]string `json:"values"`
	}{Values: make(map[string]string, len(values))}
	for name, value := range values {
		text, ok := formatScalar(value)
		if !ok {
			return nil, false, invalidError("parameter %q: a %T is not a value", name, value)
		}
		body.Values[name] = text
	}
	var out FunnelInstance
	target := s.client.projectURL("/funnels/"+url.PathEscape(template)+"/instances", nil)
	status, err := s.client.call(ctx, http.MethodPost, target, body, &out)
	if err != nil {
		return nil, false, err
	}
	return &out, status == http.StatusCreated, nil
}
