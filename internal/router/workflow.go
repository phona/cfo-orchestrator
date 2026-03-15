package router

import (
	"encoding/json"
	"fmt"
)

// Router maps workflow aliases and message types to Dify API keys.
type Router struct {
	keys map[string]string
}

// NewRouter parses the WORKFLOW_MAP JSON string into a Router.
// The JSON should be an object mapping alias/msg_type names to Dify API keys.
// Example: {"voice":"app-xxx","text":"app-yyy","default":"app-zzz"}
func NewRouter(workflowMapJSON string) (*Router, error) {
	keys := make(map[string]string)
	if err := json.Unmarshal([]byte(workflowMapJSON), &keys); err != nil {
		return nil, fmt.Errorf("router: parse WORKFLOW_MAP: %w", err)
	}
	return &Router{keys: keys}, nil
}

// SelectKey returns the Dify API key for the given alias and message type.
// Priority: alias > msgType > "default".
func (r *Router) SelectKey(alias, msgType string) (string, error) {
	if alias != "" {
		if key, ok := r.keys[alias]; ok {
			return key, nil
		}
	}
	if msgType != "" {
		if key, ok := r.keys[msgType]; ok {
			return key, nil
		}
	}
	if key, ok := r.keys["default"]; ok {
		return key, nil
	}
	return "", fmt.Errorf("router: no API key found for alias=%q msgType=%q", alias, msgType)
}
