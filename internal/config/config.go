package config

import (
	"fmt"
	"os"
	"time"
)

// Config holds all configuration for the application.
type Config struct {
	Port            string
	DatabaseURL     string
	DifyBaseURL     string
	WorkflowMap     string
	ChatwootBaseURL   string
	ChatwootToken     string
	ChatwootAccountID string
	WechatBaseURL       string
	WechatToken         string
	DebounceWindow      time.Duration
	DataDir             string
	AlertConversationID string // Chatwoot conversation for agent health alerts (optional)
}

// Load reads configuration from environment variables.
func Load() (*Config, error) {
	dbURL, err := mustEnv("DATABASE_URL")
	if err != nil {
		return nil, err
	}

	workflowMap, err := mustEnv("WORKFLOW_MAP")
	if err != nil {
		return nil, err
	}

	chatwootBaseURL, err := mustEnv("CHATWOOT_BASE_URL")
	if err != nil {
		return nil, err
	}

	chatwootToken, err := mustEnv("CHATWOOT_TOKEN")
	if err != nil {
		return nil, err
	}

	debounceStr := getEnv("DEBOUNCE_WINDOW", "15s")
	debounce, err := time.ParseDuration(debounceStr)
	if err != nil {
		return nil, fmt.Errorf("invalid DEBOUNCE_WINDOW %q: %w", debounceStr, err)
	}

	return &Config{
		Port:            getEnv("PORT", "8080"),
		DatabaseURL:     dbURL,
		DifyBaseURL:     getEnv("DIFY_BASE_URL", "https://api.dify.ai/v1"),
		WorkflowMap:     workflowMap,
		ChatwootBaseURL:   chatwootBaseURL,
		ChatwootToken:     chatwootToken,
		ChatwootAccountID: getEnv("CHATWOOT_ACCOUNT_ID", "1"),
		WechatBaseURL:   os.Getenv("WECHAT_BASE_URL"),
		WechatToken:     os.Getenv("WECHAT_TOKEN"),
		DebounceWindow:  debounce,
		DataDir:             getEnv("DATA_DIR", "./data"),
		AlertConversationID: os.Getenv("ALERT_CONVERSATION_ID"),
	}, nil
}

func mustEnv(key string) (string, error) {
	val := os.Getenv(key)
	if val == "" {
		return "", fmt.Errorf("required environment variable %s is not set", key)
	}
	return val, nil
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
