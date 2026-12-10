package main

import (
	"fmt"
	"os"

	"github.com/rpcpool/triton/internal/admission"
)

func loadAdmissionFile(path string) (admission.Config, error) {
	if path == "" {
		return admission.Config{}, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return admission.Config{}, fmt.Errorf("read --admission-file: %w", err)
	}
	config, err := admission.Parse(string(raw))
	if err != nil {
		return admission.Config{}, fmt.Errorf("parse --admission-file: %w", err)
	}
	if err := config.ConfigureCosign(); err != nil {
		return admission.Config{}, fmt.Errorf("configure --admission-file: %w", err)
	}
	return config, nil
}
