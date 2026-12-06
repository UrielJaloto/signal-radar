package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

type tenantJournal struct {
	path string
}

func (j tenantJournal) recordTenants(tenants []*Tenant) error {
	encoded, err := json.Marshal(tenants)
	if err != nil {
		return fmt.Errorf("encoding tenant journal: %w", err)
	}
	if err := os.WriteFile(j.path, encoded, 0o600); err != nil {
		return fmt.Errorf("writing tenant journal: %w", err)
	}
	return nil
}

func (j tenantJournal) readLeftovers() ([]*Tenant, error) {
	encoded, err := os.ReadFile(j.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading tenant journal: %w", err)
	}
	var tenants []*Tenant
	if err := json.Unmarshal(encoded, &tenants); err != nil {
		return nil, fmt.Errorf("decoding tenant journal: %w", err)
	}
	return tenants, nil
}

func (j tenantJournal) clear() error {
	if err := os.Remove(j.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("clearing tenant journal: %w", err)
	}
	return nil
}
