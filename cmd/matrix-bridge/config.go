// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package main

import (
	_ "embed"
	"errors"
	"fmt"
	"os"
	"strings"
	"text/template"

	"go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
)

// baseConfig is mautrix-go's own example config (MPL-2.0, its own file):
// every config file is upgraded against it, so a key left out of a config
// takes mautrix's default rather than a zero value.
//
//go:embed base-config.yaml
var baseConfig string

// exampleConfig is the whole example: the network section, then the base
// filled in with the bridge's name.
func exampleConfig(conn bridgev2.NetworkConnector) (string, error) {
	networkExample, _, _ := conn.GetConfig()
	var b strings.Builder
	b.WriteString("# Network-specific config options\nnetwork:\n")
	for _, line := range strings.Split(networkExample, "\n") {
		b.WriteString("    " + line + "\n")
	}
	b.WriteString("\n")
	tpl, err := template.New("base-config.yaml").Delims("$<<", ">>").Parse(baseConfig)
	if err != nil {
		return "", err
	}
	if err = tpl.Execute(&b, conn.GetName()); err != nil {
		return "", err
	}
	return b.String(), nil
}

func upgrader(conn bridgev2.NetworkConnector) (configupgrade.BaseUpgrader, any, error) {
	example, err := exampleConfig(conn)
	if err != nil {
		return nil, nil, err
	}
	_, networkData, networkUpgrader := conn.GetConfig()
	if networkUpgrader == nil {
		networkUpgrader = configupgrade.NoopUpgrader
	}
	network := &configupgrade.ProxyUpgrader{Target: networkUpgrader, Prefix: []string{"network"}}
	return configupgrade.MergeUpgraders(example, network, bridgeconfig.Upgrader), networkData, nil
}

// loadConfig reads the config file, merged over the example; save writes the
// merged result back (off with --no-update).
func loadConfig(conn bridgev2.NetworkConnector, path string, save bool) (*bridgeconfig.Config, error) {
	up, networkData, err := upgrader(conn)
	if err != nil {
		return nil, err
	}
	data, upgraded, err := configupgrade.Do(path, save, up)
	if err != nil && !upgraded {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	} else if err != nil {
		fmt.Fprintln(os.Stderr, "Could not save the updated config:", err)
	}
	var cfg bridgeconfig.Config
	if err = yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	if networkData != nil {
		if err = cfg.Network.Decode(networkData); err != nil {
			return nil, fmt.Errorf("parsing the network section: %w", err)
		}
	}
	cfg.Bridge.Backfill = cfg.Backfill
	return &cfg, nil
}

// validate refuses the example's placeholders, so a half-written config
// fails at start rather than half-working.
func validate(cfg *bridgeconfig.Config, conn bridgev2.NetworkConnector) error {
	const generated = "This value is generated when generating the registration"
	switch {
	case cfg.Homeserver.Address == "http://example.localhost:8008":
		return errors.New("homeserver.address is not set")
	case cfg.Homeserver.Domain == "example.com":
		return errors.New("homeserver.domain is not set")
	case !bridgeconfig.AllowedHomeserverSoftware[cfg.Homeserver.Software]:
		return errors.New("homeserver.software is not one of the known values (use `standard`)")
	case cfg.AppService.ASToken == generated || cfg.AppService.HSToken == generated:
		return errors.New("appservice tokens are not set: generate the registration (-g) or set them")
	case cfg.Database.URI == "postgres://user:password@host/database?sslmode=disable":
		return errors.New("database.uri is not set")
	case !cfg.Bridge.Permissions.IsConfigured():
		return errors.New("bridge.permissions is not set")
	case !strings.Contains(cfg.AppService.FormatUsername("1234567890"), "1234567890"):
		return errors.New("appservice.username_template has no {{.}} for the user ID")
	}
	if v, ok := conn.(bridgev2.ConfigValidatingNetwork); ok {
		return v.ValidateConfig()
	}
	return nil
}

// generateRegistration writes the appservice registration and puts its
// tokens into the config.
func generateRegistration(conn bridgev2.NetworkConnector, cfg *bridgeconfig.Config, configPath, registrationPath string) error {
	if cfg.Homeserver.Domain == "example.com" {
		return errors.New("homeserver.domain is not set")
	}
	reg := cfg.GenerateRegistration()
	if err := reg.Save(registrationPath); err != nil {
		return fmt.Errorf("saving the registration: %w", err)
	}
	up, _, err := upgrader(conn)
	if err != nil {
		return err
	}
	tokens := configupgrade.SimpleUpgrader(func(h configupgrade.Helper) {
		h.Set(configupgrade.Str, reg.AppToken, "appservice", "as_token")
		h.Set(configupgrade.Str, reg.ServerToken, "appservice", "hs_token")
	})
	if _, _, err = configupgrade.Do(configPath, true, up, tokens); err != nil {
		return fmt.Errorf("saving the tokens into the config: %w", err)
	}
	return nil
}
