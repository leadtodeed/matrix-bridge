// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

// matrix-bridge puts LeadToDeed's WhatsApp inbox (l2d/messages) into Matrix:
// one room per conversation on a number, replies sent as the tenant.
//
// The entry point is our own rather than mautrix-go's mxmain, which links a
// GPL-3.0 flag library; everything here uses the standard library's flag and
// mautrix's public bridge APIs, so the binary stays permissively licensed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	_ "github.com/lib/pq" // the only database driver: Postgres
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exzerolog"
	"go.mau.fi/util/progver"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/matrix"

	"github.com/leadtodeed/matrix-bridge/pkg/connector"
)

// Filled at build time with -ldflags "-X main.Tag=… -X main.Commit=… -X main.BuildTime=…".
var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

const (
	name        = "matrix-bridge"
	baseVersion = "1.0.0-rc.1"
	url         = "https://github.com/leadtodeed/matrix-bridge"
	// The proof of concept's databases belong to this owner; keep it.
	dbOwner = "megabridge/l2d-bridge"
)

func main() {
	var (
		configPath, registrationPath                   string
		genRegistration, genExample, noUpdate, showVer bool
	)
	flag.StringVar(&configPath, "c", "config.yaml", "the config file")
	flag.StringVar(&registrationPath, "r", "registration.yaml", "where -g writes the appservice registration")
	flag.BoolVar(&genRegistration, "g", false, "generate the appservice registration and its tokens, then exit")
	flag.BoolVar(&genExample, "e", false, "write the example config to -c (- for stdout), then exit")
	flag.BoolVar(&noUpdate, "n", false, "don't write the upgraded config back to -c")
	flag.BoolVar(&showVer, "v", false, "print the version and exit")
	// mxmain's long names, which deployments of mautrix bridges already pass.
	flag.StringVar(&configPath, "config", "config.yaml", "same as -c")
	flag.StringVar(&registrationPath, "registration", "registration.yaml", "same as -r")
	flag.BoolVar(&genRegistration, "generate-registration", false, "same as -g")
	flag.BoolVar(&genExample, "generate-example-config", false, "same as -e")
	flag.BoolVar(&noUpdate, "no-update", false, "same as -n")
	flag.BoolVar(&showVer, "version", false, "same as -v")
	flag.Parse()

	ver := progver.ProgramVersion{Name: name, URL: url, BaseVersion: baseVersion}.Init(Tag, Commit, BuildTime)
	mautrix.DefaultUserAgent = fmt.Sprintf("%s/%s %s", name, ver.FormattedVersion, mautrix.DefaultUserAgent)
	if showVer {
		fmt.Println(ver.VersionDescription)
		return
	}

	conn := &connector.Connector{Version: ver.FormattedVersion}
	if genExample {
		os.Exit(writeExample(conn, configPath))
	}
	cfg, err := loadConfig(conn, configPath, !noUpdate)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(10)
	}
	if genRegistration {
		if noUpdate {
			fmt.Fprintln(os.Stderr, "-n cannot go with -g: the tokens are written into the config")
			os.Exit(5)
		}
		if err = generateRegistration(conn, cfg, configPath, registrationPath); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(21)
		}
		fmt.Println("Registration written to", registrationPath)
		return
	}
	os.Exit(run(conn, cfg, ver))
}

func writeExample(conn *connector.Connector, path string) int {
	example, err := exampleConfig(conn)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if path == "-" {
		fmt.Print(example)
		return 0
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintln(os.Stderr, path, "already exists; remove it to write a new example")
		return 1
	}
	if err = os.WriteFile(path, []byte(example), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println("Example config written to", path)
	return 0
}

// run starts the bridge and blocks until SIGINT/SIGTERM or an internal stop,
// returning the exit code.
func run(conn *connector.Connector, cfg *bridgeconfig.Config, ver progver.ProgramVersion) int {
	log, err := cfg.Logging.Compile()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Logging config:", err)
		return 12
	}
	exzerolog.SetupDefaults(log)
	if err = validate(cfg, conn); err != nil {
		log.WithLevel(zerolog.FatalLevel).Err(err).Msg("Configuration error")
		return 11
	}
	log.Info().Str("version", ver.FormattedVersion).Time("built_at", ver.BuildTime).
		Str("go_version", runtime.Version()).Msg("Starting")

	db, err := dbutil.NewFromConfig(dbOwner, cfg.Database, dbutil.ZeroLogger(log.With().Str("db_section", "main").Logger()))
	if err != nil {
		log.WithLevel(zerolog.FatalLevel).Err(err).Msg("Database connection failed")
		return 14
	}

	stop := make(chan int, 1)
	mx := matrix.NewConnector(cfg)
	mx.OnWebsocketReplaced = func() {
		select {
		case stop <- 0:
		default:
		}
	}
	mx.BridgeStateVersion = map[string]string{
		"name": name, "commit": ver.Commit, "build_time": ver.BuildTime.Format(time.RFC3339),
		"go_version": runtime.Version(), "mautrix_version": mautrix.VersionWithCommit,
	}
	br := bridgev2.NewBridge("", db, *log, &cfg.Bridge, mx, conn, commands.NewProcessor)
	mx.AS.DoublePuppetValue = name
	br.Commands.(*commands.Processor).AddHandler(&commands.FullHandler{
		Func: func(ce *commands.Event) { ce.Reply(ver.MarkdownDescription()) },
		Name: "version",
		Help: commands.HelpMeta{Section: commands.HelpSectionGeneral, Description: "Get the bridge version."},
	})

	ctx := log.WithContext(context.Background())
	if err = br.StartConnectors(ctx); err != nil {
		var exit matrix.ExitError
		if errors.As(err, &exit) {
			exit.Exit()
		}
		log.WithLevel(zerolog.FatalLevel).Err(err).Msg("Bridge failed to start")
		return 15
	}
	if err = br.StartLogins(ctx); err != nil {
		log.WithLevel(zerolog.FatalLevel).Err(err).Msg("Logins failed to start")
		return 16
	}
	br.PostStart(ctx)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	code := 0
	select {
	case <-signals:
		log.Info().Msg("Stopping on signal")
	case code = <-stop:
		log.Info().Msg("Stopping")
	}
	br.StopWithTimeout(5 * time.Second)
	return code
}
