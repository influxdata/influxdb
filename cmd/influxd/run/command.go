// Package run is the run (default) subcommand for the influxd command.
package run

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	fluxinit "github.com/influxdata/influxdb/flux/init"
	"github.com/influxdata/influxdb/logger"
	itoml "github.com/influxdata/influxdb/toml"
	"go.uber.org/zap"
)

const logo = `
 8888888           .d888 888                   8888888b.  888888b.
   888            d88P"  888                   888  "Y88b 888  "88b
   888            888    888                   888    888 888  .88P
   888   88888b.  888888 888 888  888 888  888 888    888 8888888K.
   888   888 "88b 888    888 888  888  Y8bd8P' 888    888 888  "Y88b
   888   888  888 888    888 888  888   X88K   888    888 888    888
   888   888  888 888    888 Y88b 888 .d8""8b. 888  .d88P 888   d88P
 8888888 888  888 888    888  "Y88888 888  888 8888888P"  8888888P"

`

// Command represents the command executed by "influxd run".
type Command struct {
	Version   string
	Branch    string
	Commit    string
	BuildTime string

	closing chan struct{}
	pidfile string
	Closed  chan struct{}

	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Logger *zap.Logger

	Server *Server

	// How to get environment variables. Normally set to os.Getenv, except for tests.
	Getenv func(string) string

	// How to list the full process environment. Normally set to os.Environ,
	// except for tests. Used by logEnvVarDiagnostics to detect env vars in the
	// configured namespace that were set but did not match any config field.
	Environ func() []string
}

// NewCommand return a new instance of Command.
func NewCommand() *Command {
	return &Command{
		closing: make(chan struct{}),
		Closed:  make(chan struct{}),
		Stdin:   os.Stdin,
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		Logger:  zap.NewNop(),
	}
}

// LoadConfig parses the command line flags, loads the config file, applies
// environment variable overrides, and validates the result. The returned
// appliedEnvVars slice lists the environment variable names that were applied
// during override processing; it is intended to be passed to logEnvVarDiagnostics
// once a logger has been configured.
func (cmd *Command) LoadConfig(args ...string) (options Options, config *Config, appliedEnvVars []string, err error) {
	fail := func(err error) (Options, *Config, []string, error) {
		return Options{}, nil, nil, err
	}

	// Parse the command line flags.
	options, err = cmd.ParseFlags(args...)
	if err != nil {
		return fail(fmt.Errorf("error parsing command line: %w", err))
	}

	configPath := options.GetConfigPath()
	config, err = cmd.ParseConfig(configPath)
	if err != nil {
		return fail(fmt.Errorf("error parsing config file (%q): %s", configPath, err))
	}

	// Apply any environment variables on top of the parsed config.
	appliedEnvVars, err = config.ApplyEnvOverrides(cmd.Getenv)
	if err != nil {
		return fail(fmt.Errorf("error applying env config: %v", err))
	}

	// Validate the configuration.
	if err := config.Validate(); err != nil {
		return fail(fmt.Errorf("%s. To generate a valid configuration file run `influxd config > influxdb.generated.conf`", err))
	}

	return options, config, appliedEnvVars, nil
}

// logEnvVarDiagnostics emits two informational log messages describing how
// environment variable overrides interacted with the loaded configuration:
//
//   - "applied env var overrides" lists the env vars that successfully overrode
//     a config field.
//   - "unmatched env vars in namespace" lists env vars in the EnvVarPrefix
//     namespace that were set but did not match any config field — typically
//     the result of typos, fields that have been removed in this version, or
//     fields whose types are not supported by env var overrides (such as map
//     fields).
//
// Both lists are emitted unconditionally (even when empty) so operators can
// confirm the diagnostic ran. The unmatched list is computed against
// cmd.Environ (falling back to os.Environ when unset) to mirror the
// cmd.Getenv hook used when applying overrides, so tests that inject a mock
// environment see consistent behavior for both lists.
func (cmd *Command) logEnvVarDiagnostics(log *zap.Logger, appliedEnvVars []string) {
	environ := cmd.Environ
	if environ == nil {
		environ = os.Environ
	}
	unmatched := itoml.UnmatchedEnvVars(environ(), EnvVarPrefix, appliedEnvVars)
	log.Info("applied env var overrides",
		zap.String("prefix", EnvVarPrefix),
		zap.Strings("vars", appliedEnvVars))
	if len(unmatched) == 0 {
		log.Info("no unmatched env vars in namespace")
	} else {
		log.Warn("unmatched env vars in namespace; may be misspelled, unsupported by env var overrides, or removed in this version",
			zap.String("prefix", EnvVarPrefix),
			zap.Strings("vars", unmatched))
	}
}

// logTLSWarnings logs [tls] settings that load but are insecure or have no effect.
func logTLSWarnings(log *zap.Logger, c *Config) {
	for _, warning := range c.TLS.Warnings() {
		log.Warn("TLS configuration warning", zap.String("section", "tls"), zap.String("warning", warning))
	}
}

// Run parses the config from args and runs the server.
func (cmd *Command) Run(args ...string) error {
	options, config, appliedEnvVars, err := cmd.LoadConfig(args...)
	if err != nil {
		return err
	}

	var logErr error
	if cmd.Logger, logErr = config.Logging.New(cmd.Stderr); logErr != nil {
		// assign the default logger
		cmd.Logger = logger.New(cmd.Stderr)
	}

	// Attempt to run pprof on :6060 before startup if debug pprof enabled.
	if config.HTTPD.DebugPprofEnabled {
		runtime.SetBlockProfileRate(int(1 * time.Second))
		runtime.SetMutexProfileFraction(1)
		go func() { http.ListenAndServe("localhost:6060", nil) }()
	}

	// Initialize the Flux built-ins if enabled.
	if config.HTTPD.FluxEnabled {
		fluxinit.Initialize()
	}

	// Print sweet InfluxDB logo.
	if !config.Logging.SuppressLogo && logger.IsTerminal(cmd.Stdout) {
		fmt.Fprint(cmd.Stdout, logo)
	}

	// Mark start-up in log.
	cmd.Logger.Info("InfluxDB starting",
		zap.String("version", cmd.Version),
		zap.String("branch", cmd.Branch),
		zap.String("commit", cmd.Commit))
	cmd.Logger.Info("Go runtime",
		zap.String("version", runtime.Version()),
		zap.Int("maxprocs", runtime.GOMAXPROCS(0)))

	// If there was an error on startup when creating the logger, output it now.
	if logErr != nil {
		cmd.Logger.Error("Unable to configure logger", zap.Error(logErr))
	} else {
		logger.New(cmd.Stderr).Info("configured logger", zap.String("format", config.Logging.Format), zap.String("level", config.Logging.Level.String()))
	}

	// Now that the logger is fully configured, log diagnostics about which
	// environment variable overrides were applied (and which were set but did
	// not match any config field).
	cmd.logEnvVarDiagnostics(cmd.Logger, appliedEnvVars)

	logTLSWarnings(cmd.Logger, config)

	// Write the PID file.
	if err := cmd.writePIDFile(options.PIDFile); err != nil {
		return fmt.Errorf("write pid file: %s", err)
	}
	cmd.pidfile = options.PIDFile

	if config.HTTPD.PprofEnabled {
		// Turn on block and mutex profiling.
		runtime.SetBlockProfileRate(int(1 * time.Second))
		runtime.SetMutexProfileFraction(1) // Collect every sample
	}

	// Create server from config and start it.
	buildInfo := &BuildInfo{
		Version: cmd.Version,
		Commit:  cmd.Commit,
		Branch:  cmd.Branch,
		Time:    cmd.BuildTime,
	}
	s, err := NewServer(config, buildInfo)
	if err != nil {
		return fmt.Errorf("create server: %s", err)
	}
	s.Logger = cmd.Logger
	s.CPUProfile = options.CPUProfile
	s.MemProfile = options.MemProfile

	sl := NewStartupProgressLogger(s.Logger)
	s.SetStartupMetrics(sl)

	if err := s.Open(); err != nil {
		return fmt.Errorf("open server: %s", err)
	}
	cmd.Server = s

	// Begin monitoring the server's error channel.
	go cmd.monitorServerErrors()

	return nil
}

// Close shuts down the server.
func (cmd *Command) Close() error {
	defer close(cmd.Closed)
	defer cmd.removePIDFile()
	close(cmd.closing)
	if cmd.Server != nil {
		return cmd.Server.Close()
	}
	return nil
}

// ReloadConfig reloads the configuration and applies select configuration values to the running server.
func (cmd *Command) ReloadConfig(args ...string) {
	log, logEnd := logger.NewOperation(cmd.Logger, "Reloading select configuration settings", "config_reload")
	defer logEnd()

	_, reloadedConfig, appliedEnvVars, err := cmd.LoadConfig(args...)
	if err != nil {
		log.Error("error reloading config", zap.Error(err))
		return
	}

	// Log env var diagnostics before ApplyReloadedConfig so operators can
	// see which env vars were applied even if the apply step fails. This is
	// useful for diagnosing apply failures caused by env var overrides.
	cmd.logEnvVarDiagnostics(log, appliedEnvVars)

	if err := cmd.Server.ApplyReloadedConfig(reloadedConfig, log); err != nil {
		log.Error("error applying reloaded config; some config values may have been applied", zap.Error(err))
	}
}

func (cmd *Command) monitorServerErrors() {
	logger := log.New(cmd.Stderr, "", log.LstdFlags)
	for {
		select {
		case err := <-cmd.Server.Err():
			logger.Println(err)
		case <-cmd.closing:
			return
		}
	}
}

func (cmd *Command) removePIDFile() {
	if cmd.pidfile != "" {
		if err := os.Remove(cmd.pidfile); err != nil {
			cmd.Logger.Error("Unable to remove pidfile", zap.Error(err))
		}
	}
}

// ParseFlags parses the command line flags from args and returns an options set.
func (cmd *Command) ParseFlags(args ...string) (Options, error) {
	var options Options
	fs := flag.NewFlagSet("", flag.ContinueOnError)
	fs.StringVar(&options.ConfigPath, "config", "", "")
	fs.StringVar(&options.PIDFile, "pidfile", "", "")
	// Ignore hostname option.
	_ = fs.String("hostname", "", "")
	fs.StringVar(&options.CPUProfile, "cpuprofile", "", "")
	fs.StringVar(&options.MemProfile, "memprofile", "", "")
	fs.Usage = func() { fmt.Fprintln(cmd.Stderr, usage) }
	if err := fs.Parse(args); err != nil {
		return Options{}, err
	}
	return options, nil
}

// writePIDFile writes the process ID to path.
func (cmd *Command) writePIDFile(path string) error {
	// Ignore if path is not set.
	if path == "" {
		return nil
	}

	// Ensure the required directory structure exists.
	if err := os.MkdirAll(filepath.Dir(path), 0777); err != nil {
		return fmt.Errorf("mkdir: %s", err)
	}

	// Retrieve the PID and write it.
	pid := strconv.Itoa(os.Getpid())
	if err := os.WriteFile(path, []byte(pid), 0666); err != nil {
		return fmt.Errorf("write file: %s", err)
	}

	return nil
}

// ParseConfig parses the config at path.
// It returns a demo configuration if path is blank.
func (cmd *Command) ParseConfig(path string) (*Config, error) {
	// Use demo configuration if no config path is specified.
	if path == "" {
		cmd.Logger.Info("No configuration provided, using default settings")
		return NewDemoConfig()
	}

	cmd.Logger.Info("Loading configuration file", zap.String("path", path))

	config := NewConfig()
	if err := config.FromTomlFile(path); err != nil {
		return nil, err
	}

	return config, nil
}

const usage = `Runs the InfluxDB server.

Usage: influxd run [flags]

    -config <path>
            Set the path to the configuration file.
            This defaults to the environment variable INFLUXDB_CONFIG_PATH,
            ~/.influxdb/influxdb.conf, or /etc/influxdb/influxdb.conf if a file
            is present at any of these locations.
            Disable the automatic loading of a configuration file using
            the null device (such as /dev/null).
    -pidfile <path>
            Write process ID to a file.
    -cpuprofile <path>
            Write CPU profiling information to a file.
    -memprofile <path>
            Write memory usage information to a file.`

// Options represents the command line options that can be parsed.
type Options struct {
	ConfigPath string
	PIDFile    string
	CPUProfile string
	MemProfile string
}

// GetConfigPath returns the config path from the options.
// It will return a path by searching in this order:
//  1. The CLI option in ConfigPath
//  2. The environment variable INFLUXDB_CONFIG_PATH
//  3. The first influxdb.conf file on the path:
//     - ~/.influxdb
//     - /etc/influxdb
func (opt *Options) GetConfigPath() string {
	if opt.ConfigPath != "" {
		if opt.ConfigPath == os.DevNull {
			return ""
		}
		return opt.ConfigPath
	} else if envVar := os.Getenv("INFLUXDB_CONFIG_PATH"); envVar != "" {
		return envVar
	}

	for _, path := range []string{
		os.ExpandEnv("${HOME}/.influxdb/influxdb.conf"),
		"/etc/influxdb/influxdb.conf",
	} {
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}
	return ""
}
