package tlsconfig

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"

	"github.com/influxdata/influxdb/logger"
	"go.uber.org/zap"
)

const (
	// logCertContext is the key for log context with the certificate usages list.
	// Use literals instead of constants in tests to ensure no one changes
	// the constant unintentionally.
	logUsagesContext = "usages"

	// logCertContext is the key for log context with the certificate usage (singular).
	// Use literals instead of constants in tests to ensure no one changes
	// the constant unintentionally.
	logUsageContext = "usage"
)

var (
	// ErrConfigureDisabledManager is returned when an attempt is made to reconfigure
	// a disabled config manager.
	ErrConfigureDisabledManager = errors.New("cannot configure disabled TLS manager")

	// ErrClientListen is returned when attempt is made to have a client role manager
	// create a listener.
	ErrClientListen = errors.New("client TLS manager cannot Listen")

	// ErrNoRole indicates that a configuration manager or other object was not initialized
	// with a valid Role. It is generally due to a misuse of an internal API.
	ErrNoRole = errors.New("no role specified for TLS certificate")

	// ErrNoTLSConfig indicates that a TLS connection was attempted against a manager
	// that has no TLS configuration to serve it.
	ErrNoTLSConfig = errors.New("no TLS configuration available")

	// ErrCertificateNotClientAuth indicates a certificate a client would present does
	// not permit client authentication.
	ErrCertificateNotClientAuth = errors.New("TLS certificate does not permit client authentication")

	// ErrServerDial is returned when attempt is made to have a server role manager
	// dial a connection.
	ErrServerDial = errors.New("server TLS manager cannot Dial / DialWithDialer")
)

// Role is an enum that specifies how a config manager will be used.
type Role int

const (
	// InvalidRole is an invalid role. It is the zero value so IsValid can be used
	// to determine if a role was properly initialized.
	InvalidRole Role = iota

	// ServerOnlyRole specifies that a config manager is only for server use
	// through Listen.
	ServerOnlyRole

	// ClientOnlyRole specifies that a config manager is only for client use
	// through Dial.
	ClientOnlyRole

	// ServerAndClientRole specifies that a config manager is for use for both a
	// server (through Listen) and a client (through Dial).
	ServerAndClientRole
)

// IsValid returns true if r is valid. It can be used to determine if r
// was initialized properly.
func (r Role) IsValid() bool {
	return r != InvalidRole
}

// IsServerRole returns true if role specifies a server role.
func (r Role) IsServerRole() bool {
	return r == ServerOnlyRole || r == ServerAndClientRole
}

// IsClientRole returns true if role specifies a client role.
func (r Role) IsClientRole() bool {
	return r == ClientOnlyRole || r == ServerAndClientRole
}

// TLSConfigManager will manage a TLS configuration and make sure that only one instance of its tls.Config exists.
// Different TLSConfigManager objects will have different configurations, even if they are instantiated in exactly
// the same way.
type TLSConfigManager struct {
	// Fields above mu are not protected by mu and can only be set at construction time.

	// disabled indicates if this config manager is disabled. A disabled configuration manager has
	// TLS disabled and does not support reconfiguration. A disabled configuration manager
	// is mainly used by tests.
	disabled bool

	// role is the specified role for this config manager.
	role Role

	// usage is the descriptive usage for this config manager.
	usage string

	// logger is the logger used for logging status. It is always usable and
	// already carries the usage, so callers can log through it directly. It can
	// only be set at construction time using WithLogger.
	logger *zap.Logger

	// baseLogger is logger without the usage. Certificate loads log through it
	// so that they can carry the loader's usage, such as "httpd.server", as
	// released versions do, without a second usage key. It is always usable.
	baseLogger *zap.Logger

	// serverCertLoader is the cert loader for server certificates. It is only
	// created if role is a server role. It is only modified on instantiation and
	// does not require a mutex because it has its own internal locking.
	serverCertLoader *tlsCertLoader

	// clientCertLoader is the cert loader for client certificates. It is only
	// created if role is a client role. It is only modified on instantiation and
	// does not require a mutex because it has its own internal locking.
	clientCertLoader *tlsCertLoader

	// mu protects all fields below.
	mu sync.RWMutex

	// config is the currently configured tlsConfigManagerConfig.
	config *tlsConfigManagerConfig

	// tlsConfig is the tls.Config object returned when needed.
	tlsConfig *tls.Config

	// certs are the certificates tlsConfig presents.
	certs activeCertificates
}

// CAConfig configures a CA certificate pool: the PEM files to trust and whether
// to also include the host's system CA pool. It is used for both root CAs
// (verifying peer server certificates) and client CAs (verifying client
// certificates during client authentication).
//
// It is designed to be embedded in configuration structs as a *CAConfig so that
// "not configured" is distinguishable from "configured": a nil pointer leaves
// the base TLS config's pool in place (for root CAs, that means Go's implicit
// system roots), while a non-nil value is used exactly as given. In particular,
// a non-nil config with Paths but without IncludeSystem trusts only those
// paths, because IncludeSystem's zero value is the correct default once the
// user has configured a pool.
type CAConfig struct {
	// Paths are the PEM files whose certificates are added to the pool.
	Paths []string `toml:"paths"`

	// IncludeSystem includes the host's system CA pool in addition to Paths.
	IncludeSystem bool `toml:"include-system"`
}

// hasTrustAnchors reports whether the config would verify against any
// certificates. A config with no paths and no system pool trusts nothing and
// cannot verify a peer.
func (cc *CAConfig) hasTrustAnchors() bool {
	return len(cc.Paths) > 0 || cc.IncludeSystem
}

// customCAConfig returns an internal caConfig that builds a pool from cc.
func (cc *CAConfig) customCAConfig() caConfig {
	return caConfig{custom: true, includeSystem: cc.IncludeSystem, files: cc.Paths}
}

// caConfig is the internal, resolved CA configuration used to build a pool.
type caConfig struct {
	// custom indicates a certificate pool should be built. When false,
	// newCertPool returns nil so the base *tls.Config is left as-is.
	custom bool

	// includeSystem indicates if the system CA pool should be included.
	includeSystem bool

	// files lists paths to PEM files to include in the pool.
	files []string
}

// newCertPool returns a x509.CertPool for the configuration in c. If c is not a custom config, then
// nil is returned.
func (c *caConfig) newCertPool() (*x509.CertPool, error) {
	// Only create a CertPool for a custom CA config that has either a CA certificate list or
	// explicitly includes the system CA. A "custom CA" without any certificates
	// is almost certainly from default config values.
	if !c.custom {
		return nil, nil
	}

	// Create new CertPool, with system CA store if requested.
	var cp *x509.CertPool
	if c.includeSystem {
		var err error
		cp, err = x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("error getting system CA pool during newCertPool: %w", err)
		}
	} else {
		cp = x509.NewCertPool()
	}

	// Add PEM files to CA store.
	for _, fn := range c.files {
		pem, err := os.ReadFile(fn)
		if err != nil {
			return nil, fmt.Errorf("error reading file %q for CA store: %w", fn, err)
		}
		if ok := cp.AppendCertsFromPEM(pem); !ok {
			return nil, fmt.Errorf("error adding certificates from %q to CA store: no valid certificates found", fn)
		}
	}

	return cp, nil
}

// tlsConfigManagerConfig holds all options for a TLSConfigManager.
type tlsConfigManagerConfig struct {
	// monitor is the certificate monitor the cert loaders use.
	monitor *TLSCertMonitor

	// role is the Role for this config manager. All enum values are allowed.
	role Role

	// usage is the descriptive usage for this config manager.
	usage string

	// logger is the logger to use for this config manager and its cert loaders.
	logger *zap.Logger

	// useTLS indicates if TLS should be used. If not, the rest of the configuration is ignored.
	useTLS bool

	// baseConfig is the *tls.Config to use as the basis for the manager's *tls.Config.
	baseConfig *tls.Config

	// serverCertPath is the path to the server certificate. It is also used as fallback for
	// the client certificate.
	serverCertPath string

	// serverKeyPath is the path to the server private key. It is also used a fallback for
	// the client private key.
	serverKeyPath string

	// clientCertPath is the path to the client certificate. certPath is used as a
	// fallback if both clientCertPath and clientKeyPath are unset.
	clientCertPath string

	// clientKeyPath is the path to the client private key. keyPath is used as a fallback
	// if both clientCertPath and clientKeyPath are unset.
	clientKeyPath string

	// allowInsecure indicates if certificate checks should be ignored.
	allowInsecure bool

	// rootCA configures the CA pool used to verify peer certificates. A nil
	// value leaves the base config's roots (and Go's implicit system pool).
	rootCA *CAConfig

	// clientCA configures the CA pool used to verify client certificates during
	// client authentication. A nil value under client auth uses the system pool.
	clientCA *CAConfig

	// clientAuth indicates the type of ClientAuth required by a server. A nil
	// value means it was not configured and the base config's ClientAuth is
	// left in place; a non-nil value overrides it, even with the zero value
	// (tls.NoClientCert).
	clientAuth *tls.ClientAuthType

	// ignoreFilePermissions indicates if cert loaders should ignore file permissions.
	ignoreFilePermissions bool

	// ignoreSanityChecks indicates if failed certificate sanity checks should be
	// logged and overlooked instead of failing the load.
	ignoreSanityChecks bool
}

// clientCertificatePaths resolves the certificate the client will present. When
// no client certificate is configured the server pair is used instead, which
// usingFallback reports. Setting either client path suppresses the fallback.
func (c *tlsConfigManagerConfig) clientCertificatePaths() (certPath, keyPath string, usingFallback bool) {
	if c.clientCertPath == "" && c.clientKeyPath == "" {
		return c.serverCertPath, c.serverKeyPath, true
	}
	return c.clientCertPath, c.clientKeyPath, false
}

// verifiesClientCertificates reports whether the effective client
// authentication makes a server verify the certificates clients present, which
// is what makes the client extended key usage matter. Below
// tls.VerifyClientCertIfGiven the certificate is never verified, so its usages
// are never examined, even when one is demanded.
//
// The effective value is resolved the same way prepareConfigure applies it: the
// base config's setting, overridden by WithClientAuth when it was given.
func (c *tlsConfigManagerConfig) verifiesClientCertificates() bool {
	clientAuth := tls.NoClientCert
	if c.baseConfig != nil {
		clientAuth = c.baseConfig.ClientAuth
	}
	if c.clientAuth != nil {
		clientAuth = *c.clientAuth
	}
	return clientAuth >= tls.VerifyClientCertIfGiven
}

// TLSConfigManagerOpt is an option for use with NewTLSConfigManager and related constructors.
type TLSConfigManagerOpt func(*tlsConfigManagerConfig)

// WithUseTLS sets if the config manager should use TLS.
func WithUseTLS(useTLS bool) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.useTLS = useTLS
	}
}

// WithBaseConfig sets the config manager's base *tls.Config.
func WithBaseConfig(baseConfig *tls.Config) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.baseConfig = baseConfig
	}
}

// WithServerCertificate sets the config manager's server certificate and private
// key path. These will also be used as fallbacks for a client if no client
// certificate is configured.
func WithServerCertificate(certPath, keyPath string) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.serverCertPath = certPath
		cp.serverKeyPath = keyPath
	}
}

// WithClientCertificate sets the config manager's client certificate and private
// key path. If no client certificate is set, then the server certificate will
// be used as a fallback.
func WithClientCertificate(certPath, keyPath string) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.clientCertPath = certPath
		cp.clientKeyPath = keyPath
	}
}

// WithAllowInsecure sets if the config manager should allow insecure TLS.
func WithAllowInsecure(allowInsecure bool) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.allowInsecure = allowInsecure
	}
}

// WithRootCA configures the CA pool used to verify peer (server) certificates.
// A nil config leaves the base config's roots in place (Go's implicit system
// pool). A non-nil config is used as-is; one that trusts no certificates is an
// error at construction unless insecure connections are allowed.
func WithRootCA(cc *CAConfig) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.rootCA = cc
	}
}

// WithClientCA configures the CA pool used to verify client certificates during
// client authentication. A nil config leaves the base config's client pool in
// place; a non-nil config is validated and built into a pool whether or not
// client authentication is enabled via WithClientAuth, and one that trusts no
// certificates is an error at construction. The pool is only actually used to
// verify clients when client authentication is enabled.
func WithClientCA(cc *CAConfig) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.clientCA = cc
	}
}

// WithClientAuth specifies the type of TLS client authentication a server
// should perform. When used, it overrides the base config's ClientAuth with
// auth, even if auth is the zero value (tls.NoClientCert).
func WithClientAuth(auth tls.ClientAuthType) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		cp.clientAuth = &auth
	}
}

// WithClientAuthPtr specifies the type of TLS client authentication a server
// should perform, allowing "not configured" to be distinguished from an
// explicit value. When clientAuthPtr is nil the base config's ClientAuth is left
// in place; when it is non-nil the base config's ClientAuth is overridden with
// *clientAuthPtr, even if that is the zero value (tls.NoClientCert).
func WithClientAuthPtr(clientAuthPtr *tls.ClientAuthType) TLSConfigManagerOpt {
	return func(cp *tlsConfigManagerConfig) {
		if clientAuthPtr != nil {
			auth := *clientAuthPtr
			cp.clientAuth = &auth
		}
	}
}

// WithLogger assigns a logger for to use.
func WithLogger(logger *zap.Logger) TLSConfigManagerOpt {
	return func(cl *tlsConfigManagerConfig) {
		cl.logger = logger
	}
}

// WithIgnoreFilePermissions ignores file permissions when loading certificates.
func WithIgnoreFilePermissions(ignore bool) TLSConfigManagerOpt {
	return func(cl *tlsConfigManagerConfig) {
		cl.ignoreFilePermissions = ignore
	}
}

// WithIgnoreSanityChecks logs failed certificate sanity checks and loads the
// certificate anyway, instead of failing. It is an escape hatch for a
// certificate this package judges unusable but a deployment relies on. It does
// not relax the requirement that a server have a present, parseable
// certificate, which is a fault rather than a judgment.
func WithIgnoreSanityChecks(ignore bool) TLSConfigManagerOpt {
	return func(cl *tlsConfigManagerConfig) {
		cl.ignoreSanityChecks = ignore
	}
}

// WithUsage sets the config manager descriptive usage.
func WithUsage(usage string) TLSConfigManagerOpt {
	return func(c *tlsConfigManagerConfig) {
		c.usage = usage
	}
}

// withMonitor sets the TLSCertMonitor for a config manager to use. It can only
// be set at construction time. This is an internal function because the public
// constructors have it as a required positional parameter, which is then
// converted to a TLSConfigManagerOpt internally.
func withMonitor(monitor *TLSCertMonitor) TLSConfigManagerOpt {
	return func(cl *tlsConfigManagerConfig) {
		cl.monitor = monitor
	}
}

// withRole sets the role for this config manager. The role impacts what
// configurations are required and what operations are allowed.
func withRole(role Role) TLSConfigManagerOpt {
	return func(cl *tlsConfigManagerConfig) {
		cl.role = role
	}
}

// ErrCATrustsNothing is returned by resolveCA when a configured CA pool would
// trust no certificates. Callers wrap it with root/client context.
var ErrCATrustsNothing = errors.New("trusts no certificates: set paths or enable include-system")

// resolveCA resolves a user-facing *CAConfig into an internal pool config,
// shared by root and client CAs. A nil config leaves the base config's pool in
// place (for root CAs, that means Go's implicit system roots). A non-nil config
// is always validated and built into a pool, regardless of how (or whether) the
// pool will be used, so a misconfigured CA is reported at construction; one that
// trusts no certificates returns errCATrustsNothing for the caller to wrap with
// the appropriate root/client context.
func resolveCA(cc *CAConfig) (caConfig, error) {
	if cc == nil {
		return caConfig{}, nil // leave the base config's pool
	}
	if !cc.hasTrustAnchors() {
		return caConfig{}, ErrCATrustsNothing
	}
	return cc.customCAConfig(), nil
}

// newTLSConfigManager returns a TLSConfigManager configured by opts.
func newTLSConfigManager(opts ...TLSConfigManagerOpt) (*TLSConfigManager, error) {
	c := tlsConfigManagerConfig{}
	for _, o := range opts {
		o(&c)
	}

	// Check for configuration errors.
	if !c.role.IsValid() {
		return nil, fmt.Errorf("newTLSConfigManager: %w", ErrNoRole)
	}
	if c.monitor == nil {
		return nil, fmt.Errorf("newTLSConfigManager: %w", ErrNoCertificateMonitor)
	}

	// Create certificate loaders.
	var serverCertLoader *tlsCertLoader
	if c.role.IsServerRole() {
		cl, err := newTLSCertLoader(c.monitor, c.usage+".server")
		if err != nil {
			return nil, fmt.Errorf("error creating server TLS certificate loader: %w", err)
		}
		serverCertLoader = cl
	}

	var clientCertLoader *tlsCertLoader
	if c.role.IsClientRole() {
		cl, err := newTLSCertLoader(c.monitor, c.usage+".client")
		if err != nil {
			return nil, fmt.Errorf("error creating client TLS certificate loader: %w", err)
		}
		clientCertLoader = cl
	}

	cm := &TLSConfigManager{
		role:             c.role,
		usage:            c.usage,
		serverCertLoader: serverCertLoader,
		clientCertLoader: clientCertLoader,
	}

	// Set the logger even when none was configured, so that everything below has
	// a usable one.
	cm.setLogger(c.logger)

	if apply, err := cm.prepareConfigure(&c); err != nil {
		return nil, fmt.Errorf("error configuring new TLSConfigManager: %w", err)
	} else if err := apply(); err != nil {
		return nil, fmt.Errorf("error applying configuration to a new TLSConfigManager: %w", err)
	}

	return cm, nil
}

// setLogger sets the current logger and adds context to it.
func (cm *TLSConfigManager) setLogger(logger *zap.Logger) {
	if logger == nil {
		logger = zap.NewNop()
	}
	cm.baseLogger = logger

	// Add usage to logger.
	cm.logger = logger.With(zap.String(logUsageContext, cm.usage))
}

// prepareCertLoad prepares a load of the certificate at certPath and keyPath
// into cl, as configured by c, and judges it with check. It returns what
// cl.prepareLoad does.
//
// All logging for a certificate load is done here, since only the manager
// knows whether a certificate is accepted. A certificate that fails to load or
// fails check is logged as rejected, naming the certificate that remains
// active. Success is not logged until the returned function makes the
// certificate active. Until then the certificate may still be abandoned, for
// instance because the other certificate in the configuration was rejected,
// and a success message followed by a failure would read as though the
// certificate were in use.
//
// The logged operation covers only the preparation, and always ends before
// prepareCertLoad returns. It cannot extend to the returned function, which
// callers such as a configuration reload may never call.
func (cm *TLSConfigManager) prepareCertLoad(c *tlsConfigManagerConfig, cl *tlsCertLoader, certPath, keyPath string,
	check func(*tlsConfigManagerConfig, LoadedCertificate) error) (func() error, LoadedCertificate, error) {
	log, logEnd := logger.NewOperation(cm.baseLogger, "Preparing to load TLS certificate", "tls_load_cert",
		zap.String(logCertContext, certPath), zap.String(logKeyContext, keyPath), zap.String(logUsageContext, cl.Usage()))
	defer logEnd()

	logLoadError := func(err error) {
		activeCert := cl.LoadedCertificate()
		if !activeCert.IsEmpty() {
			// The leaf should be good, but you can't be too careful with TLS certificates.
			log.Error("Error loading TLS certificate, continuing to use previously loaded certificate",
				zap.Error(err),
				zap.String("failedCert", certPath), zap.String("failedKey", keyPath),
				zap.String("activeCert", activeCert.CertificatePath), zap.String("activeKey", activeCert.KeyPath),
				zap.String("activeCertSerial", activeCert.Serial()))
		} else {
			log.Error("Error loading TLS certificate, no previously loaded TLS certificate is available",
				zap.Error(err),
				zap.String("failedCert", certPath), zap.String("failedKey", keyPath))
		}
	}

	apply, loadedCert, err := cl.prepareLoad(certPath, keyPath, c.ignoreFilePermissions)
	if err == nil {
		err = check(c, loadedCert)
	}
	if err != nil {
		logLoadError(err)
		return nil, LoadedCertificate{}, err
	}

	return func() error {
		if err := apply(); err != nil {
			logLoadError(err)
			return err
		}
		// The preparation has ended by now. log carries its trace ID, tying
		// this message to the preparation it completes.
		loadedCert.AddLogContext(log).Info("Successfully loaded TLS certificate")
		return nil
	}, loadedCert, nil
}

// checkServerCertificate sanity checks loadedCert, the certificate the server
// will present, returning an error if the load should fail. A certificate a
// server cannot present, or that every client will refuse, is caught here
// rather than at the first handshake, where it would surface per-connection as
// an error naming neither the certificate nor the reason.
//
// An error is downgraded to a warning when sanity checks are being ignored,
// except for an empty certificate or a leaf that will not parse: those are
// faults rather than judgments, and a server using TLS always needs a usable
// certificate.
func (cm *TLSConfigManager) checkServerCertificate(c *tlsConfigManagerConfig, loadedCert LoadedCertificate) error {
	if loadedCert.IsEmpty() {
		return fmt.Errorf("cannot use an empty certificate for a server: %w", ErrCertificateEmpty)
	}

	leaf, err := loadedCert.GetLeaf()
	if err != nil {
		return err
	}

	// Everything below is a sanity check: the certificate is real, but this
	// package judges a server unable to use it. Collect them all so one load
	// reports every problem rather than only the first.
	var sanityErrs []error

	if !leaf.SupportsServerAuth() {
		sanityErrs = append(sanityErrs, fmt.Errorf(
			"cannot use a certificate that does not permit server authentication for a server: %w",
			ErrCertificateNotServerAuth))
	}

	if len(sanityErrs) == 0 {
		return nil
	}
	sanityErr := errors.Join(sanityErrs...)

	if c.ignoreSanityChecks {
		cm.logger.Warn("TLS certificate failed sanity checks, loading it anyway because sanity checks are being ignored",
			zap.String(logCertContext, loadedCert.CertificatePath),
			zap.String(logKeyContext, loadedCert.KeyPath),
			zap.Error(sanityErr))
		return nil
	}

	return sanityErr
}

// checkClientCertificate sanity checks clientCert, the certificate the client
// will present for client authentication, returning an error if the load should
// fail.
//
// The checks live here rather than in the cert loader because they need what
// only the manager knows: whether the certificate is the client's own or
// borrowed from the server, and how client certificates are authenticated.
//
// How firmly a failure is treated depends on what the certificate is and how it
// will be used:
//
//   - A certificate configured with WithClientCertificate exists to be presented
//     by the client, so failing a check is an error.
//   - A client that has fallen back to the server's certificate is a different
//     matter. Server certificates that do not name client authentication are
//     common, and such a deployment works today wherever no peer verifies the
//     certificates clients present. Failing it there would break working
//     configurations, so it is only ever a warning.
//   - Once client certificates are verified, a borrowed certificate is going to
//     be rejected, so failing a check is an error again.
//
// The client authentication setting describes how this manager's server treats
// incoming clients, and is read here as a statement about the deployment: a
// cluster that verifies the clients it accepts is taken to be one whose peers
// will verify this client in turn.
//
// An error is downgraded to a warning when sanity checks are being ignored.
func (cm *TLSConfigManager) checkClientCertificate(c *tlsConfigManagerConfig, clientCert LoadedCertificate) error {
	_, _, usingFallback := c.clientCertificatePaths()

	// Both of these only mean something for a manager that is also a server: a
	// client-only manager has no server whose certificate it could have
	// borrowed, and no client authentication setting of its own to read the
	// deployment from. For it, a client certificate is simply a client
	// certificate.
	peersVerify := cm.role.IsServerRole() && c.verifiesClientCertificates()
	borrowedFromServer := cm.role.IsServerRole() && usingFallback

	var (
		// sanityErrs are failures that matter however the certificate is used.
		sanityErrs []error

		// verifiedOnlyErrs are failures that only matter once a peer verifies
		// the certificates clients present. They are kept apart from sanityErrs
		// so that excusing a borrowed certificate excuses only the checks that
		// depend on that verification, and not every other check with them.
		verifiedOnlyErrs []error
	)

	if clientCert.IsEmpty() {
		// Presenting no client certificate is a valid configuration, until a
		// peer demands one and checks it.
		if !peersVerify {
			return nil
		}
		sanityErrs = append(sanityErrs, fmt.Errorf(
			"no client certificate is configured, but client certificates are verified: %w",
			ErrCertificateEmpty))
	} else {
		// A leaf that will not parse is a fault rather than a judgment, so it
		// fails the load even when sanity checks are ignored.
		leaf, err := clientCert.GetLeaf()
		if err != nil {
			return err
		}

		// A peer only examines the extended key usage when it verifies the
		// certificate, so this failure is moot until one does.
		if !leaf.SupportsClientAuth() {
			verifiedOnlyErrs = append(verifiedOnlyErrs, fmt.Errorf(
				"certificate presented for client authentication does not permit it: %w",
				ErrCertificateNotClientAuth))
		}
	}

	log := cm.logger.With(
		zap.String(logCertContext, clientCert.CertificatePath),
		zap.String(logKeyContext, clientCert.KeyPath))

	// A borrowed server certificate that no peer will verify keeps working, and
	// failing it would break configurations that predate these checks. Only the
	// checks that hinge on that verification are excused.
	if borrowedFromServer && !peersVerify {
		if len(verifiedOnlyErrs) > 0 {
			log.Warn("Server TLS certificate is also being used as the client certificate and failed client sanity checks; "+
				"this is only a problem against a peer that verifies client certificates",
				zap.Error(errors.Join(verifiedOnlyErrs...)))
		}
	} else {
		sanityErrs = append(sanityErrs, verifiedOnlyErrs...)
	}

	if len(sanityErrs) == 0 {
		return nil
	}
	sanityErr := errors.Join(sanityErrs...)

	if c.ignoreSanityChecks {
		log.Warn("TLS certificate failed sanity checks, loading it anyway because sanity checks are being ignored",
			zap.Error(sanityErr))
		return nil
	}

	return sanityErr
}

// prepareConfigure changes the configuration of cm based on
func (cm *TLSConfigManager) prepareConfigure(c *tlsConfigManagerConfig) (func() error, error) {
	// Create and setup base tls.Config
	var tlsConfig *tls.Config

	if cm.disabled {
		return nil, ErrConfigureDisabledManager
	}
	if !c.useTLS {
		return func() error {
			// Stop serving TLS before discarding the certificates.
			cm.setActiveConfig(c, nil, activeCertificates{})

			if cm.clientCertLoader != nil {
				cm.clientCertLoader.Clear()
			}
			if cm.serverCertLoader != nil {
				cm.serverCertLoader.Clear()
			}

			return nil
		}, nil
	}

	// Create / clone TLS configuration as necessary.
	tlsConfig = c.baseConfig.Clone() // nil configs are clonable.
	if tlsConfig == nil {
		tlsConfig = new(tls.Config)
	}

	// Modify configuration.
	tlsConfig.InsecureSkipVerify = c.allowInsecure

	// Override ClientAuth only when it was explicitly configured; otherwise
	// leave the base config's value in place.
	if c.clientAuth != nil {
		tlsConfig.ClientAuth = *c.clientAuth
	}

	// Resolve the user-facing *CAConfig values into internal pool configs,
	// applying the not-configured defaults and rejecting configurations
	// that trust no certificates. See CAConfig for the nil/non-nil semantics.
	rootCAConfig, err := resolveCA(c.rootCA)
	if err != nil {
		return nil, fmt.Errorf("%s: root CA configuration %w", cm.usage, err)
	}
	clientCAConfig, err := resolveCA(c.clientCA)
	if err != nil {
		return nil, fmt.Errorf("%s: client CA configuration %w", cm.usage, err)
	}

	// Setup CA pools.
	setupPool := func(pool **x509.CertPool, c caConfig) error {
		if p, err := c.newCertPool(); err != nil {
			return err
		} else if p != nil {
			// Don't overwrite an existing pool from baseConfig with a nil pool.
			*pool = p
		}
		return nil
	}

	if err := setupPool(&tlsConfig.RootCAs, rootCAConfig); err != nil {
		return nil, fmt.Errorf("%s: error creating root CA pool: %w", cm.usage, err)
	}
	if err := setupPool(&tlsConfig.ClientCAs, clientCAConfig); err != nil {
		return nil, fmt.Errorf("%s: error creating client CA pool: %w", cm.usage, err)
	}

	// Prepare certificate load for server certificate loader.
	var applyServerCert func() error
	var serverCert LoadedCertificate
	if cm.serverCertLoader != nil {
		if apply, cert, err := cm.prepareCertLoad(c, cm.serverCertLoader, c.serverCertPath, c.serverKeyPath, cm.checkServerCertificate); err != nil {
			return nil, fmt.Errorf("%s: error configuring server cert loader: %w", cm.usage, err)
		} else {
			applyServerCert = apply
			serverCert = cert
		}
	}

	// Prepare certificate load for client certificate loader.
	var applyClientCert func() error
	var clientCert LoadedCertificate
	if cm.clientCertLoader != nil {
		// When no client certificate is configured, the server's is used.
		certPath, keyPath, _ := c.clientCertificatePaths()
		if apply, cert, err := cm.prepareCertLoad(c, cm.clientCertLoader, certPath, keyPath, cm.checkClientCertificate); err != nil {
			return nil, fmt.Errorf("%s: error configuring client cert loader: %w", cm.usage, err)
		} else {
			applyClientCert = apply
			clientCert = cert
		}
	}

	// tlsConfig carries the prepared certificates themselves rather than
	// callbacks that read the loaders. The loaders are updated one at a time by
	// the apply function, before tlsConfig is made active, so reading them could
	// pair a reloaded certificate with the previous tlsConfig, or a reloaded
	// server certificate with a client certificate not yet reloaded.
	if cm.serverCertLoader != nil {
		// checkServerCertificate has refused an empty certificate.
		tlsConfig.GetCertificate = makeGetCertificate(serverCert.Certificate)
	}
	if cm.clientCertLoader != nil && !clientCert.IsEmpty() {
		// An empty client certificate leaves the base config's callback, if
		// any, in place.
		tlsConfig.GetClientCertificate = makeGetClientCertificate(clientCert.Certificate)
	}

	return func() error {
		if applyServerCert != nil {
			if err := applyServerCert(); err != nil {
				return fmt.Errorf("%s: error applying server certificate: %w", cm.usage, err)
			}
		}

		if applyClientCert != nil {
			if err := applyClientCert(); err != nil {
				return fmt.Errorf("%s: error applying client certificate: %w", cm.usage, err)
			}
		}

		cm.setActiveConfig(c, tlsConfig, activeCertificates{
			server: serverCert,
			client: clientCert,
		})

		return nil
	}, nil

}

// setActiveConfig makes c, tlsConfig, and the certificates tlsConfig presents
// the active configuration of cm. A nil tlsConfig means TLS is not used. It
// logs when a reconfiguration turns TLS on or off. Turning TLS off is logged
// as a warning, since a configuration mistake that does it would otherwise go
// unnoticed.
func (cm *TLSConfigManager) setActiveConfig(c *tlsConfigManagerConfig, tlsConfig *tls.Config, certs activeCertificates) {
	cm.mu.Lock()
	// The first configuration comes from the constructor and is not a change.
	initial := cm.config == nil
	wasTLS := cm.tlsConfig != nil
	cm.config = c
	cm.tlsConfig = tlsConfig
	cm.certs = certs
	cm.mu.Unlock()

	if nowTLS := tlsConfig != nil; !initial && nowTLS != wasTLS {
		if nowTLS {
			cm.logger.Info("TLS enabled")
		} else {
			cm.logger.Warn("TLS disabled, new connections will not use TLS. This can be ignored if disabling TLS was intended.")
		}
	}
}

// makeGetCertificate returns a tls.Config.GetCertificate callback that always
// presents cert. A callback is used rather than tls.Config.Certificates because
// a client/server manager also presents a client certificate, and Certificates
// would put both in one slice.
func makeGetCertificate(cert *tls.Certificate) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		// No ClientHelloInfo.SupportsCertificate check, unlike
		// makeGetClientCertificate. A server has exactly one certificate and no
		// alternative to fall back to, so if the client cannot use it the
		// handshake fails anyway, with a proper alert, during cipher suite or
		// signature algorithm selection. Go itself skips the check when
		// Certificates holds a single certificate.
		return cert, nil
	}
}

// makeGetClientCertificate returns a tls.Config.GetClientCertificate callback
// that presents cert whenever the server will accept it.
func makeGetClientCertificate(cert *tls.Certificate) func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
		// The GetClientCertificate contract requires a non-nil certificate,
		// even alongside an error.
		if cri == nil {
			return new(tls.Certificate), fmt.Errorf("tls client: %w", ErrCertificateRequestInfoNil)
		}
		if cert == nil {
			return new(tls.Certificate), fmt.Errorf("tls client: %w", ErrCertificateNil)
		}

		// Will our certificate be accepted by server?
		if err := cri.SupportsCertificate(cert); err == nil {
			return cert, nil
		}

		// We don't have a certificate that would be accepted by the server. Don't return an error.
		// This replicates Go's behavior when tls.Config.Certificates is used instead of GetClientCertificate
		// and gives a better error on both the client and server side.
		return new(tls.Certificate), nil
	}
}

// NewServerTLSConfigManager returns a TLSConfigManager for a given set options for server-only
// use.
//
// Previously, many options were required parameters to this function. They are still
// required, but given using With*() parameters. This has the advantage of allowing
// a single function to convert a TOML configuration to a slice of With* parameters for
// both construction and reconfiguration. It does make missing an option a run-time
// error instead of a compile-time error.
//
// If WithUseTLS(true) is given, then WithServerCertificate must also be given.
//
// All options given as direct positional parameters are required and cannot be changed
// after construction.
//
// The returned TLSConfigManager can be used for server operations (e.g. Listen), but not for client operations (e.g. Dial).
func NewServerTLSConfigManager(monitor *TLSCertMonitor, opts ...TLSConfigManagerOpt) (*TLSConfigManager, error) {
	// Values from explicit parameters should override values set in opts.
	opts = append(opts, withMonitor(monitor), withRole(ServerOnlyRole))
	return newTLSConfigManager(opts...)
}

// NewClientTLSConfigManager creates a TLSConfigManager that can only be used for clients.
// See NewTLSConfigManager for further information on options.
func NewClientTLSConfigManager(monitor *TLSCertMonitor, opts ...TLSConfigManagerOpt) (*TLSConfigManager, error) {
	opts = append(opts, withMonitor(monitor), withRole(ClientOnlyRole))
	return newTLSConfigManager(opts...)
}

// NewClientServerTLSConfigManager creates a config manager that can be used for both
// client and server operations. See NewServerTLSConfig for further information on options.
func NewClientServerTLSConfigManager(monitor *TLSCertMonitor, opts ...TLSConfigManagerOpt) (*TLSConfigManager, error) {
	opts = append(opts, withMonitor(monitor), withRole(ServerAndClientRole))
	return newTLSConfigManager(opts...)
}

// NewDisabledTLSConfigManager creates a TLSConfigManager that has TLS disabled. A disabled
// config manager cannot be reconfigured to enable TLS later. It is primarily useful for tests
// that do not require TLS.
func NewDisabledTLSConfigManager() *TLSConfigManager {
	cm := &TLSConfigManager{
		disabled: true,

		// role is set to ServerAndClientRole because a disabled TLSConfigManager should
		// still be able to do plaintext dials and listens.
		role: ServerAndClientRole,
	}

	// A disabled manager has nothing to say today, but every manager is built
	// with a usable logger so that anything logging through one does not have to
	// ask whether it exists.
	cm.setLogger(nil)

	return cm
}

// TLSConfig returns a tls.Config for use with dial and listen functions. When TLS is disabled the return is nil.
// The returned tls.Config is a clone and does not need to be cloned again.
//
// The returned tls.Config is a point-in-time snapshot. Its certificates are the
// ones loaded when TLSConfig was called; later certificate reloads and
// reconfigurations do not reach it. Fetch a new one for each connection rather
// than holding onto it.
func (cm *TLSConfigManager) TLSConfig() *tls.Config {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	// Clone returns nil for a nil tlsConfig
	return cm.tlsConfig.Clone()
}

// UseTLS returns true if this TLSConfigManager is configured to use TLS. It is a convenience wrapper
// around TLSConfig.
func (cm *TLSConfigManager) UseTLS() bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	// Don't use TLSConfig() to avoid cloning a tlsConfig only to throw it away.
	return cm.tlsConfig != nil
}

// configuredConn wraps a net.Conn object and the tls.Config object to use
// for the server TLS handshake. This allows capturing the tls.Config at
// connection time, then referring to it again during the handshake. Without this,
// a race condition could occur if the TLS configuration is reloaded between the
// initial TCP connection and the TLS handshake.
type configuredConn struct {
	net.Conn

	// tlsConfig is the TLS configuration that the TLS handshake should use.
	tlsConfig *tls.Config
}

// newConfiguredConn constructs a configuredConn for a given net.Conn and
// the tls.Config for the handshake.
func newConfiguredConn(conn net.Conn, tlsConfig *tls.Config) *configuredConn {
	return &configuredConn{
		Conn:      conn,
		tlsConfig: tlsConfig,
	}
}

// managedListener wraps a plain net.Listener and determines if an incoming
// connection should use TLS and the tls.Config to use when the connection
// is made.
type managedListener struct {
	net.Listener

	// manager is the config manager to retrieve TLS configurations from.
	manager *TLSConfigManager

	// listenerTLSConfig provides a common tls.Config for all incoming connections
	// on this listener so that session resumption works properly.
	listenerTLSConfig *tls.Config
}

// newManagedListener creates a new managedListener wrapping l and using manager
// to provide TLS configurations.
func newManagedListener(l net.Listener, manager *TLSConfigManager) *managedListener {
	return &managedListener{
		Listener: l,
		manager:  manager,
		listenerTLSConfig: &tls.Config{
			GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				var tlsConfig *tls.Config

				// The net.Conn attached to hello should be the configuredConn created
				// at TCP connection time. Attempt to get its tls.Config.
				if cc, ok := hello.Conn.(*configuredConn); ok {
					tlsConfig = cc.tlsConfig
				} else {
					// It's impossible to get here if Accept is implemented properly.
					// Use the manager's current config as a fallback.
					manager.logger.Warn("GetConfigForClient: Connection is not configured. Defaulting to current TLS configuration.",
						zap.String("localAddr", hello.Conn.LocalAddr().String()),
						zap.String("remoteAddr", hello.Conn.RemoteAddr().String()))
					tlsConfig = manager.TLSConfig()
				}
				if tlsConfig == nil {
					return nil, fmt.Errorf("%s: server TLS handshake: %w", manager.usage, ErrNoTLSConfig)
				}

				return tlsConfig, nil
			},
		},
	}
}

// Accept handles incoming connections on ml and determines if they should use TLS.
// If TLS is enabled, the currently active TLS configuration is bound to the new
// connection for use during the TLS handshake. This avoids race conditions when
// the TLSConfigManager is reconfigured between Accept and the TLS handshake.
func (ml *managedListener) Accept() (net.Conn, error) {
	conn, err := ml.Listener.Accept()
	if err != nil {
		return conn, err
	}
	if tlsConfig := ml.manager.TLSConfig(); tlsConfig != nil {
		// We can't clone listenerTLSConfig and stick tlsConfig in its GetConfigForClient
		// method because that will cause session resumption to break because it's not
		// a common tls.Config across connections. We must use a configuredConn to
		// bundle the connection with its TLS config.
		return tls.Server(newConfiguredConn(conn, tlsConfig), ml.listenerTLSConfig), nil
	}
	return conn, nil
}

// Return a net.Listener for network and address based on current configuration.
//
// The listener resolves its configuration on each connection when it is
// accepted, including whether the connection uses TLS at all. A manager
// reconfigured through PrepareReconfigure takes effect on the next accepted
// connection without the listener being rebound. Connections that are already
// accepted keep the mode and TLS configuration they were accepted with.
func (cm *TLSConfigManager) Listen(network, address string) (net.Listener, error) {
	if !cm.role.IsServerRole() {
		return nil, fmt.Errorf("%s: %w", cm.usage, ErrClientListen)
	}

	l, err := net.Listen(network, address)
	if err != nil {
		return nil, err
	}
	return newManagedListener(l, cm), nil
}

// Dial a remote for network and addressing using the current configuration.
func (cm *TLSConfigManager) Dial(network, address string) (net.Conn, error) {
	if !cm.role.IsClientRole() {
		return nil, fmt.Errorf("%s: %w", cm.usage, ErrServerDial)
	}

	if tlsConfig := cm.TLSConfig(); tlsConfig != nil {
		return tls.Dial(network, address, tlsConfig)
	} else {
		return net.Dial(network, address)
	}
}

// DialContext dials a remote for network and address using the current
// configuration, honoring ctx for cancellation.
//
// The configuration is resolved on each call, so a manager reconfigured through
// PrepareReconfigure takes effect on the next connection without the caller
// rebuilding anything. This makes it suitable for an http.Transport's
// DialTLSContext, where a *tls.Config handed over once would otherwise freeze
// the settings in place.
//
// No dial timeout is imposed: ctx is the only bound, matching Dial. Callers that
// need one should pass a ctx carrying it. Note that an http.Client.Timeout is
// delivered as a cancellation of ctx rather than as a ctx deadline, and is
// honored either way.
func (cm *TLSConfigManager) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if !cm.role.IsClientRole() {
		return nil, fmt.Errorf("%s: %w", cm.usage, ErrServerDial)
	}

	if tlsConfig := cm.TLSConfig(); tlsConfig != nil {
		// tls.Dialer fills in ServerName from address when the config does not
		// set one, so peer verification still works.
		dialer := &tls.Dialer{NetDialer: new(net.Dialer), Config: tlsConfig}
		return dialer.DialContext(ctx, network, address)
	} else {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
}

// Dial a remote for network and addressing using the given dialer and current configuration.
func (cm *TLSConfigManager) DialWithDialer(dialer *net.Dialer, network, address string) (net.Conn, error) {
	if !cm.role.IsClientRole() {
		return nil, fmt.Errorf("%s: %w", cm.usage, ErrServerDial)
	}

	if tlsConfig := cm.TLSConfig(); tlsConfig != nil {
		return tls.DialWithDialer(dialer, network, address, tlsConfig)
	} else {
		return dialer.Dial(network, address)
	}
}

// copyCurrentConfig creates a copy of the current configuration.
func (cm *TLSConfigManager) copyCurrentConfig() *tlsConfigManagerConfig {
	// A shallow copy is sufficient because the options all overwrite fields
	// instead modifying a field in-place.
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	c := &tlsConfigManagerConfig{}
	*c = *cm.config
	return c
}

// PrepareReconfigure creates an apply function for a new configuration of the configuration manager.
func (cm *TLSConfigManager) PrepareReconfigure(opts ...TLSConfigManagerOpt) (func() error, error) {
	if cm.disabled {
		return nil, ErrConfigureDisabledManager
	}

	// Use the current configuration. If there are no opts that set a field, then the
	// current setting will continue to be used.
	c := cm.copyCurrentConfig()
	for _, o := range opts {
		o(c)
	}

	return cm.prepareConfigure(c)
}

// Close closes the underlying cert loaders, if present. This is safe to call multiple times.
func (cm *TLSConfigManager) Close() error {
	var allErrs []error

	if cm.serverCertLoader != nil {
		if err := cm.serverCertLoader.Close(); err != nil {
			allErrs = append(allErrs, fmt.Errorf("%s: error closing server cert loader: %w", cm.usage, err))
		}
	}
	if cm.clientCertLoader != nil {
		if err := cm.clientCertLoader.Close(); err != nil {
			allErrs = append(allErrs, fmt.Errorf("%s: error closing client cert loader: %w", cm.usage, err))
		}
	}

	return errors.Join(allErrs...)
}
