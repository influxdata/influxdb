package tlsconfig

import (
	"crypto/tls"
	"slices"
)

// Settings is a snapshot of the per-service settings a TLSConfigManager is
// running with, for diagnostics. It holds nothing secret, and nothing from the
// global [tls] section. When UseTLS is false, only the first three fields are
// set.
type Settings struct {
	UseTLS                bool
	IgnoreFilePermissions bool
	IgnoreSanityChecks    bool

	// ClientCA and RootCA are the CA configurations in effect. When none is
	// configured and the base config has no pool either, Go verifies peers
	// against the system roots, which is reported as IncludeSystem. They are
	// nil when peers are not verified, as ClientAuth and AllowInsecure show,
	// or when the pool comes from the base config.

	// Server role. ClientAuth is the mode in effect.
	ClientAuth        tls.ClientAuthType
	ClientCA          *CAConfig
	ServerCertificate CertificateID

	// Client role.
	AllowInsecure     bool
	RootCA            *CAConfig
	ClientCertificate CertificateID
}

// CertificateID identifies a loaded certificate. It says which certificate is
// loaded, not whether peers will accept it: check that with a TLS client such
// as openssl s_client. The zero value means no certificate is loaded.
//
// Settings uses it instead of LoadedCertificate, which holds the private key.
type CertificateID struct {
	Path   string
	Serial string
}

// newCertificateID returns the CertificateID of lc, or the zero CertificateID
// if lc is empty.
func newCertificateID(lc LoadedCertificate) CertificateID {
	if lc.IsEmpty() {
		return CertificateID{}
	}
	return CertificateID{Path: lc.CertificatePath, Serial: lc.Serial()}
}

// activeCertificates are the certificates of a TLSConfigManager's active
// configuration.
type activeCertificates struct {
	server LoadedCertificate
	client LoadedCertificate
}

// Settings returns the settings cm is running with. A disabled manager
// returns the zero Settings.
func (cm *TLSConfigManager) Settings() Settings {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	if cm.config == nil {
		// Only a disabled manager has no configuration.
		return Settings{}
	}

	s := Settings{
		UseTLS:                cm.tlsConfig != nil,
		IgnoreFilePermissions: cm.config.ignoreFilePermissions,
		IgnoreSanityChecks:    cm.config.ignoreSanityChecks,
	}
	if !s.UseTLS {
		return s
	}

	if cm.role.IsServerRole() {
		s.ClientAuth = cm.tlsConfig.ClientAuth
		if cm.config.verifiesClientCertificates() {
			s.ClientCA = caInEffect(cm.config.clientCA, cm.tlsConfig.ClientCAs != nil)
		}
		s.ServerCertificate = newCertificateID(cm.certs.server)
	}
	if cm.role.IsClientRole() {
		s.AllowInsecure = cm.config.allowInsecure
		if !s.AllowInsecure {
			s.RootCA = caInEffect(cm.config.rootCA, cm.tlsConfig.RootCAs != nil)
		}
		s.ClientCertificate = newCertificateID(cm.certs.client)
	}
	return s
}

// caInEffect returns a copy of the CA configuration in effect, given the
// configured one and whether the active tls.Config has a pool.
func caInEffect(configured *CAConfig, hasPool bool) *CAConfig {
	switch {
	case configured != nil:
		return &CAConfig{Paths: slices.Clone(configured.Paths), IncludeSystem: configured.IncludeSystem}
	case !hasPool:
		// With no pool, Go verifies against the system roots.
		return &CAConfig{IncludeSystem: true}
	default:
		// The pool came from the base config.
		return nil
	}
}
