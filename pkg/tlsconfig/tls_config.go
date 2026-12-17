package tlsconfig

import (
	"cmp"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"

	"go.uber.org/zap"
)

// defaultMinVersion is the oldest version crypto/tls accepts when MinVersion is
// zero, for clients and servers. Go 1.27 removed the settings that lowered it.
// TestDefaultMinVersion fails if it changes.
const defaultMinVersion = Version(tls.VersionTLS12)

// defaultMaxVersion is the newest version crypto/tls implements, which it uses
// when MaxVersion is zero. TestVersionTable_FindsKnownVersions fails if Go
// adds a version.
const defaultMaxVersion = Version(tls.VersionTLS13)

// Config is the global [tls] section: the TLS settings every server and client
// starts from. Each setting is checked when it is decoded, so an unknown name
// is reported with its line in the configuration file.
//
// The section can only restrict TLS, apart from enabling older protocol
// versions and cipher suites for legacy clients, and key exchanges that are
// off by default, such as MLKEM1024. Settings that weaken
// verification, such as tls.Config.InsecureSkipVerify, are deliberately absent.
type Config struct {
	// Ciphers lists the TLS 1.0–1.2 cipher suites allowed. crypto/tls does not
	// allow TLS 1.3 cipher suites to be configured.
	Ciphers CipherSuites `toml:"ciphers"`

	// MinVersion is the oldest TLS version allowed.
	MinVersion Version `toml:"min-version"`

	// MaxVersion is the newest TLS version allowed.
	MaxVersion Version `toml:"max-version"`

	// Curves lists the key exchange mechanisms allowed, such as
	// X25519MLKEM768. Curves that need TLS 1.3, such as the post-quantum ones,
	// are only used by TLS 1.3 connections. Curves does not limit RSA key
	// exchange; set MinVersion to TLS 1.3 to allow only these curves.
	Curves Curves `toml:"curves"`
}

func NewConfig() Config {
	return Config{}
}

// effectiveMinVersion returns the oldest version c allows. SSL3.0 is accepted
// but not implemented, so TLS 1.0 is the oldest.
func (c Config) effectiveMinVersion() Version {
	return max(cmp.Or(c.MinVersion, defaultMinVersion), tls.VersionTLS10)
}

// effectiveMaxVersion returns the newest version c allows.
func (c Config) effectiveMaxVersion() Version {
	return cmp.Or(c.MaxVersion, defaultMaxVersion)
}

// Validate returns an error if c can't be used. Decoding already rejects
// unknown names; Validate also catches unknown values set from Go code.
// Combinations of settings that are suspect or make connections fail are
// reported by Warnings instead, so a misjudged combination cannot block
// startup. Every problem is reported, joined with errors.Join, so all can be
// fixed at once.
func (c Config) Validate() error {
	var errs []error
	for _, cs := range c.Ciphers {
		if err := cs.validate(); err != nil {
			errs = append(errs, fmt.Errorf("ciphers: %w", err))
		}
	}
	if err := c.MinVersion.validate(); err != nil {
		errs = append(errs, fmt.Errorf("min-version: %w", err))
	}
	if err := c.MaxVersion.validate(); err != nil {
		errs = append(errs, fmt.Errorf("max-version: %w", err))
	}
	for _, curve := range c.Curves {
		if err := curve.validate(); err != nil {
			errs = append(errs, fmt.Errorf("curves: %w", err))
		}
	}
	return errors.Join(errs...)
}

func usableBeforeTLS13(curve Curve) bool {
	return !curveRequiresTLS13[curve]
}

// Parse returns the tls.Config that c describes, or nil if c sets nothing, so
// callers can tell "nothing configured" from "configured".
func (c Config) Parse() (*tls.Config, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if len(c.Ciphers) == 0 && c.MinVersion == 0 && c.MaxVersion == 0 && len(c.Curves) == 0 {
		return nil, nil
	}

	out := &tls.Config{
		MinVersion: uint16(c.MinVersion),
		MaxVersion: uint16(c.MaxVersion),
	}
	// TLS 1.3 suite IDs are copied too. crypto/tls ignores them, but dropping
	// them would turn a list of only TLS 1.3 suites into an empty one, which
	// crypto/tls treats as "use the defaults", re-enabling TLS 1.2 suites.
	for _, cs := range c.Ciphers {
		out.CipherSuites = append(out.CipherSuites, uint16(cs))
	}
	for _, curve := range c.Curves {
		out.CurvePreferences = append(out.CurvePreferences, tls.CurveID(curve))
	}
	return out, nil
}

// Warnings describes settings in c that are allowed but are insecure, have no
// effect, or make TLS connections fail. They are allowed because configurations
// using them loaded before, and so a misjudged combination cannot block
// startup. Warnings assumes c is valid; call Validate first.
func (c Config) Warnings() []string {
	var warnings []string

	minVersion, maxVersion := c.effectiveMinVersion(), c.effectiveMaxVersion()
	switch {
	case c.MinVersion == versionSSL30:
		warnings = append(warnings, fmt.Sprintf("min-version %s: SSLv3 is not supported, so the oldest version allowed is %s", c.MinVersion, Version(tls.VersionTLS10)))
	case minVersion < tls.VersionTLS12:
		warnings = append(warnings, fmt.Sprintf("min-version %s allows TLS versions older than %s, which are insecure; use it only for legacy clients", c.MinVersion, Version(tls.VersionTLS12)))
	}
	switch {
	case maxVersion < tls.VersionTLS10:
		warnings = append(warnings, fmt.Sprintf("max-version %s is older than %s, the oldest version supported; every TLS connection will fail", c.MaxVersion, Version(tls.VersionTLS10)))
	case minVersion > maxVersion && c.MinVersion == 0:
		warnings = append(warnings, fmt.Sprintf("max-version %s is older than %s, the default min-version; every TLS connection will fail unless min-version is set to %s or older", c.MaxVersion, defaultMinVersion, c.MaxVersion))
	case minVersion > maxVersion:
		warnings = append(warnings, fmt.Sprintf("min-version %s is newer than max-version %s; every TLS connection will fail", c.MinVersion, c.MaxVersion))
	}

	warnings = append(warnings, c.cipherSuiteWarnings()...)
	warnings = append(warnings, c.curveWarnings()...)

	return warnings
}

// LogWarnings logs each of warnings about the [tls] section, such as those
// from Config.Warnings.
func LogWarnings(log *zap.Logger, warnings []string) {
	for _, warning := range warnings {
		log.Warn("TLS configuration warning", zap.String("section", "tls"), zap.String("warning", warning))
	}
}

// curveWarnings describes problems with c.Curves, such as curves that
// max-version disables.
func (c Config) curveWarnings() []string {
	var warnings []string
	needTLS13 := slices.DeleteFunc(slices.Clone(c.Curves), usableBeforeTLS13)
	allNeedTLS13 := len(needTLS13) > 0 && len(needTLS13) == len(c.Curves)
	minVersion, maxVersion := c.effectiveMinVersion(), c.effectiveMaxVersion()
	maxBelowTLS13 := maxVersion < tls.VersionTLS13
	switch {
	case allNeedTLS13 && maxBelowTLS13:
		// Adding a classic curve only helps if some version is left to use it.
		addCurve := ""
		if minVersion <= maxVersion {
			addCurve = ", or add a curve usable before TLS 1.3"
		}
		warnings = append(warnings, fmt.Sprintf("curves %s require TLS 1.3, but max-version is %s, so no TLS connection can use them; remove max-version and set min-version = %q to use them%s",
			c.Curves, c.MaxVersion, Version(tls.VersionTLS13), addCurve))
	case maxBelowTLS13 && len(needTLS13) > 0:
		warnings = append(warnings, fmt.Sprintf("curves %s require TLS 1.3, but max-version is %s; they have no effect", needTLS13, c.MaxVersion))
	case allNeedTLS13 && minVersion < tls.VersionTLS13:
		warnings = append(warnings, fmt.Sprintf("curves %s require TLS 1.3, so TLS connections older than TLS 1.3 cannot use them; set min-version = %q to allow only TLS 1.3, or add a curve usable before TLS 1.3",
			c.Curves, Version(tls.VersionTLS13)))
	}
	return warnings
}

// cipherSuiteWarnings describes problems with c.Ciphers.
func (c Config) cipherSuiteWarnings() []string {
	var warnings []string
	switch {
	case len(c.Ciphers) == 0:
	case c.effectiveMinVersion() >= tls.VersionTLS13:
		warnings = append(warnings, fmt.Sprintf("ciphers have no effect because min-version is %s, and TLS 1.3 cipher suites cannot be configured", c.MinVersion))
	default:
		warnings = append(warnings, legacyCipherSuiteWarnings(c.Ciphers)...)
	}
	return warnings
}

// legacyCipherSuiteWarnings describes problems with each of suites. The caller
// must have checked that the config allows TLS 1.0–1.2.
func legacyCipherSuiteWarnings(suites CipherSuites) []string {
	var warnings []string
	var tls13Only, insecure CipherSuites
	hasFallbackSCSV, hasLegacySuite := false, false
	for _, cs := range suites {
		if cs == CipherSuite(tls.TLS_FALLBACK_SCSV) {
			hasFallbackSCSV = true
			continue
		}
		info, ok := cipherSuiteInfo()[cs]
		if !ok {
			continue
		}
		if !cs.UsableBeforeTLS13() {
			tls13Only = append(tls13Only, cs)
			continue
		}
		hasLegacySuite = true
		if info.Insecure {
			insecure = append(insecure, cs)
		}
	}
	if hasFallbackSCSV {
		warnings = append(warnings, "ciphers: TLS_FALLBACK_SCSV is not a cipher suite and has no effect")
	}
	if len(tls13Only) > 0 {
		warnings = append(warnings, fmt.Sprintf("ciphers %s are TLS 1.3 cipher suites, which cannot be configured; they have no effect", tls13Only))
	}
	if !hasLegacySuite {
		warnings = append(warnings, "ciphers has no TLS 1.0–1.2 cipher suite, so every connection older than TLS 1.3 will fail")
	}
	if len(insecure) > 0 {
		warnings = append(warnings, fmt.Sprintf("ciphers %s are insecure; use them only for legacy clients", insecure))
	}
	return warnings
}
