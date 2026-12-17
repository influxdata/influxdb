package tlsconfig

import (
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

var (
	// ErrUnknownCipherSuite means a cipher suite name or ID is not one crypto/tls implements.
	ErrUnknownCipherSuite = errors.New("unknown cipher suite")

	// ErrUnknownVersion means a TLS version name or number is not one crypto/tls implements.
	ErrUnknownVersion = errors.New("unknown tls version")

	// ErrUnknownCurve means a curve (key exchange) name or ID is not one crypto/tls implements.
	ErrUnknownCurve = errors.New("unknown curve")
)

// Version is a TLS protocol version, such as tls.VersionTLS13. In TOML it is
// a case-insensitive name such as "tls1.3" or "1.3". The zero value means
// "not set", so crypto/tls picks its default.
type Version uint16

// CipherSuite is a TLS cipher suite ID, such as
// tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256. In TOML it is the suite's
// case-insensitive name.
type CipherSuite uint16

// CipherSuites is a list of cipher suites.
type CipherSuites []CipherSuite

// Curve is a TLS key exchange mechanism, such as tls.X25519MLKEM768. crypto/tls
// calls these curves for historical reasons. In TOML it is the case-insensitive
// Go name (e.g. "X25519MLKEM768", "CurveP256") or a common IANA or OpenSSL
// name (e.g. "secp256r1").
type Curve tls.CurveID

// Curves is a list of curves.
type Curves []Curve

// nameTable maps case-insensitive names to one kind of TLS identifier, and
// identifiers back to the name used to print them.
type nameTable[T ~uint16] struct {
	// values is keyed by the upper-cased name.
	values map[string]T

	// names holds the name each value is printed with: the first name added.
	names map[T]string

	// available lists, sorted, the printed names error messages offer: not
	// legacy aliases, nor values accepted only for compatibility.
	available []string
}

func newNameTable[T ~uint16]() *nameTable[T] {
	return &nameTable[T]{values: make(map[string]T), names: make(map[T]string)}
}

// add registers name for v, listing it in error messages if offer is set. Add
// the names crypto/tls reports before aliases, so a value is printed with the
// crypto/tls name.
func (nt *nameTable[T]) add(name string, v T, offer bool) {
	nt.values[strings.ToUpper(name)] = v
	if _, ok := nt.names[v]; !ok {
		nt.names[v] = name
		if offer {
			nt.available = append(nt.available, name)
		}
	}
}

func (nt *nameTable[T]) lookup(name string) (T, bool) {
	v, ok := nt.values[strings.ToUpper(name)]
	return v, ok
}

func (nt *nameTable[T]) name(v T) (string, bool) {
	name, ok := nt.names[v]
	return name, ok
}

func (nt *nameTable[T]) finish() *nameTable[T] {
	slices.Sort(nt.available)
	return nt
}

// versionTable holds the TLS versions crypto/tls names, as "TLS1.3" and
// "1.3", plus the legacy "SSL3.0".
var versionTable = sync.OnceValue(func() *nameTable[Version] {
	nt := newNameTable[Version]()
	// TLS versions are 0x03xx. tls.VersionName returns "0x%04X" for any
	// version crypto/tls does not implement. Starting at TLS 1.0 leaves out
	// SSLv3, which crypto/tls still names but no longer implements.
	for v := tls.VersionTLS10; v <= 0x03FF; v++ {
		name := tls.VersionName(uint16(v))
		if name == fmt.Sprintf("0x%04X", v) {
			continue
		}
		// "TLS 1.3" becomes "TLS1.3", with "1.3" as a shorthand.
		compact := strings.ReplaceAll(name, " ", "")
		nt.add(compact, Version(v), true)
		if number, ok := strings.CutPrefix(compact, "TLS"); ok {
			nt.add(number, Version(v), false)
		}
	}
	// Accepted before names came from crypto/tls, so it must stay accepted.
	// crypto/tls does not implement SSLv3; see Config.Warnings.
	nt.add("SSL3.0", versionSSL30, false)
	return nt.finish()
})

// versionSSL30 is tls.VersionSSL30, which is deprecated because crypto/tls no
// longer implements SSLv3. It is only here to keep "SSL3.0" accepted.
const versionSSL30 Version = 0x0300

// cipherSuiteInfo holds what crypto/tls reports about each cipher suite it
// implements, secure or not.
var cipherSuiteInfo = sync.OnceValue(func() map[CipherSuite]*tls.CipherSuite {
	info := make(map[CipherSuite]*tls.CipherSuite)
	for _, cs := range slices.Concat(tls.CipherSuites(), tls.InsecureCipherSuites()) {
		info[CipherSuite(cs.ID)] = cs
	}
	return info
})

// cipherTable holds the cipher suites crypto/tls implements, under their
// crypto/tls names, plus legacy aliases.
var cipherTable = sync.OnceValue(func() *nameTable[CipherSuite] {
	nt := newNameTable[CipherSuite]()
	for _, cs := range slices.Concat(tls.CipherSuites(), tls.InsecureCipherSuites()) {
		// TLS 1.3 suites are accepted but not offered: they cannot be configured.
		nt.add(cs.Name, CipherSuite(cs.ID), CipherSuite(cs.ID).UsableBeforeTLS13())
	}
	// Accepted before names came from crypto/tls, so they must stay accepted.
	// The CHACHA20 names are the pre-RFC 7905 spellings that
	// etc/config.sample.toml has always shown. TLS_FALLBACK_SCSV is not a
	// cipher suite; see Config.Warnings.
	nt.add("TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305", CipherSuite(tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256), false)
	nt.add("TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305", CipherSuite(tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256), false)
	nt.add("TLS_FALLBACK_SCSV", CipherSuite(tls.TLS_FALLBACK_SCSV), false)
	return nt.finish()
})

// curveTable holds the curves crypto/tls implements, under their crypto/tls
// names, plus common IANA and OpenSSL names for the classic curves.
var curveTable = sync.OnceValue(func() *nameTable[Curve] {
	nt := newNameTable[Curve]()
	// crypto/tls has no list of the curves it implements, but tls.CurveID's
	// String method names every one, and prints any other ID as "CurveID(n)".
	// Checking all 65536 IDs takes a few milliseconds and happens once.
	// TestCurveTable_FindsKnownCurves guards against that format changing.
	for id := 0; id <= 0xFFFF; id++ {
		name := tls.CurveID(id).String()
		if strings.HasPrefix(name, "CurveID(") {
			continue
		}
		nt.add(name, Curve(id), true)
	}
	for _, alias := range []struct {
		name string
		id   tls.CurveID
	}{
		{"secp256r1", tls.CurveP256},
		{"prime256v1", tls.CurveP256},
		{"P-256", tls.CurveP256},
		{"secp384r1", tls.CurveP384},
		{"P-384", tls.CurveP384},
		{"secp521r1", tls.CurveP521},
		{"P-521", tls.CurveP521},
	} {
		nt.add(alias.name, Curve(alias.id), false)
	}
	return nt.finish()
})

// curveRequiresTLS13 records, for every curve crypto/tls implemented when this
// was written, whether it works only with TLS 1.3. crypto/tls keeps this in an
// unexported function, so it is repeated here.
// TestCurveRequiresTLS13_CoversEveryCurve fails when a Go upgrade adds a curve
// that is missing.
var curveRequiresTLS13 = map[Curve]bool{
	Curve(tls.CurveP256):          false,
	Curve(tls.CurveP384):          false,
	Curve(tls.CurveP521):          false,
	Curve(tls.X25519):             false,
	Curve(tls.X25519MLKEM768):     true,
	Curve(tls.SecP256r1MLKEM768):  true,
	Curve(tls.SecP384r1MLKEM1024): true,
	Curve(tls.MLKEM1024):          true,
}

func unknownVersion(name string) error {
	return fmt.Errorf("%w: %q. available versions: %s",
		ErrUnknownVersion, name, strings.Join(versionTable().available, ", "))
}

func unknownCipher(name string) error {
	return fmt.Errorf("%w: %q. available ciphers: %s",
		ErrUnknownCipherSuite, name, strings.Join(cipherTable().available, ", "))
}

func unknownCurve(name string) error {
	return fmt.Errorf("%w: %q. available curves: %s",
		ErrUnknownCurve, name, strings.Join(curveTable().available, ", "))
}

// String returns the version's name, e.g. "TLS1.3", or "" for the zero value.
func (v Version) String() string {
	if v == 0 {
		return ""
	}
	if name, ok := versionTable().name(v); ok {
		return name
	}
	return fmt.Sprintf("0x%04X", uint16(v))
}

// MarshalText returns the version's name. An unknown version prints as a hex
// number instead of failing, so a bad value can still be shown for debugging.
func (v Version) MarshalText() ([]byte, error) {
	return []byte(v.String()), nil
}

// UnmarshalText sets v from a case-insensitive version name. An empty name
// sets the zero value, which leaves the version to crypto/tls.
func (v *Version) UnmarshalText(text []byte) error {
	name := string(text)
	if name == "" {
		*v = 0
		return nil
	}
	version, ok := versionTable().lookup(name)
	if !ok {
		return unknownVersion(name)
	}
	*v = version
	return nil
}

func (v Version) validate() error {
	if v == 0 {
		return nil
	}
	if _, ok := versionTable().name(v); !ok {
		return unknownVersion(v.String())
	}
	return nil
}

// String returns the cipher suite's name, e.g.
// "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256".
func (cs CipherSuite) String() string {
	if name, ok := cipherTable().name(cs); ok {
		return name
	}
	return fmt.Sprintf("0x%04X", uint16(cs))
}

// MarshalText returns the cipher suite's name. An unknown suite prints as a hex
// number instead of failing, so a bad value can still be shown for debugging.
func (cs CipherSuite) MarshalText() ([]byte, error) {
	return []byte(cs.String()), nil
}

// UnmarshalText sets cs from a case-insensitive cipher suite name.
func (cs *CipherSuite) UnmarshalText(text []byte) error {
	name := string(text)
	suite, ok := cipherTable().lookup(name)
	if !ok {
		return unknownCipher(name)
	}
	*cs = suite
	return nil
}

func (cs CipherSuite) validate() error {
	if _, ok := cipherTable().name(cs); !ok {
		return unknownCipher(cs.String())
	}
	return nil
}

// String returns the suites' names, separated by ", ".
func (s CipherSuites) String() string {
	return joinNames(s)
}

// UsableBeforeTLS13 reports whether cs can be used by TLS 1.0–1.2, and so can
// be configured: crypto/tls ignores TLS 1.3 suites in CipherSuites. It is
// false for a suite crypto/tls does not implement.
func (cs CipherSuite) UsableBeforeTLS13() bool {
	info, ok := cipherSuiteInfo()[cs]
	return ok && slices.ContainsFunc(info.SupportedVersions, func(v uint16) bool { return v < tls.VersionTLS13 })
}

// String returns the curve's crypto/tls name, e.g. "X25519MLKEM768".
func (c Curve) String() string {
	if name, ok := curveTable().name(c); ok {
		return name
	}
	return tls.CurveID(c).String()
}

// MarshalText returns the curve's crypto/tls name. An unknown curve prints as
// "CurveID(n)" instead of failing, so a bad value can still be shown for
// debugging.
func (c Curve) MarshalText() ([]byte, error) {
	return []byte(c.String()), nil
}

// UnmarshalText sets c from a case-insensitive curve name.
func (c *Curve) UnmarshalText(text []byte) error {
	name := string(text)
	curve, ok := curveTable().lookup(name)
	if !ok {
		return unknownCurve(name)
	}
	*c = curve
	return nil
}

func (c Curve) validate() error {
	if _, ok := curveTable().name(c); !ok {
		return unknownCurve(c.String())
	}
	return nil
}

// String returns the curves' names, separated by ", ".
func (s Curves) String() string {
	return joinNames(s)
}

func joinNames[T fmt.Stringer](values []T) string {
	names := make([]string, 0, len(values))
	for _, v := range values {
		names = append(names, v.String())
	}
	return strings.Join(names, ", ")
}
