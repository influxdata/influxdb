package tlsconfig

// These tests pin the behavior of the [tls] configuration section as it
// existed before the settings became typed values. Every configuration that
// loaded and validated before must still load, validate, and produce an
// identical *tls.Config.
//
// The tests only feed TOML text and environment variables through the same
// path influxd uses (decode, apply env overrides, Validate, Parse), so they
// are independent of how Config represents its fields.

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	itoml "github.com/influxdata/influxdb/toml"
	"github.com/stretchr/testify/require"
)

// legacyCipherNames is a frozen copy of every cipher suite name the [tls]
// section accepted before runtime name discovery. Do not regenerate it from
// crypto/tls: it exists to prove those names keep working.
var legacyCipherNames = map[string]uint16{
	"TLS_RSA_WITH_RC4_128_SHA":                tls.TLS_RSA_WITH_RC4_128_SHA,
	"TLS_RSA_WITH_3DES_EDE_CBC_SHA":           tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA,
	"TLS_RSA_WITH_AES_128_CBC_SHA":            tls.TLS_RSA_WITH_AES_128_CBC_SHA,
	"TLS_RSA_WITH_AES_256_CBC_SHA":            tls.TLS_RSA_WITH_AES_256_CBC_SHA,
	"TLS_RSA_WITH_AES_128_CBC_SHA256":         tls.TLS_RSA_WITH_AES_128_CBC_SHA256,
	"TLS_RSA_WITH_AES_128_GCM_SHA256":         tls.TLS_RSA_WITH_AES_128_GCM_SHA256,
	"TLS_RSA_WITH_AES_256_GCM_SHA384":         tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
	"TLS_ECDHE_ECDSA_WITH_RC4_128_SHA":        tls.TLS_ECDHE_ECDSA_WITH_RC4_128_SHA,
	"TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA":    tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA,
	"TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA":    tls.TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA,
	"TLS_ECDHE_RSA_WITH_RC4_128_SHA":          tls.TLS_ECDHE_RSA_WITH_RC4_128_SHA,
	"TLS_ECDHE_RSA_WITH_3DES_EDE_CBC_SHA":     tls.TLS_ECDHE_RSA_WITH_3DES_EDE_CBC_SHA,
	"TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA":      tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,
	"TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA":      tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
	"TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256": tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256,
	"TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256":   tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256,
	"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256":   tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
	"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256": tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
	"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384":   tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
	"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384": tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
	// The pre-RFC 7905 names, without the _SHA256 suffix. These are the names
	// etc/config.sample.toml has always shown.
	"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305":   tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
	"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305": tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
	// TLS 1.3 suites. Go ignores them in tls.Config.CipherSuites, but they
	// were accepted and must stay accepted.
	"TLS_AES_128_GCM_SHA256":       tls.TLS_AES_128_GCM_SHA256,
	"TLS_AES_256_GCM_SHA384":       tls.TLS_AES_256_GCM_SHA384,
	"TLS_CHACHA20_POLY1305_SHA256": tls.TLS_CHACHA20_POLY1305_SHA256,
	// Not a real cipher suite, but it was accepted.
	"TLS_FALLBACK_SCSV": tls.TLS_FALLBACK_SCSV,
}

// legacyVersionNames is a frozen copy of every version name the [tls]
// section accepted before runtime name discovery.
var legacyVersionNames = map[string]uint16{
	"SSL3.0": 0x0300, // tls.VersionSSL30, which is deprecated
	"TLS1.0": tls.VersionTLS10,
	"1.0":    tls.VersionTLS10,
	"TLS1.1": tls.VersionTLS11,
	"1.1":    tls.VersionTLS11,
	"TLS1.2": tls.VersionTLS12,
	"1.2":    tls.VersionTLS12,
	"TLS1.3": tls.VersionTLS13,
	"1.3":    tls.VersionTLS13,
}

// caseVariants returns the spellings of name that must all be accepted:
// names were always matched case-insensitively.
func caseVariants(name string) []string {
	variants := []string{name, strings.ToLower(name), strings.ToUpper(name)}
	// A mixed-case spelling, e.g. "Tls1.2" or "Tls_aes_128_gcm_sha256".
	if len(name) > 1 {
		variants = append(variants, strings.ToUpper(name[:1])+strings.ToLower(name[1:]))
	}
	return variants
}

// tlsSection wraps Config the way run.Config embeds it, so TOML documents and
// env var names (INFLUXDB_TLS_*) match what influxd sees.
type tlsSection struct {
	TLS Config `toml:"tls"`
}

// loadTLS runs doc and getenv through the same steps influxd uses at startup:
// decode, apply env overrides, Validate, then Parse. getenv may be nil.
func loadTLS(doc string, getenv func(string) string) (*tls.Config, error) {
	section := tlsSection{TLS: NewConfig()}
	if _, err := toml.Decode(doc, &section); err != nil {
		return nil, err
	}
	if getenv != nil {
		if _, err := itoml.ApplyEnvOverrides(getenv, "INFLUXDB", &section); err != nil {
			return nil, err
		}
	}
	if err := section.TLS.Validate(); err != nil {
		return nil, err
	}
	return section.TLS.Parse()
}

func envMap(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func TestCompat_EveryLegacyCipherName(t *testing.T) {
	for name, id := range legacyCipherNames {
		for _, variant := range caseVariants(name) {
			t.Run(variant, func(t *testing.T) {
				got, err := loadTLS(fmt.Sprintf("[tls]\nciphers = [%q]\n", variant), nil)
				require.NoError(t, err)
				require.Equal(t, &tls.Config{CipherSuites: []uint16{id}}, got)
			})
		}
	}
}

func TestCompat_EveryLegacyVersionName(t *testing.T) {
	for name, version := range legacyVersionNames {
		for _, variant := range caseVariants(name) {
			t.Run("min-version="+variant, func(t *testing.T) {
				got, err := loadTLS(fmt.Sprintf("[tls]\nmin-version = %q\n", variant), nil)
				require.NoError(t, err)
				require.Equal(t, &tls.Config{MinVersion: version}, got)
			})
			t.Run("max-version="+variant, func(t *testing.T) {
				got, err := loadTLS(fmt.Sprintf("[tls]\nmax-version = %q\n", variant), nil)
				require.NoError(t, err)
				require.Equal(t, &tls.Config{MaxVersion: version}, got)
			})
		}
	}
}

func TestCompat_Documents(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		expected *tls.Config
	}{
		{
			name:     "no tls section",
			doc:      "",
			expected: nil,
		},
		{
			name:     "empty tls section",
			doc:      "[tls]\n",
			expected: nil,
		},
		{
			name:     "explicitly empty values",
			doc:      "[tls]\nciphers = []\nmin-version = \"\"\nmax-version = \"\"\n",
			expected: nil,
		},
		{
			// The commented-out example etc/config.sample.toml showed before
			// names came from crypto/tls.
			name: "old sample config example",
			doc: `
[tls]
  ciphers = [
    "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305",
    "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305",
  ]
  min-version = "tls1.2"
  max-version = "tls1.3"
`,
			expected: &tls.Config{
				CipherSuites: []uint16{
					tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
					tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
				},
				MinVersion: tls.VersionTLS12,
				MaxVersion: tls.VersionTLS13,
			},
		},
		{
			name: "cipher order and duplicates are preserved",
			doc: `
[tls]
ciphers = [
  "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
  "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
  "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
]
`,
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			}},
		},
		{
			// TLS 1.3 suite IDs stay in CipherSuites. Dropping them would turn
			// a 1.3-only list into an empty one, which Go treats as "use the
			// defaults" and would re-enable TLS 1.2 suites.
			name: "only TLS 1.3 cipher suites",
			doc:  "[tls]\nciphers = [\"TLS_AES_128_GCM_SHA256\", \"TLS_AES_256_GCM_SHA384\"]\n",
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_AES_128_GCM_SHA256,
				tls.TLS_AES_256_GCM_SHA384,
			}},
		},
		{
			name: "mixed TLS 1.2 and TLS 1.3 cipher suites",
			doc:  "[tls]\nciphers = [\"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256\", \"TLS_AES_128_GCM_SHA256\"]\n",
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_AES_128_GCM_SHA256,
			}},
		},
		{
			name: "ciphers with a TLS 1.3 minimum",
			doc:  "[tls]\nciphers = [\"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256\"]\nmin-version = \"tls1.3\"\n",
			expected: &tls.Config{
				CipherSuites: []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
				MinVersion:   tls.VersionTLS13,
			},
		},
		{
			name: "legacy TLS 1.0 with insecure ciphers",
			doc:  "[tls]\nciphers = [\"TLS_RSA_WITH_3DES_EDE_CBC_SHA\", \"TLS_RSA_WITH_AES_128_CBC_SHA\"]\nmin-version = \"1.0\"\nmax-version = \"1.1\"\n",
			expected: &tls.Config{
				CipherSuites: []uint16{tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA, tls.TLS_RSA_WITH_AES_128_CBC_SHA},
				MinVersion:   tls.VersionTLS10,
				MaxVersion:   tls.VersionTLS11,
			},
		},
		{
			name: "fallback SCSV in the cipher list",
			doc:  "[tls]\nciphers = [\"TLS_FALLBACK_SCSV\", \"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256\"]\n",
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_FALLBACK_SCSV,
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			}},
		},
		{
			// Nothing can connect with this, but influxd started with it, and
			// it is harmless while no service uses TLS.
			name:     "min version above max version",
			doc:      "[tls]\nmin-version = \"tls1.3\"\nmax-version = \"tls1.2\"\n",
			expected: &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS12},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadTLS(tt.doc, nil)
			require.NoError(t, err)
			require.Equal(t, tt.expected, got)
		})
	}
}

func TestCompat_EnvOverrides(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		env      map[string]string
		expected *tls.Config
	}{
		{
			name: "versions from env only",
			env: map[string]string{
				"INFLUXDB_TLS_MIN_VERSION": "tls1.2",
				"INFLUXDB_TLS_MAX_VERSION": "1.3",
			},
			expected: &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS13},
		},
		{
			name: "env overrides file version",
			doc:  "[tls]\nmin-version = \"tls1.0\"\n",
			env:  map[string]string{"INFLUXDB_TLS_MIN_VERSION": "TLS1.2"},
			expected: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
		},
		{
			name: "comma-separated ciphers from env",
			env: map[string]string{
				"INFLUXDB_TLS_CIPHERS": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,tls_ecdhe_rsa_with_chacha20_poly1305",
			},
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
			}},
		},
		{
			name: "comma-separated ciphers from env replace file ciphers",
			doc:  "[tls]\nciphers = [\"TLS_RSA_WITH_AES_128_CBC_SHA\", \"TLS_RSA_WITH_AES_256_CBC_SHA\"]\n",
			env: map[string]string{
				"INFLUXDB_TLS_CIPHERS": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
			},
			expected: &tls.Config{CipherSuites: []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}},
		},
		{
			name: "indexed cipher env overrides one file cipher and appends another",
			doc:  "[tls]\nciphers = [\"TLS_RSA_WITH_AES_128_CBC_SHA\", \"TLS_RSA_WITH_AES_256_CBC_SHA\"]\n",
			env: map[string]string{
				"INFLUXDB_TLS_CIPHERS_1": "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
				"INFLUXDB_TLS_CIPHERS_2": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
			},
			expected: &tls.Config{CipherSuites: []uint16{
				tls.TLS_RSA_WITH_AES_128_CBC_SHA,
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadTLS(tt.doc, envMap(tt.env))
			require.NoError(t, err)
			require.Equal(t, tt.expected, got)
		})
	}
}

// TestCompat_EncodeRoundTrip pins that `influxd config`, which TOML-encodes
// the loaded configuration, prints a [tls] section that loads back to the
// same *tls.Config.
func TestCompat_EncodeRoundTrip(t *testing.T) {
	docs := []string{
		"[tls]\n",
		"[tls]\nmin-version = \"1.0\"\nmax-version = \"tls1.1\"\n",
		"[tls]\nciphers = [\"tls_ecdhe_ecdsa_with_chacha20_poly1305\", \"TLS_AES_128_GCM_SHA256\", \"TLS_FALLBACK_SCSV\"]\nmin-version = \"SSL3.0\"\n",
	}
	for _, doc := range docs {
		t.Run(doc, func(t *testing.T) {
			expected, err := loadTLS(doc, nil)
			require.NoError(t, err)

			section := tlsSection{TLS: NewConfig()}
			_, err = toml.Decode(doc, &section)
			require.NoError(t, err)
			var buf bytes.Buffer
			require.NoError(t, toml.NewEncoder(&buf).Encode(section))

			got, err := loadTLS(buf.String(), nil)
			require.NoError(t, err, "encoded config:\n%s", buf.String())
			require.Equal(t, expected, got, "encoded config:\n%s", buf.String())
		})
	}
}

// TestCompat_StillRejected pins that unknown names are still refused, and that
// the error still names the offending value.
func TestCompat_StillRejected(t *testing.T) {
	tests := []struct {
		name   string
		doc    string
		env    map[string]string
		errMsg string
	}{
		{
			name:   "unknown cipher",
			doc:    "[tls]\nciphers = [\"TLS_NOT_A_REAL_CIPHER\"]\n",
			errMsg: `unknown cipher suite: "TLS_NOT_A_REAL_CIPHER"`,
		},
		{
			name:   "unknown cipher among known ones",
			doc:    "[tls]\nciphers = [\"TLS_AES_128_GCM_SHA256\", \"BOGUS\"]\n",
			errMsg: `unknown cipher suite: "BOGUS"`,
		},
		{
			name:   "unknown min version",
			doc:    "[tls]\nmin-version = \"TLS9.9\"\n",
			errMsg: `unknown tls version: "TLS9.9"`,
		},
		{
			name:   "unknown max version",
			doc:    "[tls]\nmax-version = \"nope\"\n",
			errMsg: `unknown tls version: "nope"`,
		},
		{
			name:   "unknown cipher from env",
			env:    map[string]string{"INFLUXDB_TLS_CIPHERS": "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,BOGUS"},
			errMsg: `unknown cipher suite: "BOGUS"`,
		},
		{
			name:   "unknown version from env",
			env:    map[string]string{"INFLUXDB_TLS_MIN_VERSION": "tls9"},
			errMsg: `unknown tls version: "tls9"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var getenv func(string) string
			if tt.env != nil {
				getenv = envMap(tt.env)
			}
			got, err := loadTLS(tt.doc, getenv)
			require.ErrorContains(t, err, tt.errMsg)
			require.Nil(t, got)
		})
	}
}
