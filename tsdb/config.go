package tsdb

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/influxdata/influxdb/monitor/diagnostics"
	"github.com/influxdata/influxdb/toml"
)

const (
	// DefaultEngine is the default engine for new shards
	DefaultEngine = "tsm1"

	// DefaultIndex is the default index for new shards
	DefaultIndex = InmemIndexName

	// tsdb/engine/wal configuration options

	// Default settings for TSM

	// DefaultCacheMaxMemorySize is the maximum size a shard's cache can
	// reach before it starts rejecting writes.
	DefaultCacheMaxMemorySize = 1024 * 1024 * 1024 // 1GB

	// DefaultCacheSnapshotMemorySize is the size at which the engine will
	// snapshot the cache and write it to a TSM file, freeing up memory
	DefaultCacheSnapshotMemorySize = 25 * 1024 * 1024 // 25MB

	// DefaultCacheSnapshotWriteColdDuration is the length of time at which
	// the engine will snapshot the cache and write it to a new TSM file if
	// the shard hasn't received writes or deletes
	DefaultCacheSnapshotWriteColdDuration = time.Duration(10 * time.Minute)

	// DefaultCompactFullWriteColdDuration is the duration at which the engine
	// will compact all TSM files in a shard if it hasn't received a write or delete
	DefaultCompactFullWriteColdDuration = time.Duration(4 * time.Hour)

	// DefaultCompactThroughput is the rate limit in bytes per second that we
	// will allow TSM compactions to write to disk. Not that short bursts are allowed
	// to happen at a possibly larger value, set by DefaultCompactThroughputBurst.
	// A value of 0 here will disable compaction rate limiting
	DefaultCompactThroughput = 48 * 1024 * 1024

	// DefaultCompactThroughputBurst is the rate limit in bytes per second that we
	// will allow TSM compactions to write to disk. If this is not set, the burst value
	// will be set to equal the normal throughput
	DefaultCompactThroughputBurst = 48 * 1024 * 1024

	// DefaultMaxPointsPerBlock is the maximum number of points in an encoded
	// block in a TSM file
	DefaultMaxPointsPerBlock = 1000

	// DefaultAggressiveMaxPointsPerBlock is used when we want to further compact blocks
	// it is 10 times the default amount of points we use per block
	DefaultAggressiveMaxPointsPerBlock = DefaultMaxPointsPerBlock * 10

	// DefaultMaxSeriesPerDatabase is the maximum number of series a node can hold per database.
	// This limit only applies to the "inmem" index.
	DefaultMaxSeriesPerDatabase = 1000000

	// DefaultMaxValuesPerTag is the maximum number of values a tag can have within a measurement.
	DefaultMaxValuesPerTag = 100000

	// DefaultMaxConcurrentCompactions is the maximum number of concurrent full and level compactions
	// that can run at one time.  A value of 0 results in 50% of runtime.GOMAXPROCS(0) used at runtime.
	DefaultMaxConcurrentCompactions = 0

	// DefaultMaxIndexLogFileSize is the default threshold, in bytes, when an index
	// write-ahead log file will compact into an index file.
	DefaultMaxIndexLogFileSize = 1 * 1024 * 1024 // 1MB

	// DefaultMaxConcurrentDeletes is the default number of concurrent DELETE calls on a shard.
	DefaultMaxConcurrentDeletes = 1

	// DefaultSeriesIDSetCacheSize is the default number of series ID sets to cache in the TSI index.
	DefaultSeriesIDSetCacheSize = 100

	// DefaultAdaptiveCacheMinSamples is the default floor on the number of
	// Get operations observed in a single adaptive-sizing window before the
	// policy is allowed to act on the measured hit rate. Below this floor
	// the rate is treated as too noisy to react to.
	DefaultAdaptiveCacheMinSamples = 100

	// DefaultSeriesIDSetCacheShrinkConservatism is the default number of standard
	// deviations below the at-target eviction count's mean at which the shrink
	// eviction gate sits. Values >= 0.0 (the validated range) demand the cache
	// outperform target by that statistical margin before any shrink fires;
	// higher values are more conservative. 2.5 is the default: shrink admits in
	// roughly 0.62% of windows in which the cache is exactly at target. The
	// extra margin over the 2.0σ choice (~2.3%) covers the fact that real cache
	// access is correlated (locality, Zipfian skew) so the at-target eviction
	// distribution is wider than the independent-Bernoulli approximation; the
	// conservative default trades a bit of memory for fewer false-positive
	// shrinks on skewed workloads.
	DefaultSeriesIDSetCacheShrinkConservatism = 2.5

	// DefaultSeriesIDSetCacheIdleTimeout is the default time an adaptive TSI
	// series-id-set cache must serve no reads before it starts returning
	// borrowed capacity. See SeriesIDSetCacheIdleTimeout.
	DefaultSeriesIDSetCacheIdleTimeout = 2 * time.Hour

	// MinSeriesIDSetCacheIdleTimeout is the smallest non-zero
	// SeriesIDSetCacheIdleTimeout that validation accepts. Shorter timeouts
	// would shrink a cache between ordinary bursts of queries.
	MinSeriesIDSetCacheIdleTimeout = time.Minute

	// DefaultSeriesFileMaxConcurrentSnapshotCompactions is the maximum number of concurrent series
	// partition snapshot compactions that can run at one time.
	// A value of 0 results in runtime.GOMAXPROCS(0).
	DefaultSeriesFileMaxConcurrentSnapshotCompactions = 0

	// MaxTSMFileSize is the maximum size of TSM files.
	MaxTSMFileSize = uint32(2048 * 1024 * 1024) // 2GB

	// DefaultTarStreamBufferSize is the default window size to use during tar file streaming.
	// This impacts backups and should only be modified if backups are having performance issues.
	DefaultTarStreamBufferSize = toml.SSize(1024 * 1024) // 1MB
)

// Validation errors returned by Config.Validate for the TSI series-id-set
// cache settings. Exported so tests can assert on them with errors.Is
// rather than duplicating the message text.
var (
	ErrSeriesIDSetCacheMaxSizeNegative         = errors.New("series-id-set-cache-max-size must be non-negative")
	ErrSeriesIDSetCacheTargetHitRateRange      = errors.New("series-id-set-cache-target-hit-rate must be in [0.0, 1.0)")
	ErrAdaptiveCacheSizingPairing              = errors.New("series-id-set-cache-max-size and series-id-set-cache-target-hit-rate must both be set to enable adaptive cache sizing, or both be zero to disable it")
	ErrAdaptiveCacheSizingRequiresCacheSize    = errors.New("series-id-set-cache-size must be > 0 to use adaptive cache sizing")
	ErrAdaptiveCacheMaxSizeTooSmall            = errors.New("series-id-set-cache-max-size must be > series-id-set-cache-size")
	ErrSeriesIDSetCacheShrinkConservatismRange = errors.New("series-id-set-cache-shrink-conservatism must be a finite value >= 0.0")
	ErrSeriesIDSetCacheIdleTimeoutRange        = errors.New("series-id-set-cache-idle-timeout must be 0 (disabled) or at least 1m")
)

var SingleGenerationReasonText string = SingleGenerationReason()

// SingleGenerationReason outputs a log message for our single generation compaction
// when checked for full compaction.
// 1048576000 is a magic number for bytes per gigabyte.
func SingleGenerationReason() string {
	return fmt.Sprintf("not fully compacted and not idle because single generation with more than 2 files under %d GB and more than 1 file(s) under aggressive compaction points per block count (default: %d points)", int(MaxTSMFileSize/1048576000), DefaultAggressiveMaxPointsPerBlock)
}

// Config holds the configuration for the tsbd package.
type Config struct {
	Dir    string `toml:"dir"`
	Engine string `toml:"-"`
	Index  string `toml:"index-version"`

	// General WAL configuration options
	WALDir string `toml:"wal-dir"`

	// WALFsyncDelay is the amount of time that a write will wait before fsyncing.  A duration
	// greater than 0 can be used to batch up multiple fsync calls.  This is useful for slower
	// disks or when WAL write contention is seen.  A value of 0 fsyncs every write to the WAL.
	WALFsyncDelay toml.Duration `toml:"wal-fsync-delay"`

	// Enables unicode validation on series keys on write.
	ValidateKeys bool `toml:"validate-keys"`

	// When true, skips size validation on fields
	SkipFieldSizeValidation bool `toml:"skip-field-size-validation"`

	// Enables strict error handling. For example, forces SELECT INTO to err out on INF values.
	StrictErrorHandling bool `toml:"strict-error-handling"`

	// Query logging
	QueryLogEnabled bool `toml:"query-log-enabled"`

	// Compaction options for tsm1 (descriptions above with defaults)
	CacheMaxMemorySize             toml.Size     `toml:"cache-max-memory-size"`
	CacheSnapshotMemorySize        toml.Size     `toml:"cache-snapshot-memory-size"`
	CacheSnapshotWriteColdDuration toml.Duration `toml:"cache-snapshot-write-cold-duration"`
	CompactFullWriteColdDuration   toml.Duration `toml:"compact-full-write-cold-duration"`
	CompactThroughput              toml.Size     `toml:"compact-throughput"`
	CompactThroughputBurst         toml.Size     `toml:"compact-throughput-burst"`
	AggressivePointsPerBlock       toml.Size     `toml:"aggressive-points-per-block"`

	// Options for ingress metrics
	IngressMetricByMeasurement bool `toml:"ingress-metric-by-measurement-enabled"`
	IngressMetricByLogin       bool `toml:"ingress-metric-by-login-enabled"`

	// Limits

	// MaxSeriesPerDatabase is the maximum number of series a node can hold per database.
	// When this limit is exceeded, writes return a 'max series per database exceeded' error.
	// A value of 0 disables the limit. This limit only applies when using the "inmem" index.
	MaxSeriesPerDatabase int `toml:"max-series-per-database"`

	// MaxValuesPerTag is the maximum number of tag values a single tag key can have within
	// a measurement.  When the limit is execeeded, writes return an error.
	// A value of 0 disables the limit.
	MaxValuesPerTag int `toml:"max-values-per-tag"`

	// MaxConcurrentCompactions is the maximum number of concurrent level, full, and optimized compactions
	// that can be running at one time across all shards.  Compactions scheduled to run when the
	// limit is reached are blocked until a running compaction completes.  Snapshot compactions are
	// not affected by this limit.  A value of 0 limits compactions to runtime.GOMAXPROCS(0).
	MaxConcurrentCompactions int `toml:"max-concurrent-compactions"`

	// MaxConcurrentOptimizedCompactions is the maximum number of concurrent optimized compactions
	// that can be running across all shards. Optimized compactions scheduled to run when the limit
	// is reached are aborted, saving them for a later compaction run.
	MaxConcurrentOptimizedCompactions int `toml:"max-concurrent-optimized-compactions"`

	// MaxIndexLogFileSize is the threshold, in bytes, when an index write-ahead log file will
	// compact into an index file. Lower sizes will cause log files to be compacted more quickly
	// and result in lower heap usage at the expense of write throughput. Higher sizes will
	// be compacted less frequently, store more series in-memory, and provide higher write throughput.
	MaxIndexLogFileSize toml.Size `toml:"max-index-log-file-size"`

	// MaxConcurrentDeletes is the maximum number of simultaneous DELETE calls on a shard
	// The default is 1, which was the previous hard-coded value.
	MaxConcurrentDeletes int `toml:"max-concurrent-deletes"`

	// SeriesIDSetCacheSize is the number items that can be cached within the TSI index. TSI caching can help
	// with query performance when the same tag key/value predicates are commonly used on queries.
	// Setting series-id-set-cache-size to 0 disables the cache.
	SeriesIDSetCacheSize int `toml:"series-id-set-cache-size"`

	// SeriesIDSetCacheMaxSize is the upper bound on adaptive growth of the
	// TSI series-id-set cache. When set to a value greater than
	// SeriesIDSetCacheSize and SeriesIDSetCacheTargetHitRate is also set,
	// the cache will grow (doubling) past its initial size up to this
	// ceiling whenever the observed hit rate falls below the target while
	// the cache is evicting. A value of 0 disables adaptive sizing.
	SeriesIDSetCacheMaxSize int `toml:"series-id-set-cache-max-size"`

	// SeriesIDSetCacheTargetHitRate is the desired Get hit rate for the
	// TSI series-id-set cache, expressed as a fraction in (0.0, 1.0).
	// When set together with SeriesIDSetCacheMaxSize, the cache grows
	// adaptively until either the target rate is met or the max size is
	// reached. A value of 0.0 disables adaptive sizing. A value of 1.0 is
	// rejected: it is unachievable (the cache would never stop growing or
	// shrinking toward it).
	SeriesIDSetCacheTargetHitRate float64 `toml:"series-id-set-cache-target-hit-rate"`

	// SeriesIDSetCacheShrinkConservatism sets the TSI series-id-set cache's
	// adaptive shrink-gate strictness, expressed as the number of standard
	// deviations below the at-target eviction count's mean at which the gate
	// sits. The eviction count over an m-Get window at hit rate T is approximately
	// Binomial(m, 1-T) with mean μ = m·(1-T) and variance σ² = m·T·(1-T); the
	// gate admits shrink when observed evictions are below μ − conservatism·σ.
	// Values >= 0.0 are accepted; higher values demand a wider statistical margin
	// before shrinking (more memory-retaining, more anti-oscillation). The
	// default is DefaultSeriesIDSetCacheShrinkConservatism (2.5) — conservative
	// because the binomial model assumes independent misses, while real cache
	// access is correlated, so the true at-target distribution is wider than σ
	// here. Validation rejects NaN, ±Inf, and values < 0.0.
	SeriesIDSetCacheShrinkConservatism float64 `toml:"series-id-set-cache-shrink-conservatism"`

	// SeriesIDSetCacheIdleTimeout bounds how long an adaptive TSI series-id-set
	// cache keeps capacity it grew into once reads stop. When a shard's cache
	// has served no reads for this long, one shrink step runs (unused headroom
	// dropped, or up to half the cache / 8192 least-recently-used entries
	// shed), then one more every quarter of this duration while reads stay
	// absent, until capacity is back at SeriesIDSetCacheSize. The cache re-grows
	// on demand. A value of 0 disables idle shrinking; otherwise the minimum
	// is MinSeriesIDSetCacheIdleTimeout (1m). Ignored unless adaptive sizing is
	// enabled. The default is DefaultSeriesIDSetCacheIdleTimeout (2h).
	SeriesIDSetCacheIdleTimeout toml.Duration `toml:"series-id-set-cache-idle-timeout"`

	// SeriesFileMaxConcurrentSnapshotCompactions is the maximum number of concurrent snapshot compactions
	// that can be running at one time across all series partitions in a database. Snapshots scheduled
	// to run when the limit is reached are blocked until a running snaphsot completes.  Only snapshot
	// compactions are affected by this limit. A value of 0 limits snapshot compactions to the lesser of
	// 8 (series file partition quantity) and runtime.GOMAXPROCS(0).
	SeriesFileMaxConcurrentSnapshotCompactions int `toml:"series-file-max-concurrent-snapshot-compactions"`

	TraceLoggingEnabled bool `toml:"trace-logging-enabled"`

	// TSMWillNeed controls whether we hint to the kernel that we intend to
	// page in mmap'd sections of TSM files. This setting defaults to off, as it has
	// been found to be problematic in some cases. It may help users who have
	// slow disks.
	TSMWillNeed bool `toml:"tsm-use-madv-willneed"`

	// TarStreamBufferSize is the size of tar buffer window size in bytes while running tar
	// streaming operations such as renaming and copying tar files during backups.
	// The default value is 1MB. This should only change if backups are having performance issues.
	TarStreamBufferSize toml.SSize `toml:"tar-stream-buffer-size"`
}

// NewConfig returns the default configuration for tsdb.
func NewConfig() Config {
	return Config{
		Engine: DefaultEngine,
		Index:  DefaultIndex,

		StrictErrorHandling: false,
		QueryLogEnabled:     true,

		CacheMaxMemorySize:             toml.Size(DefaultCacheMaxMemorySize),
		CacheSnapshotMemorySize:        toml.Size(DefaultCacheSnapshotMemorySize),
		CacheSnapshotWriteColdDuration: toml.Duration(DefaultCacheSnapshotWriteColdDuration),
		CompactFullWriteColdDuration:   toml.Duration(DefaultCompactFullWriteColdDuration),
		CompactThroughput:              toml.Size(DefaultCompactThroughput),
		CompactThroughputBurst:         toml.Size(DefaultCompactThroughputBurst),
		AggressivePointsPerBlock:       toml.Size(DefaultAggressiveMaxPointsPerBlock),

		MaxSeriesPerDatabase:     DefaultMaxSeriesPerDatabase,
		MaxValuesPerTag:          DefaultMaxValuesPerTag,
		MaxConcurrentCompactions: DefaultMaxConcurrentCompactions,
		MaxConcurrentDeletes:     DefaultMaxConcurrentDeletes,

		MaxIndexLogFileSize:                toml.Size(DefaultMaxIndexLogFileSize),
		SeriesIDSetCacheSize:               DefaultSeriesIDSetCacheSize,
		SeriesIDSetCacheShrinkConservatism: DefaultSeriesIDSetCacheShrinkConservatism,
		SeriesIDSetCacheIdleTimeout:        toml.Duration(DefaultSeriesIDSetCacheIdleTimeout),

		SeriesFileMaxConcurrentSnapshotCompactions: DefaultSeriesFileMaxConcurrentSnapshotCompactions,

		TraceLoggingEnabled: false,
		TSMWillNeed:         false,

		TarStreamBufferSize: DefaultTarStreamBufferSize,
	}
}

// Validate validates the configuration hold by c.
func (c *Config) Validate() error {
	if c.Dir == "" {
		return errors.New("Data.Dir must be specified")
	} else if c.WALDir == "" {
		return errors.New("Data.WALDir must be specified")
	}

	if c.MaxConcurrentCompactions < 0 {
		return errors.New("max-concurrent-compactions must be non-negative")
	}

	if c.MaxConcurrentDeletes <= 0 {
		return errors.New("max-concurrent-deletes must be positive")
	}

	if c.SeriesIDSetCacheSize < 0 {
		return errors.New("series-id-set-cache-size must be non-negative")
	}

	if c.SeriesIDSetCacheMaxSize < 0 {
		return ErrSeriesIDSetCacheMaxSizeNegative
	}
	// Positive range test so NaN (for which both `<` and `>=` are false) is
	// rejected rather than passing as if in range.
	if !(c.SeriesIDSetCacheTargetHitRate >= 0 && c.SeriesIDSetCacheTargetHitRate < 1) {
		return ErrSeriesIDSetCacheTargetHitRateRange
	}
	adaptiveMax := c.SeriesIDSetCacheMaxSize > 0
	adaptiveTarget := c.SeriesIDSetCacheTargetHitRate > 0
	if adaptiveMax != adaptiveTarget {
		return ErrAdaptiveCacheSizingPairing
	}
	if adaptiveMax {
		if c.SeriesIDSetCacheSize <= 0 {
			return ErrAdaptiveCacheSizingRequiresCacheSize
		}
		if c.SeriesIDSetCacheMaxSize <= c.SeriesIDSetCacheSize {
			return ErrAdaptiveCacheMaxSizeTooSmall
		}
	}
	// Positive-form check so NaN and ±Inf are both rejected (each comparison is
	// false for NaN; +Inf fails the upper bound; -Inf fails the lower bound).
	if !(c.SeriesIDSetCacheShrinkConservatism >= 0 && c.SeriesIDSetCacheShrinkConservatism < math.Inf(1)) {
		return ErrSeriesIDSetCacheShrinkConservatismRange
	}
	// Validated whether or not adaptive sizing is enabled, but only consulted
	// when it is: the default is non-zero and adaptive sizing is off by default,
	// so pairing it with adaptive sizing here would reject the default config.
	// 0 disables; negative and sub-minimum values are both rejected.
	if d := time.Duration(c.SeriesIDSetCacheIdleTimeout); d != 0 && d < MinSeriesIDSetCacheIdleTimeout {
		return ErrSeriesIDSetCacheIdleTimeoutRange
	}

	if c.SeriesFileMaxConcurrentSnapshotCompactions < 0 {
		return errors.New("series-file-max-concurrent-compactions must be non-negative")
	}

	valid := false
	for _, e := range RegisteredEngines() {
		if e == c.Engine {
			valid = true
			break
		}
	}
	if !valid {
		return fmt.Errorf("unrecognized engine %s", c.Engine)
	}

	valid = false
	for _, e := range RegisteredIndexes() {
		if e == c.Index {
			valid = true
			break
		}
	}
	if !valid {
		return fmt.Errorf("unrecognized index %s", c.Index)
	}

	if int64(c.TarStreamBufferSize) <= 0 {
		return fmt.Errorf("tar-stream-buffer-size cannot be %d, value must be greater than zero and non-negative", c.TarStreamBufferSize)
	}

	// Verify sizes consumed as int/int64 on callers fit their target types.
	// These are uint64 on disk but are passed to rate limiters (int) and the
	// tsi1 log file writer (int64); an oversized config value would otherwise
	// silently wrap to a negative number and disable rate limiting or corrupt
	// log file accounting.
	if _, err := c.CompactThroughput.ToInt(); err != nil {
		return fmt.Errorf("compact-throughput: %w", err)
	}
	if _, err := c.CompactThroughputBurst.ToInt(); err != nil {
		return fmt.Errorf("compact-throughput-burst: %w", err)
	}
	if _, err := c.AggressivePointsPerBlock.ToInt(); err != nil {
		return fmt.Errorf("aggressive-points-per-block: %w", err)
	}
	if _, err := c.MaxIndexLogFileSize.ToInt64(); err != nil {
		return fmt.Errorf("max-index-log-file-size: %w", err)
	}

	return nil
}

// Diagnostics returns a diagnostics representation of a subset of the Config.
func (c Config) Diagnostics() (*diagnostics.Diagnostics, error) {
	return diagnostics.RowFromMap(map[string]interface{}{
		"dir":                                     c.Dir,
		"wal-dir":                                 c.WALDir,
		"wal-fsync-delay":                         c.WALFsyncDelay,
		"strict-error-handling":                   c.StrictErrorHandling,
		"cache-max-memory-size":                   c.CacheMaxMemorySize,
		"cache-snapshot-memory-size":              c.CacheSnapshotMemorySize,
		"cache-snapshot-write-cold-duration":      c.CacheSnapshotWriteColdDuration,
		"compact-full-write-cold-duration":        c.CompactFullWriteColdDuration,
		"max-series-per-database":                 c.MaxSeriesPerDatabase,
		"max-values-per-tag":                      c.MaxValuesPerTag,
		"max-concurrent-compactions":              c.MaxConcurrentCompactions,
		"max-index-log-file-size":                 c.MaxIndexLogFileSize,
		"series-id-set-cache-size":                c.SeriesIDSetCacheSize,
		"series-id-set-cache-max-size":            c.SeriesIDSetCacheMaxSize,
		"series-id-set-cache-target-hit-rate":     c.SeriesIDSetCacheTargetHitRate,
		"series-id-set-cache-shrink-conservatism": c.SeriesIDSetCacheShrinkConservatism,
		"series-id-set-cache-idle-timeout":        c.SeriesIDSetCacheIdleTimeout,
		"series-file-max-concurrent-compactions":  c.SeriesFileMaxConcurrentSnapshotCompactions,
		"aggressive-points-per-block":             c.AggressivePointsPerBlock,
		"compact-throughput":                      c.CompactThroughput,
		"compact-throughput-burst":                c.CompactThroughputBurst,
	}), nil
}
