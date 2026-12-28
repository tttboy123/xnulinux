// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ShaderCacheManifest records immutable metadata for a frozen read-only base shader cache version.
type ShaderCacheManifest struct {
	Version       string    `json:"version"`
	DriverVersion string    `json:"driver_version,omitempty"`
	ImageTag      string    `json:"image_tag,omitempty"`
	SourceSandbox uint64    `json:"source_sandbox,omitempty"`
	FileCount     int       `json:"file_count"`
	TotalBytes    int64     `json:"total_bytes"`
	SHA256        string    `json:"sha256"`
	CreatedAt     time.Time `json:"created_at"`
}

type CacheStatus struct {
	ActiveBaseDir    string               `json:"active_base_dir"`
	ActiveVersion    string               `json:"active_version,omitempty"`
	Manifest         *ShaderCacheManifest `json:"manifest,omitempty"`
	Versions         []string             `json:"versions"`
	DeltaRoot        string               `json:"delta_root"`
	DeltaMaxMB       uint64               `json:"delta_max_mb"`
	TotalDeltaBytes  int64                `json:"total_delta_bytes"`
	DeltaDirCount    int                  `json:"delta_dir_count"`
	GCReclaimedBytes uint64               `json:"gc_reclaimed_bytes_total"`
	GCRuns           uint64               `json:"gc_runs_total"`
}

// ShaderCacheManager manages versioned read-only base shader caches (with atomic "current"
// symlink switching) and enforces per-sandbox private delta cache quotas & orphan GC.
type ShaderCacheManager struct {
	mu            sync.Mutex
	staticBaseDir string // fallback if versioned root is not configured
	baseRoot      string // <stateDir>/shader-cache/base
	deltaRoot     string // <stateDir>/overlays
	deltaMaxBytes int64
	reclaimed     atomic.Uint64
	gcRuns        atomic.Uint64
	lastDeltaTot  atomic.Int64
}

func NewShaderCacheManager(staticBaseDir, stateDir string, deltaMaxMB uint64) (*ShaderCacheManager, error) {
	if deltaMaxMB == 0 {
		deltaMaxMB = 128
	}
	baseRoot := filepath.Join(stateDir, "shader-cache", "base")
	deltaRoot := filepath.Join(stateDir, "overlays")
	if err := os.MkdirAll(baseRoot, 0755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(deltaRoot, 0755); err != nil {
		return nil, err
	}
	return &ShaderCacheManager{
		staticBaseDir: staticBaseDir,
		baseRoot:      baseRoot,
		deltaRoot:     deltaRoot,
		deltaMaxBytes: int64(deltaMaxMB) << 20,
	}, nil
}

// ActiveBaseDir returns the current read-only base shader cache directory to pass to workers.
// Prefers atomic versioned symlink <baseRoot>/current if present, otherwise falls back to --base-cache.
func (m *ShaderCacheManager) ActiveBaseDir() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := filepath.Join(m.baseRoot, "current")
	if target, err := filepath.EvalSymlinks(cur); err == nil {
		if st, err := os.Stat(target); err == nil && st.IsDir() {
			return target
		}
	}
	return m.staticBaseDir
}

func sanitizeVersionName(v string) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" || v == "current" || strings.Contains(v, "/") || strings.Contains(v, "..") {
		return "", errors.New("invalid cache version name")
	}
	for _, r := range v {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.') {
			return "", fmt.Errorf("invalid character %q in cache version", r)
		}
	}
	return v, nil
}

func copyDirRegularFiles(src, dst string) (int, int64, string, error) {
	if err := os.MkdirAll(dst, 0755); err != nil {
		return 0, 0, "", err
	}
	h := sha256.New()
	var files int
	var total int64
	var rels []string

	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		// Skip SQLite WAL/SHM transient lock files when freezing immutable RO base
		base := filepath.Base(path)
		if strings.HasSuffix(base, "-wal") || strings.HasSuffix(base, "-shm") || strings.HasSuffix(base, "-journal") {
			return nil
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		rels = append(rels, rel)
		return nil
	})
	if err != nil {
		return 0, 0, "", err
	}
	sort.Strings(rels)

	for _, rel := range rels {
		srcPath := filepath.Join(src, rel)
		dstPath := filepath.Join(dst, rel)
		if err := os.MkdirAll(filepath.Dir(dstPath), 0755); err != nil {
			return 0, 0, "", err
		}
		in, err := os.Open(srcPath)
		if err != nil {
			return 0, 0, "", err
		}
		out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0444)
		if err != nil {
			_ = in.Close()
			return 0, 0, "", err
		}
		n, err := io.Copy(io.MultiWriter(out, h), in)
		_ = in.Close()
		cerr := out.Close()
		if err != nil {
			return 0, 0, "", err
		}
		if cerr != nil {
			return 0, 0, "", cerr
		}
		_, _ = h.Write([]byte(rel))
		files++
		total += n
	}
	return files, total, hex.EncodeToString(h.Sum(nil)), nil
}

// FreezeVersion snapshots srcDir into <baseRoot>/<version>, writes manifest.json,
// locks all files & directories read-only, and atomically flips <baseRoot>/current.
func (m *ShaderCacheManager) FreezeVersion(srcDir, version, driverVer, imageTag string, sourceSandbox uint64) (ShaderCacheManifest, error) {
	ver, err := sanitizeVersionName(version)
	if err != nil {
		return ShaderCacheManifest{}, err
	}
	st, err := os.Stat(srcDir)
	if err != nil || !st.IsDir() {
		return ShaderCacheManifest{}, fmt.Errorf("source cache dir %s not found", srcDir)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	tmpDir := filepath.Join(m.baseRoot, ".staging-"+ver+"-"+fmt.Sprintf("%d", time.Now().UnixNano()))
	finalDir := filepath.Join(m.baseRoot, ver)
	_ = os.RemoveAll(tmpDir)

	files, totalBytes, digest, err := copyDirRegularFiles(srcDir, tmpDir)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return ShaderCacheManifest{}, err
	}
	if files == 0 {
		_ = os.RemoveAll(tmpDir)
		return ShaderCacheManifest{}, errors.New("source shader cache is empty")
	}

	manifest := ShaderCacheManifest{
		Version:       ver,
		DriverVersion: driverVer,
		ImageTag:      imageTag,
		SourceSandbox: sourceSandbox,
		FileCount:     files,
		TotalBytes:    totalBytes,
		SHA256:        digest,
		CreatedAt:     time.Now().UTC(),
	}
	mb, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mb, 0444); err != nil {
		_ = os.RemoveAll(tmpDir)
		return ShaderCacheManifest{}, err
	}

	// Lock directories read-only (0555) so workers can never mutate or lock the shared base
	_ = filepath.WalkDir(tmpDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(path, 0555)
		} else {
			_ = os.Chmod(path, 0444)
		}
		return nil
	})

	// Immutable version safety: never delete an existing version that live workers may be reading
	if _, err := os.Stat(finalDir); err == nil {
		_ = unlockAndRemoveAll(tmpDir)
		return ShaderCacheManifest{}, fmt.Errorf("cache version %q already exists; freeze a new version name", ver)
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		_ = unlockAndRemoveAll(tmpDir)
		return ShaderCacheManifest{}, err
	}

	// Atomic symlink flip: create temp symlink and rename over "current"
	tmpLink := filepath.Join(m.baseRoot, fmt.Sprintf(".current-tmp-%d", time.Now().UnixNano()))
	curLink := filepath.Join(m.baseRoot, "current")
	_ = os.Remove(tmpLink)
	if err := os.Symlink(ver, tmpLink); err != nil {
		return ShaderCacheManifest{}, err
	}
	if err := os.Rename(tmpLink, curLink); err != nil {
		_ = os.Remove(tmpLink)
		return ShaderCacheManifest{}, err
	}
	return manifest, nil
}

func unlockAndRemoveAll(dir string) error {
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(path, 0755)
		} else {
			_ = os.Chmod(path, 0644)
		}
		return nil
	})
	return os.RemoveAll(dir)
}

func dirSizeBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

// RunGC reaps orphaned sandbox delta cache directories (not in activeDirs) and trims
// oversized active delta directories exceeding deltaMaxBytes (deleting oldest files first).
func (m *ShaderCacheManager) RunGC(activeDirs map[string]bool) (uint64, int64) {
	return m.RunGCWithGrace(activeDirs, 0)
}

func isProtectedCacheDBFile(name string) bool {
	return strings.HasSuffix(name, ".db") || strings.HasSuffix(name, ".sqlite") ||
		strings.HasSuffix(name, ".sqlite3") || strings.HasSuffix(name, "-wal") ||
		strings.HasSuffix(name, "-shm") || strings.HasSuffix(name, "-journal")
}

func (m *ShaderCacheManager) RunGCWithGrace(activeDirs map[string]bool, minOrphanAge time.Duration) (uint64, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var reclaimed uint64
	var remainingTotal int64

	entries, err := os.ReadDir(m.deltaRoot)
	if err != nil {
		return 0, 0
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		full := filepath.Join(m.deltaRoot, e.Name())
		sz := dirSizeBytes(full)
		if !activeDirs[full] {
			if minOrphanAge > 0 {
				if info, ierr := e.Info(); ierr == nil && time.Since(info.ModTime()) < minOrphanAge {
					remainingTotal += sz
					continue
				}
			}
			if err := os.RemoveAll(full); err == nil {
				reclaimed += uint64(sz)
				continue
			}
		}
		// Enforce per-sandbox delta cap on active overlays by evicting oldest non-db files
		if m.deltaMaxBytes > 0 && sz > m.deltaMaxBytes {
			type fentry struct {
				path  string
				size  int64
				mtime time.Time
			}
			var files []fentry
			_ = filepath.WalkDir(full, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() || isProtectedCacheDBFile(d.Name()) {
					return nil
				}
				if info, err := d.Info(); err == nil {
					files = append(files, fentry{path: path, size: info.Size(), mtime: info.ModTime()})
				}
				return nil
			})
			sort.Slice(files, func(i, j int) bool { return files[i].mtime.Before(files[j].mtime) })
			for _, f := range files {
				if sz <= m.deltaMaxBytes {
					break
				}
				if err := os.Remove(f.path); err == nil {
					sz -= f.size
					reclaimed += uint64(f.size)
				}
			}
		}
		remainingTotal += sz
	}

	m.reclaimed.Add(reclaimed)
	m.gcRuns.Add(1)
	m.lastDeltaTot.Store(remainingTotal)
	return reclaimed, remainingTotal
}

func (m *ShaderCacheManager) Status() CacheStatus {
	active := m.ActiveBaseDir()
	m.mu.Lock()
	defer m.mu.Unlock()

	st := CacheStatus{
		ActiveBaseDir:    active,
		DeltaRoot:        m.deltaRoot,
		DeltaMaxMB:       uint64(m.deltaMaxBytes >> 20),
		GCReclaimedBytes: m.reclaimed.Load(),
		GCRuns:           m.gcRuns.Load(),
	}
	if curTarget, err := os.Readlink(filepath.Join(m.baseRoot, "current")); err == nil {
		st.ActiveVersion = curTarget
	}
	if active != "" {
		if mb, err := os.ReadFile(filepath.Join(active, "manifest.json")); err == nil {
			var man ShaderCacheManifest
			if json.Unmarshal(mb, &man) == nil {
				st.Manifest = &man
			}
		}
	}
	if entries, err := os.ReadDir(m.baseRoot); err == nil {
		for _, e := range entries {
			if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
				st.Versions = append(st.Versions, e.Name())
			}
		}
		sort.Strings(st.Versions)
	}
	if entries, err := os.ReadDir(m.deltaRoot); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				st.DeltaDirCount++
				st.TotalDeltaBytes += dirSizeBytes(filepath.Join(m.deltaRoot, e.Name()))
			}
		}
	}
	m.lastDeltaTot.Store(st.TotalDeltaBytes)
	return st
}
