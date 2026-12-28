package mcp

import (
	"path/filepath"
	"sync"

	"github.com/fsnotify/fsnotify"

	"github.com/flipped0119/codex-mcp/internal/config"
)

// configWatcher monitors ~/.codex/config.toml's parent directory via fsnotify
// (handling atomic save/rename and mtime updates) and triggers onChange whenever
// the config fingerprint changes.
type configWatcher struct {
	mu       sync.Mutex
	started  bool
	stopped  bool
	watcher  *fsnotify.Watcher
	stopCh   chan struct{}
	doneCh   chan struct{}
	lastFP   string
	cfgPath  string
	onChange func()
}

func newConfigWatcher(onChange func()) *configWatcher {
	return &configWatcher{onChange: onChange}
}

func (w *configWatcher) Start() {
	w.mu.Lock()
	if w.started || w.stopped {
		w.mu.Unlock()
		return
	}
	cfgPath := filepath.Clean(config.CodexConfigFile())
	cfgBase := filepath.Base(cfgPath)
	dir := filepath.Dir(cfgPath)

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		w.mu.Unlock()
		return
	}
	if err := fsw.Add(dir); err != nil {
		_ = fsw.Close()
		w.mu.Unlock()
		return
	}

	w.started = true
	w.watcher = fsw
	w.cfgPath = cfgPath
	w.lastFP = config.GetConfigFingerprint(cfgPath)
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	w.stopCh = stopCh
	w.doneCh = doneCh
	w.mu.Unlock()

	go func() {
		defer close(doneCh)
		for {
			select {
			case <-stopCh:
				return
			case ev, ok := <-fsw.Events:
				if !ok {
					return
				}
				if filepath.Base(ev.Name) != cfgBase {
					continue
				}
				next := config.GetConfigFingerprint(cfgPath)
				w.mu.Lock()
				changed := next != w.lastFP
				if changed {
					w.lastFP = next
				}
				w.mu.Unlock()
				if changed && w.onChange != nil {
					w.onChange()
				}
			case _, ok := <-fsw.Errors:
				if !ok {
					return
				}
			}
		}
	}()
}

func (w *configWatcher) Stop() {
	w.mu.Lock()
	w.stopped = true
	if !w.started {
		w.mu.Unlock()
		return
	}
	w.started = false
	stopCh := w.stopCh
	doneCh := w.doneCh
	fsw := w.watcher
	w.stopCh = nil
	w.doneCh = nil
	w.watcher = nil
	w.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	if fsw != nil {
		_ = fsw.Close()
	}
	if doneCh != nil {
		<-doneCh
	}
}
