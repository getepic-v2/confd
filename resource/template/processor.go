package template

import (
	"fmt"
	clientv3 "go.etcd.io/etcd/client/v3"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/Epic/confd/log"
	util "github.com/Epic/confd/util"
)

type Processor interface {
	Process()
}

func Process(config Config) error {
	ts, err := getTemplateResources(config)
	if err != nil {
		return err
	}
	return process(ts)
}

func FailureProcess(config Config) error {
	ts, err := getTemplateResources(config)
	if err != nil {
		return err
	}

	for _, t := range ts {
		vars := make(map[string]string)
		if err := t.process(vars); err != nil {
			log.Error("Error while processing failure case for template %s", err.Error())
		}
	}

	return nil
}

func process(ts []*TemplateResource) error {
	var lastErr error
	var connErr error
	for n, t := range ts {
		log.Debug("Retrieving keys from store, key prefix set to " + t.Prefix)
		vars, err := t.storeClient.GetValues(util.AppendPrefix(t.Prefix, t.Keys))
		if err != nil {
			log.Error("Got an error while fetching vars map from store: %v", err.Error())
			if connErr == nil && clientv3.IsConnCanceled(err) {
				connErr = err
			}
		}

		log.Debug("Got the following vars map from store: %v", vars)
		if err := t.process(vars); err != nil {
			log.Error(err.Error())
			lastErr = err
		}

		if (n == (len(ts) - 1)) && connErr != nil && clientv3.IsConnCanceled(connErr) {
			if err = t.storeClient.Reconnect(); err != nil {
				lastErr = err
			}
		}
	}

	return lastErr
}

type intervalProcessor struct {
	config   Config
	stopChan chan bool
	doneChan chan bool
	errChan  chan error
	interval int
}

func IntervalProcessor(config Config, stopChan, doneChan chan bool, errChan chan error, interval int) Processor {
	return &intervalProcessor{config, stopChan, doneChan, errChan, interval}
}

func (p *intervalProcessor) Process() {
	defer close(p.doneChan)
	for {
		ts, err := getTemplateResources(p.config)
		if err != nil {
			log.Fatal(err.Error())
			break
		}
		process(ts)
		select {
		case <-p.stopChan:
			break
		case <-time.After(time.Duration(p.interval) * time.Second):
			continue
		}
	}
}

type watchProcessor struct {
	config   Config
	stopChan chan bool
	doneChan chan bool
	errChan  chan error
	wg       sync.WaitGroup
}

func WatchProcessor(config Config, stopChan, doneChan chan bool, errChan chan error) Processor {
	var wg sync.WaitGroup
	return &watchProcessor{config, stopChan, doneChan, errChan, wg}
}

func (p *watchProcessor) Process() {
	defer close(p.doneChan)
	ts, err := getTemplateResources(p.config)
	if err != nil {
		log.Fatal(err.Error())
		return
	}
	for _, t := range ts {
		t := t
		p.wg.Add(1)
		go p.monitorPrefix(t)
	}
	p.wg.Wait()
}

func (p *watchProcessor) monitorPrefix(t *TemplateResource) {
	defer p.wg.Done()
	keys := util.AppendPrefix(t.Prefix, t.Keys)
	for {
		index, err := t.storeClient.WatchPrefix(t.Prefix, keys, t.lastIndex, t.lastMaxIndex, p.stopChan)
		if err != nil {
			p.errChan <- err
			// Prevent backend errors from consuming all resources.
			time.Sleep(time.Second * 2)
			continue
		}

		log.Debug("Last index: %d, current index: %d", t.lastIndex, index)
		if t.lastIndex == index {
			continue
		}

		vars := make(map[string]string)
		if index != 0 {
			log.Debug("Retrieving keys from store, key prefix set to " + t.Prefix)
			vars, err = t.storeClient.GetValues(util.AppendPrefix(t.Prefix, t.Keys))
			if err != nil {
				log.Error("Got an error while fetching vars map from store: %v", err.Error())
				t.storeClient.Reconnect()
				continue
			}
		}

		t.lastMaxIndex = uint64(math.Max(float64(index), float64(t.lastMaxIndex)))
		t.lastMaxIndex = uint64(math.Max(float64(t.lastIndex), float64(t.lastMaxIndex)))
		t.lastIndex = index

		log.Debug("Last vars: %v, current vars: %v, continuing on equal", t.lastVars, vars)
		if reflect.DeepEqual(t.lastVars, vars) {
			continue
		}

		t.lastVars = vars
		if err := t.process(vars); err != nil {
			p.errChan <- err
		}
	}
}

func getTemplateResources(config Config) ([]*TemplateResource, error) {
	var lastError error
	templates := make([]*TemplateResource, 0)
	log.Debug("Loading template resources from confdir " + config.ConfDir)
	if !util.IsFileExist(config.ConfDir) {
		log.Warning(fmt.Sprintf("Cannot load template resources: confdir '%s' does not exist", config.ConfDir))
		return nil, nil
	}
	paths, err := util.RecursiveFilesLookup(config.ConfigDir, "*toml")
	if err != nil {
		return nil, err
	}

	if len(paths) < 1 {
		log.Warning("Found no templates")
	}

	for _, p := range paths {
		log.Debug(fmt.Sprintf("Found template: %s", p))
		t, err := NewTemplateResource(p, config)
		if err != nil {
			lastError = err
			continue
		}
		templates = append(templates, t)
	}
	return templates, lastError
}
