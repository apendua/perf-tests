/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package prometheus

import (
	"context"
	"io/fs"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/perf-tests/clusterloader2/pkg/config"
)

func TestPrometheusCRDsMatchManifests(t *testing.T) {
	manifests, err := fs.Glob(manifestsFS, crdManifests)
	if err != nil {
		t.Fatalf("fs.Glob(%q) error = %v", crdManifests, err)
	}
	templateProvider := config.NewTemplateProvider(manifestsFS)
	var manifestCRDs []string
	for _, m := range manifests {
		objs, err := templateProvider.TemplateToObjects(m, nil)
		if err != nil {
			t.Fatalf("TemplateToObjects(%q) error = %v", m, err)
		}
		for _, obj := range objs {
			if obj.GetKind() == "CustomResourceDefinition" {
				manifestCRDs = append(manifestCRDs, obj.GetName())
			}
		}
	}
	slices.Sort(manifestCRDs)

	want := slices.Clone(prometheusCRDs)
	slices.Sort(want)

	if !slices.Equal(manifestCRDs, want) {
		t.Errorf("prometheusCRDs = %v, manifests define %v", want, manifestCRDs)
	}
}

func makeUnstructuredCRD(name string, established bool) *unstructured.Unstructured {
	conditions := []interface{}{
		map[string]interface{}{
			"type":   "NamesAccepted",
			"status": "True",
		},
	}
	if established {
		conditions = append(conditions, map[string]interface{}{
			"type":   "Established",
			"status": "True",
		})
	}
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata": map[string]interface{}{
				"name": name,
			},
			"status": map[string]interface{}{
				"conditions": conditions,
			},
		},
	}
}

func TestWaitForCRDsEstablished(t *testing.T) {
	crdName := "prometheuses.monitoring.coreos.com"
	dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), makeUnstructuredCRD(crdName, false))

	var getCalls atomic.Int32
	dynClient.PrependReactor("get", "customresourcedefinitions", func(action k8stesting.Action) (bool, runtime.Object, error) {
		established := getCalls.Add(1) >= 2
		return true, makeUnstructuredCRD(crdName, established), nil
	})

	err := waitForCRDsEstablished(context.Background(), dynClient, []string{crdName}, 10*time.Millisecond, time.Second)
	if err != nil {
		t.Fatalf("waitForCRDsEstablished() unexpected error: %v", err)
	}
	if got := getCalls.Load(); got != 2 {
		t.Errorf("expected 2 polls (unestablished -> established), got %d", got)
	}
}

func TestWaitForCRDsEstablishedTimeout(t *testing.T) {
	crdName := "prometheuses.monitoring.coreos.com"
	dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), makeUnstructuredCRD(crdName, false))

	err := waitForCRDsEstablished(context.Background(), dynClient, []string{crdName}, 10*time.Millisecond, 50*time.Millisecond)
	if err == nil {
		t.Fatalf("expected timeout error, got nil")
	}
	if !strings.Contains(err.Error(), crdName+" is not yet Established") {
		t.Errorf("expected error to mention unestablished CRD, got: %v", err)
	}
}

func TestGrafanaManifestsSeparateFromCore(t *testing.T) {
	coreFiles, err := fs.Glob(manifestsFS, coreManifests)
	if err != nil {
		t.Fatalf("fs.Glob(%q) error = %v", coreManifests, err)
	}
	for _, f := range coreFiles {
		if strings.HasPrefix(f, "grafana-") {
			t.Errorf("coreManifests unexpectedly matched grafana manifest %q", f)
		}
	}

	grafanaFiles, err := fs.Glob(manifestsFS, grafanaManifests)
	if err != nil {
		t.Fatalf("fs.Glob(%q) error = %v", grafanaManifests, err)
	}
	if len(grafanaFiles) == 0 {
		t.Fatalf("fs.Glob(%q) matched no files", grafanaManifests)
	}

	templateProvider := config.NewTemplateProvider(manifestsFS)
	for _, f := range grafanaFiles {
		objs, err := templateProvider.TemplateToObjects(f, nil)
		if err != nil {
			t.Errorf("TemplateToObjects(%q) error = %v", f, err)
			continue
		}
		if len(objs) == 0 {
			t.Errorf("TemplateToObjects(%q) returned 0 objects", f)
		}
	}
}

func countServiceMonitors(t *testing.T, glob string) int {
	t.Helper()
	files, err := fs.Glob(manifestsFS, glob)
	if err != nil {
		t.Fatalf("fs.Glob(%q) error = %v", glob, err)
	}
	templateProvider := config.NewTemplateProvider(manifestsFS)
	count := 0
	for _, f := range files {
		objs, err := templateProvider.TemplateToObjects(f, map[string]interface{}{"Nodes": 100})
		if err != nil {
			t.Fatalf("TemplateToObjects(%q) error = %v", f, err)
		}
		for _, obj := range objs {
			if obj.GetKind() == "ServiceMonitor" {
				count++
			}
		}
	}
	return count
}

func TestExpectedCoreTargets(t *testing.T) {
	coreSMs := countServiceMonitors(t, coreManifests)
	grafanaSMs := countServiceMonitors(t, grafanaManifests)
	if coreSMs != 2 {
		t.Errorf("coreManifests ServiceMonitor count = %d, want 2", coreSMs)
	}
	if grafanaSMs != 1 {
		t.Errorf("grafanaManifests ServiceMonitor count = %d, want 1", grafanaSMs)
	}
	if got := expectedCoreTargets(true); got != coreSMs+grafanaSMs+1 {
		t.Errorf("expectedCoreTargets(true) = %d, want %d", got, coreSMs+grafanaSMs+1)
	}
	if got := expectedCoreTargets(false); got != coreSMs+1 {
		t.Errorf("expectedCoreTargets(false) = %d, want %d", got, coreSMs+1)
	}
}
