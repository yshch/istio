// Copyright Istio Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package workloadtrustbundle

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	meshconfig "istio.io/api/mesh/v1alpha1"
	"istio.io/istio/pilot/pkg/features"
	"istio.io/istio/pilot/pkg/trustbundle"
	meshwatcher "istio.io/istio/pkg/config/mesh/meshwatcher"
	"istio.io/istio/pkg/kube"
	"istio.io/istio/pkg/kube/kclient"
	"istio.io/istio/pkg/kube/namespace"
	"istio.io/istio/pkg/test"
	"istio.io/istio/pkg/test/env"
	"istio.io/istio/pkg/test/util/retry"
)

func TestController(t *testing.T) {
	client := kube.NewFakeClient()
	t.Cleanup(client.Shutdown)
	stop := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
	})
	root, err := os.ReadFile(filepath.Join(env.IstioSrc, "samples/certs/root-cert.pem"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(filepath.Join(env.IstioSrc, "samples/certs/ca-cert.pem"))
	if err != nil {
		t.Fatal(err)
	}
	bundle := trustbundle.NewTrustBundle(nil, meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{}))
	update := func(cert string) {
		t.Helper()
		if err := bundle.UpdateTrustAnchor(&trustbundle.TrustAnchorUpdate{
			Source:            trustbundle.SourceMeshConfig,
			TrustAnchorConfig: trustbundle.TrustAnchorConfig{Certs: []string{cert}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	update(string(root))
	c := NewController(client, bundle)
	client.RunAndWait(stop)
	finished := make(chan struct{})
	go func() { c.Run(stop); close(finished) }()
	for _, ns := range []string{"workloads", "kube-system", "kube-public"} {
		if _, err := client.Kube().CoreV1().Namespaces().Create(context.Background(), &v1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: ns},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(namespace, value string) {
		t.Helper()
		retry.UntilSuccessOrFail(t, func() error {
			cm, err := client.Kube().CoreV1().ConfigMaps(namespace).Get(context.Background(), ConfigMapName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if cm == nil {
				return fmt.Errorf("missing ConfigMap in %s", namespace)
			}
			actual, found := cm.Data[ConfigMapKey]
			if !found || actual != value {
				return fmt.Errorf("bundle mismatch in %s", namespace)
			}
			return nil
		})
	}
	expect("workloads", string(root))
	expect("kube-system", string(root))
	update(string(second))
	expect("workloads", string(second))
	cm := c.configmaps.Get(ConfigMapName, "workloads").DeepCopy()
	cm.Data[ConfigMapKey] = "modified"
	cm.ResourceVersion = "modified"
	if _, err := client.Kube().CoreV1().ConfigMaps("workloads").Update(context.Background(), cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	expect("workloads", string(second))
	if err := client.Kube().CoreV1().ConfigMaps("workloads").Delete(context.Background(), ConfigMapName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	expect("workloads", string(second))
	if err := bundle.UpdateTrustAnchor(&trustbundle.TrustAnchorUpdate{Source: trustbundle.SourceMeshConfig}); err != nil {
		t.Fatal(err)
	}
	expect("workloads", "")
	cm = c.configmaps.Get(ConfigMapName, "workloads").DeepCopy()
	cm.Data = map[string]string{}
	cm.ResourceVersion = "empty"
	if _, err := client.Kube().CoreV1().ConfigMaps("workloads").Update(context.Background(), cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	expect("workloads", "")
	if c.configmaps.Get(ConfigMapName, "kube-public") != nil {
		t.Fatal("published in excluded namespace")
	}
	close(stop)
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("controller did not stop")
	}
}

func TestDiscoverySelectors(t *testing.T) {
	client := kube.NewFakeClient()
	t.Cleanup(client.Shutdown)
	stop := test.NewStop(t)
	watcher := meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{
		DiscoverySelectors: []*meshconfig.LabelSelector{{MatchLabels: map[string]string{"mesh": "enabled"}}},
	})
	filter := namespace.NewDiscoveryNamespacesFilter(kclient.New[*v1.Namespace](client), watcher, stop)
	kube.SetObjectFilter(client, filter)
	for _, name := range []string{"selected", "unselected"} {
		ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if !strings.HasPrefix(name, "un") {
			ns.Labels = map[string]string{"mesh": "enabled"}
		}
		if _, err := client.Kube().CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	bundle := trustbundle.NewTrustBundle(nil, watcher)
	c := NewController(client, bundle)
	client.RunAndWait(stop)
	go c.Run(stop)
	retry.UntilSuccessOrFail(t, func() error {
		if c.configmaps.Get(ConfigMapName, "selected") == nil {
			return fmt.Errorf("selected namespace not reconciled")
		}
		return nil
	})
	if _, err := client.Kube().CoreV1().ConfigMaps("unselected").Get(context.Background(), ConfigMapName, metav1.GetOptions{}); err == nil {
		t.Fatal("published into undiscovered namespace")
	}
}

func TestWatchNamespace(t *testing.T) {
	test.SetForTest(t, &features.InformerWatchNamespace, "selected")
	client := kube.NewFakeClient(
		&v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "selected"}},
		&v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "other"}},
	)
	t.Cleanup(client.Shutdown)
	stop := test.NewStop(t)
	bundle := trustbundle.NewTrustBundle(nil, meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{}))
	c := NewController(client, bundle)
	client.RunAndWait(stop)
	go c.Run(stop)
	retry.UntilSuccessOrFail(t, func() error {
		_, err := client.Kube().CoreV1().ConfigMaps("selected").Get(context.Background(), ConfigMapName, metav1.GetOptions{})
		return err
	})
	if _, err := client.Kube().CoreV1().ConfigMaps("other").Get(context.Background(), ConfigMapName, metav1.GetOptions{}); err == nil {
		t.Fatal("published outside watched namespace")
	}
}

func TestPublicationRecoversAfterAPIFailure(t *testing.T) {
	root, err := os.ReadFile(filepath.Join(env.IstioSrc, "samples/certs/root-cert.pem"))
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"publish", "remove"} {
		t.Run(mode, func(t *testing.T) {
			objects := []runtime.Object{&v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "workloads"}}}
			if mode == "remove" {
				objects = append(objects, &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: "workloads"},
					Data:       map[string]string{ConfigMapKey: string(root)},
				})
			}
			client := kube.NewFakeClient(objects...)
			t.Cleanup(client.Shutdown)
			stop := test.NewStop(t)
			bundle := trustbundle.NewTrustBundle(nil, meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{}))
			if err := bundle.UpdateTrustAnchor(&trustbundle.TrustAnchorUpdate{
				Source: trustbundle.SourceMeshConfig, TrustAnchorConfig: trustbundle.TrustAnchorConfig{Certs: []string{string(root)}},
			}); err != nil {
				t.Fatal(err)
			}
			var attempts atomic.Int32
			var unavailable atomic.Bool
			unavailable.Store(mode != "remove")
			client.Kube().(*fake.Clientset).PrependReactor("*", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
				if (action.GetVerb() == "create" || action.GetVerb() == "update") && unavailable.Load() && attempts.Add(1) <= 6 {
					return true, nil, fmt.Errorf("temporary API outage")
				}
				return false, nil, nil
			})
			c := NewController(client, bundle)
			client.RunAndWait(stop)
			go c.Run(stop)
			if mode == "remove" {
				retry.UntilOrFail(t, c.queue.HasSynced)
				unavailable.Store(true)
				if err := bundle.UpdateTrustAnchor(&trustbundle.TrustAnchorUpdate{Source: trustbundle.SourceMeshConfig}); err != nil {
					t.Fatal(err)
				}
			}
			expected := ""
			if mode == "publish" {
				expected = string(root)
			}
			retry.UntilSuccessOrFail(t, func() error {
				cm := c.configmaps.Get(ConfigMapName, "workloads")
				if cm == nil || cm.Data[ConfigMapKey] != expected || attempts.Load() <= 6 {
					return fmt.Errorf("publication has not recovered after %d attempts", attempts.Load())
				}
				return nil
			}, retry.Timeout(10*time.Second))
		})
	}
}
