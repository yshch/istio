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

package leaderelection

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/atomic"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meshconfig "istio.io/api/mesh/v1alpha1"
	"istio.io/istio/pilot/pkg/config/kube/workloadtrustbundle"
	"istio.io/istio/pilot/pkg/trustbundle"
	"istio.io/istio/pkg/config/mesh/meshwatcher"
	"istio.io/istio/pkg/kube"
	"istio.io/istio/pkg/test"
	"istio.io/istio/pkg/test/env"
	"istio.io/istio/pkg/test/util/retry"
)

func TestWorkloadTrustBundleLeadership(t *testing.T) {
	client := kube.NewFakeClient(&v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "workloads"}})
	t.Cleanup(client.Shutdown)
	stop := test.NewStop(t)
	client.RunAndWait(stop)
	bundle := func(file string) *trustbundle.TrustBundle {
		t.Helper()
		pem, err := os.ReadFile(filepath.Join(env.IstioSrc, "samples/certs", file))
		if err != nil {
			t.Fatal(err)
		}
		b := trustbundle.NewTrustBundle(nil, meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{}))
		if err := b.UpdateTrustAnchor(&trustbundle.TrustAnchorUpdate{
			Source:            trustbundle.SourceMeshConfig,
			TrustAnchorConfig: trustbundle.TrustAnchorConfig{Certs: []string{string(pem)}},
		}); err != nil {
			t.Fatal(err)
		}
		return b
	}
	first := bundle("root-cert.pem")
	second := bundle("root-cert-alt.pem")
	start := func(name, revision, preferred string, bundle *trustbundle.TrustBundle) (chan struct{}, chan struct{}, *LeaderElection) {
		electionStop := make(chan struct{})
		done := make(chan struct{})
		election := &LeaderElection{
			namespace: "istio-system", name: name,
			electionID: WorkloadTrustBundleController, revision: revision,
			client: client.Kube(), ttl: time.Second, enabled: true,
			cycle:          atomic.NewInt32(0),
			defaultWatcher: &fakeDefaultWatcher{defaultRevision: preferred},
		}
		election.AddRunFunction(func(leaderStop <-chan struct{}) {
			c := workloadtrustbundle.NewController(client, bundle)
			client.RunAndWait(stop)
			c.Run(leaderStop)
		})
		go func() { election.Run(electionStop); close(done) }()
		t.Cleanup(func() {
			select {
			case <-electionStop:
			default:
				close(electionStop)
			}
			<-done
		})
		return electionStop, done, election
	}
	expect := func(bundle *trustbundle.TrustBundle) {
		t.Helper()
		desired := ""
		if bundle != nil {
			desired = strings.Join(bundle.GetAdditionalTrustBundle(), "")
		}
		retry.UntilSuccessOrFail(t, func() error {
			cm, err := client.Kube().CoreV1().ConfigMaps("workloads").Get(context.Background(), workloadtrustbundle.ConfigMapName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			value, found := cm.Data[workloadtrustbundle.ConfigMapKey]
			if !found || value != desired {
				return fmt.Errorf("elected publisher's bundle has not converged")
			}
			return nil
		}, retry.Timeout(10*time.Second))
	}
	_, _, firstElection := start("first", "old", "", first)
	expect(first)
	secondStop, secondDone, _ := start("second", "preferred", "preferred", second)
	expect(second)
	retry.UntilOrFail(t, func() bool { return firstElection.cycle.Load() > 1 })
	close(secondStop)
	<-secondDone
	expect(first)
	empty := trustbundle.NewTrustBundle(nil, meshwatcher.NewTestWatcher(&meshconfig.MeshConfig{}))
	emptyStop, emptyDone, _ := start("empty", "empty", "empty", empty)
	expect(empty)
	retry.UntilOrFail(t, func() bool { return firstElection.cycle.Load() > 2 })
	close(emptyStop)
	<-emptyDone
	expect(first)
}
