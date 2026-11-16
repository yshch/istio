//go:build integ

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

package multiroot

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meshconfig "istio.io/api/mesh/v1alpha1"
	"istio.io/istio/istioctl/pkg/writer/ztunnel/configdump"
	"istio.io/istio/pilot/pkg/config/kube/workloadtrustbundle"
	"istio.io/istio/pkg/test/framework"
	"istio.io/istio/pkg/test/framework/components/echo"
	"istio.io/istio/pkg/test/framework/components/echo/check"
	"istio.io/istio/pkg/test/framework/components/istio"
	"istio.io/istio/pkg/test/framework/components/istioctl"
	"istio.io/istio/pkg/test/framework/resource/config/cleanup"
	"istio.io/istio/pkg/test/util/retry"
)

func TestAdditionalTrustUpdates(t *testing.T) {
	framework.NewTest(t).Run(func(t framework.TestContext) {
		t.ConfigIstio().YAML(ns.Name(), `
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata:
  name: strict
spec:
  mtls:
    mode: STRICT
`).ApplyOrFail(t)
		// Warm both cached workload identities before exchanging roots.
		verifyTraffic(t, apps[0], apps[0], true)
		verifyTraffic(t, apps[1], apps[1], true)
		verifyBothDirections(t, false)
		before := workloadState(t, 1, 1)
		setRoots(t, roots[:], cleanup.Always)
		waitForPublishedBundle(t, false)
		workloadState(t, 2, 2)
		verifyBothDirections(t, true)
		setRoots(t, roots[:1], cleanup.None)
		workloadState(t, 1, 2)
		verifyBothDirections(t, false)
		setRoots(t, roots[:], cleanup.None)
		workloadState(t, 2, 2)
		verifyBothDirections(t, true)
		setRoots(t, nil, cleanup.None)
		waitForPublishedBundle(t, true)
		after := workloadState(t, 1, 1)
		verifyBothDirections(t, false)
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("ztunnel pods or cached workload certificates changed: before=%v after=%v", before, after)
		}
	})
}

func setRoots(t framework.TestContext, roots []string, strategy cleanup.Strategy) {
	t.Helper()
	if err := mesh.UpdateMeshConfig(t, func(config *meshconfig.MeshConfig) error {
		config.CaCertificates = nil
		for _, root := range roots {
			config.CaCertificates = append(config.CaCertificates, &meshconfig.MeshConfig_CertificateData{
				CertificateData: &meshconfig.MeshConfig_CertificateData_Pem{Pem: root},
			})
		}
		return nil
	}, strategy); err != nil {
		t.Fatal(err)
	}
}

func verifyBothDirections(t framework.TestContext, success bool) {
	t.Helper()
	verifyTraffic(t, apps[0], apps[1], success)
	verifyTraffic(t, apps[1], apps[0], success)
}

func verifyTraffic(t framework.TestContext, from, to echo.Instance, success bool) {
	t.Helper()
	retry.UntilSuccessOrFail(t, func() error {
		// The suite evicts idle HBONE sessions after 100ms.
		time.Sleep(time.Second)
		_, err := from.Call(echo.CallOptions{
			To: to, Port: echo.Port{Name: "http"}, Count: 1,
			NewConnectionPerRequest: true, Retry: echo.Retry{NoRetry: true},
			Timeout: 5 * time.Second, Check: check.OK(),
		})
		if success {
			return err
		}
		if err == nil {
			return fmt.Errorf("expected a fresh TLS connection to fail")
		}
		return nil
	}, retry.Timeout(3*time.Minute), retry.Converge(3))
}

func waitForPublishedBundle(t framework.TestContext, empty bool) {
	t.Helper()
	config := istio.DefaultConfigOrFail(t, t)
	for _, cluster := range t.AllClusters() {
		retry.UntilSuccessOrFail(t, func() error {
			cm, err := cluster.Kube().CoreV1().ConfigMaps(config.ZtunnelNamespace).Get(context.Background(), workloadtrustbundle.ConfigMapName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			bundle, found := cm.Data[workloadtrustbundle.ConfigMapKey]
			if !found || (bundle == "") != empty {
				return fmt.Errorf("published trust bundle has not converged")
			}
			return nil
		}, retry.Timeout(2*time.Minute))
	}
}

func workloadState(t framework.TestContext, expectedRoots ...int) map[string]string {
	t.Helper()
	config := istio.DefaultConfigOrFail(t, t)
	state := make(map[string]string)
	for i, cluster := range t.AllClusters() {
		ctl := istioctl.NewOrFail(t, istioctl.Config{Cluster: cluster})
		var clusterState map[string]string
		retry.UntilSuccessOrFail(t, func() error {
			clusterState = make(map[string]string)
			pods, err := cluster.Kube().CoreV1().Pods(config.ZtunnelNamespace).List(context.Background(), metav1.ListOptions{LabelSelector: "app=ztunnel"})
			if err != nil {
				return err
			}
			found := false
			for _, pod := range pods.Items {
				clusterState[cluster.Name()+"/"+pod.Name] = string(pod.UID)
				for _, container := range pod.Status.ContainerStatuses {
					if container.RestartCount != 0 {
						return fmt.Errorf("ztunnel restarted: %s", pod.Name)
					}
				}
				out, _, err := ctl.Invoke([]string{"ztunnel-config", "certificate", pod.Name + "." + pod.Namespace, "-o", "json"})
				if err != nil {
					return err
				}
				var certificates []configdump.CertsDump
				if err := json.Unmarshal([]byte(out), &certificates); err != nil {
					return err
				}
				for _, certificate := range certificates {
					if certificate.Identity != apps[i].SpiffeIdentity() {
						continue
					}
					if len(certificate.CertChain) == 0 || len(certificate.RootCert) != expectedRoots[i] {
						return fmt.Errorf("effective workload trust has not converged; requires a ztunnel build with workload trust bundle support")
					}
					found = true
					clusterState[cluster.Name()+"/"+pod.Name+"/"+certificate.Identity] = certificate.CertChain[0].SerialNumber
				}
			}
			if !found {
				return fmt.Errorf("workload certificate not found")
			}
			return nil
		}, retry.Timeout(3*time.Minute))
		for k, v := range clusterState {
			state[k] = v
		}
	}
	return state
}
