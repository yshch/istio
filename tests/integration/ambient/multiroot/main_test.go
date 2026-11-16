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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"istio.io/api/label"
	"istio.io/istio/pilot/pkg/config/kube/workloadtrustbundle"
	"istio.io/istio/pilot/pkg/features"
	"istio.io/istio/pkg/config/protocol"
	"istio.io/istio/pkg/test/env"
	"istio.io/istio/pkg/test/framework"
	"istio.io/istio/pkg/test/framework/components/echo"
	"istio.io/istio/pkg/test/framework/components/echo/deployment"
	"istio.io/istio/pkg/test/framework/components/istio"
	"istio.io/istio/pkg/test/framework/components/namespace"
	testlabel "istio.io/istio/pkg/test/framework/label"
	"istio.io/istio/pkg/test/framework/resource"
)

var (
	mesh  istio.Instance
	ns    namespace.Instance
	apps  [2]echo.Instance
	roots [2]string
)

func TestMain(m *testing.M) {
	framework.NewSuite(m).
		Label(testlabel.CustomSetup).
		Label(testlabel.Full).
		SkipIf("requires two primary clusters in different networks", func(ctx resource.Context) bool {
			clusters := ctx.AllClusters()
			return len(clusters) != 2 || !clusters[0].IsPrimary() || !clusters[1].IsPrimary() || clusters[0].NetworkName() == clusters[1].NetworkName()
		}).
		Setup(istio.Setup(&mesh, func(ctx resource.Context, cfg *istio.Config) {
			ctx.Settings().Ambient = true
			ctx.Settings().AmbientMultiNetwork = true
			cfg.EnableCNI = true
			cfg.DeployEastWestGW = true
			cfg.DeployGatewayAPI = true
			cfg.SkipDeployCrossClusterSecrets = false
			cfg.ControlPlaneValues = `
meshConfig:
  trustDomain: cluster.local
  defaultConfig:
    proxyMetadata:
      PROXY_CONFIG_XDS_AGENT: "true"
values:
  pilot:
    env:
      ISTIO_MULTIROOT_MESH: "true"
      AMBIENT_ENABLE_MULTI_NETWORK: "true"
      AMBIENT_ENABLE_MULTI_NETWORK_INGRESS: "true"
  ztunnel:
    workloadTrustBundle:
      enabled: true
    env:
      POOL_UNUSED_RELEASE_TIMEOUT: 100ms
      SECRET_TTL: 24h
`
		}, independentRoots)).
		Setup(namespace.Setup(&ns, namespace.Config{
			Prefix: "ambient-multiroot", Inject: false,
			Labels: map[string]string{label.IoIstioDataplaneMode.Name: "ambient"},
		})).
		Setup(func(ctx resource.Context) error {
			builder := deployment.New(ctx)
			for i, cluster := range ctx.AllClusters() {
				builder = builder.With(&apps[i], echo.Config{
					Service: fmt.Sprintf("peer-%d", i), Namespace: ns, Cluster: cluster,
					ServiceAccount: true,
					ServiceLabels:  map[string]string{"istio.io/global": "true"},
					Ports:          []echo.Port{{Name: "http", Protocol: protocol.HTTP, WorkloadPort: 8080}},
				})
			}
			_, err := builder.Build()
			return err
		}).Run()
}

func independentRoots(ctx resource.Context) error {
	system, err := istio.ClaimSystemNamespace(ctx)
	if err != nil {
		return err
	}
	for i, cluster := range ctx.AllClusters() {
		suffix := ""
		if i == 1 {
			suffix = "-alt"
		}
		data := make(map[string][]byte)
		for _, name := range []string{"ca-cert", "ca-key", "cert-chain", "root-cert"} {
			pem, err := os.ReadFile(filepath.Join(env.IstioSrc, "samples/certs", name+suffix+".pem"))
			if err != nil {
				return err
			}
			data[name+".pem"] = pem
		}
		roots[i] = string(data["root-cert.pem"])
		secret := &v1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cacerts", Namespace: system.Name()}, Data: data}
		if _, err := cluster.Kube().CoreV1().Secrets(system.Name()).Create(context.Background(), secret, metav1.CreateOptions{}); err != nil {
			return err
		}
		ctx.Cleanup(func() {
			_ = cluster.Kube().CoreV1().Secrets(system.Name()).Delete(context.Background(), "cacerts", metav1.DeleteOptions{})
			nsList, err := cluster.Kube().CoreV1().Namespaces().List(context.Background(), metav1.ListOptions{})
			if err != nil {
				return
			}
			for _, ns := range nsList.Items {
				_ = cluster.Kube().CoreV1().ConfigMaps(ns.Name).Delete(context.Background(), workloadtrustbundle.ConfigMapName, metav1.DeleteOptions{})
				_ = cluster.Kube().CoreV1().ConfigMaps(ns.Name).Delete(context.Background(), features.CACertConfigMapName, metav1.DeleteOptions{})
			}
		})
	}
	if roots[0] == roots[1] {
		return fmt.Errorf("test roots must be independent")
	}
	return nil
}
