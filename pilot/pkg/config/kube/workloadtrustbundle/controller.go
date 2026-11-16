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
	"math"
	"strings"
	"time"

	"golang.org/x/time/rate"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"

	"istio.io/istio/pilot/pkg/features"
	"istio.io/istio/pilot/pkg/trustbundle"
	"istio.io/istio/pkg/config/constants"
	"istio.io/istio/pkg/kube"
	"istio.io/istio/pkg/kube/controllers"
	"istio.io/istio/pkg/kube/inject"
	"istio.io/istio/pkg/kube/kclient"
	"istio.io/istio/pkg/util/sets"
	"istio.io/istio/security/pkg/k8s"
)

const (
	ConfigMapName = "istio-workload-trust-bundle"
	ConfigMapKey  = "trust-bundle.pem"
)

type Controller struct {
	watchNamespace string
	stop           <-chan struct{}
	bundle         *trustbundle.TrustBundle
	namespaces     kclient.Client[*v1.Namespace]
	configmaps     kclient.Client[*v1.ConfigMap]
	queue          controllers.Queue
	ignored        sets.Set[string]
}

func NewController(client kube.Client, bundle *trustbundle.TrustBundle) *Controller {
	c := &Controller{
		watchNamespace: features.InformerWatchNamespace,
		bundle:         bundle,
		ignored:        inject.IgnoredNamespaces.Copy().Delete(constants.KubeSystemNamespace),
		namespaces:     kclient.NewFiltered[*v1.Namespace](client, kclient.Filter{ObjectFilter: client.ObjectFilter()}),
		configmaps: kclient.NewFiltered[*v1.ConfigMap](client, kclient.Filter{
			FieldSelector: "metadata.name=" + ConfigMapName,
			ObjectFilter:  client.ObjectFilter(),
		}),
	}
	c.queue = controllers.NewQueue("workload trust bundle",
		controllers.WithReconciler(c.reconcile),
		controllers.WithMaxAttempts(math.MaxInt),
		controllers.WithRateLimiter(workqueue.NewTypedMaxOfRateLimiter[any](
			workqueue.NewTypedItemExponentialFailureRateLimiter[any](50*time.Millisecond, 5*time.Second),
			&workqueue.TypedBucketRateLimiter[any]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
		)),
	)
	c.namespaces.AddEventHandler(controllers.FilteredObjectSpecHandler(c.queue.AddObject, func(o controllers.Object) bool {
		return c.eligible(o.GetName())
	}))
	c.configmaps.AddEventHandler(controllers.FilteredObjectSpecHandler(c.queue.AddObject, func(o controllers.Object) bool {
		return c.eligible(o.GetNamespace())
	}))
	return c
}

func (c *Controller) eligible(namespace string) bool {
	return !c.ignored.Contains(namespace) && (c.watchNamespace == "" || c.watchNamespace == namespace)
}

func (c *Controller) Run(stop <-chan struct{}) {
	c.stop = stop
	defer controllers.ShutdownAll(c.configmaps, c.namespaces)
	changed, remove := c.bundle.AddWatcher()
	defer remove()
	if !kube.WaitForCacheSync("workload trust bundle", stop, c.namespaces.HasSynced, c.configmaps.HasSynced) {
		c.queue.ShutDownEarly()
		return
	}
	done := make(chan struct{})
	defer func() { <-done }()
	go func() {
		defer close(done)
		for {
			select {
			case <-changed:
				for _, ns := range c.namespaces.List("", labels.Everything()) {
					if c.eligible(ns.Name) {
						c.queue.Add(types.NamespacedName{Name: ns.Name})
					}
				}
			case <-stop:
				return
			}
		}
	}()
	c.queue.Run(stop)
}

func (c *Controller) reconcile(key types.NamespacedName) error {
	select {
	case <-c.stop:
		return nil
	default:
	}
	namespace := key.Namespace
	if namespace == "" {
		namespace = key.Name
	}
	ns := c.namespaces.Get(namespace, "")
	if !c.eligible(namespace) || ns == nil || ns.Status.Phase == v1.NamespaceTerminating {
		return nil
	}
	bundle := strings.Join(c.bundle.GetAdditionalTrustBundle(), "")
	return k8s.InsertDataToConfigMap(c.configmaps, metav1.ObjectMeta{
		Name: ConfigMapName, Namespace: namespace, Labels: map[string]string{"istio.io/config": "true"},
	}, ConfigMapKey, []byte(bundle))
}
