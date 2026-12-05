# Mixer load testing tool

This tool is meant for loadtesting mixer APIs in live clusters. It is based on [locust](https://docs.locust.io/en/stable/).

The specific APIs that are called are defined by a [locustfile](https://docs.locust.io/en/stable/writing-a-locustfile.html), located under `tools/loadtesting/locustfiles`. 

## Usage

If the mixer instance to be tested lives as a k8s service that is not exposed to the internet, we can run a containerized version in the same cluster.

1.  Configure your k8s credentials for the target cluster.

    In the GCP Console, go to **GKE Home Page > Clusters**, *select the cluster you want to test*, and click **Connect** to copy the command, which looks like:

    ```sh
    gcloud container clusters get-credentials <cluster> --region <region> --project <datcom-*>
    ```

    Verify that `kubectl` points to your target cluster:
    ```sh
    kubectl config current-context
    ```

2.  Select an image tag and target namespace.

    Check available tags in [Artifact Registry](https://console.cloud.google.com/artifacts/docker/datcom-ci/us/datcom-tools/mixer-loadtester?project=datcom-ci), list them with the CLI below, or [build a new image](#making-changes-to-this-tool):

    ```sh
    gcloud artifacts docker tags list us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester
    ```

    The loadtester pod must run in the same namespace as Mixer. Standalone Mixer clusters typically use `mixer`, and Website clusters typically use `website`. Run `kubectl get namespaces` to see the namespaces in your cluster.

    Set your tag and namespace:
    ```sh
    export TAG=<TAG>
    export NAMESPACE=<NAMESPACE>
    ```

3.  Deploy the loadtester pod:

    ```sh
    kubectl -n "$NAMESPACE" run mixer-loadtester \
      --image="us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester:$TAG" \
      --port=8089
    ```

4.  Make sure the pod is running with `kubectl -n "$NAMESPACE" get pod mixer-loadtester`. Output below means successful.

    ```sh
    NAME                                           READY   STATUS    RESTARTS      AGE
    mixer-loadtester                               1/1     Running   0             0m
    ```

5.  Forward loadtester port to localhost.

    ```sh
    kubectl -n "$NAMESPACE" port-forward mixer-loadtester 8089:8089
    ```

6.  Go to http://localhost:8089/ in browser. You should see the locust UI.

7.  Click "New" and set the parameters:

    | Parameter | Definition |
    | :--- | :--- |
    | Number of users | Peak number of users. Note the behavior of each user is specified by a locustfile. 100 is a good default. |
    | Ramp up | Number of users added per second. This value is recommended to be <5. |
    | Host | `http://` + the Mixer service name from `kubectl -n <NAMESPACE> get svc` in a second terminal, since `port-forward` blocks the first. |

    > [!NOTE]
    > **As of 2026-12-02:** `v2_observation.py` does not send an `X-API-Key` header. It works out of the box against internal Mixer services in Website clusters (`website` namespace), which do not require an API key. Standalone API Mixer services (`mixer` namespace) route through ESP and will return `401 Unauthorized` unless your locustfile includes an `X-API-Key` header.

8.  You can optionally set the run time under the "Advanced options".

9.  Click "Start" to start sending requests.

10. Delete the pod when finished so it is not left running in the cluster:

    ```sh
    kubectl -n "$NAMESPACE" delete pod mixer-loadtester
    ```

## Making changes to this tool

1.  Set up the local environment.

    ```sh
    virtualenv env && source env/bin/activate && pip install -r requirements.txt
    ```

2.  After desired changes (most likely edit/add of a locustfile), you may want to change the default locust file inside `Dockerfile`.

3.  From the `tools/loadtesting` directory, build and push a new image to [Artifact Registry](https://cloud.google.com/artifact-registry/docs):

    ```sh
    gcloud builds submit --project=datcom-ci --tag=us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester:<NEW_TAG>
    ```
