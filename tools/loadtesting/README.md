# Mixer load testing tool

This tool is meant for loadtesting mixer APIs in live clusters. It is based on [locust](https://docs.locust.io/en/stable/).

The specific APIs that are called are defined by a [locustfile](https://docs.locust.io/en/stable/writing-a-locustfile.html), located under `tools/loadtesting/locustfiles`. 

## Usage

If the mixer instance to be tested lives as a k8s service that is not exposed to the internet, we can run a containerized version in the same cluster.

1.  Make sure that the k8s credentials are configured. In the GCP Console, go to **GKE Home Page > Clusters > Select Cluster > Connect** to copy the exact command, which looks like:

    ```sh
    gcloud container clusters get-credentials <cluster> --region <region> --project <datcom-*>
    ```

    Verify that `kubectl` points to your target cluster:
    ```sh
    kubectl config current-context
    ```

2.  Deploy the pod into the same namespace as Mixer (typically `mixer` for standalone Mixer clusters or `website` for Website clusters; run `kubectl get svc -A | grep mixer` to confirm).

    To check available image tags:
    ```sh
    gcloud artifacts docker tags list us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester
    ```

    Start the loadtester pod:
    ```sh
    kubectl -n <mixer namespace> run mixer-loadtester \
      --image=us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester:<TAG> \
      --port=8089
    ```

3.  Make sure the pod is running with `kubectl -n <mixer namespace> get pod mixer-loadtester`. Output below means successful.

    ```sh
    NAME                                           READY   STATUS    RESTARTS      AGE
    mixer-loadtester                               1/1     Running   0             0m
    ```

4.  Forward loadtester port to localhost.

    ```sh
    kubectl -n <mixer namespace> port-forward mixer-loadtester 8089:8089
    ```

5.  Go to http://localhost:8089/ in browser. You should see the locust UI.

6.  Click "New", set the parameters (described below).

| Parameter | Definition |
| :---: | :---: | 
| Number of users  | Peak number of users. Note the behavior of each user is specified by a locustfile. 100 is a good default. |
| Ramp up  | Number of users added per second. This value is recommended to be <5. |
| Host  | http:// + select from result of `kubectl -n <mixer namespace> get svc`. |

7. You can optionally set the run time under the "Advanced options".

8. Click "Start" to start sending requests.

9. Delete the pod when finished so it is not left running in the cluster:

    ```sh
    kubectl -n <mixer namespace> delete pod mixer-loadtester
    ```

## Making changes to this tool

1.  Set up the local environment.

    ```sh
    virtualenv env && source env/bin/activate && pip install -r requirements.txt
    ```

2.  After desired changes (most likely edit/add of a locustfile), you may want to change the default locust file inside `Dockerfile`.

3.  Build a new image and store it in [AR](https://cloud.google.com/artifact-registry/docs) (below assumes that you are in the `tools/loadtesting` dir):

    ```sh
    gcloud builds submit --project=datcom-ci --tag=us-docker.pkg.dev/datcom-ci/datcom-tools/mixer-loadtester:<NEW_TAG>
    ```
