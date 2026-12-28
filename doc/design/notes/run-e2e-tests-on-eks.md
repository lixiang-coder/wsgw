# Run the e2e load tests on EKS

"Both repos" are this one (Go) and [wsgw-jakarta](https://github.com/pdkovacs/wsgw-jakarta) (Java), next to it. "Section 20" is
the one in the Java repo's
[measurements](https://github.com/pdkovacs/wsgw-jakarta/blob/main/docs/drafts/e2e-p99-vs-go-measurements.md).

**Goal:** find how much one gateway takes, for Go and Java, in a setup like a typical production one. On the laptop,
everything shares 16 cores, and the CPU is full at 256 users.

## Decided
- Both versions, Go and Java.
- At most 100-200 USD for these tests.
- A restricted AWS profile, not the administrator's.
- One gateway instance. Several are a separate step, see the end.
- **No optimization that a typical production setup wouldn't have.** So traffic crosses zones as it would there, but it
  doesn't leave the region.

## 1. The admin setup (Terraform, `test/e2e/deploy/aws/eks-admin`)
- Applied on 2026-12-27. Its README has the steps. An administrator applies it once, and again after changes.
- It creates the permission set `WsgwEksTest`, a budget alert, and the IAM roles of the cluster, the nodes and the Job that runs
  the rounds.
- The restricted profile can't write IAM, and in EC2 it can only change what has the tag `Project=wsgw-e2e-eks`.

## 2. The cluster (Terraform, `test/e2e/deploy/aws/eks`)
- First created on 2026-12-27, in about 10 minutes. Its README has the details.
- A root module of its own: `aws-deploy` applies all of `aws/tf`, Cognito included, and its AWS provider (`~> 4.0`) is old.
- The restricted profile creates it. It keeps its state in the existing S3 bucket, under `wsgw/e2etest/eks/`.
- Pod Identity gives the Job of section 5 its AWS role. Other pods get none.
- Region `eu-west-1`, three zones. Node groups, x86, not burstable (no `t3`):

  | Node group | Nodes | Zones |
  |---|---|---|
  | Gateway: 2 vCPU, so that it fills up first | 1 | a |
  | App, Envoy, Valkey: 4 vCPU | 3 | one each in a, b, c |
  | Driver: 8 vCPU | 1 | b |
  | Monitoring: 2 vCPU | 1 | c |

- One node group per node, so that each node's zone is certain. All but the monitoring node have a taint, so that no other
  pods run there: the manifests need tolerations for it.
- No NAT gateway: the nodes have public addresses, but accept nothing from the internet. The cluster's API accepts only your
  IP address.
- Tasks `eks-up`, `eks-down`, `eks-extend` and `eks-check`. The tag is on everything.
- `eks-up` also schedules the nodes to scale to zero after 8 hours, in case `eks-down` is forgotten. The budget alert can
  come hours too late for that.

## 3. Zones, and how close this is to production
- **Three app instances, one per zone.** Production would spread them to survive the loss of a zone. The one gateway is in a
  single zone, so about two thirds of its traffic with the app crosses zones.
- **Envoy stands in for the load balancer** in front of the app. A load balancer has a node in each zone, so Envoy gets an
  instance in each, too.
- **The placement is fixed**, and the same for Go and Java. Left to the scheduler, it could differ from run to run, and the
  difference would look like one between the versions.
- Before the rounds, measure the round trip within a zone and between zones, and record it with the results.
- AWS charges for traffic between zones by the GB. That should be cents here.

What still differs from a typical production setup, to be stated with the results:
- Clients connect to the gateway directly, without a load balancer or TLS, and from inside the region.
- The gateway has a node to itself, so that its limit can be measured.
- No NAT gateway. That doesn't affect the measured traffic, which stays inside the cluster's network.
- No log collector on the nodes, on purpose: this measures the gateway, not the log pipeline. At `info` level, there is hardly
  any log per push, so a collector should add little. That hasn't been measured.

## 4. Images and manifests (both repos)
- In use since 2026-12-27. The steps are in the README of section 2.
- ECR repositories `wsgw-e2e/*`, and tasks that push the seven images, tagged with the git commit. They have a Terraform module
  of their own (`test/e2e/deploy/aws/ecr`), so that the images can be there before the cluster is, and survive it.
- Kustomize overlays for EKS; the minikube manifests stay as they are. They change:
  - the image names, and `imagePullPolicy: Never`
  - **`LoadBalancer` to `ClusterIP`**: on EKS, the services could get public addresses, and the test passwords are in the repo
  - which node group and zone each pod runs in, and CPU requests. Both repos use the same file for these.
  - 8 GiB of memory for the driver, so that it doesn't limit the runs
  - the log level: `info` for the gateway, the app and the driver, as in production. On minikube, it is `debug`.
- Each version is deployed switched off, and `eks-on` switches between them, as they share the nodes.
- The deploy tasks for minikube have an explicit `KUBE_CONTEXT` (`minikube` by default), so that nothing lands in the wrong cluster.
- Monitoring: Alloy and Prometheus only, traces off. Loki would add load, and the rounds don't need it.

## 5. The round scripts (`test/e2e/rounds`)
- In use on EKS since 2026-12-27. Their README has the details.
- `CLUSTER=eks` instead of `minikube`, which stays the default.
- **The results come from metrics**: the driver counts the deliveries of each run, and records when the first and the last one
  arrived and how long the run stood still. So no log has to be at debug level. The scripts only read errors from the logs.
- The runs are started and Prometheus is queried through `kubectl port-forward`.
- The summary shows how busy the gateway's, the app's and the driver's node are during the pushes, to show that the gateway was
  the limit. The CPU is sampled every 0.25 s on EKS: the pushes of a run at 128 users take
  well under a second.
- `zone-latency.sh` measures the round trip between the nodes.
- **The rounds run as a Job in the cluster** (`task e2e:eks-rounds`), so the laptop can be off meanwhile:
  - It runs on the monitoring node, and starts with `zone-latency.sh`.
  - It uploads to S3 (`wsgw/e2etest/results/`, in the bucket with the Terraform states) at the start, every minute, and at the
    end. At the end, it adds a snapshot of Prometheus's data.
  - When everything is uploaded, it stops the nodes. `eks-down` still has to be run by hand.

## 6. Measure
**The first session** finds the settings for the real series. A long series on minikube wouldn't tell them, and an hour on EKS
costs little.

1. **Check**: 32 users per version, with `KEEP_NODES=1`. No missing messages, and every pod on its node.
2. **Find the range**: a few runs each at 64, 128, 256 and 512 users. Where is the gateway's node full, and are the app's and the
   driver's not?
   - A first estimate, from the CPU time per push at `info` level on the laptop (one short round, 128 users): 2 vCPUs would take
     about 35,000-40,000 pushes per second in Go, and 20,000 in Java. The laptop itself reached 82,000 and 45,000.
   - The pushes grow with the square of the users: about 12,000 at 128, 49,000 at 256 and 196,000 at 512. Above the limit, more
     users mostly make the run longer, which gives steadier numbers.
3. **Set the length of a run**: long enough for several CPU samples while pushing, so a second or more. More users are the simple
   way.
4. **Look at Java's warm-up**: one long series at the chosen number of users. The averages leave out four runs, but on the laptop,
   Java was still getting faster in its seventh. On 2 vCPUs, it may take longer.

### Results of the first session (2026-12-27)
Step 1 passed: no missing messages, no errors, every pod on its node. A round trip takes 0.2-0.3 ms within a zone, and
0.4-0.7 ms between zones.

Step 2, one block. Averages without Go's first run and Java's first four (at 128 users and more, without the first run of
each round, as Java was warmed up at 64 users):

| Users | | Pushes/s | Range | Pushing for | Gateway node | App node (busiest) | Driver node |
|---|---|---|---|---|---|---|---|
| 64 | Go | 27,506 | 19,521-35,491 | 0.12 s | 60% | 33% | 6% |
| | Java | 12,346 | 11,263-14,354 | 0.25 s | 85% | 64% | 13% |
| 128 | Go | 31,832 | 30,857-32,806 | 0.39 s | 84% | 40% | 15% |
| | Java | 22,048 | 17,313-24,935 | 0.58 s | 96% | 72% | 19% |
| 256 | Go | 29,730 | 29,417-30,044 | 1.65 s | 96% | 52% | 16% |
| | Java | 23,994 | 21,360-25,387 | 2.04 s | 98% | 61% | 18% |
| 512 | Go | 28,348 | 28,025-28,672 | 6.92 s | 99% | 41% | 19% |
| | Java | **not valid**, see below | | | | | |

- **The gateway's node is the limit** from 256 users on, and the app's and the driver's have room. At 64 and 128 users, the runs
  are too short for reliable CPU figures.
- **First impression** (the real series below has the results): with 2 vCPUs, the gateway takes about 28,000-30,000 pushes per second in Go. Java
  reached 25,000 in its last two runs at 256 users, and may not have been fully warm.
- **Java at 512 users was cut off by its driver, not by the gateway.** Java's driver gives up when sending the messages takes more
  than 5 s (`SEND_MESSAGE_CHUNK_TIMEOUT` in `TestRun.java`), and the app only answers when all are pushed. Go's driver waits
  90 s. All four runs ended after 5 s, with about half of the messages delivered. Fixed since: both wait 90 s.
- **Run length**: 256 users give 1.6-2 s of pushing, 512 about 7 s in Go.

Step 4, Java's warm-up, 20 runs at 512 users. All messages arrived, without errors:

| Runs | Pushes/s, average | Gateway's CPU per push |
|---|---|---|
| 1 | 13,540 | 159 µs |
| 2-4 | 20,483 | 98 µs |
| 5-8 | 21,043 | 95 µs |
| 9-12 | 21,387 | 94 µs |
| 13-16 | 21,550 | 93 µs |
| 17-20 | 21,812 | 90 µs |

- **At 512 users, Java is mostly warm after its first run**, and gains about 4% from runs 5-8 to runs 17-20. Leaving out the first
  four runs is enough.
- **The gateway's node was at 99-100%, the driver's at about 23%.** The app's nodes were only recorded in the first run, because
  the connections to all three app pods broke off at the same moment. The pods didn't restart; probably AWS had replaced
  an API server. `round.sh` now reconnects.

**Settings for the real series**: 512 users first, so that Java warms up on the larger runs, then 256. Eight Java runs at 512
users, of which the first four don't count.

**Then the real series**, as a Job: Go and Java in turns, two blocks, as in section 20. Afterwards, fetch the results with
`eks-rounds-fetch`, run `eks-down`, and check with `eks-check` that no nodes, disks or load balancers are left.

## 7. Results of the real series (2026-12-27)
**With 2 vCPUs, one gateway delivers about 28,000-30,000 pushes per second in Go, and 21,500-24,700 in Java.** Go delivers 31%
more at 512 users, and 22% more at 256.

    USERS="512 256" BLOCKS=2 GO_RUNS=4 JAVA_RUNS="8 5" task e2e:eks-rounds -- compare

Recording `1227-1152-compare`, 62 minutes. Images: Go `7f97110e8b59`, Java `6ecf323bb29d`. All messages arrived in all 42 runs,
without errors or failed connections.

| Users | | Block | Pushes/s | Range | Pushing for | Gateway node | App node (busiest) | Driver node |
|---|---|---|---|---|---|---|---|---|
| 512 | Go | 1 | 28,130 | 28,032-28,246 | 6.93 s | 99% | 43% | 19% |
| | | 2 | 28,374 | 28,092-28,710 | 6.87 s | 99% | 43% | 19% |
| | Java | 1 | 21,451 | 21,088-21,638 | 9.13 s | 100% | 59% | 22% |
| | | 2 | 21,553 | 20,867-22,080 | 9.13 s | 100% | 57% | 22% |
| 256 | Go | 1 | 29,912 | 29,149-30,586 | 1.63 s | 96% | 45% | 17% |
| | | 2 | 30,338 | 29,709-31,324 | 1.61 s | 97% | 47% | 16% |
| | Java | 1 | 24,522 | 19,865-26,848 | 2.03 s | 98% | 56% | 19% |
| | | 2 | 24,875 | 24,000-25,803 | 1.96 s | 98% | 56% | 19% |

What it cost, per block (block 1 / block 2). The columns are explained in the [rounds' README](../../../test/e2e/rounds/README.md):

| Users | | Gateway node's CPU per push | App's and gateway's CPU per push | Gateway's memory | App's memory, 3 instances |
|---|---|---|---|---|---|
| 512 | Go | 69 / 69 µs | 211 / 210 µs | 209 / 201 MB | 332 / 328 MB |
| | Java | 91 / 90 µs | 355 / 354 µs | 685 / 640 MB | 2,402 / 2,653 MB |
| 256 | Go | 63 / 63 µs | 211 / 209 µs | 119 / 117 MB | 223 / 220 MB |
| | Java | 80 / 77 µs | 326 / 322 µs | 589 / 594 MB | 2,168 / 2,185 MB |

The averages leave out Go's first run of each round, and Java's first four at 512 users and first one at 256.

- **The difference is clear**: it shows up in both blocks, and the blocks differ by less than 2%.
- **The gateway's node was the limit** in both versions. The app's and the driver's nodes had room.
  - The 96-98% at 256 users don't mean that it had CPU to spare. They are averages from the first push to the last, and include
    the edges of a run, where the load rises and falls. In the 0.25 s samples entirely between the two, the node was at 98-100%
    in every warm run, at both sizes and in both versions.
  - A full CPU doesn't show how far beyond its limit the gateway was. 512 users probably overload it more than 256: both
    versions deliver less there, and use more CPU per push (Go about 10%, Java about 15%).
- **Whole systems are compared**: each gateway runs with the app and the driver in its own language. How the app sends the
  pushes can still have an influence.
- **It applies to a gateway with 2 vCPUs.** With more, the difference could be another.
- **Java's memory** also depends on its heap settings, so it isn't necessarily what it needs.
- **Java's gateway briefly overflowed its queue for new connections** in 4 of its 26 runs (`overfl`), Go's never. No connection
  failed.
- The numbers can't be compared directly with section 20, which had one app instance and logged at `debug` level. Section 3 lists
  what differs from a production setup.

## Time and cost
- Creating the cluster takes 15-20 minutes, and each comparison about 50.
- **About 1.33 USD per hour while it runs**, from AWS's public on-demand prices for `eu-west-1` on 2026-12-26, before tax:

  | | USD per hour |
  |---|---|
  | App: 3 x `c7i.xlarge` | 0.57 |
  | Driver: `c7i.2xlarge` | 0.38 |
  | Monitoring: `m7i.large` | 0.11 |
  | Gateway: `c7i.large` | 0.10 |
  | EKS control plane | 0.10 |
  | Disks (6 x 50 GB) and public addresses | 0.07 |

- Traffic between zones costs another 0.02 USD per GB. When the nodes have stopped, the control plane's 0.10 is most of what is
  left, until `eks-down`.
- 8 hours are about 11 USD, and 100 USD are about 75 hours.
- The account's vCPU quota has to allow 24.

## Later: several gateways
Not possible with the current code: a push can reach a gateway that doesn't have the connection. That one answers 410, and
the app then discards a live connection. Two ways to solve it:

- **Route by connection id** (preferred): the gateway puts its own name into the id, and Envoy sends the push to that gateway.
  A small change in both versions, without a lookup or an extra hop between gateways.
- **Bring back Go's cluster mode** (tag `CLUSTER_MODE_v1.0.0`, removed in `b418089`): it looks up the connection's gateway in
  Valkey, and forwards the push. It predates the congestion control, and Java never had it.

The Go README rules out several gateways, so this would change direction. Measuring one gateway comes first in any case.

### Would the driver have to be scaled, too?
Not for one gateway, by the laptop's numbers at `info` level: the driver uses at most about as much CPU time as the gateway, and
has 8 vCPUs instead of 2. With several gateways, it becomes likely.

- **First, a bigger node.** 16 vCPUs cost about 0.38 USD more per hour and need no code, but the restricted profile only allows
  instances up to `2xlarge` (`eks-admin/permission-set.tf`), and the vCPU quota has to allow it.
- **Several drivers** don't work yet:
  - Each logs in the first N users of the same list. Each would need a range of its own.
  - Each has its own run, with its own id. Something would have to start them together.
  - The deliveries can be added up, and the first and the last one found among all drivers. The time standing still can't be
    combined: one driver may receive while another waits.
