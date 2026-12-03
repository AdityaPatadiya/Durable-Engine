# AWS CLI Complete Command Reference

> **Important note**: AWS CLI v2 covers **350+ services** and roughly **13,000+ subcommands**. No single document can list every literal command. This reference gives you:
> - The CLI mechanics you need to run anything.
> - Every major service grouped by category.
> - The key/common commands per service with their **scope (IAM permissions)** and **required parameters**.
>
> For the exhaustive list of any service, run: `aws <service> help` and `aws <service> <command> help`.

---

## TABLE OF CONTENTS

1. [AWS CLI Fundamentals](#part-1--aws-cli-fundamentals)
2. [CLI Itself: Configuration / Auth / Meta](#part-2--cli-itself-configuration--auth--meta)
3. [Services by Category](#part-3--services-by-category)
   - [A. Compute](#category-a--compute)
   - [B. Storage](#category-b--storage)
   - [C. Databases](#category-c--databases)
   - [D. Networking & Content Delivery](#category-d--networking--content-delivery)
   - [E. Security, Identity, Compliance](#category-e--security-identity-compliance)
   - [F. Management, Governance & Observability](#category-f--management-governance--observability)
   - [G. Developer Tools](#category-g--developer-tools)
   - [H. Containers & Registry](#category-h--containers--registry)
   - [I. Analytics](#category-i--analytics)
   - [J. Machine Learning & AI](#category-j--machine-learning--ai)
   - [K. Application Integration](#category-k--application-integration)
   - [L. Migration & Transfer](#category-l--migration--transfer)
   - [M. End User Computing & Business Apps](#category-m--end-user-computing--business-apps)
   - [N. IoT & Edge](#category-n--iot--edge)
   - [O. Media Services](#category-o--media-services)
   - [P. Game/AR-VR/Blockchain/Robotics/Satellite](#category-p--game-arvr-blockchain-robotics-satellite)
   - [Q. Cost, Billing, Marketplace](#category-q--cost-billing-marketplace)
   - [R. Support & Artifacts](#category-r--support--artifacts)
4. [Universal Patterns](#part-4--universal-patterns-you-should-know)
5. [How to Discover Every Command](#part-5--how-to-discover-every-command-yourself)
6. [Extended Coverage (Additional Commands & Details)](#part-6--extended-coverage-additional-commands--details)
   - 6.1 Additional Global / Built-in CLI Tooling (history, auto-prompt, binary format)
   - 6.2 IAM Action Mapping
   - 6.3 EC2 — Additional Commands (event windows, fast launch, ENIs, DHCP, TGW routes, Client VPN, waiters)
   - 6.4 S3API — Additional (analytics/inventory/metrics configs, Object Lock, restore-object, write-get-object-response)
   - 6.5 IAM — Additional (tagging, policy versioning, OIDC mgmt, server certs, access advisor)
   - 6.6 Lambda — Additional (response streaming, layer permissions, runtime mgmt, code signing)
   - 6.7 CloudFormation — Additional (drift, stack-set ops, waiters)
   - 6.8 CloudWatch / Logs / Events — Additional (anomaly, composite alarms, Logs Insights)
   - 6.9 RDS — Additional (proxies, engine versions, cluster snapshots)
   - 6.10 DynamoDB — Additional (TTL, exports, imports, PartiQL)
   - 6.11 ECS / EKS — Additional (capacity providers, identity provider configs)
   - 6.12 KMS — Additional (HMAC, BYOK, asymmetric)
   - 6.13 Secrets Manager — Additional (resource policies, replication)
   - 6.14 SNS — Additional (publish-batch, SMS attributes)
   - 6.15 SQS — Additional (DLQ source listing, batch visibility)
   - 6.16 Step Functions — Additional (redrive, test-state)
   - 6.17 Route 53 — Additional (delegation sets, route53domains)
   - 6.18 CloudFront — Additional (cache policies, functions, realtime logs)
   - 6.19 API Gateway — Additional (REST + v2 import/export, VPC links)
   - 6.20 Cost / Billing — Additional (forecasts, anomalies, savings plans)
   - 6.21 SSM — Additional (parameter labels, run command, sessions, automation)
   - 6.22 SES — Additional (sesv2 full set)
   - 6.23 Additional Service Namespaces (~80 services not previously detailed)
   - 6.24 Standard Verb Reference (pattern recognition)
   - 6.25 Output Filtering & Scripting Recipes
   - 6.26 Quick "AccessDenied" Triage

---

# PART 1 — AWS CLI Fundamentals

## 1.1 Command Structure
```
aws [options] <command> <subcommand> [parameters]
```
- `<command>` = service (e.g., `ec2`, `s3`, `iam`, `lambda`)
- `<subcommand>` = action/API (e.g., `describe-instances`, `create-bucket`)
- Parameters = `--key value` pairs

## 1.2 Global Options (work with EVERY command)

| Option | Purpose |
|---|---|
| `--profile <name>` | Use named profile from `~/.aws/credentials` |
| `--region <region>` | Override default region (e.g., `us-east-1`) |
| `--output <format>` | `json` \| `yaml` \| `yaml-stream` \| `text` \| `table` |
| `--query <jmespath>` | Filter output via JMESPath |
| `--debug` | Full debug log |
| `--endpoint-url <url>` | Custom endpoint (LocalStack, VPC endpoint) |
| `--no-verify-ssl` | Skip SSL verification |
| `--no-paginate` | Disable auto-pagination |
| `--page-size <n>` | Items per API call |
| `--max-items <n>` | Total max items |
| `--starting-token <t>` | Resume pagination |
| `--cli-input-json <file>` | Pass parameters as JSON file |
| `--cli-input-yaml <file>` | Pass parameters as YAML file |
| `--generate-cli-skeleton` | Print input JSON template |
| `--cli-auto-prompt` | Interactive mode (CLI v2) |
| `--no-cli-pager` | Disable pager |
| `--color <on/off/auto>` | Color output |
| `--ca-bundle <path>` | Custom CA cert |

## 1.3 Help System
```
aws help                          # top-level
aws <service> help                # service help
aws <service> <cmd> help          # command help
aws help topics                   # tutorial topics
```

---

# PART 2 — CLI Itself: Configuration / Auth / Meta

## 2.1 `aws configure` — credentials & defaults

| Command | Purpose |
|---|---|
| `aws configure` | Interactive setup of access key, secret, region, output |
| `aws configure list` | Show current config |
| `aws configure list-profiles` | List all profiles |
| `aws configure get <key>` | Read a single setting |
| `aws configure set <key> <value>` | Write a single setting |
| `aws configure import --csv <file>` | Import from IAM-exported CSV |
| `aws configure sso` | Configure IAM Identity Center (SSO) |
| `aws configure sso-session` | Configure named SSO session |
| `aws configure export-credentials` | Export creds in process/env format |

**Required to run:** local file write access to `~/.aws/`. No IAM perms needed (just stores keys).

## 2.2 `aws sso` — SSO session management
- `aws sso login [--profile X]`
- `aws sso logout`
- `aws sso list-accounts`
- `aws sso list-account-roles`
- `aws sso get-role-credentials`

## 2.3 `aws sts` — temporary credentials / identity

| Command | Purpose | Required |
|---|---|---|
| `aws sts get-caller-identity` | Who am I? (account, ARN, userId) | none extra |
| `aws sts assume-role` | Assume IAM role | `sts:AssumeRole` on target role |
| `aws sts assume-role-with-saml` | SAML-federated assume | trust policy allows SAML |
| `aws sts assume-role-with-web-identity` | OIDC-federated (e.g., GitHub Actions, EKS IRSA) | trust policy allows OIDC IdP |
| `aws sts get-session-token` | Get MFA-protected temp creds | MFA device |
| `aws sts get-federation-token` | Federated user creds | `sts:GetFederationToken` |
| `aws sts decode-authorization-message` | Decode encoded deny message | `sts:DecodeAuthorizationMessage` |
| `aws sts get-access-key-info` | Reveal account that owns an access key | none |

---

# PART 3 — Services by Category

For every entry: **command pattern, key actions, scope (IAM permissions), required params**. Where a service has 100+ commands, categories of subcommands are listed rather than each one.

## CATEGORY A — COMPUTE

### A.1 EC2 (`aws ec2 ...`) — ~600 subcommands
Scope: IAM `ec2:*` actions. Region-scoped resource.

**Instance lifecycle**
- `run-instances` — launch (req: `--image-id`, `--instance-type`; opt: `--key-name`, `--security-group-ids`, `--subnet-id`, `--user-data`, `--iam-instance-profile`, `--tag-specifications`)
- `start-instances`, `stop-instances`, `reboot-instances`, `terminate-instances` (req: `--instance-ids`)
- `describe-instances`, `describe-instance-status`
- `monitor-instances`, `unmonitor-instances`
- `modify-instance-attribute`, `describe-instance-attribute`
- `get-console-output`, `get-console-screenshot`
- `get-password-data` (Windows)

**AMI**
- `create-image`, `register-image`, `deregister-image`, `copy-image`
- `describe-images`, `describe-image-attribute`, `modify-image-attribute`, `reset-image-attribute`
- `import-image`, `export-image`

**EBS Volumes**
- `create-volume`, `delete-volume`, `attach-volume`, `detach-volume`, `modify-volume`
- `describe-volumes`, `describe-volume-status`, `describe-volumes-modifications`
- `create-snapshot`, `delete-snapshot`, `copy-snapshot`, `describe-snapshots`
- `enable-fast-snapshot-restores`, `disable-fast-snapshot-restores`

**Networking (VPC primitives via ec2)**
- `create-vpc`, `delete-vpc`, `describe-vpcs`, `modify-vpc-attribute`
- `create-subnet`, `delete-subnet`, `describe-subnets`
- `create-internet-gateway`, `attach-internet-gateway`, `detach-internet-gateway`
- `create-nat-gateway`, `delete-nat-gateway`, `describe-nat-gateways`
- `create-route-table`, `create-route`, `associate-route-table`, `describe-route-tables`
- `create-security-group`, `authorize-security-group-ingress`, `authorize-security-group-egress`, `revoke-*`
- `create-network-acl`, `create-network-acl-entry`
- `create-vpc-peering-connection`, `accept-vpc-peering-connection`
- `create-vpc-endpoint`, `modify-vpc-endpoint`, `delete-vpc-endpoint`
- `create-transit-gateway`, `create-transit-gateway-vpc-attachment`
- `create-flow-logs`, `describe-flow-logs`, `delete-flow-logs`

**Elastic IPs**
- `allocate-address`, `release-address`, `associate-address`, `disassociate-address`, `describe-addresses`

**Key pairs**
- `create-key-pair`, `import-key-pair`, `delete-key-pair`, `describe-key-pairs`

**Spot / Reserved / Savings**
- `request-spot-instances`, `cancel-spot-instance-requests`, `describe-spot-instance-requests`
- `request-spot-fleet`, `modify-spot-fleet-request`, `cancel-spot-fleet-requests`
- `purchase-reserved-instances-offering`, `describe-reserved-instances`

**Placement groups, dedicated hosts, capacity reservations**
- `create-placement-group`, `delete-placement-group`
- `allocate-hosts`, `release-hosts`, `modify-hosts`
- `create-capacity-reservation`, `cancel-capacity-reservation`

**Tags**
- `create-tags`, `delete-tags`, `describe-tags`

### A.2 EC2 Auto Scaling (`aws autoscaling ...`)
- `create-auto-scaling-group` (req: `--auto-scaling-group-name`, `--min-size`, `--max-size`, `--launch-template`/`--launch-configuration-name`)
- `update-auto-scaling-group`, `delete-auto-scaling-group`, `describe-auto-scaling-groups`
- `set-desired-capacity`, `set-instance-protection`
- `attach-instances`, `detach-instances`, `terminate-instance-in-auto-scaling-group`
- `put-scaling-policy`, `delete-policy`, `execute-policy`
- `put-scheduled-update-group-action`
- `enable-metrics-collection`, `disable-metrics-collection`
- `create-launch-configuration`, `delete-launch-configuration`
- `describe-auto-scaling-instances`, `describe-policies`, `describe-scaling-activities`
- `start-instance-refresh`, `cancel-instance-refresh`

### A.3 Lambda (`aws lambda ...`)
**Functions:** `create-function`, `update-function-code`, `update-function-configuration`, `delete-function`, `get-function`, `list-functions`, `invoke`, `publish-version`
**Aliases:** `create-alias`, `update-alias`, `delete-alias`, `list-aliases`
**Permissions:** `add-permission`, `remove-permission`, `get-policy`
**Layers:** `publish-layer-version`, `delete-layer-version`, `list-layers`, `list-layer-versions`
**Triggers:** `create-event-source-mapping`, `update-event-source-mapping`, `delete-event-source-mapping`, `list-event-source-mappings`
**Concurrency:** `put-function-concurrency`, `put-provisioned-concurrency-config`
**URL/Code-Signing:** `create-function-url-config`, `put-function-code-signing-config`

Required for `create-function`: `--function-name`, `--runtime`, `--role`, `--handler`, `--code` (or `--package-type Image --code ImageUri=...`).

### A.4 ECS — `aws ecs ...`
- **Clusters:** `create-cluster`, `delete-cluster`, `describe-clusters`, `list-clusters`, `update-cluster`
- **Task Defs:** `register-task-definition`, `deregister-task-definition`, `describe-task-definition`, `list-task-definitions`
- **Services:** `create-service`, `update-service`, `delete-service`, `describe-services`, `list-services`
- **Tasks:** `run-task`, `start-task`, `stop-task`, `describe-tasks`, `list-tasks`
- **Container Instances:** `register-container-instance`, `deregister-container-instance`, `update-container-instances-state`
- **Capacity Providers:** `create-capacity-provider`, `put-cluster-capacity-providers`
- **Exec:** `execute-command` (ECS Exec; req: ECS Exec enabled & SSM agent)

### A.5 EKS — `aws eks ...`
- `create-cluster`, `delete-cluster`, `describe-cluster`, `list-clusters`, `update-cluster-config`, `update-cluster-version`
- `create-nodegroup`, `delete-nodegroup`, `update-nodegroup-config`, `update-nodegroup-version`, `describe-nodegroup`
- `create-fargate-profile`, `delete-fargate-profile`, `describe-fargate-profile`
- `create-addon`, `update-addon`, `delete-addon`, `describe-addon-versions`
- `associate-iam-oidc-provider`, `associate-identity-provider-config`
- `update-kubeconfig` (writes `~/.kube/config`)
- `create-access-entry`, `associate-access-policy`, `list-access-entries`

### A.6 AWS Batch — `aws batch ...`
- `create-compute-environment`, `update-compute-environment`, `delete-compute-environment`
- `create-job-queue`, `update-job-queue`, `delete-job-queue`
- `register-job-definition`, `deregister-job-definition`
- `submit-job`, `cancel-job`, `terminate-job`, `describe-jobs`, `list-jobs`

### A.7 Lightsail — `aws lightsail ...`
- `create-instances`, `start-instance`, `stop-instance`, `delete-instance`
- `create-disk`, `attach-disk`, `detach-disk`
- `create-load-balancer`, `attach-instances-to-load-balancer`
- `create-database`, `delete-relational-database`
- `create-static-ip`, `attach-static-ip`
- `get-bundles`, `get-blueprints`

### A.8 App Runner — `aws apprunner ...`
- `create-service`, `update-service`, `delete-service`, `pause-service`, `resume-service`
- `start-deployment`, `list-operations`
- `create-connection`, `create-auto-scaling-configuration`, `create-vpc-connector`

### A.9 Outposts / Wavelength / Local Zones
- `aws outposts list-outposts | get-outpost | create-outpost`
- `aws wavelength` (mostly via EC2)

---

## CATEGORY B — STORAGE

### B.1 S3 — TWO command sets

**B.1.a `aws s3` (high-level)**
- `aws s3 ls [s3://bucket[/prefix]]`
- `aws s3 mb s3://bucket` — make bucket
- `aws s3 rb s3://bucket [--force]` — remove bucket
- `aws s3 cp <src> <dst> [--recursive] [--exclude ... --include ...]`
- `aws s3 mv <src> <dst>`
- `aws s3 sync <src> <dst> [--delete] [--exact-timestamps] [--storage-class ...]`
- `aws s3 rm s3://... [--recursive]`
- `aws s3 presign s3://bucket/key --expires-in 3600`
- `aws s3 website s3://bucket --index-document ... --error-document ...`

**B.1.b `aws s3api` (low-level, full API)** — every S3 API mapped 1:1, e.g.:
- `create-bucket`, `delete-bucket`, `head-bucket`, `list-buckets`
- `put-object`, `get-object`, `delete-object`, `copy-object`, `head-object`, `list-objects-v2`
- `create-multipart-upload`, `upload-part`, `complete-multipart-upload`, `abort-multipart-upload`
- `put-bucket-policy`, `get-bucket-policy`, `delete-bucket-policy`
- `put-bucket-versioning`, `put-bucket-encryption`, `put-bucket-lifecycle-configuration`
- `put-bucket-cors`, `put-bucket-replication`, `put-bucket-logging`, `put-bucket-acl`
- `put-public-access-block`, `get-public-access-block`
- `put-bucket-notification-configuration`
- `put-object-tagging`, `put-object-retention`, `put-object-legal-hold`
- `put-bucket-intelligent-tiering-configuration`
- `select-object-content` (S3 Select)

Scope: `s3:*` (e.g., `s3:GetObject`, `s3:PutObject`, `s3:ListBucket`).

### B.2 S3 Control / Storage Lens — `aws s3control ...`
- `create-job` (Batch Operations), `describe-job`, `list-jobs`
- `put-public-access-block` (account-level)
- `put-storage-lens-configuration`
- `create-access-point`, `delete-access-point`, `put-access-point-policy`
- `create-multi-region-access-point`

### B.3 EBS Direct API — `aws ebs ...`
- `start-snapshot`, `complete-snapshot`, `put-snapshot-block`, `get-snapshot-block`, `list-snapshot-blocks`, `list-changed-blocks`

### B.4 EFS — `aws efs ...`
- `create-file-system`, `delete-file-system`, `describe-file-systems`
- `create-mount-target`, `delete-mount-target`, `describe-mount-targets`
- `create-access-point`, `delete-access-point`
- `put-lifecycle-configuration`, `put-backup-policy`

### B.5 FSx — `aws fsx ...`
- `create-file-system` (Windows, Lustre, ONTAP, OpenZFS), `delete-file-system`, `update-file-system`
- `create-backup`, `restore-volume-from-snapshot`
- `create-data-repository-association`, `create-data-repository-task`

### B.6 Storage Gateway — `aws storagegateway ...`
- `activate-gateway`, `create-cached-iscsi-volume`, `create-stored-iscsi-volume`
- `create-tape-with-barcode`, `create-tapes`
- `create-nfs-file-share`, `create-smb-file-share`

### B.7 S3 Glacier — `aws glacier ...`
- `create-vault`, `delete-vault`, `list-vaults`
- `upload-archive`, `delete-archive`
- `initiate-job` (`Inventory-retrieval`/`archive-retrieval`/`Select`), `describe-job`, `get-job-output`

### B.8 Backup — `aws backup ...`
- `create-backup-plan`, `update-backup-plan`, `delete-backup-plan`
- `create-backup-vault`, `delete-backup-vault`
- `start-backup-job`, `stop-backup-job`, `start-restore-job`
- `put-backup-vault-access-policy`, `put-backup-vault-lock-configuration`
- `create-framework`, `create-report-plan`

### B.9 Snow Family — `aws snowball ...`, `aws snow-device-management ...`
- `create-job`, `cancel-job`, `describe-job`, `list-jobs`, `get-job-manifest`, `get-job-unlock-code`
- `create-cluster`, `update-cluster`

### B.10 DataSync — `aws datasync ...`
- `create-location-s3`, `create-location-efs`, `create-location-nfs`, `create-location-smb`, `create-location-fsx-windows`, `create-location-hdfs`
- `create-task`, `start-task-execution`, `cancel-task-execution`

---

## CATEGORY C — DATABASES

### C.1 RDS — `aws rds ...`
- **Instances:** `create-db-instance`, `modify-db-instance`, `delete-db-instance`, `reboot-db-instance`, `start-db-instance`, `stop-db-instance`, `describe-db-instances`
- **Snapshots:** `create-db-snapshot`, `copy-db-snapshot`, `restore-db-instance-from-db-snapshot`, `restore-db-instance-to-point-in-time`
- **Parameters:** `create-db-parameter-group`, `modify-db-parameter-group`, `describe-db-parameters`
- **Subnets:** `create-db-subnet-group`, `modify-db-subnet-group`
- **Security:** `create-db-security-group`, `authorize-db-security-group-ingress`
- **Aurora:** `create-db-cluster`, `modify-db-cluster`, `failover-db-cluster`, `add-role-to-db-cluster`, `start-db-cluster`, `stop-db-cluster`, `create-global-cluster`
- **Read replicas:** `create-db-instance-read-replica`, `promote-read-replica`
- **Proxy:** `create-db-proxy`, `register-db-proxy-targets`

### C.2 DynamoDB — `aws dynamodb ...`
- **Tables:** `create-table`, `update-table`, `delete-table`, `describe-table`, `list-tables`
- **Items:** `put-item`, `get-item`, `update-item`, `delete-item`, `query`, `scan`, `batch-get-item`, `batch-write-item`
- **Indexes:** `update-table` (with `--global-secondary-index-updates`)
- **Streams:** (see `dynamodbstreams`) `describe-stream`, `get-records`, `get-shard-iterator`, `list-streams`
- **TTL/Backup/PITR:** `update-time-to-live`, `create-backup`, `restore-table-from-backup`, `update-continuous-backups`, `restore-table-to-point-in-time`
- **Global tables:** `create-global-table`, `update-global-table`
- **Transactions:** `transact-get-items`, `transact-write-items`
- **Export/Import:** `export-table-to-point-in-time`, `import-table`

### C.3 ElastiCache — `aws elasticache ...`
- `create-cache-cluster`, `modify-cache-cluster`, `delete-cache-cluster`, `reboot-cache-cluster`
- `create-replication-group`, `modify-replication-group`, `delete-replication-group`
- `create-cache-subnet-group`, `create-cache-parameter-group`
- `create-snapshot`, `copy-snapshot`, `restore-from-snapshot`
- `create-user`, `create-user-group` (Redis ACL)
- Also `aws memorydb ...` for Redis-on-MemoryDB

### C.4 Redshift — `aws redshift ...`
- `create-cluster`, `modify-cluster`, `delete-cluster`, `resize-cluster`, `pause-cluster`, `resume-cluster`
- `create-snapshot`, `restore-from-cluster-snapshot`
- `create-cluster-parameter-group`, `create-cluster-subnet-group`
- `enable-snapshot-copy`, `disable-snapshot-copy`
- Redshift Serverless: `aws redshift-serverless create-namespace | create-workgroup | ...`
- Redshift Data API: `aws redshift-data execute-statement | get-statement-result | ...`

### C.5 Other Databases
- **DocumentDB:** `aws docdb create-db-cluster | create-db-instance | failover-db-cluster ...` (mostly mirrors rds)
- **Neptune:** `aws neptune ...` (graph DB; mirrors rds)
- **Keyspaces:** `aws keyspaces create-keyspace | create-table ...` (Cassandra)
- **QLDB:** `aws qldb create-ledger | export-journal-to-s3 | ...`
- **Timestream:** `aws timestream-write create-database | create-table | write-records`, `aws timestream-query query`
- **Aurora DSQL:** `aws dsql ...`

### C.6 DMS — `aws dms ...`
- `create-replication-instance`, `create-endpoint`, `create-replication-task`
- `start-replication-task`, `stop-replication-task`, `test-connection`
- `describe-replication-tasks`, `describe-table-statistics`

---

## CATEGORY D — NETWORKING & CONTENT DELIVERY

### D.1 VPC — see EC2 (`aws ec2 ...`) above

### D.2 Route 53 — `aws route53 ...`
- `create-hosted-zone`, `delete-hosted-zone`, `list-hosted-zones`, `get-hosted-zone`
- `change-resource-record-sets` (req: `--hosted-zone-id`, `--change-batch`)
- `list-resource-record-sets`
- `register-domain` (via `aws route53domains`), `transfer-domain`, `update-domain-contact`
- `create-health-check`, `update-health-check`, `delete-health-check`
- `associate-vpc-with-hosted-zone`, `create-traffic-policy`
- Resolver: `aws route53resolver create-resolver-endpoint | create-resolver-rule`

### D.3 CloudFront — `aws cloudfront ...`
- `create-distribution`, `update-distribution`, `delete-distribution`, `get-distribution`, `list-distributions`
- `create-invalidation` (req: `--distribution-id`, `--paths`, `--caller-reference`)
- `create-origin-access-control`, `create-cache-policy`, `create-response-headers-policy`
- `create-public-key`, `create-key-group`, `create-field-level-encryption-config`
- `create-function` (CloudFront Functions), `publish-function`, `test-function`

### D.4 Elastic Load Balancing v2 — `aws elbv2 ...`
- `create-load-balancer` (Application/Network/Gateway)
- `create-target-group`, `register-targets`, `deregister-targets`
- `create-listener`, `modify-listener`, `delete-listener`
- `create-rule`, `modify-rule`
- `describe-target-health`
- Classic: `aws elb ...` (legacy)

### D.5 API Gateway
- **REST/v1:** `aws apigateway create-rest-api | create-resource | put-method | put-integration | create-deployment | create-stage | create-api-key | create-usage-plan ...`
- **HTTP/WebSocket/v2:** `aws apigatewayv2 create-api | create-route | create-integration | create-stage | create-deployment | create-domain-name`
- **Management:** `aws apigatewaymanagementapi post-to-connection | get-connection | delete-connection`

### D.6 Direct Connect — `aws directconnect ...`
- `create-connection`, `delete-connection`, `describe-connections`
- `create-private-virtual-interface`, `create-public-virtual-interface`, `create-transit-virtual-interface`
- `create-direct-connect-gateway`, `associate-direct-connect-gateway`

### D.7 Global Accelerator — `aws globalaccelerator ...`
- `create-accelerator`, `update-accelerator`, `delete-accelerator`
- `create-listener`, `create-endpoint-group`, `update-endpoint-group`

### D.8 Network Firewall, NACLs, etc.
- `aws network-firewall create-firewall | create-rule-group | create-firewall-policy`
- `aws networkmanager create-global-network | create-site | create-link`

### D.9 VPC Lattice — `aws vpc-lattice ...`
- `create-service-network`, `create-service`, `create-listener`, `create-target-group`, `create-rule`

### D.10 App Mesh — `aws appmesh ...`
- `create-mesh`, `create-virtual-service`, `create-virtual-node`, `create-virtual-router`, `create-route`

### D.11 Cloud Map — `aws servicediscovery ...`
- `create-namespace`, `create-service`, `register-instance`, `discover-instances`

---

## CATEGORY E — SECURITY, IDENTITY, COMPLIANCE

### E.1 IAM — `aws iam ...`
- **Users:** `create-user`, `delete-user`, `list-users`, `get-user`, `update-user`
- **Groups:** `create-group`, `add-user-to-group`, `remove-user-from-group`
- **Roles:** `create-role` (req: `--role-name`, `--assume-role-policy-document`), `delete-role`, `update-assume-role-policy`, `pass-role` (privilege)
- **Policies:** `create-policy`, `create-policy-version`, `delete-policy`, `attach-user-policy`, `attach-role-policy`, `attach-group-policy`, `put-user-policy` (inline), `put-role-policy`, `put-group-policy`
- **Access keys/Login:** `create-access-key`, `update-access-key`, `delete-access-key`, `create-login-profile`, `update-login-profile`
- **MFA:** `create-virtual-mfa-device`, `enable-mfa-device`, `deactivate-mfa-device`, `resync-mfa-device`
- **Service-linked roles:** `create-service-linked-role`
- **SAML/OIDC providers:** `create-saml-provider`, `create-open-id-connect-provider`
- **Instance profiles:** `create-instance-profile`, `add-role-to-instance-profile`
- **Account:** `create-account-alias`, `update-account-password-policy`
- **Reporting:** `generate-credential-report`, `get-credential-report`, `generate-service-last-accessed-details`
- **Simulator:** `simulate-principal-policy`, `simulate-custom-policy`

Scope: IAM is global (no `--region` needed for most). Requires `iam:*` actions.

### E.2 IAM Identity Center (SSO) — `aws sso-admin ...`, `aws identitystore ...`
- `create-instance`, `create-permission-set`, `provision-permission-set`
- `create-account-assignment`, `delete-account-assignment`
- `create-user`, `create-group`, `create-group-membership`

### E.3 KMS — `aws kms ...`
- `create-key` (req: nothing for simple symmetric; `--key-spec`, `--key-usage` for asymmetric)
- `enable-key`, `disable-key`, `schedule-key-deletion`, `cancel-key-deletion`
- `create-alias`, `update-alias`, `delete-alias`
- `encrypt`, `decrypt`, `re-encrypt`, `generate-data-key`, `generate-data-key-pair`
- `sign`, `verify`, `generate-mac`, `verify-mac`
- `enable-key-rotation`, `disable-key-rotation`, `get-key-rotation-status`
- `put-key-policy`, `create-grant`, `revoke-grant`
- `replicate-key` (multi-region)

### E.4 Secrets Manager — `aws secretsmanager ...`
- `create-secret`, `update-secret`, `delete-secret`, `restore-secret`
- `get-secret-value`, `put-secret-value`, `list-secrets`
- `rotate-secret`, `cancel-rotate-secret`
- `tag-resource`, `untag-resource`, `replicate-secret-to-regions`

### E.5 ACM — `aws acm ...`
- `request-certificate`, `import-certificate`, `delete-certificate`
- `describe-certificate`, `list-certificates`
- `add-tags-to-certificate`, `renew-certificate`
- ACM-PCA: `aws acm-pca create-certificate-authority | issue-certificate | revoke-certificate`

### E.6 GuardDuty — `aws guardduty ...`
- `create-detector`, `update-detector`, `delete-detector`, `list-detectors`
- `create-filter`, `create-ip-set`, `create-threat-intel-set`
- `create-members`, `invite-members`, `accept-invitation`
- `archive-findings`, `unarchive-findings`, `get-findings`

### E.7 Security Hub — `aws securityhub ...`
- `enable-security-hub`, `disable-security-hub`, `get-enabled-standards`
- `batch-enable-standards`, `batch-disable-standards`
- `get-findings`, `update-findings`, `batch-update-findings`
- `create-action-target`, `create-insight`

### E.8 Inspector v2 — `aws inspector2 ...`
- `enable`, `disable`, `list-findings`, `batch-get-account-status`
- `create-filter`, `update-filter`, `list-coverage`

### E.9 Macie — `aws macie2 ...`
- `enable-macie`, `create-classification-job`, `create-findings-filter`
- `create-custom-data-identifier`, `list-findings`

### E.10 WAF / WAFv2 / Shield
- `aws wafv2 create-web-acl | update-web-acl | associate-web-acl | create-rule-group | create-ip-set | create-regex-pattern-set`
- `aws shield create-protection | create-subscription | list-attacks` (Shield Advanced)
- `aws waf-regional ...` (legacy)

### E.11 Cognito
- **User Pools:** `aws cognito-idp create-user-pool | create-user-pool-client | admin-create-user | admin-set-user-password | sign-up | confirm-sign-up | admin-initiate-auth`
- **Identity Pools:** `aws cognito-identity create-identity-pool | get-credentials-for-identity`
- **Sync:** `aws cognito-sync ...`

### E.12 Detective, Audit Manager, Network Firewall, Firewall Manager
- `aws detective create-graph | create-members | accept-invitation`
- `aws auditmanager create-assessment | create-control | get-evidence`
- `aws fms put-policy | list-policies`

### E.13 Access Analyzer — `aws accessanalyzer ...`
- `create-analyzer`, `list-findings`, `update-findings`, `start-policy-generation`, `validate-policy`

### E.14 RAM — `aws ram ...`
- `create-resource-share`, `associate-resource-share`, `disassociate-resource-share`

### E.15 Verified Permissions / Verified Access
- `aws verifiedpermissions create-policy-store | create-policy | is-authorized`
- `aws ec2 create-verified-access-instance | create-verified-access-group`

### E.16 Private CA & Signer
- `aws signer put-signing-profile | start-signing-job | list-signing-jobs`

---

## CATEGORY F — MANAGEMENT, GOVERNANCE & OBSERVABILITY

### F.1 CloudWatch — `aws cloudwatch ...`
- `put-metric-data`, `get-metric-data`, `get-metric-statistics`, `list-metrics`
- `put-metric-alarm`, `delete-alarms`, `describe-alarms`, `set-alarm-state`
- `put-anomaly-detector`, `put-composite-alarm`
- `put-dashboard`, `get-dashboard`, `list-dashboards`

### F.2 CloudWatch Logs — `aws logs ...`
- `create-log-group`, `delete-log-group`, `put-retention-policy`
- `create-log-stream`, `delete-log-stream`
- `put-log-events`, `get-log-events`, `filter-log-events`
- `start-query`, `get-query-results`, `stop-query` (Logs Insights)
- `put-subscription-filter`, `put-metric-filter`, `put-destination`
- `tail <group> [--follow] [--since 5m] [--filter-pattern '...']`
- `create-export-task` (export to S3)

### F.3 CloudWatch Events / EventBridge — `aws events ...`
- `put-rule`, `put-targets`, `remove-targets`, `delete-rule`, `enable-rule`, `disable-rule`
- `put-events` (custom event bus)
- `create-event-bus`, `describe-event-bus`, `put-permission`
- `create-archive`, `start-replay`
- `create-connection`, `create-api-destination` (API Destinations)
- Schemas: `aws schemas create-registry | create-schema | search-schemas`
- Pipes: `aws pipes create-pipe | start-pipe | stop-pipe`
- Scheduler: `aws scheduler create-schedule | update-schedule | get-schedule`

### F.4 CloudFormation — `aws cloudformation ...`
- `create-stack`, `update-stack`, `delete-stack`, `describe-stacks`, `list-stacks`
- `create-change-set`, `execute-change-set`, `describe-change-set`
- `validate-template`, `estimate-template-cost`
- `package`, `deploy` (high-level wrappers, packaging includes uploading nested templates to S3)
- `create-stack-set`, `create-stack-instances`, `update-stack-set`, `delete-stack-set`
- `detect-stack-drift`, `describe-stack-drift-detection-status`
- `register-type`, `set-type-default-version` (CloudFormation Registry)

### F.5 Systems Manager — `aws ssm ...` (200+ subcommands)
- **Parameter Store:** `put-parameter`, `get-parameter`, `get-parameters-by-path`, `delete-parameter`, `describe-parameters`
- **Session Manager:** `start-session` (req: SSM agent + IAM perms), `terminate-session`, `resume-session`
- **Run Command:** `send-command`, `cancel-command`, `list-commands`, `list-command-invocations`, `get-command-invocation`
- **State Manager:** `create-association`, `update-association`, `delete-association`
- **Patch Manager:** `create-patch-baseline`, `register-patch-baseline-for-patch-group`
- **Inventory:** `put-inventory`, `list-inventory-entries`
- **Automation:** `start-automation-execution`, `stop-automation-execution`
- **OpsCenter:** `create-ops-item`, `update-ops-item`
- **Maintenance Windows:** `create-maintenance-window`, `register-task-with-maintenance-window`
- **Documents:** `create-document`, `update-document`, `update-document-default-version`

### F.6 Config — `aws configservice ...`
- `put-configuration-recorder`, `start-configuration-recorder`, `stop-configuration-recorder`
- `put-delivery-channel`
- `put-config-rule`, `put-organization-config-rule`
- `put-conformance-pack`, `put-organization-conformance-pack`
- `start-config-rules-evaluation`, `get-compliance-details-by-config-rule`

### F.7 CloudTrail — `aws cloudtrail ...`
- `create-trail`, `update-trail`, `delete-trail`, `start-logging`, `stop-logging`
- `lookup-events`
- `put-event-selectors`, `put-insight-selectors`
- `create-event-data-store`, `start-query` (CloudTrail Lake)

### F.8 Organizations — `aws organizations ...`
- `create-organization`, `delete-organization`
- `create-organizational-unit`, `move-account`
- `create-account`, `invite-account-to-organization`, `remove-account-from-organization`
- `create-policy` (SCP / tag / backup / AI opt-out), `attach-policy`, `detach-policy`
- `enable-policy-type`, `enable-aws-service-access`

### F.9 Control Tower — `aws controltower ...`
- `enable-control`, `disable-control`, `list-enabled-controls`
- `create-landing-zone`, `update-landing-zone`

### F.10 Service Catalog — `aws servicecatalog ...`
- `create-portfolio`, `create-product`, `associate-product-with-portfolio`
- `provision-product`, `terminate-provisioned-product`, `update-provisioned-product`
- `create-constraint`, `create-tag-option`

### F.11 Resource Groups & Tag Editor
- `aws resource-groups create-group | get-group | search-resources`
- `aws resourcegroupstaggingapi tag-resources | get-resources | get-tag-keys`

### F.12 X-Ray — `aws xray ...`
- `put-trace-segments`, `get-trace-summaries`, `batch-get-traces`
- `create-group`, `create-sampling-rule`, `get-service-graph`

### F.13 CloudWatch Synthetics & RUM
- `aws synthetics create-canary | start-canary | stop-canary`
- `aws rum create-app-monitor | put-rum-events`

### F.14 CloudWatch Application Insights, ServiceLens, Internet Monitor
- `aws application-insights create-application | create-component`
- `aws internetmonitor create-monitor`

### F.15 License Manager — `aws license-manager ...`
- `create-license-configuration`, `create-license`, `check-out-license`, `check-in-license`

### F.16 Health — `aws health ...`
- `describe-events`, `describe-event-details`, `describe-affected-entities`

### F.17 Trusted Advisor — `aws support describe-trusted-advisor-checks | refresh-trusted-advisor-check`
(Requires Business/Enterprise support)

---

## CATEGORY G — DEVELOPER TOOLS

### G.1 CodeCommit — `aws codecommit ...`
- `create-repository`, `delete-repository`, `list-repositories`
- `create-branch`, `delete-branch`, `merge-branches-by-fast-forward`
- `create-pull-request`, `merge-pull-request-by-three-way`
- `put-file`, `delete-file`, `get-file`, `get-folder`
- `create-commit`, `get-commit`, `get-differences`

### G.2 CodeBuild — `aws codebuild ...`
- `create-project`, `update-project`, `delete-project`
- `start-build`, `stop-build`, `batch-get-builds`, `list-builds-for-project`
- `start-build-batch`, `retry-build`
- `create-report-group`, `create-webhook`

### G.3 CodeDeploy — `aws deploy ...`
- `create-application`, `delete-application`
- `create-deployment-group`, `update-deployment-group`
- `create-deployment` (req: `--application-name`, `--deployment-group-name`, `--revision`)
- `stop-deployment`, `continue-deployment`
- `register-on-premises-instance`

### G.4 CodePipeline — `aws codepipeline ...`
- `create-pipeline`, `update-pipeline`, `delete-pipeline`, `get-pipeline`
- `start-pipeline-execution`, `stop-pipeline-execution`, `retry-stage-execution`
- `put-approval-result`, `enable-stage-transition`, `disable-stage-transition`

### G.5 CodeArtifact — `aws codeartifact ...`
- `create-domain`, `create-repository`, `associate-external-connection`
- `get-authorization-token`, `login` (high-level wrapper)
- `publish-package-version`, `dispose-package-versions`

### G.6 CodeStar / CodeStar-Connections / CodeGuru / CodeWhisperer (Q Developer)
- `aws codestar-connections create-connection | get-connection`
- `aws codeguru-reviewer associate-repository | list-recommendations`
- `aws codeguru-profiler create-profiling-group`
- `aws q ...` (Amazon Q Developer)

### G.7 Cloud9 — `aws cloud9 ...`
- `create-environment-ec2`, `create-environment-ssh`, `create-environment-membership`

### G.8 Cloud Development Kit (`cdk`) — separate CLI but commonly grouped:
- `cdk init`, `cdk synth`, `cdk deploy`, `cdk diff`, `cdk destroy`, `cdk bootstrap`

### G.9 SAM — `sam` CLI (separate)
- `sam init | build | deploy | local invoke | local start-api | logs | sync`

### G.10 Copilot — `copilot init | env init | svc init | svc deploy | job init`

---

## CATEGORY H — CONTAINERS & REGISTRY

### H.1 ECR — `aws ecr ...`
- `create-repository`, `delete-repository`, `describe-repositories`
- `get-login-password` (use with `docker login`)
- `put-image`, `batch-delete-image`, `list-images`, `describe-images`
- `put-lifecycle-policy`, `start-image-scan`, `describe-image-scan-findings`
- `set-repository-policy`, `put-image-tag-mutability`, `put-registry-policy`, `put-registry-scanning-configuration`
- ECR Public: `aws ecr-public ...`

### H.2 ECS / EKS — see Compute

---

## CATEGORY I — ANALYTICS

### I.1 Athena — `aws athena ...`
- `start-query-execution` (req: `--query-string`, `--result-configuration`)
- `get-query-execution`, `get-query-results`, `stop-query-execution`
- `list-query-executions`, `list-data-catalogs`
- `create-named-query`, `create-work-group`, `update-work-group`
- `create-prepared-statement`

### I.2 Glue — `aws glue ...`
- `create-database`, `create-table`, `create-partition`, `delete-table`
- `create-crawler`, `start-crawler`, `stop-crawler`, `update-crawler`
- `create-job`, `start-job-run`, `stop-job-run`, `get-job-runs`
- `create-trigger`, `start-trigger`
- `create-workflow`, `start-workflow-run`
- `create-classifier`, `create-connection`, `create-dev-endpoint`
- Glue Studio / DataBrew via `aws databrew ...`
- Lake Formation: `aws lakeformation grant-permissions | revoke-permissions | register-resource`

### I.3 EMR — `aws emr ...` (high-level) and `aws emr-containers ...`, `aws emr-serverless ...`
- `create-cluster`, `terminate-clusters`, `list-clusters`, `describe-cluster`
- `add-steps`, `cancel-steps`, `list-steps`, `wait step-complete`
- `add-instance-fleet`, `modify-instance-fleet`
- `create-security-configuration`
- EMR Serverless: `create-application`, `start-application`, `start-job-run`

### I.4 Kinesis
- **Data Streams:** `aws kinesis create-stream | put-record | put-records | get-records | get-shard-iterator | merge-shards | split-shard | describe-stream-summary`
- **Firehose:** `aws firehose create-delivery-stream | put-record | put-record-batch`
- **Analytics:** `aws kinesisanalyticsv2 create-application | start-application | add-application-input`
- **Video Streams:** `aws kinesisvideo create-stream | get-data-endpoint`, `aws kinesis-video-media get-media`

### I.5 OpenSearch — `aws opensearch ...` (formerly `aws es ...`)
- `create-domain`, `update-domain-config`, `delete-domain`, `describe-domain`
- `create-package`, `associate-package`
- OpenSearch Serverless: `aws opensearchserverless create-collection | create-security-policy`

### I.6 QuickSight — `aws quicksight ...`
- `create-data-source`, `create-data-set`, `create-analysis`, `create-dashboard`, `create-template`
- `register-user`, `describe-user`, `update-user-permissions`

### I.7 MSK (Kafka) — `aws kafka ...`
- `create-cluster`, `create-cluster-v2`, `update-cluster-configuration`, `delete-cluster`
- `create-configuration`, `update-configuration`
- `list-nodes`, `get-bootstrap-brokers`
- MSK Connect: `aws kafkaconnect create-connector | create-custom-plugin`

### I.8 Data Pipeline (legacy), AppFlow, FinSpace, Clean Rooms, DataZone
- `aws datapipeline create-pipeline | put-pipeline-definition | activate-pipeline`
- `aws appflow create-flow | start-flow | stop-flow`
- `aws cleanrooms create-collaboration | create-membership`
- `aws datazone create-domain | create-project`

---

## CATEGORY J — MACHINE LEARNING & AI

### J.1 SageMaker — `aws sagemaker ...` (huge service, 400+ commands)
- **Notebooks:** `create-notebook-instance`, `start/stop-notebook-instance`, `delete-notebook-instance`
- **Studio:** `create-domain`, `create-user-profile`, `create-app`, `create-space`
- **Training:** `create-training-job`, `stop-training-job`, `describe-training-job`, `create-hyper-parameter-tuning-job`
- **Models:** `create-model`, `delete-model`, `create-model-package`, `create-model-package-group`
- **Endpoints:** `create-endpoint-config`, `create-endpoint`, `update-endpoint`, `delete-endpoint`, `invoke-endpoint`
- **Batch Transform:** `create-transform-job`, `stop-transform-job`
- **Pipelines:** `create-pipeline`, `start-pipeline-execution`
- **Feature Store:** `create-feature-group`, `put-record`, `get-record`
- **Ground Truth:** `create-labeling-job`, `stop-labeling-job`
- **Autopilot:** `create-auto-ml-job`, `create-auto-ml-job-v2`
- **MLOps:** `create-monitoring-schedule`, `create-model-quality-job-definition`, `create-experiment`

### J.2 Bedrock — `aws bedrock ...`, `aws bedrock-runtime ...`, `aws bedrock-agent ...`
- `list-foundation-models`, `get-foundation-model`
- `create-model-customization-job`, `create-provisioned-model-throughput`
- `invoke-model`, `invoke-model-with-response-stream`, `converse`, `converse-stream`
- Agents: `create-agent`, `create-agent-action-group`, `create-knowledge-base`, `create-data-source`, `start-ingestion-job`
- Guardrails: `create-guardrail`, `apply-guardrail`

### J.3 Comprehend — `aws comprehend ...`
- `detect-entities`, `detect-key-phrases`, `detect-sentiment`, `detect-syntax`, `detect-pii-entities`, `detect-dominant-language`
- Batch: `start-entities-detection-job`, `start-sentiment-detection-job`
- Custom: `create-document-classifier`, `create-entity-recognizer`

### J.4 Rekognition — `aws rekognition ...`
- `detect-labels`, `detect-faces`, `compare-faces`, `detect-moderation-labels`, `detect-text`, `detect-protective-equipment`
- `create-collection`, `index-faces`, `search-faces-by-image`
- Video: `start-label-detection`, `start-face-detection`, `get-label-detection`
- Custom Labels: `create-project`, `create-project-version`, `start-project-version`

### J.5 Textract — `aws textract ...`
- `analyze-document`, `detect-document-text`, `analyze-expense`, `analyze-id`
- `start-document-analysis`, `start-document-text-detection`, `get-document-analysis`

### J.6 Polly — `aws polly ...`
- `synthesize-speech` (req: `--text`, `--output-format`, `--voice-id`)
- `start-speech-synthesis-task`, `get-speech-synthesis-task`
- `describe-voices`, `put-lexicon`

### J.7 Transcribe — `aws transcribe ...`
- `start-transcription-job`, `get-transcription-job`, `list-transcription-jobs`
- `start-medical-transcription-job`, `start-call-analytics-job`
- `create-vocabulary`, `create-vocabulary-filter`, `create-language-model`
- Streaming: `aws transcribe-streaming` (HTTP/2)

### J.8 Translate — `aws translate ...`
- `translate-text`, `start-text-translation-job`, `get-terminology`, `import-terminology`

### J.9 Lex — `aws lex-models-v2 ...`, `aws lex-runtime-v2 ...`
- `create-bot`, `create-intent`, `create-slot`, `create-slot-type`, `build-bot-locale`
- Runtime: `recognize-text`, `recognize-utterance`, `start-conversation`

### J.10 Personalize — `aws personalize ...`
- `create-dataset-group`, `create-dataset`, `create-solution`, `create-campaign`, `create-recommender`
- Runtime: `aws personalize-runtime get-recommendations | get-personalized-ranking`

### J.11 Forecast — `aws forecast ...`
- `create-dataset`, `create-dataset-group`, `create-predictor`, `create-forecast`
- Query: `aws forecastquery query-forecast`

### J.12 Other AI/ML
- **Kendra:** `aws kendra create-index | create-data-source | query`
- **Comprehend Medical:** `aws comprehendmedical detect-phi | detect-entities-v2`
- **Lookout for Vision/Metrics/Equipment:** `aws lookoutvision`, `aws lookoutmetrics`, `aws lookoutequipment`
- **Fraud Detector:** `aws frauddetector create-detector | get-event-prediction`
- **DeepRacer / DeepLens / DeepComposer**
- **HealthLake / HealthOmics:** `aws healthlake create-fhir-datastore`, `aws omics start-run`
- **Augmented AI (A2I):** `aws sagemaker-a2i-runtime start-human-loop`

---

## CATEGORY K — APPLICATION INTEGRATION

### K.1 SNS — `aws sns ...`
- `create-topic`, `delete-topic`, `list-topics`, `get-topic-attributes`, `set-topic-attributes`
- `subscribe`, `unsubscribe`, `confirm-subscription`, `list-subscriptions-by-topic`
- `publish` (req: `--topic-arn` or `--phone-number`, `--message`)
- `publish-batch`
- `create-platform-application`, `create-platform-endpoint` (mobile push)
- `tag-resource`, `add-permission`, `remove-permission`

### K.2 SQS — `aws sqs ...`
- `create-queue` (req: `--queue-name`), `delete-queue`, `list-queues`
- `send-message` (req: `--queue-url`, `--message-body`), `send-message-batch`
- `receive-message`, `delete-message`, `delete-message-batch`
- `change-message-visibility`, `purge-queue`
- `set-queue-attributes`, `get-queue-attributes`, `get-queue-url`
- `add-permission`, `remove-permission`

### K.3 EventBridge — see F.3

### K.4 Step Functions — `aws stepfunctions ...`
- `create-state-machine`, `update-state-machine`, `delete-state-machine`
- `start-execution`, `start-sync-execution`, `stop-execution`
- `describe-execution`, `get-execution-history`, `list-executions`
- `create-activity`, `get-activity-task`, `send-task-success`, `send-task-failure`, `send-task-heartbeat`

### K.5 Amazon MQ — `aws mq ...`
- `create-broker`, `update-broker`, `reboot-broker`, `delete-broker`
- `create-configuration`, `update-configuration`
- `create-user`, `update-user`, `delete-user`

### K.6 AppFlow, MWAA (Airflow), AppSync
- `aws appflow ...` (see I.8)
- `aws mwaa create-environment | create-cli-token | create-web-login-token`
- `aws appsync create-graphql-api | create-data-source | create-resolver | start-schema-creation`

### K.7 SES — `aws ses ...` (v1) and `aws sesv2 ...`
- `verify-email-identity`, `verify-domain-identity`, `verify-domain-dkim`
- `send-email`, `send-raw-email`, `send-bulk-email`, `send-templated-email`
- `create-receipt-rule`, `create-receipt-rule-set`
- `create-configuration-set`, `create-template`, `create-contact-list`
- `put-account-suppression-attributes`

### K.8 Pinpoint — `aws pinpoint ...`
- `create-app`, `create-campaign`, `create-segment`, `create-journey`
- `send-messages`, `send-users-messages`, `send-otp-message`
- `phone-number-validate`

---

## CATEGORY L — MIGRATION & TRANSFER

### L.1 DMS — see C.6

### L.2 Application Migration Service (MGN) — `aws mgn ...`
- `initialize-service`, `start-replication`, `start-test`, `start-cutover`, `terminate-target-instances`

### L.3 Application Discovery Service — `aws discovery ...`
- `start-data-collection-by-agent-ids`, `describe-agents`, `start-export-task`

### L.4 Migration Hub / Refactor Spaces / Transfer Family
- `aws mgh ...` (Migration Hub)
- `aws migration-hub-refactor-spaces create-environment | create-application | create-service`
- `aws transfer create-server | create-user | import-ssh-public-key` (SFTP/FTPS/FTP/AS2)

### L.5 Snow Family — see B.9

---

## CATEGORY M — END USER COMPUTING & BUSINESS APPS

- **WorkSpaces:** `aws workspaces create-workspaces | terminate-workspaces | reboot-workspaces | rebuild-workspaces | start-workspaces | stop-workspaces | modify-workspace-properties`
- **WorkSpaces Web:** `aws workspaces-web create-portal | create-browser-settings`
- **AppStream 2.0:** `aws appstream create-fleet | create-stack | create-image-builder | start-fleet | associate-fleet`
- **WorkDocs:** `aws workdocs create-folder | upload-document | get-document`
- **WorkMail:** `aws workmail create-organization | create-user | create-group | register-to-work-mail`
- **Connect (contact center):** `aws connect create-instance | create-contact-flow | start-outbound-voice-contact | get-current-metric-data`
- **Chime:** `aws chime ...`
- **Honeycode** (deprecated)
- **Alexa for Business** (deprecated)

---

## CATEGORY N — IoT & EDGE

### N.1 IoT Core — `aws iot ...`
- `create-thing`, `delete-thing`, `update-thing`, `list-things`
- `create-thing-type`, `create-thing-group`, `add-thing-to-thing-group`
- `create-keys-and-certificate`, `attach-thing-principal`, `attach-policy`
- `create-policy`, `create-topic-rule`, `enable-topic-rule`
- `create-job`, `cancel-job`, `describe-job-execution`
- `register-ca-certificate`, `register-certificate`
- `create-provisioning-template`, `create-provisioning-claim`
- Data plane: `aws iot-data publish | get-thing-shadow | update-thing-shadow`
- Jobs Data: `aws iot-jobs-data start-next-pending-job-execution`

### N.2 Greengrass v2 — `aws greengrassv2 ...`
- `create-component-version`, `create-deployment`, `cancel-deployment`
- `list-core-devices`, `list-installed-components`

### N.3 Other IoT
- `aws iotanalytics create-channel | create-pipeline | create-datastore | create-dataset`
- `aws iotevents create-detector-model | create-input | create-alarm-model`
- `aws iotsitewise create-asset | create-asset-model | create-gateway`
- `aws iotwireless create-wireless-device | create-wireless-gateway` (LoRaWAN)
- `aws iottwinmaker create-workspace | create-entity`
- `aws iotfleethub create-application`
- `aws iotfleetwise create-vehicle | create-campaign`
- `aws iotdeviceadvisor create-suite-definition | start-suite-run`

---

## CATEGORY O — MEDIA SERVICES

- **MediaConvert:** `aws mediaconvert create-job | list-jobs | create-preset | create-job-template | create-queue` (uses account-specific endpoint via `describe-endpoints`)
- **MediaLive:** `aws medialive create-channel | start-channel | stop-channel | create-input | create-input-security-group`
- **MediaPackage:** `aws mediapackage create-channel | create-origin-endpoint`, `aws mediapackage-vod create-asset`
- **MediaStore:** `aws mediastore create-container | put-container-policy`, `aws mediastore-data put-object | get-object`
- **MediaTailor:** `aws mediatailor put-playback-configuration`
- **Elastic Transcoder (legacy):** `aws elastictranscoder create-pipeline | create-job | create-preset`
- **IVS:** `aws ivs create-channel | create-stream-key | start-recording-configuration`, `aws ivschat create-room`
- **Nimble Studio:** `aws nimble create-studio`

---

## CATEGORY P — GAME, AR/VR, BLOCKCHAIN, ROBOTICS, SATELLITE

- **GameLift:** `aws gamelift create-fleet | create-game-session | create-build`, `aws gamelift-streams ...`
- **Sumerian** (deprecated)
- **Managed Blockchain:** `aws managedblockchain create-network | create-member | create-node`
- **RoboMaker:** `aws robomaker create-robot-application | create-simulation-job` (deprecated)
- **Ground Station:** `aws groundstation create-mission-profile | reserve-contact`

---

## CATEGORY Q — COST, BILLING, MARKETPLACE

- **Cost Explorer:** `aws ce get-cost-and-usage | get-cost-forecast | get-rightsizing-recommendation | get-savings-plans-purchase-recommendation | get-anomalies`
- **Budgets:** `aws budgets create-budget | update-budget | create-notification | create-subscriber`
- **Cost & Usage Reports:** `aws cur put-report-definition | describe-report-definitions`
- **Pricing API:** `aws pricing get-products | describe-services | get-attribute-values`
- **Savings Plans:** `aws savingsplans create-savings-plan | describe-savings-plans`
- **Marketplace:** `aws marketplace-catalog list-changes | start-change-set`, `aws marketplace-entitlement get-entitlements`, `aws marketplacecommerceanalytics start-support-data-export`
- **Billing Conductor:** `aws billingconductor create-billing-group | create-pricing-plan`
- **Account Management:** `aws account get-contact-information | put-contact-information | list-regions | enable-region | disable-region`

---

## CATEGORY R — SUPPORT & ARTIFACTS

- **Support API:** `aws support create-case | resolve-case | describe-cases | add-communication-to-case | describe-trusted-advisor-checks`
- **Support App in Slack:** `aws supportapp ...`
- **Artifact:** mostly Console; `aws artifact get-account-settings`

---

# PART 4 — Universal Patterns You Should Know

## 4.1 Pagination
Most `list-*` / `describe-*` commands return `NextToken` or `Marker`:
```bash
aws ec2 describe-instances --max-items 50 --starting-token <token>
```
Or let CLI auto-paginate (default).

## 4.2 Filters vs Query
- `--filters` is **server-side** (specific to each API):
  ```bash
  aws ec2 describe-instances --filters Name=instance-state-name,Values=running
  ```
- `--query` is **client-side** JMESPath:
  ```bash
  aws ec2 describe-instances --query 'Reservations[].Instances[].InstanceId'
  ```

## 4.3 Waiters
Block until a resource reaches a state:
```bash
aws ec2 wait instance-running --instance-ids i-1234567890abcdef0
aws s3api wait bucket-exists --bucket my-bucket
aws cloudformation wait stack-create-complete --stack-name my-stack
aws rds wait db-instance-available --db-instance-identifier mydb
```
Run `aws <service> wait help` for available waiters per service.

## 4.4 Output formatting
```bash
aws ec2 describe-instances --output table
aws ec2 describe-instances --output text --query 'Reservations[].Instances[].[InstanceId,State.Name]'
aws ec2 describe-instances --output yaml
```

## 4.5 Skeletons (template input files)
```bash
aws ec2 run-instances --generate-cli-skeleton input > input.json
# edit input.json
aws ec2 run-instances --cli-input-json file://input.json
```

## 4.6 Profiles & Multi-account
```bash
aws --profile dev s3 ls
AWS_PROFILE=prod aws ec2 describe-instances
```
`~/.aws/config`:
```ini
[profile prod]
role_arn = arn:aws:iam::111122223333:role/Admin
source_profile = default
mfa_serial = arn:aws:iam::444455556666:mfa/user
```

## 4.7 Environment Variables (override config)
| Variable | Purpose |
|---|---|
| `AWS_ACCESS_KEY_ID` | Static access key |
| `AWS_SECRET_ACCESS_KEY` | Static secret key |
| `AWS_SESSION_TOKEN` | Temp session token |
| `AWS_REGION` / `AWS_DEFAULT_REGION` | Region |
| `AWS_PROFILE` / `AWS_DEFAULT_PROFILE` | Active profile |
| `AWS_CONFIG_FILE` | Config file path |
| `AWS_SHARED_CREDENTIALS_FILE` | Credentials file path |
| `AWS_OUTPUT` | Default output format |
| `AWS_PAGER` | Pager (set empty to disable) |
| `AWS_CA_BUNDLE` | Custom CA bundle |
| `AWS_MAX_ATTEMPTS` | Retry attempts |
| `AWS_RETRY_MODE` | `legacy` / `standard` / `adaptive` |
| `AWS_ENDPOINT_URL` | Override endpoint globally |
| `AWS_ENDPOINT_URL_<SERVICE>` | Override per-service endpoint |

## 4.8 Common JMESPath idioms
```bash
# Just instance IDs
--query 'Reservations[].Instances[].InstanceId'

# Tag-based name lookup
--query 'Reservations[].Instances[?Tags[?Key==`Name` && Value==`web`]].InstanceId'

# Top 5 buckets by name
--query 'Buckets[0:5].Name'

# Flatten nested
--query 'Reservations[*].Instances[*].[InstanceId,InstanceType,State.Name]'
```

## 4.9 STS / Assume Role pattern
```bash
aws sts assume-role \
  --role-arn arn:aws:iam::111122223333:role/Admin \
  --role-session-name mysession

# Then export the returned creds:
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_SESSION_TOKEN=...
```

## 4.10 Required IAM Concepts (apply to every command)
1. **Action** — service:Operation (e.g., `ec2:RunInstances`)
2. **Resource** — ARN scope
3. **Condition** — IP, MFA, tag, time
4. **Principal** — who is acting (user/role/service)
5. **Policy types** — identity-based, resource-based, SCP, permissions boundary, session policy

Most `aws <service> <command>` calls require the equivalent IAM action — e.g., `aws s3api list-buckets` requires `s3:ListAllMyBuckets`. **Run `aws <service> <command> help`** — the bottom of help shows the API name (= IAM action).

---

# PART 5 — How to Discover Every Command Yourself

Since the surface is too large to memorize, learn the **discovery loop**:

## 5.1 List every service
```bash
aws help | sed -n '/AVAILABLE SERVICES/,/SEE ALSO/p'
```
Or:
```bash
aws --version       # confirm CLI v2
aws help topics
```

## 5.2 List every command for a service
```bash
aws ec2 help | sed -n '/AVAILABLE COMMANDS/,/SEE ALSO/p'
```

## 5.3 Show the schema for any command
```bash
aws ec2 run-instances help          # full docs, including all flags
aws ec2 run-instances --generate-cli-skeleton input
```

## 5.4 Use auto-prompt (CLI v2)
```bash
aws --cli-auto-prompt
# then start typing 'ec2 run-' and tab through fields
```

## 5.5 Build muscle memory by category
For each category in this doc, run `help` on the lead service. Repeat weekly until the surface feels small. There is no shortcut beyond this loop.

## 5.6 Authoritative reference
- AWS CLI Command Reference: https://docs.aws.amazon.com/cli/latest/reference/
- API Reference (per service) shows every API; CLI mirrors them in kebab-case.

---

# PART 6 — Extended Coverage (Additional Commands & Details)

This section captures additional commands, services, and CLI features not detailed in earlier parts. Treat it as a supplement to Parts 1–5; nothing here replaces what's above.

## 6.1 Additional Global / Built-in CLI Tooling

### CLI History (track every CLI call you make locally)
```bash
aws history list                  # List all past CLI invocations
aws history show <command-id>     # Show full request/response for one
```
Enable with: `aws configure set cli_history enabled`.

### Auto-Prompt (interactive parameter discovery)
```bash
aws --cli-auto-prompt                   # Global interactive mode
aws <service> <op> --cli-auto-prompt    # One-shot interactive
aws configure set cli_auto_prompt on-partial   # Auto-trigger on errors
```

### Binary Format Override
```bash
aws --cli-binary-format raw-in-base64-out lambda invoke ...
# values: raw-in-base64-out (default v2) | base64
```

### Programmatic Service Enumeration
```bash
aws --version
ls $(dirname $(which aws))/../libexec/awscli   # service models on disk
aws help | sed -n '/AVAILABLE SERVICES/,/SEE ALSO/p'
```

### Skeleton Generation (input AND output)
```bash
aws ec2 run-instances --generate-cli-skeleton input    # template for params
aws ec2 run-instances --generate-cli-skeleton output   # shape of response
```

### Help Topics
```bash
aws help topics                    # list of tutorial topics
aws help return-codes              # exit code meanings
aws help config-vars               # all config variables
aws help endpoint-url              # endpoint override usage
```

---

## 6.2 IAM Action Mapping (every CLI op = one IAM action)

Every CLI operation maps 1:1 to an IAM action: `<service>:<PascalCaseOperation>`.

| CLI command | IAM action required |
|---|---|
| `aws s3 ls` (list buckets) | `s3:ListAllMyBuckets` |
| `aws s3 ls s3://b` (list objects) | `s3:ListBucket` |
| `aws ec2 describe-instances` | `ec2:DescribeInstances` |
| `aws ec2 run-instances` | `ec2:RunInstances` (+ `iam:PassRole` if profile attached) |
| `aws iam create-user` | `iam:CreateUser` |
| `aws lambda invoke` | `lambda:InvokeFunction` |
| `aws kms decrypt` | `kms:Decrypt` |
| `aws sts assume-role` | `sts:AssumeRole` (+ trust policy on target role) |
| `aws dynamodb put-item` | `dynamodb:PutItem` |
| `aws ssm get-parameter` | `ssm:GetParameter` (+ `kms:Decrypt` if SecureString) |

**Decoding deny messages:**
```bash
aws sts decode-authorization-message --encoded-message <encoded-blob>
```
The decoded payload names the missing action, the requested resource ARN, and which policy denied.

---

## 6.3 EC2 — Additional Commands Beyond A.1

**Instance attributes / metadata / events**
- `send-diagnostic-interrupt` (force kernel panic for debugging)
- `describe-instance-types`, `describe-instance-type-offerings`
- `describe-instance-credit-specifications`, `modify-instance-credit-specification` (T-series CPU credits)
- `modify-instance-placement`, `modify-instance-event-start-time`
- `modify-instance-maintenance-options`, `modify-instance-metadata-options` (IMDSv2 enforcement)
- `modify-instance-capacity-reservation-attributes`
- `describe-instance-event-windows`, `create-instance-event-window`, `delete-instance-event-window`, `modify-instance-event-window`
- `associate-instance-event-window`, `disassociate-instance-event-window`

**AMI lifecycle additions**
- `enable-image-deprecation`, `disable-image-deprecation`
- `enable-image`, `disable-image`
- `enable-fast-launch`, `disable-fast-launch`, `describe-fast-launch-images`

**EBS additions**
- `describe-volume-attribute`, `modify-volume-attribute`
- `enable-volume-io`
- `import-snapshot`, `describe-import-snapshot-tasks`, `cancel-import-task`
- `modify-snapshot-tier`, `restore-snapshot-tier`, `restore-snapshot-from-recycle-bin`
- `lock-snapshot`, `unlock-snapshot` (Snapshot Lock for compliance)

**VPC / subnet additions**
- `create-default-vpc`
- `associate-vpc-cidr-block`, `disassociate-vpc-cidr-block`
- `modify-vpc-tenancy`
- `associate-subnet-cidr-block`, `disassociate-subnet-cidr-block`

**Routing additions**
- `replace-route`, `replace-route-table-association`
- `enable-vgw-route-propagation`, `disable-vgw-route-propagation`

**Gateway types**
- `create-egress-only-internet-gateway`, `delete-egress-only-internet-gateway`
- `create-carrier-gateway`, `delete-carrier-gateway` (Wavelength)

**Security group rules**
- `update-security-group-rule-descriptions-ingress`
- `update-security-group-rule-descriptions-egress`
- `modify-security-group-rules`

**Network ACLs**
- `replace-network-acl-entry`, `replace-network-acl-association`

**Elastic IPs (legacy/EC2-Classic)**
- `move-address-to-vpc`, `restore-address-to-classic`

**ENI (Network Interfaces) — full set**
- `create-network-interface`, `delete-network-interface`, `describe-network-interfaces`
- `attach-network-interface`, `detach-network-interface`
- `modify-network-interface-attribute`, `reset-network-interface-attribute`
- `assign-private-ip-addresses`, `unassign-private-ip-addresses`
- `assign-ipv6-addresses`, `unassign-ipv6-addresses`

**DHCP options**
- `create-dhcp-options`, `delete-dhcp-options`, `describe-dhcp-options`
- `associate-dhcp-options`

**VPC endpoint service (for sharing endpoints)**
- `create-vpc-endpoint-service-configuration`
- `accept-vpc-endpoint-connections`, `reject-vpc-endpoint-connections`

**Transit Gateway routing**
- `create-transit-gateway-route`, `delete-transit-gateway-route`
- `create-transit-gateway-route-table`

**Client VPN**
- `create-client-vpn-endpoint`, `delete-client-vpn-endpoint`

**VPN tunnel**
- `modify-vpn-tunnel-options`

**Spot price history**
- `describe-spot-price-history`

**Reserved Instances modifications**
- `modify-reserved-instances`, `describe-reserved-instances-modifications`

**Capacity reservation modify**
- `modify-capacity-reservation`

**Hosts modify**
- `modify-hosts`

**Launch template versions**
- `create-launch-template-version`, `modify-launch-template`

**Fleet operations**
- `create-fleet`, `delete-fleets`, `describe-fleets`, `modify-fleet`

### EC2 Waiters (full list)
```
instance-running, instance-stopped, instance-terminated, instance-status-ok,
instance-exists, system-status-ok,
volume-available, volume-in-use, volume-deleted,
snapshot-completed,
vpc-available, vpc-exists,
subnet-available,
nat-gateway-available, nat-gateway-deleted,
key-pair-exists,
image-available, image-exists,
export-task-completed, export-task-cancelled,
conversion-task-completed, conversion-task-cancelled, conversion-task-deleted,
bundle-task-complete,
password-data-available,
network-interface-available,
security-group-exists,
internet-gateway-exists,
customer-gateway-available,
vpn-connection-available, vpn-connection-deleted
```

---

## 6.4 S3API — Additional Bucket / Object Commands

**Bucket policy status & ownership**
- `get-bucket-policy-status`
- `get-bucket-ownership-controls`, `put-bucket-ownership-controls`, `delete-bucket-ownership-controls`

**Bucket replication**
- `get-bucket-replication`, `put-bucket-replication`, `delete-bucket-replication`

**Request payment**
- `get-bucket-request-payment`, `put-bucket-request-payment`

**Transfer acceleration**
- `get-bucket-accelerate-configuration`, `put-bucket-accelerate-configuration`

**Analytics / Inventory / Metrics configurations**
- `get-bucket-analytics-configuration`, `list-bucket-analytics-configurations`, `put-bucket-analytics-configuration`, `delete-bucket-analytics-configuration`
- `get-bucket-inventory-configuration`, `list-bucket-inventory-configurations`, `put-bucket-inventory-configuration`, `delete-bucket-inventory-configuration`
- `get-bucket-metrics-configuration`, `list-bucket-metrics-configurations`, `put-bucket-metrics-configuration`, `delete-bucket-metrics-configuration`

**Object Lock**
- `get-object-lock-configuration`, `put-object-lock-configuration`

**Object additions**
- `get-object-attributes`
- `get-object-torrent`
- `restore-object` (Glacier restore)
- `write-get-object-response` (S3 Object Lambda)
- `upload-part-copy` (multipart with copy source)

**Object legal hold / retention**
- `get-object-legal-hold`, `put-object-legal-hold`
- `get-object-retention`, `put-object-retention`

---

## 6.5 IAM — Additional Commands Beyond E.1

**User tagging**
- `tag-user`, `untag-user`, `list-user-tags`

**Role tagging**
- `tag-role`, `untag-role`, `list-role-tags`

**Attached policy listing**
- `list-attached-user-policies`, `list-attached-group-policies`, `list-attached-role-policies`

**Policy versioning**
- `list-policy-versions`, `set-default-policy-version`

**Instance profile mgmt**
- `add-role-to-instance-profile`, `remove-role-from-instance-profile`

**Access key mgmt**
- `update-access-key`, `get-access-key-last-used`

**OIDC provider mgmt**
- `add-client-id-to-open-id-connect-provider`
- `remove-client-id-from-open-id-connect-provider`
- `update-open-id-connect-provider-thumbprint`

**Server certificates (legacy, ACM preferred)**
- `upload-server-certificate`, `delete-server-certificate`, `get-server-certificate`
- `list-server-certificates`, `update-server-certificate`

**Account-level**
- `get-account-summary`, `get-account-authorization-details`
- `get-account-password-policy`, `update-account-password-policy`, `delete-account-password-policy`
- `list-account-aliases`, `create-account-alias`, `delete-account-alias`

**Access advisor / service-last-accessed**
- `generate-service-last-accessed-details`
- `get-service-last-accessed-details`
- `get-service-last-accessed-details-with-entities`

**Service-linked role deletion status**
- `get-service-linked-role-deletion-status`

---

## 6.6 Lambda — Additional Commands Beyond A.3

**Streaming response invoke**
- `invoke-with-response-stream` (response streaming)
- `invoke-async` (legacy; prefer `invoke` with `--invocation-type Event`)

**Layer permissions**
- `add-layer-version-permission`, `remove-layer-version-permission`
- `get-layer-version-policy`
- `get-layer-version-by-arn`

**Runtime management**
- `get-runtime-management-config`, `put-runtime-management-config`

**Concurrency reads**
- `get-function-concurrency`, `delete-function-concurrency`
- `list-provisioned-concurrency-configs`

**Code signing config**
- `create-code-signing-config`, `delete-code-signing-config`
- `get-code-signing-config`, `update-code-signing-config`, `list-code-signing-configs`
- `put-function-code-signing-config`, `get-function-code-signing-config`, `delete-function-code-signing-config`

**Tagging**
- `list-tags`, `tag-resource`, `untag-resource`

**Account**
- `get-account-settings`

**Versions**
- `list-versions-by-function`

**Function URL**
- `get-function-url-config`, `list-function-url-configs`

---

## 6.7 CloudFormation — Additional Commands Beyond F.4

- `describe-stack-events`, `describe-stack-resources`, `list-stack-resources`
- `get-template`, `get-template-summary`
- `list-change-sets`, `delete-change-set`
- `describe-stack-resource-drifts`
- `update-stack-instances`, `delete-stack-instances`, `list-stack-sets`
- `list-stack-set-operations`, `list-stack-set-operation-results`
- `cancel-update-stack`, `continue-update-rollback`, `signal-resource`

### CloudFormation Waiters
```
stack-create-complete, stack-update-complete, stack-delete-complete,
stack-exists, stack-import-complete, stack-rollback-complete,
change-set-create-complete,
type-registration-complete
```

---

## 6.8 CloudWatch / Logs / Events — Additional Commands

### cloudwatch
- `describe-alarms-for-metric`, `disable-alarm-actions`, `enable-alarm-actions`
- `put-anomaly-detector`, `describe-anomaly-detectors`, `delete-anomaly-detector`
- `put-composite-alarm`
- `put-insight-rule`, `get-insight-rule-report`, `disable-insight-rules`, `enable-insight-rules`

### logs (CloudWatch Logs)
- `tail <log-group> [--follow] [--since 5m] [--filter-pattern '...']`
- `put-metric-filter`, `delete-metric-filter`, `describe-metric-filters`
- `put-subscription-filter`, `delete-subscription-filter`, `describe-subscription-filters`
- `start-query`, `get-query-results`, `stop-query`, `describe-queries` (Logs Insights)
- `put-destination`, `put-destination-policy` (cross-account log streaming)
- `describe-log-groups`, `describe-log-streams` (already in F.2 — included for completeness)

### events / eventbridge
- `list-rules`, `describe-rule`, `enable-rule`, `disable-rule`
- `list-targets-by-rule`
- `put-partner-events`
- `list-event-buses`, `describe-event-bus`
- `delete-archive`, `cancel-replay` (in addition to F.3)

---

## 6.9 RDS — Additional Commands

- `add-tags-to-resource`, `list-tags-for-resource`, `remove-tags-from-resource`
- `describe-db-engine-versions`, `describe-orderable-db-instance-options`
- `create-db-cluster-snapshot`, `restore-db-cluster-from-snapshot`
- `create-db-proxy`, `modify-db-proxy`, `describe-db-proxies`
- `describe-db-snapshots`, `copy-db-snapshot`
- `create-option-group`, `create-db-security-group`

---

## 6.10 DynamoDB — Additional Commands

- `update-time-to-live`, `describe-time-to-live`
- `enable-kinesis-streaming-destination`, `disable-kinesis-streaming-destination`
- `describe-continuous-backups`, `update-continuous-backups`
- `list-exports`, `describe-export`
- `list-imports`, `describe-import`
- **PartiQL:** `execute-statement`, `execute-transaction`, `batch-execute-statement`

---

## 6.11 ECS / EKS — Additional Commands

### ECS
- `create-capacity-provider`, `put-cluster-capacity-providers`
- `register-container-instance`, `deregister-container-instance`, `list-container-instances`
- `update-container-agent`, `update-container-instances-state`

### EKS
- `list-identity-provider-configs`
- `disassociate-identity-provider-config`

---

## 6.12 KMS — Additional Commands

- `cancel-key-deletion`, `update-key-description`
- `update-alias`
- `list-grants` (in addition to create/retire/revoke)
- `generate-data-key-pair`, `generate-data-key-without-plaintext`
- `generate-mac`, `verify-mac` (HMAC keys)
- `import-key-material`, `get-parameters-for-import`, `delete-imported-key-material` (BYOK)
- `get-public-key` (asymmetric)

---

## 6.13 Secrets Manager — Additional Commands

- `update-secret-version-stage`
- `get-resource-policy`, `put-resource-policy`, `delete-resource-policy`, `validate-resource-policy`
- `replicate-secret-to-regions`, `remove-regions-from-replication`, `stop-replication-to-replica`

---

## 6.14 SNS — Additional Commands

- `publish-batch`
- `add-permission`, `remove-permission`
- `delete-endpoint`, `list-endpoints-by-platform-application`
- `list-phone-numbers-opted-out`, `opt-in-phone-number`, `set-sms-attributes`
- `confirm-subscription`, `get-subscription-attributes`, `set-subscription-attributes`
- `list-subscriptions`

---

## 6.15 SQS — Additional Commands

- `add-permission`, `remove-permission`
- `list-dead-letter-source-queues`
- `tag-queue`, `untag-queue`, `list-queue-tags`
- `change-message-visibility-batch`

---

## 6.16 Step Functions — Additional Commands

- `redrive-execution` (re-run failed executions from failure point)
- `test-state` (test a single state without running the SM)
- `validate-state-machine-definition` (lint ASL JSON)
- `list-tags-for-resource`, `tag-resource`, `untag-resource`

---

## 6.17 Route 53 — Additional Commands

### route53
- `update-hosted-zone-comment`
- `get-change` (track propagation status)
- `disassociate-vpc-from-hosted-zone`
- `create-reusable-delegation-set`, `list-reusable-delegation-sets`
- `create-traffic-policy-instance`, `list-traffic-policies`

### route53domains
- `register-domain`, `renew-domain`, `transfer-domain`, `delete-domain`, `list-domains`
- `get-domain-detail`, `update-domain-contact`
- `enable-domain-auto-renew`, `disable-domain-auto-renew`
- `enable-domain-transfer-lock`, `disable-domain-transfer-lock`

---

## 6.18 CloudFront — Additional Commands

- `get-distribution-config` (needed for `update-distribution`)
- `get-invalidation`, `list-invalidations`
- `create-cache-policy`, `list-cache-policies`, `get-cache-policy`
- `create-origin-request-policy`
- `create-key-group`, `create-public-key`
- `create-field-level-encryption-config`
- **CloudFront Functions:** `create-function`, `publish-function`, `test-function`, `describe-function`, `delete-function`, `update-function`, `get-function`
- `create-realtime-log-config`, `list-realtime-log-configs`
- `associate-alias`, `list-conflicting-aliases`

---

## 6.19 API Gateway — Additional Commands

### apigateway (REST)
- `import-rest-api`, `put-rest-api`
- `update-rest-api`
- `get-resources`, `update-resource`
- `update-method`, `delete-method`, `get-method`
- `put-method-response`, `put-integration`, `put-integration-response`
- `delete-deployment`, `get-deployments`
- `update-stage`, `delete-stage`
- `create-authorizer`, `test-invoke-method`, `test-invoke-authorizer`
- `flush-stage-cache`, `flush-stage-authorizers-cache`
- `create-domain-name`, `create-base-path-mapping`
- `import-api-keys`

### apigatewayv2 (HTTP / WebSocket)
- `import-api`, `reimport-api`
- `create-vpc-link`, `get-vpc-links`
- `export-api`
- `create-api-mapping`

---

## 6.20 Cost / Billing — Additional Commands

### ce (Cost Explorer)
- `get-cost-and-usage-with-resources`
- `get-cost-forecast`, `get-usage-forecast`
- `get-dimension-values`, `get-tags`
- `create-cost-category-definition`, `get-cost-categories`
- `get-rightsizing-recommendation`
- `get-savings-plans-utilization`, `get-reservation-utilization`
- `get-anomalies`, `create-anomaly-monitor`
- `get-savings-plans-purchase-recommendation`

### pricing
- `get-products`, `describe-services`, `get-attribute-values`

### budgets
- `update-budget`, `delete-budget`, `describe-budget`
- `create-notification`, `describe-notifications-for-budget`
- `create-subscriber`, `describe-subscribers-for-notification`

---

## 6.21 SSM (Systems Manager) — Additional Commands

### Parameter Store
- `label-parameter-version`, `unlabel-parameter-version`
- `get-parameter-history`
- `delete-parameters` (batch delete)
- `get-parameters` (batch get by name)

### Run Command
- `cancel-command`, `list-commands`, `list-command-invocations`, `get-command-invocation`

### Sessions
- `describe-sessions`, `resume-session`

### Documents (full set)
- `create-document`, `delete-document`, `describe-document`, `get-document`
- `list-documents`, `update-document`, `update-document-default-version`

### Patch / Compliance / Inventory
- `create-patch-baseline`, `register-patch-baseline-for-patch-group`
- `describe-patch-baselines`, `describe-patch-groups`
- `list-compliance-items`, `put-compliance-items`, `list-resource-compliance-summaries`
- `list-inventory-entries`, `put-inventory`, `get-inventory`

### Maintenance Windows
- `create-maintenance-window`
- `register-target-with-maintenance-window`
- `register-task-with-maintenance-window`

### Automation
- `start-automation-execution`, `stop-automation-execution`
- `describe-automation-executions`, `send-automation-signal`

### State Manager
- `create-association`, `update-association`, `delete-association`
- `describe-association`, `list-associations`
- `start-associations-once`

---

## 6.22 SES — Additional Commands

### sesv2 (preferred over v1)
- `create-email-identity`, `delete-email-identity`, `list-email-identities`, `get-email-identity`
- `put-email-identity-dkim-attributes`
- `put-email-identity-mail-from-attributes`
- `put-email-identity-feedback-attributes`
- `send-email`, `send-bulk-email`
- `create-configuration-set`, `delete-configuration-set`, `list-configuration-sets`
- `put-configuration-set-delivery-options`
- `create-contact-list`, `create-contact`
- `send-custom-verification-email`
- `create-email-template`, `update-email-template`, `delete-email-template`
- `create-deliverability-test-report`, `get-deliverability-test-report`

---

## 6.23 Additional Service Namespaces (Complete Inventory)

The following service namespaces exist in CLI v2 and were not individually expanded earlier. Each follows the same `aws <service> help` discovery pattern.

### Compute (additions)
- `ec2-instance-connect` — push SSH keys for short-lived sessions
- `imagebuilder` — EC2 Image Builder pipelines
- `compute-optimizer` — right-sizing recommendations
- `serverlessrepo` — Serverless Application Repository

### Storage (additions)
- `s3outposts` — S3 on Outposts
- `dlm` — Data Lifecycle Manager (EBS snapshot scheduling)
- `backup-gateway` — on-prem Backup Gateway
- `snow-device-management` — manage deployed Snowcones
- `snowball` — Snowball job lifecycle

### Database (additions)
- `rds-data` — RDS Data API (HTTP query for Aurora Serverless)
- `dynamodbstreams` — DynamoDB Streams reads
- `neptune-graph` — Neptune Analytics
- `neptunedata` — Neptune data plane queries
- `docdb-elastic` — DocumentDB Elastic Clusters
- `qldb-session` — QLDB session API

### Networking (additions)
- `route53-recovery-cluster` — ARC routing controls
- `route53-recovery-control-config` — ARC config
- `route53-recovery-readiness` — ARC readiness checks
- `route53profiles` — Route 53 Profiles
- `route53resolver` — DNS Resolver endpoints/rules
- `cloudfront-keyvaluestore` — CloudFront KV Store
- `mediaconnect` — Live video transport

### Security (additions)
- `iam-roles-anywhere` — IAM Roles Anywhere (X.509 → IAM)
- `sso-oidc` — SSO OIDC token endpoint
- `inspector-scan` — on-demand SBOM scan
- `entityresolution` — record matching service
- `resiliencehub` — application resilience scoring
- `cloudhsm`, `cloudhsmv2` — HSM clusters
- `payment-cryptography`, `payment-cryptography-data` — payment HSM operations

### Management (additions)
- `cloudtrail-data` — CloudTrail Lake ingestion
- `eventbridge` — alias namespace for `events`
- `tag` — Resource Groups Tagging legacy
- `account` — manage account contact / regions
- `control-catalog` — Control Catalog (governance controls)
- `license-manager-linux-subscriptions`
- `license-manager-user-subscriptions`
- `service-quotas`
- `servicecatalog-appregistry` — Application Registry
- `ssm-contacts`, `ssm-incidents`, `ssm-sap`, `ssm-quicksetup`, `ssm-guiconnect`
- `resource-explorer-2` — multi-region resource search
- `wellarchitected` — Well-Architected Tool
- `launch-wizard` — Launch Wizard for SAP/AD/etc.
- `application-insights` — CloudWatch App Insights
- `notifications`, `notificationscontacts` — User Notifications
- `observabilityadmin` — Observability admin

### Application Integration (additions)
- `pinpoint-email`, `pinpoint-sms-voice`, `pinpoint-sms-voice-v2`
- `b2bi` — B2B Data Interchange (EDI)
- `swf` — Simple Workflow (legacy)

### Containers (additions)
- `eks-auth` — EKS Pod Identity authentication

### Developer Tools (additions)
- `codeguru-security` — code security scanning
- `codestar-notifications`
- `cloudshell` — manage CloudShell sessions
- `devops-guru` — operational anomaly detection
- `fis` — Fault Injection Simulator (chaos engineering)

### Analytics (additions)
- `kinesisanalytics` (v1, legacy)
- `kinesis-video-archived-media`, `kinesis-video-media`
- `kinesis-video-signaling`, `kinesis-video-webrtc-storage`
- `dataexchange` — AWS Data Exchange
- `cleanroomsml` — Clean Rooms ML
- `finspace`, `finspace-data` — Financial Services data hub
- `migrationhub-config`, `migrationhuborchestrator`, `migrationhubstrategy`

### Machine Learning (additions)
- `sagemaker-runtime`, `sagemaker-edge`, `sagemaker-featurestore-runtime`
- `sagemaker-geospatial`, `sagemaker-metrics`
- `bedrock-data-automation`, `bedrock-data-automation-runtime`
- `q`, `qbusiness`, `qconnect`, `qapps` — Amazon Q variants
- `forecastquery`
- `kendra-ranking`
- `lex-models`, `lex-runtime` (v1, legacy)
- `lexv2-models`, `lexv2-runtime`
- `mechanicalturk` (mturk)
- `machinelearning` (legacy Amazon ML)
- `personalize-events`

### IoT (additions)
- `iotsecuretunneling`, `iotthingsgraph` (deprecated)
- `iotdeviceadvisor`
- `greengrass` (v1, legacy)

### Game Tech / Media (additions)
- `gamesparks` (deprecated)
- `mediapackagev2`, `mediapackage-vod`
- `ivs-realtime` — IVS real-time streaming
- `deadline` — Deadline Cloud (render farms)

### End User Computing (additions)
- `workspaces-thin-client`
- `workdocs`, `workmail`, `workmailmessageflow`
- `worklink` (deprecated)

### Customer Engagement (additions)
- `connectcampaigns`, `connectcases`
- `connect-contact-lens`, `connectparticipant`
- `customer-profiles`, `voice-id`
- `chime-sdk-identity`, `chime-sdk-meetings`, `chime-sdk-media-pipelines`
- `chime-sdk-messaging`, `chime-sdk-voice`
- `wisdom` — Connect Wisdom (knowledge base)

### Business Applications (additions)
- `appintegrations`, `chatbot`
- `marketplace-agreement`, `marketplace-deployment`, `marketplace-reporting`
- `mailmanager`
- `pi` — Performance Insights
- `bcm-data-exports`, `bcm-pricing-calculator`
- `freetier`, `cost-optimization-hub`, `purchasing`

### Robotics / Quantum / Satellite / Blockchain (additions)
- `braket` — quantum computing
- `managedblockchain-query` — query blockchain data

### Specialty (additions)
- `appconfig`, `appconfigdata` — AppConfig dynamic configuration
- `application-autoscaling` — Application Auto Scaling (DynamoDB, ECS, etc.)
- `autoscaling-plans` — predictive scaling plans
- `arc-zonal-shift` — Application Recovery Controller zonal shift
- `artifact` — AWS Artifact (compliance reports)
- `repostspace` — re:Post Private
- `taxsettings` — tax registration management
- `simspaceweaver` — spatial simulations
- `supplychain` — AWS Supply Chain
- `pca-connector-ad`, `pca-connector-scep` — PCA connectors
- `socialmessaging` — End User Messaging Social
- `entityresolution` — entity resolution

---

## 6.24 Standard Verb Reference (pattern recognition)

Once you internalize these verbs, you can guess most commands without looking them up:

| Verb | Purpose | Example |
|---|---|---|
| `list-*` | Enumerate resources (paginated) | `aws s3api list-buckets` |
| `describe-*` | Detailed metadata | `aws ec2 describe-instances` |
| `get-*` | Fetch single resource | `aws iam get-user` |
| `create-*` | Create resource | `aws ec2 create-vpc` |
| `update-*` | Modify resource | `aws lambda update-function-code` |
| `put-*` | Idempotent upsert | `aws s3api put-object` |
| `delete-*` | Delete resource | `aws ec2 delete-vpc` |
| `start-*` / `stop-*` | Lifecycle | `aws ec2 start-instances` |
| `tag-resource` / `untag-resource` | Tagging | `aws lambda tag-resource` |
| `enable-*` / `disable-*` | Toggle features | `aws guardduty enable-organization-admin-account` |
| `attach-*` / `detach-*` | Associate / disassociate | `aws iam attach-role-policy` |
| `associate-*` / `disassociate-*` | Bind two resources | `aws ec2 associate-route-table` |
| `register-*` / `deregister-*` | Add/remove from a registry | `aws ecs register-task-definition` |
| `import-*` / `export-*` | Data import/export jobs | `aws ec2 import-image` |
| `copy-*` | Cross-region/account copy | `aws ec2 copy-snapshot` |
| `wait` | Block until state reached | `aws ec2 wait instance-running` |
| `invoke` | Synchronous call | `aws lambda invoke` |
| `publish-*` | Make immutable version | `aws lambda publish-version` |
| `batch-*` | Bulk operation | `aws dynamodb batch-write-item` |
| `simulate-*` | Dry-run policy evaluation | `aws iam simulate-principal-policy` |

---

## 6.25 Output Filtering & Scripting Recipes

### JMESPath query (client-side)
```bash
aws ec2 describe-instances \
  --query 'Reservations[].Instances[?State.Name==`running`].[InstanceId,InstanceType,PrivateIpAddress]' \
  --output table
```

### Server-side filter (cheaper, faster)
```bash
aws ec2 describe-instances --filters "Name=instance-state-name,Values=running"
```

### Combined filter + query
```bash
aws ec2 describe-instances \
  --filters "Name=tag:Env,Values=prod" \
  --query 'Reservations[].Instances[].InstanceId' \
  --output text
```

### Tag-based name lookup
```bash
aws ec2 describe-instances \
  --query 'Reservations[].Instances[?Tags[?Key==`Name` && Value==`web`]].InstanceId'
```

### Pagination control
```bash
aws <service> <op> --max-items N --page-size N --starting-token TOKEN
aws <service> <op> --no-paginate
```

### Pipe-friendly output
```bash
aws ec2 describe-instances \
  --query 'Reservations[].Instances[].InstanceId' \
  --output text | tr '\t' '\n' | xargs -I{} aws ec2 stop-instances --instance-ids {}
```

---

## 6.26 Quick "AccessDenied" Triage

When a CLI call returns `AccessDenied`:

1. **Read the error** — modern errors name the exact action and resource ARN.
2. **Decode encoded messages**:
   ```bash
   aws sts decode-authorization-message --encoded-message <blob>
   ```
3. **Verify identity**:
   ```bash
   aws sts get-caller-identity
   ```
4. **Simulate the policy**:
   ```bash
   aws iam simulate-principal-policy \
     --policy-source-arn arn:aws:iam::123:role/MyRole \
     --action-names ec2:RunInstances \
     --resource-arns '*'
   ```
5. **Common gotchas**:
   - SCP at organization level blocking the action
   - Permissions boundary capping the role
   - Resource-based policy (S3 bucket policy, KMS key policy) explicitly denying
   - Session policy (when using `assume-role` with `--policy`) restricting the session
   - Missing `iam:PassRole` when launching resources with an instance profile/role
   - VPC endpoint policy restricting which principals/resources can be accessed

---

## NEXT STEPS

Tell which service you want exhaustively expanded (every single subcommand, every required parameter, every IAM action), e.g.:
- "Give me **every** EC2 command"
- "Give me **every** IAM command"
- "Give me **every** S3 / S3API command"

Each of those will be its own dedicated reference (typically 200–600 commands per service).
