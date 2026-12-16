# Streaming CDC on AWS

This project provisions the AWS resources for a real-time MySQL change data capture (CDC) workload and deploys the application(infra + code) through GitHub Actions.

A scheduled Lambda function generates sample inserts, updates, and deletes into an Amazon RDS for MySQL database. Debezium, running on Amazon MSK Connect, captures changes from the sql table and publishes them to Amazon MSK. Two EMR Serverless spark structired streaming jobs write the raw events and a flattened, query-ready representation to Delta tables in S3, registered in the AWS Glue Data Catalog.

## What it does

This repository builds and deploys the AWS foundation and streaming workload:

- GitHub OIDC-based access for GitHub Actions to deploy to AWS
- VPC networking, subnets, gateways, security groups, and service IAM roles
- RDS for MySQL, with a scheduled Lambda producer for sample data changes
- Amazon MSK and MSK Connect with the Debezium MySQL connector
- S3 buckets for Debezium artifacts, Delta data, and streaming checkpoints
- A Glue database and an EMR Serverless Spark application
- Two streaming jobs: one writes raw CDC messages; the other flattens them into a query format Delta table

## Architecture

The diagram shows both the CDC processing path and the network dependency used to retrieve Spark packages when the raw streaming job starts.

```mermaid
flowchart LR
    MAVEN["External package repositories"]

    subgraph AWS["AWS environment — us-east-1"]
        SCHED["EventBridge Scheduler<br/>Every 2 minutes"]
        SECRET["Secrets Manager<br/>RDS credentials"]

        subgraph VPC["VPC — private workloads and public NAT subnet"]
            LAMBDA["Lambda<br/>Sample data producer"]
            RDS["RDS for MySQL<br/>ecommerce.orders"]
            CONNECT["MSK Connect<br/>Debezium"]
            MSK["Amazon MSK<br/>IAM authentication"]
            RAW["EMR Serverless<br/>Raw streaming job"]
            FLAT["EMR Serverless<br/>Flattening job"]
            NAT["NAT gateway"]
        end

        RAW_TABLE["Raw Delta table<br/>S3 + Glue Data Catalog"]
        BRONZE["Flattened Delta table<br/>S3 + Glue Data Catalog"]
    end

    SCHED --> LAMBDA
    LAMBDA -->|"Inserts, updates, deletes"| RDS
    SECRET -. "Database username/password" .-> LAMBDA
    SECRET -. "Database username/password" .-> CONNECT
    RDS -->|"MySQL CDC/binlog"| CONNECT
    CONNECT -->|"IAM authentication"| MSK
    MSK -->|"Kafka stream + IAM authentication"| RAW
    RAW --> RAW_TABLE --> FLAT --> BRONZE
    RAW -. "Downloads Kafka and MSK IAM JARs at startup" .-> NAT
    NAT --> MAVEN
```

## Repository structure

- `.github/workflows/` — The push-triggered deployment orchestrator and reusable workflows for Lambda, MSK/MSK Connect, and EMR Serverless.
- `src/infra/` — CloudFormation templates for the account-level GitHub Actions role, VPC networking, compute resources, MSK, and its Debezium connector.
- `src/producer/` — The Lambda producer that creates the sample orders table and generates random inserts, updates, and deletes, plus its dependency list.
- `src/consumer/` — `deserializer.py` streams Kafka events into the raw Delta table; `deserializer_flattening.py` parses raw Debezium events into the query-oriented table. The EMR workflow uploads `schema_bronze.py` to S3 and passes its S3 URI through `spark.submit.pyFiles`, making the schema module importable by the flattening job. `test.py` contains local parsing test data.
- `src/deployment_scripts/` — Deployment helper that gets the MSK bootstrap servers from the kafka cluster ARN so the connector can be configured.
- `src/jars/` — Debezium MSK Connect plugin archive, uploaded to S3 and referenced by the Kafka CloudFormation template.

## Resource map

The CloudFormation templates create the following resources. The account-level setup is shared; the other stacks are created separately for each deployment environment.

| Template | Resources created |
| --- | --- |
| [`setup.yml`](src/infra/setup.yml) | Account-level, environment-independent `cicd-iam` role. Its OIDC trust includes the original repository subject and any branch of the configured GitHub repository. |
| [`networking_stack.yml`](src/infra/networking_stack.yml) | VPC, two private subnets, one public subnet, internet and NAT gateways, route tables, security groups, an RDS subnet group, and IAM roles for Lambda, MSK Connect, and EMR Serverless. |
| [`compute_stack.yml`](src/infra/compute_stack.yml) | RDS MySQL and its Debezium parameter group; Lambda function and EventBridge schedule; Debezium and data/checkpoint S3 buckets; Glue database; EMR Serverless application. RDS manages its master secret in Secrets Manager. |
| [`kafka.yml`](src/infra/kafka.yml) | Private MSK cluster, broker configuration, and Debezium custom plugin. |
| [`kafka_connector.yml`](src/infra/kafka_connector.yml) | MSK Connect worker configuration and Debezium MySQL connector. |

The Lambda function resource and EMR Serverless application are created by CloudFormation. GitHub Actions deploys the Lambda producer code, uploads the Spark scripts and schema module, and submits the two EMR jobs.

The diagram shows the resources created by each template and how the environment stacks depend on one another.

```mermaid
flowchart TD
    OIDC["AWS account prerequisite<br/>GitHub OIDC provider"]
    SETUP["setup.yml<br/>Account-level IAM role: cicd-iam"]
    PUSH["Push to dev or main"]

    subgraph ENV["Environment-specific resources"]
        NET["networking_stack.yml<br/>VPC, subnets, gateways, routes<br/>Security groups, subnet group, IAM roles"]
        COMPUTE["compute_stack.yml<br/>RDS MySQL, Lambda, EventBridge schedule<br/>S3 buckets, Glue database, EMR Serverless app"]
        KAFKA["kafka.yml<br/>MSK cluster, broker configuration<br/>Debezium plugin"]
        CONNECTOR["kafka_connector.yml<br/>MSK Connect worker configuration<br/>Debezium MySQL connector"]
        LAMBDA_CODE["lambda_deployment.yml workflow<br/>Deploy Lambda producer code"]
        JOBS["emr_serverless_job_deployment.yml workflow<br/>Upload Spark scripts and schema<br/>Submit EMR streaming jobs"]
    end

    OIDC --> SETUP
    SETUP -. "OIDC role assumed by deployment workflows" .-> NET
    PUSH --> NET --> COMPUTE --> LAMBDA_CODE --> KAFKA --> CONNECTOR --> JOBS
```

## AWS networking

The [`networking_stack.yml`](src/infra/networking_stack.yml) template creates a VPC with two private subnets and one public subnet in `us-east-1`.

| Network component | Configuration |
| --- | --- |
| VPC | CIDR block `10.0.0.0/20` |
| Private subnet 1 | `10.0.0.0/24` in `use1-az2` |
| Private subnet 2 | `10.0.1.0/24` in `use1-az1` |
| Public subnet | `10.0.2.0/24` in `use1-az3` |
| Internet gateway | Attached to the VPC; the public subnet's default route points to it |
| NAT gateway | Deployed in the public subnet with an Elastic IP; private subnet default routing uses it for outbound internet access. EMR Serverless uses this route to download the Spark Kafka connector and AWS MSK IAM authentication JARs from external package repositories at job startup. |

RDS, Lambda, MSK, MSK Connect, and EMR Serverless are configured to use the private subnets. The MSK cluster has public access disabled. The NAT gateway provides outbound access from the private subnets without assigning public addresses to those services.

The security groups allow the required service-to-service connections:

- The RDS security group allows MySQL traffic on port `3306` from the Lambda and MSK Connect security groups.
- The MSK security group allows IAM-authenticated Kafka traffic on port `9098` from the MSK Connect and EMR Serverless security groups.

### Database and Kafka authentication

Debezium connects to RDS using a database username and password retrieved from Secrets Manager. It uses these credentials to maintain its MySQL connection and capture the binlog. Kafka uses IAM authentication: MSK Connect and the Spark jobs authenticate with `AWS_MSK_IAM`.

```mermaid
flowchart LR
    INTERNET["Internet"]
    IGW["Internet gateway"]

    subgraph VPC["VPC — 10.0.0.0/20"]
        subgraph PUBLIC["Public subnet — 10.0.2.0/24 · use1-az3"]
            NAT["NAT gateway<br/>Elastic IP"]
        end

        subgraph PRIVATE1["Private subnet 1 — 10.0.0.0/24 · use1-az2"]
            PRIV1["Private resources"]
        end

        subgraph PRIVATE2["Private subnet 2 — 10.0.1.0/24 · use1-az1"]
            PRIV2["Private resources"]
        end

        APP["Workloads configured for private subnets<br/>RDS · Lambda · MSK · MSK Connect<br/>EMR Serverless"]
    end

    INTERNET <--> IGW
    PUBLIC <--> IGW
    PRIV1 -.-> APP
    PRIV2 -.-> APP
    APP -->|"Outbound via private route"| NAT
    NAT --> IGW
```

## Assumptions

This setup assumes:

- One AWS account is used for the environments.
- This setup targets the standard AWS commercial partition (`aws`), not AWS GovCloud (`aws-us-gov`) or AWS China (`aws-cn`).
- This project and all environments are deployed in the US East (N. Virginia) region (`us-east-1`).
- The GitHub Actions OIDC identity provider is configured in AWS before running the deployment.
- The supported deployment branches are `dev` and `main`.

The workflows do not deploy feature or bug-fix branches. The `main` branch is the production-like environment in this repository; there is no branch named `prod` configured.

## Naming conventions

1. Environment stack names follow `<stack-name>-<env>`, where `<env>` is the deployment branch, such as `network-stack-dev` or `compute-stack-main`.
2. Resources explicitly named in CloudFormation include the environment suffix, generally as `<resource-name>-<env>`. Examples include `ecommerce-dev`, `produce_events-dev`, and `kafkaclusterdebezium-main`.
3. Some resource names have template-specific formats: the Glue database is `cdc_<env>`, and S3 bucket names include both the AWS account ID and environment.
4. `setup.yml` and its `cicd-iam` role are account-specific and environment-independent. Deploy them once per AWS account and reuse the role across environments.

## How to use it

To deploy this project into your own AWS account, fork this repository and run the workflows from your fork. Each fork owner configures the OIDC role ARN in their repository settings; the upstream repository does not need to store your account details.

### 1. Set up GitHub OIDC in your AWS account

Create the GitHub Actions OIDC identity provider in your AWS account if it does not already exist:

- Provider URL: `https://token.actions.githubusercontent.com`
- Audience: `sts.amazonaws.com`

See [AWS IAM: Create an OIDC identity provider](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html#manage-oidc-provider-console) and [GitHub's AWS OIDC guide](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws).

### 2. Create the account-level deployment role

Deploy [`setup.yml`](src/infra/setup.yml) manually through CloudFormation once in your AWS account. Set `GitHubRepository` to the repository identifier from the GitHub OIDC `sub` claim, omitting the leading `repo:` and the branch suffix. For example, if the claim starts with `repo:Sreejit12345@104053831/streaming_cdc_aws_data_engineering_project@1483857824:`, use `Sreejit12345@104053831/streaming_cdc_aws_data_engineering_project@1483857824`. The configured repository pattern allows all branches. Find this under repository > Actions > OIDC.

### 3. Configure your fork's Actions variables

In your fork, open **Settings → Secrets and variables → Actions → Variables** and add this variable:

| Variable | Value |
| --- | --- |
| `AWS_ROLE_ARN` | The `cicd-iam` role ARN from the CloudFormation stack's `redshiftIAMRoleArn` output. |

The deployment workflows use `us-east-1` as a hardcoded region. The networking template currently uses availability zone IDs from this region.

### 4. Trigger an environment deployment

Push a commit to `dev` or `main` in your fork. The [`stack_deployment.yml`](.github/workflows/stack_deployment.yml) workflow deploys the environment and calls the Lambda, Kafka, and EMR workflows in order.

## GitHub Actions pipelines

- [`stack_deployment.yml`](.github/workflows/stack_deployment.yml) — Starts on pushes to `dev` or `main`. Deploys the networking and compute stacks, then calls the Lambda, Kafka, and EMR workflows in order.
- [`lambda_deployment.yml`](.github/workflows/lambda_deployment.yml) — Packages the producer code and its dependencies, then updates the environment's Lambda function.
- [`kafka_deployment.yml`](.github/workflows/kafka_deployment.yml) — Uploads the Debezium plugin, deploys the MSK cluster and plugin, retrieves bootstrap servers, and deploys the MSK Connect connector.
- [`emr_serverless_job_deployment.yml`](.github/workflows/emr_serverless_job_deployment.yml) — Uploads the raw and flattening Spark scripts and schema, then submits both EMR Serverless streaming jobs.

## Deployment flow

The deployment sequence is:

1. Fork the repository and configure GitHub OIDC in your AWS account.
2. Deploy `setup.yml` with your fork's `OWNER/REPOSITORY`.
3. Add `AWS_ROLE_ARN` to your fork's Actions variables. The workflows use the hardcoded region `us-east-1`.
4. Push a commit to `dev` or `main`.
5. Deploy the networking and compute CloudFormation stacks.
6. Deploy the Lambda producer code.
7. Upload the Debezium plugin, then deploy the MSK cluster and MSK Connect connector.
8. Upload the Spark scripts and submit the raw and flattening EMR Serverless jobs.

The order matters because each stage consumes resources or outputs created by earlier stages.

## Operational notes

- Account bootstrap is a one-time manual step; environment infrastructure and application deployments run through GitHub Actions.
- The EventBridge schedule invokes the Lambda producer every two minutes.
- The Kafka connector captures changes from `ecommerce.orders` and publishes them to `cdc.ecommerce.orders` kakfa topic.
- Delta tables and streaming checkpoints are stored in the environment's data S3 bucket; the Glue database catalogs the tables.
- To add another environment, update both the workflow branch triggers and the `EnvironmentName` allowed values in the relevant templates.

## Summary

This repository provides the infrastructure and deployment pipeline for an end-to-end MySQL CDC demonstration. CloudFormation creates the AWS resources, while GitHub Actions deploys the producer and streaming code to move changes from RDS through Debezium and MSK into queryable Delta tables.
