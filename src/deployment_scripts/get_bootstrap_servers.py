# THis receives the arn of the kafka cluster as a sys arg, retrieves the bootstap servers and writes it to a special file.

import boto3
import sys,os

arn= sys.argv[1]

client=boto3.client("kafka")

response = client.get_bootstrap_brokers(
    ClusterArn=arn
)

bootstrap_server= response['BootstrapBrokerStringSaslIam']

# GITHUB_OUTPUT is a built-in environment variable in GitHub Actions that points to a temporary file path where a step writes key=value pairs so later steps in the same job can read them.
output_file = os.getenv("GITHUB_OUTPUT")

if output_file:
  with open(output_file, "a") as f:
    f.write(f"bootstrap-servers={bootstrap_server}\n")