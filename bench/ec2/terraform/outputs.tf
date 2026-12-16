output "az" {
  value = local.az
}

# recorded in each run's provenance.txt — results only compare across like hardware
output "instance_type" {
  value = var.instance_type
}

output "nodes" {
  value = {
    for k, n in local.nodes : k => {
      name       = n.name
      public_ip  = aws_instance.node[k].public_ip
      private_ip = aws_instance.node[k].private_ip
    }
  }
}

output "snowflake_stage_url" {
  value = var.snowflake ? "s3://${aws_s3_bucket.stage[0].id}/${local.stage_prefix}/" : null
}

output "ssh_pem" {
  value = local_sensitive_file.pem.filename
}
