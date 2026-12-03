variable "alert_email" { type = string }

resource "aws_sns_topic" "alerts" {
  name = "volta-pipeline-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

data "aws_iam_policy_document" "publish_alerts" {
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
}

resource "aws_iam_policy" "publish_alerts" {
  name   = "volta-publish-alerts"
  policy = data.aws_iam_policy_document.publish_alerts.json
}

resource "aws_iam_user_policy_attachment" "pipeline_alerts" {
  user       = aws_iam_user.pipeline_local.name
  policy_arn = aws_iam_policy.publish_alerts.arn
}

output "alerts_topic_arn" { value = aws_sns_topic.alerts.arn }