import json
import boto3

sns = boto3.client(
    "sns",
    region_name="ap-south-1"
)

TOPIC_ARN = "arn:aws:sns:ap-south-1:664267706032:order-notifications"


def lambda_handler(event, context):

    try:

        for record in event["Records"]:

            body = json.loads(record["body"])

            order = body["order"]

            message = f"""
New Order Created

Customer: {order['customerName']}
Product: {order['product']}
Quantity: {order['quantity']}
Order ID: {order['orderId']}
"""

            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject="New Order Notification",
                Message=message
            )

        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Notification sent successfully"
            })
        }

    except Exception as e:

        return {
            "statusCode": 500,
            "body": json.dumps({
                "error": str(e)
            })
        }