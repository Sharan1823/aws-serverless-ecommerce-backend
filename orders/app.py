import json
import uuid
import boto3
from decimal import Decimal
from datetime import datetime

dynamodb = boto3.resource(
    "dynamodb",
    region_name="ap-south-1"
)

table = dynamodb.Table("Orders")


# SQS CLIENT
sqs = boto3.client(
    "sqs",
    region_name="ap-south-1"
)

QUEUE_URL = "https://sqs.ap-south-1.amazonaws.com/664267706032/order-events-queue"


# Convert DynamoDB Decimal to int
def decimal_default(obj):
    if isinstance(obj, Decimal):
        return int(obj)
    raise TypeError


def lambda_handler(event, context):

    try:

        http_method = event["httpMethod"]

        # CREATE ORDER
        if http_method == "POST":

            body = json.loads(event["body"])

            item = {
                "orderId": str(uuid.uuid4()),
                "customerName": body["customerName"],
                "product": body["product"],
                "quantity": int(body["quantity"]),
                "createdAt": datetime.utcnow().isoformat()
            }

            # SAVE TO DYNAMODB
            table.put_item(Item=item)

            # SEND EVENT TO SQS
            sqs.send_message(
                QueueUrl=QUEUE_URL,
                MessageBody=json.dumps({
                    "event": "ORDER_CREATED",
                    "order": item
                })
            )

            return {
                "statusCode": 200,
                "headers": {
                    "Content-Type": "application/json"
                },
                "body": json.dumps({
                    "message": "Order created successfully",
                    "order": item
                })
            }

        # GET REQUESTS
        elif http_method == "GET":

            path_parameters = event.get("pathParameters")

            # GET SINGLE ORDER
            if path_parameters and path_parameters.get("id"):

                order_id = path_parameters["id"]

                response = table.get_item(
                    Key={
                        "orderId": order_id
                    }
                )

                item = response.get("Item")

                return {
                    "statusCode": 200,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps(
                        item,
                        default=decimal_default
                    )
                }

            # GET ALL ORDERS
            else:

                response = table.scan()

                return {
                    "statusCode": 200,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps(
                        response["Items"],
                        default=decimal_default
                    )
                }

        # DELETE ORDER
        elif http_method == "DELETE":

            path_parameters = event.get("pathParameters")

            if path_parameters and path_parameters.get("id"):

                order_id = path_parameters["id"]

                table.delete_item(
                    Key={
                        "orderId": order_id
                    }
                )

                return {
                    "statusCode": 200,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps({
                        "message": "Order deleted successfully",
                        "deletedOrderId": order_id
                    })
                }

            else:

                return {
                    "statusCode": 400,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps({
                        "message": "Order ID is required"
                    })
                }

        # UPDATE ORDER
        elif http_method == "PUT":

            path_parameters = event.get("pathParameters")

            if path_parameters and path_parameters.get("id"):

                order_id = path_parameters["id"]

                body = json.loads(event["body"])

                response = table.update_item(
                    Key={
                        "orderId": order_id
                    },
                    UpdateExpression="""
                        SET customerName = :c,
                            product = :p,
                            quantity = :q
                    """,
                    ExpressionAttributeValues={
                        ":c": body["customerName"],
                        ":p": body["product"],
                        ":q": int(body["quantity"])
                    },
                    ReturnValues="ALL_NEW"
                )

                updated_item = response["Attributes"]

                return {
                    "statusCode": 200,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps(
                        {
                            "message": "Order updated successfully",
                            "updatedOrder": updated_item
                        },
                        default=decimal_default
                    )
                }

            else:

                return {
                    "statusCode": 400,
                    "headers": {
                        "Content-Type": "application/json"
                    },
                    "body": json.dumps({
                        "message": "Order ID is required"
                    })
                }

        else:

            return {
                "statusCode": 400,
                "headers": {
                    "Content-Type": "application/json"
                },
                "body": json.dumps({
                    "message": "Unsupported method"
                })
            }

    except Exception as e:

        return {
            "statusCode": 500,
            "headers": {
                "Content-Type": "application/json"
            },
            "body": json.dumps({
                "error": str(e)
            })
        }