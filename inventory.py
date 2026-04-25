import json
import boto3
import os
import uuid
from decimal import Decimal

dynamodb = boto3.resource('dynamodb')
sns      = boto3.client('sns')

TABLE_NAME      = os.environ['TABLE_NAME']
SNS_TOPIC_ARN   = os.environ.get('SNS_TOPIC_ARN', '')
LOW_STOCK       = int(os.environ.get('LOW_STOCK_THRESHOLD', 10))

table = dynamodb.Table(TABLE_NAME)


def lambda_handler(event, context):
    method = event.get('httpMethod', 'GET')
    path   = event.get('path', '/')
    body   = json.loads(event.get('body') or '{}')
    params = event.get('queryStringParameters') or {}
    print("EVENT:", json.dumps(event))

    # Route the request
    if method == 'GET' and path == '/products':
        return get_all_products()

    if method == 'GET' and path.startswith('/products/'):
        product_id = path.split('/')[-1]
        return get_product(product_id)

    if method == 'POST' and path == '/products':
        return create_product(body)

    if method == 'PUT' and path.startswith('/products/'):
        product_id = path.split('/')[-1]
        return update_stock(product_id, body)

    if method == 'DELETE' and path.startswith('/products/'):
        product_id = path.split('/')[-1]
        return delete_product(product_id)

    return respond(404, {'error': 'Route not found'})


# ── GET all products ──────────────────────────────────────────────
def get_all_products():
    result = table.scan()
    items  = result.get('Items', [])
    return respond(200, {'products': items, 'count': len(items)})


# ── GET single product ────────────────────────────────────────────
def get_product(product_id):
    result = table.get_item(Key={'product_id': product_id})
    item   = result.get('Item')
    if not item:
        return respond(404, {'error': f'Product {product_id} not found'})
    return respond(200, item)


# ── POST create product ───────────────────────────────────────────
def create_product(body):
    product_id = body.get('product_id') or str(uuid.uuid4())[:8]
    item = {
        'product_id': product_id,
        'name':       body.get('name', 'Unnamed Product'),
        'price':      Decimal(str(body.get('price', 0))),
        'quantity':   int(body.get('quantity', 0)),
        'category':   body.get('category', 'General'),
    }
    table.put_item(Item=item)
    check_low_stock(item)
    return respond(201, {'message': 'Product created', 'product_id': product_id})


# ── PUT update stock ──────────────────────────────────────────────
def update_stock(product_id, body):
    new_qty = int(body.get('quantity', 0))
    result  = table.update_item(
        Key={'product_id': product_id},
        UpdateExpression='SET quantity = :q',
        ExpressionAttributeValues={':q': new_qty},
        ReturnValues='ALL_NEW'
    )
    updated = result.get('Attributes', {})
    check_low_stock(updated)
    return respond(200, {'message': 'Stock updated', 'product': updated})


# ── DELETE product ────────────────────────────────────────────────
def delete_product(product_id):
    table.delete_item(Key={'product_id': product_id})
    return respond(200, {'message': f'Product {product_id} deleted'})


# ── Low-stock SNS alert ───────────────────────────────────────────
def check_low_stock(item):
    qty  = int(item.get('quantity', 999))
    name = item.get('name', 'Unknown')
    if qty <= LOW_STOCK and SNS_TOPIC_ARN:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f'Low Stock Alert: {name}',
            Message=f'Product "{name}" has only {qty} units left. Reorder now!'
        )


# ── Response helper ───────────────────────────────────────────────
def decimal_default(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError

def respond(status, body):
    return {
        'statusCode': status,
        'headers': {
            'Content-Type': 'application/json',
            'Access-Control-Allow-Origin': '*'
        },
        'body': json.dumps(body, default=decimal_default)
    }