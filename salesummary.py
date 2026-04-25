import json
import boto3
import csv
import os
import io
from urllib.parse import unquote_plus
from datetime import datetime
from decimal import Decimal
from collections import defaultdict

s3        = boto3.client('s3')
dynamodb  = boto3.resource('dynamodb')
sns       = boto3.client('sns')

TABLE_NAME       = os.environ['DYNAMODB_TABLE']
SNS_TOPIC_ARN    = os.environ.get('SNS_TOPIC_ARN', '')
PROCESSED_BUCKET = os.environ['PROCESSED_BUCKET']

table = dynamodb.Table(TABLE_NAME)


def lambda_handler(event, context):
    record      = event['Records'][0]
    bucket_name = record['s3']['bucket']['name']
    file_key    = unquote_plus(record['s3']['object']['key'])

    print(f"Processing file: {file_key} from bucket: {bucket_name}")

    response     = s3.get_object(Bucket=bucket_name, Key=file_key)
    file_content = response['Body'].read().decode('utf-8')

    summary = process_csv(file_content)
    summary['file_name']     = file_key
    summary['uploaded_at']   = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
    summary['source_bucket'] = bucket_name

    save_to_dynamodb(summary)

    s3.copy_object(
        Bucket=PROCESSED_BUCKET,
        CopySource={'Bucket': bucket_name, 'Key': file_key},
        Key=file_key
    )
    s3.delete_object(Bucket=bucket_name, Key=file_key)

    send_report(summary)

    return {'statusCode': 200, 'body': 'File processed successfully'}


def process_csv(content):
    reader = csv.DictReader(io.StringIO(content), delimiter='\t')

    total_orders     = 0
    total_revenue    = 0.0
    total_charges    = 0.0
    total_fees       = 0.0
    total_rebates    = 0.0
    total_other      = 0.0
    product_revenue  = defaultdict(float)
    status_breakdown = defaultdict(int)
    dates            = []

    for row in reader:
        if row.get('Transaction type', '').strip() != 'Order Payment':
            continue

        total_orders += 1

        revenue  = float(row.get('Total (INR)', 0) or 0)
        charges  = float(row.get('Total product charges', 0) or 0)
        fees     = float(row.get('Amazon fees', 0) or 0)
        rebates  = float(row.get('Total promotional rebates', 0) or 0)
        other    = float(row.get('Other', 0) or 0)
        product  = row.get('Product Details', 'Unknown')[:50]
        status   = row.get('Transaction Status', 'Unknown').strip()
        date_str = row.get('Date', '').strip()

        total_revenue  += revenue
        total_charges  += charges
        total_fees     += fees
        total_rebates  += rebates
        total_other    += other

        product_revenue[product]  += revenue
        status_breakdown[status]  += 1

        if date_str:
            dates.append(date_str)

    top_product = max(product_revenue, key=product_revenue.get) if product_revenue else 'N/A'

    return {
        'total_orders':          total_orders,
        'total_revenue':         round(total_revenue, 2),
        'total_charges':         round(total_charges, 2),
        'total_fees':            round(abs(total_fees), 2),
        'total_rebates':         round(abs(total_rebates), 2),
        'total_other':           round(total_other, 2),
        'top_product':           top_product,
        'top_product_revenue':   round(product_revenue.get(top_product, 0), 2),
        'status_released':       status_breakdown.get('Released', 0),
        'status_deferred':       status_breakdown.get('Deferred', 0),
        'date_from':             min(dates) if dates else 'N/A',
        'date_to':               max(dates) if dates else 'N/A',
        'total_products':        len(product_revenue),
    }


def save_to_dynamodb(summary):
    item = {k: Decimal(str(v)) if isinstance(v, float) else v
            for k, v in summary.items()}
    table.put_item(Item=item)
    print("Saved to DynamoDB")


def send_report(s):
    if not SNS_TOPIC_ARN:
        return

    message = f"""
Sales Report — {s['file_name']}
Processed at : {s['uploaded_at']}
{'=' * 45}

Orders processed  : {s['total_orders']}
Date range        : {s['date_from']} to {s['date_to']}
Total products    : {s['total_products']}

Revenue (INR)     : {s['total_revenue']}
Product charges   : {s['total_charges']}
Amazon fees       : {s['total_fees']}
Promo rebates     : {s['total_rebates']}
Other             : {s['total_other']}

Top product       : {s['top_product']}
Top product rev   : {s['top_product_revenue']} INR

Status breakdown  :
  Released        : {s['status_released']}
  Deferred        : {s['status_deferred']}
"""
    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"Sales Report — {s['file_name']}",
        Message=message
    )
    print("Email report sent")