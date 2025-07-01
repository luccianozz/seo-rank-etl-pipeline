import boto3
import os
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from botocore.exceptions import ClientError

lambda_client = boto3.client('lambda')
s3_client = boto3.client('s3')

TARGET_LAMBDA = os.environ['TARGET_LAMBDA_NAME']
S3_BUCKET = os.environ['KEYWORDS_S3_BUCKET']
S3_KEY = os.environ['KEYWORDS_S3_KEY']

SORT_TYPES = ['RELEVANCE']
CLIENTS = ['MARKETPLACE']

MAX_CONCURRENT_INVOCATIONS = 10  # Adjust based on your Lambda concurrency limits
BATCH_SIZE = 100

def read_queries_from_s3(bucket, key):
    """Read search queries from S3 file"""
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
        content = response['Body'].read().decode('utf-8')

        # Assuming queries are line-separated, adjust parsing as needed
        queries = [line.strip() for line in content.splitlines() if line.strip()]

        print(f"Successfully loaded {len(queries)} queries from S3")
        return queries

    except ClientError as e:
        print(f"Error reading from S3: {e}")
        raise
    except Exception as e:
        print(f"Unexpected error: {e}")
        raise

def invoke_target_lambda(payload):
    """Invoke target lambda with retry logic"""
    max_retries = 3
    for attempt in range(max_retries):
        try:
            response = lambda_client.invoke(
                FunctionName=TARGET_LAMBDA,
                InvocationType='Event',
                Payload=json.dumps(payload)
            )

            # Check if invocation was successful
            if response['StatusCode'] == 202:
                return {
                    'success': True,
                    'query': payload['searchQuery'],
                    'sort': payload['sortType'],
                    'client': payload['client']
                }
            else:
                print(f"Lambda invocation failed with status: {response['StatusCode']}")

        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'TooManyRequestsException' and attempt < max_retries - 1:
                # Exponential backoff for rate limiting
                wait_time = (2 ** attempt) + (time.time() % 1)  # Add jitter
                print(f"Rate limited, waiting {wait_time:.2f}s before retry {attempt + 1}")
                time.sleep(wait_time)
                continue
            else:
                print(f"Error invoking lambda: {e}")
                break
        except Exception as e:
            print(f"Unexpected error invoking lambda: {e}")
            break

    return {
        'success': False,
        'query': payload['searchQuery'],
        'sort': payload['sortType'],
        'client': payload['client']
    }

def process_queries_batch(queries_batch):
    """Process a batch of queries with concurrent invocations"""
    results = []
    payloads = []

    # Create all payloads for this batch
    for query in queries_batch:
        for sort in SORT_TYPES:
            for client in CLIENTS:
                payloads.append({
                    "searchQuery": query,
                    "sortType": sort,
                    "client": client
                })

    # Use ThreadPoolExecutor for concurrent invocations
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_INVOCATIONS) as executor:
        # Submit all tasks
        future_to_payload = {
            executor.submit(invoke_target_lambda, payload): payload
            for payload in payloads
        }

        # Collect results as they complete
        for future in as_completed(future_to_payload):
            result = future.result()
            results.append(result)

            if result['success']:
                print(f"✓ Invoked: query={result['query']}, sort={result['sort']}, client={result['client']}")
            else:
                print(f"✗ Failed: query={result['query']}, sort={result['sort']}, client={result['client']}")

    return results

def lambda_handler(event, context):
    """Main Lambda handler"""
    try:
        print("Starting Lambda invocation process...")

        # Read queries from S3
        queries = read_queries_from_s3(S3_BUCKET, S3_KEY)

        if not queries:
            print("No queries found in S3 file")
            return {
                'statusCode': 200,
                'body': json.dumps({'message': 'No queries to process'})
            }

        total_invocations = len(queries) * len(SORT_TYPES) * len(CLIENTS)
        print(f"Planning to make {total_invocations} Lambda invocations")

        # Process queries in batches to manage memory and Lambda execution time
        all_results = []
        total_batches = (len(queries) + BATCH_SIZE - 1) // BATCH_SIZE

        for i in range(0, len(queries), BATCH_SIZE):
            batch_num = i // BATCH_SIZE + 1
            queries_batch = queries[i:i + BATCH_SIZE]

            print(f"Processing batch {batch_num}/{total_batches} ({len(queries_batch)} queries)")

            batch_results = process_queries_batch(queries_batch)
            all_results.extend(batch_results)

            # Check remaining execution time to avoid timeout
            remaining_time = context.get_remaining_time_in_millis()
            if remaining_time < 30000:  # Less than 30 seconds remaining
                print(f"Approaching timeout, processed {len(all_results)} invocations")
                break

        # Summary statistics
        successful = sum(1 for r in all_results if r['success'])
        failed = len(all_results) - successful

        summary = {
            'total_queries': len(queries),
            'total_invocations': len(all_results),
            'successful': successful,
            'failed': failed,
            'success_rate': f"{(successful/len(all_results)*100):.1f}%" if all_results else "0%"
        }

        print(f"Process completed: {summary}")

        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'Lambda invocations completed',
                'summary': summary
            })
        }

    except Exception as e:
        print(f"Lambda handler error: {e}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }

def estimate_execution_metrics(num_queries):
    """Estimate execution time and invocations for planning"""
    total_invocations = num_queries * len(SORT_TYPES) * len(CLIENTS)
    estimated_time_seconds = (total_invocations / MAX_CONCURRENT_INVOCATIONS) * 0.5  # ~0.5s per batch

    return {
        'total_invocations': total_invocations,
        'estimated_time_minutes': estimated_time_seconds / 60,
        'recommended_timeout': max(300, estimated_time_seconds + 60)  # Add buffer
    }