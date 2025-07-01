# lambda_function.py

import json
import urllib3
import boto3
from datetime import datetime, timezone
import os
import gzip

# Initialize once at cold start
http = urllib3.PoolManager(
    timeout=30.0,
    retries=urllib3.Retry(
        total=3,
        backoff_factor=0.3,
        status_forcelist=[500, 502, 503, 504]
    )
)
s3 = boto3.client('s3')

# Config
S3_BUCKET = os.environ['S3_BUCKET']
S3_PREFIX = 'raw/seo_rank_data'
MAX_PAGES = int(os.environ.get('MAX_PAGES', '5'))

URL = "https://www.teacherspayteachers.com/gateway/graphql?opname=SearchResourcesYDP"

HEADERS = {
    'Content-Type': 'application/json',
    'User-Agent': 'Mozilla/5.0 (compatible; DataCollector/1.0)',
    'Cookie': os.environ.get('AUTH_COOKIE', 'your-auth-cookie')  # optional
}

# GraphQL query
QUERY = '''
query SearchResourcesYDP($pageNumber: Int!, $searchQuery: String, $sortType: ResourceSearchSortType, $client: ResourceDiscoveryClient, $facets: [String], $withStores: Boolean, $withHighlights: Boolean, $debug: Boolean!) {
searchResources(pageNum: $pageNumber, resourcesPerPage: 24, query: $searchQuery, sortType: $sortType, client: $client, filters: {tptProducts: ["marketplace"]}, withFacets: ["grades_label", "formats", "subjectareas_label", "resourcetypes_label", "on_sale", "standards_label", "taxonomy_tags"], inputFacets: $facets, withStores: $withStores, withHighlights: $withHighlights, debug: $debug) {
totalCount
resources {
__typename id title descriptionSnippet canonicalSlug
author { id name slug }
taxonomyTags { id }
formats
gradeLevels { id name }
subjectAreas { id name }
resourceCategories { id name }
pricing { transferableLicenses { price discountPrice salePrice } nonTransferableLicenses { price discountPrice salePrice } }
totalEvaluations overallQualityScore
}
}
}'''

def get_query_variables(page_num, search_query, sort_type, client_type):
    return {
        "pageNumber": page_num,
        "searchQuery": search_query,
        "sortType": sort_type,
        "client": client_type,
        "facets": [],
        "debug": False,
        "withStores": False,
        "withHighlights": False
    }

def fetch_page(page_num, search_query, sort_type, client_type):
    variables = get_query_variables(page_num, search_query, sort_type, client_type)
    try:
        response = http.request(
            'POST', URL,
            body=json.dumps({"query": QUERY, "variables": variables}),
            headers=HEADERS
        )
        return {
            "page": page_num,
            "status": response.status,
            "data": json.loads(response.data.decode('utf-8')) if response.status == 200 else None,
            "error": None if response.status == 200 else response.data.decode('utf-8')
        }
    except Exception as e:
        return {
            "page": page_num,
            "status": None,
            "data": None,
            "error": str(e)
        }
import re

def sanitize(value: str) -> str:
    """Sanitize a string to be filesystem- and S3-safe."""
    value = value.strip().lower()
    value = re.sub(r'\s+', '-', value)  # Replace whitespace with dash
    value = re.sub(r'[^\w\-]', '-', value)  # Replace non-alphanumeric (except dash and underscore) with dash
    value = re.sub(r'-+', '-', value)  # Collapse multiple dashes
    return value.strip('-')

def lambda_handler(event, context):
    # Parameters passed by orchestrator (or fallback defaults)
    search_query = event.get('searchQuery', 'ESL')
    sort_type = event.get('sortType', 'RELEVANCE')
    client_type = event.get('client', 'MARKETPLACE')

    collection_time = datetime.now(timezone.utc)
    date_str = collection_time.strftime('%Y-%m-%d')
    timestamp_str = collection_time.strftime('%Y%m%d_%H%M%S')

    print(f"Fetching SEO data for query='{search_query}', sort='{sort_type}', client='{client_type}'")

    results = []
    for page in range(MAX_PAGES):
        result = fetch_page(page, search_query, sort_type, client_type)
        results.append(result)

        if result.get('data') and result['data'].get('data', {}).get('searchResources', {}).get('totalCount', 0) == 0:
            print(f"No more results at page {page}, stopping early.")
            break

    payload = {
        "metadata": {
            "collection_timestamp": collection_time.isoformat(),
            "search_query": search_query,
            "sort_type": sort_type,
            "client_type": client_type,
            "date": date_str,
            "pages_collected": len(results),
            "successful_pages": sum(1 for r in results if r['status'] == 200)
        },
        "pages": results
    }

    json_data = json.dumps(payload, separators=(',', ':'))
    compressed_data = gzip.compress(json_data.encode('utf-8'))

    s3_key = (
        f"{S3_PREFIX}/date={sanitize(date_str)}/"
        f"query={sanitize(search_query)}/"
        f"sort={sanitize(sort_type)}/"
        f"client={sanitize(client_type)}/"
        f"seo_data_{sanitize(timestamp_str)}.json.gz"
    )

    try:
        s3.put_object(
            Bucket=S3_BUCKET,
            Key=s3_key,
            Body=compressed_data,
            ContentType='application/json',
            ContentEncoding='gzip',
            Metadata={
                'collection-date': date_str,
                'search-query': search_query,
                'pages-collected': str(len(results))
            }
        )

        return {
            'statusCode': 200,
            'body': json.dumps({
                's3_location': f"s3://{S3_BUCKET}/{s3_key}",
                'pages_collected': len(results),
                'successful_pages': payload['metadata']['successful_pages'],
                'compressed_size_bytes': len(compressed_data),
                'collection_timestamp': collection_time.isoformat()
            })
        }

    except Exception as e:
        print(f"S3 upload failed: {e}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': f'S3 upload failed: {str(e)}'})
        }
        